package nfs

import (
	"context"
	"encoding/binary"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/gss"
	"github.com/cubbit/dittofs/internal/adapter/gss/gsstest"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/adapter"
	"github.com/cubbit/dittofs/pkg/metrics"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// The test realm, the NFS service name its keytab holds, and RPCSEC_GSS's
// numbers, written here from RFC 2203 and RFC 5531 section 9.
const (
	gssRealm   = "TEST.REALM"
	gssService = "nfs/nas.test"

	authRejectedCred = 2  // AUTH_REJECTEDCRED
	authCredProblem  = 13 // RPCSEC_GSS_CREDPROBLEM
	authCtxProblem   = 14 // RPCSEC_GSS_CTXPROBLEM
	gssMaxSeq        = 0x80000000
	gssWindow        = 128
	gssIdle          = 8 * time.Hour
	connCharge       = 64 << 10 // what core charges each connection to the connection-state budget
	procGetattr      = 1
	procCreate       = 8
)

// ticketEnd is every test ticket's end: past the host's clock, which core's
// per-request expiry reads, so only the table's test clock ends a context.
var ticketEnd = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)

// gssClock is the context table's clock, which a test moves.
type gssClock struct {
	mu   sync.Mutex
	now  time.Time
	mono time.Duration
}

func (c *gssClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *gssClock) set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

// Elapsed is the monotonic time advance has moved.
func (c *gssClock) Elapsed() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mono
}

func (c *gssClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mono += d
	c.mu.Unlock()
}

// gssRows is a test table's two NFSv3 rows: GETATTR records the call its
// handler receives, CREATE records it too and makes one Create, the name its
// arguments' bytes, in the share's root, and answers how many CREATEs ran.
type gssRows struct {
	svc  vfs.Service
	root vfs.Handle

	mu   sync.Mutex
	seen []vfs.Call
	runs atomic.Uint32
}

func (g *gssRows) record(c vfs.Call) {
	g.mu.Lock()
	g.seen = append(g.seen, c)
	g.mu.Unlock()
}

// take is the calls the rows received since the last take.
func (g *gssRows) take() []vfs.Call {
	g.mu.Lock()
	defer g.mu.Unlock()
	got := g.seen
	g.seen = nil
	return got
}

func (g *gssRows) table(old *core.OpTable) *core.OpTable {
	getattr := core.Row[void, void](procGetattr, "getattr", core.NeedsNothing,
		func(_ context.Context, r *core.Request, _ void) (void, error) {
			g.record(r.Call)
			return void{}, nil
		})
	create := core.Row[rawName, runCount](procCreate, "create", core.NeedsNothing,
		func(ctx context.Context, r *core.Request, a rawName) (runCount, error) {
			g.record(r.Call)
			if _, err := g.svc.Create(ctx, r.Call, g.root, a.name, vfs.CreateArgs{Kind: vfs.CreateRegular}); err != nil {
				return runCount{}, err
			}
			return runCount{n: g.runs.Add(1)}, nil
		})
	create.Cacheable = true
	read := core.Row[readCount, readData](procRead, "read", core.NeedsNothing,
		func(_ context.Context, r *core.Request, a readCount) (readData, error) {
			g.record(r.Call)
			return readData(a), nil
		}, core.Hooks[readCount]{Bound: readBound})
	for _, op := range []*core.Op{getattr, create, read} {
		op.Versions = core.Range{First: 3, Last: 3}
	}
	tab := core.NewOpTable(old.Errors, false, getattr, create, read)
	tab.Protocol = "nfs3"
	return tab
}

// rawName is a CREATE's arguments here: the name, every byte of them.
type rawName struct{ name []byte }

func (a *rawName) DecodeWire(b []byte, _ core.Version) (int, error) {
	a.name = append([]byte(nil), b...)
	return len(b), nil
}

// runCount is a CREATE's result here: how many CREATEs had run with it.
type runCount struct{ n uint32 }

func (x *runCount) EncodeWire(_ core.Version, out *resources.Buf) error {
	if x == nil {
		return nil
	}
	out.B = binary.BigEndian.AppendUint32(out.B, x.n)
	return nil
}
func (*runCount) MaxWire(core.Version) int { return 4 }
func (x *runCount) IsZero() bool           { return x.n == 0 }

// gssFixture is memory's service holding the test realm's keytab for nfs/,
// behind a fault wrapper, the budgets every adapter over it shares, leak
// checked, the context table's clock, thirty days before every ticket ends,
// and how many contexts its clients set up and have not destroyed.
type gssFixture struct {
	svc    *memory.Service
	faults *vfstest.FaultService
	realm  *memory.Realm
	b      *resources.Budgets
	clock  *gssClock
	live   int
}

// newGSSFixture is a fixture whose connection-state budget holds conn bytes.
func newGSSFixture(t *testing.T, conn int64) *gssFixture {
	t.Helper()
	b := &resources.Budgets{
		Receive:    resources.NewWaitBudget("receive", 8<<20),
		Reply:      resources.NewWaitBudget("reply", 8<<20),
		Connection: resources.NewBudget("connection", conn),
		Hold:       resources.NewBudget("hold", 1<<20),
		Conns:      resources.NewConnLimit(1024),
	}
	adaptertest.CheckLeaks(t, b)
	svc, realm := memory.WithRealm(t, gssRealm, gssService, "cifs/nas.test")
	return &gssFixture{svc: svc, faults: vfstest.Faults(svc), realm: realm, b: b, clock: &gssClock{now: ticketEnd.Add(-30 * 24 * time.Hour)}}
}

// gssServer is one adapter over the fixture's service, its rows and the
// address it serves.
type gssServer struct {
	rows *gssRows
	b    *resources.Budgets
	addr netip.AddrPort
}

// serve starts an adapter over f's service and budgets whose NFSv3 table is
// the test rows. When the test ends, before the adapter stops, the clock
// moves past the idle time and calls on unknown handles evict every context
// left, so the budget comes back to zero.
func (f *gssFixture) serve(t *testing.T, opts ...protocol.Option) *gssServer {
	t.Helper()
	b := f.b
	d := adapter.Deps{VFS: f.faults, Budgets: b, Metrics: metrics.New("test", "test")}
	rows := &gssRows{svc: f.faults, root: f.svc.Store.Root}
	ts := tables(d, handlers(d))
	ts.V3 = rows.table(ts.V3)
	ts.Mount = rows.mount(ts.Mount)
	srv, err := core.NewServer(d, nfsSettings(allVersions), core.Listener{
		Services: []string{"nfs", "mount", "nlm", "nsm"}, Network: "tcp",
		Protocol: protocol.New(ts, b, nil, f.clock, append([]protocol.Option{protocol.SignIn(f.faults)}, opts...)...),
	})
	if err != nil {
		t.Fatal(err)
	}
	start(t, srv)
	s := &gssServer{rows: rows, b: b, addr: srv.Addrs()[adapter.Socket{Service: "nfs", Network: "tcp"}][0]}
	t.Cleanup(func() { f.sweep(t, s) })
	return s
}

// sweep evicts every context s holds: past the idle time, each call on an
// unknown handle evicts up to sixteen idle contexts, and is answered
// CREDPROBLEM. No test holds more than 128. A test that destroyed every
// context it set up needs none.
func (f *gssFixture) sweep(t *testing.T, s *gssServer) {
	if f.live == 0 {
		return
	}
	f.clock.advance(gssIdle + time.Hour)
	c, err := nfsclient.Dial(context.Background(), s.addr)
	if err != nil {
		t.Errorf("sweep: %v", err)
		return
	}
	defer func() { _ = c.Close() }()
	g := &nfsclient.GSS{Handle: make([]byte, 16), Context: anyContext(t)}
	for range 8 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.DoGSS(ctx, g, nfsclient.GSSSvcNone, nfsclient.Call{Prog: progNFS, Vers: 3, Proc: procGetattr})
		cancel()
		if err != nil {
			t.Errorf("sweep: %v", err)
			return
		}
	}
}

// anyContext is an initiator's context under a key no server holds, to
// sign a call with.
func anyContext(t *testing.T) *gss.Context {
	t.Helper()
	c, err := gss.KerberosContext(vfs.Evidence{}, vfs.Keys{Session: make([]byte, 32)}, true)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// initiator is gsstest's initiator of a fresh AP-REQ under o, for nfs/ by
// default, its authenticator's microseconds new to the replay cache, and its
// first token.
func (f *gssFixture) initiator(t *testing.T, o memory.Ticket) (*gsstest.KerberosInitiator, []byte) {
	t.Helper()
	if o.Service == "" {
		o.Service = gssService
	}
	if o.End.IsZero() {
		o.End = ticketEnd
	}
	init, err := gsstest.Kerberos(f.realm.APReq(o))
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := init.Step(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return init, tok
}

// setUp sets up a context on c as the client name client, the initiator
// taking the AP-REP and the INIT reply's verifier checked.
func (f *gssFixture) setUp(t *testing.T, c *nfsclient.Client, client string) *nfsclient.GSS {
	t.Helper()
	init, tok := f.initiator(t, memory.Ticket{Client: client})
	return f.establish(t, c, init, tok)
}

// establish sends an INIT of tok and completes init with its answer.
func (f *gssFixture) establish(t *testing.T, c *nfsclient.Client, init *gsstest.KerberosInitiator, tok []byte) *nfsclient.GSS {
	t.Helper()
	f.live++
	g, rep, err := c.InitGSS(within(t), tok)
	if err != nil || g == nil {
		t.Fatalf("INIT = %+v, %v; want an accepted rpc_gss_init_res", rep, err)
	}
	if g.Major != 0 || g.Window != gssWindow || len(g.Handle) != 16 {
		t.Fatalf("INIT answered major %#x, window %d, a %d-byte handle; want 0, %d and 16", g.Major, g.Window, len(g.Handle), gssWindow)
	}
	if _, done, err := init.Step(context.Background(), g.Token); err != nil || !done {
		t.Fatalf("the initiator's check of the AP-REP = %v, done %v", err, done)
	}
	g.Context = init.Context()
	if err := g.CheckInit(rep); err != nil {
		t.Fatalf("the INIT reply's verifier: %v", err)
	}
	return g
}

// getattr is a GETATTR to the test rows, NFSv3's procedure 1.
var getattr = nfsclient.Call{Prog: progNFS, Vers: 3, Proc: procGetattr}

// create is a CREATE to the test rows of the file name.
func create(name string) nfsclient.Call {
	return nfsclient.Call{Prog: progNFS, Vers: 3, Proc: procCreate, Args: []byte(name)}
}

// served fails t unless rep is an accepted success.
func served(t *testing.T, what string, rep nfsclient.Reply, err error) {
	t.Helper()
	if err != nil || rep.Denied || rep.Stat != 0 {
		t.Fatalf("%s = %+v, %v; want an accepted success", what, rep, err)
	}
}

// ran fails t unless rep is a CREATE's success, NFS3_OK and the count of
// CREATEs run, which it answers.
func ran(t *testing.T, what string, rep nfsclient.Reply, err error) uint32 {
	t.Helper()
	served(t, what, rep, err)
	if len(rep.Body) != 8 || binary.BigEndian.Uint32(rep.Body) != 0 {
		t.Fatalf("%s answered %x, want NFS3_OK and a count", what, rep.Body)
	}
	return binary.BigEndian.Uint32(rep.Body[4:])
}

// deniedGSS fails t unless rep is MSG_DENIED AUTH_ERROR with stat, which
// carries no verifier and nothing after it (RFC 5531 section 9): the client
// decodes a denied reply only when nothing follows its auth_stat.
func deniedGSS(t *testing.T, what string, rep nfsclient.Reply, err error, stat uint32) {
	t.Helper()
	if err != nil || !rep.Denied || rep.Stat != stat {
		t.Fatalf("%s = %+v, %v; want MSG_DENIED AUTH_ERROR %d", what, rep, err, stat)
	}
}

// An INIT with a ticket of the test realm for nfs/ sets up a context, and a
// GETATTR at krb5 reaches its handler with the Identity the context gives:
// a ticket's proof, no protection, the principal SignIn bound, no claims and
// the connection's address; its reply verifies at the client. An AUTH_SYS
// call on the same connection is served as before, as its own claim.
// Catches a principal or protection dropped between the stage and the
// handler, an Identity built from anything but the context, and an AUTH_SYS
// call refused or answered under GSS on a connection that carries both.
func TestAGSSCallReachesItsHandlerAsItsPrincipal(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	g := f.setUp(t, c, "admin")

	rep, err := c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "a GETATTR at krb5", rep, err)
	want := vfs.Identity{
		Proof: vfs.ProofTicket, Protection: vfs.ProtectionNone,
		Client: netip.MustParseAddr("127.0.0.1"),
	}
	got := s.rows.take()
	if len(got) != 1 {
		t.Fatalf("the handler received %d calls, want 1", len(got))
	}
	id := got[0].Identity
	if id.Proof != want.Proof || id.Protection != want.Protection || id.Client != want.Client ||
		id.Evidence.Principal != f.svc.Store.Admin.Principal || id.Evidence.Name != "admin@"+gssRealm ||
		!id.Evidence.Expires.Equal(ticketEnd) || id.Claims.UID != 0 || id.Claims.GIDs != nil {
		t.Errorf("the handler's Identity = %+v, want a ticket's proof at no protection from 127.0.0.1, the principal %v as admin@%s ending %v, no claims",
			id, f.svc.Store.Admin.Principal, gssRealm, ticketEnd)
	}

	sys := getattr
	sys.Cred = nfsclient.AuthSys(1000, 1000)
	rep, err = c.Do(within(t), sys)
	served(t, "an AUTH_SYS GETATTR on the same connection", rep, err)
	if rep.Verf.Flavour != authNone {
		t.Errorf("the AUTH_SYS reply's verifier flavour = %d, want AUTH_NONE", rep.Verf.Flavour)
	}
	if got := s.rows.take(); len(got) != 1 || got[0].Identity.Proof != vfs.ProofClaimed || got[0].Identity.Claims.UID != 1000 {
		t.Errorf("the AUTH_SYS GETATTR reached its handler as %+v, want the claim of uid 1000", got)
	}
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "a GETATTR at krb5 after it", rep, err)
}

// frameToken is inner as RFC 2743 section 3.1's initial context token under
// the mechanism OID oid, its tag and DER length included; the body is
// shorter than 128 bytes, so its length takes the short form.
func frameToken(oid, inner []byte) []byte {
	body := append(append([]byte{}, oid...), inner...)
	return append([]byte{0x60, byte(len(body))}, body...)
}

// The DER encodings of NTLM's and SPNEGO's mechanism OIDs,
// 1.3.6.1.4.1.311.2.2.10 and 1.3.6.1.5.5.2.
var (
	ntlmOID   = []byte{0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a}
	spnegoOID = []byte{0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02}
)

// Every failed INIT, and a CONTINUE_INIT naming an established context, is
// an accepted rpc_gss_init_res carrying the major status its cause names,
// its handle and token empty, its minor status and window 0, under an empty
// AUTH_NONE verifier: SignIn failing ErrLogonFailure, ErrInvalid and
// ErrUnavailable, a token naming NTLM's or SPNEGO's mechanism, a token with
// no 0x60 tag, a CONTINUE_INIT, and SignIn's own refusals of a ticket for
// cifs/, an AP-REQ sent again, a ticket under a key the service lacks and a
// principal with no record. Each adds no context, charges nothing, serves
// no call, and leaves the established context answering. A token its
// mechanism refuses never reaches SignIn. Catches a failed INIT answered
// CREDPROBLEM, which RFC 2203 section 5.2.3.2 bars from context creation,
// a cause answered under another major status, an error answered as a guest
// or an anonymous context, and a mechanism other than Kerberos accepted.
func TestEveryFailedINITAnswersItsMajorStatus(t *testing.T) {
	const (
		badMech        = 1 << 16  // GSS_S_BAD_MECH
		noContext      = 8 << 16  // GSS_S_NO_CONTEXT
		defectiveToken = 9 << 16  // GSS_S_DEFECTIVE_TOKEN
		failure        = 13 << 16 // GSS_S_FAILURE
	)
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	init, replayed := f.initiator(t, memory.Ticket{Client: "admin"})
	est := f.establish(t, c, init, replayed)
	built := s.b.Connection.Reserved()
	token := func(o memory.Ticket) func() []byte {
		return func() []byte {
			_, tok := f.initiator(t, o)
			return tok
		}
	}
	admin := token(memory.Ticket{Client: "admin"})
	continueInit := func(ctx context.Context, tok []byte) (*nfsclient.GSS, nfsclient.Reply, error) {
		cred := append(binary.BigEndian.AppendUint32(nil, 1), 0, 0, 0, nfsclient.GSSContinueInit, 0, 0, 0, 0, 0, 0, 0, nfsclient.GSSSvcNone)
		cred = append(binary.BigEndian.AppendUint32(cred, uint32(len(est.Handle))), est.Handle...)
		args := append(binary.BigEndian.AppendUint32(nil, uint32(len(tok))), tok...)
		args = append(args, make([]byte, (4-len(tok)%4)%4)...)
		rep, err := c.Do(ctx, nfsclient.Call{Prog: progNFS, Vers: 3, Proc: 0, Cred: nfsclient.Auth{Flavour: nfsclient.AuthGSS, Body: cred}, Args: args})
		if err != nil || rep.Denied || rep.Stat != 0 {
			return nil, rep, err
		}
		return initRes(t, rep), rep, nil
	}
	for _, tc := range []struct {
		name     string
		signIn   error // SignIn's answer through the fault wrapper; nil: memory's own
		token    func() []byte
		cont     bool // sent as a CONTINUE_INIT naming the established context
		reaching bool // the token reaches SignIn
		major    uint32
	}{
		{name: "SignIn's ErrLogonFailure", signIn: vfs.ErrLogonFailure, token: admin, major: failure},
		{name: "SignIn's ErrInvalid", signIn: vfs.ErrInvalid, token: admin, major: defectiveToken},
		{name: "SignIn's ErrUnavailable", signIn: vfs.ErrUnavailable, token: admin, major: failure},
		{name: "NTLM's mechanism", token: func() []byte { return frameToken(ntlmOID, []byte("NTLMSSP\x00\x01\x00\x00\x00")) }, major: badMech},
		{name: "SPNEGO's mechanism", token: func() []byte { return frameToken(spnegoOID, []byte{0xa0, 0x00}) }, major: badMech},
		{name: "no 0x60 tag", token: func() []byte {
			tok := admin()
			tok[0] = 0x30
			return tok
		}, major: defectiveToken},
		{name: "a CONTINUE_INIT", token: admin, cont: true, major: noContext},
		{name: "a ticket for cifs/", token: token(memory.Ticket{Client: "admin", Service: "cifs/nas.test"}), reaching: true, major: failure},
		{name: "an AP-REQ sent again", token: func() []byte { return replayed }, reaching: true, major: failure},
		{name: "a ticket under a key the service lacks", token: token(memory.Ticket{Client: "admin", WeakKey: true}), reaching: true, major: failure},
		{name: "a principal with no record", token: token(memory.Ticket{Client: "bob"}), reaching: true, major: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tok := tc.token()
			if tc.signIn != nil {
				f.faults.Fail(vfs.OpSignIn, tc.signIn)
			}
			f.svc.Reset()
			send := c.InitGSS
			if tc.cont {
				send = continueInit
			}
			g, rep, err := send(within(t), tok)
			if err != nil || g == nil {
				t.Fatalf("the failed INIT = %+v, %v; want an accepted rpc_gss_init_res", rep, err)
			}
			if g.Major != tc.major || g.Minor != 0 || g.Window != 0 || len(g.Handle) != 0 || len(g.Token) != 0 {
				t.Errorf("the failed INIT answered major %#x, minor %d, window %d, handle %x, token %x; want major %#x and nothing else",
					g.Major, g.Minor, g.Window, g.Handle, g.Token, tc.major)
			}
			if rep.Verf.Flavour != authNone || len(rep.Verf.Body) != 0 {
				t.Errorf("its verifier = %+v, want an empty AUTH_NONE", rep.Verf)
			}
			if left := f.faults.Disarm(); len(left) != 0 {
				t.Errorf("SignIn's armed answer never fired: %v", left)
			}
			if ops := f.svc.Ops(); tc.reaching != (len(ops) == 1) || len(ops) > 1 {
				t.Errorf("the INIT reached the service with %v, want SignIn reached %v", ops, tc.reaching)
			}
			if got := s.b.Connection.Reserved(); got != built {
				t.Errorf("the connection-state budget holds %d bytes after the failure, want %d: a context added or a charge kept", got, built)
			}
			if got := s.rows.take(); len(got) != 0 {
				t.Errorf("the failure served %+v", got)
			}
			rep, err = c.DoGSS(within(t), est, nfsclient.GSSSvcNone, getattr)
			served(t, "a call on the established context after it", rep, err)
			s.rows.take()
		})
	}
}

// A call whose XID, program, version, procedure, credential service,
// sequence number, control procedure (DATA rewritten to DESTROY) or handle
// is changed under the header checksum the client computed is CREDPROBLEM,
// runs nothing, and leaves the window as it was: the unchanged call at the
// same sequence number then runs. Catches a checksum over less than RFC 2203
// section 5.3.1's span, from the XID through the credential, and a window
// moved by a forgery.
func TestAChangedHeaderIsCredProblem(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	g := f.setUp(t, c, "admin")
	// The credential's body begins at 32: the XID, the message type, the RPC
	// version, the program, version and procedure, the flavour and the
	// length; then its version, procedure, sequence number, service and
	// handle (RFC 2203 section 5).
	for _, tc := range []struct {
		name string
		at   int
		set  func(b []byte)
	}{
		{"the XID", 0, nil},
		{"the program", 12, nil},
		{"the version", 16, nil},
		{"the procedure", 20, func(b []byte) { binary.BigEndian.PutUint32(b[20:], procGetattr) }},
		{"the control procedure", 36, func(b []byte) { binary.BigEndian.PutUint32(b[36:], nfsclient.GSSDestroy) }},
		{"the sequence number", 40, nil},
		{"the service", 44, func(b []byte) { binary.BigEndian.PutUint32(b[44:], 2) }},
		{"the handle", 52, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			xid := uint32(0x5000 + tc.at)
			call := create("f" + tc.name)
			call.XID = &xid
			seq := g.NextSeq()
			valid := g.Encode(call, nfsclient.GSSData, nfsclient.GSSSvcNone, seq)
			forged := append([]byte{}, valid...)
			if tc.set != nil {
				tc.set(forged)
			} else {
				forged[tc.at+3] ^= 1
			}
			f.svc.Reset()
			if err := c.Send(forged); err != nil {
				t.Fatal(err)
			}
			rec, err := c.Read(within(t))
			if err != nil {
				t.Fatal(err)
			}
			rep, err := nfsclient.Decode(rec)
			deniedGSS(t, "the forged call", rep, err, authCredProblem)
			if ops := f.svc.Ops(); len(ops) != 0 {
				t.Errorf("the forged call reached the service with %v, want nothing", ops)
			}
			if err := c.Send(valid); err != nil {
				t.Fatal(err)
			}
			if rec, err = c.Read(within(t)); err != nil {
				t.Fatal(err)
			}
			rep, err = nfsclient.Decode(rec)
			ran(t, "the unchanged call at the forged one's sequence number", rep, err)
			if ops := f.svc.Ops(); len(ops) != 1 || ops[0] != vfs.OpCreate {
				t.Errorf("the unchanged call reached the service with %v, want one Create", ops)
			}
		})
	}
	s.rows.take()
}

// A context ends at its ticket's end and at MAXSEQ: the call at or past
// either is CTXPROBLEM and deletes the context, so the next call on its
// handle is CREDPROBLEM. Catches a context served past its ticket or past
// MAXSEQ, and an ended context kept.
func TestAContextEndsAtItsTicketsEndAndAtMAXSEQ(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)

	f.clock.set(ticketEnd.Add(-time.Hour))
	g := f.setUp(t, c, "admin")
	now := f.clock.Now()
	f.clock.set(ticketEnd)
	rep, err := c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	deniedGSS(t, "a call at the ticket's end", rep, err, authCtxProblem)
	f.clock.set(now)
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	deniedGSS(t, "the next call on the ended context", rep, err, authCredProblem)

	g = f.setUp(t, c, "admin")
	if err := c.Send(g.Encode(getattr, nfsclient.GSSData, nfsclient.GSSSvcNone, gssMaxSeq)); err != nil {
		t.Fatal(err)
	}
	rec, err := c.Read(within(t))
	if err != nil {
		t.Fatal(err)
	}
	rep, err = nfsclient.Decode(rec)
	deniedGSS(t, "a call at MAXSEQ", rep, err, authCtxProblem)
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	deniedGSS(t, "the next call on the ended context", rep, err, authCredProblem)
	if got := s.rows.take(); len(got) != 0 {
		t.Errorf("an ended context served %+v", got)
	}
}

// A context lives in the adapter that made it alone: a second adapter over
// the same service answers its handle CREDPROBLEM. An INIT adds no call to
// the service's record but its one SignIn. Catches a context stored where
// another adapter, or a restarted one, finds it, and an INIT that changes
// state beside signing in.
func TestAContextLivesInItsAdapterAlone(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	other := f.serve(t)
	c := client(t, s.addr)
	f.svc.Reset()
	g := f.setUp(t, c, "admin")
	if ops := f.svc.Ops(); len(ops) != 1 || ops[0] != vfs.OpSignIn {
		t.Errorf("the INIT reached the service with %v, want one SignIn", ops)
	}
	rep, err := client(t, other.addr).DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	deniedGSS(t, "the context's handle at another adapter", rep, err, authCredProblem)
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "the context's call at its own adapter", rep, err)
	s.rows.take()
}

// The principal SignIn bound is the context's for its life: once the
// Kerberos name moves to another record and a new INIT binds the second,
// the next call on the first context still acts as the first. Catches a name
// mapped again on a call.
func TestAContextKeepsThePrincipalItSignedInAs(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	krb := "carol@" + gssRealm
	carol := f.svc.AddKerberosUser(t, "carol", krb)
	g := f.setUp(t, c, "carol")
	dave := f.svc.MoveKerberosName(t, carol, krb, "dave")
	moved := f.setUp(t, c, "carol")
	rep, err := c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "a call on carol's context", rep, err)
	rep, err = c.DoGSS(within(t), moved, nfsclient.GSSSvcNone, getattr)
	served(t, "a call on the new context", rep, err)
	got := s.rows.take()
	if len(got) != 2 || got[0].Identity.Evidence.Principal != carol {
		t.Fatalf("the calls acted as %+v, want the first as carol %v", got, carol)
	}
	if got[1].Identity.Evidence.Principal != dave {
		t.Errorf("a new INIT after the move acted as %v, want dave %v: the move did not take", got[1].Identity.Evidence.Principal, dave)
	}
}

// A machine principal with no record, host/ of a client, sets up a context
// as any principal does: its calls carry the principal SignIn minted, and a
// file it creates is owned by the share's anonymous principal, through
// resolution, the adapter adding nothing. Catches a machine name refused or
// mapped in the adapter.
func TestAMachinePrincipalActsAsTheSharesAnonymous(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	// A file a machine creates where everyone may write shows whom it acted
	// as.
	f.svc.OpenToEveryone(t)
	anonymous := f.svc.Anonymous(t)
	g := f.setUp(t, c, "host/client.test")
	rep, err := c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "a machine's GETATTR", rep, err)
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, create("machine-file"))
	ran(t, "a machine's CREATE", rep, err)
	got := s.rows.take()
	if p := got[0].Identity.Evidence.Principal; len(got) != 2 || p == (vfs.Principal{}) || p == anonymous || p == f.svc.Store.Admin.Principal ||
		got[0].Identity.Evidence.Name != "host/client.test@"+gssRealm || p != got[1].Identity.Evidence.Principal {
		t.Fatalf("the machine's calls carried %+v, want its minted machine principal as host/client.test@%s", got, gssRealm)
	}
	_, file, err := f.svc.Lookup(t.Context(), f.svc.Admin(), f.svc.Store.Root, []byte("machine-file"))
	if err != nil {
		t.Fatalf("the machine's file: %v", err)
	}
	if file.Owner != anonymous {
		t.Errorf("the machine's file is owned by %v, want the share's anonymous %v", file.Owner, anonymous)
	}
}

// An INIT token past 64 KiB is answered before anything is reserved or
// SignIn sees it: an accepted rpc_gss_init_res of GSS_S_DEFECTIVE_TOKEN, its
// handle and token empty, under an empty AUTH_NONE verifier (RFC 2203
// section 5.2.3.1). Catches an oversize token charged, signed in, or
// refused CREDPROBLEM, which RFC 2203 forbids in reply to an INIT.
func TestAnOversizeINITIsADefectiveToken(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	f.svc.Reset()
	g, rep, err := c.InitGSS(within(t), make([]byte, 64<<10+1))
	if err != nil || g == nil {
		t.Fatalf("an oversize INIT = %+v, %v; want an accepted rpc_gss_init_res", rep, err)
	}
	if g.Major != 9<<16 || len(g.Handle) != 0 || len(g.Token) != 0 || g.Window != 0 {
		t.Errorf("an oversize INIT answered major %#x, handle %x, token %x, window %d; want GSS_S_DEFECTIVE_TOKEN and nothing else", g.Major, g.Handle, g.Token, g.Window)
	}
	if rep.Verf.Flavour != authNone || len(rep.Verf.Body) != 0 {
		t.Errorf("its verifier = %+v, want an empty AUTH_NONE", rep.Verf)
	}
	if ops := f.svc.Ops(); len(ops) != 0 {
		t.Errorf("the oversize INIT reached the service with %v, want nothing", ops)
	}
	if got := s.b.Connection.Reserved(); got != connCharge {
		t.Errorf("the connection-state budget holds %d bytes, want the connection's %d alone", got, connCharge)
	}
}

// readReply reads c's next reply and decodes it.
func readReply(t *testing.T, c *nfsclient.Client) (nfsclient.Reply, error) {
	t.Helper()
	rec, err := c.Read(within(t))
	if err != nil {
		t.Fatal(err)
	}
	return nfsclient.Decode(rec)
}

// sendGSS sends one call on g at seq, its header checksum altered by alter
// where non-nil, and reads its reply.
func sendGSS(t *testing.T, c *nfsclient.Client, g *nfsclient.GSS, proc uint32, call nfsclient.Call, seq uint32, alter func([]byte)) (nfsclient.Reply, error) {
	t.Helper()
	b := g.Encode(call, proc, nfsclient.GSSSvcNone, seq)
	if alter != nil {
		alter(b)
	}
	if err := c.Send(b); err != nil {
		t.Fatal(err)
	}
	return readReply(t, c)
}

// corruptVerifier flips a byte of a call's header checksum, the last byte of
// its RPCSEC_GSS verifier, which ends where its arguments begin.
func corruptVerifier(args int) func([]byte) {
	return func(b []byte) { b[len(b)-args-1] ^= 1 }
}

// destroy ends g with a valid DESTROY, failing t unless it is served.
func (f *gssFixture) destroy(t *testing.T, c *nfsclient.Client, g *nfsclient.GSS) {
	t.Helper()
	f.live--
	seq := g.NextSeq()
	rep, err := sendGSS(t, c, g, nfsclient.GSSDestroy, nfsclient.Call{Prog: progNFS, Vers: 3}, seq, nil)
	served(t, "DESTROY", rep, err)
	var s [4]byte
	binary.BigEndian.PutUint32(s[:], seq)
	if err := g.Context.VerifyMIC(s[:], rep.Verf.Body); err != nil {
		t.Errorf("DESTROY's reply verifier: %v", err)
	}
}

// The context table's row over loopback: a DESTROY whose header checksum is
// corrupted is CREDPROBLEM and the context still serves; a call above the
// window whose checksum fails is CREDPROBLEM and the window stays where it
// was, so a call just past the old top still runs; and a context survives a
// reconnect, keyed by its handle, not its connection. No forged call reaches
// the service. Catches an unauthenticated teardown, a window moved by a
// forgery, and a context keyed by its connection.
func TestTheContextTableRow(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	g := f.setUp(t, c, "admin")
	f.svc.Reset()

	rep, err := sendGSS(t, c, g, nfsclient.GSSDestroy, nfsclient.Call{Prog: progNFS, Vers: 3}, g.NextSeq(), corruptVerifier(0))
	deniedGSS(t, "a DESTROY with a corrupted checksum", rep, err, authCredProblem)
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "a call after the forged DESTROY", rep, err)

	top := g.NextSeq() // the window's top
	rep, err = sendGSS(t, c, g, nfsclient.GSSData, create("forged"), top+1000, corruptVerifier(len("forged")))
	deniedGSS(t, "a call above the window with a corrupted checksum", rep, err, authCredProblem)
	rep, err = sendGSS(t, c, g, nfsclient.GSSData, getattr, top, nil)
	served(t, "a call at the old window's top", rep, err)
	if ops := f.svc.Ops(); len(ops) != 0 {
		t.Errorf("the forged calls reached the service with %v, want nothing", ops)
	}

	again := client(t, s.addr)
	rep, err = again.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	served(t, "the context's call on a new connection", rep, err)
	s.rows.take()
}

// At the count cap, set to four here with a budget that holds every context,
// a principal opening a fifth evicts its own least recently used context,
// never another principal's, though that one is older. Catches eviction by
// insertion order alone, which lets one principal looping INIT evict
// everyone else.
func TestAPrincipalAtTheCapEvictsItsOwn(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t, protocol.GSSContexts(4))
	c := client(t, s.addr)
	f.svc.AddKerberosUser(t, "carol", "carol@"+gssRealm)
	other := f.setUp(t, c, "carol")
	var own []*nfsclient.GSS
	for range 4 {
		own = append(own, f.setUp(t, c, "admin"))
	}
	rep, err := c.DoGSS(within(t), own[0], nfsclient.GSSSvcNone, getattr)
	deniedGSS(t, "the evicting principal's oldest context", rep, err, authCredProblem)
	rep, err = c.DoGSS(within(t), other, nfsclient.GSSSvcNone, getattr)
	served(t, "the other principal's older context", rep, err)
	for i, g := range own[1:] {
		rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
		served(t, "the evicting principal's context "+string(rune('2'+i)), rep, err)
	}
	s.rows.take()
}

// gssSizes are a context's trimmed charge and one INIT's bound for an admin
// ticket of the fixture's realm, read back from a roomy budget: a built
// context's charge, and what an INIT held in SignIn has reserved.
func gssSizes(t *testing.T) (trimmed, bound int64, tokenLen int) {
	t.Helper()
	// A subtest of its own, so its adapter is stopped and its leak check
	// done before the caller's begins.
	t.Run("sizes", func(t *testing.T) { trimmed, bound, tokenLen = measureGSS(t) })
	if t.Failed() {
		t.FailNow()
	}
	return trimmed, bound, tokenLen
}

func measureGSS(t *testing.T) (trimmed, bound int64, tokenLen int) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	g := f.setUp(t, c, "admin")
	trimmed = s.b.Connection.Reserved() - connCharge
	hold := f.faults.Hold(vfs.OpSignIn)
	_, tok := f.initiator(t, memory.Ticket{Client: "admin"})
	xid := uint32(0x4000)
	if err := c.Send(nfsclient.Encode(xid, initCall(tok))); err != nil {
		t.Fatal(err)
	}
	<-hold.Reached()
	bound = s.b.Connection.Reserved() - connCharge - trimmed
	hold.Release()
	if _, err := readReply(t, c); err != nil {
		t.Fatal(err)
	}
	f.live++ // the held INIT's context, which the sweep evicts
	f.destroy(t, c, g)
	return trimmed, bound, len(tok)
}

// initCall is an INIT of tok to NFSv3's NULL, with the empty AUTH_NONE
// verifier it must carry.
func initCall(tok []byte) nfsclient.Call {
	cred := binary.BigEndian.AppendUint32(nil, 1)
	cred = binary.BigEndian.AppendUint32(cred, nfsclient.GSSInit)
	cred = binary.BigEndian.AppendUint32(cred, 0)
	cred = binary.BigEndian.AppendUint32(cred, nfsclient.GSSSvcNone)
	cred = binary.BigEndian.AppendUint32(cred, 0) // no handle
	args := binary.BigEndian.AppendUint32(nil, uint32(len(tok)))
	args = append(append(args, tok...), make([]byte, (4-len(tok)%4)%4)...)
	return nfsclient.Call{Prog: progNFS, Vers: 3, Cred: nfsclient.Auth{Flavour: nfsclient.AuthGSS, Body: cred}, Args: args}
}

// With the connection-state budget at the connection's fixed cost, one
// context's trimmed charge and one INIT's bound, and a context already
// built: an INIT held in SignIn holds the bound, a third INIT is answered
// MSG_DENIED AUTH_ERROR AUTH_REJECTEDCRED at once, charged nothing and
// evicting nothing, the built context still serves; the held INIT, once
// released, builds its context, the budget at two trimmed charges; both
// destroyed, the budget is back to the connection's own; the refused INIT's
// own bytes sent again then build a context, so its AP-REQ never reached
// SignIn's replay cache; and a fresh INIT after that builds one too.
// Catches a refusal that evicts a context or loses the built one, an INIT
// refused by timing rather than by the budget, an INIT dropped unanswered,
// a context held uncharged, and a charge taken after SignIn.
func TestAStarvedPoolRefusesAnINITAndEvictsNothing(t *testing.T) {
	trimmed, bound, tokenLen := gssSizes(t)
	f := newGSSFixture(t, connCharge+trimmed+bound)
	s := f.serve(t)
	c := client(t, s.addr)
	built := f.setUp(t, c, "admin")

	hold := f.faults.Hold(vfs.OpSignIn)
	heldInit, heldTok := f.initiator(t, memory.Ticket{Client: "admin"})
	refusedInit, refusedTok := f.initiator(t, memory.Ticket{Client: "admin"})
	if len(heldTok) != tokenLen || len(refusedTok) != tokenLen {
		t.Fatalf("tokens of %d and %d bytes, want the measured %d", len(heldTok), len(refusedTok), tokenLen)
	}
	heldXID := uint32(0x4100)
	if err := c.Send(nfsclient.Encode(heldXID, initCall(heldTok))); err != nil {
		t.Fatal(err)
	}
	<-hold.Reached()

	g, rep, err := c.InitGSS(within(t), refusedTok)
	if g != nil {
		t.Fatal("an INIT the budget had no room for set up a context")
	}
	deniedGSS(t, "an INIT past the budget", rep, err, authRejectedCred)
	if got, want := s.b.Connection.Reserved(), connCharge+trimmed+bound; got != want {
		t.Errorf("the budget holds %d bytes after the refusal, want %d", got, want)
	}
	rep, err = c.DoGSS(within(t), built, nfsclient.GSSSvcNone, getattr)
	served(t, "the built context after the refusal", rep, err)

	hold.Release()
	rep, err = readReply(t, c)
	if err != nil || rep.XID != heldXID || rep.Denied || rep.Stat != 0 {
		t.Fatalf("the held INIT's reply = %+v, %v; want its accepted success", rep, err)
	}
	r := initRes(t, rep)
	if _, done, err := heldInit.Step(context.Background(), r.Token); err != nil || !done {
		t.Fatalf("the held INIT's AP-REP: %v, done %v", err, done)
	}
	r.Context = heldInit.Context()
	f.live++
	if got, want := s.b.Connection.Reserved(), connCharge+2*trimmed; got != want {
		t.Errorf("the budget holds %d bytes with two contexts, want %d", got, want)
	}
	f.destroy(t, c, built)
	f.destroy(t, c, r)
	if got := s.b.Connection.Reserved(); got != connCharge {
		t.Errorf("the budget holds %d bytes with no context, want %d", got, connCharge)
	}

	g, rep, err = c.InitGSS(within(t), refusedTok)
	if err != nil || g == nil || g.Major != 0 {
		t.Fatalf("the refused INIT's bytes sent again = %+v, %v; want a context: it was refused before SignIn", rep, err)
	}
	if _, done, err := refusedInit.Step(context.Background(), g.Token); err != nil || !done {
		t.Fatalf("the resent INIT's AP-REP: %v, done %v", err, done)
	}
	g.Context = refusedInit.Context()
	f.live++
	f.destroy(t, c, g)
	fresh := f.setUp(t, c, "admin")
	f.destroy(t, c, fresh)
	s.rows.take()
}

// initRes decodes rep's rpc_gss_init_res, as InitGSS does.
func initRes(t *testing.T, rep nfsclient.Reply) *nfsclient.GSS {
	t.Helper()
	b := rep.Body
	word := func() uint32 {
		if len(b) < 4 {
			t.Fatalf("rpc_gss_init_res cut short: %x", rep.Body)
		}
		w := binary.BigEndian.Uint32(b)
		b = b[4:]
		return w
	}
	opaque := func() []byte {
		n := int(word())
		v := append([]byte(nil), b[:n]...)
		b = b[n+(4-n%4)%4:]
		return v
	}
	g := &nfsclient.GSS{Handle: opaque()}
	g.Major, g.Minor, g.Window = word(), word(), word()
	g.Token = opaque()
	return g
}

// With the budget at the connection's fixed cost, four contexts' trimmed
// charges and one INIT's bound, five INITs build five contexts, the budget
// read back at five trimmed charges: each context's charge is trimmed from
// its bound once SignIn answers, so a built context holds less than its
// INIT reserved. Catches a charge never trimmed.
func TestEachContextsChargeIsTrimmed(t *testing.T) {
	trimmed, bound, _ := gssSizes(t)
	if trimmed >= bound {
		t.Fatalf("a built context holds %d bytes, its INIT's bound %d: its charge was not trimmed", trimmed, bound)
	}
	f := newGSSFixture(t, connCharge+4*trimmed+bound)
	s := f.serve(t)
	c := client(t, s.addr)
	var tokens [][]byte
	var inits []*gsstest.KerberosInitiator
	var gs []*nfsclient.GSS
	for range 5 {
		init, tok := f.initiator(t, memory.Ticket{Client: "admin"})
		inits, tokens = append(inits, init), append(tokens, tok)
	}
	for i := range 5 {
		gs = append(gs, f.establish(t, c, inits[i], tokens[i]))
	}
	if got, want := s.b.Connection.Reserved(), connCharge+5*trimmed; got != want {
		t.Errorf("the budget holds %d bytes with five contexts, want %d", got, want)
	}
	for _, g := range gs {
		f.destroy(t, c, g)
	}
}

// One call's bytes sent twice, then a fresh call: the second send is dropped
// unanswered and runs nothing, so the next reply read is the fresh call's;
// and it does not move the context's idle time, so a context idle since the
// first send is evicted at the idle limit though its replay came later. The
// fresh call is another context's, whose reply also says the replay has
// been unwrapped: one connection's calls are unwrapped in order. Catches a
// replayed sequence number run or answered, and one that keeps a context
// alive.
func TestAReplayedSequenceNumberIsDropped(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	g, other := f.setUp(t, c, "admin"), f.setUp(t, c, "admin")
	f.svc.Reset()
	xid := uint32(0x6000)
	call := create("once")
	call.XID = &xid
	b := g.Encode(call, nfsclient.GSSData, nfsclient.GSSSvcNone, g.NextSeq())
	if err := c.Send(b); err != nil {
		t.Fatal(err)
	}
	rep, err := readReply(t, c)
	ran(t, "the first send", rep, err)

	f.clock.advance(gssIdle - time.Minute)
	if err := c.Send(b); err != nil {
		t.Fatal(err)
	}
	fresh := uint32(0x6001)
	call = getattr
	call.XID = &fresh
	rep, err = c.DoGSS(within(t), other, nfsclient.GSSSvcNone, call)
	if err != nil || rep.XID != fresh {
		t.Fatalf("the reply read after the replay = %+v, %v; want the fresh call's, xid %#x", rep, err, fresh)
	}
	served(t, "the fresh call", rep, err)
	f.clock.advance(2 * time.Minute)
	rep, err = c.DoGSS(within(t), g, nfsclient.GSSSvcNone, getattr)
	deniedGSS(t, "a call on the context idle since the first send", rep, err, authCredProblem)
	if ops := f.svc.Ops(); len(ops) != 1 || ops[0] != vfs.OpCreate {
		t.Errorf("the service served %v, want the one Create", ops)
	}
	s.rows.take()
}

// The duplicate-request cache keys a call by its context: two contexts
// sending one xid and the same arguments both run; one context resending
// its call under a new sequence number runs it once and is answered the
// first reply, signed under the new number; and so is a CREATE resent under
// a new sequence number on a new connection from another port of the same
// address. Catches a key without the context, which answers one principal
// another's reply, and one that misses a retransmission, the port kept in
// it included.
func TestTheReplayCacheKeysAGSSCallByItsContext(t *testing.T) {
	f := newGSSFixture(t, 1<<20)
	s := f.serve(t)
	c := client(t, s.addr)
	g1, g2 := f.setUp(t, c, "admin"), f.setUp(t, c, "admin")
	f.svc.Reset()
	xid := uint32(0x7000)
	call := create("shared")
	call.XID = &xid
	rep, err := c.DoGSS(within(t), g1, nfsclient.GSSSvcNone, call)
	served(t, "the first context's CREATE", rep, err)
	rep, err = c.DoGSS(within(t), g2, nfsclient.GSSSvcNone, call)
	served(t, "the second context's CREATE of the same xid", rep, err)
	if ops := f.svc.Ops(); len(ops) != 2 {
		t.Errorf("two contexts' calls of one xid reached the service with %v, want two Creates", ops)
	}

	f.svc.Reset()
	xid = 0x7001
	call = create("resent")
	call.XID = &xid
	rep, err = c.DoGSS(within(t), g1, nfsclient.GSSSvcNone, call)
	first := ran(t, "a CREATE", rep, err)
	rep, err = c.DoGSS(within(t), g1, nfsclient.GSSSvcNone, call)
	if again := ran(t, "its retransmission under a new sequence number", rep, err); again != first {
		t.Errorf("the retransmission answered run %d, want the first reply's %d", again, first)
	}
	if ops := f.svc.Ops(); len(ops) != 1 {
		t.Errorf("a retransmission reached the service with %v, want the one Create", ops)
	}

	f.svc.Reset()
	xid = 0x7002
	call = create("reconnected")
	call.XID = &xid
	lost := client(t, s.addr)
	rep, err = lost.DoGSS(within(t), g1, nfsclient.GSSSvcNone, call)
	first = ran(t, "a CREATE on a connection then closed", rep, err)
	_ = lost.Close()
	next := client(t, s.addr)
	rep, err = next.DoGSS(within(t), g1, nfsclient.GSSSvcNone, call)
	if again := ran(t, "its retransmission on a new connection", rep, err); again != first {
		t.Errorf("the retransmission on a new connection answered run %d, want the first reply's %d", again, first)
	}
	if ops := f.svc.Ops(); len(ops) != 1 {
		t.Errorf("the retransmission on a new connection reached the service with %v, want the one Create", ops)
	}
	s.rows.take()
}
