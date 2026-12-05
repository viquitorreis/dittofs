package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	v4 "github.com/cubbit/dittofs/internal/adapter/nfs/ops/v4"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/adapter"
	"github.com/cubbit/dittofs/pkg/adapter/settings"
	"github.com/cubbit/dittofs/pkg/metrics"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// The numbers the loopback rows read, from RFC 5531 section 9.2 and RFC 8881
// section 16.2, and the first and last member codes some minor version
// defines, of RFC 7530 section 16 and RFC 8276 section 8.
const (
	authBadVerf    = 3 // AUTH_BADVERF
	authDH         = 3 // the AUTH_DH flavour, which no server serves
	unknownAuth    = 99
	rpcMismatch    = 0  // the reject_stat RPC_MISMATCH
	opFirstDefined = 3  // OP_ACCESS
	opLastDefined  = 75 // OP_REMOVEXATTR
)

// mutatingRow is a table's one row, NULL: a handler whose one call is a Create
// on the service, so the Mutations record holds one entry for each call that
// reached it and none for a call the stages refused. The service's own answer
// is not the row's concern, only that the call was made.
func mutatingRow(mem *memory.Service) *core.Op {
	return core.Row[void, void](0, "null", core.NeedsNothing,
		func(ctx context.Context, r *core.Request, _ void) (void, error) {
			_, _ = mem.Create(
				ctx,
				r.Call,
				mem.Store.Root,
				[]byte("f"),
				vfs.CreateArgs{Kind: vfs.CreateRegular},
			)

			return void{}, nil
		})
}

// mutating serves the default tables but for NFSv3's, whose NULL is the
// mutating row, and NFSv4's COMPOUND, whose members gain it at code opSpare,
// over the range versions; it returns the service whose Mutations the row
// fills and the address to dial.
func mutating(t *testing.T, versions settings.VersionRange) (*memory.Service, netip.AddrPort) {
	t.Helper()
	d := leakChecked(t)
	mem := d.VFS.(*memory.Service)
	ts := tables(d, handlers(d))
	nfs3 := mutatingRow(mem)
	nfs3.Versions = core.Range{First: 3, Last: 3} // NFSv3's request carries version 3
	v3 := core.NewOpTable(ts.V3.Errors, false, nfs3)
	v3.Protocol = "nfs3"

	members := ts.V4.Ops[1].Members
	if _, taken := members.Ops[opSpare]; taken {
		t.Fatalf("the members' table holds a row at %d: pick a code no row holds", opSpare)
	}

	row := mutatingRow(mem)
	row.Code, row.Name = opSpare, "spare"
	members.Ops[opSpare] = row
	ts.V3 = v3

	srv, err := core.NewServer(d, nfsSettings(versions), core.Listener{
		Services: []string{
			"nfs",
			"mount",
			"nlm",
			"nsm",
		}, Network: "tcp", Protocol: protocol.New(ts, d.Budgets, nil, hostClock{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	start(t, srv)

	return mem, srv.Addrs()[adapter.Socket{Service: "nfs", Network: "tcp"}][0]
}

// within is a context that ends a few seconds from now: a hang guard for a
// call or a read, so a server that stops answering fails the test with the
// call's own message instead of holding the package to the test timeout.
func within(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	return ctx
}

// client dials addr with the scripted client, closed when the test ends.
func client(t *testing.T, addr netip.AddrPort) *nfsclient.Client {
	t.Helper()

	c, err := nfsclient.Dial(within(t), addr)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = c.Close()
	})

	return c
}

// expectReply fails t unless the call c sends under xid is answered want, to
// which it gives xid.
func expectReply(
	t *testing.T,
	name string,
	c *nfsclient.Client,
	xid uint32,
	call nfsclient.Call,
	want nfsclient.Reply,
) {
	t.Helper()

	call.XID, want.XID = &xid, xid

	got, err := c.Do(within(t), call)
	if err != nil {
		t.Errorf("%s: %v", name, err)
		return
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: answered %+v, want %+v", name, got, want)
	}
}

// ids is an AUTH_SYS body's fixed part, from its stamp to the group count:
// uid 1000, gid 1000 (RFC 5531 Appendix A).
func ids() []byte {
	return words(0, 0, 1000, 1000)
}

// refusedCredentials are RFC 21 section 13's five: a body cut inside a whole
// credential, one of 17 groups, one with a 256-byte machine name, AUTH_DH and
// a flavour no one defines.
func refusedCredentials() map[string]nfsclient.Auth {
	name256 := append(words(0, 256), make([]byte, 256)...)

	return map[string]nfsclient.Auth{
		"a truncated AUTH_SYS": {Flavour: authSys, Body: words(0, 0, 1000)},
		"17 groups": {
			Flavour: authSys,
			Body:    append(append(ids(), words(17)...), make([]byte, 17*4)...),
		},
		"a 256-byte name": {
			Flavour: authSys,
			Body:    append(name256, words(1000, 1000, 0)...),
		},
		"AUTH_DH":            {Flavour: authDH, Body: make([]byte, 8)},
		"an unknown flavour": {Flavour: unknownAuth},
	}
}

// Each of RFC 21 section 13's refused credentials, sent to a row whose one
// call is a Create, is answered AUTH_BADCRED and leaves the Mutations record
// empty: none is served as anonymous. The same call under AUTH_NONE reaches
// the row and leaves one entry, so an empty record is not an unreachable row.
func TestTheRefusedCredentialsRunNothing(t *testing.T) {
	mem, addr := mutating(t, allVersions)
	c := client(t, addr)

	xid := uint32(100)
	for name, cred := range refusedCredentials() {
		xid++
		expectReply(t, name, c, xid, nfsclient.Call{Prog: progNFS, Vers: 3, Cred: cred},
			nfsclient.Reply{Denied: true, Stat: authBadCred})

		if ops := mem.Ops(); len(ops) != 0 {
			t.Errorf("%s: the service served %v, want nothing", name, ops)
		}
	}

	expectReply(t, "AUTH_NONE", c, 200, nfsclient.Call{Prog: progNFS, Vers: 3}, nfsclient.Reply{})

	if ops := mem.Ops(); !reflect.DeepEqual(ops, []vfs.Op{vfs.OpCreate}) {
		t.Errorf("an AUTH_NONE call made %v, want one Create", ops)
	}
}

// compound is a COMPOUND of minor version 0 whose one member is code, with no
// arguments of its own (RFC 7530 section 16.2): its tag of no bytes, the minor
// version, the count and the member's code.
func compound(code uint32) []byte {
	return words(0, 0, 1, code)
}

// opSpare is the lowest member code some minor version defines that no row
// of NFSv4's default members' table holds, where a test installs a row of its
// own, moving off a code once a row lands there; spareMembers takes codes
// from the last down, so the two meet only once one code is left.
var opSpare = func() uint32 {
	members := v4.Table(&v4.Handlers{}).Ops[procCompound].Members
	for code := uint32(opFirstDefined); code <= opLastDefined; code++ {
		if _, taken := members.Ops[code]; !taken {
			return code
		}
	}
	panic("the members' table holds a row at every defined code")
}()

// standInMembers are the codes and names of NFSv4.2's LAYOUTSTATS and
// LAYOUTERROR, whose rows answer NFS4ERR_NOTSUPP and which no test that puts
// a stand-in member calls (RFC 7862 section 15): once too few defined codes
// are free of rows, a stand-in member takes one, its real row removed first.
var standInMembers = []struct {
	code uint32
	name string
}{{65, "LAYOUTSTATS"}, {64, "LAYOUTERROR"}}

// standIn answers the first stand-in code members still holds its real row
// at, that row removed, and false once a test's row holds each.
func standIn(members *core.OpTable) (uint32, bool) {
	for _, m := range standInMembers {
		if row, taken := members.Ops[m.code]; taken && row.Name == m.name {
			delete(members.Ops, m.code)
			return m.code, true
		}
	}

	return 0, false
}

// spareMembers answers n member codes some minor version defines that no row
// of members holds, from the last down, then the stand-ins. A member reaches
// a test's row only at a defined code, any other being read as OP_ILLEGAL,
// and every defined code is one a row will serve, so the test takes
// whichever are free when it runs and moves off a code once a row lands there.
func spareMembers(t *testing.T, members *core.OpTable, n int) []uint32 {
	t.Helper()
	var spare []uint32
	for code := uint32(opLastDefined); code >= opFirstDefined && len(spare) < n; code-- {
		if _, taken := members.Ops[code]; !taken {
			spare = append(spare, code)
		}
	}

	for len(spare) < n {
		code, ok := standIn(members)
		if !ok {
			break
		}

		spare = append(spare, code)
	}
	if len(spare) < n {
		t.Fatalf("the members' table holds a row at all but %d defined codes, want %d spare", len(spare), n)
	}
	return spare
}

// The refusals of a call's header, over a socket, run nothing and are answered
// as RFC 5531 and RFC 21 section 11.5 say, whichever the range: under the
// default range, RPC version 3, a credential of 401 bytes, an AUTH_SYS
// verifier and NFS version 2; under 4.x alone, NFS version 3 and MOUNT, the
// range read from the settings and not the connection. Each fixture then makes
// one valid call to the row that mutates, which leaves one entry.
func TestTheHeaderRefusalsOverLoopback(t *testing.T) {
	t.Run("the default range", func(t *testing.T) {
		mem, addr := mutating(t, allVersions)

		c := client(t, addr)
		if err := c.Send(words(300, 0, 3, progNFS, 3, 0, 0, 0, 0, 0)); err != nil { // RPC version 3
			t.Fatal(err)
		}

		if got, err := c.Read(within(t)); err != nil ||
			!bytes.Equal(got, words(300, 1, 1, rpcMismatch, 2, 2)) {
			t.Errorf("RPC version 3 answered %x, %v, want RPC_MISMATCH 2 to 2", got, err)
		}

		for i, tc := range []struct {
			name string
			call nfsclient.Call
			want nfsclient.Reply
		}{
			{"a credential of 401 bytes", nfsclient.Call{
				Prog: progNFS, Vers: 3,
				Cred: nfsclient.Auth{Flavour: authSys, Body: make([]byte, 401)},
			}, nfsclient.Reply{Stat: garbageArgs}},
			{"an AUTH_SYS verifier", nfsclient.Call{
				Prog: progNFS, Vers: 3, Verf: nfsclient.Auth{Flavour: authSys},
			}, nfsclient.Reply{Denied: true, Stat: authBadVerf}},
			{
				"NFS version 2",
				nfsclient.Call{Prog: progNFS, Vers: 2},
				nfsclient.Reply{Stat: progMismatch, Low: 3, High: 4},
			},
		} {
			expectReply(t, tc.name, c, uint32(301+i), tc.call, tc.want)
		}

		if ops := mem.Ops(); len(ops) != 0 {
			t.Errorf("the refused calls made %v, want nothing", ops)
		}

		expectReply(
			t,
			"a valid NFS v3 call",
			c,
			310,
			nfsclient.Call{Prog: progNFS, Vers: 3},
			nfsclient.Reply{},
		)

		if ops := mem.Ops(); !reflect.DeepEqual(ops, []vfs.Op{vfs.OpCreate}) {
			t.Errorf("the valid call made %v, want one Create", ops)
		}
	})
	t.Run("the 4.x range", func(t *testing.T) {
		mem, addr := mutating(t, only4)
		c := client(t, addr)
		expectReply(t, "NFS version 3", c, 320, nfsclient.Call{Prog: progNFS, Vers: 3},
			nfsclient.Reply{Stat: progMismatch, Low: 4, High: 4})
		expectReply(
			t,
			"MOUNT",
			c,
			321,
			nfsclient.Call{Prog: progMount, Vers: 3},
			nfsclient.Reply{Stat: progUnavail},
		)

		if ops := mem.Ops(); len(ops) != 0 {
			t.Errorf("the refused calls made %v, want nothing", ops)
		}

		expectReply(t, "a valid COMPOUND", c, 322,
			nfsclient.Call{Prog: progNFS, Vers: 4, Proc: 1, Args: compound(opSpare)},
			nfsclient.Reply{Body: words(0, 0, 1, opSpare, 0)})

		if ops := mem.Ops(); !reflect.DeepEqual(ops, []vfs.Op{vfs.OpCreate}) {
			t.Errorf("the valid COMPOUND made %v, want one Create", ops)
		}
	})
}

// A record of seven bytes, too short to hold a transaction ID and a message
// type, closes the connection with nothing answered: the client's Read ends
// with io.EOF (RFC 21 section 11.5). It guards core's close of a connection
// whose record does not decode a header (the drop in pipeline.go's serve) and
// the client's reading of that close; the stage's own refusal is held by
// TestTheNonCalls.
func TestASevenByteRecordCloses(t *testing.T) {
	_, addr := mutating(t, allVersions)

	c := client(t, addr)
	if err := c.Send(make([]byte, 7)); err != nil {
		t.Fatal(err)
	}

	if got, err := c.Read(within(t)); err != io.EOF {
		t.Errorf("Read answered %x, %v, want io.EOF", got, err)
	}
}

// A call written as two fragments by Write is answered as the same call sent
// whole by Send: the client adds no record mark of its own to what it writes.
func TestTwoFragmentsAnswerAsOne(t *testing.T) {
	_, addr := mutating(t, allVersions)
	c := client(t, addr)

	null := call(7, progNFS, 3, 0, none)
	if err := c.Send(null); err != nil {
		t.Fatal(err)
	}

	whole, err := c.Read(within(t))
	if err != nil {
		t.Fatalf("Read of the whole call: %v", err)
	}

	if err := c.Write(fragments(null, 2)); err != nil {
		t.Fatal(err)
	}

	split, err := c.Read(within(t))
	if err != nil {
		t.Fatalf("Read of the fragmented call: %v", err)
	}

	if want := accepted(7, 0); !bytes.Equal(whole, want) || !bytes.Equal(split, whole) {
		t.Errorf("whole answered %x, in two fragments %x, want both %x", whole, split, want)
	}
}

// The offsets of CREATE_SESSION's result inside a COMPOUND's reply (RFC 8881
// section 18.36.1), after EXCHANGE_ID's own: the member's operation and
// status, then the session ID, the sequence ID, the flags and the fore
// channel's attributes.
const (
	replySeqID      = replyMember + 16 // EXCHANGE_ID's eir_sequenceid
	replySession    = replyMember + 8
	replyCreateSeq  = replySession + 16
	replyCreateFlag = replyCreateSeq + 4
	replyForeSlots  = replyCreateFlag + 4 + 20
	opCreateSession = 43
	createReplyLen  = replyMember + 8 + 16 + 8 + 56
)

// createSessionCall is a COMPOUND of minor version 1 holding the one
// CREATE_SESSION of client cl and sequence ID seq, asking one slot of each
// channel and a callback under AUTH_NONE, under AUTH_SYS uid.
func createSessionCall(uid uint32, cl uint64, seq uint32) nfsclient.Call {
	args := binary.BigEndian.AppendUint64(nil, cl)
	args = append(args, words(seq, 0)...)
	args = append(args, words(0, 1<<20, 1<<20, 4096, 8, 1, 0)...) // the fore channel
	args = append(args, words(0, 4096, 4096, 0, 2, 1, 0)...)      // the back channel
	args = append(args, words(0x40000000, 1, 0)...)               // one AUTH_NONE callback

	return nfsclient.Call{
		Prog: progNFS,
		Vers: 4,
		Proc: 1,
		Cred: nfsclient.AuthSys(uid, uid),
		Args: append(words(0, 1, 1, opCreateSession), args...),
	}
}

// A client that proposes with EXCHANGE_ID and confirms with CREATE_SESSION
// over a socket is answered a session of the node New builds: the handlers
// New serves carry the registry, so the confirm finds its proposal and the
// session is held. A server built over bare handlers would answer a fault
// to the same bytes.
func TestCreateSessionOverTheWire(t *testing.T) {
	adaptertest.CheckLeaks(t, nil)

	d := adapter.Deps{
		VFS:     memory.New(t),
		Budgets: adaptertest.Budgets(),
		Metrics: metrics.New("test", "test"),
	}
	srv := serve(t, d, nfsSettings(only4))
	c := client(t, srv.Addrs()[adapter.Socket{Service: "nfs", Network: "tcp"}][0])

	rep, err := c.Do(within(t), exchangeIDCall(t, 100))
	if err != nil {
		t.Fatal(err)
	}

	cl := binary.BigEndian.Uint64(rep.Body[replyClientID:])
	seq := binary.BigEndian.Uint32(rep.Body[replySeqID:])

	rep, err = c.Do(within(t), createSessionCall(100, cl, seq))
	if err != nil {
		t.Fatal(err)
	}

	b := rep.Body
	if len(b) != createReplyLen ||
		binary.BigEndian.Uint32(b[replyStatus:]) != 0 ||
		binary.BigEndian.Uint32(b[replyOp:]) != opCreateSession ||
		binary.BigEndian.Uint32(b[replyOpStatus:]) != 0 {
		t.Fatalf(
			"the reply is %x, want CREATE_SESSION answered NFS4_OK in %d bytes",
			b,
			createReplyLen,
		)
	}

	if got := binary.BigEndian.Uint32(b[replyCreateSeq:]); got != seq {
		t.Errorf("csr_sequence is %d, want %d", got, seq)
	}

	if got := binary.BigEndian.Uint32(b[replyForeSlots:]); got != 1 {
		t.Errorf("the fore channel has %d slots, want the 1 asked", got)
	}

	if allZero(b[replySession : replySession+16]) {
		t.Error("the session ID is zero, want one drawn")
	}
}

// allZero reports whether every byte of b is zero.
func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}

	return true
}

// The numbers the tests below read, from RFC 5531 section 9, RFC 7530
// section 13 and RFC 8881 section 15.1.2.4.
const (
	serverFault = 10006 // NFS3ERR_SERVERFAULT and NFS4ERR_SERVERFAULT
	nfs4Moved   = 10019 // NFS4ERR_MOVED
	authTooWeak = 5     // AUTH_TOOWEAK
)

// Each row of these tables answers through the running server from a table row
// returning its sentinel, so no service call runs and the sentinels reach the
// table's rows as they are: this table holds nothing pending that core could
// swap them against (one mutating call per handler, and none here). The
// refused flavour and the four statuses the row answers at its table's fault
// or at AUTH_TOOWEAK are answered on one connection;
// ErrMoved and ErrDraining answer nothing; and NFSv4's members answer inside
// a COMPOUND. On the version 4 table's procedures 2 to 7, whose result has no
// place for a status, the four fault statuses drop out of the reply, so only
// the unmapped counter guards their rows (RFC 5531 section 9;
// RFC 8881 section 15; RFC 21 sections 10 and 11.5).
func TestEachNewRowAnswersThroughTheServer(t *testing.T) {
	d := leakChecked(t)
	mem := d.VFS.(*memory.Service)
	ts := tables(d, handlers(d))

	// refusals is one row per sentinel at code on, each named for its
	// answer, unique in the table it lands in, its handler returning the
	// sentinel itself.
	type refusal struct {
		name string
		err  error
	}
	// A row's name is unique over the server, so each list carries its
	// table's prefix.
	refusals := func(prefix string, code uint32, versions core.Range, rs []refusal) []*core.Op {
		rows := make([]*core.Op, len(rs))
		for i, f := range rs {
			r := core.Row[void, void](code+uint32(i), prefix+"_"+f.name, core.NeedsNothing,
				func(context.Context, *core.Request, void) (void, error) {
					return void{}, f.err
				})
			r.Versions = versions
			rows[i] = r
		}

		return rows
	}
	everyMinor := core.Range{First: 0, Last: 2} // as ops/v4's own rows name it

	// The version 3 family's rows: a refused flavour, the four at the fault
	// and the two that answer nothing, one program each.
	family := []refusal{
		{"wrong_security", vfs.ErrWrongSecurity},
		{"not_last", core.ErrNotLast},
		{"too_many_pending", core.ErrTooManyPending},
		{"cancelled", core.ErrCancelled},
		{"failed_logon", vfs.ErrLogonFailure},
		{"moved", core.ErrMoved},
		{"draining", core.ErrDraining},
	}
	v3 := core.NewOpTable(
		ts.V3.Errors,
		false,
		refusals("v3", 10, core.Range{First: 3, Last: 3}, family)...)
	v3.Protocol = "nfs3"
	mount := core.NewOpTable(
		ts.Mount.Errors,
		false,
		refusals("mount", 10, core.Range{First: 3, Last: 3}, family)...)
	mount.Protocol = "nfs3"
	nlm := core.NewOpTable(
		ts.NLM.Errors,
		false,
		refusals("nlm", 10, core.Range{First: 4, Last: 4}, family)...)
	nlm.Protocol = "nfs3"
	nsm := core.NewOpTable(
		ts.NSM.Errors,
		false,
		refusals("nsm", 10, core.Range{First: 1, Last: 1}, family)...)
	nsm.Protocol = "nfs3"
	ts.V3, ts.Mount, ts.NLM, ts.NSM = v3, mount, nlm, nsm

	// NFSv4's members: the four at the fault, ErrMoved over DELEGRETURN, whose
	// row answers NFS4ERR_MOVED, ErrMoved over RENEW, outside that row's
	// operation list, and ErrDraining, which answer nothing. Each takes a code
	// of its own, whose real row, if it has one, is removed first: the moves
	// DELEGRETURN's and RENEW's, the four at the fault and ErrDraining those
	// of NFSv4.2's CLONE and the four xattr operations, which this test never
	// calls (RFC 7862 section 15, RFC 8276 section 8). Too few defined codes
	// are left free of rows to take spare ones instead.
	const (
		opDelegReturn    = 8  // OP_DELEGRETURN
		opNotLast        = 75 // OP_REMOVEXATTR
		opCancelled      = 74 // OP_LISTXATTRS
		opFailedLogon    = 73 // OP_SETXATTR
		opTooManyPending = 72 // OP_GETXATTR
		opDraining       = 71 // OP_CLONE
	)
	members := ts.V4.Ops[1].Members

	var rows []*core.Op
	for _, at := range []struct {
		code uint32
		rs   []refusal
	}{
		{opNotLast, []refusal{{"not_last", core.ErrNotLast}}},
		{opCancelled, []refusal{{"cancelled", core.ErrCancelled}}},
		{opFailedLogon, []refusal{{"failed_logon", vfs.ErrLogonFailure}}},
		{opTooManyPending, []refusal{{"too_many_pending", core.ErrTooManyPending}}},
		{opDelegReturn, []refusal{{"moved_over_delegreturn", core.ErrMoved}}},
		{opRenew, []refusal{{"moved_over_renew", core.ErrMoved}}},
		{opDraining, []refusal{{"draining", core.ErrDraining}}},
	} {
		delete(members.Ops, at.code) // the real row the test's row replaces
		rows = append(rows, refusals("member", at.code, everyMinor, at.rs)...)
	}
	for _, r := range rows {
		if _, taken := members.Ops[r.Code]; taken {
			t.Fatalf("the members' table already holds a row at %d: give each of the test's members a code of its own", r.Code)
		}

		members.Ops[r.Code] = r
	}

	// The version 4 table's procedures 2 to 7, reached as calls apart from COMPOUND.
	for _, r := range refusals("proc", 2, everyMinor, []refusal{
		{"not_last", core.ErrNotLast},
		{"too_many_pending", core.ErrTooManyPending},
		{"cancelled", core.ErrCancelled},
		{"failed_logon", vfs.ErrLogonFailure},
		{"moved", core.ErrMoved},
		{"draining", core.ErrDraining},
	}) {
		if _, taken := ts.V4.Ops[r.Code]; taken {
			t.Fatalf("the version 4 table holds a row at %d: pick a code no row holds", r.Code)
		}

		ts.V4.Ops[r.Code] = r
	}

	srv, err := core.NewServer(d, nfsSettings(allVersions), core.Listener{
		Services: []string{
			"nfs",
			"mount",
			"nlm",
			"nsm",
		}, Network: "tcp", Protocol: protocol.New(ts, d.Budgets, nil, hostClock{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	start(t, srv)

	c := dial(t, srv)
	for _, tc := range []struct {
		name       string
		call, want []byte
	}{
		{
			"NFSv3's refused flavour", call(10, progNFS, 3, 10, none),
			words(10, 1, 1, 1, authTooWeak),
		},
		{"NFSv3's not last", call(11, progNFS, 3, 11, none), accepted(11, 0, serverFault)},
		{"NFSv3's too many pending", call(12, progNFS, 3, 12, none), accepted(12, 0, serverFault)},
		{"NFSv3's cancelled", call(13, progNFS, 3, 13, none), accepted(13, 0, serverFault)},
		{"NFSv3's failed logon", call(14, progNFS, 3, 14, none), accepted(14, 0, serverFault)},
		{
			"MOUNT's refused flavour", call(20, progMount, 3, 10, none),
			words(20, 1, 1, 1, authTooWeak),
		},
		{"MOUNT's not last", call(21, progMount, 3, 11, none), accepted(21, systemErr)},
		{"MOUNT's too many pending", call(22, progMount, 3, 12, none), accepted(22, systemErr)},
		{"MOUNT's cancelled", call(23, progMount, 3, 13, none), accepted(23, systemErr)},
		{"MOUNT's failed logon", call(24, progMount, 3, 14, none), accepted(24, systemErr)},
		{"NLM's refused flavour", call(30, progNLM, 4, 10, none), words(30, 1, 1, 1, authTooWeak)},
		{"NLM's not last", call(31, progNLM, 4, 11, none), accepted(31, systemErr)},
		{"NLM's too many pending", call(32, progNLM, 4, 12, none), accepted(32, systemErr)},
		{"NLM's cancelled", call(33, progNLM, 4, 13, none), accepted(33, systemErr)},
		{"NLM's failed logon", call(34, progNLM, 4, 14, none), accepted(34, systemErr)},
		{"NSM's refused flavour", call(40, progNSM, 1, 10, none), words(40, 1, 1, 1, authTooWeak)},
		{"NSM's not last", call(41, progNSM, 1, 11, none), accepted(41, systemErr)},
		{"NSM's too many pending", call(42, progNSM, 1, 12, none), accepted(42, systemErr)},
		{"NSM's cancelled", call(43, progNSM, 1, 13, none), accepted(43, systemErr)},
		{"NSM's failed logon", call(44, progNSM, 1, 14, none), accepted(44, systemErr)},
		{
			"an NFSv4 member's not last", call(50, progNFS, 4, 1, none, compound(opNotLast)...),
			accepted(50, 0, serverFault, 0, 1, opNotLast, serverFault),
		},
		{
			"an NFSv4 member's too many pending", call(51, progNFS, 4, 1, none, compound(opTooManyPending)...),
			accepted(51, 0, serverFault, 0, 1, opTooManyPending, serverFault),
		},
		{
			"an NFSv4 member's cancelled", call(52, progNFS, 4, 1, none, compound(opCancelled)...),
			accepted(52, 0, serverFault, 0, 1, opCancelled, serverFault),
		},
		{
			"an NFSv4 member's failed logon", call(53, progNFS, 4, 1, none, compound(opFailedLogon)...),
			accepted(53, 0, serverFault, 0, 1, opFailedLogon, serverFault),
		},
		{
			"an NFSv4 member's moved over DELEGRETURN",
			call(54, progNFS, 4, 1, none, compound(opDelegReturn)...),
			accepted(54, 0, nfs4Moved, 0, 1, opDelegReturn, nfs4Moved),
		},
		// Procedure 2's result has no place for a status, so the header's
		// accepted answer closes the reply: the fault rows are guarded by the
		// unmapped counter.
		{
			"NFSv4's procedure 2 not last, its status dropped",
			call(60, progNFS, 4, 2, none), accepted(60, 0),
		},
		{
			"NFSv4's procedure 3 too many pending, its status dropped",
			call(61, progNFS, 4, 3, none), accepted(61, 0),
		},
		{
			"NFSv4's procedure 4 cancelled, its status dropped",
			call(62, progNFS, 4, 4, none), accepted(62, 0),
		},
		{
			"NFSv4's procedure 5 failed logon, its status dropped",
			call(63, progNFS, 4, 5, none), accepted(63, 0),
		},
	} {
		if got := ask(t, c, tc.call); !bytes.Equal(got, tc.want) {
			t.Errorf("%s: answered %x, want %x", tc.name, got, tc.want)
		}
	}

	// The calls that answer nothing, each on its own connection, which answers
	// the refused flavour after its silence. No clock can be injected into a
	// TCP read, so the read's deadline is the assertion that nothing is
	// answered.
	silence := []struct {
		name string
		call []byte
	}{
		{"NFSv3's moved", call(70, progNFS, 3, 15, none)},
		{"NFSv3's draining", call(71, progNFS, 3, 16, none)},
		{"MOUNT's moved", call(72, progMount, 3, 15, none)},
		{"MOUNT's draining", call(73, progMount, 3, 16, none)},
		{"NLM's moved", call(74, progNLM, 4, 15, none)},
		{"NLM's draining", call(75, progNLM, 4, 16, none)},
		{"NSM's moved", call(76, progNSM, 1, 15, none)},
		{"NSM's draining", call(77, progNSM, 1, 16, none)},
		{"an NFSv4 member's moved over RENEW", call(78, progNFS, 4, 1, none, compound(opRenew)...)},
		{"an NFSv4 member's draining", call(79, progNFS, 4, 1, none, compound(opDraining)...)},
		{"NFSv4's procedure 6 moved", call(80, progNFS, 4, 6, none)},
		{"NFSv4's procedure 7 draining", call(81, progNFS, 4, 7, none)},
	}
	silents := make([]net.Conn, len(silence))

	// Every call is written first and the twelve reads run side by side under
	// one deadline, so the silences wait out 2 s once instead of twelve times
	// in a row. A read that runs after the deadline passed would fail at once
	// even with an answer queued, so none waits on another.
	for i, tc := range silence {
		silents[i] = dial(t, srv)

		if _, err := silents[i].Write(fragments(tc.call, 1)); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)

	type heard struct {
		n   int
		err error
	}

	heards := make([]heard, len(silence))

	var wg sync.WaitGroup

	for i := range silence {
		wg.Add(1)

		go func() {
			defer wg.Done()

			var b [256]byte

			if err := silents[i].SetReadDeadline(deadline); err != nil {
				heards[i].err = err

				return
			}

			heards[i].n, heards[i].err = silents[i].Read(b[:])
		}()
	}

	wg.Wait()

	for i, tc := range silence {
		silent := silents[i]

		if !errors.Is(heards[i].err, os.ErrDeadlineExceeded) {
			t.Errorf("%s: %d bytes %v, want nothing", tc.name, heards[i].n, heards[i].err)
			continue // the connection is derailed by the answer itself
		}

		if err := silent.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatal(err)
		}

		got := ask(t, silent, call(82, progNFS, 3, 10, none))

		want := words(82, 1, 1, 1, authTooWeak)

		if !bytes.Equal(got, want) {
			t.Errorf("%s: answered %x after its silence, want %x", tc.name, got, want)
		}
	}

	for _, label := range []string{"nfs3", "nfs4"} {
		if got := recorded(t, d.Metrics, "adapter_unmapped_errors_total", label); got != 0 {
			t.Errorf("%v unmapped errors under %s, want none", got, label)
		}
	}

	if ops := mem.Ops(); len(ops) != 0 {
		t.Errorf("the refusal rows called the service %d times, want none", len(ops))
	}
}

// A COMPOUND whose member needs the current filehandle answers
// NFS4ERR_NOFILEHANDLE in the member's result and as the COMPOUND's status,
// the tag echoed, the call the hand-written vector rfc-nfs4-nofh-call, an
// ACCESS with no filehandle put (RFC 8881 sections 15.1.2.5 and 18.1; RFC 21
// section 11.5). The row maps the refusal without reaching the service, so
// nothing is counted unmapped.
func TestACompoundWithNoFilehandleAnswersNoFileHandle(t *testing.T) {
	d := leakChecked(t)
	mem := d.VFS.(*memory.Service)
	ts := tables(d, handlers(d))

	srv, err := core.NewServer(d, nfsSettings(allVersions), core.Listener{
		Services: []string{
			"nfs",
			"mount",
			"nlm",
			"nsm",
		}, Network: "tcp", Protocol: protocol.New(ts, d.Budgets, nil, hostClock{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	start(t, srv)

	want := golden(t, "rfc-nfs4-nofh-reply")

	if got := ask(t, dial(t, srv), golden(t, "rfc-nfs4-nofh-call")); !bytes.Equal(got, want) {
		t.Errorf("the COMPOUND answered %x, want %x", got, want)
	}

	if got := recorded(t, d.Metrics, "adapter_unmapped_errors_total", "nfs4"); got != 0 {
		t.Errorf("%v unmapped errors under nfs4, want none", got)
	}

	if ops := mem.Ops(); len(ops) != 0 {
		t.Errorf("the row called the service %d times, want none", len(ops))
	}
}
