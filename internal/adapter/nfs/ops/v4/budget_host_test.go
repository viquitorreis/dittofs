package v4

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/adapter"
	"github.com/cubbit/dittofs/pkg/adapter/settings"
	"github.com/cubbit/dittofs/pkg/metrics"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// The numbers of the budget tests, written from the RFCs and not read back from
// the code: the statuses (RFC 8881 section 15.1), the codes of the two test
// members, and the bytes a reply carries before its first result (the accepted
// RPC reply 24, the COMPOUND head with an empty tag 12), after SEQUENCE's own
// result of 44 (create_session.go's account of the floor).
const (
	statusRepTooBig        = 10066
	statusRepTooBigToCache = 10067
	statusTooManyOps       = 10070

	opSized    = 3  // OP_ACCESS, a code no row holds yet: a member that declares a size
	opReadish  = 25 // OP_READ: a member that clamps its own count
	opReadish2 = 26 // OP_READLINK: the same member under a row that does not clamp

	replyHead    = 24 + 12
	sequenceLen  = 44
	floorGrant   = replyHead + sequenceLen // the grant CREATE_SESSION may give at least: 80
	resultHeader = 8
	readOverhead = 8 // READ's eof word and its data's length word
)

// sizedArgs is the test member's argument: the bytes its reply is declared to
// take, which its row's Bound answers.
type sizedArgs struct{ Size uint32 }

func (a *sizedArgs) DecodeWire(b []byte, _ core.Version) (int, error) {
	if len(b) < 4 {
		return 0, core.ErrDecode
	}

	a.Size = binary.BigEndian.Uint32(b)

	return 4, nil
}

// readArgs is a READ-like member's argument: the count of bytes it asks.
type readArgs struct{ Count uint32 }

func (a *readArgs) DecodeWire(b []byte, _ core.Version) (int, error) {
	if len(b) < 4 {
		return 0, core.ErrDecode
	}

	a.Count = binary.BigEndian.Uint32(b)

	return 4, nil
}

// readRes is the READ-like member's result: eof false and Count bytes.
type readRes struct{ Count uint32 }

func (r *readRes) EncodeWire(_ core.Version, out *resources.Buf) error {
	// A member refused before it ran has no result to write.
	if r == nil {
		return nil
	}

	out.B = binary.BigEndian.AppendUint32(out.B, 0)
	out.B = binary.BigEndian.AppendUint32(out.B, r.Count)
	out.B = append(out.B, make([]byte, r.Count)...)

	return nil
}

func (r *readRes) MaxWire(core.Version) int { return readOverhead }
func (r *readRes) IsZero() bool             { return false }

// sizedRow is a member that declares size bytes, makes no call and counts
// the calls it was run for in ran.
func sizedRow(code uint32, name string, ran *atomic.Int32) *core.Op {
	row := core.Row[sizedArgs, void](code, name, core.NeedsSession,
		func(context.Context, *core.Request, sizedArgs) (void, error) {
			ran.Add(1)

			return void{}, nil
		},
		core.Hooks[sizedArgs]{
			Bound: func(_ *core.Request, a *sizedArgs, _ int) (int, bool) {
				return int(a.Size), true
			},
		})
	row.Versions = core.Range{First: 1, Last: lastMinor}

	return row
}

// readRow is a member that answers a READ's way: its hook clamps the count to
// what is left of the budget, MaxReply, which is the bytes its result may
// take, head included, and reports no byte where none fits.
func readRow(code uint32, name string, ran *atomic.Int32) *core.Op {
	row := core.Row[readArgs, readRes](code, name, core.NeedsSession,
		func(_ context.Context, _ *core.Request, a readArgs) (readRes, error) {
			ran.Add(1)

			return readRes(a), nil
		},
		core.Hooks[readArgs]{
			Bound: func(r *core.Request, a *readArgs, room int) (int, bool) {
				if st := r.State.(*protocol.State); st.Budgeted {
					room = st.MaxReply - resultHeader
				}

				room -= readOverhead
				if room < 1 {
					return 0, false
				}

				a.Count = min(a.Count, uint32(room)&^3)

				return readOverhead + int(a.Count), a.Count > 0
			},
		})
	row.Versions = core.Range{First: 1, Last: lastMinor}

	return row
}

// budgetServer is a node serving NFSv4 over a socket: the handlers over the
// in-memory service, the sessions' registry and the pipeline, the wiring of
// nfs.New, which package v4 cannot import.
type budgetServer struct {
	h *Handlers
	c *nfsclient.Client
}

// budgetNode serves the table with rows added to its members, before
// protocol.New reads it, and dials it.
func budgetNode(t *testing.T, rows ...*core.Op) *budgetServer {
	t.Helper()

	b := adaptertest.Budgets()

	// The session a test makes holds its charge on the Connection budget for as
	// long as the node lives, which is state and not a leak: every other budget
	// must be empty when the test ends.
	held := *b
	held.Connection = nil
	adaptertest.CheckLeaks(t, &held)

	d := adapter.Deps{VFS: memory.New(t), Budgets: b, Metrics: metrics.New("test", "test")}
	sessions := protocol.NewSessions(b, &clock{now: time.Now()}, &counter{})
	h := &Handlers{
		VFS: d.VFS,
		Callbacks: func(vfs.ClientID, vfs.Protocol) vfs.Callbacks {
			return &vfstest.Callbacks{}
		},
		Sessions: sessions,
		Server:   Server{Installation: installation, Node: [16]byte{1}},
	}

	ts := Table(h)
	members := ts.Ops[wire.ProcCompound].Members

	for _, row := range rows {
		if _, taken := members.Ops[row.Code]; taken {
			t.Fatalf("the members' table holds a row at %d: pick a code no row holds", row.Code)
		}

		members.Ops[row.Code] = row
	}

	st := settings.DefaultNFS()
	st.Versions = settings.VersionRange{Min: "4.0", Max: "4.2"}
	st.Port = 0
	st.Addrs = []netip.Addr{netip.MustParseAddr("127.0.0.1")}

	srv, err := core.NewServer(d, st, core.Listener{
		Services: []string{"nfs"},
		Network:  "tcp",
		Protocol: protocol.New(protocol.Tables{V4: ts}, b, sessions),
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := srv.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := srv.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)

	addr := srv.Addrs()[adapter.Socket{Service: "nfs", Network: "tcp"}][0]

	c, err := nfsclient.Dial(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = c.Close() })

	return &budgetServer{h: h, c: c}
}

// do sends one COMPOUND of minor version 1 holding ops, under tag, and answers
// the reply's results.
func (s *budgetServer) do(t *testing.T, tag string, ops ...[]byte) reply {
	t.Helper()

	body := append(opaque([]byte(tag)), words(1, uint32(len(ops)))...)
	for _, op := range ops {
		body = append(body, op...)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	rep, err := s.c.Do(ctx, nfsclient.Call{
		Prog: 100003, Vers: 4, Proc: 1, Cred: nfsclient.AuthSys(100, 100), Args: body,
	})
	if err != nil {
		t.Fatal(err)
	}

	return parseReply(t, rep.Body)
}

// session proposes a client, confirms it and answers the session it was given,
// of fore channel fore, in the slot's first sequence ID.
func (s *budgetServer) session(t *testing.T, fore []byte) [16]byte {
	t.Helper()

	got := s.do(t, "", append(words(opExchangeID), args("c1", verifier2, 0, spNone())...))
	if got.status != statusOK {
		t.Fatalf("EXCHANGE_ID is %d, want %d", got.status, statusOK)
	}

	member := got.raw[got.off:]
	a := ask{
		client: uint64(clientID(member)),
		seq:    field(member, offSeq),
		fore:   fore,
		back:   chanArgs(4096, 4096, 0, 2, 1),
		sec:    [][]byte{secNone()},
	}

	got = s.do(t, "", append(words(opCreateSession), a.bytes()...))
	if got.status != statusOK {
		t.Fatalf("CREATE_SESSION is %d, want %d", got.status, statusOK)
	}

	var id [16]byte
	copy(id[:], got.raw[got.off+offSession:])

	return id
}

// seqOp is SEQUENCE4args for the slot 0, cachethis as given.
func seqOp(id [16]byte, seq uint32, cache bool) []byte {
	b := append(words(opSequence), id[:]...)
	c := uint32(0)

	if cache {
		c = 1
	}

	return append(b, words(seq, 0, 0, c)...)
}

// sizedOp is one test member that declares size bytes.
func sizedOp(size uint32) []byte { return words(opSized, size) }

// readOp25 is one READ-like member that asks count bytes.
func readOp25(count uint32) []byte { return words(opReadish, count) }

// result is one member's result: its operation, its status and what follows.
type result struct {
	op, status uint32
	body       []byte
}

// reply is a COMPOUND's reply: its status, its results and the bytes it took.
type reply struct {
	status  uint32
	results []result
	raw     []byte
	off     int // where the first result starts
	total   int // the whole record, the accepted header included
}

// parseReply reads a reply that holds only the operations this file sends.
func parseReply(t *testing.T, b []byte) reply {
	t.Helper()

	r := reply{raw: b, total: wire.AcceptedLen + len(b)}
	if len(b) < 12 {
		t.Fatalf("a reply of %d bytes", len(b))
	}

	r.status = binary.BigEndian.Uint32(b)
	tag := int(binary.BigEndian.Uint32(b[4:]))
	off := 8 + tag + (4-tag%4)%4
	n := int(binary.BigEndian.Uint32(b[off:]))
	off += 4
	r.off = off

	for range n {
		res := result{
			op:     binary.BigEndian.Uint32(b[off:]),
			status: binary.BigEndian.Uint32(b[off+4:]),
		}
		off += 8
		size := 0

		if res.status == statusOK {
			switch res.op {
			case opSequence:
				size = sequenceLen - resultHeader
			case opReadish, opReadish2:
				size = 8 + int(binary.BigEndian.Uint32(b[off+4:]))
			case opExchangeID, opCreateSession:
				size = len(b) - off
			}
		}

		res.body = b[off : off+size]
		off += size

		r.results = append(r.results, res)
	}

	if off != len(b) {
		t.Fatalf("the reply has %d bytes past its results: %x", len(b)-off, b[off:])
	}

	return r
}

// statuses is the status of each result.
func (r reply) statuses() []uint32 {
	var s []uint32
	for _, res := range r.results {
		s = append(s, res.status)
	}

	return s
}

// want fails t unless the reply is the compound status and the result
// statuses given.
func (r reply) want(t *testing.T, status uint32, results ...uint32) {
	t.Helper()

	got := r.statuses()
	if r.status != status || len(got) != len(results) {
		t.Fatalf(
			"the reply is status %d, results %v; want status %d, results %v",
			r.status,
			got,
			status,
			results,
		)
	}

	for i := range results {
		if got[i] != results[i] {
			t.Fatalf(
				"the reply is status %d, results %v; want status %d, results %v",
				r.status,
				got,
				status,
				results,
			)
		}
	}
}

// fore is a one-slot fore channel of resp reply bytes, cached of them cached
// and ops operations.
func fore(resp, cached, ops uint32) []byte { return chanArgs(1<<20, resp, cached, ops, 1) }

// A member whose declared size passes the budget left is refused before it
// runs, with its status in its result and no member after it run, and every
// member before it, answered, keeps its effect: the budget is what is left of
// ca_maxresponsesize after SEQUENCE's reply, debited by each member's result
// head and its bound, so the last member that fits it exactly passes and the
// next byte is refused (RFC 8881 section 2.10.6.4: the reply may not pass
// ca_maxresponsesize; RFC 20 section 4.3).
//
// A grant of 1000 leaves 1000 - 80 - 8 = 912, one result head being kept in
// reserve for a member that is refused; the member of 100 debits 108, leaving
// 804; the one of 796 debits exactly 804.
func TestAMemberPastTheBudgetLeftIsRefusedBeforeItRuns(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(1000, 0, 8))

	got := n.do(t, "", seqOp(id, 1, false), sizedOp(100), sizedOp(796), sizedOp(1), sizedOp(1))
	got.want(t, statusRepTooBig, statusOK, statusOK, statusOK, statusRepTooBig)

	if got.total > 1000 {
		t.Errorf("the record is %d bytes, past the grant of 1000", got.total)
	}

	if ran.Load() != 2 {
		t.Errorf(
			"%d members ran, want 2: the two that fit, and none after the refused one",
			ran.Load(),
		)
	}

	// One byte more than the budget left is refused.
	ran.Store(0)

	n.do(t, "", seqOp(id, 2, false), sizedOp(100), sizedOp(797)).
		want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if ran.Load() != 1 {
		t.Errorf("%d members ran, want 1: the one that fits, not the one a byte over", ran.Load())
	}
}

// A row's wrapped Bound call allocates nothing, both before SEQUENCE has set
// a budget and after (the pipeline's allocation gate).
func TestTheWrappedBoundAllocatesNothing(t *testing.T) {
	var ran atomic.Int32

	row := wrapBound(sizedRow(opSized, "sized", &ran), false)

	inv, _, err := row.Decode(words(100), 1)
	if err != nil {
		t.Fatal(err)
	}

	for name, st := range map[string]*protocol.State{
		"no budget": {},
		"a budget":  {Budgeted: true, MaxReply: 1 << 30},
	} {
		r := &core.Request{Version: 1, State: st}

		if got := testing.AllocsPerRun(100, func() { _, _ = inv.Bound(r, 1<<20) }); got != 0 {
			t.Errorf("%s: a wrapped Bound call allocates %v times, want 0", name, got)
		}
	}
}

// A READ-like member reads the budget SEQUENCE left, which is what its hook
// may fill: asked more than a session's grant, it is answered every byte that
// fits and the whole record is exactly the grant, never past it (RFC 8881
// section 2.10.6.4; RFC 20 section 4.3). Of a grant of 512 KiB the accepted
// header, the compound head, SEQUENCE's result, the member's result head and
// its eof and length words take 24 + 12 + 44 + 8 + 8 = 96, and the 8 bytes kept
// in reserve for a refused member are not read.
func TestAReadReadsTheBudgetSequenceLeft(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(readRow(opReadish, "readish", &ran), true))
	id := n.session(t, fore(512<<10, 0, 8))

	got := n.do(t, "", seqOp(id, 1, false), readOp25(1<<20))
	got.want(t, statusOK, statusOK, statusOK)

	if count := binary.BigEndian.Uint32(got.results[1].body[4:]); count != 512<<10-96-8 {
		t.Errorf("the READ answered %d bytes, want %d", count, 512<<10-96-8)
	}

	if eof := binary.BigEndian.Uint32(got.results[1].body); eof != 0 {
		t.Errorf("eof is %d, want 0 for a count cut short", eof)
	}

	if got.total != 512<<10-8 {
		t.Errorf(
			"the record is %d bytes, want the grant of %d less the reserve",
			got.total,
			512<<10,
		)
	}
}

// What a member before the READ debited is gone from the budget the READ
// reads: the count is the remainder, with nothing subtracted twice (a grant of
// 2000, a member of 100 debiting 108).
func TestAReadReadsTheRemainderAfterAMemberDebited(t *testing.T) {
	var ran, reads atomic.Int32

	n := budgetNode(t,
		wrapBound(sizedRow(opSized, "sized", &ran), false),
		wrapBound(readRow(opReadish, "readish", &reads), true))
	id := n.session(t, fore(2000, 0, 8))

	got := n.do(t, "", seqOp(id, 1, false), sizedOp(100), readOp25(4000))
	got.want(t, statusOK, statusOK, statusOK, statusOK)

	want := 2000 - 80 - 8 - (8 + 100) - 8 - 8
	if count := binary.BigEndian.Uint32(got.results[2].body[4:]); int(count) != want&^3 {
		t.Errorf("the READ answered %d bytes, want %d", count, want&^3)
	}
}

// Under sa_cachethis a member past the cached size is refused before it runs.
// The status it is refused with is NFS4ERR_REP_TOO_BIG for now, not the
// NFS4ERR_REP_TOO_BIG_TO_CACHE RFC 8881 section 2.10.6.4 requires: core's
// Bound cannot yet say which budget refused. The test pins the interim, the
// refusal itself, and that the refused reply is kept, so its resend is
// answered from the slot and the member never runs.
func TestACachedMemberOverTheCachedSizeAnswersRepTooBigUntilBoundReturnsAnError(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(1<<20, 200, 8))

	// The cached budget is 200 - 80 = 120: a member of 200 debits 208.
	first := n.do(t, "", seqOp(id, 1, true), sizedOp(200))
	first.want(t, statusRepTooBig, statusOK, statusRepTooBig)

	resend := n.do(t, "", seqOp(id, 1, true), sizedOp(200))
	if !bytes.Equal(resend.raw, first.raw) {
		t.Errorf("the resend is %x, want the cached %x", resend.raw, first.raw)
	}

	if ran.Load() != 0 {
		t.Errorf("%d members ran, want none", ran.Load())
	}

	// Without sa_cachethis the same member fits the whole grant.
	ok := n.do(t, "", seqOp(id, 2, false), sizedOp(200))
	ok.want(t, statusOK, statusOK, statusOK)
}

// Under sa_cachethis the cached budget is debited by each member as the reply
// budget is: two members that each fit the cached size but not together, the
// second is refused before it runs; and the boundary, a member whose debit is
// exactly what is left of the cached size runs, one byte more is refused (RFC
// 8881 section 2.10.6.4). A cached size of 300 leaves 300 - 80 - 8 = 212: a member
// of 110 debits 118, twice 236; a member of 204 debits exactly 212.
func TestTheCachedBudgetIsDebitedByEachMemberAndHeldAtTheBoundary(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(1<<20, 300, 8))

	two := n.do(t, "", seqOp(id, 1, true), sizedOp(110), sizedOp(110))
	two.want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if ran.Load() != 1 {
		t.Errorf("%d members ran, want 1: the first, and not the one the debit refused", ran.Load())
	}

	ran.Store(0)

	n.do(t, "", seqOp(id, 2, true), sizedOp(204)).want(t, statusOK, statusOK, statusOK)

	if ran.Load() != 1 {
		t.Errorf(
			"%d members ran, want the one whose debit is exactly the cached size left",
			ran.Load(),
		)
	}

	ran.Store(0)

	n.do(t, "", seqOp(id, 3, true), sizedOp(205)).
		want(t, statusRepTooBig, statusOK, statusRepTooBig)

	if ran.Load() != 0 {
		t.Errorf("%d members ran, want none: one byte past the cached size left", ran.Load())
	}
}

// SEQUENCE's own reply is held to the cached size under sa_cachethis: a grant
// of exactly 80 bytes caches a lone SEQUENCE's reply, the 24 + 12 + 44 the
// floor's account gives, and its resend is answered from the slot; 79 is
// refused NFS4ERR_REP_TOO_BIG_TO_CACHE with nothing cached and the slot as it
// was, so the same sequence ID then runs (RFC 8881 section 2.10.6.4).
func TestSequenceIsHeldToTheCachedSize(t *testing.T) {
	t.Run("80 caches", func(t *testing.T) {
		n := budgetNode(t)
		id := n.session(t, fore(1<<20, floorGrant, 8))

		first := n.do(t, "", seqOp(id, 1, true))
		first.want(t, statusOK, statusOK)

		sess, _ := n.h.Sessions.Get(protocol.SessionID(id))
		if got, ok := sess.ReplyLen(0, 1); !ok || got != floorGrant {
			t.Errorf("the slot keeps %d bytes, %v, want %d", got, ok, floorGrant)
		}

		if resend := n.do(t, "", seqOp(id, 1, true)); !bytes.Equal(resend.raw, first.raw) {
			t.Errorf("the resend is %x, want %x", resend.raw, first.raw)
		}
	})

	t.Run("79 is refused", func(t *testing.T) {
		n := budgetNode(t)
		id := n.session(t, fore(1<<20, floorGrant-1, 8))

		n.do(t, "", seqOp(id, 1, true)).want(t, statusRepTooBigToCache, statusRepTooBigToCache)

		sess, _ := n.h.Sessions.Get(protocol.SessionID(id))
		if _, ok := sess.ReplyLen(0, 1); ok {
			t.Error("the slot keeps a reply, want none")
		}

		n.do(t, "", seqOp(id, 1, false)).want(t, statusOK, statusOK)
	})
}

// A session granted 8 operations refuses a COMPOUND of 9 at SEQUENCE, whose
// result is the only one and whose status the COMPOUND takes, before any
// member runs and with the slot as it was; the same sequence ID with 8 runs
// (RFC 8881 section 18.46.3, NFS4ERR_TOO_MANY_OPS).
func TestMoreOperationsThanTheSessionGrantsAreRefusedAtSequence(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(1<<20, 0, 8))

	ops := [][]byte{seqOp(id, 1, false)}
	for range 8 {
		ops = append(ops, sizedOp(1))
	}

	n.do(t, "", ops...).want(t, statusTooManyOps, statusTooManyOps)

	if ran.Load() != 0 {
		t.Errorf("%d members ran, want none", ran.Load())
	}

	got := n.do(t, "", ops[:8]...)
	got.want(
		t,
		statusOK,
		statusOK,
		statusOK,
		statusOK,
		statusOK,
		statusOK,
		statusOK,
		statusOK,
		statusOK,
	)

	if ran.Load() != 7 {
		t.Errorf("%d members ran, want the 7 of the compound of 8", ran.Load())
	}
}

// A member whose row clamps its own reply, a READ, is not followed by
// refusals for the bytes it left: the member after it passes where the same
// member after a row that does not clamp is refused (RFC 20 section 4.3, an
// operation after a READ is not refused NFS4ERR_REP_TOO_BIG). A grant of 1000
// leaves 920; the READ takes all of it.
func TestAMemberAfterAClampingRowIsNotRefused(t *testing.T) {
	var sized, clamps, plain atomic.Int32

	n := budgetNode(t,
		wrapBound(sizedRow(opSized, "sized", &sized), false),
		wrapBound(readRow(opReadish, "readish", &clamps), true),
		wrapBound(readRow(opReadish2, "readish2", &plain), false))
	id := n.session(t, fore(1000, 0, 8))

	n.do(t, "", seqOp(id, 1, false), readOp25(4000), sizedOp(1000)).
		want(t, statusOK, statusOK, statusOK, statusOK)

	if sized.Load() != 1 {
		t.Errorf("the member after the clamping row ran %d times, want 1", sized.Load())
	}

	n.do(t, "", seqOp(id, 2, false), words(opReadish2, 4000), sizedOp(1000)).
		want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if sized.Load() != 1 {
		t.Errorf(
			"the member after the row that does not clamp ran, %d runs, want 1 in all",
			sized.Load(),
		)
	}
}

// The grant at the floor, 80 bytes, carries a lone SEQUENCE and nothing more:
// a COMPOUND of more operations keeps one result head in reserve for the member
// a budget refuses, and 80 bytes leave no room for it, so SEQUENCE answers
// NFS4ERR_REP_TOO_BIG itself, which RFC 8881 section 2.10.6.4 lets a replier do.
// At 88 bytes the budget left is exactly 0, told from "no SEQUENCE ran": the
// member after it is refused before it runs and the record is the grant, not
// past it. A tag of 4 bytes makes the reply head 4 bytes longer, so a lone
// SEQUENCE no longer fits 80.
func TestTheFloorGrantLeavesZero(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(floorGrant, 0, 8))

	n.do(t, "", seqOp(id, 1, false), sizedOp(1)).want(t, statusRepTooBig, statusRepTooBig)
	n.do(t, "", seqOp(id, 1, false)).want(t, statusOK, statusOK)
	n.do(t, "abcd", seqOp(id, 2, false)).want(t, statusRepTooBig, statusRepTooBig)
	n.do(t, "", seqOp(id, 2, false)).want(t, statusOK, statusOK)

	zero := n.session(t, fore(floorGrant+wire.ResultHeadLen, 0, 8))
	got := n.do(t, "", seqOp(zero, 1, false), sizedOp(1))
	got.want(t, statusRepTooBig, statusOK, statusRepTooBig)

	if got.total != floorGrant+wire.ResultHeadLen {
		t.Errorf("the record is %d bytes, want the grant of %d", got.total, floorGrant+8)
	}

	if ran.Load() != 0 {
		t.Errorf("%d members ran, want none", ran.Load())
	}

	// Asked to cache, the refused SEQUENCE leaves the slot as it was: the same
	// sequence ID, without the tag, runs and is not answered the refusal again.
	kept := n.session(t, fore(floorGrant, floorGrant, 8))

	n.do(t, "abcd", seqOp(kept, 1, true)).want(t, statusRepTooBig, statusRepTooBig)
	n.do(t, "", seqOp(kept, 1, true)).want(t, statusOK, statusOK)
}

// A refused member still writes its result head, which no member's debit paid
// for, so the reply never passes the grant and, asked to cache, is kept whole:
// with a grant of 1000, a READ that leaves 4 bytes, 80 + 8 of the reserve
// aside, and a member after it that is refused, the record is 996 bytes, its
// resend is answered from the slot, and the READ is never run twice (RFC 8881
// section 2.10.6.4: the replier MUST cache a reply unless SEQUENCE refused).
func TestARefusedMembersHeadStaysInsideTheGrantAndTheCachedReplyIsKept(t *testing.T) {
	var ran, reads atomic.Int32

	n := budgetNode(t,
		wrapBound(sizedRow(opSized, "sized", &ran), false),
		wrapBound(readRow(opReadish, "readish", &reads), false))
	id := n.session(t, fore(1000, 1000, 8))

	first := n.do(t, "", seqOp(id, 1, true), readOp25(892), sizedOp(1))
	first.want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if first.total != 996 {
		t.Errorf("the record is %d bytes, want 996 inside the grant of 1000", first.total)
	}

	resend := n.do(t, "", seqOp(id, 1, true), readOp25(892), sizedOp(1))
	if !bytes.Equal(resend.raw, first.raw) {
		t.Errorf("the resend is %x, want the cached %x", resend.raw, first.raw)
	}

	if reads.Load() != 1 {
		t.Errorf("the READ ran %d times, want once", reads.Load())
	}
}

// The real table's own rows are held to the budget too: EXCHANGE_ID,
// CREATE_SESSION and ILLEGAL may follow SEQUENCE (RFC 8881 sections 18.35.3
// and 18.36.3 ask "only operation" only when no SEQUENCE comes before), so at
// a grant of 88, where 0 bytes are left, each is refused before it runs
// instead of passing ca_maxresponsesize unseen.
func TestTheRealTablesOwnRowsAreHeldToTheBudget(t *testing.T) {
	n := budgetNode(t)
	id := n.session(t, fore(floorGrant+wire.ResultHeadLen, 0, 8))

	a := ask{
		client: 1,
		seq:    1,
		fore:   fore(floorGrant+wire.ResultHeadLen, 0, 8),
		back:   chanArgs(4096, 4096, 0, 2, 1),
		sec:    [][]byte{secNone()},
	}

	exchange := append(words(opExchangeID), args("c2", verifier2, 0, spNone())...)
	create := append(words(opCreateSession), a.bytes()...)

	n.do(t, "", seqOp(id, 1, false), exchange).want(t, statusRepTooBig, statusOK, statusRepTooBig)
	n.do(t, "", seqOp(id, 2, false), create).want(t, statusRepTooBig, statusOK, statusRepTooBig)
	n.do(t, "", seqOp(id, 3, false), words(opIllegal)).
		want(t, statusRepTooBig, statusOK, statusRepTooBig)
}
