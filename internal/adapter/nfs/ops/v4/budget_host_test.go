package v4

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/metrics"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// The numbers of the budget tests, written from the RFCs and not read back from
// the code: the statuses (RFC 8881 section 15.1), and the bytes a reply
// carries before its first result (the accepted RPC reply 24, the COMPOUND
// head with an empty tag 12), after SEQUENCE's own result of 44
// (create_session.go's account of the floor).
const (
	statusRepTooBig        = 10066
	statusRepTooBigToCache = 10067
	statusTooManyOps       = 10070

	replyHead    = 24 + 12
	sequenceLen  = 44
	floorGrant   = replyHead + sequenceLen // the grant CREATE_SESSION may give at least: 80
	resultHeader = 8
	readOverhead = 8 // READ's eof word and its data's length word

	putFHLen       = wire.ResultHeadLen                // PUTFH's result is its head alone
	readResultHead = wire.ResultHeadLen + readOverhead // READ's result before its data

	readGrant = 512 << 10
	// readFits is the data a grant of readGrant leaves a READ after SEQUENCE and
	// PUTFH.
	readFits = readGrant - replyHead - sequenceLen - putFHLen - readResultHead

	// getattrLen is a GETATTR of the type and the size past its result head: the
	// bitmap's count and its one word, the values' length, the type and the size.
	getattrLen = 2*wire.XDRUnit + wire.XDRUnit + wire.XDRUnit + wire.XDRHyper
	// getattrFits is the least grant, or cached size, that runs PUTFH and that
	// GETATTR after SEQUENCE, with the head kept for a refused member's own.
	getattrFits = replyHead + sequenceLen + putFHLen + wire.ResultHeadLen + getattrLen + wire.ResultHeadLen

	// readdirGrant is a session's reply size for the READDIR tests, and readdirRoom
	// the maxcount it leaves a READDIR after SEQUENCE and PUTFH: READDIR's bound is
	// its maxcount, and its result head and the head kept for a refused member's
	// own come out of the grant too.
	readdirGrant = 4096
	readdirRoom  = readdirGrant - replyHead - sequenceLen - putFHLen - wire.ResultHeadLen - wire.ResultHeadLen
)

// The codes of the test members: a member that declares a size, one that
// clamps its own count, and the same member under a row that does not clamp,
// each at a code some minor version defines and no row of the table holds.
var opSized, opReadish, opReadish2 = spareCodes()

// standIns are the codes of NFSv4.2's LAYOUTSTATS and LAYOUTERROR, whose
// rows answer NFS4ERR_NOTSUPP and which no budget test calls (RFC 7862
// section 15): once too few defined codes are free of rows, a test member
// takes one, its real row replaced.
var standIns = []uint32{opLayoutStats, opLayoutError}

// spareCodes answers three codes some minor version defines that no row of
// the members' table holds, from the last down, then the stand-ins. A member
// reaches a test's row only at a defined code, any other being read as
// OP_ILLEGAL, and every defined code is one a row will serve, so the tests
// take whichever are free and move off a code once a row lands there.
func spareCodes() (uint32, uint32, uint32) {
	members := Table(&Handlers{}).Ops[wire.ProcCompound].Members
	var spare []uint32
	for code := uint32(opLast); code >= opFirst && len(spare) < 3; code-- {
		if _, taken := members.Ops[code]; !taken {
			spare = append(spare, code)
		}
	}

	for _, code := range standIns {
		if len(spare) < 3 {
			spare = append(spare, code)
		}
	}
	if len(spare) < 3 {
		panic("the members' table holds a row at all but " + strconv.Itoa(len(spare)) + " defined codes, want 3 spare")
	}
	return spare[0], spare[1], spare[2]
}

// sizedArgs is the test member's argument: the bytes its reply is declared to
// take, which its row's Bound answers.
type sizedArgs struct {
	Size uint32
}

func (a *sizedArgs) DecodeWire(b []byte, _ core.Version) (int, error) {
	if len(b) < 4 {
		return 0, core.ErrDecode
	}

	a.Size = binary.BigEndian.Uint32(b)

	return 4, nil
}

// readishArgs is a READ-like member's argument: the count of bytes it asks.
type readishArgs struct {
	Count uint32
}

func (a *readishArgs) DecodeWire(b []byte, _ core.Version) (int, error) {
	if len(b) < 4 {
		return 0, core.ErrDecode
	}

	a.Count = binary.BigEndian.Uint32(b)

	return 4, nil
}

// readishRes is the READ-like member's result: eof false and Count bytes.
type readishRes struct {
	Count uint32
}

func (r *readishRes) EncodeWire(_ core.Version, out *resources.Buf) error {
	// A member refused before it ran has no result to write.
	if r == nil {
		return nil
	}

	out.B = binary.BigEndian.AppendUint32(out.B, 0)
	out.B = binary.BigEndian.AppendUint32(out.B, r.Count)
	out.B = append(out.B, make([]byte, r.Count)...)

	return nil
}

func (r *readishRes) MaxWire(core.Version) int { return readOverhead }
func (r *readishRes) IsZero() bool             { return false }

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
// its room, in which core counts every member's result head, lowered by what
// the session's grant falls short of the cap, and reports no byte where none
// fits.
func readRow(code uint32, name string, ran *atomic.Int32) *core.Op {
	row := core.Row[readishArgs, readishRes](code, name, core.NeedsSession,
		func(_ context.Context, _ *core.Request, a readishArgs) (readishRes, error) {
			ran.Add(1)

			return readishRes(a), nil
		},
		core.Hooks[readishArgs]{
			Bound: func(r *core.Request, a *readishArgs, room int) (int, bool) {
				if st := r.State.(*protocol.State); st.Budgeted {
					room -= wire.MaxRecord - st.Grant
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

// budgetClock is the wall clock the protocol takes as an input; no budget test
// reads it.
type budgetClock struct{}

func (budgetClock) Now() time.Time {
	return time.Now()
}

func (budgetClock) Elapsed() time.Duration {
	return time.Since(budgetStart)
}

// budgetStart is where budgetClock's monotonic reading counts from.
var budgetStart = time.Now()

// budgetServer is a node serveLoop started and a scripted client dialled to it.
type budgetServer struct {
	*loopNode
	c *nfsclient.Client
}

// another dials the same node again: a second connection, bound to no session.
func (s *budgetServer) another(t *testing.T) *budgetServer {
	t.Helper()

	return &budgetServer{loopNode: s.loopNode, c: s.dial(t)}
}

// budgetNode serves the table with rows added to its members, before
// protocol.New reads it, and dials it.
func budgetNode(t *testing.T, rows ...*core.Op) *budgetServer {
	t.Helper()

	mem := memory.New(t)

	return budgetNodeOver(t, mem, mem, rows...)
}

// budgetNodeOver is budgetNode with svc, a wrapper of mem, as the node's
// service.
func budgetNodeOver(t *testing.T, svc vfs.Service, mem *memory.Service, rows ...*core.Op) *budgetServer {
	t.Helper()

	b := adaptertest.Budgets()

	// The session a test makes holds its charge on the Connection budget for as
	// long as the node lives, which is state and not a leak: every other budget
	// must be empty when the test ends.
	held := *b
	held.Connection = nil
	adaptertest.CheckLeaks(t, &held)

	n := serveLoopOver(t, b, svc, mem, func(h *Handlers) *core.OpTable {
		ts := Table(h)
		members := ts.Ops[wire.ProcCompound].Members

		for _, row := range rows {
			if _, taken := members.Ops[row.Code]; taken && !slices.Contains(standIns, row.Code) {
				t.Fatalf("the members' table holds a row at %d: pick a code no row holds", row.Code)
			}

			members.Ops[row.Code] = row
		}

		return ts
	})

	return &budgetServer{loopNode: n, c: n.dial(t)}
}

// do sends one COMPOUND of minor version 1 holding ops, under tag, and answers
// the reply's results.
func (s *budgetServer) do(t *testing.T, tag string, ops ...[]byte) reply {
	t.Helper()

	return parseReply(t, s.send(t, 1, tag, ops...))
}

// send sends one COMPOUND of the minor version given holding ops, under tag,
// and answers the bytes of its reply.
func (s *budgetServer) send(t *testing.T, minor uint32, tag string, ops ...[]byte) []byte {
	t.Helper()

	body := append(opaque([]byte(tag)), words(minor, uint32(len(ops)))...)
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

	return rep.Body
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

// readishOp is one READ-like member that asks count bytes.
func readishOp(count uint32) []byte { return words(opReadish, count) }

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

// parseReply reads a reply that holds only the operations this file sends. A
// successful EXCHANGE_ID, CREATE_SESSION, GETATTR or READDIR result is taken as
// the rest of the reply, so it must be the last.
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
				size = readOverhead + int(binary.BigEndian.Uint32(b[off+wire.XDRUnit:])) // after eof
			case codeRead:
				data := int(binary.BigEndian.Uint32(b[off+wire.XDRUnit:])) // after eof
				size = readOverhead + data + wire.Pad(data)
			case opExchangeID, opCreateSession, codeGetAttr, codeReadDir:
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

		got := testing.AllocsPerRun(100, func() {
			_, _ = inv.Bound(r, 1<<20)
		})
		if got != 0 {
			t.Errorf("%s: a wrapped Bound call allocates %v times, want 0", name, got)
		}
	}
}

// A READ-like member reads what the session's grant leaves, which is what its
// hook may fill: asked more than a session's grant, it is answered every byte
// that fits and the whole record is exactly the grant, never past it (RFC 8881
// section 2.10.6.4; RFC 20 section 4.3). Of a grant of 512 KiB the accepted
// header, the compound head, SEQUENCE's result, the member's result head and
// its eof and length words take 24 + 12 + 44 + 8 + 8 = 96.
func TestAReadReadsTheBudgetSequenceLeft(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(readRow(opReadish, "readish", &ran), true))
	id := n.session(t, fore(512<<10, 0, 8))

	got := n.do(t, "", seqOp(id, 1, false), readishOp(1<<20))
	got.want(t, statusOK, statusOK, statusOK)

	if count := binary.BigEndian.Uint32(got.results[1].body[4:]); count != 512<<10-96 {
		t.Errorf("the READ answered %d bytes, want %d", count, 512<<10-96)
	}

	if eof := binary.BigEndian.Uint32(got.results[1].body); eof != 0 {
		t.Errorf("eof is %d, want 0 for a count cut short", eof)
	}

	if got.total != 512<<10 {
		t.Errorf("the record is %d bytes, want the grant of %d", got.total, 512<<10)
	}
}

// What a member before the READ takes is gone from the room the READ reads:
// the count is the remainder, with nothing subtracted twice (a grant of 2000, a
// member declaring 100, and a result head for each of the two members).
func TestAReadReadsTheRemainderAfterAMemberDebited(t *testing.T) {
	var ran, reads atomic.Int32

	n := budgetNode(t,
		wrapBound(sizedRow(opSized, "sized", &ran), false),
		wrapBound(readRow(opReadish, "readish", &reads), true))
	id := n.session(t, fore(2000, 0, 8))

	got := n.do(t, "", seqOp(id, 1, false), sizedOp(100), readishOp(4000))
	got.want(t, statusOK, statusOK, statusOK, statusOK)

	want := 2000 - 80 - 100 - 2*8 - 8
	if count := binary.BigEndian.Uint32(got.results[2].body[4:]); int(count) != want&^3 {
		t.Errorf("the READ answered %d bytes, want %d", count, want&^3)
	}
}

// Under sa_cachethis a member past the cached size is refused before it runs,
// NFS4ERR_REP_TOO_BIG_TO_CACHE (RFC 8881 section 2.10.6.4), and the refused
// reply is kept, so its resend is answered from the slot and the member never
// runs. A member the grant cannot hold either is NFS4ERR_REP_TOO_BIG, cached
// or not: the grant is judged first.
func TestACachedMemberOverTheCachedSizeAnswersRepTooBigToCache(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(1<<20, 200, 8))

	// The cached budget is 200 - 80 = 120: a member of 200 debits 208.
	first := n.do(t, "", seqOp(id, 1, true), sizedOp(200))
	first.want(t, statusRepTooBigToCache, statusOK, statusRepTooBigToCache)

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

	// A member over the grant too is refused for the grant, cached or not.
	small := n.session(t, fore(300, 200, 8))
	n.do(t, "", seqOp(small, 1, true), sizedOp(400)).
		want(t, statusRepTooBig, statusOK, statusRepTooBig)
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
	two.want(t, statusRepTooBigToCache, statusOK, statusOK, statusRepTooBigToCache)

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
		want(t, statusRepTooBigToCache, statusOK, statusRepTooBigToCache)

	if ran.Load() != 0 {
		t.Errorf("%d members ran, want none: one byte past the cached size left", ran.Load())
	}
}

// SEQUENCE's own reply is held to the cached size under sa_cachethis: a grant
// of exactly 80 bytes caches a lone SEQUENCE's reply, the 24 + 12 + 44 the
// floor's account gives, and its resend is answered from the slot; 79 and 10 are
// each refused NFS4ERR_REP_TOO_BIG_TO_CACHE with nothing cached and the slot as it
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

	for _, cached := range []uint32{floorGrant - 1, 10} {
		t.Run(fmt.Sprintf("%d is refused", cached), func(t *testing.T) {
			n := budgetNode(t)
			id := n.session(t, fore(1<<20, cached, 8))

			n.do(t, "", seqOp(id, 1, true)).want(t, statusRepTooBigToCache, statusRepTooBigToCache)

			sess, _ := n.h.Sessions.Get(protocol.SessionID(id))
			if _, ok := sess.ReplyLen(0, 1); ok {
				t.Error("the slot keeps a reply, want none")
			}

			n.do(t, "", seqOp(id, 1, false)).want(t, statusOK, statusOK)
		})
	}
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

// A COMPOUND over the session's operation count binds no connection to the
// session: SEQUENCE counts the operations before it binds, so a connection that
// sent only the refused compound is still unbound, and binds when it sends one
// that fits (RFC 8881 section 18.46.3).
func TestARefusedCompoundBindsNoConnection(t *testing.T) {
	var ran atomic.Int32

	n := budgetNode(t, wrapBound(sizedRow(opSized, "sized", &ran), false))
	id := n.session(t, fore(1<<20, 0, 8))
	sess, _ := n.h.Sessions.Get(protocol.SessionID(id))
	other := n.another(t)

	ops := [][]byte{seqOp(id, 1, false)}
	for range 8 {
		ops = append(ops, sizedOp(1))
	}

	conns := n.h.Sessions.Conns(sess)

	other.do(t, "", ops...).want(t, statusTooManyOps, statusTooManyOps)

	if got := n.h.Sessions.Conns(sess); got != conns {
		t.Errorf("the session lists %d connections after the refused compound, want %d", got, conns)
	}

	other.do(t, "", ops[:2]...).want(t, statusOK, statusOK, statusOK)

	if got := n.h.Sessions.Conns(sess); got != conns+1 {
		t.Errorf("the session lists %d connections after one that fits, want %d", got, conns+1)
	}
}

// A member whose row clamps its own reply, a READ, is not followed by
// refusals for the bytes it left, and the whole reply stays within the grant: the
// READ's hook lowers its room by what the grant falls short of the cap and by
// the heads of the members after SEQUENCE, so the members after it run and the
// record is at most 1000 (RFC 21 section 2.3, RFC 20 section 4.3). A member
// whose bound the grant cannot hold refuses the READ itself, before the READ or
// any member after it runs, whether or not its row clamps: the clamp flag no
// longer changes that result.
func TestAMemberAfterAClampingRowIsNotRefused(t *testing.T) {
	var sized, clamps, plain atomic.Int32

	n := budgetNode(t,
		wrapBound(sizedRow(opSized, "sized", &sized), false),
		wrapBound(readRow(opReadish, "readish", &clamps), true),
		wrapBound(readRow(opReadish2, "readish2", &plain), false))
	id := n.session(t, fore(1000, 0, 8))

	first := n.do(t, "", seqOp(id, 1, false), readishOp(4000), sizedOp(1), sizedOp(1))
	first.want(t, statusOK, statusOK, statusOK, statusOK, statusOK)

	if first.total > 1000 {
		t.Errorf("the record is %d bytes, past the grant of 1000", first.total)
	}

	if sized.Load() != 2 {
		t.Errorf("the members after the clamping row ran %d times, want 2", sized.Load())
	}

	n.do(t, "", seqOp(id, 2, false), words(opReadish2, 4000), sizedOp(1000)).
		want(t, statusRepTooBig, statusOK, statusRepTooBig)

	if sized.Load() != 2 {
		t.Errorf(
			"a member ran after the READ was refused, %d runs in all, want the 2 of the first call",
			sized.Load(),
		)
	}
}

// A clamping row lowers its reply to the grant alone: under sa_cachethis the
// cached size is still debited by it, and a member after it that passes what is
// left of the cached size is refused before it runs, so the reply is never kept
// as uncached (RFC 8881 section 2.10.6.4). A cached size of 300 leaves
// 300 - 88 = 212 after SEQUENCE (24 + 12 + 44, and 8 kept for a refused member's
// head): a READ of 40 debits 8 + 8 + 40 = 56, leaving 156, and a member of 160
// debits 168.
func TestAMemberAfterAClampingRowIsHeldToTheCachedSize(t *testing.T) {
	var sized, clamps atomic.Int32

	n := budgetNode(t,
		wrapBound(sizedRow(opSized, "sized", &sized), false),
		wrapBound(readRow(opReadish, "readish", &clamps), true))
	id := n.session(t, fore(1<<20, 300, 8))

	n.do(t, "", seqOp(id, 1, true), readishOp(40), sizedOp(160)).
		want(t, statusRepTooBigToCache, statusOK, statusOK, statusRepTooBigToCache)

	if clamps.Load() != 1 || sized.Load() != 0 {
		t.Errorf(
			"the READ ran %d times and the member %d, want 1 and 0: the member passes the cached size left",
			clamps.Load(), sized.Load(),
		)
	}

	n.do(t, "", seqOp(id, 2, true), readishOp(40), sizedOp(148)).
		want(t, statusOK, statusOK, statusOK, statusOK)
}

// A clamping READ is held to the cached size by its own check: the READ asks
// 4000 bytes under a cached size of 300 that leaves 212 after SEQUENCE, so it is
// refused before it runs, and the byte-identical resend answers the same from
// the slot.
func TestAClampingReadAloneIsHeldToTheCachedSize(t *testing.T) {
	var clamps atomic.Int32

	n := budgetNode(t, wrapBound(readRow(opReadish, "readish", &clamps), true))
	id := n.session(t, fore(1<<20, 300, 8))

	first := n.do(t, "", seqOp(id, 1, true), readishOp(4000))
	first.want(t, statusRepTooBigToCache, statusOK, statusRepTooBigToCache)

	if clamps.Load() != 0 {
		t.Errorf("the READ ran %d times, want 0", clamps.Load())
	}

	if resend := n.do(t, "", seqOp(id, 1, true), readishOp(4000)); !bytes.Equal(resend.raw, first.raw) {
		t.Errorf("the resend is %x, want %x", resend.raw, first.raw)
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

	first := n.do(t, "", seqOp(id, 1, true), readishOp(892), sizedOp(1))
	first.want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if first.total != 996 {
		t.Errorf("the record is %d bytes, want 996 inside the grant of 1000", first.total)
	}

	resend := n.do(t, "", seqOp(id, 1, true), readishOp(892), sizedOp(1))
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

// Table holds the Bound hook of every row of its members' table to the budget
// (RFC 20 section 4.3), so no member escapes the grant. A wrapped row's Decode is
// wrapBound's closure, under whatever number inlining gives it where Table
// calls wrapBound itself, as it does for READ.
func TestTableWrapsEveryMemberRowsBound(t *testing.T) {
	members := Table(&Handlers{}).Ops[wire.ProcCompound].Members

	if len(members.Ops) == 0 {
		t.Fatal("the members' table holds no row")
	}

	for code, row := range members.Ops {
		name := runtime.FuncForPC(reflect.ValueOf(row.Decode).Pointer()).Name()

		if !strings.Contains(name, "wrapBound.func") {
			t.Errorf("row %s (%d) decodes through %q, want wrapBound's closure",
				row.Name, code, name)
		}
	}
}

// budgetFile makes a file of size bytes of pattern in the node's service and answers
// its handle and its bytes.
func budgetFile(t *testing.T, n *budgetServer, size int) (vfs.Handle, []byte) {
	t.Helper()

	mem := n.h.VFS.(*memory.Service)
	mem.OpenToEveryone(t)

	made, err := mem.Create(t.Context(), mem.Admin(), mem.Store.Root, []byte("f"), vfs.CreateArgs{
		Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644),
	})
	if err != nil {
		t.Fatal(err)
	}

	data := pattern(size)
	owner := vfs.Anonymous(made.Handle)

	if _, err := mem.Write(t.Context(), mem.Admin(), owner, 0, data, vfs.FileSync); err != nil {
		t.Fatal(err)
	}

	return made.Handle, data
}

// readCountOp is READ of count bytes from the start of the file, under the anonymous
// stateid.
func readCountOp(count uint32) []byte {
	anonymous := make([]byte, wire.XDRUnit+len(stateid4{}.Other))

	return append(words(codeRead), readArgsOf(anonymous, 0, count)...)
}

// getattrOp is GETATTR of the type and the size.
func getattrOp() []byte {
	return append(words(codeGetAttr), bitmap(bitType, bitSize)...)
}

// shortened is what adapter_reads_shortened_total counts, over every label.
func shortened(t *testing.T, m *metrics.Registry) float64 {
	t.Helper()

	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}

	var sum float64

	for _, mf := range mfs {
		if mf.GetName() == "dittofs_adapter_reads_shortened_total" {
			for _, mt := range mf.GetMetric() {
				sum += mt.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// The real READ is held to the session's reply size: a session of 512 KiB asked
// 1 MiB of a file of 1 MiB answers the file's first 524184 bytes, eof false, in a
// record of exactly 524288, the accepted header, the compound head, SEQUENCE's
// result, the PUTFH result head and the READ's head, eof word and length word
// taking 24 + 12 + 44 + 8 + 8 + 4 + 4 = 104 from it, and the short read is counted
// once (RFC 8881 section 2.10.6.4; RFC 20 section 4.3).
func TestTheRealReadIsShortenedToTheSessionsReplySize(t *testing.T) {
	n := budgetNode(t)
	h, data := budgetFile(t, n, 1<<20)
	id := n.session(t, fore(readGrant, 0, 8))

	got := n.do(t, "", seqOp(id, 1, false), putFHOp(h), readCountOp(1<<20))
	got.want(t, statusOK, statusOK, statusOK, statusOK)

	body := got.results[2].body
	if eof := binary.BigEndian.Uint32(body); eof != 0 {
		t.Errorf("eof is %d, want 0 for a read cut short", eof)
	}

	if count := binary.BigEndian.Uint32(body[wire.XDRUnit:]); count != readFits { // after eof
		t.Errorf("the READ answered %d bytes, want %d", count, readFits)
	}

	if !bytes.Equal(body[readOverhead:], data[:readFits]) {
		t.Errorf("the READ's bytes are not the file's first %d", readFits)
	}

	if got.total != readGrant {
		t.Errorf("the record is %d bytes, want the grant of %d", got.total, readGrant)
	}

	if c := shortened(t, n.m); c != 1 {
		t.Errorf("adapter_reads_shortened_total is %v, want 1", c)
	}
}

// A GETATTR whose reply the session's grant cannot hold is refused before it runs,
// NFS4ERR_REP_TOO_BIG: its bound is 24 for a type and a size, its result head 8 and
// PUTFH's 8, with SEQUENCE's 80 and the head kept for a refused member's own 8, so
// a grant of 127 refuses it and 128 runs it (RFC 8881 section 2.10.6.4; RFC 20
// section 4.3).
func TestAGetattrTheGrantCannotHoldIsRefusedBeforeItRuns(t *testing.T) {
	n := budgetNode(t)
	h, _ := budgetFile(t, n, 10)
	faults := vfstest.Faults(n.h.VFS)
	n.h.VFS = faults

	refused := n.session(t, fore(getattrFits-1, 0, 8))

	faults.Fail(vfs.OpGetAttr, vfs.ErrIO)

	n.do(t, "", seqOp(refused, 1, false), putFHOp(h), getattrOp()).
		want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if unfired := faults.Disarm(); !slices.Equal(unfired, []vfs.Op{vfs.OpGetAttr}) {
		t.Errorf("GETATTR ran: the faults left are %v, want [GetAttr]", unfired)
	}

	if c := shortened(t, n.m); c != 0 {
		t.Errorf("adapter_reads_shortened_total is %v after a refusal, want 0", c)
	}

	fits := n.session(t, fore(getattrFits, 0, 8))

	got := n.do(t, "", seqOp(fits, 1, false), putFHOp(h), getattrOp())
	got.want(t, statusOK, statusOK, statusOK, statusOK)

	if got.total > getattrFits {
		t.Errorf("the record is %d bytes, past the grant of %d", got.total, getattrFits)
	}
}

// The same GETATTR under sa_cachethis is held to the cached size: a cached size
// of 127 refuses it NFS4ERR_REP_TOO_BIG_TO_CACHE before it runs and 128 runs it,
// in a session whose grant holds it either way (RFC 8881 section 2.10.6.4).
func TestAGetattrTheCachedSizeCannotHoldIsRefusedBeforeItRuns(t *testing.T) {
	n := budgetNode(t)
	h, _ := budgetFile(t, n, 10)
	faults := vfstest.Faults(n.h.VFS)
	n.h.VFS = faults

	refused := n.session(t, fore(1<<20, getattrFits-1, 8))

	faults.Fail(vfs.OpGetAttr, vfs.ErrIO)

	n.do(t, "", seqOp(refused, 1, true), putFHOp(h), getattrOp()).
		want(t, statusRepTooBigToCache, statusOK, statusOK, statusRepTooBigToCache)

	if unfired := faults.Disarm(); !slices.Equal(unfired, []vfs.Op{vfs.OpGetAttr}) {
		t.Errorf("GETATTR ran: the faults left are %v, want [GetAttr]", unfired)
	}

	fits := n.session(t, fore(1<<20, getattrFits, 8))

	got := n.do(t, "", seqOp(fits, 1, true), putFHOp(h), getattrOp())
	got.want(t, statusOK, statusOK, statusOK, statusOK)

	if got.total > getattrFits {
		t.Errorf("the record is %d bytes, past the cached size of %d", got.total, getattrFits)
	}
}

// readdirOp is READDIR from the start of the directory, asking for the type
// and the size of each entry, with maxcount as its reply size.
func readdirOp(maxcount uint32) []byte {
	return append(words(codeReadDir), readdirCall(0, 0, maxcount, bitType, bitSize)...)
}

// A READDIR whose maxcount the session's grant cannot hold is refused before it
// runs, NFS4ERR_REP_TOO_BIG, while SEQUENCE and PUTFH answer OK: its bound is its
// maxcount, whatever the room, so a maxcount of readdirRoom runs and one byte more
// is refused (RFC 8881 section 2.10.6.4; RFC 20 section 4.3).
func TestAReaddirTheGrantCannotHoldIsRefusedBeforeItRuns(t *testing.T) {
	n := budgetNode(t)
	budgetFile(t, n, 10)
	root := n.h.VFS.(*memory.Service).Store.Root
	faults := vfstest.Faults(n.h.VFS)
	n.h.VFS = faults

	sess := n.session(t, fore(readdirGrant, 0, 8))

	faults.Fail(vfs.OpReadDir, vfs.ErrIO)

	n.do(t, "", seqOp(sess, 1, false), putFHOp(root), readdirOp(readdirRoom+1)).
		want(t, statusRepTooBig, statusOK, statusOK, statusRepTooBig)

	if unfired := faults.Disarm(); !slices.Equal(unfired, []vfs.Op{vfs.OpReadDir}) {
		t.Errorf("READDIR ran: the faults left are %v, want [ReadDir]", unfired)
	}

	if c := shortened(t, n.m); c != 0 {
		t.Errorf("adapter_reads_shortened_total is %v after a refusal, want 0", c)
	}

	got := n.do(t, "", seqOp(sess, 2, false), putFHOp(root), readdirOp(readdirRoom))
	got.want(t, statusOK, statusOK, statusOK, statusOK)

	if got.total > readdirGrant {
		t.Errorf("the record is %d bytes, past the grant of %d", got.total, readdirGrant)
	}
}
