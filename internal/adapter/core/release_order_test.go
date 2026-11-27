package core_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/testproto"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/pkg/adapter"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// countedFlow tracks the requests whose place is held.
type countedFlow struct {
	core.FlowControl
	mu   sync.Mutex
	held map[core.Header]bool
}

func (f *countedFlow) Admit(ctx context.Context, h core.Header) (func(), error) {
	release, err := f.FlowControl.Admit(ctx, h)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	f.held[h] = true
	f.mu.Unlock()

	return func() {
		f.mu.Lock()
		delete(f.held, h)
		f.mu.Unlock()
		release()
	}, nil
}

// places is how many requests' places are held.
func (f *countedFlow) places() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.held)
}

func (f *countedFlow) holds(h core.Header) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.held[h]
}

// orderedReplay counts the replies stored, and those stored after the place
// of their request was released, and keeps the bytes of the last one.
type orderedReplay struct {
	core.ReplayCache
	flow   *countedFlow
	stored atomic.Int32
	late   atomic.Int32
	mu     sync.Mutex
	last   []byte
}

func (o *orderedReplay) Store(h core.Header, reply *resources.Buf) {
	o.stored.Add(1)

	if !o.flow.holds(h) {
		o.late.Add(1)
	}

	o.mu.Lock()
	o.last = append(o.last[:0], reply.B...)
	o.mu.Unlock()

	o.ReplayCache.Store(h, reply)
}

// sameKept requires the reply kept for a cancelled compound to read as want,
// the same compound answered whole: the same status in its head, and the same
// operation and status in each result. Their bodies, which hold the handle of
// the file each send made, differ between two sends. Where delayed is set, the
// last result and the head are the delay, which the cancel gave the member after
// the last that ran, in place of the error the whole compound ends at.
func sameKept(t *testing.T, got, want []byte, what string, delayed bool) {
	t.Helper()

	if len(got) < headerLen || len(want) < headerLen {
		t.Fatalf("the kept reply is %d bytes, %d for %s, too few for a message",
			len(got), len(want), what)
	}

	gh, grs, err := testproto.Results(got[headerLen:])
	if err != nil {
		t.Fatalf("reading the kept reply %x: %v", got, err)
	}

	wh, wrs, err := testproto.Results(want[headerLen:])
	if err != nil {
		t.Fatalf("reading %s %x: %v", what, want, err)
	}

	if delayed {
		wh.Status = testproto.StatusDelay
		wrs[len(wrs)-1].Status = testproto.StatusDelay
	}

	if gh.Status != wh.Status || len(grs) != len(wrs) {
		t.Fatalf("the kept reply is %d with %d results, want %d with %d of %s",
			gh.Status, len(grs), wh.Status, len(wrs), what)
	}

	for i := range grs {
		if grs[i].Op != wrs[i].Op || grs[i].Status != wrs[i].Status {
			t.Errorf("result %d of the kept reply is operation %d status %d, want %d and %d of %s",
				i, grs[i].Op, grs[i].Status, wrs[i].Op, wrs[i].Status, what)
		}
	}
}

// cacheableEcho is a Router declared in the test that makes the Echo row
// Cacheable, so a request alone is stored, which the protocol's one other
// Cacheable row, the Create, reaches only inside a chain.
type cacheableEcho struct {
	core.Router
	once sync.Once
}

func (r *cacheableEcho) Route(
	h core.Header, prev *core.Request,
) (*core.OpTable, *core.Request, error) {
	tb, req, err := r.Router.Route(h, prev)
	if err == nil {
		r.once.Do(func() { tb.Ops[testproto.OpEcho].Cacheable = true })
	}

	return tb, req, err
}

// ordered serves messages whose replies are stored through o, over a flow that
// counts the places held.
func ordered(t *testing.T, o *orderedReplay) *served {
	t.Helper()

	return newServedOn(t, 1<<20, adapter.Deps{}, func(p core.Protocol) core.Protocol {
		return edited{p, func(st *core.Stages) {
			o.flow = &countedFlow{FlowControl: core.NewCapped(), held: map[core.Header]bool{}}
			st.Flow = o.flow
			o.ReplayCache = st.Replay
			st.Replay = o
			st.Router = &cacheableEcho{Router: st.Router}
		}}
	})
}

// A reply is kept before its request's place is released, for a request alone
// and a compound: a retransmission that finds the place free then finds the
// reply, and is never run again (RFC 20 §4.7).
func TestAReplyIsKeptBeforeItsPlaceIsReleased(t *testing.T) {
	adaptertest.CheckLeaks(t, nil)

	o := &orderedReplay{}
	s := ordered(t, o)

	s.serve(s.fhThenCreate(1, "a")...)

	if st := s.statuses(); len(st) != 2 || st[1] != testproto.StatusOK {
		t.Fatalf("the chain's Create is answered %v", st)
	}

	s.serve(testproto.Msg{
		Op: testproto.OpEcho, Version: 1, ID: 5, Credits: 1, Payload: []byte("a"),
	})

	if r := s.read(); r.Status != testproto.StatusOK {
		t.Fatalf("the Echo is answered %+v", r)
	}

	s.compound(2,
		testproto.Msg{Op: testproto.OpPutFH, Handle: s.root},
		testproto.Msg{Op: testproto.OpCreate, Name: "b"},
	)

	if st, _ := s.results(); st != testproto.StatusOK {
		t.Fatalf("the compound's Create is answered %d", st)
	}

	if n := o.stored.Load(); n != 3 {
		t.Fatalf("%d replies stored, want the Create's, the Echo's and the compound's", n)
	}

	if n := o.late.Load(); n != 0 {
		t.Errorf("%d replies stored after their request's place was released, want none", n)
	}
}

// A compound the connection's close cancels after a member ran and answered is
// still encoded, into the reply it reserved, and kept for its retry, though no
// byte of it is sent: a retry on a new connection is then answered it, and
// never makes the file again (RFC 20 §6.5, §4.7). The Create is held until the
// close has cancelled the request, then answers whole.
func TestACompoundTheCloseCancelsAfterAMemberRanIsKeptUnsent(t *testing.T) {
	keptUnsent(t)
}

// The same, with a member after the Create that its table lacks: the cancelled
// compound is ended after the Create, the later member answered once, as the
// table maps a delay, and not again for the code it lacks.
func TestACancelledCompoundIsEndedBeforeAMemberItCannotDecode(t *testing.T) {
	keptUnsent(t, testproto.Msg{Op: 99})
}

// keptUnsent runs the compound of a PutFH, a Create and the members after them,
// with the close cancelling it once the Create answers, and checks it is kept
// whole and sent to no one.
func keptUnsent(t *testing.T, after ...testproto.Msg) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		o := &orderedReplay{}
		s := ordered(t, o)
		put := testproto.Msg{Op: testproto.OpPutFH, Handle: s.root}

		members := func(name string) []testproto.Msg {
			return append([]testproto.Msg{put, {Op: testproto.OpCreate, Name: name}}, after...)
		}

		s.compound(1, members("whole")...)

		if len(after) == 0 {
			if st, _ := s.results(); st != testproto.StatusOK {
				t.Fatalf("the compound's Create is answered %d", st)
			}
		} else {
			s.read() // the compound ends at the member its table lacks, answered an error
		}

		whole := append([]byte(nil), o.last...)
		hold := s.faults.Hold(vfs.OpCreate)

		s.compound(2, members("cut")...)
		<-hold.Reached()
		s.p.Close()
		hold.Release()

		if !s.sentNothing() {
			t.Fatal("a reply was sent on the connection the close cancelled")
		}

		if n := o.stored.Load(); n != 2 {
			t.Fatalf("%d replies stored, want the close-cancelled compound's too", n)
		}

		if s.creates() != 2 {
			t.Errorf("%d files made, want the two Creates that ran", s.creates())
		}

		sameKept(t, o.last, whole, "the same compound answered whole", len(after) > 0)
	})
}

// lateMember is a Router declared in the test that makes the compound member
// of code as it shapes it, so the close lands inside that member, after the
// member before it answered whole.
type lateMember struct {
	core.Router
	code  uint32
	shape func(*core.Invocation)
	once  sync.Once
}

func (r *lateMember) Route(
	h core.Header, prev *core.Request,
) (*core.OpTable, *core.Request, error) {
	tb, req, err := r.Router.Route(h, prev)
	if err == nil {
		r.once.Do(func() {
			m := tb.Ops[testproto.OpCompound].Members.Ops[r.code]
			decode := m.Decode
			m.Decode = func(body []byte, v core.Version) (core.Invocation, int, error) {
				inv, n, err := decode(body, v)
				if err == nil {
					r.shape(&inv)
				}

				return inv, n, err
			}
		})
	}

	return tb, req, err
}

// A compound the close cancels after its Create ran and answered, whose next
// member then panics, answers the service's delay, or is refused before its
// handler, is still kept for its retry and sent to no one, as a cancel at the
// Create is: a retry on a new connection is answered it and never makes the
// file again. The panic is kept as the fault, the refusal as the status its
// table maps, the delay as the delay (RFC 20 §6.5, §4.7). The close lands in
// the member after the Create, so the Create itself answered with the
// connection alive.
func TestACompoundTheCloseCancelsAtALaterMemberThatCannotAnswerIsKept(t *testing.T) {
	for _, tc := range []struct {
		name  string
		shape func(inv *core.Invocation, closeConn func())
		want  core.Status
	}{
		{"the member panics", func(inv *core.Invocation, closeConn func()) {
			inv.Call = func(context.Context, *core.Request) error {
				closeConn()
				panic("a member that panics")
			}
		}, testproto.StatusFault},
		{"the member answers the delay", func(inv *core.Invocation, closeConn func()) {
			inv.Call = func(context.Context, *core.Request) error {
				closeConn()

				return vfs.ErrDelay
			}
		}, testproto.StatusDelay},
		{"the member is refused before its handler", func(inv *core.Invocation, closeConn func()) {
			inv.Resolve = func(*core.Request) error {
				closeConn()

				return core.ErrExpired
			}
		}, testproto.StatusExpired},
	} {
		t.Run(tc.name, func(t *testing.T) { keptAtLaterMember(t, tc.shape, tc.want) })
	}
}

// keptAtLaterMember serves the compound of a PutFH, a Create and an Echo
// that shape makes close the connection, and checks the reply kept for it
// ends in the status want and no byte of it was sent.
func keptAtLaterMember(t *testing.T, shape func(*core.Invocation, func()), want core.Status) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		var s *served

		o := &orderedReplay{}
		s = newServedOn(t, 1<<20, adapter.Deps{}, func(p core.Protocol) core.Protocol {
			return edited{p, func(st *core.Stages) {
				flow := &countedFlow{FlowControl: core.NewCapped(), held: map[core.Header]bool{}}
				o.flow, st.Flow = flow, flow
				o.ReplayCache = st.Replay
				st.Replay = o
				st.Router = &lateMember{
					Router: st.Router,
					code:   testproto.OpEcho,
					shape:  func(inv *core.Invocation) { shape(inv, func() { s.p.Close() }) },
				}
			}}
		})

		s.compound(1,
			testproto.Msg{Op: testproto.OpPutFH, Handle: s.root},
			testproto.Msg{Op: testproto.OpCreate, Name: "cut"},
			testproto.Msg{Op: testproto.OpEcho},
		)

		if !s.sentNothing() {
			t.Fatal("a reply was sent on the connection the close cancelled")
		}

		if n := o.stored.Load(); n != 1 {
			t.Fatalf("%d replies stored, want the close-cancelled compound's", n)
		}

		if n := s.creates(); n != 1 {
			t.Errorf("%d files made, want the one Create that ran", n)
		}

		_, rs, err := testproto.Results(o.last[headerLen:])
		if err != nil || len(rs) != 3 {
			t.Fatalf("the kept reply has %d results (%v), want three", len(rs), err)
		}

		if rs[2].Status != want {
			t.Errorf("the last member is kept as status %d, want %d", rs[2].Status, want)
		}
	})
}

// A compound the close cancels at a member that failed, with a mapped refusal
// that is no fault, ends at that member: no result follows a failed member, so
// the reply kept for the retry is the one the same compound answers whole, and
// not one with a delay result added after the failure (RFC 8881 section
// 16.2.3). The Echo answers an I/O error, and is held until the close cancels
// the request.
func TestACompoundTheCloseCancelsAtAFailedMemberEndsThere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &orderedReplay{}
		reached, release := make(chan struct{}), make(chan struct{})
		armed := false

		s := newServedOn(t, 1<<20, adapter.Deps{}, func(p core.Protocol) core.Protocol {
			p = p.(*testproto.Protocol).WithEchoSeen(func([]byte) {
				if armed {
					close(reached)
					<-release
				}
			})

			return edited{p, func(st *core.Stages) {
				o.flow = &countedFlow{FlowControl: core.NewCapped(), held: map[core.Header]bool{}}
				st.Flow = o.flow
				o.ReplayCache = st.Replay
				st.Replay = o
				st.Router = &cacheableEcho{Router: st.Router}
			}}
		})
		members := func(name string) []testproto.Msg {
			return []testproto.Msg{
				{Op: testproto.OpPutFH, Handle: s.root},
				{Op: testproto.OpCreate, Name: name},
				{Op: testproto.OpEcho, Payload: []byte(testproto.JoinedIO)},
				{Op: testproto.OpCreate, Name: "after"},
			}
		}

		s.compound(1, members("one")...)

		if st, rs := s.results(); st != testproto.StatusIO || len(rs) != 3 {
			t.Fatalf("the failing compound is answered %d with %v, want three results", st, rs)
		}

		whole := append([]byte(nil), o.last...)
		armed = true

		s.compound(2, members("two")...)
		<-reached
		s.p.Close()
		close(release)

		if !s.sentNothing() {
			t.Fatal("a reply was sent on the connection the close cancelled")
		}

		if n := o.stored.Load(); n != 2 {
			t.Fatalf("%d replies stored, want both compounds'", n)
		}

		sameKept(t, o.last, whole, "the same compound ended at its failed member", false)
	})
}

// A drain that begins after a request's place was taken refuses a compound
// whose members it does not serve: the compound opens with a member whose role
// is context, as SEQUENCE's is, and a member after it whose role is none, so nothing
// runs, nothing is answered, nothing is stored and no place stays held; the
// retransmission is refused again. A compound of members the drain serves
// whole runs, and its members being reads, none has a Cacheable row, so no
// reply is kept (RFC 21 section 11.5, RFC 20 sections 3.1 and 4.7).
func TestADrainBetweenAdmitAndItsMemberFreesThePlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &orderedReplay{}
		s := ordered(t, o)
		put := testproto.Msg{Op: testproto.OpPutFH, Handle: s.root}
		context := testproto.Msg{Op: testproto.OpEcho, Role: core.RoleContext, Payload: []byte("a")}
		none := testproto.Msg{Op: testproto.OpEcho, Role: core.RoleNone, Payload: []byte("a")}

		s.p.Drain()
		s.compound(1, context, put, context)

		if st, rs := s.results(); st != testproto.StatusOK || len(rs) != 3 {
			t.Fatalf("the compound of context members is answered %d with %v, want all three run",
				st, rs)
		}

		if n := o.flow.places(); n != 0 {
			t.Errorf("%d places held after the served compound, want none", n)
		}

		stored := o.stored.Load()
		if stored != 0 {
			t.Errorf("%d replies stored for a compound of reads, want none", stored)
		}

		// the retransmission is the same compound again.
		for range 2 {
			s.compound(2, context, put,
				testproto.Msg{Op: testproto.OpCreate, Name: "drained"}, none)
		}

		if !s.sentNothing() {
			t.Error("a drained compound with a refused member, or its retransmission, was answered")
		}

		if n := s.creates(); n != 0 {
			t.Errorf("the drained compound made %d files, want none", n)
		}

		if n := o.flow.places(); n != 0 {
			t.Errorf("%d places held after the drain refused the compound twice, want none", n)
		}

		if n := o.stored.Load(); n != stored {
			t.Errorf("%d replies stored, want the %d before the drained compound", n, stored)
		}
	})
}

// A close landing right after a member read the request's context still open
// ends the compound as the member's own: the member's Create, whole, is kept
// as answered and sent to no one, never read as both cut and sent.
func TestACloseRightAfterAMemberReadsTheContextKeepsItsResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &orderedReplay{}
		s := ordered(t, o)
		put := testproto.Msg{Op: testproto.OpPutFH, Handle: s.root}

		s.compound(1, put, testproto.Msg{Op: testproto.OpCreate, Name: "whole"})

		if st, _ := s.results(); st != testproto.StatusOK {
			t.Fatalf("the compound's Create is answered %d", st)
		}

		whole := append([]byte(nil), o.last...)

		calls := 0

		s.p.SetMemberGap(func(ctx context.Context) {
			calls++
			// the Create of the second compound
			if calls == 2 {
				go s.p.Close()

				<-ctx.Done()
			}
		})

		defer s.p.SetMemberGap(nil)

		s.compound(2, put, testproto.Msg{Op: testproto.OpCreate, Name: "cut"})
		synctest.Wait()

		if !s.sentNothing() {
			t.Fatal("a reply was sent for a compound the close ended")
		}

		if n := o.stored.Load(); n != 2 {
			t.Fatalf("%d replies stored, want the two compounds'", n)
		}

		if s.creates() != 2 {
			t.Errorf("%d files made, want 2", s.creates())
		}

		sameKept(t, o.last, whole, "the same compound answered whole", false)
	})
}

// A close landing right after a NoReply member read the context still open
// leaves the compound unanswered and unkept: the loop reads the close as the
// member did, not again, or the compound would be kept for a retransmission
// that the member's refusal must not meet as an answer.
func TestACloseRightAfterANoReplyMemberKeepsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &orderedReplay{}
		s := ordered(t, o)
		hold := s.faults.Hold(vfs.OpCreate)

		calls := 0

		s.p.SetMemberGap(func(ctx context.Context) {
			calls++
			// the second Create, which meets the NoReply row
			if calls == 3 {
				go s.p.Close()

				<-ctx.Done()
			}
		})

		defer s.p.SetMemberGap(nil)

		s.compound(1,
			testproto.Msg{Op: testproto.OpPutFH, Handle: s.root},
			testproto.Msg{Op: testproto.OpCreate, Name: "a"},
			testproto.Msg{Op: testproto.OpCreate, Name: "b"},
			testproto.Msg{Op: testproto.OpEcho},
		)
		<-hold.Reached()
		s.faults.Fail(vfs.OpCreate, core.ErrDraining)
		hold.Release()
		synctest.Wait()

		if !s.sentNothing() {
			t.Fatal("a reply was sent for a compound the close ended")
		}

		if n := o.stored.Load(); n != 0 {
			t.Errorf("%d replies stored for a compound a NoReply member left unanswered", n)
		}

		if n := s.creates(); n != 1 {
			t.Errorf("%d files made, want only the first", n)
		}
	})
}
