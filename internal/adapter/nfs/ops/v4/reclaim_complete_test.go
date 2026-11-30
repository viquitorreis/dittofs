package v4

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsharness"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest"
)

// The statuses RECLAIM_COMPLETE answers (RFC 8881 section 15.1 and section
// 18.51), written out so no test reads them back from the code.
const (
	statusNoFileHandle    = 10020 // NFS4ERR_NOFILEHANDLE
	statusCompleteAlready = 10054 // NFS4ERR_COMPLETE_ALREADY
	statusWrongCred       = 10082 // NFS4ERR_WRONG_CRED
)

// reclaims names a RECLAIM_COMPLETE the one mutating call the request is due.
var reclaims = adaptertest.Expect{Call: vfs.OpReclaimComplete}

// reclaimSecond makes a second session of the confirmed client the node holds,
// whose own replies showed what no other session of the client was shown.
func reclaimSecond(t *testing.T, s *seqNode) *protocol.Session {
	t.Helper()

	got := s.create(t, s.call, plainAsk(s.cl, s.seq+1), builds)
	wantCreated(t, got)

	sess, ok := s.sessions.Get(sessionOf(got))
	if !ok {
		t.Fatal("the registry does not hold the second session just made")
	}

	return sess
}

// reclaimSequence runs the SEQUENCE number seq over sess and answers the flags
// its reply carried. The claim the member takes is the client's, never the
// session's own, so successive SEQUENCEs, of either session, claim one renewal
// per interval between them.
func reclaimSequence(t *testing.T, s *seqNode, sess *protocol.Session, seq uint32) uint32 {
	t.Helper()

	const key = 1

	owner := new(resources.Buf)
	if got := sess.Begin(0, seq, key, owner); got != protocol.SlotNew {
		t.Fatalf("the SEQUENCE %d's Begin says %v, want the slot's next", seq, got)
	}

	r := s.seqRequest(new(protocol.Bound), key, owner)

	res, err := s.h.Sequence(t.Context(), r, sequenceArgs{SessionID: sess.ID, SequenceID: seq})
	if err != nil {
		t.Fatal(err)
	}

	sess.Commit(0, owner, nil, false)
	sess.Release(0, owner)

	if res.Ok == nil {
		t.Fatalf("the SEQUENCE %d answered no results", seq)
	}

	return res.Ok.StatusFlags
}

// reclaimRun runs RECLAIM_COMPLETE over sess, rca_one_fs naming oneFS, on the
// call the test hands over, as the stage would have left it: the call carrying
// the client and the session a SEQUENCE before the member set. A per-file-system
// call runs with a current filehandle only where withFH is set.
func reclaimRun(
	t *testing.T,
	s *seqNode,
	sess *protocol.Session,
	call vfs.Call,
	oneFS, withFH bool,
	e adaptertest.Expect,
) []byte {
	t.Helper()

	r := request(call, new(protocol.Bound))
	r.Call.Client, r.Call.Session = s.cl, sess.Ref
	r.Level = core.NeedsNegotiated | core.NeedsSession

	if withFH {
		protocol.SetFH(r, vfs.Handle("root"))
	}

	one := uint32(0)
	if oneFS {
		one = 1
	}

	return nfsharness.Member(t, s.rn, s.members, opReclaimComplete, r, words(one), e)
}

// reclaimHead is RECLAIM_COMPLETE's result head, its code and the status.
func reclaimHead(status uint32) []byte { return words(opReclaimComplete, status) }

// reclaimCalls answers the RECLAIM_COMPLETE calls the record holds.
func reclaimCalls(rn *adaptertest.Runner) []vfstest.Mutation {
	var calls []vfstest.Mutation

	for _, m := range rn.Rec.Calls() {
		if m.Op == vfs.OpReclaimComplete {
			calls = append(calls, m)
		}
	}

	return calls
}

// reclaimShown is one renewal status whose answer is a reclaim of ref alone.
func reclaimShown(ref vfs.GraceRef) vfs.ClientStatus {
	return vfs.ClientStatus{ReclaimNeeded: true, Reclaim: []vfs.GraceRef{ref}}
}

// A RECLAIM_COMPLETE names the grace instances its own session's replies
// showed, not the client's whole history: instance B was shown to the second
// session alone, while A and C were shown to the first, so the completion over
// the second session names B and nothing else, and the pairs a session was
// never shown stay its client's to end (RFC 8881 section 18.51; RFC 21
// section 3.1).
func TestReclaimCompleteNamesItsSessionsShownInstances(t *testing.T) {
	one := vfs.GraceRef{Instance: 1}
	two := vfs.GraceRef{Instance: 2}
	three := vfs.GraceRef{Instance: 3}

	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	second := reclaimSecond(t, s)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(one))

	if flags := reclaimSequence(t, s, s.sess, 1); flags != seqStatusReclaimNeeded {
		t.Fatalf("the first SEQUENCE carried flags %#x, want the reclaim bit", flags)
	}

	// one renewal interval: 10 s moves the test clock across the claim whole.
	clk.advance(10 * time.Second)
	s.rn.Faults.AnswerRenew(reclaimShown(two))

	if flags := reclaimSequence(t, s, second, 1); flags != seqStatusReclaimNeeded {
		t.Fatalf("the second SEQUENCE carried flags %#x, want the reclaim bit", flags)
	}

	clk.advance(10 * time.Second)
	s.rn.Faults.AnswerRenew(reclaimShown(three))
	reclaimSequence(t, s, s.sess, 2)

	got := reclaimRun(t, s, second, s.call, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusOK)) {
		t.Fatalf("RECLAIM_COMPLETE answered %x, want NFS4_OK, %x", got, reclaimHead(statusOK))
	}

	calls := reclaimCalls(s.rn)
	if len(calls) != 1 {
		t.Fatalf("the record holds %d RECLAIM_COMPLETE calls, want 1", len(calls))
	}

	if !sameRefs(calls[0].Refs, []vfs.GraceRef{two}) {
		t.Fatalf("the call named %v, want the second session's instance alone", calls[0].Refs)
	}
}

// A RECLAIM_COMPLETE also names the grace instances a sibling session of the
// client never renewed for: its own first SEQUENCE sits inside the renewal
// interval, so the registry serves it the status the first session's claim
// kept, and shows that status's instances to it, the session's list its
// completion then names (RFC 21 section 3.1).
func TestReclaimCompleteNamesWhatASiblingsRenewalKept(t *testing.T) {
	one := vfs.GraceRef{Instance: 1}

	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(one))

	if flags := reclaimSequence(t, s, s.sess, 1); flags != seqStatusReclaimNeeded {
		t.Fatalf("the first session's SEQUENCE carried flags %#x, want the reclaim bit", flags)
	}

	// inside the interval: the sibling renews nothing of its own, so it is
	// the first session's kept status the registry serves and shows it.
	second := reclaimSecond(t, s)

	if flags := reclaimSequence(t, s, second, 1); flags != seqStatusReclaimNeeded {
		t.Fatalf("the sibling's SEQUENCE carried flags %#x, want the reclaim bit", flags)
	}

	got := reclaimRun(t, s, second, s.call, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusOK)) {
		t.Fatalf("RECLAIM_COMPLETE answered %x, want NFS4_OK, %x", got, reclaimHead(statusOK))
	}

	calls := reclaimCalls(s.rn)
	if len(calls) != 1 {
		t.Fatalf("the record holds %d RECLAIM_COMPLETE calls, want 1", len(calls))
	}

	if !sameRefs(calls[0].Refs, []vfs.GraceRef{one}) {
		t.Fatalf("the call named %v, want the instance the sibling was kept", calls[0].Refs)
	}
}

// The reclaim complete the service accepts ends the client's reclaim: the
// status its next SEQUENCE serves within the interval carries no reclaim bit,
// and no renewal ran for it, so the flag is the kept status's own, cleared
// where it stood (RFC 21 section 3.1).
func TestReclaimCompleteClearsTheFlagWithoutRenewing(t *testing.T) {
	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 1}))
	reclaimSequence(t, s, s.sess, 1)

	got := reclaimRun(t, s, s.sess, s.call, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusOK)) {
		t.Fatalf("RECLAIM_COMPLETE answered %x, want NFS4_OK, %x", got, reclaimHead(statusOK))
	}

	before := renewals(s.rn)

	if flags := reclaimSequence(t, s, s.sess, 2); flags != 0 {
		t.Errorf("the SEQUENCE after the reclaim carried flags %#x, want none", flags)
	}

	if got := renewals(s.rn); got != before {
		t.Errorf("the SEQUENCE after the reclaim renewed the lease %d times, want %d",
			got, before)
	}
}

// A second RECLAIM_COMPLETE while the client's accepted one stands is answered
// COMPLETE_ALREADY and reaches nothing, and a renewal that reports a reclaim
// anew clears the mark, so the completion after it runs with a fresh service
// call (RFC 8881 section 18.51.3; RFC 21 section 3.1). The row is cacheable,
// so the client's retry of its first completion is answered from the slot and
// never reaches this member again (RFC 8881 section 18.51.4).
func TestReclaimCompleteIsAnsweredCompleteAlreadyOnASecond(t *testing.T) {
	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 1}))
	reclaimSequence(t, s, s.sess, 1)

	if got := reclaimRun(t, s, s.sess, s.call, false, false, reclaims); !bytes.Equal(
		got,
		reclaimHead(statusOK),
	) {
		t.Fatalf("the first RECLAIM_COMPLETE answered %x, want NFS4_OK, %x", got,
			reclaimHead(statusOK))
	}

	if calls := reclaimCalls(s.rn); len(calls) != 1 {
		t.Fatalf("the record holds %d RECLAIM_COMPLETE calls after the first, want 1", len(calls))
	}

	// the record holds this request's calls alone, so the second answering
	// already complete shows as nothing after it: it reached nothing.
	if got := reclaimRun(t, s, s.sess, s.call, false, false, refuse); !bytes.Equal(
		got,
		reclaimHead(statusCompleteAlready),
	) {
		t.Fatalf("the second RECLAIM_COMPLETE answered %x, want %x", got,
			reclaimHead(statusCompleteAlready))
	}

	if calls := reclaimCalls(s.rn); len(calls) != 0 {
		t.Fatalf(
			"the record holds %d RECLAIM_COMPLETE calls after the second, "+
				"want none: it reached nothing",
			len(calls),
		)
	}

	// a renewal past the interval reports a new instance, which clears the
	// accepted mark: the completion after it is the client's to send afresh.
	clk.advance(10 * time.Second)
	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 2}))
	reclaimSequence(t, s, s.sess, 2)

	if got := reclaimRun(t, s, s.sess, s.call, false, false, reclaims); !bytes.Equal(
		got,
		reclaimHead(statusOK),
	) {
		t.Fatalf("the RECLAIM_COMPLETE after the new instance answered %x, want NFS4_OK, %x",
			got, reclaimHead(statusOK))
	}

	if calls := reclaimCalls(s.rn); len(calls) != 1 {
		t.Fatalf(
			"the record holds %d RECLAIM_COMPLETE calls after the new instance, want 1",
			len(calls),
		)
	}

	if row := Table(s.h).Ops[1].Members.Ops[opReclaimComplete]; row == nil || !row.Cacheable {
		t.Fatalf("the row at %d is %+v, want a cacheable RECLAIM_COMPLETE", opReclaimComplete, row)
	}
}

// reclaimDirect builds the request of a global RECLAIM_COMPLETE over sess and
// answers the call that runs it on the member itself, with no runner between:
// the runner resets the record before each request, which two completions
// running together cannot share. The request is built here, in the test's
// goroutine, and the call it answers may run in another.
func reclaimDirect(t *testing.T, s *seqNode, sess *protocol.Session) func() error {
	t.Helper()

	r := request(s.call, new(protocol.Bound))
	r.Call.Client, r.Call.Session = s.cl, sess.Ref
	r.Level = core.NeedsNegotiated | core.NeedsSession

	return func() error {
		_, err := s.h.ReclaimComplete(t.Context(), r, reclaimCompleteArgs{})

		return err
	}
}

// reclaimAsync runs the completion in its own goroutine and answers the channel
// its error comes on.
func reclaimAsync(run func() error) <-chan error {
	done := make(chan error, 1)

	go func() { done <- run() }()

	return done
}

// waitDone answers what came on done, or ends the test where nothing does in
// time, so a call that never returns does not hang the run.
func waitDone(t *testing.T, done <-chan error, what string) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s never answered", what)

		return nil
	}
}

// heldRenew is a service whose Renew waits for the test and then answers st,
// the status a renewal that read the service before a completion would carry:
// every other call goes to the service it wraps.
type heldRenew struct {
	vfs.Service

	st      vfs.ClientStatus
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *heldRenew) Renew(ctx context.Context, _ vfs.Call, _ vfs.ClientID) (vfs.ClientStatus, error) {
	w.once.Do(func() { close(w.reached) })

	select {
	case <-w.release:
	case <-ctx.Done():
	}

	return w.st, nil
}

// reclaimDuring runs the scenario of a renewal landing while a completion's
// service call is out, and answers the node as the completion left it: instance
// one was shown and its completion is held; a renewal past the interval then
// shows instance two beside it, and the completion, which named instance one
// alone, is let through.
func reclaimDuring(t *testing.T) *seqNode {
	t.Helper()

	one := vfs.GraceRef{Instance: 1}
	two := vfs.GraceRef{Instance: 2}

	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(one))
	reclaimSequence(t, s, s.sess, 1)

	hold := s.rn.Faults.Hold(vfs.OpReclaimComplete)
	first := reclaimAsync(reclaimDirect(t, s, s.sess))

	waitReached(t, hold)

	// one renewal interval: the SEQUENCE of the held call's own session renews,
	// and the service shows it the second instance beside the first, which its
	// completion has yet to end.
	clk.advance(10 * time.Second)
	s.rn.Faults.AnswerRenew(vfs.ClientStatus{
		ReclaimNeeded: true,
		Reclaim:       []vfs.GraceRef{one, two},
	})

	if flags := reclaimSequence(t, s, s.sess, 2); flags != seqStatusReclaimNeeded {
		hold.Release()

		t.Fatalf("the SEQUENCE beside the held completion carried flags %#x, want the reclaim bit", flags)
	}

	hold.Release()

	if err := waitDone(t, first, "the held RECLAIM_COMPLETE"); err != nil {
		t.Fatalf("the held RECLAIM_COMPLETE answered %v, want NFS4_OK", err)
	}

	return s
}

// An instance a renewal shows while the completion's service call is out is not
// the call's to end: the call named instance one alone, so the instance the
// renewal showed meanwhile is still the client's to complete, its next SEQUENCE
// still carries the reclaim bit and the completion after names it (RFC 21
// section 3.1; RFC 8881 section 18.51.3).
func TestReclaimCompleteKeepsAnInstanceShownDuringItsCall(t *testing.T) {
	s := reclaimDuring(t)

	if flags := reclaimSequence(t, s, s.sess, 3); flags != seqStatusReclaimNeeded {
		t.Errorf("the SEQUENCE after the completion carried flags %#x, want the reclaim bit for instance two", flags)
	}

	if err := reclaimDirect(t, s, s.sess)(); err != nil {
		t.Fatalf("the completion for instance two answered %v, want NFS4_OK", err)
	}

	calls := reclaimCalls(s.rn)
	if len(calls) != 2 || !sameRefs(calls[0].Refs, []vfs.GraceRef{{Instance: 1}}) {
		t.Fatalf("the record holds the calls %v, want one naming instance one then another", calls)
	}

	if !sameRefs(calls[1].Refs, []vfs.GraceRef{{Instance: 2}}) {
		t.Fatalf("the second call named %v, want instance two", calls[1].Refs)
	}
}

// The status the completion leaves kept no longer lists the instance it ended,
// so a sibling session served that status within the interval is shown the
// instance still owed and not the one ended, and its completion names that one
// alone (RFC 21 section 3.1).
func TestReclaimCompleteLeavesTheEndedInstanceOutOfWhatItKept(t *testing.T) {
	s := reclaimDuring(t)
	second := reclaimSecond(t, s)

	if flags := reclaimSequence(t, s, second, 1); flags != seqStatusReclaimNeeded {
		t.Fatalf("the sibling's SEQUENCE carried flags %#x, want the reclaim bit", flags)
	}

	if err := reclaimDirect(t, s, second)(); err != nil {
		t.Fatalf("the sibling's completion answered %v, want NFS4_OK", err)
	}

	// the sibling's session set up reset the record: the sibling's call is the
	// one it holds.
	calls := reclaimCalls(s.rn)
	if len(calls) != 1 || !sameRefs(calls[0].Refs, []vfs.GraceRef{{Instance: 2}}) {
		t.Fatalf("the record holds the calls %v, want the sibling's naming instance two alone", calls)
	}
}

// A renewal that read the service before a completion was accepted and settles
// after it shows the instance the completion ended: it is dropped, so the
// client is not told to reclaim an instance it completed, and its next
// completion is still answered already complete (RFC 21 section 3.1; RFC 8881
// section 18.51.3).
func TestReclaimCompleteOutlivesARenewalThatSettlesAfterIt(t *testing.T) {
	one := vfs.GraceRef{Instance: 1}

	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(one))
	reclaimSequence(t, s, s.sess, 1)

	w := &heldRenew{
		Service: s.h.VFS,
		st:      reclaimShown(one),
		reached: make(chan struct{}),
		release: make(chan struct{}),
	}
	s.h.VFS = w

	// one renewal interval: the next SEQUENCE claims a renewal and holds it.
	clk.advance(10 * time.Second)

	flags := make(chan uint32, 1)

	go func() { flags <- reclaimSequence(t, s, s.sess, 2) }()

	select {
	case <-w.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the renewal never arrived")
	}

	if err := reclaimDirect(t, s, s.sess)(); err != nil {
		close(w.release)

		t.Fatalf("the completion answered %v, want NFS4_OK", err)
	}

	close(w.release)

	select {
	case got := <-flags:
		if got != 0 {
			t.Errorf("the SEQUENCE whose renewal settled late carried flags %#x, want none", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the SEQUENCE whose renewal was held never answered")
	}

	if got := reclaimSequence(t, s, s.sess, 3); got != 0 {
		t.Errorf("the next SEQUENCE carried flags %#x, want none", got)
	}

	if err := reclaimDirect(t, s, s.sess)(); !errors.Is(err, errCompleteAlready) {
		t.Errorf("the second completion answered %v, want already complete", err)
	}

	if calls := reclaimCalls(s.rn); len(calls) != 1 {
		t.Errorf("the record holds %d RECLAIM_COMPLETE calls, want 1", len(calls))
	}

	// the dropped instance was never shown to the session: a renewal past the
	// interval that reports a new instance two makes a completion naming two
	// alone, not the instance the late renewal carried.
	s.h.VFS = w.Service

	clk.advance(10 * time.Second)
	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 2}))
	reclaimSequence(t, s, s.sess, 4)

	if err := reclaimDirect(t, s, s.sess)(); err != nil {
		t.Fatalf("the completion for the new instance answered %v, want NFS4_OK", err)
	}

	calls := reclaimCalls(s.rn)
	if len(calls) != 2 || !sameRefs(calls[1].Refs, []vfs.GraceRef{{Instance: 2}}) {
		t.Errorf("the record holds the calls %v, want a second naming instance two alone", calls)
	}
}

// A sibling session's renewal that settles a new instance between the first
// session's SEQUENCE and its completion leaves that instance the client's to
// complete: the completion names what its own session was shown (instance
// one), the reclaim bit stays on the next SEQUENCE, and the sibling, shown
// both, completes them with NFS4_OK, not already complete (RFC 21 section 3.1;
// RFC 8881 section 18.51.4).
func TestReclaimCompleteLeavesASiblingsNewInstanceToItsOwnCompletion(t *testing.T) {
	one := vfs.GraceRef{Instance: 1}
	two := vfs.GraceRef{Instance: 2}

	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(one))
	reclaimSequence(t, s, s.sess, 1)

	second := reclaimSecond(t, s)

	// one interval on: the sibling's SEQUENCE renews and is shown both.
	clk.advance(10 * time.Second)
	s.rn.Faults.AnswerRenew(vfs.ClientStatus{ReclaimNeeded: true, Reclaim: []vfs.GraceRef{one, two}})

	if flags := reclaimSequence(t, s, second, 1); flags != seqStatusReclaimNeeded {
		t.Fatalf("the sibling's SEQUENCE carried flags %#x, want the reclaim bit", flags)
	}

	got := reclaimRun(t, s, s.sess, s.call, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusOK)) {
		t.Fatalf("the first session's completion answered %x, want NFS4_OK", got)
	}

	if calls := reclaimCalls(s.rn); len(calls) != 1 || !sameRefs(calls[0].Refs, []vfs.GraceRef{one}) {
		t.Fatalf("the first completion's call was %v, want instance one alone", calls)
	}

	if flags := reclaimSequence(t, s, s.sess, 2); flags != seqStatusReclaimNeeded {
		t.Fatalf("the first session's next SEQUENCE carried flags %#x, want the reclaim bit for instance two", flags)
	}

	got = reclaimRun(t, s, second, s.call, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusOK)) {
		t.Fatalf("the sibling's completion answered %x, want NFS4_OK, not already complete", got)
	}

	if calls := reclaimCalls(s.rn); len(calls) != 1 || !sameRefs(calls[0].Refs, []vfs.GraceRef{one, two}) {
		t.Fatalf("the sibling's call was %v, want both instances", calls)
	}

	if flags := reclaimSequence(t, s, second, 2); flags != 0 {
		t.Errorf("the sibling's next SEQUENCE carried flags %#x, want none", flags)
	}
}

// Where both sessions were shown the same instance and one completes it, a
// repeat from either session is already complete and reaches the service no
// more: the patch never answers a repeat NFS4_OK there (RFC 8881 section
// 18.51.4).
func TestReclaimCompleteRepeatIsAlreadyCompleteForBothSessions(t *testing.T) {
	one := vfs.GraceRef{Instance: 1}

	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(one))
	reclaimSequence(t, s, s.sess, 1)

	second := reclaimSecond(t, s)
	reclaimSequence(t, s, second, 1)

	got := reclaimRun(t, s, s.sess, s.call, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusOK)) {
		t.Fatalf("the completion answered %x, want NFS4_OK", got)
	}

	for name, sess := range map[string]*protocol.Session{"first": s.sess, "second": second} {
		got := reclaimRun(t, s, sess, s.call, false, false, refuse)
		if !bytes.Equal(got, reclaimHead(statusCompleteAlready)) {
			t.Errorf("the %s session's repeat answered %x, want already complete, %x",
				name, got, reclaimHead(statusCompleteAlready))
		}
	}
}

// Two completions of one client running together make one service call: the
// second waits for the first, and where the first is accepted is answered
// already complete (RFC 8881 section 18.51.3).
func TestTwoReclaimCompletesTogetherCallTheServiceOnce(t *testing.T) {
	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 1}))
	reclaimSequence(t, s, s.sess, 1)

	hold := s.rn.Faults.Hold(vfs.OpReclaimComplete)
	first := reclaimAsync(reclaimDirect(t, s, s.sess))

	waitReached(t, hold)

	second := reclaimAsync(reclaimDirect(t, s, s.sess))

	hold.Release()

	if err := waitDone(t, first, "the first RECLAIM_COMPLETE"); err != nil {
		t.Fatalf("the first completion answered %v, want NFS4_OK", err)
	}

	if err := waitDone(t, second, "the second RECLAIM_COMPLETE"); !errors.Is(err, errCompleteAlready) {
		t.Errorf("the second completion answered %v, want already complete", err)
	}

	if calls := reclaimCalls(s.rn); len(calls) != 1 {
		t.Errorf("the record holds %d RECLAIM_COMPLETE calls, want 1", len(calls))
	}
}

// A second principal's RECLAIM_COMPLETE under an SP4_MACH_CRED client, sent
// over that client's session, is refused NFS4ERR_WRONG_CRED: the service
// answers its ErrNotYours, so a machine's completion is the machine's alone
// (RFC 8881 sections 18.51.2 and 18.51.3).
func TestReclaimCompleteAnswersWrongCred(t *testing.T) {
	s := newSeqNode(t, 1, true)
	s.rn.Rec.Reset()

	stranger := alice(t, s.rn)

	got := reclaimRun(t, s, s.sess, stranger, false, false, reclaims)
	if !bytes.Equal(got, reclaimHead(statusWrongCred)) {
		t.Fatalf("a stranger's RECLAIM_COMPLETE answered %x, want %x", got,
			reclaimHead(statusWrongCred))
	}
}

// A RECLAIM_COMPLETE over a session the lease's end already took is answered
// BADSESSION and reaches the service with nothing: the client is off the
// registry, so its grace is the engine's to drop with it, not a completion
// over a gone session's record to run (RFC 21 section 3.3; RFC 8881 section
// 18.51.3, whose prerequisites the ended session no longer meets).
func TestReclaimCompleteAnswersBadSessionWhenTheLeaseEndedIt(t *testing.T) {
	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 1}))
	reclaimSequence(t, s, s.sess, 1)

	// the lease's end through the callbacks' own door, the one a revocation
	// takes: the client is gone before the member runs.
	s.sessions.EndClient(s.cl)

	got := reclaimRun(t, s, s.sess, s.call, false, false, refuse)
	if !bytes.Equal(got, reclaimHead(statusBadSession)) {
		t.Fatalf("the RECLAIM_COMPLETE after the lease ended answered %x, want %x", got,
			reclaimHead(statusBadSession))
	}

	if calls := reclaimCalls(s.rn); len(calls) != 0 {
		t.Fatalf("the record holds %d RECLAIM_COMPLETE calls after the lease ended, want none",
			len(calls))
	}
}

// With rca_one_fs set, a RECLAIM_COMPLETE is answered NFS4_OK running nothing:
// this node is no migration destination (RFC 8881 section 18.51.4), so the
// per-file-system completion is the client's own business, and no mark is
// taken, so a later global one still runs. With no current filehandle the per-file-system call cannot be judged
// and is answered NFS4ERR_NOFILEHANDLE (RFC 8881 section 18.51.3).
func TestReclaimCompleteWithOneFSIsIgnored(t *testing.T) {
	clk := &clock{}
	s := newSeqNodeClock(t, 1, false, clk)
	s.rn.Rec.Reset()

	s.rn.Faults.AnswerRenew(reclaimShown(vfs.GraceRef{Instance: 1}))
	reclaimSequence(t, s, s.sess, 1)

	if got := reclaimRun(t, s, s.sess, s.call, true, true, refuse); !bytes.Equal(
		got,
		reclaimHead(statusOK),
	) {
		t.Fatalf("the per-file-system RECLAIM_COMPLETE answered %x, want NFS4_OK, %x", got,
			reclaimHead(statusOK))
	}

	if calls := reclaimCalls(s.rn); len(calls) != 0 {
		t.Fatalf(
			"the record holds %d RECLAIM_COMPLETE calls, want none from a completion "+
				"that ran nothing",
			len(calls),
		)
	}

	// the accepted mark was not taken: the global completion after it runs.
	if got := reclaimRun(t, s, s.sess, s.call, false, false, reclaims); !bytes.Equal(
		got,
		reclaimHead(statusOK),
	) {
		t.Fatalf("the RECLAIM_COMPLETE after the ignored one answered %x, want NFS4_OK, %x", got,
			reclaimHead(statusOK))
	}

	if flags := reclaimSequence(t, s, s.sess, 2); flags != 0 {
		t.Errorf("the SEQUENCE after the accepted reclaim carried flags %#x, want none", flags)
	}

	// rca_one_fs with no current filehandle: the call cannot be judged, and
	// is refused.
	if got := reclaimRun(t, s, s.sess, s.call, true, false, refuse); !bytes.Equal(
		got,
		reclaimHead(statusNoFileHandle),
	) {
		t.Fatalf(
			"the per-file-system RECLAIM_COMPLETE without a filehandle answered %x, want %x",
			got, reclaimHead(statusNoFileHandle),
		)
	}
}

// RECLAIM_COMPLETE's row: of no role, so a node draining refuses it, this
// completion being no way to end a session or read state (RFC 21 section 11.5),
// cacheable, so a retry is answered from the slot (RFC 8881 section 18.51.4),
// and needing a session, so a compound at minor 1 whose first member it is is
// answered OP_NOT_IN_SESSION before any of it runs, through the members' table
// itself; it serves NFSv4.1 and later as its neighbours do.
func TestTheReclaimCompleteRowItsRefusalAndItsDrainRole(t *testing.T) {
	s := newSeqNode(t, 1, false)

	row := Table(s.h).Ops[1].Members.Ops[opReclaimComplete]
	if row == nil || row.Role != core.RoleNone || !row.Cacheable || row.Needs != core.NeedsSession {
		t.Fatalf(
			"the row at %d is %+v, want a cacheable RECLAIM_COMPLETE of no role, needing a session",
			opReclaimComplete,
			row,
		)
	}

	if row.Versions.First != 1 || row.Versions.Last != lastMinor {
		t.Errorf("the row serves %+v, want NFSv4.1 and later", row.Versions)
	}
}

// sameRefs answers whether two lists of grace instances hold the same pairs in
// the same order, without the tests reaching into how they compare.
func sameRefs(got, want []vfs.GraceRef) bool {
	if len(got) != len(want) {
		return false
	}

	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}

	return true
}
