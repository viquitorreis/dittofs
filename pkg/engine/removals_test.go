package engine_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// resuming is the store's content view failing the phase 2 of the files in
// failing, and forwarding every other call.
type resuming struct {
	engine.Content
	mu      sync.Mutex
	failing map[entity.FileID]bool
}

func newResuming() *resuming {
	return &resuming{failing: map[entity.FileID]bool{}}
}

func (x *resuming) Resume(ctx context.Context, share entity.ShareID, file entity.FileID) (bool, error) {
	x.mu.Lock()
	fail := x.failing[file]
	x.mu.Unlock()
	if fail {
		return false, errors.New("an injected phase 2 failure")
	}
	return x.Content.Resume(ctx, share, file)
}

// unpruned is the number of the file's removal records the store still
// holds: a removal's prune deletes its record, so none once all are pruned.
func (u *unit) unpruned(t *testing.T, f entity.FileID) int {
	t.Helper()
	n := 0
	for r, err := range u.fs.Store.Content().UnfinishedRemovals(t.Context(), u.share.ID, uint64(u.share.Shard)) {
		if err != nil {
			t.Fatal(err)
		}
		if r.File == f {
			n++
		}
	}
	return n
}

// until advances the unit's clock past the loop's backoff until cond holds.
func (u *unit) until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}
		u.clock.Advance(time.Second)
		time.Sleep(time.Millisecond)
	}
}

// idleUntil waits for the share's loops to be idle, then steps the clock by
// a second, until cond holds once they are, or fails after a minute of the
// clock. It waits on the loops' parks, never on real time.
func (u *unit) idleUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for range 60 {
		if err := u.e.Idle(t.Context(), u.share.ID); err != nil {
			t.Fatal(err)
		}
		if cond() {
			return
		}
		u.clock.Advance(time.Second)
	}
	t.Fatalf("not within a minute of the clock: %s", what)
}

// A truncate's removal runs its phase 2 from the queue and is pruned
// at its own version, leaving no removal of the file unfinished.
func TestARemovalRunsItsPhase2AndIsPruned(t *testing.T) {
	x := newResuming()
	u := newUnit(t, func(d *engine.Deps) { x.Content = d.Content; d.Content = x })
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err != nil {
		t.Fatal(err)
	}
	u.until(t, "the removal is pruned", func() bool { return u.unpruned(t, f) == 0 })
	u.idle(t) // the run forgets the file after its prune
	if n := u.e.RemovalsPending(); n != 0 {
		t.Errorf("%d removals still pending on the loop", n)
	}
}

// A removal whose phase 2 keeps failing raises removal_stalled after five
// failures and wedges no other: another file's removal on the same journal
// completes meanwhile, and the stalled one finishes once the fault clears.
// A truncate's removal_stalled is degraded: raised at Warn, cleared at Info.
func TestAFailingRemovalWedgesNoOther(t *testing.T) {
	x := newResuming()
	logs := newLogRecorder()
	u := newUnit(t, func(d *engine.Deps) { x.Content = d.Content; d.Content = x; d.Logger = slog.New(logs) })
	f, g := u.create(t, "f"), u.create(t, "g")
	for _, id := range []entity.FileID{f, g} {
		u.write(t, id, 0, fill(16, 'a'))
		if err := u.e.CommitExistence(t.Context(), u.share.ID, id); err != nil {
			t.Fatal(err)
		}
	}
	x.mu.Lock()
	x.failing[f] = true
	x.mu.Unlock()
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err != nil {
		t.Fatal(err)
	}
	u.until(t, "f is removal_stalled", func() bool { return u.e.RemovalStalled(f) })
	if !logged(logs, slog.LevelWarn, "removal_stalled", f) {
		t.Error("no removal_stalled line at Warn names f")
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, g, 4); err != nil {
		t.Fatal(err)
	}
	u.until(t, "g's removal is pruned while f's fails", func() bool { return u.unpruned(t, g) == 0 })
	if n := u.unpruned(t, f); n != 1 {
		t.Errorf("f's failing removal: %d records in the store, want 1 not pruned", n)
	}
	x.mu.Lock()
	x.failing[f] = false
	x.mu.Unlock()
	u.until(t, "f's removal is pruned once the fault clears", func() bool { return u.unpruned(t, f) == 0 })
	// The loop clears the condition once the run that pruned returns, so the
	// clear is awaited, not read.
	u.until(t, "f's removal_stalled cleared at Info", func() bool {
		return logged(logs, slog.LevelInfo, "removal_stalled cleared", f) && !u.e.RemovalStalled(f)
	})
}

// A clock that passes a failed removal's backoff while the loop arms its
// timer runs the removal again, rather than leaving it a whole backoff late.
func TestAClockPastTheBackoffWhileTheLoopArmsRunsTheRemoval(t *testing.T) {
	x := &conflictingRemove{}
	u := newUnit(t, onRemove(x.remove))
	f := u.create(t, "f")
	u.write(t, f, 0, fill(16, 'a'))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}

	x.on.Store(true)

	// The first arm after the loop's retry of f's phase 1 fails moves the clock
	// past its backoff before the timer is armed, as a test's Advance racing
	// the loop can.
	before := u.e.LoopSteps(u.share.ID)
	var moved atomic.Bool
	u.e.OnRemovalArm(func() {
		if u.e.LoopSteps(u.share.ID) > before && moved.CompareAndSwap(false, true) {
			u.clock.Advance(time.Second)
		}
	})

	var d *vfserr.Delay

	err := u.e.Truncate(t.Context(), u.share.ID, f, 4)
	if !errors.As(err, &d) || d.Cause != vfserr.DelayConflict {
		t.Fatalf("a truncate whose phase 1 conflicts: %v, want ErrDelay(DelayConflict)", err)
	}
	eventually(t, "the clock moved between the loop's read and its arm", moved.Load)
	// The clock never moves again, so the bound is the assertion.
	eventually(t, "f's phase 1 run again without another advance", func() bool {
		return u.e.LoopSteps(u.share.ID) >= before+2
	})
}

// A phase 2 whose store never answers is cut at the conflict bound, so the
// queue moves on: another file's removal is pruned meanwhile.
func TestAStalledPhase2HoldsNoOther(t *testing.T) {
	x := newResuming()
	var f entity.FileID
	u := newUnit(t, func(d *engine.Deps) { x.Content = d.Content; d.Content = x },
		onResume(func(ctx context.Context, next engine.Content, s entity.ShareID, file entity.FileID) (bool, error) {
			if file == f { // its store never answers
				<-ctx.Done()
				return false, ctx.Err()
			}
			return next.Resume(ctx, s, file)
		}))
	u.e.SetConflictBound(10 * time.Millisecond)
	f = u.create(t, "f")
	g := u.create(t, "g")
	for _, id := range []entity.FileID{f, g} {
		u.write(t, id, 0, fill(16, 'a'))
		if err := u.e.CommitExistence(t.Context(), u.share.ID, id); err != nil {
			t.Fatal(err)
		}
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err != nil {
		t.Fatal(err)
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, g, 4); err != nil {
		t.Fatal(err)
	}
	u.until(t, "g's removal is pruned while f's phase 2 stalls", func() bool { return u.unpruned(t, g) == 0 })
}

// newCutUnit is the fence unit over a store whose small key budget runs a
// removal's phase 2 one hole a batch.
func newCutUnit(t *testing.T) *fenceUnit {
	t.Helper()
	fu := &fenceUnit{logs: newLogRecorder()}
	fu.unit = newUnitWith(t, unitConfig{
		kv: func(k kv.KV) kv.KV {
			fu.faults = kvtest.NewFaultKV(limitKV{KV: k, entries: metadatatest.FloorEntries})
			return fu.faults
		},
		deps: []func(*engine.Deps){func(d *engine.Deps) { d.Logger = slog.New(fu.logs) }},
	})
	fu.e.SetConflictBound(time.Hour)
	return fu
}

// holed writes n runs of f a page apart and commits each, so truncating f
// to 0 leaves phase 2 the n-1 holes between them to drop, one a batch.
func (u *unit) holed(t *testing.T, f entity.FileID, n int) {
	t.Helper()
	for i := range n {
		u.write(t, f, int64(i)*4096, fill(16, 'a'))
		if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
			t.Fatal(err)
		}
	}
}

// removalSet is a rule failing with err the writes of a removal record from
// the from-th on, count of them (every one when count is 0). Phase 1 writes
// the record once, and each phase 2 batch once more as it moves the cursor.
func removalSet(from, count int, err error) sim.Rule {
	return sim.Rule{Op: kvtest.OpSet, Key: "F‖*‖rm‖*", From: from, Count: count, Action: sim.FaultAction{Err: err}}
}

// cutRuns is the fault on the store that cuts each of phase 2's first n
// runs at the deadline once its first batch committed, as runs of a
// removal larger than one bound's worth of batches.
func cutRuns(t *testing.T, u *fenceUnit, n int) {
	t.Helper()
	rules := make([]sim.Rule, n)
	for i := range rules {
		rules[i] = removalSet(3+2*i, 1, context.DeadlineExceeded)
	}
	u.fault(t, rules...)
}

// A removal whose phase 2 needs more runs than removal_stalled allows
// failures, each advancing, is never reported stalled, and finishes.
func TestAnAdvancingPhase2IsNotStalled(t *testing.T) {
	u := newCutUnit(t)
	f := u.create(t, "f")
	u.holed(t, f, 10)
	cutRuns(t, u, 8)
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 0); err != nil {
		t.Fatal(err)
	}
	u.until(t, "f's removal is pruned", func() bool { return u.unpruned(t, f) == 0 })
	if n := u.e.Stats().RemovalRuns["advanced"]; n != 8 {
		t.Errorf("%d phase 2 runs advanced and were cut, want 8", n)
	}
	for _, r := range u.logs.records() {
		if strings.HasPrefix(r.Message, "removal_stalled") {
			t.Errorf("logged %q for a phase 2 that advanced on every run", r.Message)
		}
	}
}

// A phase 2 run whose prune fails is counted by Resume's answer: advanced
// when its Resume moved the cursor, so it runs again at once, and an error
// when it found nothing left, so it is retried after the backoff, the retry
// pruning the removal and counted done.
func TestAFailedPruneIsCountedAndRetried(t *testing.T) {
	u := newCutUnit(t)
	f := u.create(t, "f")
	u.holed(t, f, 2)
	u.fault(t, sim.Rule{Op: kvtest.OpDelete, Key: "F‖*‖rm‖*", Count: 2, Action: sim.FaultAction{Err: errInjected}})
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 0); err != nil {
		t.Fatal(err)
	}
	runs := func() map[string]int64 { return u.e.Stats().RemovalRuns }
	eventually(t, "phase 2's first two runs", func() bool { return runs()["done"]+runs()["error"] > 0 })
	if got := runs(); got["advanced"] != 1 || got["error"] != 1 || got["done"] != 0 {
		t.Fatalf("after two runs whose prunes failed: runs %v, want 1 advanced, 1 error and none done", got)
	}
	u.until(t, "f's removal is pruned and its run counted", func() bool {
		return u.unpruned(t, f) == 0 && runs()["done"] > 0
	})
	if got := runs(); got["error"] != 1 || got["done"] != 1 {
		t.Errorf("after the retry pruned: runs %v, want 1 error and 1 done", got)
	}
}

// refused has the store refuse every removal as invalid, as it refuses an
// operation it cannot apply.
func refused(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
	op.Kind = 0 // a kind the store refuses as invalid
	return next.Remove(ctx, s, file, epoch, op, pending, nil)
}

// A phase 1 the store refuses as invalid ends at once: the call answers an
// error, the guard is released and the truncate's operation leaves the
// entry, so the next removal of the file is not held behind it.
func TestARefusedPhase1EndsAndReleasesTheGuard(t *testing.T) {
	var on atomic.Bool // every removal is refused while on
	on.Store(true)
	u := newUnit(t, onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
		if on.Load() {
			return refused(ctx, next, s, file, epoch, op, pending)
		}
		return next.Remove(ctx, s, file, epoch, op, pending, nil)
	}))
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err == nil {
		t.Fatal("a refused phase 1 answered nil")
	}
	if u.e.GuardHeld(f) || len(u.e.Pending(f)) != 0 || u.e.RemovalsPending() != 0 {
		t.Fatalf("after the refusal: guard %v, pending %+v, queued items %d; want none",
			u.e.GuardHeld(f), u.e.Pending(f), u.e.RemovalsPending())
	}
	on.Store(false)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.e.Truncate(ctx, u.share.ID, f, 2); err != nil {
		t.Errorf("the next truncate: %v", err)
	}
}

// A phase 1 that ends on a terminal failure settles the journal's marker
// without the removal, so no later start re-applies it, and logs the loss
// of a file that still exists (RFC 8 §8.1).
func TestARefusedPhase1SettlesItsMarker(t *testing.T) {
	var logged lockedBuffer
	u := newUnitWith(t, unitConfig{
		deps: []func(*engine.Deps){func(d *engine.Deps) {
			d.Existence = removeHook{d.Existence, refused}
			d.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		}},
	})
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	written := u.e.Pending(f)[0].Version
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err == nil {
		t.Fatal("a refused phase 1 answered nil")
	}
	if got := u.j.Settled(journal.NewFileID(f)); got.Compare(written) <= 0 {
		t.Errorf("settled through %v after the refusal, want the truncate's version, above the write's %v", got, written)
	}
	if s := logged.String(); !strings.Contains(s, "level=ERROR") || !strings.Contains(s, "marker settled") {
		t.Errorf("the loss was not logged at Error: %q", s)
	}
}

// lockedBuffer is a bytes.Buffer a logger may write from any goroutine.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// endingStore is the store's existence view failing the next fail existence
// commits with a conflict, and recording the operations of each commit it
// passed. Its tests pair it with refused, so a removal ends on a terminal
// failure.
type endingStore struct {
	fail      atomic.Int32
	mu        sync.Mutex
	committed [][]metadata.PendingOp
}

func (x *endingStore) commit(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	if x.fail.Add(-1) >= 0 {
		return nil, metadata.ErrConflict
	}
	m, err := next.Commit(ctx, p, marks)
	if err == nil {
		x.mu.Lock()
		for _, pe := range p {
			x.committed = append(x.committed, pe.Ops)
		}
		x.mu.Unlock()
	}
	return m, err
}

func (x *endingStore) commits() [][]metadata.PendingOp {
	x.mu.Lock()
	defer x.mu.Unlock()
	return append([][]metadata.PendingOp(nil), x.committed...)
}

// endedTruncate writes 16 bytes at 0 of a new file and commits them, appends
// 16 more at 16 and makes them stable without committing their existence,
// as an append's stability point does, then truncates the file to 8 with
// the store refusing the removal. It answers the file, the append's
// version, and the store's size whenever the journal was settled.
func (u *unit) endedTruncate(t *testing.T, h *hookedHandle, lose bool) (f entity.FileID, appended journal.Version, sizes func() []int64) {
	t.Helper()
	var mu sync.Mutex
	var seen []int64
	f = u.create(t, "a")
	h.settle = func() {
		n, _ := u.fs.Store.Existence().Size(context.Background(), u.share.ID, f)
		mu.Lock()
		seen = append(seen, n)
		mu.Unlock()
	}
	u.write(t, f, 0, fill(16, 'a'))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	u.write(t, f, 16, fill(16, 'b'))
	appended = u.e.Pending(f)[0].Version
	if _, _, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0); err != nil {
		t.Fatal(err)
	}
	if lose {
		u.lose(f, 16, 16)
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 8); err == nil {
		t.Fatal("a refused phase 1 answered nil")
	}
	return f, appended, func() []int64 {
		mu.Lock()
		defer mu.Unlock()
		return append([]int64(nil), seen...)
	}
}

// After a truncate's terminal failure the append below it, stable but not
// yet committed, has its existence committed before the journal's marker is
// settled, so a crash after the settle, which leaves only the store, reads
// the append's range lost rather than past the end of the file. Settling
// without that commit leaves the store at the size before the append.
func TestATerminalRemovalCommitsTheExistenceBelowItBeforeItsSettle(t *testing.T) {
	x := &endingStore{}
	u, h := newHookedUnit(t, onRemove(refused), onCommit(x.commit))
	f, appended, sizes := u.endedTruncate(t, h, false)
	if s := sizes(); len(s) != 2 || s[1] != 32 {
		t.Errorf("the store's size at each settle: %v, want 32 at the truncate's", s)
	}
	c := x.commits()
	if len(c) == 0 || c[len(c)-1][0].Version != entity.JournalVersion(appended.Bytes()) {
		t.Errorf("commits %+v, want the last to commit the append", c)
	}
	u.e.ClearOps(f) // the crash: the engine's state goes, the store stays
	if _, err := u.e.Read(t.Context(), u.share.ID, f, 16, make([]byte, 16)); !errors.Is(err, vfserr.ErrLost) {
		t.Errorf("after the crash the append reads %v, want ErrLost", err)
	}
}

// The same with the append's record lost, its loss synced: its existence is
// committed lost, from the loss record, before the settle drops the record.
func TestATerminalRemovalCommitsALossBelowItBeforeItsSettle(t *testing.T) {
	x := &endingStore{}
	u, h := newHookedUnit(t, onRemove(refused), onCommit(x.commit))
	f, appended, sizes := u.endedTruncate(t, h, true)
	if s := sizes(); len(s) != 2 || s[1] != 32 {
		t.Fatalf("the store's size at each settle: %v, want 32 at the truncate's", s)
	}
	c := x.commits()
	if len(c) == 0 {
		t.Fatal("nothing committed")
	}
	last := c[len(c)-1]
	if len(last) != 1 || last[0].Version != entity.JournalVersion(appended.Bytes()) {
		t.Fatalf("the last commit %+v, want the append's", last)
	}
	if l := last[0].Lost; len(l) != 1 || l[0] != last[0].Extent {
		t.Errorf("the append committed with lost runs %v, want its whole extent %v", l, last[0].Extent)
	}
	u.e.ClearOps(f) // the crash: the engine's state goes, the store stays
	if _, err := u.e.Read(t.Context(), u.share.ID, f, 16, make([]byte, 16)); !errors.Is(err, vfserr.ErrLost) {
		t.Errorf("after the crash the append reads %v, want ErrLost", err)
	}
}

// An existence commit that fails after a terminal failure is retried by the
// queue with the guard held, and the marker stays unsettled until it commits.
func TestATerminalRemovalsFailedCommitIsRetried(t *testing.T) {
	x := &endingStore{}
	u := newUnit(t, onRemove(refused), onCommit(x.commit))
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	written := u.e.Pending(f)[0].Version
	id := journal.NewFileID(f)
	const failing = 1 << 20
	x.fail.Store(failing)
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 8); err == nil {
		t.Fatal("a refused phase 1 answered nil")
	}
	u.idleUntil(t, "the loop retrying the commit", func() bool { return x.fail.Load() <= failing-3 })
	if got := u.j.Settled(id); !u.e.GuardHeld(f) || got != (journal.Version{}) {
		t.Fatalf("while the commit fails: guard %v, settled through %v; want the guard held and nothing settled", u.e.GuardHeld(f), got)
	}
	x.fail.Store(0)
	u.idleUntil(t, "the retried commit", func() bool { return !u.e.GuardHeld(f) })
	if got := u.j.Settled(id); got.Compare(written) <= 0 {
		t.Errorf("settled through %v once the commit was retried, want the truncate's version, above the write's %v", got, written)
	}
	if n := u.size(t, f); n != 16 {
		t.Errorf("the store's size %d, want the write's 16", n)
	}
}
