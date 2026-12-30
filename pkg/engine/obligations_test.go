package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// refusedRemove refuses the store's Remove with ErrConflict while on, and
// keeps the time of each refusal.
type refusedRemove struct {
	clock interface{ Now() time.Time }

	mu sync.Mutex
	on bool
	at []time.Time
}

func (x *refusedRemove) remove(
	ctx context.Context,
	next engine.Existence,
	share entity.ShareID,
	file entity.FileID,
	epoch uint64,
	op metadata.RemoveOp,
	pending []metadata.PendingOp,
) error {
	x.mu.Lock()
	refused := x.on

	if refused {
		x.at = append(x.at, x.clock.Now())
	}

	x.mu.Unlock()

	if refused {
		return metadata.ErrConflict
	}

	return next.Remove(ctx, share, file, epoch, op, pending, nil)
}

// refuse turns the refusals on or off.
func (x *refusedRemove) refuse(on bool) {
	x.mu.Lock()
	defer x.mu.Unlock()

	x.on = on
}

// times is when each refusal came.
func (x *refusedRemove) times() []time.Time {
	x.mu.Lock()
	defer x.mu.Unlock()

	return slices.Clone(x.at)
}

// A truncate whose phase 1 conflicts after its journal step keeps its file
// from every group commit until a retry commits it: a batch between two
// retries commits another file and leaves that one, whose write above the
// truncate would otherwise be recorded with the truncate missing below it.
// The retries come at a doubling backoff, and once one commits, the truncate
// and the write above it are both stored.
func TestNoGroupCommitTakesAFileBetweenTwoRetriesOfItsPhase1(t *testing.T) {
	x := &refusedRemove{}
	u := newUnit(t, onRemove(x.remove))
	x.clock = u.clock

	f, other := u.truncatable(t, "f"), u.create(t, "other")

	x.refuse(true)

	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); !isDelay(err, vfserr.DelayConflict) {
		t.Fatalf("Truncate = %v, want DelayConflict", err)
	}

	u.write(t, f, 8, fill(4, 'b'))

	applied := func() entity.JournalVersion {
		v, err := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, f)
		if err != nil {
			t.Fatal(err)
		}

		return v
	}
	before := applied()
	first := len(x.times()) // the call's own attempts

	for i := range 3 {
		u.idleUntil(t, "one more retry", func() bool {
			return len(x.times()) > first+i
		})
		u.write(t, other, int64(i), []byte("x"))

		if !u.e.GuardHeld(f) {
			t.Fatalf("after retry %d the truncate no longer guards its file", i+1)
		}

		if err := u.e.CommitExistence(t.Context(), u.share.ID, other); err != nil {
			t.Fatal(err)
		}

		if got := applied(); got != before {
			t.Fatalf("after retry %d a group commit took the file to %v, want it left at %v",
				i+1, got, before)
		}
	}

	at := x.times()[first:]
	for i, least := range []time.Duration{time.Second, 2 * time.Second} {
		if got := at[i+1].Sub(at[i]); got < least {
			t.Errorf("retry %d came %v after the one before it, want %v or more", i+2, got, least)
		}
	}

	x.refuse(false)
	u.idleUntil(t, "the truncate committed", func() bool {
		return !u.e.GuardHeld(f)
	})

	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}

	if got := applied(); got.Compare(before) <= 0 {
		t.Errorf("the file is applied at %v once the retry committed, want above %v", got, before)
	}

	want := slices.Concat(fill(4, 'a'), fill(4, 0), fill(4, 'b'))
	if got := u.read(t, f, 0, 12); !bytes.Equal(got, want) {
		t.Errorf("the file reads %q, want %q", got, want)
	}
}

// A Close that ends a truncate between two retries of its phase 1 leaves the
// file's truncate and the write above it out of its last group commit, and
// the next start applies both. A guard freed by Close would let that commit
// record the write and settle the journal past the truncate, which no start
// would then see.
func TestACloseBetweenTwoRetriesLeavesTheTruncateToTheNextStart(t *testing.T) {
	r := newRig(t)
	r.begin(t)
	r.run()

	ctx := t.Context()
	_, f := r.newFile(t, "a")
	write := func(off int64, p []byte) {
		opts := engine.WriteOpts{
			Done: func() {},
		}

		if _, err := r.e.Write(ctx, r.one.ID, f, off, p, opts); err != nil {
			t.Fatal(err)
		}
	}

	write(0, fill(16, 'a'))

	if err := r.e.CommitExistence(ctx, r.one.ID, f); err != nil {
		t.Fatal(err)
	}

	before := r.applied(t, f)

	r.ex.mu.Lock()
	r.ex.removeErr = metadata.ErrConflict
	r.ex.mu.Unlock()

	if err := r.e.Truncate(ctx, r.one.ID, f, 4); !isDelay(err, vfserr.DelayConflict) {
		t.Fatalf("Truncate = %v, want DelayConflict", err)
	}

	write(8, fill(4, 'b'))

	pending := r.e.Pending(f)
	above := pending[len(pending)-1].Version

	// Close's last group commit fails for good on the file if it takes it.
	closing, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := r.e.Close(closing); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}

	if got := r.applied(t, f); got != before {
		t.Errorf("Close's last group commit took the file to %v, want it left at %v", got, before)
	}

	r.ex.mu.Lock()
	r.ex.removeErr = nil
	r.ex.mu.Unlock()
	r.restart(t)

	mark := len(r.j.log())

	r.atRestart()

	if err := r.start(t); err != nil {
		t.Fatal(err)
	}

	got, want := r.calls(mark, "remove"), []string{"remove " + fname(f)}
	if !slices.Equal(got, want) {
		t.Errorf("the restart removed %v, want %v", got, want)
	}

	if got := r.applied(t, f); got.Compare(jver(above)) < 0 {
		t.Errorf("the restart applied the file through %v, want the write's %v", got, above)
	}

	if size, err := r.fs.Store.Existence().Size(ctx, r.one.ID, f); err != nil || size != 12 {
		t.Errorf("the file's size after the restart is %d, %v; want 12", size, err)
	}
}

// A Drop ends a truncate between two retries of its phase 1 and frees the
// guard it kept: nothing else names the file to Drop, which has no write
// pending, and a guard left would keep its entry for the life of the process.
func TestADropFreesTheGuardOfATruncateBetweenTwoRetries(t *testing.T) {
	x := &conflictingRemove{}
	u := newUnit(t, onRemove(x.remove))
	f := u.truncatable(t, "a")

	x.on.Store(true)

	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); !isDelay(err, vfserr.DelayConflict) {
		t.Fatalf("Truncate = %v, want DelayConflict", err)
	}

	if u.e.Due(u.rec, f) {
		t.Fatal("the file is due for a group commit: Drop would find it without its list")
	}

	u.unbind(t)

	if !u.e.GuardHeld(f) {
		t.Fatal("Unbind freed the truncate's guard: no retry is left for Drop to end")
	}

	if err := u.e.Drop(t.Context(), u.share.ID, u.share.Tag); err != nil {
		t.Fatal(err)
	}

	if u.e.GuardHeld(f) {
		t.Error("the truncate's guard is still held after Drop")
	}

	u.wantSlots(t, "the truncate ended with its share", 0)

	if got := u.e.FileEntries(); got != 0 {
		t.Errorf("%d file entries after Drop, want 0", got)
	}
}

// Close with every kind of removal work listed, one running, the others in
// their backoff and one refused by a share's full room, ends each once and
// leaves no goroutine behind, which the unit checks as the test ends.
func TestACloseWithEveryKindOfRemovalWorkLeavesNothingBehind(t *testing.T) {
	x := newResumeLog()
	u := limitedUnit(t, 5, onResume(x.resume))
	stored := u.truncatable(t, "stored")

	x.fail(true, stored)
	u.cut(t, stored, 4)

	var ended atomic.Int32

	entered := make(chan struct{})

	u.e.EnqueueKind(u.share.ID, entity.NewFileID(), entity.RemoveClone, true,
		func(ctx context.Context) {
			close(entered)
			<-ctx.Done()
		},
		func() {
			ended.Add(1)
		},
	)
	within(t, "the clone's run began", entered)

	items := make([]*loopItem, 0, 4)

	for _, kind := range []entity.RemovalKind{
		entity.RemoveTruncate,
		entity.RemoveDeallocate,
		entity.RemoveRelease,
	} {
		it := u.postItem(u.share.ID, kind, false, true)

		// Ten seconds are a backstop: the clone holds one run, not all of them.
		select {
		case <-it.entered:
		case <-time.After(10 * time.Second):
			t.Fatalf("the %v never ran beside the clone's run", kind)
		}

		items = append(items, it)
	}

	eventually(t, "the failed work is in its backoff", func() bool {
		return u.removalWork(t).Backoff == 4
	})

	items = append(items, u.post(u.share.ID, entity.RemoveTruncate, false))

	if got := u.removalWork(t).Dropped; got == 0 {
		t.Fatal("the queue had room for the last item: the test refuses nothing")
	}

	if err := u.e.Close(t.Context()); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}

	if got := ended.Load(); got != 1 {
		t.Errorf("the clone cut short ended %d times, want 1", got)
	}

	for i, it := range items {
		if got := it.ended.Load(); got != 1 {
			t.Errorf("item %d ended %d times, want 1", i, got)
		}
	}
}

// Two shares of one journal can hold the same file ID. The work of one share's
// file neither waits for the other's nor ends with it.
func TestTheSameFileIDInTwoSharesIsTwoFiles(t *testing.T) {
	u := newUnit(t)
	other := u.bindShare(t, "other", u.share.Namespace)
	f := entity.NewFileID()

	held := u.postItemOn(u.share.ID, f, entity.RemoveTruncate, true, true)
	release := sync.OnceFunc(func() {
		close(held.release)
	})
	t.Cleanup(release)

	within(t, "the first share's work began", held.entered)

	theirs := u.postItemOn(other, f, entity.RemoveTruncate, false, true)

	eventually(t, "the other share's work ran beside the held one", func() bool {
		return theirs.ran.Load() == 1
	})

	release()
	u.dropped(t)

	if got := held.ended.Load(); got != 1 {
		t.Errorf("the dropped share's work ended %d times, want 1", got)
	}

	if got := theirs.ended.Load(); got != 0 {
		t.Errorf("the other share's work ended %d times with the Drop, want 0", got)
	}
}

// limitedUnit is a unit whose queue holds at most total files with removals,
// its deps changed by deps.
func limitedUnit(t *testing.T, total int, deps ...func(*engine.Deps)) *unit {
	t.Helper()

	u := newUnitWith(t, unitConfig{
		unstarted: true,
		deps:      deps,
	})
	u.e.SetWorkTotals(0, total)

	if err := u.e.Start(t.Context(), []engine.Share{u.share}); err != nil {
		t.Fatal(err)
	}

	return u
}

// conflicted truncates each of files with x refusing its phase 1, so each
// waits for its retry with its guard held.
func (u *unit) conflicted(t *testing.T, x *refusedRemove, files ...entity.FileID) {
	t.Helper()
	x.refuse(true)

	for _, f := range files {
		if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); !isDelay(err, vfserr.DelayConflict) {
			t.Fatalf("Truncate = %v, want DelayConflict", err)
		}
	}
}

// guarded is how many of files have their guard held.
func (u *unit) guarded(files ...entity.FileID) int {
	n := 0

	for _, f := range files {
		if u.e.GuardHeld(f) {
			n++
		}
	}

	return n
}

// A phase 1 retry the queue has no room for is not lost: only memory holds
// it, so its file would stay guarded until a restart. It runs as soon as a run
// of the share ends and makes room, with no wait on the clock.
func TestARetryTheQueueRefusedRunsWhenAnotherRunEnds(t *testing.T) {
	x := &refusedRemove{}
	u := limitedUnit(t, 1, onRemove(x.remove))
	x.clock = u.clock
	f := u.truncatable(t, "f")

	full := u.post(u.share.ID, entity.RemoveTruncate, true)
	within(t, "the work that fills the queue began", full.entered)

	u.conflicted(t, x, f)
	x.refuse(false)

	if got := u.removalWork(t).Dropped; got == 0 {
		t.Fatal("the queue had room for the retry: the test refuses nothing")
	}

	if u.guarded(f) != 1 {
		t.Fatal("the refused retry freed the file's guard")
	}

	close(full.release)
	u.idle(t)

	if u.guarded(f) != 0 {
		t.Error("the file is still guarded once the run that filled the queue ended")
	}

	if got := u.size(t, f); got != 4 {
		t.Errorf("the file's size is %d, want the truncate's 4", got)
	}
}

// Two phase 1 retries wait out their backoff when a new share halves the room
// of theirs, so the queue lets go of one. That one runs once the other's run
// ends, and not at the next restart.
func TestARetryEvictedByANewShareRunsWhenAnotherRunEnds(t *testing.T) {
	x := &refusedRemove{}
	u := limitedUnit(t, 2, onRemove(x.remove))
	x.clock = u.clock
	f, g := u.truncatable(t, "f"), u.truncatable(t, "g")

	u.conflicted(t, x, f, g)
	u.idle(t)
	u.bindShare(t, "other", u.share.Namespace)

	if st := u.removalWork(t); st.Backoff != 1 {
		t.Fatalf("%d retries wait in the queue beside a new share, want 1 of the 2", st.Backoff)
	}

	x.refuse(false)
	u.clock.Advance(time.Minute)
	u.idle(t)

	if n := u.guarded(f, g); n != 0 {
		t.Errorf("%d files still guarded once the retry left in the queue ran, want 0", n)
	}
}

// The room a dropped share gives back is used at once: the retry the queue
// had let go of when that share came is handed to it again by the Drop, and
// runs with no wait on the clock.
func TestARetryEvictedByAShareRunsWhenThatShareIsDropped(t *testing.T) {
	x := &refusedRemove{}
	u := limitedUnit(t, 2, onRemove(x.remove))
	x.clock = u.clock
	f, g := u.truncatable(t, "f"), u.truncatable(t, "g")

	u.conflicted(t, x, f, g)
	u.idle(t)

	other := enginetest.AddShare(t, u.fs.Store, "other", 1<<30)
	other.Namespace = u.share.Namespace

	if err := u.e.Bind(t.Context(), other); err != nil {
		t.Fatal(err)
	}

	x.refuse(false)

	if err := u.e.Unbind(t.Context(), other.ID, false); err != nil {
		t.Fatal(err)
	}

	u.idle(t)

	if n := u.guarded(f, g); n != 2 {
		t.Fatalf("%d files guarded before the Drop, want 2", n)
	}

	if err := u.e.Drop(t.Context(), other.ID, other.Tag); err != nil {
		t.Fatal(err)
	}

	u.idle(t)

	if n := u.guarded(f, g); n != 1 {
		t.Errorf("%d files guarded after the Drop, want 1: only the one in backoff waits", n)
	}
}

// A run that is to be retried when a new share left the queue less room than
// the runs in flight is let go by the queue at its end. It runs again once
// another run ends.
func TestARetryPastItsSharesRoomRunsAgain(t *testing.T) {
	u := limitedUnit(t, 2)

	var ran atomic.Int32

	entered, release := make(chan struct{}), make(chan struct{})
	first := sync.OnceFunc(func() {
		close(entered)
		<-release
	})

	u.e.EnqueueAnswer(u.share.ID, entity.NewFileID(), func() bool {
		first()

		return ran.Add(1) == 1
	})

	other := u.post(u.share.ID, entity.RemoveTruncate, true)

	within(t, "the first run began", entered)
	within(t, "the other run began", other.entered)

	u.bindShare(t, "other", u.share.Namespace)
	close(release)
	eventually(t, "the first run ended", func() bool {
		return u.removalWork(t).Running == 1
	})

	if st := u.removalWork(t); st.Backoff != 0 {
		t.Fatalf("%d retries wait in the queue, want 0: it has room for the other run alone",
			st.Backoff)
	}

	close(other.release)
	u.idle(t)

	if got := ran.Load(); got != 2 {
		t.Errorf("the retried run ran %d times, want 2", got)
	}
}

// Unbind waits for a clone in flight, and leaves a truncate's phase 1 retry
// parked: the truncate runs no more, keeps its guard, and the Drop that
// follows frees it.
func TestUnbindWaitsForTheCloneAndParksTheTruncate(t *testing.T) {
	x := &refusedRemove{}
	u := newUnit(t, onRemove(x.remove))
	x.clock = u.clock
	f := u.truncatable(t, "f")
	other := u.bindShare(t, "other", u.share.Namespace)

	clone := u.post(u.share.ID, entity.RemoveClone, true)
	within(t, "the clone's run began", clone.entered)

	u.conflicted(t, x, f)
	eventually(t, "the truncate waits for its retry", func() bool {
		return u.removalWork(t).Backoff == 1
	})

	refusals := len(x.times())
	waiting := joinOf(u.e, "a removal batch")
	unbound := u.unbinding(t)

	reached(t, waiting, unbound)
	close(clone.release)

	if err := returned(t, "Unbind", unbound); err != nil {
		t.Fatalf("Unbind = %v, want nil", err)
	}

	u.clock.Advance(time.Minute)

	// The two shares have one queue, so this waits for a run of either.
	// A parked truncate posted again would run without end, so the wait is
	// bounded, on real time: it ends only in a test that fails.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := u.e.Idle(ctx, other); err != nil {
		t.Fatalf("Idle = %v, want nil: the parked truncate runs again and again", err)
	}

	if got := len(x.times()); got != refusals {
		t.Errorf("the truncate's phase 1 ran %d times after the Unbind, want 0", got-refusals)
	}

	if u.guarded(f) != 1 {
		t.Error("the parked truncate lost its guard before the Drop")
	}

	if err := u.e.Drop(t.Context(), u.share.ID, u.share.Tag); err != nil {
		t.Fatal(err)
	}

	if u.guarded(f) != 0 {
		t.Error("the truncate's guard is still held after the Drop")
	}
}

// Clones rebuilt from their removal records, more of them than the queue has
// runs, wait for a source shard nobody serves without taking the runs for
// themselves: a truncate of another file finishes beside them, and Close
// returns while they still wait.
func TestClonesWaitingForTheirSourcesShardLeaveRunsForOthers(t *testing.T) {
	const clones = 5 // one more than the runs the queue has at once

	r := newRig(t, withOpenState())

	for i := range clones {
		_, f := r.newFile(t, fmt.Sprintf("clone%d", i))
		r.cloneInto(t, r.one, f, entity.VersionOf(uint64(i+2)))
	}

	r.e.SetConflictBound(10 * time.Millisecond)
	r.begin(t)
	r.run()

	ctx := t.Context()
	_, f := r.newFile(t, "other")

	opts := engine.WriteOpts{
		Done: func() {},
	}
	if _, err := r.e.Write(ctx, r.one.ID, f, 0, fill(16, 'a'), opts); err != nil {
		t.Fatal(err)
	}

	if err := r.e.CommitExistence(ctx, r.one.ID, f); err != nil {
		t.Fatal(err)
	}

	if err := r.e.Truncate(ctx, r.one.ID, f, 4); err != nil {
		t.Fatal(err)
	}

	r.until(t, "the truncate beside the waiting clones done", func() bool {
		return !slices.Contains(r.unfinished(t, r.one), f)
	})

	if err := r.e.Close(ctx); err != nil {
		t.Fatalf("Close beside the waiting clones = %v, want nil", err)
	}

	if got := len(r.unfinished(t, r.one)); got != clones {
		t.Errorf("%d removals left in the store, want the %d clones'", got, clones)
	}
}

// unfinished is the files of share s's removals the store holds unfinished.
func (r *rig) unfinished(t *testing.T, s engine.Share) []entity.FileID {
	t.Helper()

	var files []entity.FileID

	left := r.fs.Store.Content().UnfinishedRemovals(
		t.Context(),
		s.ID,
		uint64(s.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	)
	for one, err := range left {
		if err != nil {
			t.Fatal(err)
		}

		files = append(files, one.File)
	}

	return files
}

// A removal whose phase 1 conflicts between the publish of its share and the
// moment the share is a tenant of the queue has only memory to say it is
// owed: it runs once the share is a tenant, with no restart.
func TestARetryBeforeItsShareIsATenantRuns(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		sending, _ := r.heldSend(t, func(one workSend) bool {
			return one.source == removalSource
		})
		started := async(func() error {
			return r.e.Start(context.Background(), r.shares)
		})

		reachedGate(t, "Start's add to the removal source", sending)

		s := r.shares[0]
		f := r.create(t, s)
		ctx := context.Background()

		_, err := r.e.Write(ctx, s.ID, f, 0, []byte("12345678"), engine.WriteOpts{})
		if err != nil {
			t.Fatal(err)
		}

		if err := r.e.CommitExistence(ctx, s.ID, f); err != nil {
			t.Fatal(err)
		}

		r.set(func() {
			r.removeErr = metadata.ErrConflict
		})

		if err := r.e.Truncate(ctx, s.ID, f, 4); !isDelay(err, vfserr.DelayConflict) {
			t.Fatalf("Truncate = %v, want DelayConflict", err)
		}

		r.set(func() {
			r.removeErr = nil
		})
		sending.open()

		if err := returned(t, "Start", started); err != nil {
			t.Fatalf("Start = %v", err)
		}

		if err := r.e.Idle(ctx, s.ID); err != nil {
			t.Fatal(err)
		}

		if r.e.GuardHeld(f) {
			t.Error("the file is still guarded once its share is a tenant: its retry never ran")
		}
	})
}
