package engine_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// resumeLog counts the phase 2 calls of each file, fails those of the files
// in failing, and holds the next call of a file in gates where it enters,
// whatever its ctx does.
type resumeLog struct {
	mu      sync.Mutex
	calls   map[entity.FileID]int
	failing map[entity.FileID]bool
	gates   map[entity.FileID]*resumeGate
}

// resumeGate holds one phase 2 call.
type resumeGate struct {
	entered, open chan struct{}
	release       func()
}

func newResumeLog() *resumeLog {
	return &resumeLog{
		calls:   map[entity.FileID]int{},
		failing: map[entity.FileID]bool{},
		gates:   map[entity.FileID]*resumeGate{},
	}
}

func (x *resumeLog) resume(
	ctx context.Context,
	next heldResume,
	s entity.ShareID,
	f entity.FileID,
) (bool, error) {
	x.mu.Lock()
	x.calls[f]++
	fail, g := x.failing[f], x.gates[f]
	delete(x.gates, f)
	x.mu.Unlock()

	if g != nil {
		close(g.entered)
		<-g.open
	}

	if fail {
		return false, errInjected
	}

	return next.Resume(ctx, s, f)
}

// fail makes the phase 2 calls of files fail, or stop failing.
func (x *resumeLog) fail(on bool, files ...entity.FileID) {
	x.mu.Lock()
	defer x.mu.Unlock()

	for _, f := range files {
		x.failing[f] = on
	}
}

// hold makes the next phase 2 call of f wait until release.
func (x *resumeLog) hold(t *testing.T, f entity.FileID) *resumeGate {
	g := &resumeGate{
		entered: make(chan struct{}),
		open:    make(chan struct{}),
	}
	g.release = sync.OnceFunc(func() {
		close(g.open)
	})
	t.Cleanup(g.release)

	x.mu.Lock()
	defer x.mu.Unlock()

	x.gates[f] = g

	return g
}

// of is how many phase 2 calls f had.
func (x *resumeLog) of(f entity.FileID) int {
	x.mu.Lock()
	defer x.mu.Unlock()

	return x.calls[f]
}

// truncatable is a new file of the unit with 16 bytes committed.
func (u *unit) truncatable(t *testing.T, name string) entity.FileID {
	t.Helper()

	f := u.create(t, name)
	u.write(t, f, 0, fill(16, 'a'))

	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}

	return f
}

// cut truncates f to size.
func (u *unit) cut(t *testing.T, f entity.FileID, size int64) {
	t.Helper()

	if err := u.e.Truncate(t.Context(), u.share.ID, f, size); err != nil {
		t.Fatal(err)
	}
}

// removalWork is the removal source's figures for the unit's share.
func (u *unit) removalWork(t *testing.T) workqueue.Stats {
	t.Helper()

	return removalWorkOf(t, u.e, u.share)
}

// removalWorkOf is what e's removal source holds of share sh.
func removalWorkOf(t *testing.T, e *engine.Engine, sh engine.Share) workqueue.Stats {
	t.Helper()

	for _, j := range e.Stats().Journals {
		if st, ok := j.Work[removalSource][sh.Shard]; ok {
			return st
		}
	}

	t.Fatal("the share is not in the removal source")

	return workqueue.Stats{}
}

// A phase 2 that fails is run again after its backoff, which doubles: not
// before 1 s and by 2 s for the first retry, not before 2 s and by 4 s for
// the next.
func TestAFailedPhase2IsRetriedAtADoublingBackoff(t *testing.T) {
	x := newResumeLog()
	u := newUnit(t, onResume(x.resume))
	f := u.truncatable(t, "a")

	x.fail(true, f)
	u.cut(t, f, 4)

	for _, step := range []struct {
		wait time.Duration
		runs int
	}{
		{0, 1},
		{time.Second - time.Nanosecond, 1},
		{time.Second + time.Nanosecond, 2},
		{2*time.Second - time.Nanosecond, 2},
		{2*time.Second + time.Nanosecond, 3},
	} {
		u.clock.Advance(step.wait)
		u.idle(t)

		if got := x.of(f); got != step.runs {
			t.Fatalf("%v further on: %d phase 2 runs, want %d", step.wait, got, step.runs)
		}
	}

	x.fail(false, f)
	u.clock.Advance(8 * time.Second)
	u.idle(t)

	if n := u.unpruned(t, f); n != 0 {
		t.Errorf("%d removals not pruned once the fault cleared, want 0", n)
	}

	// An entry kept for each file ever removed from would grow without end.
	if u.e.HasEntry(f) {
		t.Error("the file's entry is still in memory once its removals ended")
	}
}

// A lower offload.retry_max reaches a removal already in backoff: it runs
// within the new cap.
func TestALowerRetryMaxPullsARemovalInBackoffIn(t *testing.T) {
	x := newResumeLog()
	u := newUnit(t, onResume(x.resume))
	f := u.truncatable(t, "a")

	x.fail(true, f)
	u.cut(t, f, 4)
	u.idle(t)

	// Each step passes the longest backoff of the run before it.
	for wait := 2 * time.Second; wait <= 16*time.Second; wait *= 2 {
		u.clock.Advance(wait)
		u.idle(t)
	}

	// The next backoff is of 5 s at least.
	runs := x.of(f)

	s := enginetest.Settings
	s.OffloadRetryMin = time.Second
	s.OffloadRetryMax = 2 * time.Second
	s.OffloadRetryMaxPressure = 2 * time.Second

	if err := u.e.Apply(s); err != nil {
		t.Fatal(err)
	}

	u.clock.Advance(2 * time.Second)
	u.idle(t)

	if got := x.of(f); got != runs+1 {
		t.Errorf("%d phase 2 runs within the lowered cap, want 1", got-runs)
	}
}

// Many removals of one file are one entry of the queue, and one run finishes
// all of them.
func TestTheRemovalsOfOneFileAreOneEntry(t *testing.T) {
	const n = 10

	x := newResumeLog()
	u := newUnit(t, onResume(x.resume))
	f := u.truncatable(t, "a")

	x.fail(true, f)

	for i := range n {
		u.cut(t, f, int64(n-i))
	}

	u.idle(t)

	if st := u.removalWork(t); st.Backoff != 1 || st.Pending != 0 {
		t.Errorf(
			"%d entries in backoff and %d pending for one file's removals, want 1 and 0",
			st.Backoff,
			st.Pending,
		)
	}

	if got := u.e.Stats().RemovalsPending; got != n {
		t.Errorf("RemovalsPending = %d, want %d", got, n)
	}

	x.fail(false, f)
	u.clock.Advance(time.Minute)
	u.idle(t)

	if got := u.unpruned(t, f); got != 0 {
		t.Errorf("%d of the removals not pruned after the run, want 0", got)
	}

	if got := u.e.Stats().RemovalsPending; got != 0 {
		t.Errorf("RemovalsPending = %d once all are done, want 0", got)
	}
}

// A run cut after it advanced is no failure: the next follows at once, with
// no backoff, and nothing is raised.
func TestAnAdvancingRunIsFollowedAtOnce(t *testing.T) {
	u := newCutUnit(t)
	f := u.create(t, "f")
	u.holed(t, f, 10)
	cutRuns(t, u, 8)
	u.cut(t, f, 0)
	u.idle(t)

	// The clock never moved, so a backoff would have left the removal.
	if n := u.unpruned(t, f); n != 0 {
		t.Errorf("%d removals not pruned with no time passed, want 0", n)
	}

	if runs := u.e.Stats().RemovalRuns; runs["advanced"] != 8 || runs["done"] != 1 ||
		runs["error"] != 0 {
		t.Errorf("runs %v, want 8 advanced, 1 done and no error", runs)
	}
}

// Every removal not done counts in the gauges, those the queue had no room
// for included, and the oldest is the first of them. A share that uses up
// what the queue leaves it loses no removal of the store's.
func TestTheGaugesCountRemovalsTheQueueRefused(t *testing.T) {
	const total, files = 4, 7

	x := newResumeLog()
	u := newUnitWith(t, unitConfig{
		unstarted: true,
		deps:      []func(*engine.Deps){onResume(x.resume)},
	})
	u.e.SetWorkTotals(0, total)

	if err := u.e.Start(t.Context(), []engine.Share{u.share}); err != nil {
		t.Fatal(err)
	}

	made := make([]entity.FileID, files)
	for i := range made {
		made[i] = u.truncatable(t, fmt.Sprint(i))
	}

	x.fail(true, made...)

	for _, f := range made {
		u.cut(t, f, 4)
		u.idle(t)
		u.clock.Advance(time.Millisecond)
	}

	st := u.e.Stats()
	if st.RemovalsPending != files {
		t.Errorf("RemovalsPending = %d, want %d: the refused ones count", st.RemovalsPending, files)
	}

	if want := files * time.Millisecond; st.OldestRemoval != want {
		t.Errorf("OldestRemoval = %v, want %v", st.OldestRemoval, want)
	}

	if n := u.e.RemovalsPending(); n > total {
		t.Errorf("%d files listed past the source's total of %d", n, total)
	}

	// The store still holds the removals of the files refused, which have no
	// entry, and the rescan finds them once the queue has room.
	x.fail(false, made...)
	u.until(t, "every removal done with no other one of its file", func() bool {
		left := 0
		for _, f := range made {
			left += u.unpruned(t, f)
		}

		return left == 0
	})
	u.until(t, "no removal counted once all are done", func() bool {
		return u.e.Stats().RemovalsPending == 0
	})
}

// A share past its own part of the queue's total has its removals refused as
// one past the total does: counted, and not listed.
func TestARemovalPastItsSharesRoomIsCountedNotKept(t *testing.T) {
	const room = 2 // of a total of 4, between the rig's two shares

	r := newRig(t, withRemovalTotal(2*room))
	r.begin(t)
	r.run()
	r.content.freeze(true)

	for i := range room + 1 {
		f := r.fileIn(t, r.one, fmt.Sprint(i))
		data := make([]byte, 8)

		_, err := r.e.Write(t.Context(), r.one.ID, f, 0, data, engine.WriteOpts{})
		if err != nil {
			t.Fatal(err)
		}

		if err := r.e.Truncate(t.Context(), r.one.ID, f, 4); err != nil {
			t.Fatal(err)
		}
	}

	if got := r.e.RemovalsPending(); got != room {
		t.Errorf("%d files listed, want the share's room of %d", got, room)
	}

	if got := r.e.Stats().RemovalsPending; got != room+1 {
		t.Errorf("RemovalsPending = %d, want all %d", got, room+1)
	}
}

// A removal the queue had no room for at a start stays in the store, counted,
// and a start before any rescan finishes it: nothing but its listing is lost.
func TestARestartFinishesTheRemovalsTheQueueRefused(t *testing.T) {
	r := newRig(t, withRemovalTotal(1))
	a := r.removalIn(t, r.one, "a", entity.VersionOf(2))
	b := r.removalIn(t, r.one, "b", entity.VersionOf(3))

	quiet := func() bool {
		return r.e.LoopParked(r.one.ID)
	}

	r.atRestart()

	// One share alone: a second one would split the total of one with it.
	if err := r.e.Start(t.Context(), []engine.Share{r.one}); err != nil {
		t.Fatal(err)
	}

	if got := r.e.Stats().RemovalsPending; got != 2 {
		t.Errorf("RemovalsPending = %d after a start with room for one of two, want 2", got)
	}

	r.wantPosted(t, 1)
	r.run()
	eventually(t, "the accepted removal ran", quiet)

	if got := r.listed(t); len(got) != 1 {
		t.Fatalf("%d removals left in the store, want the refused one alone", len(got))
	}

	if got := r.e.Stats().RemovalsPending; got != 1 {
		t.Errorf("RemovalsPending = %d once the accepted one finished, want 1", got)
	}

	r.restart(t)

	if err := r.start(t); err != nil {
		t.Fatal(err)
	}

	r.run()
	eventually(t, "the refused removal ran", quiet)

	if got := r.listed(t); len(got) != 0 {
		t.Errorf("%d removals left after the restart, want none", len(got))
	}

	for _, f := range []entity.FileID{a, b} {
		if got := r.content.resumed(f); got != 1 {
			t.Errorf("file %v resumed %d times, want 1", f, got)
		}
	}
}

// removalRecord is the key of the record of f's removal at version v.
func removalRecord(s entity.ShareID, f entity.FileID, v entity.JournalVersion) []byte {
	file := keys.ID(keys.ID([]byte{keys.KindF}, s[:]), f[:])

	return keys.Version(append(file, keys.FRm), v)
}

// removalEntry is the key of the entry of f's removal at version v in the
// unfinished-removal index of sh's shard.
func removalEntry(sh engine.Share, f entity.FileID, v entity.JournalVersion) []byte {
	index := append(keys.ID([]byte{keys.KindS}, sh.ID[:]), keys.SRr)

	return keys.Version(keys.ID(keys.Uint64(index, uint64(sh.Shard)), f[:]), v)
}

// A share bound at run time has the removals a crash left it finished with no
// restart, its index read once. A record that does not decode leaves the
// share bound and its file stalled, never finished.
func TestABindFinishesTheRemovalsLeftInTheStore(t *testing.T) {
	r := newRig(t)
	late := r.sibling(t, "late")
	good := r.removalIn(t, late, "good", entity.VersionOf(7))
	bad := r.removalIn(t, late, "bad", entity.VersionOf(8))
	key := removalRecord(late.ID, bad, entity.VersionOf(8))

	var record []byte

	set := func(ctx context.Context, value []byte) {
		if err := r.db.Update(ctx, func(tx kv.Txn) error {
			return tx.Set(key, value)
		}); err != nil {
			t.Error(err)
		}
	}

	if err := r.db.View(t.Context(), func(tx kv.Reader) error {
		b, err := tx.Get(key)
		record = bytes.Clone(b)

		return err
	}); err != nil {
		t.Fatal(err)
	}

	set(t.Context(), []byte{0xff})
	t.Cleanup(func() {
		set(context.Background(), record)
	})

	r.begin(t)
	r.run()

	if err := r.e.Bind(t.Context(), late); err != nil {
		t.Fatalf("Bind = %v, want the share bound with one record it cannot read", err)
	}

	if err := r.e.Idle(t.Context(), late.ID); err != nil {
		t.Fatal(err)
	}

	if p := r.content.prunedAt(good); !slices.Equal(
		p,
		[]entity.JournalVersion{entity.VersionOf(7)},
	) {
		t.Errorf("the readable removal was pruned at %v, want once at its version", p)
	}

	listed := 0

	for _, s := range r.content.listedShares() {
		if s == late.ID {
			listed++
		}
	}

	if listed != 1 {
		t.Errorf("the share's index was listed %d times, want 1", listed)
	}

	for range 4 {
		r.clock.Advance(time.Minute)

		if err := r.e.Idle(t.Context(), late.ID); err != nil {
			t.Fatal(err)
		}
	}

	if !r.e.RemovalStalled(bad) {
		t.Error("the file with the unreadable record is not removal_stalled after 5 runs")
	}

	if n := r.content.resumed(bad); n != 5 {
		t.Errorf("the file with the unreadable record ran %d phase 2, want one a run, 5", n)
	}
}

// A Bind that cannot list the share's removals refuses the share with that
// error: bound, their space would wait for a rescan to find them.
func TestAListingErrorRefusesTheBind(t *testing.T) {
	r := newRig(t)
	late := r.sibling(t, "late")
	boom := errors.New("an injected listing failure")

	r.begin(t)

	r.content.listErr = boom

	if err := r.e.Bind(t.Context(), late); !errors.Is(err, boom) {
		t.Errorf("Bind = %v, want the listing failure", err)
	}
}

// An index key that does not decode refuses the start that meets it, and the
// Bind: its removal may be the clone whose source a start protects, and no
// file can be named to stall instead.
func TestABadRemovalKeyRefusesTheStartAndTheBind(t *testing.T) {
	r := newRig(t)
	late := r.sibling(t, "late")

	badKey := func(sh engine.Share) []byte {
		key := removalEntry(sh, entity.FileID{}, entity.JournalVersion{})

		return key[:len(key)-keys.IDLen-6]
	}

	repair := r.damage(t, badKey(r.one), []byte{})

	if err := r.start(t); !errors.Is(err, entity.ErrRemovalKeyUnread) {
		t.Errorf("Start = %v, want ErrRemovalKeyUnread", err)
	}

	repair()
	r.restart(t)
	r.begin(t)
	r.damage(t, badKey(late), []byte{})

	if err := r.e.Bind(t.Context(), late); !errors.Is(err, entity.ErrRemovalKeyUnread) {
		t.Errorf("Bind = %v, want ErrRemovalKeyUnread", err)
	}
}

// damage makes the record at key read value, nil a record that is missing,
// until repair or the test's end.
func (r *rig) damage(t *testing.T, key, value []byte) (repair func()) {
	t.Helper()

	return damage(t, r.db, key, value)
}

// damage is the rig's damage in the store over db.
func damage(t *testing.T, db kv.KV, key, value []byte) (repair func()) {
	t.Helper()

	var record []byte

	set := func(ctx context.Context, value []byte) error {
		return db.Update(ctx, func(tx kv.Txn) error {
			b, err := tx.Get(key)
			if err != nil && !errors.Is(err, kv.ErrNotFound) {
				return err
			}

			if record == nil {
				record = bytes.Clone(b)
			}

			if value == nil {
				return tx.Delete(key)
			}

			return tx.Set(key, value)
		})
	}

	if err := set(t.Context(), value); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := set(context.Background(), record); err != nil {
			t.Error(err)
		}
	})

	return func() {
		t.Helper()

		if err := set(t.Context(), record); err != nil {
			t.Fatal(err)
		}
	}
}

// hasRecord reports whether the store holds a record at key.
func (r *rig) hasRecord(t *testing.T, key []byte) bool {
	t.Helper()

	err := r.db.View(t.Context(), func(tx kv.Reader) error {
		_, err := tx.Get(key)

		return err
	})
	if err != nil && !errors.Is(err, kv.ErrNotFound) {
		t.Fatal(err)
	}

	return err == nil
}

// fiveRuns has the file of late, a share just bound, run five times: once at
// once, then at its backoff.
func (r *rig) fiveRuns(t *testing.T, late engine.Share) {
	t.Helper()

	for i := range 5 {
		if i > 0 {
			r.clock.Advance(time.Minute)
		}

		r.idleSoon(t, late.ID)
	}
}

// idleSoon waits until the runs due of the share have ended. The bound is on
// real time and ends only a failing test, whose file is run without end.
func (r *rig) idleSoon(t *testing.T, s entity.ShareID) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := r.e.Idle(ctx, s); err != nil {
		t.Fatalf("Idle = %v, want nil: the share's file is run again with no backoff", err)
	}
}

// A run that advances a file's other removals does not clear the failures of
// the entry it cannot read: it is no progress for that entry.
func TestAnAdvanceKeepsTheFailuresOfABadRecord(t *testing.T) {
	r := newRig(t)
	late := r.sibling(t, "late")
	f := r.removalIn(t, late, "f", entity.VersionOf(8))
	r.damage(t, removalRecord(late.ID, f, entity.VersionOf(8)), nil)

	r.begin(t)
	r.content.stepAt = 3
	r.run()

	if err := r.e.Bind(t.Context(), late); err != nil {
		t.Fatal(err)
	}

	r.fiveRuns(t, late)

	if n := r.content.resumed(f); n != 6 {
		t.Errorf("the file ran %d phase 2, want 6: five that fail and one that advances", n)
	}

	if !r.e.RemovalStalled(f) {
		t.Error("the file is not removal_stalled after 5 runs that failed and one that advanced")
	}
}

// A share bound at run time finishes a file's other removals beside one whose
// record is missing, and the file still stalls: the runs that finish the rest
// do not clear its failures. A record that does not decode stops the rest too,
// since the store reads a file's removals together and refuses them all.
func TestABadRecordOfAFileAtBindAndItsOtherRemovals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		value   []byte
		cause   string
		pending int64
	}{
		{
			name:    "missing",
			cause:   "kv: key not found",
			pending: 1,
		},
		{
			name:    "does not decode",
			value:   []byte{0xff},
			cause:   "codec: unknown version 255",
			pending: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			late := r.sibling(t, "late")
			f := r.removalIn(t, late, "f", entity.VersionOf(8))
			r.truncateAt(t, late.ID, f, entity.VersionOf(9))
			r.damage(t, removalRecord(late.ID, f, entity.VersionOf(8)), tc.value)

			r.begin(t)
			r.run()

			if err := r.e.Bind(t.Context(), late); err != nil {
				t.Fatal(err)
			}

			r.fiveRuns(t, late)

			stays := tc.pending == 2
			if got := r.hasRecord(t, removalRecord(late.ID, f, entity.VersionOf(9))); got != stays {
				t.Errorf("the record of the file's other removal is left: %v, want %v", got, stays)
			}

			c, stalled := shareCondition(r.e.Stats(), late.ID, "removal_stalled", f)
			if !stalled {
				t.Error("the file is not removal_stalled after 5 runs")
			}

			if want := "file " + f.String() + ": engine: the unfinished removal at version " +
				"00000000000000000000000000000008: " + tc.cause; stalled && c.Detail != want {
				t.Errorf("the stall's detail is %q, want %q", c.Detail, want)
			}

			if n := r.e.Stats().Shares[late.ID].RemovalsPending; n != tc.pending {
				t.Errorf("%d removals pending, want %d", n, tc.pending)
			}
		})
	}
}

// A clone found not done as its destination's share is bound at run time runs
// none of its batches, since nothing holds its source: neither alone nor
// beside a removal whose record is missing, whichever the index lists first.
// An older truncate of the file finishes, and the stall still names the clone.
func TestACloneFoundAtBindRunsNoBatch(t *testing.T) {
	for _, tc := range []struct {
		name           string
		clone, missing uint64
		truncate       uint64
	}{
		{
			name:  "alone",
			clone: 8,
		},
		{
			name:    "before a missing record",
			clone:   8,
			missing: 9,
		},
		{
			name:    "after a missing record",
			clone:   9,
			missing: 8,
		},
		{
			name:     "after a truncate",
			clone:    9,
			truncate: 8,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			late := r.sibling(t, "late")
			f := r.fileIn(t, late, "f")
			r.commitSize(t, late.ID, f, 8192)

			if tc.missing > 0 {
				r.damage(t, removalEntry(late, f, entity.VersionOf(tc.missing)), []byte{})
			}

			truncate := entity.VersionOf(tc.truncate)
			if tc.truncate > 0 {
				r.truncateAt(t, late.ID, f, truncate)
			}

			r.leftClone(t, late, f, entity.VersionOf(tc.clone))
			r.begin(t)
			r.run()

			if err := r.e.Bind(t.Context(), late); err != nil {
				t.Fatal(err)
			}

			r.fiveRuns(t, late)

			r.wantCloneLeft(t, late, f, entity.RemoveClone)

			if tc.truncate > 0 && !r.removalDone(t, late, f, truncate) {
				t.Error("the truncate older than the clone is not done")
			}
		})
	}
}

// removalDone reports whether the batches of f's removal at version v are done.
func (r *rig) removalDone(
	t *testing.T,
	sh engine.Share,
	f entity.FileID,
	v entity.JournalVersion,
) bool {
	t.Helper()

	for u, err := range r.fs.Store.Content().UnfinishedRemovals(
		t.Context(),
		sh.ID,
		uint64(sh.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatal(err)
		}

		if u.File == f && u.Version == v {
			return u.Removal.Done
		}
	}

	return true
}

// leftClone writes phase 1 of a clone, at version v, of a new file of share sh
// onto the end of f, a file of 8192 bytes of the same share, through the store:
// what a crash leaves of a clone for the next start.
func (r *rig) leftClone(t *testing.T, sh engine.Share, f entity.FileID, v entity.JournalVersion) {
	t.Helper()

	src := r.fileIn(t, sh, "source of "+fname(f))
	r.commitSize(t, sh.ID, src, 8192)

	op := metadata.CloneOp{
		Share:   sh.ID,
		File:    f,
		Version: v,
		Time:    committed,
		Spec: entity.CloneSpec{
			SrcShare: sh.ID,
			Src:      src,
			DstOff:   8192,
			Len:      4096,
			AsOf:     entity.VersionOf(1),
		},
	}
	if err := r.fs.Store.Existence().Clone(t.Context(), op, nil); err != nil {
		t.Fatal(err)
	}
}

// wantCloneLeft checks that no batch finished the clone left in f, and that a
// removal_stalled of f, of a removal of one of kinds, waits for the restart it
// needs.
func (r *rig) wantCloneLeft(
	t *testing.T,
	sh engine.Share,
	f entity.FileID,
	kinds ...entity.RemovalKind,
) {
	t.Helper()

	left := false

	for u, err := range r.fs.Store.Content().UnfinishedRemovals(
		t.Context(),
		sh.ID,
		uint64(sh.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil { // a record the test made unreadable: the clone is another
			continue
		}

		left = left || u.File == f && u.Removal.Kind == entity.RemoveClone && !u.Removal.Done
	}

	if !left {
		t.Errorf("the clone into %v was finished, with nothing holding its source", f)
	}

	const why = ": engine: waiting behind an unfinished clone"

	conds := r.e.Stats().Shares[sh.ID].Conditions

	if !slices.ContainsFunc(conds, func(c engine.Condition) bool {
		return c.Name == "removal_stalled" &&
			slices.ContainsFunc(kinds, func(k entity.RemovalKind) bool {
				return c.Detail == "file "+f.String()+", kind "+k.String()+why
			})
	}) {
		t.Errorf("the conditions are %+v, want a removal_stalled of %v, kind %v%s",
			conds, f, kinds, why)
	}
}

// A share bound at run time with a clone not done in each of two files, one
// more than the queue takes, forgets one of the two with its reason. A
// truncate of that file, posted anew, runs no batch of the clone, and the file
// says again what it waits for.
func TestATruncateOfAForgottenCloneFileRunsNoBatch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		total int
		other bool // a file of each other share takes a place of the total
	}{
		{
			name:  "refused by the share's full room",
			total: 4,
		},
		{
			name:  "refused at the total",
			total: 3,
			other: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, withRemovalTotal(tc.total))
			late := r.sibling(t, "late")
			files := []entity.FileID{r.fileIn(t, late, "a"), r.fileIn(t, late, "b")}

			for i, f := range files {
				r.commitSize(t, late.ID, f, 8192)
				r.leftClone(t, late, f, entity.VersionOf(uint64(8+i)))
			}

			listed := 1

			if tc.other {
				r.removalIn(t, r.one, "other", entity.VersionOf(2))
				r.removalIn(t, r.two, "other", entity.VersionOf(2))

				listed += 2
			}

			r.begin(t)
			r.content.freeze(true)
			r.run()

			if err := r.e.Bind(t.Context(), late); err != nil {
				t.Fatal(err)
			}

			if got := r.e.RemovalsPending(); got != listed {
				t.Fatalf("%d files listed after the Bind, want %d: one clone's was refused",
					got, listed)
			}

			for _, f := range files {
				err := r.e.Truncate(t.Context(), late.ID, f, 4096)
				if !isDelay(err, vfserr.DelayCommit) {
					t.Fatalf("Truncate = %v, want DelayCommit", err)
				}
			}

			// The other shares gone, both files have room to run in.
			for _, s := range []engine.Share{r.one, r.two} {
				if err := r.e.Unbind(t.Context(), s.ID, false); err != nil {
					t.Fatal(err)
				}

				if err := r.e.Drop(t.Context(), s.ID, s.Tag); err != nil {
					t.Fatal(err)
				}
			}

			r.content.freeze(false)
			r.fiveRuns(t, late)

			for _, f := range files {
				// The clone of one of the two is listed, the other has only its
				// truncate left.
				r.wantCloneLeft(t, late, f, entity.RemoveClone, entity.RemoveTruncate)
			}
		})
	}
}

// A truncate or a deallocate refused for a clone only a restart finishes is that
// file's failure alone: retried for minutes with no commit beside it, the node
// never fences, another file's write is acknowledged, and the file stalls.
func TestAChangeBehindALeftCloneDoesNotFenceTheNode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   entity.RemovalKind
		change func(r *rig, s entity.ShareID, f entity.FileID) error
	}{
		{
			name: "truncate",
			kind: entity.RemoveTruncate,
			change: func(r *rig, s entity.ShareID, f entity.FileID) error {
				return r.e.Truncate(t.Context(), s, f, 4096)
			},
		},
		{
			name: "deallocate",
			kind: entity.RemoveDeallocate,
			change: func(r *rig, s entity.ShareID, f entity.FileID) error {
				return r.e.Deallocate(t.Context(), s, f, 0, 4096)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			late := r.sibling(t, "late")
			f, other := r.fileIn(t, late, "f"), r.fileIn(t, late, "other")
			r.commitSize(t, late.ID, f, 8192)
			r.leftClone(t, late, f, entity.VersionOf(8))
			r.begin(t)
			r.run()

			if err := r.e.Bind(t.Context(), late); err != nil {
				t.Fatal(err)
			}

			if err := tc.change(r, late.ID, f); !isDelay(err, vfserr.DelayCommit) {
				t.Fatalf("the change = %v, want DelayCommit", err)
			}

			r.fiveRuns(t, late)
			r.fiveRuns(t, late) // eight minutes of the clock in all

			if err := r.writeErr(t, late.ID, other, 0); err != nil {
				t.Errorf("a write to another file = %v, want it acknowledged", err)
			}

			if n := r.e.Stats().SelfFences; n != 0 {
				t.Errorf("the node fenced %d times, want 0", n)
			}

			r.wantCloneLeft(t, late, f, entity.RemoveClone)
			r.wantCloneLeft(t, late, f, tc.kind)
		})
	}
}

// The reason a stalled truncate gives is its latest failure's: once the store no
// longer refuses it for a clone, its stall no longer names the clone.
func TestAStalledTruncateSaysWhatItsLastRunWaitedOn(t *testing.T) {
	var behind atomic.Bool

	behind.Store(true)

	u := newUnit(t, onRemove(func(
		context.Context,
		engine.Existence,
		entity.ShareID,
		entity.FileID,
		uint64,
		metadata.RemoveOp,
		[]metadata.PendingOp,
	) error {
		if behind.Load() {
			return entity.ErrDelay
		}

		return metadata.ErrConflict
	}))
	f := u.truncatable(t, "f")
	reason := func() string {
		c, _ := shareCondition(u.e.Stats(), u.share.ID, "removal_stalled", f)
		_, why, _ := strings.Cut(c.Detail, "kind truncate: ")

		return why
	}

	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); !isDelay(err, vfserr.DelayCommit) {
		t.Fatalf("Truncate = %v, want DelayCommit", err)
	}

	u.idleUntil(t, "a stall naming the clone", func() bool {
		return reason() == "engine: waiting behind an unfinished clone"
	})
	behind.Store(false)
	u.idleUntil(t, "a stall naming only the retry", func() bool {
		return reason() == "retried at its backoff"
	})
}

// A clone whose record does not read when its share is bound is not known for
// a clone, so its file is run. Once the record reads again those runs still
// run no batch of it, and the file says what it waits for.
func TestACloneUnreadableAtBindRunsNoBatchOnceItReads(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stalled bool // the file stalled on the record before it read again
	}{
		{
			name: "before the stall",
		},
		{
			name:    "once stalled",
			stalled: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cloneReadLater(t, tc.stalled)
		})
	}
}

// cloneReadLater repairs the clone's record before the file stalls on it, or
// with stalled after.
func cloneReadLater(t *testing.T, stalled bool) {
	t.Helper()

	r := newRig(t)
	late := r.sibling(t, "late")
	f := r.fileIn(t, late, "f")
	r.commitSize(t, late.ID, f, 8192)
	r.leftClone(t, late, f, entity.VersionOf(8))
	repair := r.damage(t, removalRecord(late.ID, f, entity.VersionOf(8)), []byte{0xff})

	r.begin(t)
	r.run()

	if err := r.e.Bind(t.Context(), late); err != nil {
		t.Fatal(err)
	}

	r.idleSoon(t, late.ID)

	if stalled {
		r.fiveRuns(t, late)
	}

	if got := r.e.RemovalStalled(f); got != stalled {
		t.Fatalf("the file is removal_stalled on the bad record: %v, want %v", got, stalled)
	}

	repair()

	before := r.content.resumed(f)

	r.fiveRuns(t, late)

	if r.content.resumed(f) == before {
		t.Fatal("the file ran no phase 2 once its record read: the test proves nothing")
	}

	r.wantCloneLeft(t, late, f, entity.RemoveClone)
}

// Two clones a start rebuilt, with room in the queue for one, both finish and
// release their sources: the one refused is owed by memory, so it is kept and
// runs once the other ends.
func TestARebuiltCloneTheQueueRefusedStillFinishes(t *testing.T) {
	r := newRig(t, withOpenState(), withRemovalTotal(2))
	a, b := r.newFile2(t, "a"), r.newFile2(t, "b")
	sources := map[entity.FileID]entity.FileID{
		a: r.cloneInto(t, r.one, a, entity.VersionOf(7)).Src,
		b: r.cloneInto(t, r.one, b, entity.VersionOf(8)).Src,
	}

	r.begin(t)

	if got := removalWorkOf(t, r.e, r.one).Dropped; got == 0 {
		t.Fatal("the queue had room for both clones: the test refuses nothing")
	}

	r.serve(t)
	r.run()

	for dst, src := range sources {
		r.cloneDone(t, src, dst)
	}

	r.until(t, "both clones' work ended", func() bool {
		return r.e.RemovalsPending() == 0
	})

	if got := r.unfinished(t, r.one); len(got) != 0 {
		t.Errorf("files %v still have an unfinished removal, want none", got)
	}

	for dst, src := range sources {
		if r.cloneSourceHeld(t, src) {
			t.Errorf("the source of the clone into %v is still held", dst)
		}
	}
}

// A truncate of a file whose removals are running, its batches run by that
// run, stays listed for its own prune: the run prunes only what was listed
// when it began.
func TestARemovalListedDuringARunIsPrunedByTheNext(t *testing.T) {
	x := newResumeLog()
	u := newUnit(t, onResume(x.resume))
	f := u.truncatable(t, "f")
	run := x.hold(t, f)

	u.cut(t, f, 8)
	within(t, "the phase 2 run began", run.entered)
	u.cut(t, f, 4)
	run.release()
	u.idle(t)

	if n := u.unpruned(t, f); n != 0 {
		t.Errorf("%d removals not pruned, want 0", n)
	}

	if n := x.of(f); n != 2 {
		t.Errorf("%d phase 2 runs, want 2", n)
	}
}

// A run whose store never answers ends at the conflict bound and is a failure,
// with no time passed on the engine's clock: it does not hold one of the few
// runs until the source's own limit.
func TestAPhase2RunEndsAtTheConflictBound(t *testing.T) {
	u := newUnit(t, onResume(func(
		ctx context.Context,
		_ heldResume,
		_ entity.ShareID,
		_ entity.FileID,
	) (bool, error) {
		<-ctx.Done()

		return false, ctx.Err()
	}))
	u.e.SetConflictBound(10 * time.Millisecond)

	f := u.truncatable(t, "f")

	// The bound is on real time, and a run's own deadline on the unit's
	// clock: past already, it would leave the bound out.
	u.clock.Advance(time.Since(u.clock.Now()) + time.Hour)
	u.cut(t, f, 4)

	eventually(t, "the run that never answers failed", func() bool {
		return u.e.Stats().RemovalRuns["error"] == 1
	})
}

// A file whose content records do not decode leaves the removals of the other
// files of its shard to finish at start, and is retried itself.
func TestAFilePhase2CannotReadStopsNoOther(t *testing.T) {
	r := newRig(t)

	var files []entity.FileID

	for i := range 3 {
		files = append(files, r.removalIn(t, r.one, fmt.Sprint(i), entity.VersionOf(uint64(i+2))))
	}

	bad := files[1]
	repair := r.corrupt(t, bad, keys.FRef)

	r.begin(t)
	r.run()

	if err := r.e.Idle(t.Context(), r.one.ID); err != nil {
		t.Fatal(err)
	}

	for i, f := range files {
		want := 1
		if f == bad {
			want = 0
		}

		if got := len(r.content.prunedAt(f)); got != want {
			t.Errorf("file %d pruned %d times, want %d", i, got, want)
		}
	}

	repair()
	r.clock.Advance(2 * time.Second)

	if err := r.e.Idle(t.Context(), r.one.ID); err != nil {
		t.Fatal(err)
	}

	if got := len(r.content.prunedAt(bad)); got != 1 {
		t.Errorf("the repaired file pruned %d times after its backoff, want 1", got)
	}
}

// scanKV counts the keys scans read, by the kind of the keys they were over,
// from when read is set.
type scanKV struct {
	kv.KV

	mu   sync.Mutex
	read map[byte]int
}

func (k *scanKV) View(ctx context.Context, fn func(kv.Reader) error) error {
	return k.KV.View(ctx, func(rd kv.Reader) error {
		return fn(scanReader{Reader: rd, k: k})
	})
}

func (k *scanKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	return k.KV.Update(ctx, func(tx kv.Txn) error {
		return fn(scanTxn{Txn: tx, k: k})
	})
}

// saw records a scan of prefix that read n keys.
func (k *scanKV) saw(prefix []byte, n int) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.read != nil {
		k.read[prefix[0]] += n
	}
}

// scan is rd's Scan, its keys counted.
func (k *scanKV) scan(rd kv.Reader, prefix, after []byte) iter.Seq2[kv.KeyValue, error] {
	return func(yield func(kv.KeyValue, error) bool) {
		n := 0

		defer func() {
			k.saw(prefix, n)
		}()

		for one, err := range rd.Scan(prefix, after) {
			n++

			if !yield(one, err) {
				return
			}
		}
	}
}

// scanReader is a View's reader, and scanTxn an Update's, with their scans
// counted.
type (
	scanReader struct {
		kv.Reader
		k *scanKV
	}
	scanTxn struct {
		kv.Txn
		k *scanKV
	}
)

func (r scanReader) Scan(prefix, after []byte) iter.Seq2[kv.KeyValue, error] {
	return r.k.scan(r.Reader, prefix, after)
}

func (r scanTxn) Scan(prefix, after []byte) iter.Seq2[kv.KeyValue, error] {
	return r.k.scan(r.Txn, prefix, after)
}

// A run of one file's removals reads the keys of that file only: the keys all
// the runs read grow with the number of files, not with its square, as they
// would if each run looked through the shard for what is left.
func TestARemovalReadsNoFileButItsOwn(t *testing.T) {
	const (
		n       = 1000
		perFile = 10
	)

	var scans *scanKV

	r := newRig(t, withStore(func(tb testing.TB) kv.KV {
		scans = &scanKV{KV: memKV(tb)}

		return scans
	}))
	r.db = scans

	for i := range n {
		r.removalIn(t, r.one, fmt.Sprintf("f%d", i), entity.VersionOf(uint64(i+2)))
	}

	r.begin(t)

	scans.mu.Lock()
	scans.read = map[byte]int{}
	scans.mu.Unlock()

	r.run()

	if err := r.e.Idle(t.Context(), r.one.ID); err != nil {
		t.Fatal(err)
	}

	r.gate.waitBatches(t, n)

	scans.mu.Lock()
	defer scans.mu.Unlock()

	if len(scans.read) == 0 {
		t.Fatal("no scan was recorded")
	}

	for kind, got := range scans.read {
		if got > perFile*n {
			t.Errorf(
				"the runs read %d %q keys for %d files, want %d a file at most",
				got,
				kind,
				n,
				perFile,
			)
		}
	}
}

// A removal committed between the publish of the shares and the moment they
// are tenants of the queue is run once Start is through, with no restart.
func TestARemovalBeforeItsShareIsATenantRuns(t *testing.T) {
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

		data := []byte("12345678")

		_, err := r.e.Write(context.Background(), s.ID, f, 0, data, engine.WriteOpts{})
		if err != nil {
			t.Fatal(err)
		}

		if err := r.e.CommitExistence(context.Background(), s.ID, f); err != nil {
			t.Fatal(err)
		}

		if err := r.e.Truncate(context.Background(), s.ID, f, 4); err != nil {
			t.Fatal(err)
		}

		sending.open()

		if err := returned(t, "Start", started); err != nil {
			t.Fatalf("Start = %v", err)
		}

		if err := r.e.Idle(context.Background(), s.ID); err != nil {
			t.Fatal(err)
		}

		left := r.fs.Store.Content().UnfinishedRemovals(
			context.Background(),
			s.ID,
			uint64(s.Shard),
			entity.FileID{},
			entity.JournalVersion{},
		)
		for one, err := range left {
			if err != nil {
				t.Fatal(err)
			}

			t.Errorf("the removal at version %x is still unfinished", one.Version)
		}
	})
}

// A Drop closes the share's handle only once the removal run in flight has
// returned. One whose ctx ends first answers its error and leaves the handle
// open, and the next waits again, closes it, and gives the write its Forget
// dropped its Done once.
func TestADropWaitsForTheRunInFlight(t *testing.T) {
	x := newResumeLog()
	u := newUnit(t, onResume(x.resume))
	f := u.truncatable(t, "a")

	var done atomic.Int32

	opts := engine.WriteOpts{
		Done: func() {
			done.Add(1)
		},
	}
	b := u.create(t, "b")

	if _, err := u.e.Write(t.Context(), u.share.ID, b, 0, []byte("x"), opts); err != nil {
		t.Fatal(err)
	}

	run := x.hold(t, f)

	u.cut(t, f, 4)
	within(t, "the phase 2 run began", run.entered)

	// Unbind waits for that run too, so only one its ctx ended leaves Drop a
	// run to wait for.
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	if err := u.e.Unbind(ended, u.share.ID, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("Unbind over the run in flight = %v, want context.Canceled", err)
	}

	if err := u.e.Drop(ended, u.share.ID, u.share.Tag); !errors.Is(err, context.Canceled) {
		t.Fatalf("Drop over the run in flight = %v, want context.Canceled", err)
	}

	u.wantEvents(t)

	joined := joinOf(u.e, "a removal batch")
	dropped := make(chan error, 1)

	go func() {
		dropped <- u.e.Drop(context.Background(), u.share.ID, u.share.Tag)
	}()

	reached(t, joined, dropped)
	u.wantEvents(t)
	run.release()

	if err := returned(t, "the drop", dropped); err != nil {
		t.Fatal(err)
	}

	u.wantEvents(t, handleClose(u.share))

	if n := done.Load(); n != 1 {
		t.Errorf("the dropped write got its Done %d times, want 1", n)
	}
}

// A truncate left with batches runs none of them while a clone is copied into
// its file and its source is not held: they are the clone's batches too. The
// clone's own phase 2 runs them once it holds the source.
func TestNoBatchRunsBeforeALiveClonesHold(t *testing.T) {
	x := newResumeLog()
	h := &faultHolds{}

	var refused atomic.Int64

	var held atomic.Bool

	h.onHold = func(context.Context) error {
		if held.Load() {
			return nil
		}

		refused.Add(1)

		return errInjected
	}

	u := clonedUnit(t, onResume(x.resume), func(d *engine.Deps) {
		d.Holds = h
	})

	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.committedFile(t, "dst", fill(mib, 'd'))

	x.fail(true, dst)
	u.cut(t, dst, 4096)
	u.idle(t)

	before := x.of(dst)
	x.fail(false, dst)

	answer := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})

	// Each run of the file whose hold is refused must leave its batches.
	u.until(t, "three runs of the file with the hold refused", func() bool {
		return refused.Load() >= 3
	})

	if got := x.of(dst) - before; got != 0 {
		t.Errorf("%d batches of the destination ran before the clone's hold, want 0", got)
	}

	held.Store(true)

	if err := u.answered(t, "the clone", answer); err != nil {
		t.Fatal(err)
	}

	u.idleUntil(t, "the destination's removals pruned", func() bool {
		return u.unpruned(t, dst) == 0
	})
}

// A clone into a file whose removals are running takes its journal step only
// once that run has returned.
func TestACloneWaitsOutARunningRemoval(t *testing.T) {
	x := newResumeLog()
	u, _ := clonedHookedUnit(t, onResume(x.resume))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.committedFile(t, "dst", fill(mib, 'd'))
	run := x.hold(t, dst)

	u.cut(t, dst, 4096)
	within(t, "the phase 2 run began", run.entered)

	joined := joinOf(u.e, "the removals of the clone's destination")
	answer := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	reached(t, joined, answer)

	if n := len(u.cloneMarkers(dst)); n != 0 {
		t.Errorf("%d clone markers in the journal while the removal runs, want 0", n)
	}

	run.release()

	if err := u.answered(t, "the clone", answer); err != nil {
		t.Fatal(err)
	}

	if got := u.read(t, dst, 0, mib); !bytes.Equal(got, fill(mib, 's')) {
		t.Error("the destination does not read the source")
	}
}

// A truncate held back by a clone that is then refused finishes with no
// restart, and costs few runs while it waits.
func TestATruncateBehindARefusedCloneFinishes(t *testing.T) {
	x := newResumeLog()
	u := clonedUnit(t, onResume(x.resume))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.committedFile(t, "dst", fill(mib, 'd'))

	x.fail(true, dst)
	u.cut(t, dst, 4096)
	u.idle(t)
	x.fail(false, dst)

	// The admitted hook runs with the clone registered on both files, and its
	// error refuses the clone.
	entered, refuse := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() {
		close(refuse)
	})
	t.Cleanup(release)

	answer := u.startClone(engine.WithAdmitted(context.Background(), func() error {
		close(entered)
		<-refuse

		return errInjected
	}), src, dst, vfserr.Extent{Len: mib})

	within(t, "the clone was admitted", entered)

	before, steps := x.of(dst), u.e.LoopSteps(u.share.ID)

	for range 60 {
		u.clock.Advance(time.Second)
		u.idle(t)
	}

	if got := x.of(dst) - before; got != 0 {
		t.Errorf("%d batches of the destination ran while the clone was registered, want 0", got)
	}

	// The waits are at least 1, 2 and 4 s, then half of the 10 s a removal waits
	// at most: 3 runs by 7 s, and 10 more in the 53 s left.
	if got := u.e.LoopSteps(u.share.ID) - steps; got < 1 || got > 13 {
		t.Errorf("%d runs in a minute behind the clone, want 1 to 13", got)
	}

	release()

	if err := u.answered(t, "the clone", answer); !errors.Is(err, errInjected) {
		t.Fatalf("the clone = %v, want its refusal", err)
	}

	u.clock.Advance(time.Minute)
	u.idle(t)

	if n := u.unpruned(t, dst); n != 0 {
		t.Errorf("%d removals of the destination not pruned, want 0", n)
	}
}

// Idle waits for a removal's prune in flight and for one due, and not for one
// in backoff.
func TestIdleAnswersARemovalInBackoff(t *testing.T) {
	x := newResumeLog()
	u := newUnit(t, onResume(x.resume))
	f := u.truncatable(t, "a")
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	x.fail(true, f)
	run := x.hold(t, f)
	u.cut(t, f, 4)
	within(t, "the phase 2 run began", run.entered)

	if err := u.e.Idle(ended, u.share.ID); !errors.Is(err, context.Canceled) {
		t.Errorf("Idle with a removal running = %v, want context.Canceled", err)
	}

	run.release()
	u.idle(t)

	if err := u.e.Idle(ended, u.share.ID); err != nil {
		t.Errorf("Idle with the removal in backoff = %v, want nil", err)
	}

	run = x.hold(t, f)

	u.clock.Advance(2 * time.Second)

	if err := u.e.Idle(ended, u.share.ID); !errors.Is(err, context.Canceled) {
		t.Errorf("Idle with the removal due again = %v, want context.Canceled", err)
	}

	within(t, "the retry began", run.entered)
}
