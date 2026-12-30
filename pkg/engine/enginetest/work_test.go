package enginetest

import (
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

const (
	// runBackstop bounds, in real time, each wait of these tests for the
	// scheduler's runs, which go on their own goroutines.
	runBackstop = time.Minute
	// runPoll is the real time between two looks at what a wait is for.
	runPoll = 10 * time.Millisecond
)

// awaitRuns moves the clock a second at a time, so a run in backoff is due
// again, until cond holds. It moves only while every run going is blocked: a
// clock moved under a slow one passes its bound and cuts it short.
func awaitRuns(t *testing.T, f *Fixture, what string, cond func() bool) {
	t.Helper()

	for end := time.Now().Add(runBackstop); !cond(); time.Sleep(runPoll) {
		if time.Now().After(end) {
			t.Fatalf("%s: not within %v", what, runBackstop)
		}

		if removalsRunning(f) == f.BlockedRuns() {
			f.Clock.Advance(time.Second)
		}
	}
}

// removalsRunning is how many removal runs the scheduler counts as going,
// blocked ones included.
func removalsRunning(f *Fixture) int {
	n := 0

	for _, st := range f.E.Stats().Journals[f.Dir].Work["removal"] {
		n += st.Running
	}

	return n
}

// written is a new file of share s, in root, holding a few bytes.
func written(
	t *testing.T,
	f *Fixture,
	s engine.Share,
	root entity.Handle,
	name string,
) entity.FileID {
	t.Helper()

	_, file := f.FS.Create(t, f.FS.Admin, root, name, metadata.Regular(0o644))
	opts := engine.WriteOpts{Done: func() {}}

	if _, err := f.E.Write(t.Context(), s.ID, file.ID, 0, []byte(name), opts); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}

	return file.ID
}

// truncate truncates file id of share s to zero, which posts one removal.
func truncate(t *testing.T, f *Fixture, s engine.Share, id entity.FileID) {
	t.Helper()

	if err := f.E.Truncate(t.Context(), s.ID, id, 0); err != nil {
		t.Fatalf("truncate %v: %v", id, err)
	}
}

// removalOf is file id's removal in share s, and whether the store still
// lists it: a removal leaves the list once its run finished and pruned it.
func removalOf(
	t *testing.T,
	f *Fixture,
	s engine.Share,
	id entity.FileID,
) (entity.Removal, bool) {
	t.Helper()

	left := f.FS.Store.Content().UnfinishedRemovals(
		t.Context(),
		s.ID,
		uint64(s.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	)
	for u, err := range left {
		if err != nil {
			t.Fatalf("UnfinishedRemovals: %v", err)
		}

		if u.File == id {
			return u.Removal, true
		}
	}

	return entity.Removal{}, false
}

// One hold takes one run of its shard, whatever else removes meanwhile:
// neither another shard's run, nor a caller's truncate, nor a second run of the
// shard is held, and the held run, which outlives its ctx,
// finishes once released.
func TestBlockNextRunHoldsOneRunUntilReleased(t *testing.T) {
	f := New(t)
	if err := f.E.Bind(t.Context(), f.Second); err != nil {
		t.Fatalf("Bind the second share: %v", err)
	}

	// Every write comes before the clock moves: a held run is a store call
	// that does not return, and the engine refuses writes behind one for long.
	theirs := written(t, f, f.Second, f.SecondRoot, "theirs")
	held := written(t, f, f.Share, f.FS.Root, "held")
	free := written(t, f, f.Share, f.FS.Root, "free")
	last := written(t, f, f.Share, f.FS.Root, "last")

	finished := func(s engine.Share, id entity.FileID) func() bool {
		return func() bool {
			_, left := removalOf(t, f, s, id)

			return !left
		}
	}

	release := f.BlockNextRun("removal", f.Share.Shard)

	truncate(t, f, f.Second, theirs)
	awaitRuns(
		t,
		f,
		"another shard's removal finishes with the hold armed",
		finished(f.Second, theirs),
	)

	truncate(t, f, f.Share, held)
	awaitRuns(t, f, "the shard's next run blocked", blocked(f))

	truncate(t, f, f.Share, free)
	awaitRuns(
		t,
		f,
		"a second run of the shard finishes beside the held one",
		finished(f.Share, free),
	)

	// The run's ctx ends long before the run counts as overdue: one that obeyed
	// it would be gone by then, and its removal retried and finished.
	awaitRuns(t, f, "the held run overdue", func() bool {
		work := f.E.Stats().Journals[f.Dir].Work["removal"]

		return work[f.Share.Shard].Overdue == 1 || finished(f.Share, held)()
	})

	if finished(f.Share, held)() {
		t.Fatal("the held run's removal finished before its release")
	}

	release()
	release()
	awaitRuns(t, f, "the held run's removal finishes once released", finished(f.Share, held))

	if n := f.BlockedRuns(); n != 0 {
		t.Errorf("BlockedRuns once the held run was released = %d, want 0", n)
	}

	// A hold released before any run is withdrawn: the next run takes the
	// hold armed after it.
	f.BlockNextRun("removal", f.Share.Shard)()
	release = f.BlockNextRun("removal", f.Share.Shard)

	truncate(t, f, f.Share, last)
	awaitRuns(t, f, "the run after a withdrawn hold blocked", blocked(f))

	if r, left := removalOf(t, f, f.Share, last); !left || r.Done {
		t.Errorf("the blocked run's removal = %+v (listed %v), want no batch of it run", r, left)
	}

	release()
	awaitRuns(t, f, "the last removal finishes", finished(f.Share, last))
}

// blocked reports whether one run is blocked.
func blocked(f *Fixture) func() bool {
	return func() bool {
		return f.BlockedRuns() == 1
	}
}

// A crash ends every hold, taken or not: the stopped process's run commits
// nothing once let go, and no run of the next process is held.
func TestCrashEndsTheHoldsOfBlockNextRun(t *testing.T) {
	f := New(t)
	held := written(t, f, f.Share, f.FS.Root, "held")

	f.BlockNextRun("removal", f.Share.Shard)
	f.BlockNextRun("removal", f.Share.Shard)
	truncate(t, f, f.Share, held)
	awaitRuns(t, f, "the shard's next run blocked", blocked(f))

	f.CrashAfter(func() {
		if r, left := removalOf(t, f, f.Share, held); !left || r.Done {
			t.Errorf(
				"the crashed process's removal = %+v (listed %v), want it listed and not done",
				r,
				left,
			)
		}
	})
	awaitRuns(t, f, "the next process's run finishes the removal", func() bool {
		_, left := removalOf(t, f, f.Share, held)

		return !left
	})
}

// TestRefuseBlockText checks which sources BlockNextRun refuses, and with what
// text. The offload source keeps its own until the engine's passes run on the
// work scheduler.
func TestRefuseBlockText(t *testing.T) {
	for source, want := range map[string]string{
		"removal": "",
		"offload": "fixture: the engine's work queue is not built",
		"remove":  `fixture: the work scheduler has no source "remove"`,
	} {
		if got := refuseBlock(source); got != want {
			t.Errorf("refuseBlock(%q) = %q, want %q", source, got, want)
		}
	}
}
