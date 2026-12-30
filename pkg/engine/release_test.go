package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// removalStalledWhile has every removal, while on, hold until its context ends,
// as under a store that commits nothing.
func removalStalledWhile(on *atomic.Bool) removeFn {
	return func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
		if on.Load() {
			<-ctx.Done()
			return ctx.Err()
		}
		return next.Remove(ctx, s, file, epoch, op, pending, nil)
	}
}

// unlinked creates a file with a pending write and unlinks its only name, so
// the store records its pending release.
func (u *unit) unlinked(t *testing.T, res *enginetest.Reservations) entity.FileID {
	t.Helper()
	f := u.create(t, "a")
	o, answered := res.Opts()
	_, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(8, 'a'), o)
	answered(err)
	if _, err := u.fs.Store.Namespace().Unlink(t.Context(), u.fs.Admin, u.fs.Root, []byte("a"), nil); err != nil {
		t.Fatal(err)
	}
	return f
}

// A release whose phase 1 commits within its call answers a nil channel and
// nil; the file is gone, its writes' Dones ran, and the journal is settled.
func TestAReleaseCommitsWithinItsCall(t *testing.T) {
	u := newUnit(t)
	res := enginetest.NewReservations(t)
	f := u.unlinked(t, res)
	written := u.e.Pending(f)[0].Version
	ch, err := u.e.Delete(t.Context(), u.share.ID, f)
	if ch != nil || err != nil {
		t.Fatalf("Delete: %v, %v; want a nil channel and nil", ch, err)
	}
	if _, err := u.fs.Store.Existence().Size(t.Context(), u.share.ID, f); !errors.Is(err, entity.ErrStale) {
		t.Errorf("the released file's record: %v, want it gone", err)
	}
	if n := res.Outstanding(); n != 0 {
		t.Errorf("%d writes without their Done", n)
	}
	if got := u.j.Settled(journal.NewFileID(f)); got.Compare(written) <= 0 {
		t.Errorf("settled through %v, want the release's version, above the write's %v", got, written)
	}
}

// A release a holder refuses, here the file's remaining name, answers
// ErrFileOpen: the file stays, its loss sequence is raised, and its writes'
// Dones ran.
func TestAnAbortedReleaseAnswersErrFileOpen(t *testing.T) {
	u := newUnit(t)
	res := enginetest.NewReservations(t)
	f := u.create(t, "a")
	o, answered := res.Opts()
	_, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(8, 'a'), o)
	answered(err)
	seq := u.e.LossSeq(u.share.ID, f)
	ch, err := u.e.Delete(t.Context(), u.share.ID, f)
	if ch != nil || !errors.Is(err, vfserr.ErrFileOpen) {
		t.Fatalf("Delete: %v, %v; want ErrFileOpen", ch, err)
	}
	if _, err := u.fs.Store.Existence().Size(t.Context(), u.share.ID, f); err != nil {
		t.Errorf("the file after the abort: %v, want it kept", err)
	}
	if got := u.e.LossSeq(u.share.ID, f); got <= seq {
		t.Errorf("loss sequence %d after the abort, %d before: the loss is not reported", got, seq)
	}
	if n := res.Outstanding(); n != 0 {
		t.Errorf("%d writes without their Done", n)
	}
}

// A release whose store stalls past its call's deadline is pending: Delete
// answers a channel and nil, and the channel yields nil once, after the
// store recovers and the queue's retry commits, the journal settled.
func TestAStalledReleaseIsPending(t *testing.T) {
	on := new(atomic.Bool)
	u := newUnit(t, onRemove(removalStalledWhile(on)))
	res := enginetest.NewReservations(t)
	f := u.unlinked(t, res)
	written := u.e.Pending(f)[0].Version
	on.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	ch, err := u.e.Delete(ctx, u.share.ID, f)
	if ch == nil || err != nil {
		t.Fatalf("Delete: %v, %v; want a channel and nil", ch, err)
	}
	on.Store(false)
	var got error
	u.until(t, "the channel yields", func() bool {
		select {
		case got = <-ch:
			return true
		default:
			return false
		}
	})
	if got != nil {
		t.Errorf("the channel yields %v, want nil", got)
	}
	if got := u.j.Settled(journal.NewFileID(f)); got.Compare(written) <= 0 {
		t.Errorf("settled through %v, want the release's version, above the write's %v", got, written)
	}
	if n := res.Outstanding(); n != 0 {
		t.Errorf("%d writes without their Done", n)
	}
}

// A release whose store committed it and then lost the answer is retried, finds
// its file gone and ends as one that committed: it yields nil, as an error
// would leave the file marked as being released until a restart, the write below
// it gets its Done, and its phase 2 runs.
func TestARetriedReleaseOfAFileAlreadyGoneYieldsNil(t *testing.T) {
	var tries atomic.Int64

	u := newUnit(t, onRemove(func(
		ctx context.Context, next engine.Existence, s entity.ShareID, f entity.FileID,
		epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp,
	) error {
		err := next.Remove(ctx, s, f, epoch, op, pending, nil)
		if tries.Add(1) > 1 {
			return err
		}

		if err != nil {
			t.Errorf("the first try: %v, want it committed", err)
		}

		<-ctx.Done()

		return ctx.Err()
	}))
	res := enginetest.NewReservations(t)
	f := u.unlinked(t, res)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	ch, err := u.e.Delete(ctx, u.share.ID, f)
	if ch == nil || err != nil {
		t.Fatalf("Delete: %v, %v; want a channel and nil", ch, err)
	}

	var got error

	u.until(t, "the channel yields", func() bool {
		select {
		case got = <-ch:
			return true
		default:
			return false
		}
	})

	if got != nil {
		t.Errorf("the channel yields %v, want nil", got)
	}

	if u.e.GuardHeld(f) {
		t.Error("the guard is still held once the release ended")
	}

	if n := res.Outstanding(); n != 0 {
		t.Errorf("%d writes without their Done", n)
	}

	u.until(t, "the release is pruned", func() bool { return u.unpruned(t, f) == 0 })
}

// A truncate or a deallocate retried until the store finds its file gone ends
// unapplied: the write below it is neither answered nor forgotten as if the
// removal had committed it, and is still the engine's to commit.
func TestARetriedRemovalOfAFileGoneCommitsNoWriteBelowIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(context.Context, *unit, entity.FileID) error
	}{
		{"truncate", func(ctx context.Context, u *unit, f entity.FileID) error {
			return u.e.Truncate(ctx, u.share.ID, f, 4)
		}},
		{"deallocate", func(ctx context.Context, u *unit, f entity.FileID) error {
			return u.e.Deallocate(ctx, u.share.ID, f, 0, 4)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tries atomic.Int64

			u := newUnit(t, onRemove(func(
				context.Context, engine.Existence, entity.ShareID, entity.FileID,
				uint64, metadata.RemoveOp, []metadata.PendingOp,
			) error {
				if tries.Add(1) == 1 {
					return metadata.ErrConflict
				}

				return entity.ErrStale
			}))
			res := enginetest.NewReservations(t)
			f := u.create(t, "a")

			o, answered := res.Opts()
			_, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(16, 'a'), o)
			answered(err)

			if err := tc.call(t.Context(), u, f); !isDelay(err, vfserr.DelayConflict) {
				t.Fatalf("the %s = %v, want DelayConflict", tc.name, err)
			}

			u.until(t, "the retry ends", func() bool { return !u.e.GuardHeld(f) })

			if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
				t.Fatal(err)
			}

			if n := u.size(t, f); n != 16 {
				t.Errorf("size %d once the %s ended unapplied, want the write's 16", n, tc.name)
			}

			if n := res.Outstanding(); n != 0 {
				t.Errorf("%d writes without their Done, want 0", n)
			}
		})
	}
}

// A pending release stalled past five retries is removal_stalled; the abort
// that ends it clears it and its channel yields ErrFileOpen, not
// ErrUnavailable.
func TestAStalledReleaseEndedByAnAbort(t *testing.T) {
	on := new(atomic.Bool)
	u := newUnit(t, onRemove(removalStalledWhile(on)))
	u.e.SetConflictBound(10 * time.Millisecond) // each retry stalls this long, not a second
	f := u.create(t, "a")                       // linked: its name holds it, so phase 1 aborts once it runs
	u.write(t, f, 0, fill(8, 'a'))
	on.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	ch, err := u.e.Delete(ctx, u.share.ID, f)
	if ch == nil || err != nil {
		t.Fatalf("Delete: %v, %v; want a channel and nil", ch, err)
	}
	u.until(t, "the release is removal_stalled", func() bool { return u.e.RemovalStalled(f) })
	on.Store(false)
	var got error
	u.until(t, "the channel yields", func() bool {
		select {
		case got = <-ch:
			return true
		default:
			return false
		}
	})
	if !errors.Is(got, vfserr.ErrFileOpen) {
		t.Errorf("the channel yields %v, want ErrFileOpen", got)
	}
	// The channel yields inside the run, before the queue clears the stall.
	u.until(t, "removal_stalled cleared after the abort", func() bool { return !u.e.RemovalStalled(f) })
}

// An aborted release drops only the pending writes below it: a write staged
// after the journal's Delete stays pending, its Done not run.
func TestAnAbortKeepsTheWritesAboveIt(t *testing.T) {
	u, h := newHookedUnit(t)
	f := u.create(t, "a") // linked: its name aborts the release
	u.write(t, f, 0, fill(8, 'a'))
	var later atomic.Bool
	h.guardedSync(&h.sync, f, func() {
		_, _ = u.e.Write(context.Background(), u.share.ID, f, 8, fill(4, 'b'), engine.WriteOpts{Done: func() { later.Store(true) }})
	})
	if _, err := u.e.Delete(t.Context(), u.share.ID, f); !errors.Is(err, vfserr.ErrFileOpen) {
		t.Fatalf("Delete: %v, want ErrFileOpen", err)
	}
	if p := u.e.Pending(f); len(p) != 1 || p[0].Off != 8 {
		t.Errorf("pending after the abort %+v, want the later write alone", p)
	}
	if later.Load() {
		t.Error("the later write's Done ran")
	}
}

// A truncate whose retried phase 1 Close's stop of the work queue cuts short
// keeps its guard, so it stays out of the last group commit: the write
// staged above it is not committed, nor the write below, the journal's file
// is not settled up to the truncate's version, and the entry keeps every
// operation, the truncate's included, for the next start's recovery.
// Dropping the truncate's operation at the queue's end loses it from the
// entry; releasing its guard there too lets the last group commit commit the
// writes and settle past it.
func TestALoopEndingLeavesARetriedPhase1ForRecovery(t *testing.T) {
	x := &conflictingRemove{}
	u := newUnit(t, onRemove(x.remove))
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a')) // due, and below the truncate
	tv := u.retriedTruncate(t, x, f, 3, 8, 4)
	u.e.StopRemovalWork()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	_ = u.e.CommitAll(ctx, u.rec) // the last group commit
	cancel()
	if applied, _ := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, f); !applied.IsZero() {
		t.Errorf("the last group commit committed the file at %v", applied)
	}
	if s := u.j.Settled(journal.NewFileID(f)); s.Compare(tv) >= 0 {
		t.Errorf("the journal's file settled at %v, at or above the cut-short truncate's %v", s, tv)
	}
	if !u.e.GuardHeld(f) {
		t.Error("the cut-short truncate's guard was released at the queue's end")
	}
	if p := u.e.Pending(f); len(p) != 3 || p[1].Version != tv {
		t.Errorf("after the queue ended the entry holds %+v, want both writes and the truncate", p)
	}
}
