package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// unlinkedAs is a file with eight bytes pending and no name left, created as
// name.
func (u *unit) unlinkedAs(t *testing.T, name string) entity.FileID {
	t.Helper()

	f := u.create(t, name)
	u.write(t, f, 0, fill(8, 'a'))

	_, err := u.fs.Store.Namespace().Unlink(t.Context(), u.fs.Admin, u.fs.Root, []byte(name), nil)
	if err != nil {
		t.Fatal(err)
	}

	return f
}

// wantSlots fails the test unless n removals hold work in memory.
func (u *unit) wantSlots(t *testing.T, when string, n int) {
	t.Helper()

	if got := u.e.SlotsInUse(); got != n {
		t.Errorf("%s: %d removals counted in memory, want %d", when, got, n)
	}
}

// RFC 24 §5.1: the removals holding work in memory are at most the removal
// source's total. The next one, whatever its kind, answers retry-later before
// its journal step and holds no guard, and it is taken once one of them ends.
func TestARemovalPastTheMemoryCapChangesNothing(t *testing.T) {
	const room = 4

	x := &refusedRemove{}
	u := limitedUnit(t, room, onRemove(x.remove))
	x.clock = u.clock
	kept := u.committedFile(t, "kept", fill(8, 'k'))
	src := u.committedFile(t, "src", fill(8, 's'))
	last := u.unlinkedAs(t, "last")

	x.refuse(true)

	for i := range room {
		f := u.unlinkedAs(t, fmt.Sprintf("pending-%d", i))

		if ch, err := u.e.Delete(t.Context(), u.share.ID, f); ch == nil || err != nil {
			t.Fatalf("release %d = channel %v, %v; want it pending", i, ch != nil, err)
		}
	}

	ctx, share := t.Context(), u.share.ID

	for _, tc := range []struct {
		name string
		f    entity.FileID
		want byte
		call func() error
	}{
		{"release", last, 'a', func() error {
			ch, err := u.e.Delete(ctx, share, last)
			if ch != nil {
				t.Error("the release past the cap is pending, want it refused")
			}

			return err
		}},
		{"truncate", kept, 'k', func() error {
			return u.e.Truncate(ctx, share, kept, 4)
		}},
		{"deallocate", kept, 'k', func() error {
			return u.e.Deallocate(ctx, share, kept, 0, 4)
		}},
		{"clone", kept, 'k', func() error {
			return u.e.Clone(ctx, share, src, share, kept, vfserr.Extent{Len: 8})
		}},
	} {
		if err := tc.call(); !isDelay(err, vfserr.DelayResources) {
			t.Errorf("a %s past the cap = %v, want DelayResources", tc.name, err)
		}

		if u.e.GuardHeld(tc.f) {
			t.Errorf("a %s past the cap holds its file's guard", tc.name)
		}

		if got := u.read(t, tc.f, 0, 8); string(got) != string(fill(8, tc.want)) {
			t.Errorf("the file reads %q after a refused %s, want its bytes held", got, tc.name)
		}
	}

	x.refuse(false)
	u.until(t, "the pending releases give their room back", func() bool {
		return u.e.SlotsInUse() == 0
	})

	if ch, err := u.e.Delete(ctx, share, last); ch != nil || err != nil {
		t.Errorf("the release run again = channel %v, %v; want it committed", ch != nil, err)
	}
}

// Every way a removal ends gives its room back, or each one that ends that
// way would leave one fewer for the life of the process.
func TestEveryEndOfARemovalGivesItsRoomBack(t *testing.T) {
	invalid := merrs.NewInvalidArgumentError("injected: the removal refused")

	truncate := func(ctx context.Context, u *unit, f entity.FileID) error {
		return u.e.Truncate(ctx, u.share.ID, f, 4)
	}
	release := func(ctx context.Context, u *unit, f entity.FileID) error {
		_, err := u.e.Delete(ctx, u.share.ID, f)

		return err
	}
	behindAGuard := func(ctx context.Context, u *unit, f entity.FileID) error {
		u.e.HoldGuard(f)

		ctx, cancel := context.WithCancel(ctx)
		cancel()

		return truncate(ctx, u, f)
	}

	for _, tc := range []struct {
		name string
		// refusal is the store's answer to the removal's phase 1, nil to
		// let it commit.
		refusal error
		call    func(context.Context, *unit, entity.FileID) error
		want    error
	}{
		{"a truncate committed", nil, truncate, nil},
		{"a truncate of a file gone", entity.ErrStale, truncate, vfserr.ErrStale},
		{"a truncate the store refuses", invalid, truncate, vfserr.ErrInvalid},
		{"a grow", nil, func(ctx context.Context, u *unit, f entity.FileID) error {
			return u.e.Truncate(ctx, u.share.ID, f, 100)
		}, nil},
		{"a deallocate committed", nil, func(ctx context.Context, u *unit, f entity.FileID) error {
			return u.e.Deallocate(ctx, u.share.ID, f, 0, 4)
		}, nil},
		{"a release a holder aborts", entity.ErrFileHeld, release, vfserr.ErrFileOpen},
		{"a truncate cancelled behind another's guard", nil, behindAGuard, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := newUnit(t, onRemove(func(
				ctx context.Context,
				next engine.Existence,
				s entity.ShareID,
				f entity.FileID,
				epoch uint64,
				op metadata.RemoveOp,
				pending []metadata.PendingOp,
			) error {
				if tc.refusal != nil {
					return tc.refusal
				}

				return next.Remove(ctx, s, f, epoch, op, pending, nil)
			}))
			f := u.committedFile(t, "a", fill(8, 'a'))

			if err := tc.call(t.Context(), u, f); !errors.Is(err, tc.want) {
				t.Fatalf("the call = %v, want %v", err, tc.want)
			}

			u.wantSlots(t, "the removal ended", 0)
		})
	}
}

// A truncate whose phase 1 waits for its retry keeps its room until the retry
// commits, or until Close ends it with the guard held.
func TestARetriedTruncateKeepsItsRoomUntilItEnds(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed=%v", closed), func(t *testing.T) {
			x := &refusedRemove{}
			u := newUnit(t, onRemove(x.remove))
			x.clock = u.clock
			f := u.truncatable(t, "a")

			u.conflicted(t, x, f)
			u.wantSlots(t, "the truncate waits for its retry", 1)

			slots := u.e.WatchSlots()

			if closed {
				if err := u.e.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				x.refuse(false)
				u.idleUntil(t, "the room given back", func() bool {
					return u.e.SlotsInUse() == 0
				})
			}

			if got := slots(); got != 0 {
				t.Errorf("%d removals counted in memory once the truncate ended, want 0", got)
			}
		})
	}
}

// An existence commit left by a refused truncate keeps the truncate's room
// until it commits, or until Close ends it.
func TestAnOwedExistenceCommitKeepsItsRoomUntilItEnds(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed=%v", closed), func(t *testing.T) {
			var failing atomic.Bool

			u := newUnit(t,
				onRemove(func(
					context.Context,
					engine.Existence,
					entity.ShareID,
					entity.FileID,
					uint64,
					metadata.RemoveOp,
					[]metadata.PendingOp,
				) error {
					failing.Store(true)

					return merrs.NewInvalidArgumentError("injected: the removal refused")
				}),
				onCommit(func(
					ctx context.Context,
					next engine.Existence,
					p []metadata.PendingExistence,
					marks *metadata.MarksWrite,
				) (map[entity.FileID]error, error) {
					if failing.Load() {
						return nil, metadata.ErrConflict
					}

					return next.Commit(ctx, p, marks)
				}))
			f := u.committedFile(t, "a", fill(8, 'a'))
			u.write(t, f, 0, fill(8, 'b'))

			err := u.e.Truncate(t.Context(), u.share.ID, f, 4)
			if !errors.Is(err, vfserr.ErrInvalid) {
				t.Fatalf("Truncate = %v, want ErrInvalid", err)
			}

			u.wantSlots(t, "the write below the truncate waits for its commit", 1)

			slots := u.e.WatchSlots()

			if closed {
				if err := u.e.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				failing.Store(false)
				u.idleUntil(t, "the room given back", func() bool {
					return u.e.SlotsInUse() == 0
				})
			}

			if got := slots(); got != 0 {
				t.Errorf("%d removals counted in memory once the commit ended, want 0", got)
			}
		})
	}
}

// A clone, and a release waiting behind it, each hold one room, and give it
// back once the clone is done and the release answered, or once Close ends
// both.
func TestACloneAndTheReleaseBehindItGiveTheirRoomBack(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed=%v", closed), func(t *testing.T) {
			x := &refusingClone{}
			u := clonedUnit(t, onClone(x.clone))
			src := u.committedFile(t, "src", fill(8, 's'))
			dst := u.committedFile(t, "dst", fill(8, 'd'))

			x.left.Store(1 << 30)

			answer := u.startClone(t.Context(), src, dst, vfserr.Extent{Len: 8})

			eventually(t, "the clone waits for its retry", func() bool {
				return u.e.RemovalsPending() > 0
			})
			u.wantSlots(t, "the clone waits for its retry", 1)

			behind, err := u.e.Delete(t.Context(), u.share.ID, src)
			if behind == nil || err != nil {
				t.Fatalf("a release behind the clone = channel %v, %v; want it pending",
					behind != nil, err)
			}

			u.wantSlots(t, "a release waits behind the clone", 2)

			slots := u.e.WatchSlots()

			if closed {
				if err := u.e.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				x.left.Store(0)

				if err := u.answered(t, "the clone", answer); err != nil {
					t.Fatalf("Clone = %v", err)
				}

				if err := u.answered(t, "the release", behind); !isDelay(err, vfserr.DelayClone) {
					t.Fatalf("the release behind the clone = %v, want DelayClone", err)
				}

				u.idle(t)
			}

			if got := slots(); got != 0 {
				t.Errorf("%d removals counted in memory once both ended, want 0", got)
			}
		})
	}
}

// A clone rebuilt at start is counted, past the cap if need be since its
// guard and marker are already there, and gives its room back once done.
func TestARebuiltCloneIsCountedUntilItIsDone(t *testing.T) {
	m := newMarkerCrash(t, 1)
	m.begin(t)

	if got := m.e.SlotsInUse(); got != 1 {
		t.Errorf("%d removals counted in memory before the rebuilt clone runs, want 1", got)
	}

	m.run()
	m.cloneDone(t, m.src, m.dst)
	m.until(t, "the room given back", func() bool {
		return m.e.SlotsInUse() == 0
	})
}

// A wait for the lock of a journal's removal lists is recorded in the
// work_queue series, timed by the clock, beside the series' posts.
func TestAWaitForTheRemovalListsLockIsRecorded(t *testing.T) {
	const held = 3 * time.Second

	u := newUnit(t)
	f := u.truncatable(t, "f")
	u.idle(t)

	before := u.e.Stats().WorkQueueLockWaits

	release := sync.OnceFunc(u.e.HoldRemovalLists())
	defer release()

	truncated := make(chan error, 1)

	go func() {
		truncated <- u.e.Truncate(t.Context(), u.share.ID, f, 4)
	}()

	eventually(t, "the truncate waits for the lists' lock", func() bool {
		return u.e.RemovalListsWaiting() == 1
	})
	u.clock.Advance(held)
	release()

	if err := returned(t, "the truncate", truncated); err != nil {
		t.Fatal(err)
	}

	after := u.e.Stats().WorkQueueLockWaits
	if after.Count <= before.Count || after.Total < before.Total+held {
		t.Errorf("work_queue waits: %d totalling %v, then %d totalling %v; want one more of %v",
			before.Count, before.Total, after.Count, after.Total, held)
	}
}
