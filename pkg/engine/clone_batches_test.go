package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// loggedDst is where in its destination a loggedClone writes, a source offset
// of 0: a copy written, or kept, at the source's offsets lands elsewhere.
const loggedDst = 8 * mib

// aRunsTime is as long as a run of the removal work keeps starting batches.
const aRunsTime = 10 * time.Second

var errPlanted = errors.New("planted")

// copyLog is a handle that records what a clone from src into dst asks of
// the journal, one step each, with "run" where a run of the removal work
// begins: offsets, of the source, and lengths are in MiB. before, when set,
// runs ahead of a step, whose error it answers in its place. It records
// nothing until on.
type copyLog struct {
	engine.Handle

	mu       sync.Mutex
	src, dst journal.FileID
	logging  bool
	steps    []string
	before   func(step string) error
}

// step records one step, and answers what before does.
func (c *copyLog) step(format string, args ...any) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.logging {
		return nil
	}

	s := fmt.Sprintf(format, args...)
	c.steps = append(c.steps, s)

	if c.before == nil {
		return nil
	}

	return c.before(s)
}

// ran is how many of the steps so far start with prefix.
func (c *copyLog) ran(prefix string) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	n := 0

	for _, s := range c.steps {
		if strings.HasPrefix(s, prefix) {
			n++
		}
	}

	return n
}

func (c *copyLog) ReadAt(
	ctx context.Context, id journal.FileID, off int64, p []byte,
) (int, []journal.Extent, []journal.Held, journal.Version, error) {
	if id == c.src {
		if err := c.step("read %d", off/mib); err != nil {
			return 0, nil, nil, journal.Version{}, err
		}
	}

	return c.Handle.ReadAt(ctx, id, off, p)
}

func (c *copyLog) Sync(ctx context.Context, ids ...journal.FileID) ([]entity.SyncMark, error) {
	if slices.Contains(ids, c.dst) {
		if err := c.step("sync"); err != nil {
			return nil, err
		}
	}

	return c.Handle.Sync(ctx, ids...)
}

func (c *copyLog) Reserve(n int64, writes int) (engine.Reservation, error) {
	if err := c.step("reserve %d", writes); err != nil {
		return nil, err
	}

	res, err := c.Handle.Reserve(n, writes)
	if err != nil {
		return nil, err
	}

	return &loggedReservation{
		Reservation: res,
		log:         c,
	}, nil
}

// loggedReservation is a reservation whose writes are steps of log.
type loggedReservation struct {
	engine.Reservation

	log *copyLog
}

func (r *loggedReservation) WriteAt(
	ctx context.Context, id journal.FileID, off int64, p []byte, mtime int64,
) (journal.Version, error) {
	if err := r.log.step("write %v+%v", float64(off-loggedDst)/mib, float64(len(p))/mib); err != nil {
		return journal.Version{}, err
	}

	return r.Reservation.WriteAt(ctx, id, off, p, mtime)
}

// loggedClone is a unit with a source of size bytes, the journal's alone, and
// a clone of it whose steps log records.
type loggedClone struct {
	*unit

	log      *copyLog
	src, dst entity.FileID
	want     []byte
	answer   <-chan error
}

// newLoggedClone starts that clone with its attempt outside the removal work
// failing before its first copy, so all its copies are left to the work's
// runs, which log records from the start, before set for them.
func newLoggedClone(
	t *testing.T,
	size int,
	before func(c *loggedClone, step string) error,
) *loggedClone {
	t.Helper()

	return newLoggedCloneOf(t, size, size, before)
}

// newLoggedCloneOf is newLoggedClone from a source written record bytes at a
// time, each its own run of the clone.
func newLoggedCloneOf(
	t *testing.T,
	size, record int,
	before func(c *loggedClone, step string) error,
) *loggedClone {
	t.Helper()

	c := startLoggedClone(t, size, record, func(c *loggedClone, step string) error {
		if !strings.HasPrefix(step, "write") {
			return nil
		}

		c.log.steps = nil
		c.log.before = func(step string) error {
			return before(c, step)
		}

		return errPlanted
	})

	eventually(t, "the clone left to the removal work", func() bool {
		return c.e.RemovalsPending() > 0 || c.log.ran("run") > 0
	})

	return c
}

// startLoggedClone starts a clone of a source of size bytes, the journal's
// alone, written record bytes at a time, with before set from its attempt
// outside the removal work on.
func startLoggedClone(
	t *testing.T,
	size, record int,
	before func(c *loggedClone, step string) error,
) *loggedClone {
	t.Helper()

	log := &copyLog{}
	c := &loggedClone{log: log}
	c.unit = clonedUnitWith(t, unitConfig{
		heapSlack: uint64(max(heapCopies*size, minAheadSlack)),
		wrap: func(h engine.Handle) engine.Handle {
			log.Handle = h

			return log
		},
		deps: []func(*engine.Deps){
			func(d *engine.Deps) {
				next := d.Tracer
				d.Tracer = func(
					ctx context.Context, name string, attrs ...slog.Attr,
				) (context.Context, func(error)) {
					if name == batchSpan {
						_ = log.step("run")
					}

					return next(ctx, name, attrs...)
				}
			},
		},
	})

	c.want = make([]byte, size)
	for i := range c.want {
		c.want[i] = byte(i>>12) + 1
	}

	c.src = c.create(t, "src")
	for off := 0; off < size; off += record {
		c.write(t, c.src, int64(off), c.want[off:off+record])
	}

	if err := c.e.CommitExistence(t.Context(), c.share.ID, c.src); err != nil {
		t.Fatal(err)
	}

	c.dst = c.create(t, "dst")
	log.src, log.dst = journal.NewFileID(c.src), journal.NewFileID(c.dst)

	log.before = func(step string) error {
		return before(c, step)
	}
	log.logging = true
	c.answer = c.startClone(context.Background(), c.src, c.dst, vfserr.Extent{
		DstOff: loggedDst,
		Len:    int64(size),
	})

	return c
}

// finished waits for the clone's answer, the clock stepped only between two
// runs, and wants the destination to read the source and no byte reserved.
// It answers the steps up to it.
func (c *loggedClone) finished(t *testing.T) []string {
	t.Helper()

	c.idleUntil(t, "the clone done", func() bool {
		return c.e.RemovalsPending() == 0
	})

	if err := returned(t, "the clone", c.answer); err != nil {
		t.Fatalf("the clone answered %v, want it retried to success", err)
	}

	c.log.mu.Lock()
	c.log.logging = false
	steps := c.log.steps
	c.log.mu.Unlock()

	if got := c.read(t, c.dst, loggedDst, len(c.want)); !slices.Equal(got, c.want) {
		t.Error("the destination does not read the source")
	}

	if n := c.j.Stats().ReservedBytes; n != 0 {
		t.Errorf("%d bytes still reserved after the clone, want none", n)
	}

	return steps
}

// wantSteps fails the test unless the first steps of got are want's, given as
// one text with a comma between two steps.
func wantSteps(t *testing.T, got []string, want string) {
	t.Helper()

	n := min(len(got), strings.Count(want, ",")+1)
	if have := strings.Join(got[:n], ", "); have != want {
		t.Errorf("the clone's steps:\n%s\nwant:\n%s\nall of them: %q", have, want, got)
	}
}

// The time of a run cuts the runs of the removal work alone: a clone's first
// attempt, made by its own call, copies every batch however long they take,
// or each clone over that time would be left to the shared work.
func TestAClonesFirstAttemptIsNotCutAtARunsTime(t *testing.T) {
	c := startLoggedClone(t, 3*mib, 3*mib, func(c *loggedClone, step string) error {
		if step == "sync" {
			c.clock.Advance(aRunsTime)
		}

		return nil
	})

	eventually(t, "a run of the removal work", func() bool {
		return c.log.ran("run") > 0
	})

	steps := c.finished(t)
	first := steps[:slices.Index(steps, "run")]

	if n := strings.Count(strings.Join(first, ","), "write"); n != 3 {
		t.Errorf("the first attempt copied %d batches, want all 3: %q", n, steps)
	}
}

// A clone whose run used up its time starts no further batch, and its next
// run goes on from the first one left: it copies none of the synced ones
// again, reads none of their source, and asks no second reservation.
func TestACloneCutAtItsRunsTimeGoesOnFromItsBatches(t *testing.T) {
	syncs := 0
	c := newLoggedClone(t, 5*mib, func(c *loggedClone, step string) error {
		if step == "sync" {
			if syncs++; syncs == 2 {
				c.clock.Advance(aRunsTime)
			}
		}

		return nil
	})

	wantSteps(t, c.finished(t), "run, read 0, read 1, read 2, read 3, read 4, reserve 5, "+
		"read 0, write 0+1, sync, read 1, write 1+1, sync, "+
		"run, read 2, write 2+1, sync, read 3, write 3+1, sync, read 4, write 4+1, sync")
}

// A batch whose copies the destination's sync lost, or did not sync at all,
// is copied again, as far as it was lost, and the batches synced before it
// are not.
func TestACloneCopiesAnUnsyncedBatchAgain(t *testing.T) {
	const sized = "read 0, read 1, read 2"

	for _, tc := range []struct {
		name  string
		fails func(c *loggedClone) error
		again string
	}{
		{
			name: "the sync fails",
			fails: func(*loggedClone) error {
				return errPlanted
			},
			again: "reserve 2, read 1, write 1+1, sync",
		},
		{
			name: "the whole batch is lost",
			fails: func(c *loggedClone) error {
				c.j.FailSync(journal.NewFileID(c.dst), journal.Extent{
					Off: loggedDst + mib,
					Len: mib,
				})

				return nil
			},
			again: "reserve 2, read 1, write 1+1, sync",
		},
		{
			name: "half the batch is lost",
			fails: func(c *loggedClone) error {
				c.j.Lose(journal.NewFileID(c.dst), journal.Extent{
					Off: loggedDst + mib,
					Len: mib / 2,
				}, journal.LossCorrupt)

				return nil
			},
			again: "reserve 2, read 1, write 1+0.5",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			syncs := 0
			c := newLoggedClone(t, 3*mib, func(c *loggedClone, step string) error {
				if step == "sync" {
					if syncs++; syncs == 2 {
						return tc.fails(c)
					}
				}

				return nil
			})

			steps := c.finished(t)
			second := slices.Index(steps[1:], "run") + 1

			if n := strings.Count(strings.Join(steps, ","), "write 0+1"); n != 1 {
				t.Errorf("the first batch was copied %d times, want once: %q", n, steps)
			}

			wantSteps(t, steps[second:], "run, "+sized+", "+tc.again)
		})
	}
}

// Batches kept out of offset order are kept all the same: a clone that copied
// again what a loss took from its middle copies only its end after its next
// failure.
func TestACloneKeepsItsBatchesInAnyOrder(t *testing.T) {
	syncs, failed := 0, false
	c := newLoggedClone(t, 3*mib, func(c *loggedClone, step string) error {
		if step == "sync" {
			if syncs++; syncs == 2 {
				c.j.Lose(journal.NewFileID(c.dst), journal.Extent{
					Off: loggedDst + mib,
					Len: mib / 2,
				}, journal.LossCorrupt)
			}
		}

		if step == "write 2+1" && !failed {
			failed = true

			return errPlanted
		}

		return nil
	})

	steps := c.finished(t)
	again := slices.Index(steps, "write 2+1") + 1

	wantSteps(t, steps[again:], "run, read 0, read 1, read 2, reserve 1, read 2, write 2+1, sync")
}

// After a failed batch, a clone of a source in many small records joins what
// its batches copied before it works out what is left, and ends copying no
// record twice. Kept one by one, the records already copied are each looked
// for in every record of the source, until that takes longer than a run may.
func TestACloneOfManySmallRecordsEndsAfterAFailedBatch(t *testing.T) {
	const (
		batch   = 256 // records in a batch
		batches = 4
	)

	syncs, kept, failed := 0, 0, 0
	c := newLoggedCloneOf(t, batches*mib, mib/batch, func(c *loggedClone, step string) error {
		switch {
		case step == "sync":
			if syncs++; syncs == batches {
				failed = len(c.log.steps)

				return errPlanted
			}
		case strings.HasPrefix(step, "reserve") && failed > 0:
			kept = c.e.KeptOfClone(c.dst)
		}

		return nil
	})

	steps := c.finished(t)

	if kept != 1 {
		t.Errorf("%d extents kept when the clone was sized again, want the one its batches make", kept)
	}

	again := steps[failed:]
	wantSteps(t, again, fmt.Sprintf("run, read 0, read 1, read 2, read 3, reserve %d", batch))

	writes := 0

	for _, s := range again {
		if strings.HasPrefix(s, "write") {
			writes++
		}
	}

	if writes != batch {
		t.Errorf("%d records copied after the failure, want the %d of the failed batch", writes, batch)
	}
}

// A run whose sizing used up its time still copies one batch, so a clone goes
// on however slow its source reads, and no more than one.
func TestARunThatEndsItsSizingStartsABatch(t *testing.T) {
	c := newLoggedClone(t, 3*mib, func(c *loggedClone, step string) error {
		if step == "reserve 3" {
			c.clock.Advance(aRunsTime)
		}

		return nil
	})

	wantSteps(t, c.finished(t), "run, read 0, read 1, read 2, reserve 3, read 0, write 0+1, sync, "+
		"run, read 1, write 1+1, sync, read 2, write 2+1, sync")
}

// A clone whose every run copies a batch before it fails is never told
// stalled, however many of its runs fail.
func TestACloneThatCopiesABatchARunIsNotStalled(t *testing.T) {
	const batches = 8

	writes, stalled := 0, false
	c := newLoggedClone(t, batches*mib, func(c *loggedClone, step string) error {
		stalled = stalled || c.e.RemovalStalled(c.dst)

		if step == "run" {
			writes = 0
		}

		if strings.HasPrefix(step, "write") {
			if writes++; writes == 2 {
				return errPlanted
			}
		}

		return nil
	})

	steps := c.finished(t)
	if n := strings.Count(strings.Join(steps, ","), "reserve"); n != batches {
		t.Fatalf("%d runs copied, want one a batch, %d: %q", n, batches, steps)
	}

	if stalled {
		t.Error("removal_stalled raised for a clone that copied a batch each run")
	}
}

// A clone whose runs copy nothing, each failing its first batch, raises
// removal_stalled at the fifth.
func TestACloneThatCopiesNothingStalls(t *testing.T) {
	failing := true
	c := newLoggedClone(t, 3*mib, func(_ *loggedClone, step string) error {
		if failing && strings.HasPrefix(step, "write") {
			return errPlanted
		}

		return nil
	})

	c.idleUntil(t, "the clone removal_stalled", func() bool {
		return c.e.RemovalStalled(c.dst)
	})

	if n := c.log.ran("run"); n != 5 {
		t.Errorf("stalled after %d runs, want 5", n)
	}

	c.log.mu.Lock()
	failing = false
	c.log.mu.Unlock()

	c.finished(t)

	if c.e.RemovalStalled(c.dst) {
		t.Error("removal_stalled still raised once the clone is done")
	}
}

// A clone whose sizing used up its run's time goes on, in the next run and at
// once, from the window it had come to.
func TestASizingCutAtItsRunsTimeGoesOn(t *testing.T) {
	c := newLoggedClone(t, 4*mib, func(c *loggedClone, step string) error {
		if step == "read 1" && c.log.steps[len(c.log.steps)-2] == "read 0" {
			c.clock.Advance(aRunsTime)
		}

		return nil
	})

	wantSteps(t, c.finished(t), "run, read 0, read 1, run, read 2, read 3, reserve 4, "+
		"read 0, write 0+1, sync, read 1, write 1+1, sync")
}

// A sizing that came past no window in a run is a failed run, and one that
// did is not, so a source no read gets past raises removal_stalled, five runs
// after the last window read.
func TestASizingThatGetsNoFurtherStalls(t *testing.T) {
	failures := 0
	c := newLoggedClone(t, 4*mib, func(_ *loggedClone, step string) error {
		// The first is the run that sized two windows, the rest the five in a
		// row. A sizing never counted would go on without end past them.
		if step == "read 2" && failures < 6 {
			failures++

			return errPlanted
		}

		return nil
	})

	c.idleUntil(t, "the clone removal_stalled", func() bool {
		return c.e.RemovalStalled(c.dst)
	})

	c.log.mu.Lock()
	steps := slices.Clone(c.log.steps)
	c.log.mu.Unlock()

	wantSteps(t, steps, "run, read 0, read 1, read 2, run, read 2, run, read 2, run, read 2, "+
		"run, read 2, run, read 2")

	if len(steps) != 14 {
		t.Errorf("stalled after %d steps, want 14: %q", len(steps), steps)
	}

	c.finished(t)
}

// A clone refused for journal space sizes its source from the start again:
// what offload took meanwhile is copied no more.
func TestACloneRefusedForSpaceSizesFromTheStart(t *testing.T) {
	refused := false
	c := newLoggedClone(t, 2*mib, func(_ *loggedClone, step string) error {
		if step == "reserve 2" && !refused {
			refused = true

			return &journal.NoSpaceError{
				Limit:   journal.LimitShare,
				Missing: mib,
				Unit:    journal.UnitBytes,
			}
		}

		return nil
	})

	wantSteps(t, c.finished(t), "run, read 0, read 1, reserve 2, run, read 0, read 1, reserve 2, "+
		"read 0, write 0+1, sync")
}

// A clone whose copies fail each time stalls at the fifth, however many runs
// the sizing before each takes: a sizing cut by its run's time clears no
// failure.
func TestACloneFailingAfterALongSizingStalls(t *testing.T) {
	failing := true
	c := newLoggedClone(t, 2*mib, func(c *loggedClone, step string) error {
		switch {
		case !failing:
		case step == "read 0" && c.log.steps[len(c.log.steps)-2] == "run":
			c.clock.Advance(aRunsTime)
		case strings.HasPrefix(step, "write"):
			return errPlanted
		}

		return nil
	})

	c.idleUntil(t, "the clone removal_stalled", func() bool {
		return c.e.RemovalStalled(c.dst)
	})

	if n := c.log.ran("run"); n != 10 {
		t.Errorf("stalled after %d runs, want 10, 5 that sized and 5 that failed", n)
	}

	c.log.mu.Lock()
	failing = false
	c.log.mu.Unlock()

	c.finished(t)
}

// A clone whose copies the destination's journal has no space for is retried
// for as long as that lasts, and never counts as failing: ten refusals raise
// nothing, and the clone finishes with its bytes once the space is back.
func TestACloneWaitingForSpaceNeverStalls(t *testing.T) {
	const refusals = 10

	refused := 0
	c := newLoggedClone(t, 2*mib, func(_ *loggedClone, step string) error {
		if strings.HasPrefix(step, "reserve") && refused < refusals {
			refused++

			return &journal.NoSpaceError{
				Limit:   journal.LimitShare,
				Missing: mib,
				Unit:    journal.UnitBytes,
			}
		}

		return nil
	})

	c.until(t, "every refusal answered", func() bool {
		if c.e.RemovalStalled(c.dst) {
			t.Fatal("a clone waiting for space raised removal_stalled")
		}

		return c.log.ran("reserve") > refusals
	})
	c.finished(t)
}
