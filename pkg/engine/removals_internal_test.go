package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/sim"
)

// syncBuffer is a log sink safe for the loop's goroutine and the test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// scripted runs a loop over a test clock with one item answering answers in
// turn, and returns a step that advances the clock by one backoff and waits
// until the item has run once more and is back on the loop, or finished.
func scripted(t *testing.T, answers ...answer) (l *removalLoop, f entity.FileID, step func(), log *syncBuffer) {
	t.Helper()
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	log = &syncBuffer{}
	e := &Engine{d: Deps{Clock: clock, Logger: slog.New(slog.NewTextHandler(log, nil)),
		Tracer: func(ctx context.Context, _ string, _ ...slog.Attr) (context.Context, func(error)) {
			return ctx, func(error) {}
		}}}
	l = newRemovalLoop(e)
	go l.run()

	t.Cleanup(func() {
		l.halt(nil)
	})
	f = entity.NewFileID()
	var runs atomic.Int32
	l.enqueue(&loopItem{b: &binding{}, f: f, kind: entity.RemoveTruncate, run: func(context.Context) answer {
		n := runs.Add(1)
		return answers[n-1]
	}})
	steps := int32(0)
	settled := func(n int32) bool { // run n has finished and the item is back, or gone; an advance runs again at once
		k, _ := l.pending()
		r := runs.Load()
		return r > n || r == n && (k == 1 || answers[n-1] == itemDone)
	}
	wait := func(n int32) {
		deadline := time.Now().Add(5 * time.Second)
		for !settled(n) {
			if time.Now().After(deadline) {
				t.Fatalf("the item never finished run %d", n)
			}
			time.Sleep(time.Millisecond)
		}
	}
	step = func() {
		t.Helper()
		steps++
		if steps > 1 {
			wait(steps - 1)
			// One backoff at a time, until the run starts: the loop may arm
			// its timer after an Advance, which that Advance then missed.
			deadline := time.Now().Add(5 * time.Second)
			for runs.Load() < steps {
				if time.Now().After(deadline) {
					t.Fatalf("the item never started run %d", steps)
				}
				clock.Advance(loopBackoff)
				time.Sleep(time.Millisecond)
			}
		}
		wait(steps)
	}
	return l, f, step, log
}

// A failed item runs again once exactly its backoff has passed on the
// loop's clock: not a nanosecond before, and with no further advance after.
func TestAFailedItemRunsAgainAtItsBackoff(t *testing.T) {
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := &Engine{d: Deps{Clock: clock, Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil)),
		Tracer: func(ctx context.Context, _ string, _ ...slog.Attr) (context.Context, func(error)) {
			return ctx, func(error) {}
		}}}
	l := newRemovalLoop(e)
	var runs atomic.Int32
	answers := []answer{itemRetry, itemDone}
	l.enqueue(&loopItem{b: &binding{}, f: entity.NewFileID(), kind: entity.RemoveTruncate, run: func(context.Context) answer {
		return answers[runs.Add(1)-1]
	}})
	// The loop finds the item on its first look, so the enqueue's wake would
	// only arm a second timer: taken here, the loop arms exactly one.
	<-l.wake
	go l.run()
	t.Cleanup(func() { l.halt(nil) })
	until := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("never: %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}
	until("the failed run's item waits on the clock", func() bool {
		n, _ := l.pending()
		return runs.Load() == 1 && n == 1 && clock.Pending() == 1
	})
	clock.Advance(loopBackoff - time.Nanosecond)
	// A timer that fired leaves the clock at once, and the run that finishes
	// the item arms no other.
	if n := clock.Pending(); n != 1 {
		t.Fatalf("a nanosecond before the backoff the loop's timer fired: %d waits left, want 1", n)
	}
	clock.Advance(time.Nanosecond)
	until("the item runs again at its backoff", func() bool { return runs.Load() == 2 })
}

// An item is removal_stalled after its fifth failure in a row, not its
// fourth, and the run that finishes it clears the condition.
func TestAnItemStallsAfterFiveFailures(t *testing.T) {
	l, f, step, log := scripted(t, itemRetry, itemRetry, itemRetry, itemRetry, itemRetry, itemDone)
	for range 4 {
		step()
	}
	if l.stalledOn(f) {
		t.Fatal("stalled after four failures")
	}
	step()
	if !l.stalledOn(f) {
		t.Fatal("not stalled after five failures")
	}
	// The raise says how long the failures had gone on: four backoffs at least.
	m := regexp.MustCompile(`msg=removal_stalled .*duration=(\S+)`).FindStringSubmatch(log.String())
	if m == nil {
		t.Fatalf("no removal_stalled line with a duration: %s", log.String())
	}
	if d, err := time.ParseDuration(m[1]); err != nil || d < (stallAfter-1)*loopBackoff {
		t.Errorf("removal_stalled raised with duration %s, want at least %v", m[1], (stallAfter-1)*loopBackoff)
	}
	step()
	// The step returns once the finishing run has answered, and the loop logs
	// the clearing after that, on its own goroutine: wait for the log line.
	const cleared = "removal_stalled cleared"
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(log.String(), cleared); {
		if time.Now().After(deadline) {
			t.Fatalf("the run that finished it logged no clearing: %s", log.String())
		}

		time.Sleep(time.Millisecond)
	}
}

// A stalled item stays removal_stalled while its next retry runs, though the
// run has taken it off the loop's list.
func TestAStallHoldsWhileItsRetryRuns(t *testing.T) {
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := &Engine{d: Deps{Clock: clock, Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil)),
		Tracer: func(ctx context.Context, _ string, _ ...slog.Attr) (context.Context, func(error)) {
			return ctx, func(error) {}
		}}}
	l := newRemovalLoop(e)
	f := entity.NewFileID()
	var runs atomic.Int32
	inRetry, release := make(chan struct{}), make(chan struct{})
	l.enqueue(&loopItem{b: &binding{}, f: f, kind: entity.RemoveTruncate, run: func(context.Context) answer {
		if runs.Add(1) == stallAfter+1 {
			close(inRetry)
			<-release
		}
		return itemRetry
	}})
	go l.run()
	t.Cleanup(func() { close(release); l.halt(nil) })
	// One backoff at a time until the retry after the stall runs: the loop may
	// arm its timer after an Advance, which that Advance then missed.
	for deadline := time.Now().Add(5 * time.Second); ; {
		select {
		case <-inRetry:
		case <-time.After(time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatalf("after 5 s the item ran %d times, want the retry after its stall running", runs.Load())
			}
			clock.Advance(loopBackoff)
			continue
		}
		break
	}
	if !l.stalledOn(f) {
		t.Error("stalledOn is false while the stalled item's retry runs, want true until a run finishes or advances it")
	}
	if !slices.ContainsFunc(e.conditions(), func(c Condition) bool { return c.Name == conditionRemovalStalled }) {
		t.Error("the removal_stalled condition is cleared while the stalled item's retry runs, want raised until a run finishes or advances it")
	}
}

// A run that advanced resets the count: four failures, an advance and four
// more raise nothing, and a fifth failure in a row then stalls the item.
func TestAnAdvanceResetsTheCount(t *testing.T) {
	l, f, step, _ := scripted(t, itemRetry, itemRetry, itemRetry, itemRetry, itemAdvanced,
		itemRetry, itemRetry, itemRetry, itemRetry, itemRetry, itemDone)
	for range 9 {
		step()
	}
	if l.stalledOn(f) {
		t.Fatal("stalled after four failures, an advance and four more")
	}
	step()
	if !l.stalledOn(f) {
		t.Fatal("not stalled after five failures in a row")
	}
}

// A run held by something outside the item counts toward no stall.
func TestAnUncountedRetryLeavesTheCount(t *testing.T) {
	answers := []answer{itemRetry, itemRetry, itemRetry, itemRetry}
	for range 6 {
		answers = append(answers, itemRetryUncounted)
	}
	l, f, step, _ := scripted(t, append(answers, itemDone)...)
	for range 10 {
		step()
	}
	if l.stalledOn(f) {
		t.Error("stalled after four counted failures and six uncounted")
	}
}

// A share dropped while one of its items runs ends that item when its run
// returns, rather than putting it back, and no item of the share is taken
// after.
func TestADroppedSharesRunningItemIsEnded(t *testing.T) {
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := &Engine{d: Deps{Clock: clock, Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil)),
		Tracer: func(ctx context.Context, _ string, _ ...slog.Attr) (context.Context, func(error)) {
			return ctx, func(error) {}
		}}}
	l := newRemovalLoop(e)
	go l.run()

	t.Cleanup(func() {
		l.halt(nil)
	})
	s := entity.NewShareID()
	b := &binding{share: Share{ID: s}}
	running, finish := make(chan struct{}), make(chan struct{})
	var ended atomic.Int32
	l.enqueue(&loopItem{b: b, f: entity.NewFileID(), kind: entity.RemoveTruncate,
		run: func(context.Context) answer { close(running); <-finish; return itemRetry },
		end: func() { ended.Add(1) }})
	<-running
	l.dropShare(s)
	close(finish)
	deadline := time.Now().Add(5 * time.Second)
	for ended.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the running item of the dropped share was never ended")
		}
		time.Sleep(time.Millisecond)
	}
	if n, _ := l.pending(); n != 0 {
		t.Errorf("%d items left on the loop", n)
	}
	l.enqueue(&loopItem{b: b, f: entity.NewFileID(), kind: entity.RemoveTruncate,
		run: func(context.Context) answer { return itemDone }, end: func() { ended.Add(1) }})
	if n := ended.Load(); n != 2 {
		t.Errorf("an item enqueued for the dropped share: ended %d times in all, want it ended at once", n)
	}
}

// Each phase-2 run is labelled in engine_removal_runs_total by its result:
// done once Resume and the prune both succeed, advanced when Resume moved the
// cursor whatever its error, conflict for a store conflict from either, and
// error for anything else; only advanced runs again at once.
func TestPhase2RunsAreLabelledByResult(t *testing.T) {
	failed := errors.New("a store failure")
	for _, c := range []struct {
		advanced bool
		err      error
		res      runResult
		a        answer
	}{
		{false, nil, runDone, itemDone},
		{true, failed, runAdvanced, itemAdvanced},
		{true, metadata.ErrConflict, runAdvanced, itemAdvanced},
		{false, metadata.ErrConflict, runConflict, itemRetry},
		{false, fmt.Errorf("wrapped: %w", metadata.ErrConflict), runConflict, itemRetry},
		{false, failed, runError, itemRetry},
	} {
		res, a := phase2Result(c.advanced, c.err)
		if res != c.res || a != c.a {
			t.Errorf("a run advanced %v answering %v: %s, answer %d; want %s, answer %d",
				c.advanced, c.err, runResultNames[res], a, runResultNames[c.res], c.a)
		}
	}
}

// byShare counts, for each share, every item not done once: the ones on the
// loop, the one running and the ones held back as removal_stalled, and the
// age of the oldest by the loop's clock. A held item has no enqueue time, so
// it counts and gives no age.
func TestByShareCountsEveryItemOnceAndTheOldestAge(t *testing.T) {
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := &Engine{d: Deps{Clock: clock, Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil))}}
	l := newRemovalLoop(e) // never run: the test places each item itself
	a, b := entity.NewShareID(), entity.NewShareID()
	item := func(s entity.ShareID) *loopItem {
		return &loopItem{b: &binding{share: Share{ID: s}}, f: entity.NewFileID(), kind: entity.RemoveTruncate}
	}
	l.enqueue(item(a)) // queued at 0 s: it becomes the running one
	clock.Advance(10 * time.Second)
	l.enqueue(item(a)) // queued at 10 s
	l.enqueue(item(b)) // queued at 10 s
	if it, _ := l.next(clock.Now()); it == nil || it.b.share.ID != a {
		t.Fatalf("next took %+v, want share a's first item", it)
	}
	l.waiting(item(b), true, "held back by the test") // held back, never queued
	clock.Advance(5 * time.Second)

	got := l.byShare()
	want := map[entity.ShareID]removalFigures{
		a: {pending: 2, oldest: 15 * time.Second},
		b: {pending: 2, oldest: 5 * time.Second},
	}
	if !maps.Equal(got, want) {
		t.Errorf("byShare is %v, want %v", got, want)
	}
}

// counters fills each share's removal figures and, over every journal's
// loop, the sum of the counts and the largest age.
func TestCountersTotalsTheRemovalsOfEveryLoop(t *testing.T) {
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := &Engine{
		d:     Deps{Clock: clock, Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil))},
		fence: &fence{}, files: newFiles(clock),
	}
	la, lb := newRemovalLoop(e), newRemovalLoop(e) // never run: the test places each item itself
	a := &binding{share: Share{ID: entity.NewShareID()}, gc: &groupCommit{removals: la}}
	b := &binding{share: Share{ID: entity.NewShareID()}, gc: &groupCommit{removals: lb}}
	item := func(b *binding) *loopItem {
		return &loopItem{b: b, f: entity.NewFileID(), kind: entity.RemoveTruncate}
	}
	la.enqueue(item(a))
	clock.Advance(4 * time.Second)
	la.enqueue(item(a))
	lb.enqueue(item(b))
	clock.Advance(3 * time.Second)

	// One binding at a time, in both orders, as a map would not fix the order.
	for _, order := range [][]*binding{{a, b}, {b, a}} {
		s := Stats{Shares: map[entity.ShareID]ShareStats{}}
		for _, x := range order {
			e.counters(&s, bindings{x.share.ID: x})
		}

		checkRemovalTotals(t, s, a, b)
	}
}

func checkRemovalTotals(t *testing.T, s Stats, a, b *binding) {
	t.Helper()

	if s.RemovalsPending != 3 || s.OldestRemoval != 7*time.Second {
		t.Errorf("Stats reads %d pending, oldest %v, want 3 and 7s", s.RemovalsPending, s.OldestRemoval)
	}
	if sh := s.Shares[a.share.ID]; sh.RemovalsPending != 2 || sh.OldestRemoval != 7*time.Second {
		t.Errorf("share a reads %d pending, oldest %v, want 2 and 7s", sh.RemovalsPending, sh.OldestRemoval)
	}
	if sh := s.Shares[b.share.ID]; sh.RemovalsPending != 1 || sh.OldestRemoval != 3*time.Second {
		t.Errorf("share b reads %d pending, oldest %v, want 1 and 3s", sh.RemovalsPending, sh.OldestRemoval)
	}
}

// The item a step put back on the loop is still the running one until the
// loop finishes it: byShare counts it once in that window, and once after.
func TestByShareCountsAPutBackItemOnce(t *testing.T) {
	clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := &Engine{d: Deps{
		Clock:  clock,
		Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil)),
		Tracer: func(ctx context.Context, _ string, _ ...slog.Attr) (context.Context, func(error)) {
			return ctx, func(error) {}
		},
	}}
	l := newRemovalLoop(e) // never run: the test calls next, step and finish itself
	s := entity.NewShareID()
	l.enqueue(&loopItem{
		b: &binding{share: Share{ID: s}}, f: entity.NewFileID(), kind: entity.RemoveTruncate,
		run: func(context.Context) answer { return itemAdvanced },
	})

	it, _ := l.next(clock.Now())
	if it == nil {
		t.Fatal("next took nothing")
	}

	l.step(it) // advanced: back on the loop, and still l.running
	if got := l.byShare()[s].pending; got != 1 {
		t.Errorf("between step and finish byShare counts %d, want 1", got)
	}

	l.finish()
	if got := l.byShare()[s].pending; got != 1 {
		t.Errorf("after finish byShare counts %d, want 1", got)
	}
}

// unwatched is a watched loop nothing watches.
type unwatched struct{}

func (unwatched) Turn() {
}

func (unwatched) Idle() {
}

func (unwatched) Close() {
}

// The removals of an index longer than the queue's total take no more memory
// than the total, before their share is a tenant too: those past it are
// counted, and left to the store.
func TestAnIndexPastTheQueuesTotalIsCountedNotKept(t *testing.T) {
	const total = 2

	e := &Engine{d: Deps{
		Clock: sim.NewTestClock(time.Unix(0, 0)),
		Watch: func(string) Loop {
			return unwatched{}
		},
	}}
	e.workTotals[removalWork] = total

	q := newJournalQueue(e, "dir")
	defer func() {
		_ = q.sched.Stop(context.Background())
	}()

	b := &binding{share: Share{
		ID:    entity.NewShareID(),
		Shard: 1,
	}}

	for i := range total + 1 {
		q.removals.found(b, entity.UnfinishedRemoval{
			File:    entity.NewFileID(),
			Version: entity.VersionOf(uint64(i + 1)),
		}, nil)
	}

	// Done and past the total too: nothing is left to do for it.
	q.removals.found(b, entity.UnfinishedRemoval{
		File:    entity.NewFileID(),
		Version: entity.VersionOf(total + 2),
		Removal: entity.Removal{Done: true},
	}, nil)

	if got := len(q.removals.lists); got != total {
		t.Errorf("%d files listed, want the source's total of %d", got, total)
	}

	if got := q.removalFiguresOf()[b.share.ID].pending; got != total+1 {
		t.Errorf("%d removals pending, want the %d not done", got, total+1)
	}
}
