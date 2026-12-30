package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// syncBuffer is a log sink safe for the engine's goroutines and the test.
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

// newListQueue is a journal's queue over a test clock, logging to log. Its
// scheduler starts only when a test starts it, so a test runs a file itself.
func newListQueue(t *testing.T, clock *sim.TestClock, log *syncBuffer) *journalQueue {
	t.Helper()

	e := &Engine{
		d: Deps{
			Clock:  clock,
			Logger: slog.New(slog.NewTextHandler(log, nil)),
			Tracer: func(
				ctx context.Context,
				_ string,
				_ ...slog.Attr,
			) (context.Context, func(error)) {
				return ctx, func(error) {}
			},
			Watch: func(string) Loop {
				return unwatched{}
			},
		},
		fence: &fence{},
		files: newFiles(clock),
	}

	q := newJournalQueue(e, "dir")

	t.Cleanup(func() {
		_ = q.sched.Stop(context.Background())
	})

	return q
}

func epoch() time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
}

// owing is an obligation of b on a file of its own that run answers for.
func owing(b *binding, run func() answer) *obligation {
	return &obligation{
		b:    b,
		f:    entity.NewFileID(),
		kind: entity.RemoveTruncate,
		run: func(context.Context) answer {
			return run()
		},
	}
}

// scripted lists one obligation answering answers in turn, and returns a step
// that runs its file once, a second after the last run.
func scripted(
	t *testing.T,
	answers ...answer,
) (o *obligation, step func() workqueue.Outcome, log *syncBuffer) {
	t.Helper()

	clock := sim.NewTestClock(epoch())
	log = &syncBuffer{}
	q := newListQueue(t, clock, log)
	b := &binding{share: Share{ID: entity.NewShareID()}}
	runs := 0

	o = owing(b, func() answer {
		runs++

		return answers[runs-1]
	})
	q.addObligation(o)

	return o, func() workqueue.Outcome {
		t.Helper()

		clock.Advance(time.Second)

		was := runs
		out := q.removals.run(context.Background(), removalKeyOf(b, o.f))

		if runs != was+1 {
			t.Fatalf("the file's run ran its obligation %d times, want once", runs-was)
		}

		return out
	}, log
}

// An obligation is removal_stalled after its fifth failure in a row, not its
// fourth, and the run that finishes it clears the condition.
func TestAnItemStallsAfterFiveFailures(t *testing.T) {
	o, step, log := scripted(t, itemRetry, itemRetry, itemRetry, itemRetry, itemRetry, itemDone)

	for range stallAfter - 1 {
		step()
	}

	if o.stalled {
		t.Fatal("stalled after four failures")
	}

	step()

	if !o.stalled {
		t.Fatal("not stalled after five failures")
	}

	// The raise says how long the failures had gone on: from the first to the
	// fifth, a second apart.
	m := regexp.MustCompile(`msg=removal_stalled .*duration=(\S+)`).FindStringSubmatch(log.String())
	if m == nil {
		t.Fatalf("no removal_stalled line with a duration: %s", log.String())
	}

	want := (stallAfter - 1) * time.Second
	if d, err := time.ParseDuration(m[1]); err != nil || d != want {
		t.Errorf("removal_stalled raised with duration %s, want %v", m[1], want)
	}

	step()

	if !strings.Contains(log.String(), "removal_stalled cleared") {
		t.Errorf("the run that finished it logged no clearing: %s", log.String())
	}
}

// A stalled obligation stays removal_stalled while its next retry runs.
func TestAStallHoldsWhileItsRetryRuns(t *testing.T) {
	q := newListQueue(t, sim.NewTestClock(epoch()), &syncBuffer{})
	b := &binding{share: Share{ID: entity.NewShareID()}}
	raised := func() bool {
		return slices.ContainsFunc(q.e.conditions(), func(c Condition) bool {
			return c.Name == conditionRemovalStalled
		})
	}

	var during []bool

	o := owing(b, func() answer {
		during = append(during, raised())

		return itemRetry
	})
	q.addObligation(o)

	for range stallAfter + 1 {
		q.removals.run(context.Background(), removalKeyOf(b, o.f))
	}

	if want := []bool{false, false, false, false, false, true}; !slices.Equal(during, want) {
		t.Errorf("removal_stalled as each run ran: %v, want %v", during, want)
	}
}

// A run that advanced resets the count: four failures, an advance and four
// more raise nothing, and a fifth failure in a row then stalls the item.
func TestAnAdvanceResetsTheCount(t *testing.T) {
	o, step, _ := scripted(t, itemRetry, itemRetry, itemRetry, itemRetry, itemAdvanced,
		itemRetry, itemRetry, itemRetry, itemRetry, itemRetry)

	for range 9 {
		step()
	}

	if o.stalled {
		t.Fatal("stalled after four failures, an advance and four more")
	}

	step()

	if !o.stalled {
		t.Fatal("not stalled after five failures in a row")
	}
}

// A run held by something outside the item counts toward no stall, and waits
// for its backoff as a failed one does.
func TestAnUncountedRetryLeavesTheCount(t *testing.T) {
	answers := []answer{itemRetry, itemRetry, itemRetry, itemRetry}
	for range 6 {
		answers = append(answers, itemRetryUncounted)
	}

	o, step, _ := scripted(t, answers...)

	for i := range answers {
		if out := step(); out != workqueue.Retry {
			t.Errorf("run %d answers %v, want Retry", i+1, out)
		}
	}

	if o.stalled {
		t.Error("stalled after four counted failures and six uncounted")
	}
}

// A dropped share's obligations are each ended once, with the file they name
// given to the Drop, and one listed after is ended at once.
func TestADroppedSharesRunningItemIsEnded(t *testing.T) {
	q := newListQueue(t, sim.NewTestClock(epoch()), &syncBuffer{})
	b := &binding{share: Share{
		ID:    entity.NewShareID(),
		Shard: 1,
	}}
	ended := 0

	listed := func() *obligation {
		o := owing(b, func() answer {
			return itemRetry
		})
		o.end = func() {
			ended++
		}

		return o
	}

	o := listed()
	q.addObligation(o)
	q.removals.run(context.Background(), removalKeyOf(b, o.f))

	if files := q.dropRemovals(b); !slices.Equal(files, []entity.FileID{o.f}) {
		t.Errorf("the drop answers files %v, want the one that owed, %v", files, o.f)
	}

	if ended != 1 {
		t.Errorf("the dropped share's obligation ended %d times, want once", ended)
	}

	if n := len(q.removals.lists); n != 0 {
		t.Errorf("%d files left on the lists", n)
	}

	q.addObligation(listed())

	if ended != 2 {
		t.Errorf("an obligation listed for the dropped share: %d ends in all, want 2", ended)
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

// The figures count, for each share, every obligation once, the ones running
// and the ones removal_stalled included, with the age of the oldest by the
// engine's clock.
func TestTheFiguresCountEveryItemOnceAndTheOldestAge(t *testing.T) {
	clock := sim.NewTestClock(epoch())
	q := newListQueue(t, clock, &syncBuffer{})
	a := &binding{share: Share{
		ID:    entity.NewShareID(),
		Shard: 1,
	}}
	b := &binding{share: Share{
		ID:    entity.NewShareID(),
		Shard: 2,
	}}
	failing := func() answer {
		return itemRetry
	}

	want := map[entity.ShareID]removalFigures{
		a.share.ID: {
			pending: 2,
			oldest:  15 * time.Second,
		},
		b.share.ID: {
			pending: 2,
			oldest:  5 * time.Second,
		},
	}
	check := func(when string) {
		t.Helper()

		if got := q.removalFiguresOf(); !maps.Equal(got, want) {
			t.Errorf("%s the figures are %v, want %v", when, got, want)
		}
	}

	running := owing(a, func() answer {
		check("while one runs")

		return itemAdvanced
	})
	stalled := owing(b, failing)

	q.addObligation(running)
	clock.Advance(10 * time.Second)
	q.addObligation(owing(a, failing))
	q.addObligation(owing(b, failing))
	q.addObligation(stalled)
	clock.Advance(5 * time.Second)

	for range stallAfter {
		q.removals.run(context.Background(), removalKeyOf(b, stalled.f))
	}

	if !stalled.stalled {
		t.Fatal("five failures stalled nothing")
	}

	q.removals.run(context.Background(), removalKeyOf(a, running.f))
	check("after the run")
}

// counters fills each share's removal figures and, over every journal's
// lists, the sum of the counts and the largest age.
func TestCountersTotalsTheRemovalsOfEveryJournal(t *testing.T) {
	clock := sim.NewTestClock(epoch())
	qa := newListQueue(t, clock, &syncBuffer{})
	qb := newJournalQueue(qa.e, "other")

	t.Cleanup(func() {
		_ = qb.sched.Stop(context.Background())
	})

	a := &binding{
		share: Share{ID: entity.NewShareID()},
		gc:    &groupCommit{queue: qa},
	}
	b := &binding{
		share: Share{ID: entity.NewShareID()},
		gc:    &groupCommit{queue: qb},
	}

	qa.addObligation(owing(a, nil))
	clock.Advance(4 * time.Second)
	qa.addObligation(owing(a, nil))
	qb.addObligation(owing(b, nil))
	// Work of a's a Close cut by its bound left on the other journal.
	qb.addObligation(owing(a, nil))
	clock.Advance(3 * time.Second)

	// One binding at a time, in both orders, as a map would not fix the order.
	for _, order := range [][]*binding{{a, b}, {b, a}} {
		s := Stats{Shares: map[entity.ShareID]ShareStats{}}
		for _, x := range order {
			qa.e.counters(&s, bindings{x.share.ID: x})
		}

		checkRemovalTotals(t, s, a, b)
	}
}

func checkRemovalTotals(t *testing.T, s Stats, a, b *binding) {
	t.Helper()

	if s.RemovalsPending != 4 || s.OldestRemoval != 7*time.Second {
		t.Errorf("Stats reads %d pending, oldest %v, want 4 and 7s",
			s.RemovalsPending, s.OldestRemoval)
	}

	if sh := s.Shares[a.share.ID]; sh.RemovalsPending != 3 || sh.OldestRemoval != 7*time.Second {
		t.Errorf("share a reads %d pending, oldest %v, want 3 and 7s",
			sh.RemovalsPending, sh.OldestRemoval)
	}
	if sh := s.Shares[b.share.ID]; sh.RemovalsPending != 1 || sh.OldestRemoval != 3*time.Second {
		t.Errorf("share b reads %d pending, oldest %v, want 1 and 3s", sh.RemovalsPending, sh.OldestRemoval)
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

// A removal listed twice, by the call that made it and by the index a Bind
// reads, is one: it counts once in the figures.
func TestARemovalListedTwiceCountsOnce(t *testing.T) {
	q, b, _, _ := newOwed(t)
	r := listedRemoval{
		version: entity.VersionOf(3),
		kind:    entity.RemoveTruncate,
	}
	u := entity.UnfinishedRemoval{
		File:    entity.NewFileID(),
		Version: r.version,
		Removal: entity.Removal{Kind: r.kind},
	}

	q.removals.add(b, u.File, r)
	q.removals.found(b, u, nil)

	if got := q.removalFiguresOf()[b.share.ID].pending; got != 1 {
		t.Errorf("%d removals pending, want 1", got)
	}
}

// A removal the store finished, listed until its entry is pruned, is not
// pending: only the ones not done count.
func TestARemovalDoneIsNotCountedPending(t *testing.T) {
	q, b, f := newStored(t)

	q.removals.add(b, f, listedRemoval{
		version: entity.VersionOf(10),
		kind:    entity.RemoveTruncate,
		done:    true,
	})

	if got := len(q.removals.lists[removalKeyOf(b, f)].removals); got != 2 {
		t.Fatalf("%d removals listed, want 2", got)
	}

	if got := q.removalFiguresOf()[b.share.ID].pending; got != 1 {
		t.Errorf("%d removals pending, want the 1 not done", got)
	}
}

// newStored is newOwed over a store that is down, with one truncate the store
// holds listed for f: a batch that runs answers a failure.
func newStored(t *testing.T) (q *journalQueue, b *binding, f entity.FileID) {
	t.Helper()

	q, b, _, _ = newOwed(t)
	f = entity.NewFileID()

	q.e.d.Content = probeContent{
		probe: &probe{
			f: q.e.fence,
		},
	}
	q.e.conflictBound.Store(int64(time.Minute))
	q.removals.add(b, f, listedRemoval{
		version: entity.VersionOf(1),
		kind:    entity.RemoveTruncate,
	})

	return q, b, f
}

// An unbound share's removals in the store are left alone: another node may
// serve the share by then. Its list stays for the Drop.
func TestAShutSharesStoredRemovalsRunNoBatch(t *testing.T) {
	q, b, f := newStored(t)
	b.gate.shut()

	k := removalKeyOf(b, f)
	if out := q.removals.run(t.Context(), k); out != workqueue.Done {
		t.Errorf("the shut share's run answers %v, want Done", out)
	}

	list := q.removals.lists[k]
	if list == nil {
		t.Fatal("the shut share's list was taken off before its Drop")
	}

	// The store is down, so a batch that ran is a failure counted.
	if list.fails != 0 {
		t.Errorf("the shut share's run ran %d batches, want none", list.fails)
	}
}

// A file a long clone is being copied into waits at its backoff with no
// failure counted, or the wait would raise removal_stalled. Work of its own
// that a slow run left out asks for no wait: it may be the clone's end.
func TestRemovalsBehindACloneNeverStall(t *testing.T) {
	q, b, f := newStored(t)

	fe := q.e.files.lockFor(f)
	fe.regs = append(fe.regs, &reg{
		dst: true,
		run: &cloneRun{},
	})
	q.e.files.unlock(f, fe)

	k := removalKeyOf(b, f)

	for i := range stallAfter + 1 {
		if out := q.removals.run(t.Context(), k); out != workqueue.Retry {
			t.Fatalf("run %d behind the clone answers %v, want Retry", i+1, out)
		}
	}

	// The store is down, so a batch that ran is a failure counted too.
	if list := q.removals.lists[k]; list.fails != 0 || list.stalled {
		t.Errorf("%d failures counted behind a clone, stalled %v, want none and no batch run",
			list.fails, list.stalled)
	}

	for range 2 {
		o := owing(b, func() answer {
			q.e.d.Clock.(*sim.TestClock).Advance(time.Minute)

			return itemDone
		})
		o.f = f
		q.addObligation(o)
	}

	if out := q.removals.run(t.Context(), k); out != workqueue.Done {
		t.Errorf("the run that left work of the file's own answers %v, want Done", out)
	}
}

// The room of a release behind a clone is free before its caller hears: a
// caller that retries at once would be refused for its own room otherwise.
func TestAReleaseBehindACloneFreesItsRoomBeforeItAnswers(t *testing.T) {
	q, b, _, _ := newOwed(t)
	b.gc = &groupCommit{
		e:     q.e,
		queue: q,
	}
	f := entity.NewFileID()

	told, err := q.e.behindClone(b, f)
	if err != nil {
		t.Fatal(err)
	}

	o := q.removals.lists[removalKeyOf(b, f)].obligations[0]
	ran := make(chan answer, 1)

	// Held, the lists' lock stops the run where it frees the room.
	q.removals.mu.Lock()

	go func() {
		ran <- o.run(t.Context())
	}()

	inTime(t, "the run's wait for the lists' lock", func() {
		for q.e.queueWaits.waiting.Load() == 0 {
			runtime.Gosched()
		}
	})

	early := len(told)
	q.removals.mu.Unlock()

	if early != 0 {
		t.Error("the caller was answered before its room was free")
	}

	var got answer

	inTime(t, "the run", func() {
		got = <-ran
	})

	if got != itemDone {
		t.Errorf("the run answers %d, want %d", got, itemDone)
	}

	inTime(t, "the release behind the clone", func() {
		err = <-told
	})

	var d *vfserr.Delay
	if !errors.As(err, &d) || d.Cause != vfserr.DelayClone {
		t.Errorf("the release behind the clone answers %v, want DelayClone", err)
	}

	if n := q.removals.slots; n != 0 {
		t.Errorf("%d removals counted in memory after the answer, want 0", n)
	}
}

// A batch the stop cut is no failure of the store: neither the count nor the
// runs labelled error see it. One cut at the end of its time is.
func TestOnlyABatchCutByItsTimeIsAFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		fails  int
		errors int64
	}{
		{
			name:   "time",
			cause:  context.DeadlineExceeded,
			fails:  1,
			errors: 1,
		},
		{
			name:  "stop",
			cause: context.Canceled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, b, f := newStored(t)
			ctx, cut := context.WithCancelCause(t.Context())
			cut(tc.cause)

			k := removalKeyOf(b, f)
			if out := q.removals.run(ctx, k); out != workqueue.Retry {
				t.Errorf("the run cut answers %v, want Retry", out)
			}

			if n := q.removals.lists[k].fails; n != tc.fails {
				t.Errorf("%d failures counted, want %d", n, tc.fails)
			}

			if n := q.removals.runs[runError].Load(); n != tc.errors {
				t.Errorf("%d runs labelled error, want %d", n, tc.errors)
			}
		})
	}
}

// A run is named after the oldest removal not done, the one it works on,
// whatever the order the list was made in, or the alarm would send the
// operator after the wrong one. With all done it is the newest.
func TestARunIsNamedAfterTheOldestRemovalNotDone(t *testing.T) {
	removal := func(v uint64, kind entity.RemovalKind, done bool) listedRemoval {
		return listedRemoval{
			version: entity.VersionOf(v),
			kind:    kind,
			done:    done,
		}
	}

	for _, tc := range []struct {
		name     string
		removals []listedRemoval
		kind     entity.RemovalKind
		pending  bool
	}{
		{
			name: "out of order",
			removals: []listedRemoval{
				removal(3, entity.RemoveRelease, false),
				removal(1, entity.RemoveClone, true),
				removal(2, entity.RemoveTruncate, false),
			},
			kind:    entity.RemoveTruncate,
			pending: true,
		},
		{
			name: "all done",
			removals: []listedRemoval{
				removal(3, entity.RemoveRelease, true),
				removal(2, entity.RemoveTruncate, true),
			},
			kind: entity.RemoveRelease,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newest, kind, pending := (&removalList{
				removals: tc.removals,
			}).left()
			if newest != entity.VersionOf(3) || kind != tc.kind || pending != tc.pending {
				t.Errorf("left = %x, %v, %v; want version 3, %v, %v",
					newest, kind, pending, tc.kind, tc.pending)
			}
		})
	}
}

// The age of what a share's full room made the engine forget is that of the
// oldest removal, not of the first one forgotten.
func TestTheOldestOfTheLostIsTheFirstSeen(t *testing.T) {
	q, b, clock, _ := newOwed(t)
	old := clock.Now()

	clock.Advance(time.Hour)

	for _, seen := range []time.Time{clock.Now(), old} {
		q.removals.lose(&removalList{
			b: b,
			removals: []listedRemoval{
				{
					seen: seen,
				},
			},
		})
	}

	if got := q.removalFiguresOf()[b.share.ID]; got.pending != 2 || got.oldest != time.Hour {
		t.Errorf("%d lost, the oldest %v old; want 2, the oldest 1h0m0s", got.pending, got.oldest)
	}
}

// A file listed when a rescan offers it, and refused, stays in the count of
// removals pending, which had it. One not listed was counted when it was lost.
func TestARescansRefusalCountsAFileThatWasListed(t *testing.T) {
	q, b, f := newStored(t)
	if err := q.sched.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	for _, id := range []entity.FileID{f, entity.NewFileID()} {
		q.removals.mu.Lock()
		held := q.removals.offerFile(b, id, nil)
		q.removals.mu.Unlock()

		if held {
			t.Fatal("the stopped queue took the file")
		}
	}

	if got := q.removalFiguresOf()[b.share.ID].pending; got != 1 {
		t.Errorf("%d removals pending, want the one of the file that was listed", got)
	}
}

// A file refused by the queue while a run of it does its work leaves nothing
// to post again: a mark kept past its list would crash the next look at the
// refused files.
func TestAFinishedFileIsNoLongerRefused(t *testing.T) {
	q, b, _, _ := newOwed(t)

	if err := q.sched.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	o := owing(b, always(itemDone))
	q.addObligation(o)

	shard, k := b.share.Shard, removalKeyOf(b, o.f)
	if !q.removals.refused[shard][k] {
		t.Fatal("the stopped queue did not refuse the file")
	}

	q.removals.run(t.Context(), k)

	if n := len(q.removals.refused[shard]); n != 0 {
		t.Errorf("%d files marked refused after the only one finished, want none", n)
	}
}

// A dropped share leaves nothing on the lists' books: its lost removals would
// stay in the gauges, of a share that is gone, until a restart.
func TestADropForgetsWhatTheListsKeptOfTheShare(t *testing.T) {
	q, b, f := newStored(t)
	l, shard := q.removals, b.share.Shard

	l.lose(l.lists[removalKeyOf(b, f)])
	l.refused[shard] = map[workqueue.Key]bool{
		removalKeyOf(b, f): true,
	}
	l.swept[shard] = 1

	// The store failed the file's last run: a node would fence for it for good.
	fence, _ := newClockFence()
	q.e.fence = fence
	fence.begin()
	fence.end(q.removalCtx(), errStoreDown, f)

	if n := fence.failing.Load(); n != 1 {
		t.Fatalf("%d owners failing after the store's failure, want 1", n)
	}

	q.dropRemovals(b)

	// A call that committed its removal before the drop can list it after.
	l.add(b, f, listedRemoval{
		version: entity.VersionOf(9),
		kind:    entity.RemoveTruncate,
	})

	if n := fence.failing.Load(); n != 0 {
		t.Errorf("%d owners failing after the drop, want 0", n)
	}

	if got, ok := q.removalFiguresOf()[b.share.ID]; ok {
		t.Errorf("the dropped share still counts %d removals", got.pending)
	}

	if len(l.lists)+len(l.refused)+len(l.swept)+len(l.admitted) != 0 {
		t.Errorf("the drop left lists %v, refused %v, swept %v, admitted %v",
			l.lists, l.refused, l.swept, l.admitted)
	}
}

// inTime runs f and fails the test when it has not returned within ten
// seconds, a backstop for a hang.
func inTime(t *testing.T, what string, f func()) {
	t.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)

		f()
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// A stop ends the work left with the lists open to it, as a release's end
// takes them again, and leaves no alarm standing nor an owner failing: the
// store's failure outside a run is on no file's list, so only the stop clears
// it.
func TestAStopLeavesNoAlarmAndNoFailingOwner(t *testing.T) {
	q, b, _, log := newOwed(t)

	f, _ := newClockFence()
	q.e.fence = f
	f.begin()
	f.end(q.removalCtx(), errStoreDown)

	if n := f.failing.Load(); n != 1 {
		t.Fatalf("%d owners failing after the store's failure, want 1", n)
	}

	o := owing(b, always(itemRetry))
	o.end = func() {
		q.removalFiguresOf()
	}
	q.addObligation(o)

	for range stallAfter {
		q.removals.run(t.Context(), removalKeyOf(b, o.f))
	}

	if !o.stalled {
		t.Fatal("the work that failed five times is not stalled")
	}

	inTime(t, "the end of the lists", func() {
		q.removals.endAll(nil)
	})

	if !strings.Contains(log.String(), "removal_stalled cleared") {
		t.Error("removal_stalled still stands after the stop")
	}

	if n := f.failing.Load(); n != 0 {
		t.Errorf("%d owners failing after the stop, want 0", n)
	}
}

// A clone waiting for a run of its file's removals ends with its context: a
// stop would wait for the store behind that run otherwise.
func TestTheWaitForARunEndsWithItsContext(t *testing.T) {
	q, _, _, _ := newOwed(t)
	f := entity.NewFileID()

	finish, ok := q.e.beginResume(f)
	if !ok {
		t.Fatal("no run of the file's removals began")
	}

	defer finish()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	inTime(t, "the wait", func() {
		if err := q.e.awaitResume(ctx, f); !errors.Is(err, context.Canceled) {
			t.Errorf("the wait answers %v, want context.Canceled", err)
		}
	})
}

// A journal with no queue left runs no removal work: what is added to it ends
// at once, so its guard is freed, and a store call made for it is refused.
func TestAJournalWithNoQueueEndsItsRemovalWork(t *testing.T) {
	var q *journalQueue

	ends := 0
	o := owing(&binding{}, always(itemDone))
	o.end = func() {
		ends++
	}

	q.addObligation(o)

	if ends != 1 {
		t.Errorf("the work ended %d times, want once", ends)
	}

	if err := q.removalCtx().Err(); !errors.Is(err, context.Canceled) {
		t.Errorf("the context of the work answers %v, want context.Canceled", err)
	}
}

// A removal waits at most ten seconds between two tries, unless
// offload.retry_max is shorter or offload.retry_min longer. An offload keeps
// the settings' own cap.
func TestARemovalsRetryCapStaysBelowTheFence(t *testing.T) {
	for _, tc := range []struct {
		name             string
		low, high        time.Duration
		removal, offload time.Duration
	}{
		{
			name:    "a longer retry_max",
			low:     time.Second,
			high:    time.Minute,
			removal: 10 * time.Second,
			offload: time.Minute,
		},
		{
			name:    "a shorter retry_max",
			low:     time.Second,
			high:    4 * time.Second,
			removal: 4 * time.Second,
			offload: 4 * time.Second,
		},
		{
			name:    "a longer retry_min",
			low:     20 * time.Second,
			high:    time.Minute,
			removal: 20 * time.Second,
			offload: time.Minute,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &journalQueue{e: &Engine{}}
			q.e.settings.Store(&Settings{
				OffloadRetryMin: tc.low,
				OffloadRetryMax: tc.high,
			})

			removal, offload := q.retryTenant(removalWork), q.retryTenant(offloadWork)
			if removal.BackoffMin != tc.low || removal.BackoffMax != tc.removal {
				t.Errorf("a removal waits %v to %v, want %v to %v",
					removal.BackoffMin, removal.BackoffMax, tc.low, tc.removal)
			}

			if offload.BackoffMin != tc.low || offload.BackoffMax != tc.offload {
				t.Errorf("an offload waits %v to %v, want %v to %v",
					offload.BackoffMin, offload.BackoffMax, tc.low, tc.offload)
			}
		})
	}
}

// The batches a clone keeps join into as few extents as they cover, whatever
// order they came in, and what is left to copy is all the rest.
func TestTheBatchesACloneKeepsJoin(t *testing.T) {
	kept := merged([]journal.Extent{
		{Off: 20, Len: 10},
		{Off: 0, Len: 10},
		{Off: 10, Len: 10},
		{Off: 25, Len: 10},
		{Off: 50, Len: 5},
	})
	want := []journal.Extent{{Off: 0, Len: 35}, {Off: 50, Len: 5}}

	if !slices.Equal(kept, want) {
		t.Fatalf("kept %v, want %v", kept, want)
	}

	held := func(xs ...journal.Extent) []journal.Held {
		out := make([]journal.Held, len(xs))
		for i, x := range xs {
			out[i].Extent = x
		}

		return out
	}

	left := uncovered(held(
		journal.Extent{Off: 0, Len: 40},
		journal.Extent{Off: 45, Len: 20},
		journal.Extent{Off: 70, Len: 5},
	), kept)
	rest := held(
		journal.Extent{Off: 35, Len: 5},
		journal.Extent{Off: 45, Len: 5},
		journal.Extent{Off: 55, Len: 10},
		journal.Extent{Off: 70, Len: 5},
	)

	if !slices.Equal(left, rest) {
		t.Errorf("left to copy %v, want %v", left, rest)
	}
}

// What a clone has left to copy is worked out in one pass over its runs and
// what it keeps: a pass over the runs for each extent kept grows with both,
// until a run of the removal work has no time left to copy.
func TestWhatACloneHasLeftIsOnePass(t *testing.T) {
	const n = 1 << 12

	runs := make([]journal.Held, n)
	kept := make([]journal.Extent, 0, n/2)

	for i := range runs {
		x := journal.Extent{Off: int64(i), Len: 1}
		runs[i].Extent = x

		if i%2 == 0 {
			kept = append(kept, x)
		}
	}

	var left []journal.Held

	// Each pass over the runs makes a new list, which grows a few times.
	const onePass = 30

	allocs := testing.AllocsPerRun(1, func() {
		left = uncovered(runs, kept)
	})

	if allocs > onePass {
		t.Errorf("%v allocations with %d extents kept, want at most %d", allocs, len(kept), onePass)
	}

	if len(left) != n/2 || left[0].Extent.Off != 1 || left[n/2-1].Extent.Off != n-1 {
		t.Errorf("%d runs left, want the %d odd ones", len(left), n/2)
	}
}
