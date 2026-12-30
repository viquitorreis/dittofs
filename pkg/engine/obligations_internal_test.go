package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// newOwed is a queue whose one share, a tenant of the removal source, may owe
// memory work.
func newOwed(t *testing.T) (*journalQueue, *binding, *sim.TestClock, *syncBuffer) {
	t.Helper()

	clock := sim.NewTestClock(epoch())
	log := &syncBuffer{}
	q := newListQueue(t, clock, log)
	b := &binding{share: Share{
		ID:    entity.NewShareID(),
		Shard: 1,
	}}

	beTenant(t, q, b)

	return q, b, clock, log
}

// beTenant makes b's share, with nothing left in the store, a tenant of the
// removal source.
func beTenant(t *testing.T, q *journalQueue, b *binding) {
	t.Helper()

	q.index(b)

	src, tenant := q.sources[removalWork].id, workqueue.Tenant{
		Weight:     1,
		BackoffMin: time.Second,
		BackoffMax: time.Minute,
	}
	if err := q.sched.SetTenant(t.Context(), src, tenantOf(b.share.Shard), tenant); err != nil {
		t.Fatal(err)
	}

	q.removals.admit(b.share.Shard)
}

// always is a run that answers a each time.
func always(a answer) func() answer {
	return func() answer {
		return a
	}
}

// queued is how many files of b wait for a run.
func queued(q *journalQueue, b *binding) int {
	return q.sched.Stats(q.sources[removalWork].id)[tenantOf(b.share.Shard)].Pending
}

// Five failed runs in a row of one of a file's removals raise removal_stalled,
// naming the file and that removal's kind: the other removal's four failures
// are its own count. An advance of the stalled one clears it.
func TestARemovalStallsOnItsOwnFailures(t *testing.T) {
	q, b, _, log := newOwed(t)
	f := entity.NewFileID()
	runs := 0

	failing := owing(b, func() answer {
		runs++

		if runs > stallAfter {
			return itemAdvanced
		}

		return itemRetry
	})
	failing.f, failing.kind = f, entity.RemoveRelease
	failing.version = entity.VersionOf(2)

	// Its first run waits on something else, so it is one failure behind.
	behind := 0
	late := owing(b, func() answer {
		behind++

		if behind == 1 {
			return itemRetryUncounted
		}

		return itemRetry
	})
	late.f = f
	late.version = entity.VersionOf(1)

	q.addObligation(failing)
	q.addObligation(late)

	for range stallAfter {
		q.removals.run(t.Context(), removalKeyOf(b, f))
	}

	if !failing.stalled || late.stalled {
		t.Fatalf("stalled: %v with five failures, %v with four; want true, false",
			failing.stalled, late.stalled)
	}

	want := "file " + f.String() + ", kind " + entity.RemoveRelease.String() + ":"
	if n := strings.Count(log.String(), "msg=removal_stalled "); n != 1 ||
		!strings.Contains(log.String(), want) {
		t.Errorf("%d raises, want one whose detail has %q: %s", n, want, log.String())
	}

	q.removals.run(t.Context(), removalKeyOf(b, f))

	if failing.stalled {
		t.Error("still stalled after the removal advanced")
	}
}

// When one part of a file's run advances and another fails, the run is not a
// failure: the file is queued again at once, past no backoff, and the failed
// part's count is neither raised nor cleared.
func TestAnAdvanceBesideAFailureLeavesTheFailuresCount(t *testing.T) {
	q, b, _, _ := newOwed(t)
	f := entity.NewFileID()
	k := removalKeyOf(b, f)

	failing := owing(b, always(itemRetry))
	failing.f = f
	q.removals.lists[k] = &removalList{b: b, f: f, obligations: []*obligation{failing}}

	for i := range 2 {
		if out := q.removals.run(t.Context(), k); out != workqueue.Retry {
			t.Fatalf("run %d of the failing part alone answers %v, want Retry", i+1, out)
		}
	}

	answers := []answer{itemAdvanced, itemDone}
	beside := owing(b, func() answer {
		a := answers[0]
		answers = answers[1:]

		return a
	})
	beside.f = f
	q.removals.lists[k].obligations = append(q.removals.lists[k].obligations, beside)

	if n := queued(q, b); n != 0 {
		t.Fatalf("%d files queued before the run, want none", n)
	}

	if out := q.removals.run(t.Context(), k); out != workqueue.Done {
		t.Errorf("a run one part of which advanced answers %v, want Done", out)
	}

	if failing.fails != 2 {
		t.Errorf("%d failures counted, want the 2 of its own runs", failing.fails)
	}

	if n := queued(q, b); n != 1 {
		t.Errorf("%d files queued, want the one that advanced", n)
	}
}

// A run cut at the end of its time failed, or a store that hangs would never
// raise removal_stalled. One the stop or the share's Drop cut did not.
func TestOnlyARunCutByItsTimeIsAFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		fails int
	}{
		{name: "time", cause: context.DeadlineExceeded, fails: 1},
		{name: "stop", cause: context.Canceled, fails: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, b, _, _ := newOwed(t)
			ctx, cut := context.WithCancelCause(t.Context())
			o := owing(b, func() answer {
				cut(tc.cause)

				return itemRetry
			})
			q.addObligation(o)

			if out := q.removals.run(ctx, removalKeyOf(b, o.f)); out != workqueue.Retry {
				t.Errorf("the run cut answers %v, want Retry", out)
			}

			if o.fails != tc.fails {
				t.Errorf("%d failures counted, want %d", o.fails, tc.fails)
			}
		})
	}
}

// Work parked by its share's Unbind is not run nor queued again: its run does
// only a clone's work, and an obligation listed afterwards waits for the Drop.
func TestAShutSharesWorkIsParked(t *testing.T) {
	q, b, _, _ := newOwed(t)
	f := entity.NewFileID()

	var ran []entity.RemovalKind

	for i, kind := range []entity.RemovalKind{entity.RemoveTruncate, entity.RemoveClone} {
		o := owing(b, nil)
		o.f, o.kind = f, kind
		o.version = entity.VersionOf(uint64(i + 1))
		o.run = func(context.Context) answer {
			ran = append(ran, kind)

			return itemDone
		}
		q.addObligation(o)
	}

	b.gate.shut()

	k := removalKeyOf(b, f)
	if out := q.removals.run(t.Context(), k); out != workqueue.Done {
		t.Errorf("the shut share's run answers %v, want Done", out)
	}

	if want := []entity.RemovalKind{entity.RemoveClone}; !slices.Equal(ran, want) {
		t.Errorf("the shut share's run did the work of %v, want %v", ran, want)
	}

	if list := q.removals.lists[k]; list == nil || len(list.obligations) != 1 {
		t.Fatalf("the parked truncate is not kept for the Drop: %+v", list)
	}

	was := queued(q, b)

	parked := owing(b, always(itemDone))
	q.addObligation(parked)
	q.removals.after(removalKeyOf(b, parked.f))

	if n := queued(q, b); n != was {
		t.Errorf("%d files queued after the share was shut, want still %d", n, was)
	}
}

// Files the queue refused are posted once it takes them, by the end of a run
// of their share and by a change of the shares alike. Those the Unbind parked
// are passed over and hold back none of the clones' it waits for.
func TestRefusedFilesArePostedPastTheParkedOnes(t *testing.T) {
	const each = 8

	for name, look := range map[string]func(*journalQueue, *binding){
		"end of a run": func(q *journalQueue, b *binding) {
			q.removals.after(removalKeyOf(b, entity.NewFileID()))
		},
		"change of the shares": func(q *journalQueue, _ *binding) {
			q.removals.sweep()
		},
	} {
		t.Run(name, func(t *testing.T) {
			q := newListQueue(t, sim.NewTestClock(epoch()), &syncBuffer{})
			b := &binding{share: Share{
				ID:    entity.NewShareID(),
				Shard: 1,
			}}

			for range each {
				for _, kind := range []entity.RemovalKind{
					entity.RemoveTruncate,
					entity.RemoveClone,
				} {
					o := owing(b, always(itemDone))
					o.kind = kind
					q.addObligation(o)
				}
			}

			if n := len(q.removals.refused[b.share.Shard]); n != 2*each {
				t.Fatalf("%d files refused before the share is a tenant, want %d", n, 2*each)
			}

			b.gate.shut()
			beTenant(t, q, b)
			look(q, b)

			if n := queued(q, b); n != each {
				t.Errorf("%d files queued, want the %d clones'", n, each)
			}
		})
	}
}

// Every change of the journal's shares looks at the files the queue refused,
// one that failed or that a Drop overtook included: the room it took and gave
// back is all a file of a quiet share waits for.
func TestEveryChangeOfTheSharesPostsTheRefusedFiles(t *testing.T) {
	for name, change := range map[string]func(q *journalQueue, b *binding, refuse func()) error{
		"add": func(q *journalQueue, b *binding, _ func()) error {
			q.index(b)

			return q.e.addShare(b)
		},
		"add at a start": func(q *journalQueue, b *binding, _ func()) error {
			q.index(b)
			q.e.addShares(q, false, bindings{b.share.ID: b})

			return nil
		},
		"add that failed": func(q *journalQueue, b *binding, _ func()) error {
			q.e.d.Content = probeContent{
				probe: &probe{
					f: q.e.fence,
				},
			}

			return q.e.addShare(b)
		},
		"add a Drop overtook": func(q *journalQueue, b *binding, refuse func()) error {
			q.index(b)

			dropped := func(_ context.Context, source string, _ entity.ShardID, _ workqueue.Tenant) {
				if source == q.sources[removalWork].name {
					q.drop(b)
					refuse()
				}
			}
			q.e.work.tenant.Store(&dropped)

			return q.e.addShare(b)
		},
		"drop": func(q *journalQueue, b *binding, _ func()) error {
			q.drop(b)

			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			q, quiet, _, _ := newOwed(t)
			q.e.adds.ctx = t.Context()

			o := owing(quiet, always(itemDone))
			k := removalKeyOf(quiet, o.f)
			refuse := func() {
				q.removals.lists[k] = &removalList{
					b:           quiet,
					f:           o.f,
					obligations: []*obligation{o},
				}
				q.removals.refused[quiet.share.Shard] = map[workqueue.Key]bool{
					k: true,
				}
			}

			if name != "add a Drop overtook" {
				refuse()
			}

			q.claimed = true // no run takes the file before it is counted

			b := &binding{
				share: Share{
					ID:    entity.NewShareID(),
					Shard: 2,
				},
				gc: &groupCommit{queue: q},
			}
			// In the offload source already, whose Rebuild wants a journal.
			s := &queueShare{
				b: b,
			}
			s.sent[offloadWork] = q.retryTenant(offloadWork)
			q.shares[b.share.Shard] = s

			err := change(q, b, refuse)

			want := name == "add that failed"

			if errors.Is(err, errStoreDown) != want || err != nil != want {
				t.Fatalf("the change answers %v, want the store's failure %v", err, want)
			}

			if n := queued(q, quiet); n != 1 {
				t.Errorf("%d files queued after the change, want the refused one", n)
			}
		})
	}
}

// A run past its ten seconds starts no more of its file's obligations: the
// rest runs next time, with no failure counted. The first always starts, or a
// slow one would keep a file from ever moving.
func TestARunPastItsTimeLeavesTheRest(t *testing.T) {
	q, b, clock, _ := newOwed(t)
	f := entity.NewFileID()

	var ran []int

	all := make([]*obligation, 3)

	for i := range all {
		o := owing(b, func() answer {
			ran = append(ran, i)

			clock.Advance(removalRunTime / 2)

			return itemDone
		})
		o.f, o.version = f, entity.VersionOf(uint64(i+1))
		all[i] = o
	}

	k := removalKeyOf(b, f)
	q.removals.lists[k] = &removalList{b: b, f: f, obligations: slices.Clone(all)}

	out := q.removals.run(t.Context(), k)
	if out != workqueue.Done || !slices.Equal(ran, []int{0, 1}) {
		t.Fatalf("the first run answers %v after obligations %v, want Done after the first two",
			out, ran)
	}

	if n := queued(q, b); n != 1 {
		t.Errorf("%d files queued, want the one with work left", n)
	}

	if all[2].fails != 0 {
		t.Errorf("the obligation left counts %d failures, want none", all[2].fails)
	}

	q.removals.run(t.Context(), k)

	if !slices.Equal(ran, []int{0, 1, 2}) {
		t.Errorf("after the next run obligations %v ran, want all three once", ran)
	}
}

// An obligation to be tried again whose run takes all the time a run may start
// work in has the file wait its backoff, with work left behind it or not: one
// that failed is counted, and stalls at its fifth failure in a row. What was
// left is not counted.
func TestASlowRetryIsNoProgressForTheWorkItLeaves(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answer  answer
		stalled bool
	}{
		{
			name:    "failed",
			answer:  itemRetry,
			stalled: true,
		},
		{
			name:   "uncounted",
			answer: itemRetryUncounted,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, b, clock, _ := newOwed(t)
			f := entity.NewFileID()

			slow := owing(b, func() answer {
				clock.Advance(removalRunTime)

				return tc.answer
			})
			slow.f, slow.version, slow.kind = f, entity.VersionOf(1), entity.RemoveClone
			q.addObligation(slow)

			rest := owing(b, always(itemRetry))
			rest.f = f
			q.addObligation(rest)

			for i := range stallAfter {
				out := q.removals.run(t.Context(), removalKeyOf(b, f))
				if out != workqueue.Retry {
					t.Errorf("run %d answers %v, want Retry", i+1, out)
				}
			}

			if slow.stalled != tc.stalled {
				t.Errorf("the slow one is stalled: %v, want %v", slow.stalled, tc.stalled)
			}

			if rest.fails != 0 {
				t.Errorf("the one left counts %d failures, want none", rest.fails)
			}
		})
	}
}

// A file's obligations run by their removals' versions, whatever order they
// were listed in, and those with none come last.
func TestObligationsRunByRemovalVersion(t *testing.T) {
	q, b, _, _ := newOwed(t)
	f := entity.NewFileID()

	var ran []uint64

	for _, v := range []uint64{0, 3, 1, 2} {
		o := owing(b, func() answer {
			ran = append(ran, v)

			return itemDone
		})
		o.f = f

		if v > 0 {
			o.version = entity.VersionOf(v)
		}

		q.addObligation(o)
	}

	q.removals.run(t.Context(), removalKeyOf(b, f))

	if want := []uint64{1, 2, 3, 0}; !slices.Equal(ran, want) {
		t.Errorf("the obligations ran in the order %v, want %v", ran, want)
	}
}

// A stop whose bound ends between two obligations' ends reports work left, and
// the next stop ends the others: each ends once.
func TestAStopCutBetweenTwoEndsLeavesTheRestToTheNext(t *testing.T) {
	q, b, _, _ := newOwed(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ends := make([]int, 3)

	for i := range ends {
		o := owing(b, always(itemRetry))
		o.end = func() {
			ends[i]++

			cancel()
		}
		q.addObligation(o)
	}

	total := func() (n int) {
		for _, e := range ends {
			n += e
		}

		return n
	}

	if what := q.stop(q.e.newBound(ctx)); what != whatWorkQueue {
		t.Errorf("the stop whose bound ended after the first names %q held, want %q", what, whatWorkQueue)
	}

	if n := total(); n != 1 {
		t.Fatalf("%d obligations ended within the first stop, want 1", n)
	}

	if what := q.stop(q.e.newBound(context.Background())); what != "" {
		t.Errorf("the second stop names %q still held, want nothing", what)
	}

	if want := []int{1, 1, 1}; !slices.Equal(ends, want) {
		t.Errorf("the obligations ended %v times, want %v", ends, want)
	}
}

// A release gives its room back before the file's guard is free, or the
// removal waiting for the guard would find no room and be refused.
func TestAReleaseGivesItsRoomBackBeforeItsGuard(t *testing.T) {
	q, b, _, _ := newOwed(t)
	freed := make(chan struct{})
	r := &removal{
		b: b,
		f: entity.NewFileID(),
		free: func() {
			close(freed)
		},
	}

	fe := q.e.files.lockFor(r.f)
	fe.guardDone = make(chan struct{})

	released := make(chan struct{})

	go func() {
		defer close(released)

		q.e.release(r, false)
	}()

	// The entry's lock, held here, keeps the guard: ten seconds are a backstop.
	select {
	case <-freed:
	case <-time.After(10 * time.Second):
		t.Error("the room is not given back while the guard is held")
	}

	q.e.files.unlock(r.f, fe)
	inTime(t, "the release", func() {
		<-released
	})
}

// A release that ends after its share's Drop leaves the file's writes to the
// Drop: noted for the group commit, they would be committed to a share that is
// gone.
func TestAReleaseAfterTheDropNotesNothing(t *testing.T) {
	q, b, clock, _ := newOwed(t)
	b.gc = &groupCommit{
		e:     q.e,
		queue: q,
		due:   map[entity.FileID]*dueFile{},
	}
	f := entity.NewFileID()

	fe := q.e.files.lockFor(f)
	fe.guardDone = make(chan struct{})
	fe.ops = append(fe.ops, pendingOp{
		at: clock.Now(),
	})
	q.e.files.unlock(f, fe)

	q.dropRemovals(b)
	q.e.release(&removal{
		b: b,
		f: f,
	}, false)

	if len(b.gc.due) != 0 {
		t.Error("the dropped share's file is noted for the group commit")
	}
}
