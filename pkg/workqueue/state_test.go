package workqueue_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/prof"
	"github.com/cubbit/dittofs/pkg/health/monitor"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// guard bounds a wait for something the code under test must deliver. It is
// real time, but it fires only on a bug, so it is no wait on the passing path.
const guard = 30 * time.Second

var (
	epoch   = time.Unix(0, 0)
	tenantA = workqueue.TenantID{15: 1}
	tenantB = workqueue.TenantID{15: 2}
)

func key(t workqueue.TenantID, id byte) workqueue.Key {
	return workqueue.Key{Tenant: t, ID: [16]byte{15: id}}
}

func validTenant() workqueue.Tenant {
	return workqueue.Tenant{Weight: 1, BackoffMin: time.Second, BackoffMax: time.Minute}
}

// within returns what ch delivers, failing the test if nothing comes within the
// guard.
func within[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()

	select {
	case v := <-ch:
		return v
	case <-time.After(guard):
		t.Fatalf("no %s within %v", what, guard)

		var zero T

		return zero
	}
}

// rig is one scheduler over a workload, with one source and tenant A added,
// not started.
type rig struct {
	t      *testing.T
	clk    *sim.TestClock
	s      *workqueue.Scheduler
	w      *workload
	src    workqueue.SourceID
	passes *workqueue.PassWatch
}

func newRig(t *testing.T, w *workload, batchSize int) *rig {
	t.Helper()

	clk := sim.NewTestClock(epoch)
	loop := monitor.NewWatchdog(clk).Loop("workqueue")
	t.Cleanup(loop.Close)

	s := workqueue.New(clk, loop)

	t.Cleanup(func() { stopWithin(t, s, context.Background()) })

	r := &rig{t: t, clk: clk, s: s, w: w, passes: workqueue.WatchPasses(s)}

	l := validLimits()
	l.Batch = batchSize
	l.Total = 1024 // room for every post of these tests, which are not about it
	r.src = s.Register(w, l)
	r.addTenant(tenantA)

	return r
}

func (r *rig) addTenant(id workqueue.TenantID) {
	r.t.Helper()

	if err := r.s.SetTenant(context.Background(), r.src, id, validTenant()); err != nil {
		r.t.Fatalf("SetTenant(%v) = %v, want nil", id, err)
	}
}

// post posts k due at epoch plus nb, or now for a zero nb.
func (r *rig) post(k workqueue.Key, nb time.Duration) {
	r.t.Helper()

	if !r.s.Post(r.src, itemAt(k, nb)) {
		r.t.Fatalf("Post(%v) = false, want true", k)
	}
}

func (r *rig) pass() {
	r.t.Helper()
	within(r.t, r.passes.Next(), "dispatcher pass")
}

func (r *rig) batch() *batch {
	r.t.Helper()

	return within(r.t, r.w.batches, "batch")
}

func (r *rig) stats(id workqueue.TenantID) workqueue.Stats {
	r.t.Helper()

	st, ok := r.s.Stats(r.src)[id]
	if !ok {
		r.t.Fatalf("Stats has no tenant %v", id)
	}

	return st
}

// waitRuns passes until no run of tenant A is in flight, failing the test if
// one is still counted after the guard.
func (r *rig) waitRuns() {
	r.t.Helper()

	deadline := time.Now().Add(guard)

	for st := r.stats(tenantA); st.Runs != 0; st = r.stats(tenantA) {
		if time.Now().After(deadline) {
			r.t.Fatalf("Runs = %d %v after the test let them return, want 0", st.Runs, guard)
		}

		r.pass()
	}
}

func stopWithin(t *testing.T, s *workqueue.Scheduler, ctx context.Context) {
	t.Helper()

	errc := make(chan error, 1)

	go func() { errc <- s.Stop(ctx) }()

	if err := within(t, errc, "Stop return"); err != nil {
		t.Errorf("Stop = %v, want nil", err)
	}
}

// Each row of §6.1.1's state table for absent, pending and running.
func TestStateTable(t *testing.T) {
	prof.Watch(t, prof.Options{})

	k := key(tenantA, 1)

	t.Run("absent, post: pending", func(t *testing.T) {
		r := newRig(t, newWorkload(), 1)
		r.post(k, 0)

		if st := r.stats(tenantA); st.Pending != 1 || st.Running != 0 {
			t.Errorf("Pending, Running = %d, %d, want 1, 0", st.Pending, st.Running)
		}
	})

	for _, c := range []struct {
		name         string
		first, again time.Duration
	}{
		{"pending, later then earlier post: the earlier wins", 5 * time.Second, 2 * time.Second},
		{"pending, earlier then later post: the earlier stays", 2 * time.Second, 5 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, newWorkload(), 2)
			r.post(k, c.first)
			r.post(k, c.again)

			if st := r.stats(tenantA); st.Pending != 1 {
				t.Errorf("Pending = %d, want 1", st.Pending)
			}

			r.s.Start()
			r.pass()
			r.clk.Advance(2 * time.Second)
			r.pass()

			if st := r.stats(tenantA); st.Running != 1 {
				t.Fatalf("at the earlier NotBefore Running = %d, want 1", st.Running)
			}

			b := r.batch()
			if got, want := b.notBefores(), []time.Duration{2 * time.Second}; !slices.Equal(
				got,
				want,
			) {
				t.Errorf("batch NotBefores = %v, want %v", got, want)
			}

			b.finish()
		})
	}

	t.Run("running, post: redo, pending again at Done", func(t *testing.T) {
		r := newRig(t, newWorkload(), 1)
		r.post(k, 0)
		r.s.Start()

		b := r.batch()
		r.post(k, 0)
		r.pass()

		if st := r.stats(tenantA); st.Running != 1 || st.Pending != 0 || st.Runs != 1 {
			t.Errorf(
				"Running, Pending, Runs = %d, %d, %d, want 1, 0, 1",
				st.Running,
				st.Pending,
				st.Runs,
			)
		}

		b.finish()

		if st := r.stats(tenantA); st.Pending+st.Running != 1 {
			t.Errorf("entries after Done with redo = %d, want 1", st.Pending+st.Running)
		}

		r.batch().finish()
	})

	t.Run("running, Done without redo: absent", func(t *testing.T) {
		r := newRig(t, newWorkload(), 1)
		r.post(k, 0)
		r.s.Start()
		r.batch().finish()
		r.waitRuns()

		if st := r.stats(tenantA); st.Pending != 0 || st.Running != 0 {
			t.Errorf("Pending, Running = %d, %d, want 0, 0", st.Pending, st.Running)
		}
	})
}

// A key is never in two runs at once, while many goroutines post it.
func TestOneRunPerKey(t *testing.T) {
	prof.Watch(t, prof.Options{})

	const (
		keys    = 8
		posters = 16
		rounds  = 20
	)

	r := newRig(t, newWorkload(), 3)
	r.s.Start()

	stop := make(chan struct{})

	var completers sync.WaitGroup

	completers.Go(func() {
		for {
			select {
			case b := <-r.w.batches:
				completers.Go(b.finish)
			case <-stop:
				return
			}
		}
	})

	var wg sync.WaitGroup

	for range posters {
		wg.Go(func() {
			for range rounds {
				for id := range byte(keys) {
					r.s.Post(r.src, workqueue.Item{Key: key(tenantA, id)})
				}
			}
		})
	}

	wg.Wait()

	deadline := time.Now().Add(guard)

	for st := r.stats(tenantA); st.Pending+st.Running+st.Runs != 0; st = r.stats(tenantA) {
		if time.Now().After(deadline) {
			t.Fatalf("Pending, Running, Runs = %d, %d, %d %v after the last post, want 0, 0, 0",
				st.Pending, st.Running, st.Runs, guard)
		}

		r.pass()
	}

	close(stop)
	completers.Wait()

	if n := r.w.overlaps(); n != 0 {
		t.Errorf("a key entered a run while in another %d times, want 0", n)
	}
}

// A batch holds at most Batch items of one tenant, oldest due first, none
// before its not-before.
func TestBatchShape(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 3)
	r.addTenant(tenantB)

	for i := range byte(5) {
		r.post(key(tenantA, i), time.Duration(i+1)*time.Second)
	}

	r.post(key(tenantB, 6), 6*time.Second)
	r.post(key(tenantA, 20), 20*time.Second)
	r.clk.Advance(6 * time.Second)
	r.s.Start()
	r.pass()

	if a, b := r.stats(tenantA), r.stats(tenantB); a.Running != 5 || b.Running != 1 {
		t.Fatalf("after the first pass Running A, B = %d, %d, want 5, 1", a.Running, b.Running)
	}

	got := map[workqueue.TenantID][][]time.Duration{}

	var batches []*batch

	for range 3 {
		b := r.batch()
		batches = append(batches, b)
		got[b.items[0].Key.Tenant] = append(got[b.items[0].Key.Tenant], b.notBefores())

		for _, it := range b.items {
			if it.Key.Tenant != b.items[0].Key.Tenant {
				t.Errorf("batch %v mixes tenants", b.items)
			}
		}
	}

	r.pass()

	if st := r.stats(tenantA); st.Pending != 1 {
		t.Errorf("tenant A Pending = %d, want 1 (its +20s item)", st.Pending)
	}

	wantA := [][]time.Duration{
		{1 * time.Second, 2 * time.Second, 3 * time.Second},
		{4 * time.Second, 5 * time.Second},
	}

	slices.SortFunc(got[tenantA], func(a, b []time.Duration) int { return int(a[0] - b[0]) })

	if !slices.EqualFunc(got[tenantA], wantA, slices.Equal) {
		t.Errorf("tenant A batches = %v, want %v", got[tenantA], wantA)
	}

	if wantB := [][]time.Duration{{6 * time.Second}}; !slices.EqualFunc(
		got[tenantB],
		wantB,
		slices.Equal,
	) {
		t.Errorf("tenant B batches = %v, want %v", got[tenantB], wantB)
	}

	for _, b := range batches {
		b.finish()
	}
}

// A second post that pulls a pending key's due time earlier moves it ahead in
// the batch: oldest due first holds after a merge too.
func TestMergePullsKeyAhead(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 3)
	a, b, c := key(tenantA, 1), key(tenantA, 2), key(tenantA, 3)

	r.post(a, 10*time.Second)
	r.post(b, 20*time.Second)
	r.post(c, 15*time.Second)
	r.post(b, 5*time.Second)
	r.clk.Advance(20 * time.Second)
	r.s.Start()

	got := r.batch()
	if keys := []workqueue.Key{got.items[0].Key, got.items[1].Key, got.items[2].Key}; !slices.Equal(
		keys,
		[]workqueue.Key{b, a, c},
	) {
		t.Errorf("batch keys = %v, want [%v %v %v]", keys, b, a, c)
	}

	got.finish()
}

// done moves its item's key at once: a slow item holds back no other.
func TestDoneMovesKeyAtOnce(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 3)

	for i := range byte(3) {
		r.post(key(tenantA, i), 0)
	}

	r.s.Start()

	slow := r.batch()

	// Entries due at one time leave in the order they were posted.
	for i, it := range slow.items {
		if want := key(tenantA, byte(i)); it.Key != want {
			t.Fatalf("batch item %d = %v, want %v", i, it.Key, want)
		}
	}

	slow.done(1, workqueue.Result{Outcome: workqueue.Done})
	slow.done(2, workqueue.Result{Outcome: workqueue.Done})

	if st := r.stats(tenantA); st.Running != 1 || st.Pending != 0 {
		t.Fatalf(
			"after done(1), done(2) Running, Pending = %d, %d, want 1, 0",
			st.Running,
			st.Pending,
		)
	}

	r.post(key(tenantA, 1), 0)
	r.post(key(tenantA, 2), 0)

	// The two posts may land in one pass or in two: read batches until both
	// keys are back, while item 0 still holds its run.
	seen := map[workqueue.Key]bool{}

	var again []*batch

	for len(seen) < 2 {
		b := r.batch()
		again = append(again, b)

		for _, it := range b.items {
			seen[it.Key] = true
		}
	}

	if !seen[key(tenantA, 1)] || !seen[key(tenantA, 2)] {
		t.Errorf("dispatched again %v, want keys 1 and 2", seen)
	}

	if st := r.stats(tenantA); st.Running != 3 {
		t.Errorf("Running = %d, want 3 (item 0 held, items 1 and 2 dispatched again)", st.Running)
	}

	for _, b := range again {
		b.finish()
	}

	slow.done(0, workqueue.Result{Outcome: workqueue.Done})
	close(slow.release)
}

// A Post wakes an idle dispatcher by itself.
func TestPostWakesDispatcher(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.s.Start()
	r.pass()

	// No pass is asked for after the post: only its own wake can dispatch it.
	r.post(key(tenantA, 1), 0)
	r.batch().finish()
}

// A done that leaves its key pending wakes the dispatcher by itself, while the
// rest of the batch still runs.
func TestDoneWakesDispatcher(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 2)
	r.post(key(tenantA, 1), 0)
	r.post(key(tenantA, 2), 0)
	r.s.Start()

	b := r.batch()
	r.post(key(tenantA, 2), 0)
	r.pass()

	// No pass is asked for after the done: only its own wake can dispatch the
	// key its redo mark made pending.
	b.done(1, workqueue.Result{Outcome: workqueue.Done})

	again := r.batch()
	if len(again.items) != 1 || again.items[0].Key != key(tenantA, 2) {
		t.Errorf("batch after done = %v, want key 2 alone", again.items)
	}

	again.finish()
	b.done(0, workqueue.Result{Outcome: workqueue.Done})
	close(b.release)
}

// Changing a live tenant keeps its queue and runs no Rebuild.
func TestSetTenantChangeKeepsQueue(t *testing.T) {
	prof.Watch(t, prof.Options{})

	w := newWorkload()
	rebuilds := 0
	w.rebuild = func(context.Context, workqueue.TenantID, func(workqueue.Item)) error {
		rebuilds++

		return nil
	}

	r := newRig(t, w, 1)
	r.post(key(tenantA, 1), 0)

	c := validTenant()
	c.Weight = 2

	if err := r.s.SetTenant(context.Background(), r.src, tenantA, c); err != nil {
		t.Fatalf("SetTenant change = %v, want nil", err)
	}

	if st := r.stats(tenantA); st.Pending != 1 || rebuilds != 1 {
		t.Errorf("after the change Pending, Rebuilds = %d, %d, want 1, 1", st.Pending, rebuilds)
	}
}

// A done the batch cannot take panics naming the misuse.
func TestDoneMisusePanics(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 3)

	for i := range byte(3) {
		r.post(key(tenantA, i), 0)
	}

	r.s.Start()

	b := r.batch()
	ok := workqueue.Result{Outcome: workqueue.Done}

	if got := panicOf(func() { b.done(3, ok) }); !strings.Contains(
		got,
		"index 3 outside a batch of 3",
	) {
		t.Errorf("done(3) panic = %q, want one naming index 3 outside a batch of 3", got)
	}

	b.done(0, ok)

	if got := panicOf(func() { b.done(0, ok) }); !strings.Contains(got, "done twice for item 0") {
		t.Errorf("second done(0) panic = %q, want one naming done twice for item 0", got)
	}

	close(b.release)
	r.waitRuns()

	if got := panicOf(func() { b.done(1, ok) }); !strings.Contains(
		got,
		"done after its Run returned",
	) {
		t.Errorf(
			"done(1) after Run returned panic = %q, want one naming done after its Run returned",
			got,
		)
	}
}

// A new tenant's posts while its Rebuild runs are staged, merging repeated keys.
func TestRebuildStagesAndMerges(t *testing.T) {
	prof.Watch(t, prof.Options{})

	w := newWorkload()
	r := newRig(t, w, 2)
	k := key(tenantB, 1)
	started, hold := make(chan struct{}), make(chan struct{})
	w.rebuild = func(context.Context, workqueue.TenantID, func(workqueue.Item)) error {
		close(started)
		<-hold

		return nil
	}

	errc := make(chan error, 1)

	go func() { errc <- r.s.SetTenant(context.Background(), r.src, tenantB, validTenant()) }()

	within(t, started, "Rebuild start")
	r.post(k, 0)
	r.post(k, 0)
	close(hold)

	if err := within(t, errc, "SetTenant return"); err != nil {
		t.Fatalf("SetTenant = %v, want nil", err)
	}

	if st := r.stats(tenantB); st.Pending != 1 {
		t.Errorf("tenant B Pending = %d, want 1", st.Pending)
	}

	r.s.Start()

	b := r.batch()
	if len(b.items) != 1 || b.items[0].Key != k {
		t.Errorf("batch = %v, want one item of key %v", b.items, k)
	}

	b.finish()
}

// A started scheduler neither shows nor dispatches a tenant whose Rebuild
// still runs: its staged entries take effect only when Rebuild returns nil.
func TestRebuildHidesStagedTenant(t *testing.T) {
	prof.Watch(t, prof.Options{})

	w := newWorkload()
	r := newRig(t, w, 1)
	k := key(tenantB, 1)
	started, hold := make(chan struct{}), make(chan struct{})
	w.rebuild = func(context.Context, workqueue.TenantID, func(workqueue.Item)) error {
		close(started)
		<-hold

		return nil
	}

	r.s.Start()

	errc := make(chan error, 1)

	go func() { errc <- r.s.SetTenant(context.Background(), r.src, tenantB, validTenant()) }()

	within(t, started, "Rebuild start")
	r.post(k, 0)
	r.pass()

	if st, ok := r.s.Stats(r.src)[tenantB]; ok {
		t.Errorf("during Rebuild tenant B in Stats with %+v, want absent", st)
	}

	close(hold)

	if err := within(t, errc, "SetTenant return"); err != nil {
		t.Fatalf("SetTenant = %v, want nil", err)
	}

	b := r.batch()
	if len(b.items) != 1 || b.items[0].Key != k {
		t.Errorf("batch = %v, want one item of key %v", b.items, k)
	}

	b.finish()
}

// A second SetTenant for a tenant whose Rebuild still runs is refused and runs
// no second Rebuild.
func TestSetTenantDuringRebuildRefused(t *testing.T) {
	prof.Watch(t, prof.Options{})

	w := newWorkload()
	r := newRig(t, w, 1)
	started, hold := make(chan struct{}, 2), make(chan struct{})
	w.rebuild = func(context.Context, workqueue.TenantID, func(workqueue.Item)) error {
		started <- struct{}{}
		<-hold

		return nil
	}

	errc := make(chan error, 2)

	go func() { errc <- r.s.SetTenant(context.Background(), r.src, tenantB, validTenant()) }()

	within(t, started, "Rebuild start")

	go func() { errc <- r.s.SetTenant(context.Background(), r.src, tenantB, validTenant()) }()

	if err := within(t, errc, "second SetTenant return"); err == nil {
		t.Error("second SetTenant = nil, want an error while the Rebuild runs")
	}

	close(hold)

	if err := within(t, errc, "first SetTenant return"); err != nil {
		t.Errorf("first SetTenant = %v, want nil", err)
	}

	if len(started) != 0 {
		t.Error("a second Rebuild started, want one")
	}
}

// A Rebuild error leaves the tenant absent, so a second SetTenant rebuilds.
func TestRebuildErrorLeavesTenantAbsent(t *testing.T) {
	prof.Watch(t, prof.Options{})

	w := newWorkload()
	r := newRig(t, w, 1)
	k := key(tenantB, 1)
	errBroken := errors.New("records unreadable")
	fail := true
	w.rebuild = func(_ context.Context, _ workqueue.TenantID, post func(workqueue.Item)) error {
		post(workqueue.Item{Key: k})

		if fail {
			return errBroken
		}

		return nil
	}

	if err := r.s.SetTenant(context.Background(), r.src, tenantB, validTenant()); !errors.Is(
		err,
		errBroken,
	) {
		t.Fatalf("SetTenant = %v, want %v", err, errBroken)
	}

	if r.s.Post(r.src, workqueue.Item{Key: k}) {
		t.Errorf("Post to the failed tenant = true, want false")
	}

	if _, ok := r.s.Stats(r.src)[tenantB]; ok {
		t.Errorf("Stats has the failed tenant, want it absent")
	}

	r.s.Start()
	r.pass()

	if st := r.stats(tenantA); st.Runs != 0 {
		t.Errorf("Runs = %d, want 0", st.Runs)
	}

	fail = false

	r.addTenant(tenantB)

	b := r.batch()
	if len(b.items) != 1 || b.items[0].Key != k {
		t.Errorf("batch after the second SetTenant = %v, want one item of key %v", b.items, k)
	}

	b.finish()
}

// Runs counts runs in flight, Running the entries in them, LastDone a run's
// return.
func TestStatsRunsAndRunning(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 3)

	for i := range byte(3) {
		r.post(key(tenantA, i), 0)
	}

	r.s.Start()

	b := r.batch()
	if st := r.stats(tenantA); st.Runs != 1 || st.Running != 3 {
		t.Errorf("Runs, Running = %d, %d, want 1, 3", st.Runs, st.Running)
	}

	r.clk.Advance(5 * time.Second)
	b.finish()
	r.waitRuns()

	st := r.stats(tenantA)
	if st.Running != 0 {
		t.Errorf("Running = %d, want 0", st.Running)
	}

	if want := epoch.Add(5 * time.Second); !st.LastDone.Equal(want) {
		t.Errorf("LastDone = %v, want %v", st.LastDone, want)
	}
}

// OldestPending is the age of the oldest entry due, not of one still waiting
// for its not-before.
func TestOldestPending(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.post(key(tenantA, 1), 0)
	r.post(key(tenantA, 2), 10*time.Second)
	r.clk.Advance(7 * time.Second)

	if st := r.stats(tenantA); st.OldestPending != 7*time.Second || st.Pending != 2 {
		t.Errorf("OldestPending, Pending = %v, %d, want 7s, 2", st.OldestPending, st.Pending)
	}

	future := newRig(t, newWorkload(), 1)
	future.post(key(tenantA, 1), 10*time.Second)
	future.clk.Advance(7 * time.Second)

	if st := future.stats(tenantA); st.OldestPending != 0 {
		t.Errorf("only a future entry: OldestPending = %v, want 0", st.OldestPending)
	}
}

// No entry is dispatched before its not-before.
func TestNotBefore(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.s.Start()
	r.post(key(tenantA, 1), 10*time.Second)
	r.pass()
	r.clk.Advance(9 * time.Second)
	r.pass()

	if st := r.stats(tenantA); st.Runs != 0 || st.Pending != 1 {
		t.Errorf("at +9s Runs, Pending = %d, %d, want 0, 1", st.Runs, st.Pending)
	}

	r.clk.Advance(time.Second)
	r.batch().finish()
}

// A NotBefore too far off to add to the clock's elapsed time stays pending
// instead of wrapping to a past due time.
func TestFarNotBeforeStaysPending(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.s.Start()
	r.clk.Advance(time.Second)

	far := workqueue.Item{
		Key:       key(tenantA, 1),
		NotBefore: time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	if !r.s.Post(r.src, far) {
		t.Fatal("Post = false, want true")
	}

	r.pass()

	if st := r.stats(tenantA); st.Runs != 0 || st.Pending != 1 {
		t.Errorf("Runs, Pending = %d, %d, want 0, 1", st.Runs, st.Pending)
	}
}

// The dispatcher's one wait is for the earliest not-before of every tenant:
// tenant A's key due at +1s is dispatched at +1s, though tenant B's is +10s.
func TestWaitForEarliestTenant(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.addTenant(tenantB)
	r.s.Start()
	// B first, so no pass ever arms a wait of +1s from A alone.
	r.post(key(tenantB, 1), 10*time.Second)
	r.post(key(tenantA, 1), time.Second)
	// The pass arms its wait before it ends; no later pass runs until a wait fires.
	r.pass()
	r.clk.Advance(time.Second)

	b := within(t, r.w.batches, "batch at +1s, the earliest not-before of the two tenants")
	if len(b.items) != 1 || b.items[0].Key != key(tenantA, 1) {
		t.Errorf("batch at +1s = %v, want tenant A's key %v", b.items, key(tenantA, 1))
	}

	b.finish()

	if st := r.stats(tenantB); st.Pending != 1 {
		t.Errorf("tenant B Pending at +1s = %d, want 1", st.Pending)
	}
}

// Nothing is dispatched before Start.
func TestDispatchBeginsAtStart(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.post(key(tenantA, 1), 0)
	r.pass()

	if st := r.stats(tenantA); st.Runs != 0 || st.Pending != 1 {
		t.Errorf("before Start Runs, Pending = %d, %d, want 0, 1", st.Runs, st.Pending)
	}

	r.s.Start()
	r.batch().finish()
}

// Post returns while every run is blocked and another tenant's Rebuild is held.
func TestPostNeverWaits(t *testing.T) {
	prof.Watch(t, prof.Options{})

	const posters = 64

	w := newWorkload()
	r := newRig(t, w, 1)
	r.post(key(tenantA, 0), 0)
	r.s.Start()

	blocked := r.batch()
	started, hold := make(chan struct{}), make(chan struct{})
	w.rebuild = func(context.Context, workqueue.TenantID, func(workqueue.Item)) error {
		close(started)
		<-hold

		return nil
	}

	errc := make(chan error, 1)

	go func() { errc <- r.s.SetTenant(context.Background(), r.src, tenantB, validTenant()) }()

	within(t, started, "Rebuild start")

	refused := make(chan workqueue.Key, posters)
	all := make(chan struct{})

	var wg sync.WaitGroup

	for i := range byte(posters) {
		wg.Go(func() {
			k := key(tenantB, i)
			if i%2 == 0 {
				k = key(tenantA, i+1)
			}

			if !r.s.Post(r.src, workqueue.Item{Key: k, NotBefore: epoch.Add(time.Hour)}) {
				refused <- k
			}
		})
	}

	go func() {
		wg.Wait()
		close(all)
	}()

	within(t, all, "return of every Post")
	close(refused)

	for k := range refused {
		t.Errorf("Post(%v) = false, want true", k)
	}

	close(hold)

	if err := within(t, errc, "SetTenant return"); err != nil {
		t.Errorf("SetTenant = %v, want nil", err)
	}

	blocked.finish()
}

// Post refuses what it cannot hold, with no entry made and no panic.
func TestPostRefuses(t *testing.T) {
	prof.Watch(t, prof.Options{})

	for _, c := range []struct {
		name string
		src  func(*rig) workqueue.SourceID
		key  workqueue.Key
		stop bool
	}{
		{
			"unknown source", func(r *rig) workqueue.SourceID { return r.src + 1 },
			key(tenantA, 1), false,
		},
		{"negative source", func(*rig) workqueue.SourceID { return -1 }, key(tenantA, 1), false},
		{
			"unknown tenant", func(r *rig) workqueue.SourceID { return r.src },
			key(tenantB, 1), false,
		},
		{"after Stop", func(r *rig) workqueue.SourceID { return r.src }, key(tenantA, 1), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, newWorkload(), 1)
			if c.stop {
				stopWithin(t, r.s, context.Background())
			}

			if got := panicOf(func() {
				if r.s.Post(c.src(r), workqueue.Item{Key: c.key}) {
					t.Errorf("Post = true, want false")
				}
			}); got != "" {
				t.Errorf("Post panicked: %s", got)
			}

			if st := r.stats(tenantA); st.Pending != 0 {
				t.Errorf("tenant A Pending = %d, want 0", st.Pending)
			}

			if n := len(r.s.Stats(r.src)); n != 1 {
				t.Errorf("Stats has %d tenants, want 1", n)
			}
		})
	}
}

// One instance whose run blocks holds up no other's dispatch.
func TestInstancesIndependent(t *testing.T) {
	prof.Watch(t, prof.Options{})

	one, two := newRig(t, newWorkload(), 1), newRig(t, newWorkload(), 1)
	one.post(key(tenantA, 1), 0)
	one.s.Start()

	blocked := one.batch()

	two.post(key(tenantA, 1), 0)
	two.s.Start()
	two.batch().finish()
	blocked.finish()
}

// Stop cancels every run and joins them.
func TestStopJoinsRuns(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.post(key(tenantA, 1), 0)
	r.post(key(tenantA, 2), 0)
	r.s.Start()

	runs := []*batch{r.batch(), r.batch()}
	stopWithin(t, r.s, context.Background())

	for _, b := range runs {
		if err := b.ctx.Err(); !errors.Is(err, context.Canceled) {
			t.Errorf("run ctx Err = %v, want %v", err, context.Canceled)
		}
	}

	if r.s.Post(r.src, workqueue.Item{Key: key(tenantA, 3)}) {
		t.Errorf("Post after Stop = true, want false")
	}
}

// endedCtx is a ctx the test ends, whose Err is then DeadlineExceeded.
type endedCtx struct {
	context.Context

	done chan struct{}
}

func (c endedCtx) Done() <-chan struct{} {
	return c.done
}

func (c endedCtx) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// Stop is bounded by its ctx when a run ignores its cancel.
func TestStopBoundedByCtx(t *testing.T) {
	prof.Watch(t, prof.Options{})

	w := newWorkload()
	w.ignoreCancel = true
	r := newRig(t, w, 1)
	r.post(key(tenantA, 1), 0)
	r.s.Start()

	stuck := r.batch()
	ctx := endedCtx{Context: context.Background(), done: make(chan struct{})}
	errc := make(chan error, 1)

	go func() { errc <- r.s.Stop(ctx) }()

	within(t, workqueue.Exited(r.s), "dispatcher exit")

	select {
	case err := <-errc:
		t.Fatalf("Stop returned %v with a run still in flight and its ctx live", err)
	case <-time.After(100 * time.Millisecond): // bounded wait is the assertion
	}

	close(ctx.done)

	if err := within(t, errc, "Stop return"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop = %v, want %v", err, context.DeadlineExceeded)
	}

	if r.s.Post(r.src, workqueue.Item{Key: key(tenantA, 2)}) {
		t.Errorf("Post after Stop = true, want false")
	}

	if st := r.stats(tenantA); st.Runs != 1 || st.Pending != 0 {
		t.Errorf("after Stop Runs, Pending = %d, %d, want 1, 0", st.Runs, st.Pending)
	}

	stuck.finish()
}

// An Err with Done changes nothing: the key leaves as for a Done without one.
func TestErrIgnored(t *testing.T) {
	prof.Watch(t, prof.Options{})

	r := newRig(t, newWorkload(), 1)
	r.post(key(tenantA, 1), 0)
	r.s.Start()

	b := r.batch()
	b.done(0, workqueue.Result{Outcome: workqueue.Done, Err: errors.New("put refused")})

	// done applies at once, so the key has left before the Run returns.
	if st := r.stats(tenantA); st.Pending != 0 || st.Running != 0 {
		t.Fatalf("Pending, Running = %d, %d, want 0, 0", st.Pending, st.Running)
	}

	close(b.release)
	r.waitRuns()
}
