package workqueue_test

import (
	"context"
	"errors"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cubbit/dittofs/internal/prof"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

var (
	tenantC = workqueue.TenantID{15: 3}
	tenantD = workqueue.TenantID{15: 4}
	tenantE = workqueue.TenantID{15: 5}
	tenants = []workqueue.TenantID{tenantA, tenantB, tenantC, tenantD}

	done = workqueue.Result{Outcome: workqueue.Done}
)

// lifecycle is a rig inside a synctest bubble whose source starts with no
// tenant, so a test chooses the total, the weights and what each Rebuild posts.
//
// Settled means every goroutine of the bubble is blocked, so what a test then
// reads is all that was going to happen: nothing dispatched and still waiting
// are exact, with no sleep and no pass hook that would hide a missing wake.
type lifecycle struct {
	*rig
	fresh   byte // keys taken from freshKey so far
	open    []*batch
	rebuild map[workqueue.TenantID]func(post func(workqueue.Item)) error

	mu      sync.Mutex
	rebuilt map[workqueue.TenantID]int
}

// bubble runs f in a synctest bubble, in a subtest named name.
func bubble(
	t *testing.T,
	name string,
	total, batchSize int,
	f func(t *testing.T, r *lifecycle),
) {
	t.Helper()

	t.Run(name, func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f(t, newLifecycle(t, total, batchSize))
		})
	})
}

func newLifecycle(t *testing.T, total, batchSize int) *lifecycle {
	t.Helper()

	w := newWorkload()
	r := &lifecycle{
		rig:     newRig(t, w, batchSize),
		rebuild: map[workqueue.TenantID]func(func(workqueue.Item)) error{},
		rebuilt: map[workqueue.TenantID]int{},
	}

	l := validLimits()
	l.Batch = batchSize
	l.Concurrency = 8
	l.Total = total
	r.src = r.s.Register(w, l)

	w.rebuild = func(_ context.Context, id workqueue.TenantID, post func(workqueue.Item)) error {
		r.mu.Lock()
		r.rebuilt[id]++
		f := r.rebuild[id]
		r.mu.Unlock()

		if f == nil {
			return nil
		}

		return f(post)
	}

	t.Cleanup(r.releaseAll)

	return r
}

// releaseAll lets every Run return, so a failed test still stops.
func (r *lifecycle) releaseAll() {
	for {
		synctest.Wait()

		for len(r.w.batches) > 0 {
			r.open = append(r.open, <-r.w.batches)
		}

		if len(r.open) == 0 {
			return
		}

		for _, b := range r.open {
			r.release(b)
		}

		r.open = nil
	}
}

// release lets b's Run return, once.
func (r *lifecycle) release(b *batch) {
	select {
	case <-b.release:
	default:
		close(b.release)
	}
}

// weigh is SetTenant with nothing but the weight chosen.
func (r *lifecycle) weigh(id workqueue.TenantID, weight int) error {
	c := validTenant()
	c.Weight = weight

	return r.s.SetTenant(context.Background(), r.src, id, c)
}

func (r *lifecycle) mustWeigh(id workqueue.TenantID, weight int) {
	r.t.Helper()

	if err := r.weigh(id, weight); err != nil {
		r.t.Fatalf("SetTenant(%v, weight %d) = %v, want nil", id, weight, err)
	}
}

// offer posts k due at epoch plus nb, or now for a zero nb.
func (r *lifecycle) offer(k workqueue.Key, nb time.Duration) bool {
	return r.s.Post(r.src, itemAt(k, nb))
}

func itemAt(k workqueue.Key, nb time.Duration) workqueue.Item {
	it := workqueue.Item{Key: k}
	if nb != 0 {
		it.NotBefore = epoch.Add(nb)
	}

	return it
}

// add posts n new keys to id, none due during the test, and returns how many
// were taken.
func (r *lifecycle) add(id workqueue.TenantID, n int) int {
	taken := 0

	for range n {
		r.fresh++

		k := key(id, r.fresh)
		k.ID[0] = 1 // apart from the keys a test names

		if r.offer(k, time.Hour) {
			taken++
		}
	}

	return taken
}

// wantRoom checks that id takes exactly n new keys more.
func (r *lifecycle) wantRoom(id workqueue.TenantID, n int) {
	r.t.Helper()

	if got := r.add(id, n+1); got != n {
		r.t.Errorf("tenant %d took %d new keys of %d, want %d", id[15], got, n+1, n)
	}
}

// want is the part of Stats these tests are about.
type want struct {
	pending, running, runs int
	dropped                uint64
}

func (r *lifecycle) wantStats(when string, id workqueue.TenantID, w want) {
	r.t.Helper()

	st := r.stats(id)
	got := want{
		pending: st.Pending,
		running: st.Running,
		runs:    st.Runs,
		dropped: st.Dropped,
	}

	if got != w {
		r.t.Errorf("%s: tenant %d has %+v, want %+v", when, id[15], got, w)
	}
}

func (r *lifecycle) wantAbsent(when string, id workqueue.TenantID) {
	r.t.Helper()

	if st, ok := r.s.Stats(r.src)[id]; ok {
		r.t.Errorf("%s: tenant %d in Stats with %+v, want absent", when, id[15], st)
	}
}

// next returns the batch already dispatched once everything settled.
func (r *lifecycle) next(when string) *batch {
	r.t.Helper()
	synctest.Wait()

	select {
	case b := <-r.w.batches:
		r.open = append(r.open, b)

		return b
	default:
		r.t.Fatalf("%s: no batch dispatched, want one", when)

		return nil
	}
}

// nextOf returns the batches of two tenants, dispatched in either order.
func (r *lifecycle) nextOf(first, second workqueue.TenantID) (*batch, *batch) {
	r.t.Helper()

	a, b := r.next("first tenant"), r.next("second tenant")
	if a.items[0].Key.Tenant != first {
		a, b = b, a
	}

	if a.items[0].Key.Tenant != first || b.items[0].Key.Tenant != second {
		r.t.Fatalf("batches of %v and %v, want one of each tenant", a.items, b.items)
	}

	return a, b
}

// none checks that nothing is dispatched once everything settled.
func (r *lifecycle) none(when string) {
	r.t.Helper()
	synctest.Wait()

	for len(r.w.batches) > 0 {
		b := <-r.w.batches
		r.open = append(r.open, b)
		r.t.Errorf("%s: batch %v dispatched, want none", when, ids(b))
	}
}

// advance moves the clock once the dispatcher armed its wait.
func (r *lifecycle) advance(d time.Duration) {
	synctest.Wait()
	r.clk.Advance(d)
	synctest.Wait()
}

func (r *lifecycle) cancel(id workqueue.TenantID) {
	r.s.CancelTenant(r.src, id)
}

// ids returns the last byte of each key of b, in order.
func ids(b *batch) []byte {
	var out []byte
	for _, it := range b.items {
		out = append(out, it.Key.ID[15])
	}

	slices.Sort(out)

	return out
}

func (r *lifecycle) wantItems(when string, b *batch, want ...byte) {
	r.t.Helper()

	if got := ids(b); !slices.Equal(got, want) {
		r.t.Errorf("%s: batch of keys %v, want %v", when, got, want)
	}
}

// rebuilding is a SetTenant whose Rebuild the test holds after its posts.
type rebuilding struct {
	r      *lifecycle
	hold   chan struct{}
	once   sync.Once
	answer chan error
}

// startRebuild adds id with a Rebuild that makes posts, then waits for the
// test and returns err.
func (r *lifecycle) startRebuild(
	id workqueue.TenantID,
	weight int,
	err error,
	posts func(post func(workqueue.Item)),
) *rebuilding {
	r.t.Helper()

	h := &rebuilding{
		r:      r,
		hold:   make(chan struct{}),
		answer: make(chan error, 1),
	}
	entered := make(chan struct{})

	r.mu.Lock()
	r.rebuild[id] = func(post func(workqueue.Item)) error {
		if posts != nil {
			posts(post)
		}

		close(entered)
		<-h.hold

		return err
	}
	r.mu.Unlock()

	r.t.Cleanup(h.letGo)

	go func() {
		h.answer <- r.weigh(id, weight)
	}()

	within(r.t, entered, "Rebuild's last post")

	r.mu.Lock()
	delete(r.rebuild, id)
	r.mu.Unlock()

	return h
}

func (h *rebuilding) letGo() {
	h.once.Do(func() {
		close(h.hold)
	})
}

// finish lets the Rebuild return and gives SetTenant's answer.
func (h *rebuilding) finish() error {
	h.r.t.Helper()
	h.letGo()

	return within(h.r.t, h.answer, "SetTenant return")
}

func (h *rebuilding) mustFinish() {
	h.r.t.Helper()

	if err := h.finish(); err != nil {
		h.r.t.Fatalf("SetTenant after its Rebuild = %v, want nil", err)
	}
}

// Each tenant's room is its weight's share of the total, rounded down and never
// below one entry, whatever the size of the weights.
func TestReservations(t *testing.T) {
	prof.Watch(t, prof.Options{})

	const huge = math.MaxInt/2 + 1 // four of it wrap an int to 0

	for _, c := range []struct {
		name    string
		total   int
		weights []int
		rooms   []int
	}{
		{"rounds down", 10, []int{1, 2}, []int{3, 6}},
		{"equal weights", 10, []int{1, 1, 1}, []int{3, 3, 3}},
		{"never below one", 4, []int{100, 1}, []int{3, 1}},
		{"uneven weights", 100, []int{3, 5, 7}, []int{20, 33, 46}},
		{"two huge weights", 10, []int{huge, huge}, []int{5, 5}},
		{"four huge weights", 10, []int{huge, huge, huge, huge}, []int{2, 2, 2, 2}},
	} {
		bubble(t, c.name, c.total, 1, func(_ *testing.T, r *lifecycle) {
			for i, w := range c.weights {
				r.mustWeigh(tenants[i], w)
			}

			for i, n := range c.rooms {
				r.wantRoom(tenants[i], n)
				r.wantStats("full", tenants[i], want{pending: n, dropped: 1})
			}
		})
	}

	bubble(t, "a weight below one is refused", 10, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)

		for _, id := range []workqueue.TenantID{tenantA, tenantB} {
			if err := r.weigh(id, 0); err == nil || !strings.Contains(err.Error(), "Weight") {
				t.Errorf("SetTenant(tenant %d, weight 0) = %v, want one naming Weight", id[15], err)
			}
		}

		r.wantAbsent("after the refusal", tenantB)
		r.wantRoom(tenantA, 10)
	})

	bubble(t, "an unknown source is refused", 10, 1, func(t *testing.T, r *lifecycle) {
		err := r.s.SetTenant(context.Background(), r.src+1, tenantA, validTenant())
		if err == nil || !strings.Contains(err.Error(), "no source 2") {
			t.Errorf("SetTenant of an unknown source = %v, want one naming source 2", err)
		}
	})
}

// A full tenant refuses new keys while the other's room stays empty and whole,
// and still merges posts for the keys it has.
func TestFullTenantBorrowsNothing(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "flood", 10, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		k := key(tenantA, 1)
		if !r.offer(k, time.Hour) {
			t.Error("first post = false, want true")
		}

		if got := r.add(tenantA, 49); got != 4 {
			t.Errorf("tenant 1 took %d of 49 more keys, want 4", got)
		}

		r.wantStats("flooded", tenantA, want{pending: 5, dropped: 45})

		if !r.offer(k, time.Minute) {
			t.Error("post for a key the full tenant has = false, want true")
		}

		r.wantStats("after the merge", tenantA, want{pending: 5, dropped: 45})

		if got := r.add(tenantB, 5); got != 5 {
			t.Errorf("tenant 2 took %d of 5 keys beside a full tenant, want 5", got)
		}

		r.wantStats("beside a full tenant", tenantB, want{pending: 5})
	})
}

// What a Rebuild stages is held to the reservation too.
func TestRebuildStagesOnlyTheReservation(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "flood", 4, 8, func(_ *testing.T, r *lifecycle) {
		h := r.startRebuild(tenantA, 1, nil, func(post func(workqueue.Item)) {
			post(itemAt(key(tenantA, 1), 0))
			post(itemAt(key(tenantA, 1), 0))

			for i := range byte(8) {
				post(itemAt(key(tenantA, 2+i), 0))
			}
		})

		r.wantAbsent("during the Rebuild", tenantA)
		h.mustFinish()
		r.wantStats("after the Rebuild", tenantA, want{pending: 4, dropped: 5})

		r.s.Start()
		r.wantItems("dispatched", r.next("staged entries"), 1, 2, 3, 4)
	})
}

// A SetTenant whose reservations would pass the total is refused before it
// changes anything, a tenant whose Rebuild still runs counted.
func TestSetTenantRefusesPastTotal(t *testing.T) {
	prof.Watch(t, prof.Options{})

	for _, c := range []struct {
		name    string
		total   int
		weights []int
		staged  int // how many of them, the last ones, are still rebuilding
		id      workqueue.TenantID
		weight  int
		rooms   []int
	}{
		{"one tenant too many", 4, []int{1, 1, 1, 1}, 0, tenantE, 1, []int{1, 1, 1, 1}},
		{"three still rebuilding", 4, []int{1, 1, 1, 1}, 3, tenantE, 1, []int{1}},
		{"uneven addition", 10, []int{100, 1}, 0, tenantC, 1, []int{9, 1}},
		{"uneven reweighting", 10, []int{1, 1, 1}, 0, tenantA, 100, []int{3, 3, 3}},
	} {
		bubble(t, c.name, c.total, 1, func(t *testing.T, r *lifecycle) {
			for i, w := range c.weights {
				if i < len(c.weights)-c.staged {
					r.mustWeigh(tenants[i], w)

					continue
				}

				defer r.startRebuild(tenants[i], w, nil, nil).mustFinish()
			}

			for i, n := range c.rooms {
				if got := r.add(tenants[i], n); got != n {
					t.Errorf("tenant %d took %d keys, want %d", i+1, got, n)
				}
			}

			before := r.rebuilt[c.id]

			err := r.weigh(c.id, c.weight)
			if err == nil || !strings.Contains(err.Error(), "source 1") ||
				!strings.Contains(err.Error(), "total of") {
				t.Errorf(
					"SetTenant past the total = %v, want one naming source 1 and its total",
					err,
				)
			}

			if got := r.rebuilt[c.id]; got != before {
				t.Errorf("Rebuilds of the refused tenant = %d, want %d", got, before)
			}

			for i, n := range c.rooms {
				r.wantStats("after the refusal", tenants[i], want{pending: n})
				r.wantRoom(tenants[i], 0)
			}
		})
	}

	bubble(t, "the refused weight is not kept", 10, 1, func(t *testing.T, r *lifecycle) {
		for _, id := range []workqueue.TenantID{tenantA, tenantB, tenantC} {
			r.mustWeigh(id, 1)
		}

		if err := r.weigh(tenantA, 100); err == nil {
			t.Error("SetTenant past the total = nil, want an error")
		}

		r.cancel(tenantC)
		r.wantRoom(tenantA, 5)
		r.wantRoom(tenantB, 5)
	})

	bubble(t, "the refused tenant fits later", 2, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		if err := r.weigh(tenantC, 1); err == nil {
			t.Error("SetTenant past the total = nil, want an error")
		}

		if r.offer(key(tenantC, 1), 0) {
			t.Error("post to the refused tenant = true, want false")
		}

		r.cancel(tenantB)
		r.mustWeigh(tenantC, 1)
		r.wantRoom(tenantC, 1)
	})
}

// A tenant that gives room up drops its excess at the SetTenant call, before
// the new tenant's Rebuild, so the source never has more than its total.
func TestAddingTenantsEvictsTheExcess(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "each filled before the next", 12, 1, func(t *testing.T, r *lifecycle) {
		for i, room := range []int{12, 6, 4, 3} {
			r.mustWeigh(tenants[i], 1)

			if got := r.add(tenants[i], room); got != room {
				t.Errorf("tenant %d took %d keys, want %d", i+1, got, room)
			}

			sum := 0
			for _, st := range r.s.Stats(r.src) {
				sum += st.Pending
			}

			if sum != 12 {
				t.Errorf("entries with %d tenants = %d, want 12", i+1, sum)
			}
		}

		for i, dropped := range []uint64{9, 3, 1, 0} {
			r.wantStats("four tenants", tenants[i], want{pending: 3, dropped: dropped})
		}
	})

	// B's Rebuild posts six, its room of the moment, and is held.
	six := func(post func(workqueue.Item)) {
		for i := range byte(6) {
			post(itemAt(key(tenantB, i), time.Hour))
		}
	}

	bubble(t, "a tenant added during a Rebuild", 12, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)

		if got := r.add(tenantA, 12); got != 12 {
			t.Errorf("tenant 1 alone took %d keys, want 12", got)
		}

		h := r.startRebuild(tenantB, 1, nil, six)
		r.wantStats("during B's Rebuild", tenantA, want{pending: 6, dropped: 6})

		r.mustWeigh(tenantC, 1)
		r.wantStats("with C", tenantA, want{pending: 4, dropped: 8})

		if got := r.add(tenantC, 4); got != 4 {
			t.Errorf("tenant 3 took %d keys, want 4", got)
		}

		h.mustFinish()
		r.wantStats("after its Rebuild", tenantB, want{pending: 4, dropped: 2})
	})

	bubble(t, "a tenant reweighted during a Rebuild", 12, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)

		if got := r.add(tenantA, 12); got != 12 {
			t.Errorf("tenant 1 alone took %d keys, want 12", got)
		}

		h := r.startRebuild(tenantB, 1, nil, six)
		r.mustWeigh(tenantA, 3)
		r.wantStats("reweighted", tenantA, want{pending: 6, dropped: 6})
		r.wantRoom(tenantA, 3)

		h.mustFinish()
		r.wantStats("after its Rebuild", tenantB, want{pending: 3, dropped: 3})
	})
}

// The excess dropped is what is due last, of a paused tenant as of any other.
func TestEvictionTakesTheLatestDue(t *testing.T) {
	prof.Watch(t, prof.Options{})

	for _, paused := range []bool{false, true} {
		name := "dispatching"
		if paused {
			name = "paused"
		}

		bubble(t, name, 12, 8, func(t *testing.T, r *lifecycle) {
			pause := func(p bool) {
				c := validTenant()
				c.Paused = p

				if err := r.s.SetTenant(context.Background(), r.src, tenantA, c); err != nil {
					t.Fatalf("SetTenant(Paused %v) = %v, want nil", p, err)
				}
			}

			r.mustWeigh(tenantA, 1)
			r.mustWeigh(tenantB, 1)

			for _, i := range []byte{4, 1, 6, 2, 5, 3} {
				r.post(key(tenantA, i), time.Duration(i)*time.Second)
			}

			pause(paused)
			r.mustWeigh(tenantB, 3)
			r.wantStats("room of 3", tenantA, want{pending: 3, dropped: 3})
			pause(false)

			r.clk.Advance(6 * time.Second)
			r.s.Start()
			r.wantItems("all due", r.next("kept entries"), 1, 2, 3)
		})
	}

	bubble(t, "due together, the newest post goes", 12, 8, func(_ *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		for _, i := range []byte{4, 1, 6, 2, 5, 3} {
			r.post(key(tenantA, i), time.Second)
		}

		r.mustWeigh(tenantB, 3)
		r.clk.Advance(time.Second)
		r.s.Start()
		r.wantItems("all due", r.next("kept entries"), 1, 4, 6)
	})
}

// An entry in a run is never dropped from under it: while its tenant is over
// its room, it leaves when its item reports, asked to run again or not.
func TestShrunkTenantKeepsItsRun(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "shrunk", 12, 6, func(_ *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		for i := range byte(6) {
			r.post(key(tenantA, i), 0)
		}

		r.s.Start()
		b := r.next("six entries")
		r.wantItems("six entries", b, 0, 1, 2, 3, 4, 5)

		r.post(key(tenantA, 0), 0)
		r.post(key(tenantA, 3), 0)
		r.mustWeigh(tenantB, 3)
		r.wantStats("room of 3", tenantA, want{running: 6, runs: 1})

		b.done(0, done)
		r.none("over the room")
		r.wantStats("0 done", tenantA, want{running: 5, runs: 1, dropped: 1})

		b.done(1, done)
		b.done(2, done)
		r.wantStats("1 and 2 done", tenantA, want{running: 3, runs: 1, dropped: 1})

		b.done(3, done)
		r.wantItems("3 done at its room", r.next("asked to run again"), 3)
		r.wantStats("3 done", tenantA, want{running: 3, runs: 2, dropped: 1})
	})

	bubble(t, "returned without a report", 12, 6, func(_ *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		for i := range byte(6) {
			r.post(key(tenantA, i), 0)
		}

		r.s.Start()
		b := r.next("six entries")
		r.post(key(tenantA, 0), 0)
		r.post(key(tenantA, 5), 0)
		r.mustWeigh(tenantB, 3)
		r.wantStats("room of 3", tenantA, want{running: 6, runs: 1})

		// Key 0 leaves over the room and is counted, key 5 at the room runs again.
		r.release(b)
		r.wantItems("returned", r.next("asked to run again"), 5)
		r.wantStats("returned", tenantA, want{running: 1, runs: 1, dropped: 1})
	})

	bubble(t, "runs and pending", 12, 2, func(_ *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)
		r.post(key(tenantA, 1), 0)
		r.post(key(tenantA, 2), 0)
		r.s.Start()
		r.next("two running")

		for i := range byte(4) {
			r.post(key(tenantA, 3+i), time.Hour)
		}

		r.mustWeigh(tenantB, 3)
		r.wantStats("room of 3", tenantA, want{pending: 1, running: 2, runs: 1, dropped: 3})
	})

	bubble(t, "more running than the room", 12, 4, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		for i := range byte(4) {
			r.post(key(tenantA, 1+i), 0)
		}

		r.s.Start()
		r.next("four running")
		r.post(key(tenantA, 5), time.Hour)
		r.post(key(tenantA, 6), time.Hour)
		r.mustWeigh(tenantB, 3)
		r.wantStats("room of 3", tenantA, want{running: 4, runs: 1, dropped: 2})

		if !r.offer(key(tenantA, 1), 0) {
			t.Error("post for a running key over the room = false, want true")
		}

		r.wantStats("after the post", tenantA, want{running: 4, runs: 1, dropped: 2})
	})
}

// After CancelTenant the tenant has no entry, its run's ctx has ended and its
// posts are refused; another tenant sees nothing of it.
func TestCancelTenant(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "cancel", 12, 1, func(t *testing.T, r *lifecycle) {
		a, b := r.cancelled()

		if err := a.ctx.Err(); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled tenant's run ctx = %v, want %v", err, context.Canceled)
		}

		if err := b.ctx.Err(); err != nil {
			t.Errorf("other tenant's run ctx = %v, want nil", err)
		}

		if r.offer(key(tenantA, 9), 0) {
			t.Error("post to the cancelled tenant = true, want false")
		}

		r.advance(10 * time.Second)
		r.none("10s after the cancel")
		r.wantAbsent("10s after the cancel", tenantA)

		r.cancel(tenantA)
		r.cancel(tenantC)
		r.s.CancelTenant(r.src+1, tenantB)
		r.s.CancelTenant(-1, tenantB)
		r.wantStats("after cancels of nothing", tenantB, want{running: 1, runs: 1})

		b.finish()
		r.none("the other tenant's key done")
		r.post(key(tenantB, 1), 0)
		r.wantItems("the other tenant's key again", r.next("the other tenant's key again"), 1)
	})
}

// cancelled gives A a run and entries due at 5 s and 8 s, gives B a run, then
// cancels A.
func (r *lifecycle) cancelled() (a, b *batch) {
	r.t.Helper()
	r.mustWeigh(tenantA, 1)
	r.mustWeigh(tenantB, 1)
	r.post(key(tenantA, 1), 0)
	r.post(key(tenantA, 2), 5*time.Second)
	r.post(key(tenantA, 3), 8*time.Second)
	r.post(key(tenantB, 1), 0)
	r.s.Start()

	a, b = r.nextOf(tenantA, tenantB)
	r.cancel(tenantA)

	return a, b
}

// SetTenant adds a cancelled tenant back as a new one: rebuilt, with a whole
// room and runs whose ctx has not ended.
func TestCancelledTenantAddedBack(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "add back", 12, 1, func(t *testing.T, r *lifecycle) {
		r.cancelled()
		synctest.Wait()

		r.rebuild[tenantA] = func(post func(workqueue.Item)) error {
			post(itemAt(key(tenantA, 7), 0))

			return nil
		}
		r.mustWeigh(tenantA, 1)

		if got := r.rebuilt[tenantA]; got != 2 {
			t.Errorf("Rebuilds = %d, want 2", got)
		}

		b := r.next("the Rebuild's key")
		r.wantItems("added back", b, 7)

		if err := b.ctx.Err(); err != nil {
			t.Errorf("new run's ctx = %v, want nil", err)
		}

		r.wantStats("added back", tenantA, want{running: 1, runs: 1})
		r.wantRoom(tenantA, 5)
		r.advance(10 * time.Second)
		r.none("past the old entries' times")
	})
}

// A cancel during the tenant's Rebuild wins over it, whatever it returns.
func TestCancelDuringRebuildWins(t *testing.T) {
	prof.Watch(t, prof.Options{})

	for _, c := range []struct {
		name string
		err  error
	}{
		{"Rebuild returns nil", nil},
		{"Rebuild returns an error", errors.New("records unreadable")},
	} {
		bubble(t, c.name, 12, 1, func(t *testing.T, r *lifecycle) {
			r.s.Start()

			h := r.startRebuild(tenantA, 1, c.err, func(post func(workqueue.Item)) {
				post(itemAt(key(tenantA, 1), 0))
			})
			r.cancel(tenantA)

			if r.offer(key(tenantA, 2), 0) {
				t.Error("post after the cancel = true, want false")
			}

			if err := r.weigh(tenantA, 1); err == nil {
				t.Error("SetTenant while the cancelled Rebuild runs = nil, want an error")
			}

			if err := h.finish(); !errors.Is(err, context.Canceled) {
				t.Errorf("cancelled SetTenant = %v, want %v", err, context.Canceled)
			}

			r.wantAbsent("after the cancel", tenantA)
			r.none("after the cancel")
			r.mustWeigh(tenantA, 1)
			r.wantStats("added back", tenantA, want{})
		})
	}
}

// blockRebuild adds A with a Rebuild that waits for its ctx to end, then
// returns err. It returns SetTenant's answer to come.
func (r *lifecycle) blockRebuild(ctx context.Context, err error) <-chan error {
	r.t.Helper()

	entered := make(chan struct{})
	r.w.rebuild = func(ctx context.Context, _ workqueue.TenantID, post func(workqueue.Item)) error {
		post(itemAt(key(tenantA, 1), 0))
		close(entered)
		<-ctx.Done()

		return err
	}

	answer := make(chan error, 1)

	go func() {
		answer <- r.s.SetTenant(ctx, r.src, tenantA, validTenant())
	}()

	within(r.t, entered, "Rebuild's post")

	return answer
}

// A Rebuild's ctx ends on a cancel of its tenant, on Stop and with the caller's
// ctx. The first two answer context.Canceled whatever Rebuild returned.
func TestRebuildCtxEnds(t *testing.T) {
	prof.Watch(t, prof.Options{})

	stop := func(r *lifecycle, _ context.CancelFunc) {
		stopWithin(r.t, r.s, context.Background())
	}
	cancelTenant := func(r *lifecycle, _ context.CancelFunc) {
		r.cancel(tenantA)
	}
	endCaller := func(_ *lifecycle, end context.CancelFunc) {
		end()
	}

	for _, c := range []struct {
		name  string
		end   func(r *lifecycle, end context.CancelFunc)
		err   error // Rebuild's
		want  error
		again error // the next SetTenant's
	}{
		{"cancel, Rebuild returns nil", cancelTenant, nil, context.Canceled, nil},
		{"cancel, Rebuild fails", cancelTenant, io.ErrUnexpectedEOF, context.Canceled, nil},
		{"Stop, Rebuild returns nil", stop, nil, context.Canceled, context.Canceled},
		{"Stop, Rebuild fails", stop, io.ErrUnexpectedEOF, context.Canceled, context.Canceled},
		{"the caller's, Rebuild fails", endCaller, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF, nil},
	} {
		bubble(t, c.name, 12, 1, func(t *testing.T, r *lifecycle) {
			ctx, end := context.WithCancel(context.Background())
			defer end()

			r.s.Start()
			answer := r.blockRebuild(ctx, c.err)
			r.wantAnswer("Rebuild going", r.waitTenant(context.Background()), nil)
			synctest.Wait()

			select {
			case err := <-answer:
				t.Fatalf("SetTenant = %v before its ctx ended, want it still waiting", err)
			default:
			}

			c.end(r, end)

			if err := within(t, answer, "SetTenant return"); !errors.Is(err, c.want) {
				t.Errorf("SetTenant = %v, want %v", err, c.want)
			}

			r.wantAbsent("Rebuild over", tenantA)

			r.w.rebuild = nil
			if err := r.weigh(tenantA, 1); !errors.Is(err, c.again) {
				t.Errorf("next SetTenant = %v, want %v", err, c.again)
			}

			if c.again != nil {
				r.wantAbsent("after Stop", tenantA)
			}

			r.none("the first Rebuild's post")
		})
	}

	bubble(t, "a tenant added", 12, 1, func(t *testing.T, r *lifecycle) {
		var rebuild context.Context

		r.w.rebuild = func(
			ctx context.Context, _ workqueue.TenantID, post func(workqueue.Item),
		) error {
			rebuild = ctx

			post(itemAt(key(tenantA, 1), 0))

			return ctx.Err()
		}

		ctx, end := context.WithCancel(context.Background())
		defer end()

		if err := r.s.SetTenant(ctx, r.src, tenantA, validTenant()); err != nil {
			t.Fatalf("SetTenant = %v, want nil", err)
		}

		if rebuild.Err() == nil {
			t.Error("Rebuild's ctx is open after SetTenant returned, want it released")
		}

		end()
		r.s.Start()

		if err := r.next("the Rebuild's key").ctx.Err(); err != nil {
			t.Errorf("run's ctx = %v, want nil", err)
		}
	})
}

// heldRun puts key 1 of A in a Run that ignores its cancel, then cancels A.
func (r *lifecycle) heldRun() *batch {
	r.t.Helper()

	r.w.ignoreCancel = true
	r.mustWeigh(tenantA, 1)
	r.mustWeigh(tenantB, 1)
	r.post(key(tenantA, 1), 0)
	r.s.Start()

	b := r.next("the run to cancel")
	r.cancel(tenantA)

	return b
}

// What a cancelled tenant's run reports changes nothing of the tenant added
// back; its return ends its count in Runs and moves LastDone.
func TestLateDoneOfACancelledRun(t *testing.T) {
	prof.Watch(t, prof.Options{})

	for _, c := range []struct {
		name    string
		reports bool
		outcome workqueue.Outcome
	}{
		{"Done", true, workqueue.Done},
		{"Retry", true, workqueue.Retry},
		{"StopTenant", true, workqueue.StopTenant},
		{"no report", false, workqueue.Done},
	} {
		bubble(t, c.name, 12, 1, func(t *testing.T, r *lifecycle) {
			old := r.heldRun()
			r.mustWeigh(tenantA, 1)
			r.post(key(tenantA, 1), 0)
			r.post(key(tenantA, 2), 5*time.Second)
			r.none("key 1 is in the cancelled run")
			r.wantStats("added back", tenantA, want{pending: 2, runs: 1})

			before := r.stats(tenantA)

			if c.reports {
				old.done(0, workqueue.Result{Outcome: c.outcome})
			}

			r.none("the cancelled run still going")

			if got := r.s.Stats(r.src)[tenantA]; got != before {
				t.Errorf("after the late report Stats = %+v, want %+v", got, before)
			}

			r.release(old)

			b := r.next("the cancelled run returned")
			r.wantItems("the cancelled run returned", b, 1)

			w := before
			w.Pending, w.Running, w.Runs, w.LastDone = 1, 1, 1, epoch

			if got := r.s.Stats(r.src)[tenantA]; got != w {
				t.Errorf("after the late return Stats = %+v, want %+v", got, w)
			}

			r.advance(5 * time.Second)
			r.wantItems("at 5s", r.next("at 5s"), 2)
		})
	}
}

// A done that panics for a live tenant's run changes nothing for a cancelled
// one's, whose source may not know of the cancel yet.
func TestMisusedDoneOfACancelledRun(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "misuse", 12, 2, func(t *testing.T, r *lifecycle) {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 1), 0)
		r.post(key(tenantA, 2), 0)
		r.s.Start()

		b := r.next("the run to cancel")
		b.done(0, done)
		r.cancel(tenantA)

		misuse := func(when string, items ...int) {
			before := r.stats(tenantA)

			for _, i := range items {
				if got := panicOf(func() { b.done(i, done) }); got != "" {
					t.Errorf("%s: done(%d) panic = %q, want none", when, i, got)
				}
			}

			if got := r.stats(tenantA); got != before {
				t.Errorf("%s: Stats = %+v, want %+v", when, got, before)
			}
		}

		misuse("run going", -1, 2, 0)

		// Added back, so its row outlives the run.
		r.mustWeigh(tenantA, 1)
		r.release(b)
		synctest.Wait()
		misuse("run returned", -1, 2, 0, 1)
	})
}

// wantRow checks all of id's Stats.
func (r *lifecycle) wantRow(when string, id workqueue.TenantID, w workqueue.Stats) {
	r.t.Helper()

	if got := r.stats(id); got != w {
		r.t.Errorf("%s: tenant %d has %+v, want %+v", when, id[15], got, w)
	}
}

// A run counts for its tenant's ID until it returns, the tenant cancelled or
// added back meanwhile, and the ID's counters last as long.
func TestCancelledRunStillCounts(t *testing.T) {
	prof.Watch(t, prof.Options{})

	// dropped is heldRun with entries due at the start and one post refused
	// before the cancel, 2 s in.
	dropped := func(r *lifecycle) *batch {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)
		r.post(key(tenantA, 1), 0)
		r.s.Start()

		b := r.next("the run to cancel")
		r.wantRoom(tenantA, 5)
		r.advance(2 * time.Second)
		r.cancel(tenantA)

		return b
	}

	bubble(t, "while absent", 12, 1, func(_ *testing.T, r *lifecycle) {
		old := dropped(r)
		r.advance(10 * time.Second)
		r.wantRow("run going", tenantA, workqueue.Stats{Runs: 1, Dropped: 1})
		r.wantRow("run going", tenantB, workqueue.Stats{})
		r.wantRoom(tenantB, 12)
		r.release(old)
		r.none("returned")
		r.wantAbsent("returned", tenantA)
	})

	bubble(t, "added back", 12, 1, func(_ *testing.T, r *lifecycle) {
		old := dropped(r)
		r.mustWeigh(tenantA, 1)
		r.wantRow("added back", tenantA, workqueue.Stats{Runs: 1, Dropped: 1})

		r.post(key(tenantA, 2), 0)
		r.next("the new run")
		r.wantRow("both going", tenantA, workqueue.Stats{Running: 1, Runs: 2, Dropped: 1})

		r.advance(3 * time.Second)
		r.release(old)
		r.none("old run returned")
		r.wantRow("old run returned", tenantA, workqueue.Stats{
			Running:  1,
			Runs:     1,
			Dropped:  1,
			LastDone: epoch.Add(5 * time.Second),
		})
		r.wantRoom(tenantA, 5)
	})

	bubble(t, "added back after its return", 12, 1, func(_ *testing.T, r *lifecycle) {
		r.release(dropped(r))
		r.none("returned")
		r.mustWeigh(tenantA, 1)
		r.wantRow("added back", tenantA, workqueue.Stats{})
	})

	bubble(t, "during the Rebuild", 12, 1, func(_ *testing.T, r *lifecycle) {
		old := dropped(r)
		h := r.startRebuild(tenantA, 1, nil, func(post func(workqueue.Item)) {
			for i := range byte(7) {
				post(itemAt(key(tenantA, 1+i), time.Hour))
			}
		})
		r.wantRow("Rebuild going", tenantA, workqueue.Stats{Runs: 1, Dropped: 2})
		r.advance(time.Second)
		r.release(old)
		r.none("returned")
		r.wantAbsent("returned, Rebuild going", tenantA)
		h.mustFinish()
		r.wantRow("rebuilt", tenantA, workqueue.Stats{
			Pending:  6,
			Dropped:  2,
			LastDone: epoch.Add(3 * time.Second),
		})
	})

	for _, c := range []struct {
		name    string
		cancels bool
		err     error
		want    error
	}{
		{"cancelled during the Rebuild", true, nil, context.Canceled},
		{"a failed Rebuild", false, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
	} {
		bubble(t, c.name, 12, 1, func(t *testing.T, r *lifecycle) {
			old := r.heldRun()
			h := r.startRebuild(tenantA, 1, c.err, func(post func(workqueue.Item)) {
				post(itemAt(key(tenantA, 1), 0))
			})

			if c.cancels {
				r.cancel(tenantA)
				r.wantRow("Rebuild going", tenantA, workqueue.Stats{Runs: 1})
			}

			if err := h.finish(); !errors.Is(err, c.want) {
				t.Errorf("SetTenant = %v, want %v", err, c.want)
			}

			r.wantRow("Rebuild over", tenantA, workqueue.Stats{Runs: 1})
			r.release(old)
			r.none("returned")
			r.wantAbsent("returned", tenantA)
		})
	}

	bubble(t, "cancelled and added twice", 12, 1, func(_ *testing.T, r *lifecycle) {
		first := r.heldRun()
		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 2), 0)
		second := r.next("second run")
		r.cancel(tenantA)
		r.wantRow("second cancel", tenantA, workqueue.Stats{Runs: 2})
		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 3), 0)
		third := r.next("third run")
		r.wantRow("three going", tenantA, workqueue.Stats{Running: 1, Runs: 3})

		r.release(second)
		r.none("second returned")
		r.wantRow("second returned", tenantA, workqueue.Stats{
			Running:  1,
			Runs:     2,
			LastDone: epoch,
		})

		r.cancel(tenantA)
		r.release(third)
		r.none("third returned")
		r.wantRow("third returned", tenantA, workqueue.Stats{Runs: 1, LastDone: epoch})
		r.release(first)
		r.none("all returned")
		r.wantAbsent("all returned", tenantA)
	})

	bubble(t, "StopTenant", 12, 1, func(_ *testing.T, r *lifecycle) {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 1), 0)
		r.s.Start()

		b := r.next("the run to stop")
		b.done(0, workqueue.Result{Outcome: workqueue.StopTenant})
		r.wantRow("stopped", tenantA, workqueue.Stats{Runs: 1})
		r.mustWeigh(tenantB, 1)
		r.wantRow("another tenant added", tenantB, workqueue.Stats{})
		r.release(b)
		r.none("returned")
		r.wantAbsent("returned", tenantA)
	})

	bubble(t, "Stop", 12, 1, func(t *testing.T, r *lifecycle) {
		old := r.heldRun()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := r.s.Stop(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("Stop with a run going = %v, want %v", err, context.Canceled)
		}

		r.wantRow("stopped", tenantA, workqueue.Stats{Runs: 1})
		r.release(old)
		r.none("returned")
		r.wantAbsent("returned", tenantA)
	})
}

// A key a cancelled run still has waits, as a pending entry of the tenant added
// back, until that Run returns: it is never in two runs.
func TestKeyHeldByACancelledRun(t *testing.T) {
	prof.Watch(t, prof.Options{})

	k := key(tenantA, 1)

	for _, c := range []struct {
		name string
		f    func(t *testing.T, r *lifecycle, old *batch)
	}{
		{"its done does not free it", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 0)
			old.done(0, done)
			r.none("done, still going")

			r.release(old)

			b := r.next("returned")
			r.wantItems("returned", b, 1)
			b.finish()
			r.none("done")
			r.post(k, 0)
			r.wantItems("posted again", r.next("posted again"), 1)
		}},
		{"it keeps its own time", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 5*time.Second)
			r.release(old)
			r.none("returned")
			r.advance(4 * time.Second)
			r.none("at 4s")
			r.advance(time.Second)
			r.wantItems("at 5s", r.next("at 5s"), 1)
		}},
		{"a second post brings it earlier", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 5*time.Second)
			r.post(k, 2*time.Second)
			r.wantStats("posted twice", tenantA, want{pending: 1, runs: 1})
			r.release(old)
			r.none("returned")
			r.advance(2 * time.Second)

			b := r.next("at 2s")
			r.wantItems("at 2s", b, 1)
			b.finish()
			r.advance(3 * time.Second)
			r.none("at 5s")
		}},
		{"once free a second post brings it earlier", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 5*time.Second)
			r.post(key(tenantA, 2), 4*time.Second)
			r.release(old)
			r.none("returned")
			r.post(k, 2*time.Second)
			r.advance(2 * time.Second)
			r.wantItems("at 2s", r.next("at 2s"), 1)
		}},
		{"the run returns during the Rebuild", func(_ *testing.T, r *lifecycle, old *batch) {
			h := r.startRebuild(tenantA, 1, nil, func(post func(workqueue.Item)) {
				post(itemAt(k, 0))
			})
			r.release(old)
			r.none("during the Rebuild")
			h.mustFinish()
			r.wantItems("rebuilt", r.next("rebuilt"), 1)
		}},
		{"the run returns after the Rebuild", func(_ *testing.T, r *lifecycle, old *batch) {
			r.startRebuild(tenantA, 1, nil, func(post func(workqueue.Item)) {
				post(itemAt(k, 0))
			}).mustFinish()
			r.none("rebuilt")
			r.release(old)
			r.wantItems("returned", r.next("returned"), 1)
		}},
		{"it takes room", func(_ *testing.T, r *lifecycle, _ *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 0)
			r.wantRoom(tenantA, 5)
		}},
		{"it is dropped when due last", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 9*time.Second)

			for i := range byte(5) {
				r.post(key(tenantA, 2+i), time.Duration(1+i)*time.Second)
			}

			r.mustWeigh(tenantB, 3)
			r.wantStats("room of 3", tenantA, want{pending: 3, runs: 1, dropped: 3})
			r.release(old)

			for _, id := range []byte{2, 3, 4} {
				r.advance(time.Second)
				r.wantItems("kept", r.next("kept"), id)
			}

			r.advance(10 * time.Second)
			r.none("dropped")
		}},
		{"it is kept when due first", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 0)

			for i := range byte(5) {
				r.post(key(tenantA, 2+i), time.Duration(1+i)*time.Second)
			}

			r.mustWeigh(tenantB, 3)
			r.wantStats("room of 3", tenantA, want{pending: 3, runs: 1, dropped: 3})
			r.release(old)
			r.wantItems("returned", r.next("returned"), 1)
		}},
		{"a second cancel drops it", func(_ *testing.T, r *lifecycle, old *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 0)
			r.cancel(tenantA)
			r.release(old)
			r.none("returned")
			r.wantAbsent("returned", tenantA)
		}},
		{"its wait shows as pending", func(t *testing.T, r *lifecycle, _ *batch) {
			r.mustWeigh(tenantA, 1)
			r.post(k, 0)
			r.advance(2 * time.Second)

			if got := r.stats(tenantA).OldestPending; got != 2*time.Second {
				t.Errorf("OldestPending = %v, want 2s", got)
			}
		}},
	} {
		bubble(t, c.name, 12, 1, func(t *testing.T, r *lifecycle) {
			old := r.heldRun()
			c.f(t, r, old)

			if got := r.w.overlaps(); got != 0 {
				t.Errorf("a key entered a run while in another %d times, want 0", got)
			}
		})
	}

	// ran posts key 1 of A, due now, and returns its Run, which ignores its
	// cancel.
	ran := func(r *lifecycle) *batch {
		r.post(k, 0)

		b := r.next("key 1's run")
		r.wantItems("key 1's run", b, 1)

		return b
	}

	// addBack cancels A and adds it back.
	addBack := func(r *lifecycle) {
		r.cancel(tenantA)
		r.mustWeigh(tenantA, 1)
	}

	start := func(r *lifecycle) {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.s.Start()
	}

	bubble(t, "an older run's return does not free it", 12, 1, func(t *testing.T, r *lifecycle) {
		start(r)

		first := ran(r)
		first.done(0, done)

		second := ran(r)

		addBack(r)
		r.post(k, 0)
		r.none("both runs going")
		r.release(first)
		r.none("the run that has it going")
		r.release(second)
		r.wantItems("both returned", r.next("both returned"), 1)

		if got := r.w.overlaps(); got != 0 {
			t.Errorf("a key entered a run while in another %d times, want 0", got)
		}
	})

	bubble(t, "a run that reported it does not hold it", 12, 1, func(_ *testing.T, r *lifecycle) {
		start(r)
		ran(r).done(0, done)
		addBack(r)
		ran(r)
	})

	bubble(t, "a run gone before the cancel does not hold it", 12, 1,
		func(_ *testing.T, r *lifecycle) {
			start(r)
			r.release(ran(r))
			r.none("returned without a report")
			addBack(r)
			ran(r)
		})

	bubble(t, "the oldest of two shows as pending", 12, 1, func(t *testing.T, r *lifecycle) {
		start(r)
		ran(r)
		r.post(key(tenantA, 2), 0)
		r.next("key 2's run")
		addBack(r)
		r.post(k, 5*time.Second)
		r.post(key(tenantA, 2), 8*time.Second)
		r.post(key(tenantA, 2), 2*time.Second)
		r.advance(3 * time.Second)

		if got := r.stats(tenantA).OldestPending; got != time.Second {
			t.Errorf("OldestPending = %v, want 1s", got)
		}
	})

	bubble(t, "both items of one run", 12, 2, func(_ *testing.T, r *lifecycle) {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.post(k, 0)
		r.post(key(tenantA, 2), 0)
		r.s.Start()

		old := r.next("both")
		addBack(r)
		r.post(k, 0)
		r.post(key(tenantA, 2), 0)
		r.none("old run going")
		r.release(old)
		r.wantItems("returned", r.next("returned"), 1, 2)
	})

	bubble(t, "one item in each of two runs", 12, 1, func(_ *testing.T, r *lifecycle) {
		start(r)
		ran(r)
		r.post(key(tenantA, 2), 0)
		r.next("key 2's run")
		addBack(r)
		r.post(k, 0)
		r.post(key(tenantA, 2), 0)
		r.none("both old runs going")
	})

	bubble(t, "another tenant's cancel keeps it", 12, 1, func(_ *testing.T, r *lifecycle) {
		start(r)
		r.mustWeigh(tenantB, 1)
		ran(r)
		r.post(key(tenantB, 1), 0)
		r.next("B's run")
		r.cancel(tenantA)
		r.cancel(tenantB)
		r.mustWeigh(tenantA, 1)
		r.post(k, 0)
		r.none("A's old run going")
	})
}

// StopTenant from one item ends the tenant as CancelTenant does.
func TestStopTenantCancelsItsTenant(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "stop", 12, 2, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)

		for i := range byte(4) {
			r.post(key(tenantA, 1+i), 0)
		}

		r.post(key(tenantA, 5), 5*time.Second)
		r.s.Start()

		first, second := r.next("first run"), r.next("second run")

		r.post(key(tenantB, 1), 0)
		b := r.next("the other tenant's run")

		first.done(0, workqueue.Result{Outcome: workqueue.StopTenant})

		for _, run := range []*batch{first, second} {
			if err := run.ctx.Err(); !errors.Is(err, context.Canceled) {
				t.Errorf("run of keys %v ctx = %v, want %v", ids(run), err, context.Canceled)
			}
		}

		if err := b.ctx.Err(); err != nil {
			t.Errorf("other tenant's run ctx = %v, want nil", err)
		}

		if got := panicOf(func() {
			first.done(1, done)
		}); got != "" {
			t.Errorf("done of the cancelled run's other item panicked with %q", got)
		}

		if r.offer(key(tenantA, 6), 0) {
			t.Error("post to the stopped tenant = true, want false")
		}

		r.advance(10 * time.Second)
		r.none("10s after StopTenant")
		r.wantAbsent("10s after StopTenant", tenantA)
		r.wantStats("10s after StopTenant", tenantB, want{running: 1, runs: 1})
	})

	bubble(t, "only the item that stopped it is free", 12, 2, func(_ *testing.T, r *lifecycle) {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 1), 0)
		r.post(key(tenantA, 2), 0)
		r.s.Start()

		old := r.next("the run to stop")
		r.wantItems("the run to stop", old, 1, 2)
		old.done(0, workqueue.Result{Outcome: workqueue.StopTenant})

		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 1), 0)
		r.post(key(tenantA, 2), 0)
		r.wantItems("the old run going", r.next("the old run going"), 1)
		r.none("the old run going")
		r.release(old)
		r.wantItems("the old run returned", r.next("the old run returned"), 2)
	})
}

// A tenant that goes gives its room back, unless the rooms recomputed without
// it would pass the total: then they stay as they were.
func TestCancelFreesItsReservation(t *testing.T) {
	prof.Watch(t, prof.Options{})

	bubble(t, "a live tenant", 12, 1, func(_ *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)
		r.wantRoom(tenantA, 6)
		r.cancel(tenantB)
		r.wantRoom(tenantA, 6)
	})

	bubble(t, "a failed Rebuild", 12, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)

		errBroken := errors.New("records unreadable")
		h := r.startRebuild(tenantB, 1, errBroken, nil)
		r.wantRoom(tenantA, 6)

		if err := h.finish(); !errors.Is(err, errBroken) {
			t.Errorf("SetTenant = %v, want %v", err, errBroken)
		}

		r.wantRoom(tenantA, 6)
	})

	bubble(t, "during its Rebuild", 12, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		h := r.startRebuild(tenantB, 1, nil, nil)
		r.wantRoom(tenantA, 6)
		r.cancel(tenantB)
		r.wantRoom(tenantA, 6)

		if err := h.finish(); !errors.Is(err, context.Canceled) {
			t.Errorf("SetTenant = %v, want %v", err, context.Canceled)
		}
	})

	bubble(t, "past the total without it", 4, 1, func(t *testing.T, r *lifecycle) {
		for i, w := range []int{1, 1, 5, 6} {
			r.mustWeigh(tenants[i], w)
		}

		r.cancel(tenantC)

		left := []workqueue.TenantID{tenantA, tenantB, tenantD}
		for _, id := range left {
			r.wantRoom(id, 1)
		}

		c := validTenant()
		c.Paused = true

		if err := r.s.SetTenant(context.Background(), r.src, tenantA, c); err != nil {
			t.Errorf("SetTenant changing only the pause = %v, want nil", err)
		}

		for _, id := range left {
			r.wantRoom(id, 0)
		}

		r.cancel(tenantB)
		r.wantRoom(tenantA, 0)
		r.wantRoom(tenantD, 2)
	})
}

// waitTenant calls WaitTenant for A and returns its answer to come.
func (r *lifecycle) waitTenant(ctx context.Context) <-chan error {
	answer := make(chan error, 1)

	go func() {
		answer <- r.s.WaitTenant(ctx, r.src, tenantA)
	}()

	synctest.Wait()

	return answer
}

func (r *lifecycle) wantWaiting(when string, answer <-chan error) {
	r.t.Helper()
	synctest.Wait()

	select {
	case err := <-answer:
		r.t.Fatalf("%s: WaitTenant = %v, want it still waiting", when, err)
	default:
	}
}

func (r *lifecycle) wantAnswer(when string, answer <-chan error, want error) {
	r.t.Helper()
	synctest.Wait()

	select {
	case err := <-answer:
		if !errors.Is(err, want) {
			r.t.Errorf("%s: WaitTenant = %v, want %v", when, err, want)
		}
	default:
		r.t.Errorf("%s: WaitTenant still waiting, want %v", when, want)
	}
}

// WaitTenant returns once every Run in flight at the call has returned, not
// when their items reported.
func TestWaitTenant(t *testing.T) {
	prof.Watch(t, prof.Options{})

	// twoRuns starts two runs of A that ignore their cancel, and reports every
	// item of them.
	twoRuns := func(r *lifecycle) []*batch {
		r.w.ignoreCancel = true
		r.mustWeigh(tenantA, 1)
		r.post(key(tenantA, 1), 0)
		r.post(key(tenantA, 2), 0)
		r.s.Start()

		runs := []*batch{r.next("first run"), r.next("second run")}
		runs[0].done(0, done)
		runs[1].done(0, done)

		return runs
	}

	for _, c := range []struct {
		name string
		runs func(r *lifecycle) []*batch
	}{
		{"live", twoRuns},
		{"cancelled", func(r *lifecycle) []*batch {
			runs := twoRuns(r)
			r.cancel(tenantA)

			return runs
		}},
		{"cancelled and added back", func(r *lifecycle) []*batch {
			old := r.heldRun()
			r.mustWeigh(tenantA, 1)
			r.post(key(tenantA, 2), 0)

			return []*batch{old, r.next("the new run")}
		}},
	} {
		for _, order := range [][2]int{{0, 1}, {1, 0}} {
			name := c.name + ", first run first"
			if order[0] == 1 {
				name = c.name + ", second run first"
			}

			bubble(t, name, 12, 1, func(_ *testing.T, r *lifecycle) {
				runs := c.runs(r)
				answer := r.waitTenant(context.Background())
				r.wantWaiting("both runs going", answer)
				r.release(runs[order[0]])
				r.wantWaiting("one run going", answer)
				r.release(runs[order[1]])
				r.wantAnswer("both returned", answer, nil)
			})
		}
	}

	bubble(t, "a later run does not hold it", 12, 1, func(_ *testing.T, r *lifecycle) {
		runs := twoRuns(r)
		answer := r.waitTenant(context.Background())
		r.post(key(tenantA, 3), 0)
		r.next("the later run")
		r.release(runs[0])
		r.wantWaiting("one run going", answer)
		r.release(runs[1])
		r.wantAnswer("the later run going", answer, nil)
	})

	bubble(t, "its ctx ends", 12, 1, func(_ *testing.T, r *lifecycle) {
		twoRuns(r)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		answer := r.waitTenant(ctx)
		r.wantWaiting("ctx open", answer)
		cancel()
		r.wantAnswer("ctx ended", answer, context.Canceled)
	})

	bubble(t, "another tenant's run does not hold it", 12, 1, func(_ *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.mustWeigh(tenantB, 1)
		r.post(key(tenantB, 1), 0)
		r.s.Start()
		r.next("the other tenant's run")
		r.wantAnswer("its run going", r.waitTenant(context.Background()), nil)
	})

	bubble(t, "nothing to wait for", 12, 1, func(t *testing.T, r *lifecycle) {
		r.mustWeigh(tenantA, 1)
		r.wantAnswer("no run", r.waitTenant(context.Background()), nil)

		if err := r.s.WaitTenant(context.Background(), r.src+1, tenantA); err == nil ||
			!strings.Contains(err.Error(), "no source 2") {
			t.Errorf("WaitTenant of an unknown source = %v, want one naming source 2", err)
		}
	})
}
