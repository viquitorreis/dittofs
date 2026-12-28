package workqueue_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cubbit/dittofs/internal/prof"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// churnTotal is the source's total. The largest weight drawn passes it beside
// three tenants of the least room.
const churnTotal = 12

// Tenants cancelled, added back, reweighted and posted to while their runs
// report: the pending entries never pass the total, no key is in two runs, no
// run of a tenant that is gone or was added back is left with an open ctx, and
// no first post of a key to a tenant that stays is lost uncounted.
//
// The seed fixes what each goroutine does, not how they interleave, so a replay
// may need -count.
func TestTenantsUnderConcurrency(t *testing.T) {
	prof.Watch(t, prof.Options{})

	for seed := uint64(1); seed <= 8; seed++ {
		bubble(t, fmt.Sprintf("seed=%d", seed), churnTotal, 3, func(t *testing.T, r *lifecycle) {
			newChurn(t, r, seed).run()
		})
	}
}

// churn drives one seed. A, B and C come and go; D is never cancelled, each of
// its keys is posted once, and its runs answer only Done, so every one of its
// posts is a run or a counted drop.
type churn struct {
	*lifecycle
	t       *testing.T
	rng     *rand.Rand
	refused atomic.Int64 // weights past the total

	mu     sync.Mutex
	runs   []*batch
	ranD   map[workqueue.Key]int
	posted uint64 // to D
}

// op is one operation of a goroutine, drawn before its round starts.
type op struct {
	name string
	do   func()
}

func newChurn(t *testing.T, r *lifecycle, seed uint64) *churn {
	t.Helper()

	c := &churn{
		lifecycle: r,
		t:         t,
		rng:       rand.New(rand.NewPCG(seed, 0)),
		ranD:      map[workqueue.Key]int{},
	}

	// A failed round leaves its runs to releaseAll.
	t.Cleanup(func() {
		r.open = append(r.open, c.runs...)
	})

	// Half the seeds have runs that go on after their cancel.
	r.w.ignoreCancel = seed%2 == 0

	for _, id := range tenants {
		if id != tenantD {
			r.rebuild[id] = func(post func(workqueue.Item)) error {
				post(itemAt(key(id, 1), 0))
				runtime.Gosched()
				post(itemAt(key(id, 2), 0))

				return nil
			}
		}

		r.mustWeigh(id, 1)
	}

	return c
}

func (c *churn) run() {
	c.t.Helper()
	c.s.Start()

	for round := range 20 {
		lists := [][]op{
			c.draw(8, c.drawPost),
			c.draw(8, c.drawPost),
			c.draw(4, c.drawTenant),
			c.draw(4, c.drawTenant),
			c.draw(6, c.drawAnswer),
			c.draw(6, c.drawAnswer),
		}
		c.round(lists)
		c.check()

		if c.t.Failed() {
			c.t.Fatalf("round %d:\n%s", round, names(lists))
		}
	}

	c.drain()

	if c.refused.Load() == 0 {
		c.t.Error("no weight was refused for the total, want at least one")
	}
}

func (c *churn) draw(n int, one func() op) []op {
	out := make([]op, n)
	for i := range out {
		out[i] = one()
	}

	return out
}

// names is a round's operations, one goroutine a line.
func names(lists [][]op) string {
	var b strings.Builder

	for i, list := range lists {
		fmt.Fprintf(&b, "goroutine %d:", i)

		for _, o := range list {
			fmt.Fprintf(&b, " %s;", o.name)
		}

		b.WriteByte('\n')
	}

	return b.String()
}

func (c *churn) drawPost() op {
	id := tenants[c.rng.IntN(len(tenants))]
	wait := time.Duration(c.rng.IntN(3)) * time.Second

	if id == tenantD {
		c.posted++
		k := key(tenantD, byte(c.posted))
		k.ID[14] = byte(c.posted >> 8)

		return op{
			name: fmt.Sprintf("post D %d in %v", c.posted, wait),
			do: func() {
				c.postIn(k, wait)
			},
		}
	}

	k := key(id, byte(1+c.rng.IntN(6)))

	return op{
		name: fmt.Sprintf("post %d/%d in %v", id[15], k.ID[15], wait),
		do: func() {
			c.postIn(k, wait)
		},
	}
}

// postIn posts k due wait from now. A refused post is a valid answer.
func (c *churn) postIn(k workqueue.Key, wait time.Duration) {
	c.s.Post(c.src, workqueue.Item{Key: k, NotBefore: c.clk.Now().Add(wait)})
}

func (c *churn) drawTenant() op {
	id := tenants[c.rng.IntN(len(tenants))]
	weight := []int{1, 2, 4, 100}[c.rng.IntN(4)]

	switch n := c.rng.IntN(8); {
	case n == 0:
		return op{
			name: "advance 1s",
			do: func() {
				c.clk.Advance(time.Second)
			},
		}
	case n < 4 && id != tenantD:
		return op{
			name: fmt.Sprintf("cancel %d", id[15]),
			do: func() {
				c.cancel(id)
			},
		}
	default:
		return op{
			name: fmt.Sprintf("weigh %d at %d", id[15], weight),
			do: func() {
				c.reweigh(id, weight)
			},
		}
	}
}

// reweigh sets id's weight, or adds it back. Past the total, during its Rebuild
// and cancelled during its own are valid answers.
func (c *churn) reweigh(id workqueue.TenantID, weight int) {
	err := c.weigh(id, weight)

	switch {
	case err == nil, errors.Is(err, context.Canceled),
		strings.Contains(err.Error(), "Rebuild is running"):
	case strings.Contains(err.Error(), "total of"):
		c.refused.Add(1)
	default:
		c.t.Errorf("SetTenant(%d, weight %d) = %v", id[15], weight, err)
	}
}

func (c *churn) drawAnswer() op {
	pick := c.rng.IntN(1 << 16)
	returns := c.rng.IntN(3) > 0
	outcome := []workqueue.Outcome{
		workqueue.Done,
		workqueue.Done,
		workqueue.Done,
		workqueue.Retry,
		workqueue.StopTenant,
	}[c.rng.IntN(5)]

	return op{
		name: fmt.Sprintf("answer run %d with %d, returns %v", pick, outcome, returns),
		do: func() {
			c.answer(pick, outcome, returns)
		},
	}
}

// answer reports every item of one open run, then lets it return or leaves it
// open with nothing more to report.
func (c *churn) answer(pick int, outcome workqueue.Outcome, returns bool) {
	c.collect()

	c.mu.Lock()
	if len(c.runs) == 0 {
		c.mu.Unlock()

		return
	}

	i := pick % len(c.runs)
	b := c.runs[i]
	c.runs = slices.Delete(c.runs, i, i+1)
	c.mu.Unlock()

	if b.items[0].Key.Tenant == tenantD {
		outcome = workqueue.Done
	}

	for i := range b.items {
		b.done(i, workqueue.Result{Outcome: outcome})
	}

	if returns {
		c.release(b)

		return
	}

	c.mu.Lock()
	c.open = append(c.open, b)
	c.mu.Unlock()
}

// collect takes the runs dispatched so far.
func (c *churn) collect() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for {
		select {
		case b := <-c.w.batches:
			c.runs = append(c.runs, b)

			for _, it := range b.items {
				if it.Key.Tenant == tenantD {
					c.ranD[it.Key]++
				}
			}
		default:
			return
		}
	}
}

// round runs each list in its own goroutine, beside one that reads Stats
// throughout and one WaitTenant per tenant.
func (c *churn) round(lists [][]op) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		ops, others sync.WaitGroup
		over        atomic.Bool
	)

	others.Go(func() {
		for !over.Load() {
			c.checkTotal()
			runtime.Gosched()
		}
	})

	for _, id := range tenants {
		others.Go(func() {
			if err := c.s.WaitTenant(ctx, c.src, id); err != nil &&
				!errors.Is(err, context.Canceled) {
				c.t.Errorf("WaitTenant(%d) = %v, want nil or %v", id[15], err, context.Canceled)
			}
		})
	}

	for _, list := range lists {
		ops.Go(func() {
			for _, o := range list {
				o.do()
				runtime.Gosched()
			}
		})
	}

	ops.Wait()
	over.Store(true)
	cancel()
	others.Wait()
	synctest.Wait()
}

// checkTotal sums the pending entries of the tenants in Stats, so a tenant
// whose Rebuild still runs is not in the sum. Entries in a run are not either:
// they may take it past the total after a reservation shrinks.
func (c *churn) checkTotal() {
	sum := 0
	for _, st := range c.s.Stats(c.src) {
		sum += st.Pending
	}

	if sum > churnTotal {
		c.t.Errorf("pending entries = %d, want at most the total of %d", sum, churnTotal)
	}
}

// check reads what must hold once a round settled.
func (c *churn) check() {
	c.t.Helper()
	c.collect()

	if got := c.w.overlaps(); got != 0 {
		c.t.Errorf("a key entered a run while in another %d times, want 0", got)
	}

	live := c.s.Stats(c.src)

	// None of these runs has reported, so a tenant that has one runs entries.
	for _, b := range c.runs {
		id := b.items[0].Key.Tenant
		if live[id].Running == 0 && b.ctx.Err() == nil {
			c.t.Errorf("tenant %d is gone and its run of keys %v has an open ctx", id[15], ids(b))
		}
	}

	going := map[workqueue.TenantID]int{}
	lives := map[workqueue.TenantID]context.Context{}

	for _, b := range slices.Concat(c.runs, c.open) {
		id := b.items[0].Key.Tenant

		if c.w.ignoreCancel || b.ctx.Err() == nil {
			going[id]++
		}

		if b.ctx.Err() != nil {
			continue
		}

		if other, ok := lives[id]; ok && other != b.ctx {
			c.t.Errorf("tenant %d was added back and a run from before has an open ctx", id[15])
		}

		lives[id] = b.ctx
	}

	for _, id := range tenants {
		if got := live[id].Runs; got != going[id] {
			c.t.Errorf("tenant %d has Runs %d, want its %d in flight", id[15], got, going[id])
		}
	}
}

// drain answers every run until nothing is left, then checks that nothing was
// lost and that the rooms still add up to the total at most.
func (c *churn) drain() {
	c.t.Helper()

	for {
		c.advance(10 * time.Second)
		c.collect()

		if len(c.runs)+len(c.open) == 0 {
			break
		}

		for len(c.runs) > 0 {
			c.answer(0, workqueue.Done, true)
		}

		for _, b := range c.open {
			c.release(b)
		}

		c.open = nil
	}

	for id, st := range c.s.Stats(c.src) {
		if st.Pending != 0 || st.Running != 0 || st.Runs != 0 {
			c.t.Errorf("tenant %d ends with %+v, want nothing left", id[15], st)
		}
	}

	for _, id := range tenants {
		if err := c.s.WaitTenant(context.Background(), c.src, id); err != nil {
			c.t.Errorf("WaitTenant(%d) = %v, want nil", id[15], err)
		}
	}

	for k, n := range c.ranD {
		if n != 1 {
			c.t.Errorf("key %v posted once ran %d times", k, n)
		}
	}

	if ran, dropped := uint64(len(c.ranD)), c.stats(tenantD).Dropped; ran+dropped != c.posted {
		c.t.Errorf("of %d keys posted, %d ran and %d were counted dropped",
			c.posted, ran, dropped)
	}

	sum := 0

	for id := range c.s.Stats(c.src) {
		n := c.add(id, churnTotal+1)
		sum += n

		if n == 0 {
			c.t.Errorf("empty tenant %d takes no key", id[15])
		}
	}

	if sum > churnTotal {
		c.t.Errorf("the tenants take %d keys, want at most %d", sum, churnTotal)
	}
}
