package workqueue

import (
	"context"
	"fmt"
)

// run is one Run of a batch, from its dispatch to its return.
type run struct {
	s        *Scheduler
	so       *source
	t        *tenant
	entries  []*entry
	reported []bool
	gone     chan struct{} // closed when the Run has returned
}

// launch starts batch's Run in its own goroutine. The caller holds the lock.
func (s *Scheduler) launch(so *source, t *tenant, batch []*entry) {
	items := make([]Item, len(batch))
	for i, e := range batch {
		items[i] = e.item
	}

	r := &run{
		s:        s,
		so:       so,
		t:        t,
		entries:  batch,
		reported: make([]bool, len(batch)),
		gone:     make(chan struct{}),
	}
	so.runs[r] = struct{}{}
	t.runs++

	s.runs.Go(func() {
		so.src.Run(t.ctx, items, r.done)
		r.finish()
	})
}

// done moves item i's key at once, under the lock, so a slow item holds back
// no other in its batch. A done the batch cannot take panics naming it, but for
// a run of a cancelled tenant, whose done changes nothing: the cancel already
// dropped its entries, and the tenant added back is another one. StopTenant
// cancels the tenant as CancelTenant does.
//
// Retry and Throttled act as Done: the backoff is not built yet. So a failed
// item leaves until its source re-derives it, and a prune is the one work no
// rebuild re-derives (RFC 8 §6.1).
//
// decision: res.Err is dropped. New takes no logger or sink, so the scheduler
// reads only the outcome, and the source that set Err logs it. Withdraw this if
// a consumer needs the scheduler to keep the last error per tenant.
func (r *run) done(i int, res Result) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()

	if r.t.cancelled {
		return
	}

	_, running := r.so.runs[r]

	switch {
	case i < 0 || i >= len(r.entries):
		panic(fmt.Sprintf("workqueue: done: index %d outside a batch of %d", i, len(r.entries)))
	case !running:
		panic("workqueue: done after its Run returned")
	case r.reported[i]:
		panic(fmt.Sprintf("workqueue: done twice for item %d", i))
	}

	r.reported[i] = true

	if res.Outcome == StopTenant {
		r.so.cancelTenant(r.t.id)

		return
	}

	r.s.seq++
	r.t.settle(r.entries[i], r.s.clk.Elapsed(), r.s.seq)
	r.s.wakeUp()
}

// finish records the Run's return. An item it returned without done is a
// Retry, and acts as Done as every Retry does. A cancelled tenant's run frees
// the keys it still had, for the tenant added back.
func (r *run) finish() {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()

	delete(r.so.runs, r)
	close(r.gone)
	r.t.runs--
	r.t.lastDone = r.s.clk.Now()
	r.s.wakeUp()

	if r.t.cancelled {
		r.so.free(r)

		return
	}

	for i, e := range r.entries {
		if !r.reported[i] {
			r.s.seq++
			r.t.settle(e, r.s.clk.Elapsed(), r.s.seq)
		}
	}
}

// Stop refuses dispatch, cancels every Run and joins them, and the dispatcher.
// It ends a running Rebuild's ctx too, but does not join it: see SetTenant. It
// returns ctx's error if ctx ends first; nothing is dispatched after the call
// either way.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.stopped {
		s.stopped = true
		close(s.quit)
		s.cancel()
	}
	s.mu.Unlock()

	joined := make(chan struct{})

	go func() {
		s.runs.Wait()
		<-s.exited
		close(joined)
	}()

	select {
	case <-joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
