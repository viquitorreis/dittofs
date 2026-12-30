package enginetest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/health/monitor"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// Watch is an engine.Deps.Watch over a watchdog of its own on clock, for a
// test that composes an engine and never asks for its liveness.
func Watch(clock monitor.Clock) func(loop string) engine.Loop {
	w := monitor.NewWatchdog(clock)

	return func(loop string) engine.Loop {
		return w.Loop(loop)
	}
}

// BlockNextRun makes the next Run the engine's work scheduler dispatches for
// source's items of shard ignore its ctx and block until release is called,
// keeping its slot; a row calls it once per slot it holds. A release before
// any run was blocked withdraws the hold, and a second one does nothing. The
// test's cleanup calls release too, so a row that fails first leaves no run
// blocked, and so does the next Crash, after which the blocked run commits
// nothing.
//
// The run blocks before its first batch, outside any transaction, so no
// backend ends the hold for its age. A run with no batch, only records to
// prune, is not blocked and leaves the hold to a later one. It refuses by name the offload source, until the engine
// runs its passes on the work scheduler, and any source it does not know.
func (f *Fixture) BlockNextRun(source string, shard entity.ShardID) (release func()) {
	f.t.Helper()

	if why := refuseBlock(source); why != "" {
		f.t.Fatal(why)
	}

	h := &runHold{free: make(chan struct{})}

	for _, s := range []engine.Share{f.Share, f.Second} {
		if s.Shard == shard {
			h.shares = append(h.shares, s.ID)
		}
	}

	if len(h.shares) == 0 {
		f.t.Fatalf("fixture: no share of the fixture is on shard %v", shard)
	}

	f.t.Cleanup(h.end)
	f.holds.arm(h)

	return h.end
}

// BlockedRuns is how many runs BlockNextRun's holds block now. A run the
// scheduler counts as running may not have reached its hold yet: a clock moved
// past its bound before that ends the run, and it is never blocked.
func (f *Fixture) BlockedRuns() int {
	f.holds.mu.Lock()
	defer f.holds.mu.Unlock()

	n := 0

	for _, h := range f.holds.armed {
		if h.taken && !h.ended() {
			n++
		}
	}

	return n
}

// refuseBlock is the text BlockNextRun refuses source with, empty for the one
// source whose runs it blocks.
func refuseBlock(source string) string {
	switch source {
	case "removal":
		return ""
	case "offload":
		return refuse("the engine's work queue")
	default:
		return fmt.Sprintf("fixture: the work scheduler has no source %q", source)
	}
}

// runHold blocks one removal run before its first batch.
type runHold struct {
	shares []entity.ShareID // the shares of its shard
	taken  bool             // a run has it; runHolds' mu guards it
	free   chan struct{}    // closed once the hold ended
	once   sync.Once
}

// end lets the run go, or withdraws a hold no run has taken. Only the first
// call counts.
func (h *runHold) end() {
	h.once.Do(func() { close(h.free) })
}

// ended reports whether the hold was released or a crash ended it.
func (h *runHold) ended() bool {
	select {
	case <-h.free:
		return true
	default:
		return false
	}
}

// runHolds are the holds BlockNextRun armed since the last Crash, the oldest
// first.
type runHolds struct {
	mu    sync.Mutex
	armed []*runHold
}

// arm adds h for the next run it matches.
func (r *runHolds) arm(h *runHold) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.armed = append(r.armed, h)
}

// end ends every hold.
func (r *runHolds) end() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, h := range r.armed {
		h.end()
	}

	r.armed = nil
}

// block blocks a run of share until the oldest hold that waits for one ends,
// and returns at once when none does.
func (r *runHolds) block(share entity.ShareID) {
	if h := r.take(share); h != nil {
		<-h.free
	}
}

// take gives the oldest hold that waits for a run of share, or nil.
func (r *runHolds) take(share entity.ShareID) *runHold {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, h := range r.armed {
		if !h.taken && !h.ended() && slices.Contains(h.shares, share) {
			h.taken = true

			return h
		}
	}

	return nil
}

// watchdogs are the watchdogs of one engine's loops, one for each loop's name,
// so a verdict names the loop that stopped: a watchdog answers for all its
// loops at once.
type watchdogs struct {
	clock monitor.Clock

	mu   sync.Mutex
	dogs map[string]*monitor.Watchdog
}

// loop is the engine's Deps.Watch.
func (w *watchdogs) loop(name string) engine.Loop {
	w.mu.Lock()
	defer w.mu.Unlock()

	dog := w.dogs[name]
	if dog == nil {
		dog = monitor.NewWatchdog(w.clock)
		w.dogs[name] = dog
	}

	return dog.Loop(name)
}

// live is nil while every loop turns, else an error naming each that did not.
func (w *watchdogs) live() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var errs []error

	for _, name := range slices.Sorted(maps.Keys(w.dogs)) {
		if !w.dogs[name].Live() {
			errs = append(errs, fmt.Errorf("fixture: the loop %s stopped turning", name))
		}
	}

	return errors.Join(errs...)
}

// Liveness is the watchdog's verdict over the work scheduler loops of the
// fixture's running engine (RFC 25 §3.5), on the fixture's clock: nil while
// every loop turns, else the error naming each that did not. The node's
// liveness probe reads one watchdog over them all, which fails with the first
// loop that stops.
func (f *Fixture) Liveness() error {
	return f.dogs.live()
}
