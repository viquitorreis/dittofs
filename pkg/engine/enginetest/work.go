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
// keeping its slot; a row calls it once per slot it holds. The test's cleanup
// calls release too, so a row that fails first leaves no run blocked. It
// refuses by name until the engine runs its sources on the work scheduler.
func (f *Fixture) BlockNextRun(source string, shard entity.ShardID) (release func()) {
	f.t.Helper()
	f.t.Fatal(refuse("the engine's work queue"))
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
