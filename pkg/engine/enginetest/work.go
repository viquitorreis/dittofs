package enginetest

import (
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

// Liveness is the watchdog's verdict over the engine's work scheduler loops
// (RFC 25 §3.5), as the node's liveness probe reads it, on the fixture's
// clock: nil while every loop turns, else the error naming the loop that
// did not. It refuses by name until the fixture runs the scheduler under a
// watchdog.
func (f *Fixture) Liveness() error {
	f.t.Helper()
	f.t.Fatal(refuse("the work scheduler's watchdog"))
	return nil
}
