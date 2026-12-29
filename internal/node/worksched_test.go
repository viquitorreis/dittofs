package node_test

import (
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/node/nodetest"
)

// The engine's work scheduler loops are watched by the watchdog the liveness
// probe reads (RFC 25 §3.5): the loop of a journal that serves a share is the
// one the engine closes as the node stops, so the watchdog stays live after.
func TestTheProbesWatchdogWatchesTheEnginesSchedulers(t *testing.T) {
	h := nodetest.New(t, nodetest.Watch())
	configure(t, h, storeA)
	share := createShare(t, h, "alpha", storeA)
	started(t, h)
	caughtUp(t, h)

	if !inEngine(h, share.ID) {
		t.Fatal("the share is not bound: its journal has no scheduler to watch")
	}

	devices := 0

	for dir := range h.Node().Engine().Stats().Journals {
		h.Node().Watchdog().Loop("engine.sched." + dir)

		devices++
	}

	if devices == 0 {
		t.Fatal("the engine serves no journal")
	}

	h.Stop(t)
	h.Clock().Advance(2 * time.Minute)

	if !h.Node().Watchdog().Live() {
		t.Error("the watchdog holds a scheduler's loop the engine did not close: " +
			"it watches another one")
	}
}
