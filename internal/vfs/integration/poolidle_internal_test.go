package integration

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/kit"
)

// poolIdleBackstop bounds how long a test waits for awaitPoolIdle to return:
// far longer than the pool takes to make one spare of the fixture's size, so
// reaching it means the helper did not return on its own.
const poolIdleBackstop = time.Minute

// busyPool opens a journal whose spare pool cannot go idle until the returned
// hold is released: the pool's first spare create is parked at the seam before
// the open, so its first make is in flight.
func busyPool(t *testing.T) (*journaltest.Fixture, *kit.Hold) {
	t.Helper()

	f := journaltest.NewBare(t)
	held := f.Seam.HoldFirst(t, kit.OpCreate, "*.spare.tmp")
	f.Reopen()

	select {
	case <-held.Reached():
	case <-time.After(poolIdleBackstop):
		t.Fatalf("the pool's first create did not reach the hold in %v", poolIdleBackstop)
	}

	return f, held
}

// TestAwaitPoolIdleWaitsForTheHeldMake fails a helper that returns before the
// pool is idle: it may return only after the pool's wait has, which the held
// make keeps waiting until it is released, and the pool it answered for is
// then idle.
func TestAwaitPoolIdleWaitsForTheHeldMake(t *testing.T) {
	f, held := busyPool(t)

	var returned atomic.Bool

	type answer struct {
		err       error
		afterWait bool
	}

	answered := make(chan answer, 1)
	entered := make(chan struct{})
	enter := sync.OnceFunc(func() { close(entered) })

	// The wait is the fixture's, passed through; entered tells the test the
	// helper reached it, so the release comes after the helper is waiting.
	wait := func(ctx context.Context) error {
		enter()

		err := f.WaitPoolIdle(ctx)
		returned.Store(true)

		return err
	}

	go func() {
		err := awaitPoolIdle(t.Context(), wait, poolIdleBackstop)
		answered <- answer{err: err, afterWait: returned.Load()}
	}()

	select {
	case <-entered:
	case got := <-answered:
		t.Fatalf("awaitPoolIdle = %v without calling the pool's wait, want it to wait", got.err)
	case <-time.After(poolIdleBackstop): // bounded wait is the assertion
		t.Fatalf("awaitPoolIdle did not call the pool's wait in %v", poolIdleBackstop)
	}

	held.Release()

	var got answer

	select {
	case got = <-answered:
	case <-time.After(poolIdleBackstop): // bounded wait is the assertion
		t.Fatalf("awaitPoolIdle did not return %v after the make was released", poolIdleBackstop)
	}

	if got.err != nil {
		t.Fatalf("awaitPoolIdle = %v, want nil once the held make ends", got.err)
	}

	if !got.afterWait {
		t.Fatal("awaitPoolIdle returned before the pool's wait did, want it to wait for it")
	}

	// Idleness is read before the context, so an idle pool answers nil to a
	// done one.
	done, cancel := context.WithCancel(t.Context())
	cancel()

	if err := f.WaitPoolIdle(done); err != nil {
		t.Fatalf("WaitPoolIdle after awaitPoolIdle = %v, want nil: the pool is not idle", err)
	}
}

// TestAwaitPoolIdleIsBounded fails a helper that waits past its bound on a
// pool that never goes idle, or that hides the timeout: it returns at the
// bound with an error that is the deadline's and names the bound.
func TestAwaitPoolIdleIsBounded(t *testing.T) {
	f, _ := busyPool(t)

	const bound = 10 * time.Millisecond

	answered := make(chan error, 1)

	go func() {
		answered <- awaitPoolIdle(t.Context(), f.WaitPoolIdle, bound)
	}()

	var err error

	select {
	case err = <-answered:
	case <-time.After(poolIdleBackstop): // bounded wait is the assertion
		t.Fatalf("awaitPoolIdle with bound %v did not return in %v", bound, poolIdleBackstop)
	}

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("awaitPoolIdle on a held pool = %v, want context.DeadlineExceeded", err)
	}

	if want := "bounded at " + bound.String(); !strings.Contains(err.Error(), want) {
		t.Fatalf("awaitPoolIdle error = %q, want it to contain %q", err, want)
	}
}
