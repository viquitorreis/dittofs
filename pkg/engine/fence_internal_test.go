package engine

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/sim"
)

// errStoreDown is a store's failure of the whole call.
var errStoreDown = errors.New("the store is down")

// newClockFence is a fence over a test clock that has run for an idle minute.
func newClockFence() (*fence, *sim.TestClock) {
	clock := sim.NewTestClock(time.Time{})
	clock.Advance(time.Minute)
	return &fence{clock: clock, logger: slog.New(slog.DiscardHandler)}, clock
}

// A node with nothing outstanding or failing never fences, however long it
// stays idle.
func TestFenceIdleNeverHolds(t *testing.T) {
	f, clock := newClockFence()
	clock.Advance(time.Hour)
	if f.holds() {
		t.Error("an idle node fenced")
	}
}

// A transaction outstanding since t0 fences at t0+fenceAfter exactly, and not
// a nanosecond before; the fence counts once.
func TestFenceHoldsAtTheBound(t *testing.T) {
	f, clock := newClockFence()
	f.begin()
	clock.Advance(fenceAfter - 1)
	if f.holds() {
		t.Fatal("fenced a nanosecond before the bound")
	}
	clock.Advance(1)
	if !f.holds() {
		t.Fatal("not fenced at the bound")
	}
	f.holds()
	if n := f.fences.Load(); n != 1 {
		t.Errorf("fences %d, want 1", n)
	}
}

// A commit beside an outstanding transaction restarts the bound from the
// commit.
func TestFenceCommitRestarts(t *testing.T) {
	f, clock := newClockFence()
	f.begin()
	clock.Advance(20 * time.Second)
	f.begin()
	f.end(context.Background(), nil)
	clock.Advance(fenceAfter - 1)
	if f.holds() {
		t.Fatal("fenced before the bound counted from the commit")
	}
	clock.Advance(1)
	if !f.holds() {
		t.Fatal("not fenced at the bound counted from the commit")
	}
}

// A retrying owner failing holds the node busy with no transaction
// outstanding: it fences fenceAfter after its first attempt began, a retry
// between attempts not restarting the bound.
func TestFenceFailingWhileIdle(t *testing.T) {
	f, clock := newClockFence()
	ctx := withRetryingOwner(context.Background())
	f.begin()
	f.end(ctx, errStoreDown)
	clock.Advance(10 * time.Second)
	f.begin()
	f.end(ctx, errStoreDown)
	if f.outstanding.Load() != 0 {
		t.Fatal("a transaction still outstanding")
	}
	clock.Advance(fenceAfter - 10*time.Second)
	if !f.holds() {
		t.Error("a retrying owner failing for the bound did not fence")
	}
}

// A transaction starting after an idle minute, raced against gate reads:
// none fences, each start beginning a fresh bound. A start that raises the
// count before it stores since is seen busy with the last spell's since.
func TestFenceBeginRacesAReader(t *testing.T) {
	clock := sim.NewTestClock(time.Time{})
	f := &fence{clock: clock, logger: slog.New(slog.DiscardHandler)}
	stop := make(chan struct{})
	var seen atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if f.holds() {
				seen.Add(1)
			}
		}
	})
	oneShot := errors.New("a one-shot call's failure")
	for range 20000 {
		clock.Advance(time.Minute)
		f.begin()
		f.end(context.Background(), oneShot) // neither a commit nor a failure
	}
	close(stop)
	wg.Wait()
	if n := seen.Load(); n > 0 {
		t.Errorf("%d gate reads fenced a transaction just begun", n)
	}
}

// A retrying owner's failure that its own commit followed is not the cause
// of a stall an idle minute later: node_fenced names errNoCommit.
func TestFenceCauseOfAStallAfterARecoveredFailure(t *testing.T) {
	f, clock := newClockFence()
	owner := withRetryingOwner(context.Background())
	f.begin()
	f.end(owner, errStoreDown)
	f.begin()
	f.end(owner, nil)
	clock.Advance(time.Minute)
	f.begin()
	clock.Advance(fenceAfter)
	c, ok := f.condition()
	if !ok || c.Cause != errNoCommit {
		t.Errorf("node_fenced %v naming %v, want errNoCommit", ok, c.Cause)
	}
}

// A one-shot call is outstanding while it runs and never failing, so the
// error it returns is not the cause of the fence: node_fenced names
// errNoCommit when only a one-shot call stalls, and the retrying owner's error
// when one is failing.
func TestFenceCauseOfAOneShot(t *testing.T) {
	errA, errB := errors.New("owner store error"), errors.New("one-shot store error")
	t.Run("one-shot failure after a recovered owner", func(t *testing.T) {
		f, clock := newClockFence()
		owner := withRetryingOwner(context.Background())
		f.begin()
		f.end(owner, errA)
		f.begin()
		f.end(owner, nil)
		f.begin()
		f.end(context.Background(), errB)
		clock.Advance(time.Minute)
		f.begin()
		clock.Advance(fenceAfter + time.Second)
		c, ok := f.condition()
		if !ok || c.Cause != errNoCommit {
			t.Errorf("node_fenced %v naming %v, want errNoCommit", ok, c.Cause)
		}
	})
	t.Run("failure while an owner is failing", func(t *testing.T) {
		f, clock := newClockFence()
		f.begin()
		f.end(withRetryingOwner(context.Background()), errA)
		f.begin()
		f.end(context.Background(), errB)
		clock.Advance(fenceAfter + time.Second)
		c, ok := f.condition()
		if !ok || c.Cause != errA {
			t.Errorf("node_fenced %v naming %v, want the owner's errA", ok, c.Cause)
		}
	})
}

// probe is the store failing behind the fenced views: each write
// transaction records the count the fence holds outstanding while it runs,
// and fails with errStoreDown, as a listing does.
//
// decision: the probe fails every call on cue and embeds no store, since the
// engine's import rule keeps the store out of its internal tests. Its
// success path is the real store's, reached through StoreViews in
// fence_test.go (TestSelfFenceCountsAnAdvancedPhase2AsACommit for Resume).
// Withdraw it if the engine's internal tests may import the store.
type probe struct {
	f    *fence
	seen int64
}

func (p *probe) call() error { p.seen = p.f.outstanding.Load(); return errStoreDown }

type probeExistence struct {
	Existence
	*probe
}

func (x probeExistence) Commit(context.Context, []metadata.PendingExistence, *metadata.MarksWrite) (map[entity.FileID]error, error) {
	return nil, x.call()
}

func (x probeExistence) Remove(context.Context, entity.ShareID, entity.FileID, uint64, metadata.RemoveOp, []metadata.PendingOp, *metadata.MarksWrite) error {
	return x.call()
}

func (x probeExistence) Clone(context.Context, metadata.CloneOp, []metadata.PendingOp) error {
	return x.call()
}

type probeContent struct {
	Content
	*probe
}

func (c probeContent) UnfinishedRemovals(
	context.Context,
	entity.ShareID,
	uint64,
	entity.FileID,
	entity.JournalVersion,
) iter.Seq2[metadata.UnfinishedRemoval, error] {
	return func(yield func(metadata.UnfinishedRemoval, error) bool) {
		yield(metadata.UnfinishedRemoval{}, c.call())
	}
}

func (c probeContent) Resume(
	context.Context,
	entity.ShareID,
	entity.FileID,
	entity.JournalVersion,
) (bool, error) {
	return false, c.call()
}

func (c probeContent) PruneRemovals(context.Context, entity.ShareID, entity.FileID, entity.JournalVersion) error {
	return c.call()
}

type probeLifecycle struct {
	Lifecycle
	*probe
}

func (l probeLifecycle) SyncMarks(context.Context, [16]byte) ([]entity.SyncMark, metadata.OpenGen, error) {
	return nil, 0, l.call()
}

func (l probeLifecycle) RaiseVersionLimits(context.Context, map[entity.ShareID]entity.JournalVersion) error {
	return l.call()
}

func (l probeLifecycle) RaiseAtStart(context.Context, []entity.ShardID) (map[entity.ShardID]uint64, error) {
	return nil, l.call()
}

func (l probeLifecycle) RaiseAtAttach(context.Context, entity.ShardID) (uint64, error) {
	return 0, l.call()
}

// fencedCalls is every write transaction the fenced views wrap, each called
// once through its view.
var fencedCalls = map[string]func(ctx context.Context, p *probe) error{
	"Existence.Commit": func(ctx context.Context, p *probe) error {
		_, err := fencedExistence{probeExistence{probe: p}, p.f}.Commit(ctx, nil, &metadata.MarksWrite{Marks: []entity.SyncMark{{}}})
		return err
	},
	"Existence.Remove": func(ctx context.Context, p *probe) error {
		return fencedExistence{probeExistence{probe: p}, p.f}.Remove(ctx, entity.ShareID{}, entity.FileID{}, 0, metadata.RemoveOp{}, nil, nil)
	},
	"Existence.Clone": func(ctx context.Context, p *probe) error {
		return fencedExistence{probeExistence{probe: p}, p.f}.Clone(ctx, metadata.CloneOp{}, nil)
	},
	"Content.Resume": func(ctx context.Context, p *probe) error {
		_, err := fencedContent{probeContent{probe: p}, p.f}.Resume(
			ctx,
			entity.ShareID{},
			entity.FileID{},
			entity.JournalVersion{},
		)
		return err
	},
	"Content.PruneRemovals": func(ctx context.Context, p *probe) error {
		return fencedContent{probeContent{probe: p}, p.f}.PruneRemovals(ctx, entity.ShareID{}, entity.FileID{}, entity.JournalVersion{})
	},
	"Lifecycle.SyncMarks": func(ctx context.Context, p *probe) error {
		_, _, err := fencedLifecycle{probeLifecycle{probe: p}, p.f}.SyncMarks(ctx, [16]byte{})
		return err
	},
	"Lifecycle.RaiseVersionLimits": func(ctx context.Context, p *probe) error {
		return fencedLifecycle{probeLifecycle{probe: p}, p.f}.RaiseVersionLimits(ctx, nil)
	},
	"Lifecycle.RaiseAtStart": func(ctx context.Context, p *probe) error {
		_, err := fencedLifecycle{probeLifecycle{probe: p}, p.f}.RaiseAtStart(ctx, nil)
		return err
	},
	"Lifecycle.RaiseAtAttach": func(ctx context.Context, p *probe) error {
		_, err := fencedLifecycle{probeLifecycle{probe: p}, p.f}.RaiseAtAttach(ctx, 0)
		return err
	},
}

// Every write transaction a view wraps is outstanding while it runs, and a
// retrying owner's call of it failing at the store leaves the node failing.
func TestFenceRecordsEveryWriteTransaction(t *testing.T) {
	for name, call := range fencedCalls {
		t.Run(name, func(t *testing.T) {
			f, _ := newClockFence()
			p := &probe{f: f}
			if err := call(withRetryingOwner(context.Background()), p); !errors.Is(err, errStoreDown) {
				t.Fatalf("the call answered %v, want the store's error", err)
			}
			if p.seen != 1 {
				t.Errorf("%d outstanding while it ran, want 1", p.seen)
			}
			if n, failing := f.outstanding.Load(), f.failing.Load(); n != 0 || failing != 1 {
				t.Errorf("after it: %d outstanding, %d owners failing; want 0 and 1", n, failing)
			}
		})
	}
}

// A retrying owner's error that fails one file or one call is not the
// store's: it ends that owner's failing at the store before it, leaving the
// node not failing. A retrying owner's context is cancelled only when its
// loop stops, so context.Canceled reaches the fence only then.
func TestFenceNotFailingOnACallsOwnError(t *testing.T) {
	// The store refuses a clone of nothing before it reads a key.
	refused := metadata.Existence{}.Clone(context.Background(), metadata.CloneOp{}, nil)
	if !merrs.IsInvalidArgumentError(refused) {
		t.Fatalf("a clone of nothing answered %v, want the store's refusal", refused)
	}
	for name, err := range map[string]error{
		"conflict":          metadata.ErrConflict,
		"refused":           refused,
		"stale":             entity.ErrStale,
		"clone not held":    entity.ErrCloneNotHeld,
		"clone not done":    entity.ErrDelay,
		"open gen moved":    metadata.ErrOpenGenMoved,
		"context cancelled": context.Canceled,
	} {
		t.Run(name, func(t *testing.T) {
			f, _ := newClockFence()
			owner := withRetryingOwner(context.Background())
			f.begin()
			f.end(owner, errStoreDown)
			f.begin()
			f.end(owner, fmt.Errorf("wrapped: %w", err))
			if n := f.failing.Load(); n != 0 {
				t.Errorf("%d owners failing after the latest attempt's own error, want 0", n)
			}
		})
	}
}

// A file refused for a clone not done, which can last until a restart, never
// fences the node, plain or wrapped, and its refusal ends its own failure at
// the store alone: another file still failing there fences.
func TestAFileBehindACloneNeverFencesTheNode(t *testing.T) {
	for name, err := range map[string]error{
		"plain":   entity.ErrDelay,
		"wrapped": fmt.Errorf("phase 1: %w", entity.ErrDelay),
	} {
		t.Run(name, func(t *testing.T) {
			f, clock := newClockFence()
			owner := withRetryingOwner(context.Background())
			behind, other := entity.NewFileID(), entity.NewFileID()
			attempt := func(file entity.FileID, err error) {
				f.begin()
				f.end(owner, err, file)
			}

			for range 3 {
				attempt(behind, err)
				clock.Advance(fenceAfter)

				if f.holds() {
					t.Fatal("the node fenced on a file refused for a clone not done")
				}
			}

			attempt(behind, errStoreDown)
			attempt(other, errStoreDown)
			attempt(behind, err)
			clock.Advance(fenceAfter)

			if !f.holds() {
				t.Error("the node did not fence with another file failing at the store")
			}

			attempt(other, err)

			if f.holds() {
				t.Error("the node still fences once no file fails at the store")
			}
		})
	}
}

// Failing is per owner: one owner's commit, its own failure or its stop
// clears its failing alone, never another's still failing at the store, so
// the node fences fenceAfter after its last commit; and an owner that stops
// while failing leaves an idle node unfenced.
func TestFenceFailingIsPerOwner(t *testing.T) {
	f, clock := newClockFence()
	failer, other := withRetryingOwner(context.Background()), withRetryingOwner(context.Background())
	f.begin()
	f.end(failer, errStoreDown)
	for _, err := range []error{metadata.ErrConflict, nil} {
		f.begin()
		f.end(other, err)
	}
	f.release(ownerOf(other))
	if n := f.failing.Load(); n != 1 {
		t.Fatalf("%d owners failing, want the failing owner's 1", n)
	}
	clock.Advance(fenceAfter)
	if !f.holds() {
		t.Fatal("not fenced fenceAfter after the last commit, an owner failing throughout")
	}
	f.release(ownerOf(failer))
	if f.holds() {
		t.Error("the node fenced once its failing owner stopped")
	}
	if n := f.failing.Load(); n != 0 {
		t.Errorf("%d owners failing once the failing owner stopped, want 0", n)
	}
}

// endedBy are the ways a retrying owner's store call can end on its context:
// its caller's cancel, its caller's deadline, and the conflict bound's cut.
var endedBy = []struct {
	name   string
	ctx    func(context.Context) (context.Context, context.CancelFunc)
	caller bool // the caller's own context ended it, not the bound
}{
	{"cancelled", func(ctx context.Context) (context.Context, context.CancelFunc) {
		c, cancel := context.WithCancel(ctx)
		cancel()
		return c, cancel
	}, true},
	{"past its caller's deadline", func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithDeadline(ctx, time.Time{})
	}, true},
	{"cut by the conflict bound", (&Engine{}).bounded, false}, // a bound of zero cuts at once
}

// A call its caller's own context ended fails nothing: an owner not failing
// stays so. The conflict bound's cut is the store's and fails the owner.
func TestFenceCallerEndedFailsNothing(t *testing.T) {
	for _, tc := range endedBy {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := newClockFence()
			ctx, cancel := tc.ctx(withRetryingOwner(context.Background()))
			defer cancel()
			<-ctx.Done()
			f.begin()
			f.end(ctx, ctx.Err(), entity.NewFileID())
			if got, want := f.failing.Load() > 0, !tc.caller; got != want {
				t.Errorf("owner failing after a call %s: %v, want %v", tc.name, got, want)
			}
		})
	}
}

// A file failing at the store, then a retry of it its caller's own context
// ended: the retry clears nothing, so the node fences fenceAfter after the
// failure. Clearing the call's items on such a retry fences nothing here.
func TestFenceCallerEndedRetryKeepsAFileFailing(t *testing.T) {
	for _, tc := range endedBy {
		t.Run(tc.name, func(t *testing.T) {
			f, clock := newClockFence()
			owner := withRetryingOwner(context.Background())
			file := entity.NewFileID()
			f.begin()
			f.end(owner, errStoreDown, file)
			clock.Advance(10 * time.Second)
			ctx, cancel := tc.ctx(owner)
			defer cancel()
			<-ctx.Done()
			f.begin()
			f.end(ctx, ctx.Err(), file)
			clock.Advance(fenceAfter - 10*time.Second)
			if !f.holds() {
				t.Errorf("a failing file retried %s: not fenced %v after the failure, want fenced", tc.name, fenceAfter)
			}
		})
	}
}
