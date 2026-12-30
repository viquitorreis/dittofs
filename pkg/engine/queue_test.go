package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/health/monitor"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// The names of the two sources, as Stats lists them.
const (
	offloadSource = "offload"
	removalSource = "removal"
)

// workSend is one SetTenant the engine was about to make.
type workSend struct {
	source string
	shard  entity.ShardID
	tenant workqueue.Tenant
}

// workRig is a bubble whose journal's work scheduler a test watches: the
// SetTenant calls the engine makes, in order, and the items its sources run.
type workRig struct {
	*bubble

	fs     *metadatatest.FS
	db     kv.KV           // the store's, for a test to damage a record
	slow   *kvtest.FaultKV // the store's, for a test to delay its transactions
	dog    *monitor.Watchdog
	logs   logRecorder
	shares []engine.Share // the store's shares; a test starts or binds each

	mu    sync.Mutex
	sends []workSend
	ran   []workqueue.Item // what the offload source was handed

	// Set by a test through set: what runs before each SetTenant, after it is
	// recorded, and what holds each run, each Rebuild and each Drop.
	onSend    func(context.Context, workSend)
	onRebuild func(entity.ShardID)
	onRun     func()
	onItems   func(source string, items []workqueue.Item) // onRun, told what the run was handed
	onDropped func()
	removeErr error // what the store's Remove answers, when set
}

// workBubble runs f in a bubble over a store of n shares, its engine built and
// not started. Each edit changes the engine's Deps before it is built.
func workBubble(
	t *testing.T,
	n int,
	f func(t *testing.T, r *workRig),
	edits ...func(*engine.Deps),
) {
	t.Helper()

	fs, faults, slow := slowBubbleFS(t)
	db := newOutsideKV(t, faults)
	shares := []engine.Share{bubbleShare(t, fs)}

	for i := 1; i < n; i++ {
		s := enginetest.AddShare(t, fs.Store, fmt.Sprintf("more%d", i), 1<<30)
		shares = append(shares, s)

		grant := entity.ShareGrant{
			Share:     s.ID,
			Principal: fs.Admin.Principal,
			Access:    entity.AccessAdmin,
		}
		if _, err := fs.Store.ControlPlane().SetGrant(t.Context(), grant, 0); err != nil {
			t.Fatal(err)
		}
	}

	synctest.Test(t, func(t *testing.T) {
		r := &workRig{
			fs:     fs,
			db:     db,
			slow:   slow,
			logs:   newLogRecorder(),
			shares: shares,
		}
		r.bubble = buildBubble(t, fs, nil, append([]func(*engine.Deps){func(d *engine.Deps) {
			r.dog = monitor.NewWatchdog(d.Clock)
			d.Watch = func(loop string) engine.Loop {
				return r.dog.Loop(loop)
			}
			d.Logger = slog.New(r.logs)
			onRemove(r.remove)(d)
		}}, edits...)...)

		r.e.OnWorkTenant(r.sending)
		r.e.OnWorkRun(r.running)
		r.e.OnWorkRebuild(func(s entity.ShardID) {
			if f := hookOf(r, &r.onRebuild); f != nil {
				f(s)
			}
		})
		r.e.OnWorkDropped(func(entity.ShardID) {
			if f := hookOf(r, &r.onDropped); f != nil {
				f()
			}
		})

		// Registered before any gate of f, so it runs once they are open. The
		// bubble's time passes only when all is blocked, so the bound is reached
		// by a Close that hangs and by no other.
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			_ = r.e.Close(ctx)
			r.e.CloseGroupCommits()
		})

		f(t, r)
	})
}

// hookOf reads one of r's hooks.
func hookOf[F any](r *workRig, f *F) F {
	r.mu.Lock()
	defer r.mu.Unlock()

	return *f
}

// set changes r's hooks.
func (r *workRig) set(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()

	f()
}

// remove passes a removal on to the store, unless the test has it fail.
func (r *workRig) remove(
	ctx context.Context,
	next engine.Existence,
	share entity.ShareID,
	file entity.FileID,
	epoch uint64,
	op metadata.RemoveOp,
	pending []metadata.PendingOp,
) error {
	if err := hookOf(r, &r.removeErr); err != nil {
		return err
	}

	return next.Remove(ctx, share, file, epoch, op, pending, nil)
}

func (r *workRig) sending(
	ctx context.Context,
	source string,
	shard entity.ShardID,
	tenant workqueue.Tenant,
) {
	s := workSend{
		source: source,
		shard:  shard,
		tenant: tenant,
	}

	r.mu.Lock()
	r.sends = append(r.sends, s)
	f := r.onSend
	r.mu.Unlock()

	if f != nil {
		f(ctx, s)
	}
}

func (r *workRig) running(_ context.Context, source string, items []workqueue.Item) {
	r.mu.Lock()
	if source == offloadSource {
		r.ran = append(r.ran, items...)
	}

	f, onItems := r.onRun, r.onItems
	r.mu.Unlock()

	if f != nil {
		f()
	}

	if onItems != nil {
		onItems(source, items)
	}
}

// taken is every SetTenant since the last call of it.
func (r *workRig) taken() []workSend {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.sends
	r.sends = nil

	return s
}

// sentTo counts the sends of source for share s.
func sentTo(sends []workSend, source string, s engine.Share) int {
	n := 0

	for _, one := range sends {
		if one.source == source && one.shard == s.Shard {
			n++
		}
	}

	return n
}

// forShare is the sends of share s.
func forShare(sends []workSend, s engine.Share) []workSend {
	var got []workSend

	for _, one := range sends {
		if one.shard == s.Shard {
			got = append(got, one)
		}
	}

	return got
}

// refusedPastTotal reports whether err is the scheduler's refusal of a share
// whose tenant would pass a source's total.
func refusedPastTotal(err error, total int) bool {
	return unavailable(err) && strings.Contains(err.Error(),
		fmt.Sprintf("the reservations would pass its total of %d", total))
}

// delivered is how many times each file of share s reached the offload
// source's Run.
func (r *workRig) delivered(s engine.Share) map[journal.FileID]int {
	r.mu.Lock()
	defer r.mu.Unlock()

	got := map[journal.FileID]int{}

	for _, it := range r.ran {
		if it.Key.Tenant == engine.TenantOf(s.Shard) {
			got[journal.NewFileID(it.Key.ID)]++
		}
	}

	return got
}

// wantDelivered fails unless exactly files of share s reached Run, each once.
func (r *workRig) wantDelivered(
	t *testing.T,
	when string,
	s engine.Share,
	files ...journal.FileID,
) {
	t.Helper()

	synctest.Wait()

	want := map[journal.FileID]int{}
	for _, f := range files {
		want[f] = 1
	}

	if got := r.delivered(s); !maps.Equal(got, want) {
		t.Errorf("%s: %d files of share %d reached the offload run %v, want %v, each once",
			when, len(got), s.Shard, got, want)
	}
}

// wantKeys fails unless the offload source was handed exactly keys, in order.
func (r *workRig) wantKeys(t *testing.T, when string, keys ...workqueue.Key) {
	t.Helper()

	synctest.Wait()

	r.mu.Lock()
	defer r.mu.Unlock()

	got := make([]workqueue.Key, 0, len(r.ran))
	for _, it := range r.ran {
		got = append(got, it.Key)
	}

	if !slices.Equal(got, keys) {
		t.Errorf("%s: the offload run was handed keys %+v, want %+v", when, got, keys)
	}
}

// work is the shards of source in the journal's Stats.
func (r *workRig) work(source string) []entity.ShardID {
	return slices.Sorted(maps.Keys(r.e.Stats().Journals[bubbleDevice].Work[source]))
}

// wantWork fails unless source holds exactly the shards of shares.
func (r *workRig) wantWork(t *testing.T, when, source string, shares ...engine.Share) {
	t.Helper()

	var want []entity.ShardID
	for _, s := range shares {
		want = append(want, s.Shard)
	}

	slices.Sort(want)

	if got := r.work(source); !slices.Equal(got, want) {
		t.Errorf("%s: the shards of the %s source are %v, want %v", when, source, got, want)
	}
}

// wantBoth is wantWork for both sources.
func (r *workRig) wantBoth(t *testing.T, when string, shares ...engine.Share) {
	t.Helper()

	r.wantWork(t, when, offloadSource, shares...)
	r.wantWork(t, when, removalSource, shares...)
}

// create makes a file in share s.
func (r *workRig) create(t *testing.T, s engine.Share) entity.FileID {
	t.Helper()

	sh, _, err := r.fs.Store.ShareIndex().Share(context.Background(), s.ID)
	if err != nil {
		t.Fatal(err)
	}

	_, made := r.fs.Create(t, r.fs.Admin, entity.NewHandle(s.ID, sh.Root),
		entity.NewFileID().String(), metadata.Regular(0o644))

	return made.ID
}

// dirty leaves n files of share s, which no handle holds open, with a byte in
// the journal that is not offloaded. The store has no record of them, as a
// rebuild reads the journal alone.
func (r *workRig) dirty(t *testing.T, s engine.Share, n int) []journal.FileID {
	t.Helper()

	h, err := r.rec.FakeJournal.Share(s.Tag, 0, journal.Version{})
	if err != nil {
		t.Fatal(err)
	}

	files := make([]journal.FileID, 0, n)

	for range n {
		f := journal.NewFileID(entity.NewFileID())
		if _, err := h.WriteAt(context.Background(), f, 0, []byte("x"), 0); err != nil {
			t.Fatal(err)
		}

		files = append(files, f)
	}

	if err := h.Close(); err != nil {
		t.Fatal(err)
	}

	return files
}

// start starts the engine with shares.
func (r *workRig) start(t *testing.T, shares ...engine.Share) {
	t.Helper()

	if err := r.e.Start(context.Background(), shares); err != nil {
		t.Fatalf("Start = %v", err)
	}
}

// startRefused starts the engine with shares over a journal refused as
// unsuitable; attachLate then opens it.
func (r *workRig) startRefused(t *testing.T, shares ...engine.Share) {
	t.Helper()

	r.openFn = func(context.Context) (engine.Journal, error) {
		return nil, unsuitable()
	}

	r.start(t, shares...)
	synctest.Wait()

	r.openFn = nil
}

// attachLate runs the retried open, up to where a hook holds it.
func (r *workRig) attachLate() {
	r.clock.Advance(retryEvery)
	synctest.Wait()
}

// async runs call in a goroutine, up to where it blocks.
func async(call func() error) <-chan error {
	out := make(chan error, 1)

	go func() {
		out <- call()
	}()

	synctest.Wait()

	return out
}

// returned is what an async call answers. The bubble's time passes only while
// everything in it is blocked, so its bound is met only by a call that hangs.
func returned(t *testing.T, what string, out <-chan error) error {
	t.Helper()

	select {
	case err := <-out:
		return err
	case <-time.After(time.Minute):
		t.Fatalf("%s never returned", what)

		return nil
	}
}

// heldSend holds the first SetTenant match picks at the gate it returns, until
// the gate is opened or the send's ctx ends.
func (r *workRig) heldSend(t *testing.T, match func(workSend) bool) (*gate, *workSend) {
	t.Helper()

	g := newGate(t)
	held := &workSend{}

	// Not a sync.Once, whose Do would hold every later send too.
	var entered atomic.Bool

	r.set(func() {
		r.onSend = func(ctx context.Context, s workSend) {
			if !match(s) || entered.Swap(true) {
				return
			}

			*held = s

			close(g.entered)

			select {
			case <-g.release:
			case <-ctx.Done():
			}
		}
	})

	return g, held
}

// reachedGate fails unless a call waits at g.
func reachedGate(t *testing.T, what string, g *gate) {
	t.Helper()
	synctest.Wait()

	select {
	case <-g.entered:
	default:
		t.Fatalf("%s was never reached", what)
	}
}

// ofShare picks the sends for share s.
func ofShare(s engine.Share) func(workSend) bool {
	return func(one workSend) bool {
		return one.shard == s.Shard
	}
}

// byShard is the share of r on shard, and the others.
func (r *workRig) byShard(
	shard entity.ShardID,
	among []engine.Share,
) (engine.Share, []engine.Share) {
	i := slices.IndexFunc(among, func(s engine.Share) bool {
		return s.Shard == shard
	})

	return among[i], slices.Delete(slices.Clone(among), i, i+1)
}

// pass moves the clock d on in steps the scheduler's heartbeat reports in.
func (r *workRig) pass(d time.Duration) {
	for ; d > 0; d -= 30 * time.Second {
		r.clock.Advance(30 * time.Second)
		synctest.Wait()
	}
}

// drop unbinds and drops share s.
func (r *workRig) drop(s engine.Share) error {
	if err := r.e.Unbind(context.Background(), s.ID, false); err != nil {
		return err
	}

	return r.e.Drop(context.Background(), s.ID, s.Tag)
}

// wantTruncateDone truncates a file of share s and waits for its removal to be
// pruned, which leaves no record of it in the store.
func (r *workRig) wantTruncateDone(t *testing.T, s engine.Share) {
	t.Helper()

	ctx := context.Background()
	f := r.create(t, s)

	opts := engine.WriteOpts{
		Done: func() {
		},
	}
	if _, err := r.e.Write(ctx, s.ID, f, 0, []byte("12345678"), opts); err != nil {
		t.Fatal(err)
	}

	if err := r.e.CommitExistence(ctx, s.ID, f); err != nil {
		t.Fatal(err)
	}

	if err := r.e.Truncate(ctx, s.ID, f, 4); err != nil {
		t.Fatal(err)
	}

	synctest.Wait()

	for one, err := range r.fs.Store.Content().UnfinishedRemovals(
		ctx,
		s.ID,
		uint64(s.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatal(err)
		}

		if one.File == f {
			t.Error("the truncate's removal is still unfinished")
		}
	}
}

// A bound share is in both sources under its own shard, and a dropped one in
// neither. The share has no dirty file, so none of its runs is in flight,
// which would keep its figures until it ends.
func TestAShareIsInBothSourcesUntilItsDrop(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		r.start(t)

		if err := r.e.Bind(context.Background(), r.shares[0]); err != nil {
			t.Fatal(err)
		}

		r.wantBoth(t, "bound", r.shares[0])

		if err := r.drop(r.shares[0]); err != nil {
			t.Fatal(err)
		}

		r.wantBoth(t, "dropped")
	})
}

// Start hands no file to a run before every share it serves is in the
// scheduler (RFC 8 §6.1), and then each share's. "Second" is the share the
// engine adds second.
func TestStartDispatchesOnlyOnceEveryShareIsIn(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		a, b := r.dirty(t, r.shares[0], 1), r.dirty(t, r.shares[1], 1)

		var first *entity.ShardID

		g, _ := r.heldSend(t, func(s workSend) bool {
			if first == nil {
				first = &s.shard
			}

			return s.shard != *first
		})

		started := async(func() error {
			return r.e.Start(context.Background(), r.shares)
		})

		reachedGate(t, "the second share's add", g)
		r.wantDelivered(t, "the second share's add held", r.shares[0])
		r.wantDelivered(t, "the second share's add held", r.shares[1])

		g.open()

		if err := returned(t, "Start", started); err != nil {
			t.Fatalf("Start = %v", err)
		}

		r.wantDelivered(t, "started", r.shares[0], a...)
		r.wantDelivered(t, "started", r.shares[1], b...)
	})
}

// A journal opened late runs its shares' work, and no sooner than each of them
// is in its scheduler, but for one a Bind is already adding: a share bound
// meanwhile does not start it.
func TestALateAttachDispatchesOnlyOnceItsSharesAreIn(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		late, bound := r.shares[0], r.shares[1]
		a, b := r.dirty(t, late, 1), r.dirty(t, bound, 1)

		r.startRefused(t, late)

		g, _ := r.heldSend(t, ofShare(late))

		r.attachLate()
		reachedGate(t, "the late attach's add", g)

		binding := async(func() error {
			return r.e.Bind(context.Background(), bound)
		})
		if err := returned(t, "Bind", binding); err != nil {
			t.Fatalf("Bind during the late attach's add = %v", err)
		}

		r.wantDelivered(t, "the late attach's add held", late)
		r.wantDelivered(t, "the late attach's add held", bound)

		g.open()
		r.wantDelivered(t, "attached", late, a...)
		r.wantDelivered(t, "attached", bound, b...)
		r.wantTruncateDone(t, late)
	})
}

// The first share a running engine binds on a journal starts its scheduler:
// its dirty file is handed to a run, a truncate ends, and the loop turns.
func TestTheFirstShareBoundStartsTheScheduler(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		r.start(t)

		files := r.dirty(t, r.shares[0], 1)

		if err := r.e.Bind(context.Background(), r.shares[0]); err != nil {
			t.Fatal(err)
		}

		r.wantDelivered(t, "bound", r.shares[0], files...)
		r.wantTruncateDone(t, r.shares[0])
		r.pass(2 * time.Minute)

		if !r.dog.Live() {
			t.Error("the scheduler's loop stalled with nothing to do")
		}
	})
}

// changedRetry is the settings of the bubble's engine with other retry bounds,
// and the tenant every share is then sent to each source as: a removal waits at
// most 10 s between two tries.
func changedRetry() (engine.Settings, map[string]workqueue.Tenant) {
	s := enginetest.Settings
	s.OffloadRetryMin, s.OffloadRetryMax = 2*time.Second, 2*time.Minute

	return s, map[string]workqueue.Tenant{
		offloadSource: {
			Weight:     1,
			BackoffMin: s.OffloadRetryMin,
			BackoffMax: s.OffloadRetryMax,
		},
		removalSource: {
			Weight:     1,
			BackoffMin: s.OffloadRetryMin,
			BackoffMax: 10 * time.Second,
		},
	}
}

// An Apply after a Drop cancelled its share's work does not bring the share
// back into the scheduler, though its handle is still open.
func TestAnApplyDuringADropLeavesTheShareOut(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		gone, live := r.shares[0], r.shares[1]

		r.start(t, r.shares...)

		g := newGate(t)

		r.set(func() {
			r.onDropped = func() {
				close(g.entered)
				<-g.release
			}
		})

		dropped := async(func() error {
			return r.drop(gone)
		})

		reachedGate(t, "the Drop's cancel", g)

		if got := r.ev.list(); len(got) != 0 {
			t.Fatalf("closes %v before the Drop closed the handle, want none", got)
		}

		r.taken()

		settings, _ := changedRetry()
		applied := async(func() error {
			return r.e.Apply(settings)
		})

		if err := returned(t, "Apply", applied); err != nil {
			t.Fatal(err)
		}

		sends := r.taken()

		for _, source := range []string{offloadSource, removalSource} {
			if n := sentTo(sends, source, live); n != 1 {
				t.Errorf("%d sends to %s for the live share, want 1", n, source)
			}

			if n := sentTo(sends, source, gone); n != 0 {
				t.Errorf("%d sends to %s for the dropped share, want none", n, source)
			}
		}

		g.open()

		if err := returned(t, "Drop", dropped); err != nil {
			t.Fatalf("Drop = %v", err)
		}

		r.wantBoth(t, "dropped", live)
	})
}

// A share dropped while a late attach adds it is not left in the scheduler,
// and the add that lost to the Drop is reported as no failure.
func TestADropDuringALateAttachsAddLeavesNoTenant(t *testing.T) {
	beforeAdd := func(t *testing.T, r *workRig) (*gate, *entity.ShardID) {
		g, held := r.heldSend(t, func(workSend) bool {
			return true
		})

		return g, &held.shard
	}

	for _, c := range []struct {
		name string
		// waiting drops the share whose add has not begun, not the held one.
		waiting bool
		hold    func(t *testing.T, r *workRig) (*gate, *entity.ShardID)
	}{
		{"before the add", false, beforeAdd},
		{"while the other share's add is held", true, beforeAdd},
		{"inside the rebuild", false, func(t *testing.T, r *workRig) (*gate, *entity.ShardID) {
			g := newGate(t)
			held := new(entity.ShardID)

			var once sync.Once

			r.set(func() {
				r.onRebuild = func(s entity.ShardID) {
					once.Do(func() {
						*held = s

						close(g.entered)
						<-g.release
					})
				}
			})

			return g, held
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			workBubble(t, 2, func(t *testing.T, r *workRig) {
				r.startRefused(t, r.shares...)

				g, held := c.hold(t, r)

				r.attachLate()
				reachedGate(t, "the late attach's add", g)

				gone, others := r.byShard(*held, r.shares)
				if c.waiting {
					gone, others = others[0], []engine.Share{gone}
				}

				if err := returned(t, "Drop", async(func() error {
					return r.drop(gone)
				})); err != nil {
					t.Fatalf("Drop during the add = %v", err)
				}

				r.taken()
				g.open()
				synctest.Wait()
				r.wantBoth(t, "the add released", others...)

				// Even one cancelled right after runs a rebuild of the share.
				sends := r.taken()

				for _, source := range []string{offloadSource, removalSource} {
					if n := sentTo(sends, source, gone); n != 0 {
						t.Errorf("%d adds to %s after the Drop, want 0", n, source)
					}
				}

				for _, rec := range r.logs.records() {
					if rec.Level >= slog.LevelError {
						t.Errorf("logged %q at Error for a share that was dropped", rec.Message)
					}
				}
			})
		})
	}
}

// An Apply sends each share's new retry bounds to both sources, and the same
// settings again send nothing.
func TestApplySendsNewRetryBoundsOnce(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		r.start(t, r.shares...)
		r.taken()

		settings, want := changedRetry()
		if err := r.e.Apply(settings); err != nil {
			t.Fatal(err)
		}

		sends := r.taken()

		for _, s := range r.shares {
			for _, source := range []string{offloadSource, removalSource} {
				if n := sentTo(sends, source, s); n != 1 {
					t.Errorf("%d sends to %s for shard %d, want 1", n, source, s.Shard)
				}
			}
		}

		for _, s := range sends {
			if s.tenant != want[s.source] {
				t.Errorf("sent %+v to %s, want %+v", s.tenant, s.source, want[s.source])
			}
		}

		if err := r.e.Apply(settings); err != nil {
			t.Fatal(err)
		}

		if again := r.taken(); len(again) != 0 {
			t.Errorf("the same settings sent %v, want nothing", again)
		}
	})
}

// An Apply while a Bind adds its share waits for nothing and leaves that share
// to the Bind, which then sends the new bounds itself.
func TestAnApplyDuringABindsAddReachesItsShare(t *testing.T) {
	for _, c := range []struct {
		name string
		hold func(t *testing.T, r *workRig, s engine.Share) *gate
	}{
		{"before the add", func(t *testing.T, r *workRig, s engine.Share) *gate {
			g, _ := r.heldSend(t, ofShare(s))

			return g
		}},
		{"inside the rebuild", func(t *testing.T, r *workRig, _ engine.Share) *gate {
			g := newGate(t)

			r.set(func() {
				r.onRebuild = func(entity.ShardID) {
					close(g.entered)
					<-g.release
				}
			})

			return g
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			workBubble(t, 2, func(t *testing.T, r *workRig) {
				live, bound := r.shares[0], r.shares[1]

				r.start(t, live)

				g := c.hold(t, r, bound)

				binding := async(func() error {
					return r.e.Bind(context.Background(), bound)
				})

				reachedGate(t, "the Bind's add", g)
				r.taken()

				settings, want := changedRetry()

				applied := async(func() error {
					return r.e.Apply(settings)
				})

				if err := returned(t, "Apply", applied); err != nil {
					t.Fatal(err)
				}

				sends := r.taken()

				for _, source := range []string{offloadSource, removalSource} {
					if n := sentTo(sends, source, live); n != 1 {
						t.Errorf("%d sends to %s for the share already in, want 1", n, source)
					}

					if n := sentTo(sends, source, bound); n != 0 {
						t.Errorf("%d sends to %s for the share being added, want none", n, source)
					}
				}

				g.open()

				if err := returned(t, "Bind", binding); err != nil {
					t.Fatalf("Bind = %v", err)
				}

				last := map[string]workqueue.Tenant{}
				for _, s := range r.taken() {
					last[s.source] = s.tenant
				}

				for _, source := range []string{offloadSource, removalSource} {
					if last[source] != want[source] {
						t.Errorf("the last send to %s was %+v, want %+v",
							source, last[source], want[source])
					}
				}
			})
		})
	}
}

// A Close that joined the scheduler closes its loop, so the watchdog does not
// take a stopped engine for a stalled one.
func TestACleanCloseClosesTheSchedulersLoop(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		r.start(t, r.shares...)

		if err := r.e.Close(context.Background()); err != nil {
			t.Fatalf("Close = %v", err)
		}

		r.pass(2 * time.Minute)

		if !r.dog.Live() {
			t.Error("the watchdog waits for the loop of a closed engine")
		}
	})
}

// A run that never returns holds Close to its stop bound, which then names the
// work queue and leaves the journal open under the run. The loop stays with
// the watchdog, so the node is not live until a later Close joins the run.
func TestACloseThatGivesUpOnARunFailsLivenessUntilItEnds(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		r.dirty(t, r.shares[0], 1)

		g := newGate(t)

		r.set(func() {
			r.onRun = func() {
				close(g.entered)
				<-g.release
			}
		})

		r.start(t, r.shares...)
		reachedGate(t, "the run", g)

		closed := closing(r.e, context.Background())

		synctest.Wait()
		r.clock.Advance(engine.StopBoundDefault)

		err := returned(t, "Close", closed)
		if !unavailable(err) || !strings.Contains(err.Error(), "the work queue") {
			t.Errorf("Close = %v, want ErrUnavailable naming the work queue", err)
		}

		if got := r.ev.list(); len(got) != 0 {
			t.Errorf("closes %v under a run that still holds the journal, want none", got)
		}

		r.pass(2 * time.Minute)

		if r.dog.Live() {
			t.Error("live with a run held past a Close that gave up")
		}

		g.open()
		synctest.Wait()

		if err := returned(t, "the second Close", closing(r.e, context.Background())); err != nil {
			t.Errorf("Close once the run ended = %v, want nil", err)
		}

		if got := r.ev.list(); !slices.Contains(got, "journal close") {
			t.Errorf("closes %v once the run ended, want the journal's", got)
		}

		r.pass(2 * time.Minute)

		if !r.dog.Live() {
			t.Error("not live once the second Close joined the run")
		}
	})
}

// Each source is registered with its own limits (RFC 8 §6.1), and Stats
// reports them.
func TestTheSourcesLimits(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		r.start(t, r.shares...)

		want := map[string]workqueue.Limits{
			offloadSource: {
				Batch:       64,
				Concurrency: 4,
				Weight:      1,
				Total:       131072,
				RunTimeout:  5 * time.Minute,
			},
			removalSource: {
				Batch:       1,
				Concurrency: 4,
				Weight:      1,
				Total:       131072,
				RunTimeout:  time.Minute,
			},
		}

		if got := r.e.Stats().Journals[bubbleDevice].WorkLimits; !maps.Equal(got, want) {
			t.Errorf("WorkLimits = %+v, want %+v", got, want)
		}
	})
}

// A shard is a tenant as its four bytes, big endian, in the last four of
// sixteen, and is read back from there.
func TestAShardsTenant(t *testing.T) {
	for _, c := range []struct {
		shard entity.ShardID
		want  workqueue.TenantID
	}{
		{0, workqueue.TenantID{}},
		{1, workqueue.TenantID{15: 1}},
		{0x01020304, workqueue.TenantID{12: 1, 13: 2, 14: 3, 15: 4}},
		{1<<32 - 1, workqueue.TenantID{12: 0xff, 13: 0xff, 14: 0xff, 15: 0xff}},
	} {
		got := engine.TenantOf(c.shard)
		if got != c.want {
			t.Errorf("tenant of shard %#x = %x, want %x", c.shard, got, c.want)
		}

		if back := engine.ShardOf(got); back != c.shard {
			t.Errorf("shard of %x = %#x, want %#x", got, back, c.shard)
		}
	}
}

// A piece of work's key is its shard, its kind and its file: two that differ in
// any of them are two entries, and the rebuild's key of a file is that one.
func TestAWorkKey(t *testing.T) {
	const other = engine.KindOffload + 1

	f, g := entity.NewFileID(), entity.NewFileID()

	for _, c := range []struct {
		name  string
		shard entity.ShardID
		kind  uint8
		file  entity.FileID
		want  workqueue.Key
	}{
		{"offload", 7, engine.KindOffload, f, workqueue.Key{
			Tenant: engine.TenantOf(7),
			Kind:   1,
			ID:     f,
		}},
		{"another kind", 7, other, f, workqueue.Key{
			Tenant: engine.TenantOf(7),
			Kind:   2,
			ID:     f,
		}},
		{"another file", 7, engine.KindOffload, g, workqueue.Key{
			Tenant: engine.TenantOf(7),
			Kind:   1,
			ID:     g,
		}},
		{"another shard", 8, engine.KindOffload, f, workqueue.Key{
			Tenant: engine.TenantOf(8),
			Kind:   1,
			ID:     f,
		}},
	} {
		if got := engine.WorkKey(c.shard, c.kind, c.file); got != c.want {
			t.Errorf("%s: key = %+v, want %+v", c.name, got, c.want)
		}
	}

	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		file := r.dirty(t, s, 1)[0]
		r.start(t, s)

		r.wantKeys(t, "rebuild", engine.WorkKey(s.Shard, engine.KindOffload, file.Bytes()))
	})
}

// A start hands the offload source each file the journal holds dirty once, and
// no file already offloaded.
func TestAStartOffersEveryDirtyFileOnce(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		dirty, clean := r.dirty(t, s, 1000), r.dirty(t, s, 10)

		h, err := r.rec.FakeJournal.Share(s.Tag, 0, journal.Version{})
		if err != nil {
			t.Fatal(err)
		}

		for _, f := range clean {
			err := h.OffloadMany(context.Background(),
				[]journal.Capture{{ID: f, Through: journal.Version{Counter: unitLimit}}}, 0, 0,
				func(
					_ context.Context,
					_ []journal.Offer,
					report func(journal.FileID, []journal.Extent) error,
				) error {
					return report(f, []journal.Extent{{Off: 0, Len: 1}})
				})
			if err != nil {
				t.Fatal(err)
			}
		}

		if err := h.Close(); err != nil {
			t.Fatal(err)
		}

		r.start(t, s)
		r.wantDelivered(t, "started", s, dirty...)
	})
}

// A share's rebuild offers its own files, under its own shard, and none of a
// share the journal holds files of that is not bound.
func TestARebuildOffersItsOwnSharesFiles(t *testing.T) {
	t.Run("one share bound", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			a := r.dirty(t, r.shares[0], 2)
			r.dirty(t, r.shares[1], 3)

			r.start(t, r.shares[0])
			r.wantDelivered(t, "started", r.shares[0], a...)
			r.wantDelivered(t, "started", r.shares[1])
		})
	})

	t.Run("both bound", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			a, b := r.dirty(t, r.shares[0], 2), r.dirty(t, r.shares[1], 3)

			r.start(t, r.shares...)
			r.wantDelivered(t, "started", r.shares[0], a...)
			r.wantDelivered(t, "started", r.shares[1], b...)
		})
	})
}

// Stats reports a share's work as its scheduler counts it: a full batch and one
// file more are two runs, and nothing is left of them once they end.
func TestStatsReportsASharesWork(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		r.dirty(t, s, 65)

		release := newGate(t)

		r.set(func() {
			r.onRun = func() {
				<-release.release
			}
		})

		r.start(t, s)
		synctest.Wait()

		got := r.e.Stats().Journals[bubbleDevice].Work[offloadSource][s.Shard]
		if got.Running != 65 || got.Runs != 2 || got.Pending != 0 {
			t.Errorf("held: running %d in %d runs, pending %d; want 65 in 2 runs, pending 0",
				got.Running, got.Runs, got.Pending)
		}

		r.clock.Advance(time.Second)
		release.open()
		synctest.Wait()

		got = r.e.Stats().Journals[bubbleDevice].Work[offloadSource][s.Shard]
		if got.Running != 0 || got.Runs != 0 || got.Pending != 0 || got.Backoff != 0 {
			t.Errorf("released: %+v, want nothing left", got)
		}

		if !got.LastDone.Equal(r.clock.Now()) {
			t.Errorf("last done at %v, want the clock's %v", got.LastDone, r.clock.Now())
		}
	})
}

// A Bind whose caller gives up while its share is added ends as if it had not:
// the share is served by then, so its files must be offered.
func TestACallersCancelDoesNotEndABindsAdd(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		r.start(t)

		files := r.dirty(t, s, 2)
		g := newGate(t)

		r.set(func() {
			r.onSend = func(context.Context, workSend) {
				g.once.Do(func() {
					close(g.entered)
				})
				<-g.release
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		binding := async(func() error {
			return r.e.Bind(ctx, s)
		})

		reachedGate(t, "the Bind's add", g)
		cancel()
		close(g.release)

		if err := returned(t, "Bind", binding); err != nil {
			t.Errorf("Bind = %v, want nil once its share is served", err)
		}

		r.wantBoth(t, "bound", s)
		r.wantDelivered(t, "bound", s, files...)
	})
}

// A Close ends the add it finds under way at once, rather than wait for it up
// to the stop bound, and the call that made the add reports the engine closed.
func TestACloseEndsAnAddUnderWay(t *testing.T) {
	for name, call := range map[string]func(r *workRig) error{
		"Bind": func(r *workRig) error {
			return r.e.Bind(context.Background(), r.shares[0])
		},
		"Start": func(r *workRig) error {
			return r.e.Start(context.Background(), r.shares)
		},
	} {
		t.Run(name, func(t *testing.T) {
			workBubble(t, 1, func(t *testing.T, r *workRig) {
				// A Bind reports the Close even with no file to offer, where
				// the add itself answers nil. A Start's add is cut only when
				// a file was left.
				if name == "Bind" {
					r.start(t)
				} else {
					r.dirty(t, r.shares[0], 1)
				}

				g, _ := r.heldSend(t, func(workSend) bool {
					return true
				})

				adding := async(func() error {
					return call(r)
				})

				reachedGate(t, "the add", g)

				// The clock stands still, so Close has no bound to give up at.
				if err := returned(t, "Close", closing(r.e, context.Background())); err != nil {
					t.Errorf("Close = %v, want nil", err)
				}

				if err := returned(t, name, adding); !unavailable(err) {
					t.Errorf("%s = %v, want ErrUnavailable from a closed engine", name, err)
				}
			})
		})
	}
}

// writeByte writes one byte to a new file of share s and answers the file.
func (r *workRig) writeByte(t *testing.T, s engine.Share) (journal.FileID, error) {
	t.Helper()

	opts := engine.WriteOpts{
		Done: func() {
		},
	}
	id := r.create(t, s)
	_, err := r.e.Write(context.Background(), s.ID, id, 0, []byte("x"), opts)

	return journal.NewFileID(id), err
}

// A Bind whose share one source refused answers the scheduler's error with
// the share served and the other source's work running, and a second Bind
// makes the missing add once the source has room.
func TestASecondBindMakesAFailedAdd(t *testing.T) {
	for _, c := range []struct {
		fails, keeps   string
		offload, remov int
	}{
		{removalSource, offloadSource, 3, 2},
		{offloadSource, removalSource, 2, 3},
	} {
		t.Run(c.fails, func(t *testing.T) {
			workBubble(t, 3, func(t *testing.T, r *workRig) {
				fillers, s := r.shares[:2], r.shares[2]
				r.e.SetWorkTotals(c.offload, c.remov)
				r.start(t, fillers...)

				files := r.dirty(t, s, 1)

				err := r.e.Bind(context.Background(), s)
				if !refusedPastTotal(err, 2) {
					t.Fatalf("Bind = %v, want ErrUnavailable and the scheduler's refusal", err)
				}

				r.wantWork(t, "after the failed add", c.fails, fillers...)
				r.wantWork(t, "after the failed add", c.keeps, r.shares...)

				if c.keeps == offloadSource {
					r.wantDelivered(t, "after the failed add", s, files...)
				} else {
					r.wantDelivered(t, "after the failed add", s)
				}

				written, err := r.writeByte(t, s)
				if err != nil {
					t.Errorf("write to the served share = %v", err)
				}

				for _, filler := range fillers {
					if err := r.drop(filler); err != nil {
						t.Fatalf("drop of the other share = %v", err)
					}
				}

				if err := r.e.Bind(context.Background(), s); err != nil {
					t.Fatalf("the second Bind = %v", err)
				}

				r.wantBoth(t, "after the second Bind", s)

				// Only the source whose add failed runs its Rebuild again, so
				// the file written after the first Bind reaches it alone.
				if c.fails == offloadSource {
					r.wantDelivered(t, "after the second Bind", s, files[0], written)
				} else {
					r.wantDelivered(t, "after the second Bind", s, files[0])
				}
			})
		})
	}
}

// The source that took a share follows an Apply while the other one's add
// waits for a Bind, and once both are in, a Bind adds nothing.
func TestAHalfAddedShareFollowsApply(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		filler, s := r.shares[0], r.shares[1]
		r.e.SetWorkTotals(2, 1)
		r.start(t, filler)

		if err := r.e.Bind(context.Background(), s); !refusedPastTotal(err, 1) {
			t.Fatalf("Bind = %v, want the scheduler's refusal", err)
		}

		r.taken()

		settings, want := changedRetry()
		if err := r.e.Apply(settings); err != nil {
			t.Fatal(err)
		}

		sent := workSend{
			source: offloadSource,
			shard:  s.Shard,
			tenant: want[offloadSource],
		}
		if got := forShare(r.taken(), s); !slices.Equal(got, []workSend{sent}) {
			t.Errorf("Apply sent the half-added share %v, want only %v", got, sent)
		}

		if err := r.drop(filler); err != nil {
			t.Fatalf("drop of the other share = %v", err)
		}

		if err := r.e.Bind(context.Background(), s); err != nil {
			t.Fatalf("the second Bind = %v", err)
		}

		sent.source, sent.tenant = removalSource, want[removalSource]
		if got := r.taken(); !slices.Equal(got, []workSend{sent}) {
			t.Errorf("the second Bind sent %v, want only %v", got, sent)
		}

		if err := r.e.Bind(context.Background(), s); err != nil {
			t.Fatalf("the third Bind = %v", err)
		}

		if got := r.taken(); len(got) != 0 {
			t.Errorf("a Bind of a share in both sources sent %v, want nothing", got)
		}
	})
}

// While one call adds a share, a Bind of it and a Drop answer retry-later, so
// each source is added once and no caller is told the share is in before it
// is.
func TestALifecycleCallDuringAnAddAnswersRetryLater(t *testing.T) {
	delayed := func(t *testing.T, r *workRig, what string, call func() error) {
		t.Helper()

		var d *vfserr.Delay
		if err := returned(t, what, async(call)); !errors.As(err, &d) {
			t.Errorf("%s during the add = %v, want ErrDelay", what, err)
		}
	}

	t.Run("a repeated Bind", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			filler, s := r.shares[0], r.shares[1]
			r.e.SetWorkTotals(2, 1)
			r.start(t, filler)

			if err := r.e.Bind(context.Background(), s); !refusedPastTotal(err, 1) {
				t.Fatalf("Bind = %v, want the scheduler's refusal", err)
			}

			r.taken()

			if err := r.drop(filler); err != nil {
				t.Fatalf("drop of the other share = %v", err)
			}

			g, _ := r.heldSend(t, ofShare(s))

			mending := async(func() error {
				return r.e.Bind(context.Background(), s)
			})

			reachedGate(t, "the repeated add", g)
			delayed(t, r, "Bind", func() error {
				return r.e.Bind(context.Background(), s)
			})
			delayed(t, r, "Drop", func() error {
				return r.e.Drop(context.Background(), s.ID, s.Tag)
			})

			g.open()

			if err := returned(t, "the repeated Bind", mending); err != nil {
				t.Errorf("the repeated Bind = %v", err)
			}

			if got := r.taken(); len(got) != 1 {
				t.Errorf("sent %v, want the one missing add", got)
			}

			if err := returned(t, "Drop", async(func() error {
				return r.drop(s)
			})); err != nil {
				t.Errorf("Drop once the repeated Bind returned = %v", err)
			}
		})
	})

	t.Run("a Start", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			g, _ := r.heldSend(t, func(workSend) bool {
				return true
			})

			started := async(func() error {
				return r.e.Start(context.Background(), r.shares)
			})

			reachedGate(t, "Start's first add", g)

			// The share whose add is held, and the one not reached yet.
			for _, s := range r.shares {
				delayed(t, r, "Bind", func() error {
					return r.e.Bind(context.Background(), s)
				})
				delayed(t, r, "Drop", func() error {
					return r.e.Drop(context.Background(), s.ID, s.Tag)
				})
			}

			g.open()

			if err := returned(t, "Start", started); err != nil {
				t.Fatalf("Start = %v", err)
			}

			r.wantBoth(t, "started", r.shares...)
		})
	})

	t.Run("a late attach", func(t *testing.T) {
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			s := r.shares[0]
			r.startRefused(t, s)

			g, _ := r.heldSend(t, ofShare(s))

			r.attachLate()
			reachedGate(t, "the late attach's add", g)
			delayed(t, r, "Bind", func() error {
				return r.e.Bind(context.Background(), s)
			})

			g.open()
			synctest.Wait()

			sends := r.taken()

			for _, source := range []string{offloadSource, removalSource} {
				if n := sentTo(sends, source, s); n != 1 {
					t.Errorf("%d adds to %s, want 1", n, source)
				}
			}

			r.wantBoth(t, "attached", s)
		})
	})

	t.Run("a late attach that has not reached the share", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			r.startRefused(t, r.shares...)

			g, held := r.heldSend(t, func(workSend) bool {
				return true
			})

			r.attachLate()
			reachedGate(t, "the late attach's add", g)

			_, others := r.byShard(held.shard, r.shares)
			waiting := others[0]

			if err := returned(t, "Bind", async(func() error {
				return r.e.Bind(context.Background(), waiting)
			})); err != nil {
				t.Fatalf("Bind of the share not reached yet = %v", err)
			}

			// A nil from Bind says the share is in, whoever adds it.
			r.wantBoth(t, "bound", waiting)

			g.open()
			synctest.Wait()

			sends := r.taken()

			for _, source := range []string{offloadSource, removalSource} {
				if n := sentTo(sends, source, waiting); n != 1 {
					t.Errorf("%d adds to %s, want 1", n, source)
				}
			}

			r.wantBoth(t, "attached", r.shares...)
		})
	})
}

// A share the scheduler refuses at Start or at a late attach stops no other:
// it stays served, each refusal is logged at Error, and a Bind adds it.
func TestAFailedAddStopsNoOtherShare(t *testing.T) {
	for name, open := range map[string]func(t *testing.T, r *workRig){
		"Start": func(t *testing.T, r *workRig) {
			r.start(t, r.shares...)
		},
		"a late attach": func(t *testing.T, r *workRig) {
			// The Start here opens no journal, so it makes no add.
			r.startRefused(t, r.shares...)
			r.attachLate()
		},
	} {
		t.Run(name, func(t *testing.T) {
			workBubble(t, 3, func(t *testing.T, r *workRig) {
				files := map[entity.ShardID][]journal.FileID{}
				for _, s := range r.shares {
					files[s.Shard] = r.dirty(t, s, 1)
				}

				// Room for one share: the second refusal shows that the add
				// goes on past the first.
				r.e.SetWorkTotals(1, 1)
				open(t, r)

				in := r.work(offloadSource)
				if len(in) != 1 {
					t.Fatalf("the offload source holds %v, want one share", in)
				}

				other, refused := r.byShard(in[0], r.shares)
				out := refused[0]

				r.wantBoth(t, "the others refused", other)
				r.wantDelivered(t, "the others refused", other, files[other.Shard]...)
				r.wantRefusalsLogged(t, refused, 1)

				if err := r.drop(other); err != nil {
					t.Fatalf("drop of the served share = %v", err)
				}

				if err := r.e.Bind(context.Background(), out); err != nil {
					t.Fatalf("Bind of the refused share = %v", err)
				}

				r.wantBoth(t, "bound again", out)
				r.wantDelivered(t, "bound again", out, files[out.Shard]...)
			})
		})
	}
}

// wantRefusalsLogged fails unless each source's refusal of each of shares for a
// total was logged once at Error, with the cause, and nothing else was.
func (r *workRig) wantRefusalsLogged(t *testing.T, shares []engine.Share, total int) {
	t.Helper()

	var got, want []string

	cause := fmt.Sprintf("the reservations would pass its total of %d", total)

	for _, rec := range r.logs.records() {
		if rec.Level < slog.LevelError {
			continue
		}

		if text := attr(rec, "err"); !strings.Contains(text, cause) {
			t.Errorf("logged at Error %q, want the scheduler's refusal", text)
		}

		got = append(got, attr(rec, "source")+" "+attr(rec, "share"))
	}

	for _, s := range shares {
		want = append(want,
			fmt.Sprintf("%s %v", offloadSource, s.ID),
			fmt.Sprintf("%s %v", removalSource, s.ID))
	}

	slices.Sort(got)
	slices.Sort(want)

	if !slices.Equal(got, want) {
		t.Errorf("refusals logged at Error %q, want %q", got, want)
	}
}

// blockBytes is the dirty bytes a write offers its file at.
const blockBytes = 4 << 20

// write writes n bytes at the start of file f of share s.
func (r *workRig) write(s engine.Share, f entity.FileID, n int) error {
	opts := engine.WriteOpts{
		Done: func() {
		},
	}
	_, err := r.e.Write(context.Background(), s.ID, f, 0, make([]byte, n), opts)

	return err
}

// A write offers its file once the file holds a block of dirty bytes, under the
// key a rebuild gives it and with no time passed. One byte less is not offered.
func TestAWriteOffersAFileThatFillsABlock(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		less, full := r.create(t, s), r.create(t, s)
		r.start(t, s)

		if err := r.write(s, less, blockBytes-1); err != nil {
			t.Fatal(err)
		}

		r.wantKeys(t, "one byte less than a block")

		if err := r.write(s, full, blockBytes); err != nil {
			t.Fatal(err)
		}

		r.wantKeys(t, "a block", engine.WorkKey(s.Shard, engine.KindOffload, full))
	})
}

// Writes smaller than a block add up: the one that fills the file's block offers
// it, once, and none before it does.
func TestAWriteOffersAFileThatSmallWritesFill(t *testing.T) {
	const piece = blockBytes / 4

	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		f := r.create(t, s)
		r.start(t, s)

		for i := range int64(4) {
			if i > 0 {
				r.wantKeys(t, fmt.Sprintf("%d of 4 pieces", i))
			}

			opts := engine.WriteOpts{
				Done: func() {
				},
			}

			_, err := r.e.Write(context.Background(), s.ID, f, i*piece, make([]byte, piece), opts)
			if err != nil {
				t.Fatal(err)
			}
		}

		r.wantKeys(t, "4 of 4 pieces", engine.WorkKey(s.Shard, engine.KindOffload, f))
	})
}

// A write to a file whose oldest pending write reached the maximum age offers
// it, however few its bytes: its commit is held, so that write is still
// pending.
func TestAWriteOffersAFileWithAnOldPendingWrite(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		f := r.create(t, s)
		r.start(t, s)

		if err := r.write(s, f, 1); err != nil {
			t.Fatal(err)
		}

		r.e.HoldGuard(f)
		r.clock.Advance(s.Settings.MaxAge)
		synctest.Wait()

		before := r.delivered(s)[journal.NewFileID(f)]

		if err := r.write(s, f, 1); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()

		if got := r.delivered(s)[journal.NewFileID(f)] - before; got != 1 {
			t.Errorf("the second write offered the file %d times, want 1", got)
		}
	})
}

// Every write returns while the offload source holds all the entries it may,
// each in a run or behind one. The files refused for want of room are offered
// by the first age tick that finds some, long before their maximum age, as a
// tick knows how many bytes each holds.
func TestAWriteNeverWaitsForTheQueue(t *testing.T) {
	const total = 8

	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		s.Settings.MaxAge = 5 * time.Second
		release := newGate(t)

		r.e.SetWorkTotals(total, 0)
		r.set(func() {
			r.onRun = func() {
				<-release.release
			}
		})
		r.start(t, s)

		files := make([]journal.FileID, 0, 2*total)

		for i := range 2 * total {
			f := r.create(t, s)
			files = append(files, journal.NewFileID(f))
			out := async(func() error {
				return r.write(s, f, blockBytes)
			})

			if err := returned(t, fmt.Sprintf("write %d", i), out); err != nil {
				t.Fatalf("write %d = %v", i, err)
			}
		}

		got := r.e.Stats().Journals[bubbleDevice].Work[offloadSource][s.Shard]
		if n := got.Pending + got.Running; n != total {
			t.Errorf("the offload source holds %d entries, want its total of %d", n, total)
		}

		release.open()
		synctest.Wait()

		// The runs above are over, so their files leave the dirty list, as a
		// pass that uploads them will have them do.
		for f := range r.delivered(s) {
			r.offload(t, s, f, blockBytes)
		}

		r.step(s.Settings.MaxAge / 4)
		r.wantDelivered(t, "the first tick with room", s, files...)
	})
}

// Each write is one dirty event, and each post it makes, none for a file not
// due, is one wait for the queue's lock.
func TestStatsCountsTheDirtyEventsAndTheirPosts(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		f := r.create(t, s)
		r.start(t, s)

		for i, c := range []struct {
			bytes         int
			events, waits int64
		}{
			{1, 1, 0},
			{blockBytes, 2, 1},
		} {
			if err := r.write(s, f, c.bytes); err != nil {
				t.Fatal(err)
			}

			st := r.e.Stats()
			if got := st.Journals[bubbleDevice].QueueEvents["dirty"]; got != c.events {
				t.Errorf("write %d: %d dirty events, want %d", i, got, c.events)
			}

			if got := st.WorkQueueLockWaits.Count; got != c.waits {
				t.Errorf("write %d: %d waits for the queue's lock, want %d", i, got, c.waits)
			}
		}
	})
}

// step moves the clock d on once every timer due by then is armed, and waits
// for what that starts.
func (r *workRig) step(d time.Duration) {
	synctest.Wait()
	r.clock.Advance(d)
	synctest.Wait()
}

// wantTicks fails unless the journal's age tick ran n times so far.
func (r *workRig) wantTicks(t *testing.T, when string, n int64) {
	t.Helper()
	synctest.Wait()

	if got := r.e.Stats().Journals[bubbleDevice].QueueEvents["age_tick"]; got != n {
		t.Errorf("%s: %d age ticks, want %d", when, got, n)
	}
}

// aged is share i of r with maxAge as its offload.max_age.
func (r *workRig) aged(i int, maxAge time.Duration) engine.Share {
	s := r.shares[i]
	s.Settings.MaxAge = maxAge

	return s
}

// bind binds share s.
func (r *workRig) bind(t *testing.T, s engine.Share) {
	t.Helper()

	if err := r.e.Bind(context.Background(), s); err != nil {
		t.Fatalf("Bind = %v", err)
	}

	synctest.Wait()
}

// small writes one byte to a new file of share s.
func (r *workRig) small(t *testing.T, s engine.Share) journal.FileID {
	t.Helper()

	f := r.create(t, s)
	if err := r.write(s, f, 1); err != nil {
		t.Fatal(err)
	}

	return journal.NewFileID(f)
}

// offload marks the first n bytes of file f of the served share s offloaded.
func (r *workRig) offload(t *testing.T, s engine.Share, f journal.FileID, n int64) {
	t.Helper()

	h, err := r.rec.FakeJournal.Share(s.Tag, s.Limit, journal.Version{})
	if err != nil {
		t.Fatal(err)
	}

	captures := []journal.Capture{
		{
			ID:      f,
			Through: journal.Version{Counter: unitLimit},
		},
	}

	err = h.OffloadMany(context.Background(), captures, 0, 0, func(
		_ context.Context,
		_ []journal.Offer,
		report func(journal.FileID, []journal.Extent) error,
	) error {
		all := journal.Extent{
			Off: 0,
			Len: n,
		}

		return report(f, []journal.Extent{all})
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A file with few bytes is offered once its oldest one reaches the share's
// maximum age, under the key a write gives it, and again at each tick until its
// bytes are offloaded.
func TestAnAgeTickOffersAFileUntilItIsOffloaded(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.aged(0, 4*time.Second)
		r.start(t, s)

		f := r.small(t, s)
		key := engine.WorkKey(s.Shard, engine.KindOffload, f.Bytes())

		r.step(time.Second)
		r.step(time.Second)
		r.step(time.Second)
		r.wantKeys(t, "before the maximum age")

		r.step(time.Second)
		r.wantKeys(t, "at the maximum age", key)

		r.step(time.Second)
		r.wantKeys(t, "one tick later", key, key)

		r.step(time.Second)
		r.wantKeys(t, "two ticks later", key, key, key)

		r.offload(t, s, f, 1)
		r.step(time.Second)
		r.wantKeys(t, "offloaded", key, key, key)
	})
}

// A tick offers each share's oldest files until that share's part of the queue
// is full: the first refusal ends that share's posts and no other's.
func TestAnAgeTickOffersTheOldestFilesOfEachShare(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		shares := []engine.Share{r.aged(0, 4*time.Second), r.aged(1, 4*time.Second)}
		release := newGate(t)

		r.e.SetWorkTotals(4, 0) // two entries for each share
		r.set(func() {
			r.onRun = func() {
				<-release.release
			}
		})
		r.start(t, shares...)
		r.step(time.Second)

		files := map[entity.ShardID][]journal.FileID{}

		// Written after the tick at 1 s, so the one at 5 s finds none due and the
		// one at 6 s finds all of them.
		for range 4 {
			r.step(100 * time.Millisecond)

			for _, s := range shares {
				files[s.Shard] = append(files[s.Shard], r.small(t, s))
			}
		}

		r.step(600 * time.Millisecond)

		for range 3 {
			r.step(time.Second)
		}

		for _, s := range shares {
			r.wantDelivered(t, "at 5 s", s)
		}

		r.step(time.Second)

		for _, s := range shares {
			r.wantDelivered(t, "at 6 s", s, files[s.Shard][:2]...)
		}

		// Three posts for each share: its two entries and the one refused.
		if got := r.e.Stats().WorkQueueLockWaits.Count; got != 6 {
			t.Errorf("the tick at 6 s made %d posts, want 6", got)
		}
	})
}

// A share with 100 times the due files its part of the queue holds does not
// keep another share's file waiting while a run slot is free, even when none of
// its own runs ends: a tick offers it by its maximum age, and every tick after
// that while it stays dirty. The room of 2 keeps slots free here: how two
// shares split the slots is the work scheduler's own rule and tests.
func TestAHugeBacklogDoesNotDelayAnotherSharesFile(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		const room = 2 // entries of each share

		busy, other := r.aged(0, 4*time.Second), r.aged(1, 4*time.Second)
		backlog := map[journal.FileID]bool{}
		release := newGate(t)

		r.e.SetWorkTotals(2*room, 0)

		// The busy share first: a tick that ended at its refusal would then
		// rarely reach the other one.
		r.start(t, busy)
		r.bind(t, other)

		for range 100 * room {
			backlog[r.small(t, busy)] = true
		}

		// Told by the file: under a wrong tenant the backlog is held all the same.
		r.set(func() {
			r.onItems = func(_ string, items []workqueue.Item) {
				if slices.ContainsFunc(items, func(it workqueue.Item) bool {
					return backlog[journal.NewFileID(it.Key.ID)]
				}) {
					<-release.release
				}
			}
		})

		refused := func() uint64 {
			return r.e.Stats().Journals[bubbleDevice].Work[offloadSource][busy.Shard].Dropped
		}

		for range 4 {
			r.step(time.Second)
		}

		if got := refused(); got != 1 {
			t.Fatalf("the busy share was refused %d posts by the tick at 4 s, want 1", got)
		}

		lone := r.small(t, other)

		for range 5 {
			r.step(time.Second)
		}

		before := r.delivered(other)[lone]
		if before == 0 {
			t.Fatal("the lone file did not reach the upload within its maximum age and a tick")
		}

		for i := range 40 {
			was := refused()

			r.step(time.Second)

			if got := r.delivered(other)[lone]; got != before+i+1 {
				t.Fatalf("tick %d after: the lone file reached the upload %d times, want %d",
					i+1, got, before+i+1)
			}

			if got := refused() - was; got != 1 {
				t.Fatalf("tick %d after: the busy share was refused %d posts, want 1", i+1, got)
			}
		}
	})
}

// Hundreds of releases, none of whose runs ends, take no room and no run from
// the uploads on a slow store: a new file in the same share and one in another
// reach the upload by their maximum age.
func TestADeletionStormDoesNotDelayANewFile(t *testing.T) {
	const (
		room     = 4 // entries of each share in each source
		releases = 100 * room
		slowness = 100 * time.Millisecond // ten times a slow store's 10 ms
	)

	var batches *gate // of the releases, made inside the bubble

	workBubble(t, 2, func(t *testing.T, r *workRig) {
		storm, other := r.aged(0, 4*time.Second), r.aged(1, 4*time.Second)
		batches = newGate(t)
		misposted := newGate(t)

		settings := enginetest.Settings
		settings.RemovalRescan = time.Second

		if err := r.e.Apply(settings); err != nil {
			t.Fatal(err)
		}

		r.e.SetWorkTotals(2*room, 2*room)
		r.set(func() {
			r.onItems = func(source string, items []workqueue.Item) {
				if source == offloadSource && items[0].Key.Kind != engine.KindOffload {
					<-misposted.release
				}
			}
		})
		r.start(t, storm, other)

		for i := range releases {
			r.release(t, storm, fmt.Sprintf("released%d", i))
		}

		// Read before the clock moves: a rescan would post the refused ones again.
		removals := r.e.Stats().Journals[bubbleDevice].Work[removalSource]
		if got := removals[storm.Shard].Dropped; got != releases-room {
			t.Errorf("the removal source refused %d releases, want %d", got, releases-room)
		}

		same, another := r.create(t, storm), r.create(t, other)

		delay, err := sim.NewSchedule(1, r.clock,
			sim.Rule{
				Op:     kvtest.OpUpdate,
				Key:    "*",
				Action: sim.FaultAction{Delay: slowness},
			},
			sim.Rule{
				Op:     kvtest.OpView,
				Key:    "*",
				Action: sim.FaultAction{Delay: slowness},
			},
		)
		if err != nil {
			t.Fatal(err)
		}

		r.slow.SetFault(delay)

		// The transactions under way end only as the clock moves, and Close joins
		// them.
		quick := sync.OnceFunc(func() {
			r.slow.SetFault(nil)
			r.step(slowness)
		})
		defer quick()

		if err := errors.Join(r.write(storm, same, 1), r.write(other, another, 1)); err != nil {
			t.Fatal(err)
		}

		for range 5 * time.Second / slowness {
			r.step(slowness)
		}

		if got := r.e.Stats().RemovalsPending; got == 0 {
			t.Error("no release is pending, so nothing was there to delay the new files")
		}

		uploads := r.e.Stats().Journals[bubbleDevice].Work[offloadSource]
		for _, share := range []engine.Share{storm, other} {
			if got := uploads[share.Shard].Dropped; got != 0 {
				t.Errorf("the offload source refused %d posts of shard %d, want none", got, share.Shard)
			}
		}

		if r.delivered(storm)[journal.NewFileID(same)] == 0 {
			t.Error("the new file in the share of the releases did not reach the upload in time")
		}

		if r.delivered(other)[journal.NewFileID(another)] == 0 {
			t.Error("the new file in the other share did not reach the upload in time")
		}

		batches.open()
		quick()

		// A rescan a second finds what the queue refused, a few files each time.
		for range releases {
			if r.e.Stats().RemovalsPending == 0 {
				break
			}

			r.step(time.Second)
		}

		for u, err := range r.fs.Store.Content().UnfinishedRemovals(
			context.Background(),
			storm.ID,
			uint64(storm.Shard),
			entity.FileID{},
			entity.JournalVersion{},
		) {
			t.Fatalf("a release never ended: %+v, %v", u, err)
		}
	}, onResume(func(
		ctx context.Context,
		next heldResume,
		s entity.ShareID,
		f entity.FileID,
	) (bool, error) {
		<-batches.release

		return next.Resume(ctx, s, f)
	}))
}

// release writes a byte to a new file of share s, the store's first, takes its
// name away and releases it, up to where its batches wait.
func (r *workRig) release(t *testing.T, s engine.Share, name string) {
	t.Helper()

	ctx := context.Background()
	_, made := r.fs.Create(t, r.fs.Admin, r.fs.Root, name, metadata.Regular(0o644))

	if err := r.write(s, made.ID, 1); err != nil {
		t.Fatal(err)
	}

	ns := r.fs.Store.Namespace()
	if _, err := ns.Unlink(ctx, r.fs.Admin, r.fs.Root, []byte(name), nil); err != nil {
		t.Fatal(err)
	}

	if retry, err := r.e.Delete(ctx, s.ID, made.ID); retry != nil || err != nil {
		t.Fatalf("Delete = %v, %v, want it done", retry, err)
	}

	synctest.Wait()
}

// Whatever events are lost, each dirty file is offered by the first age tick
// that runs once the file is as old as its share's maximum age: the ticks read
// the journal, not the events.
func TestALostEventDelaysAFileAndNeverLosesIt(t *testing.T) {
	const (
		maxAge = 4 * time.Second
		period = maxAge / 4
		steps  = 4 // writes in each period
	)

	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed %d", seed+1), func(t *testing.T) {
			workBubble(t, 1, func(t *testing.T, r *workRig) {
				rng := rand.New(rand.NewPCG(seed+1, 0))
				s := r.aged(0, maxAge)

				var (
					mu                   sync.Mutex
					ticks                int
					ranAt                time.Duration // the last tick that was not lost
					lostDirty, lostTicks int
				)

				r.e.OnQueueEvent(func(event string) bool {
					mu.Lock()
					defer mu.Unlock()

					if event == "dirty" {
						lost := rng.IntN(2) == 0
						if lost {
							lostDirty++
						}

						return lost
					}

					ticks++

					if ticks%3 == 0 && rng.IntN(2) == 0 {
						lostTicks++

						return true
					}

					ranAt = r.clock.Elapsed()

					return false
				})
				r.start(t, s)

				written := map[journal.FileID]time.Duration{}

				for i := range 20 * steps {
					written[r.small(t, s)] = r.clock.Elapsed()
					r.step(period / steps)

					mu.Lock()
					asked, ran := ticks, ranAt
					mu.Unlock()

					if want := (i + 1) / steps; asked != want {
						t.Fatalf("%d ticks after %v, want %d", asked, r.clock.Elapsed(), want)
					}

					got := r.delivered(s)

					for f, at := range written {
						if at+maxAge <= ran && got[f] == 0 {
							t.Fatalf(
								"a file written at %v was not offered by the tick at %v",
								at,
								ran,
							)
						}
					}
				}

				if lostDirty == 0 || lostTicks == 0 {
					t.Fatalf(
						"lost %d writes' events and %d ticks, want some of each",
						lostDirty,
						lostTicks,
					)
				}

				got := r.e.Stats().Journals[bubbleDevice].QueueEvents["dirty"]
				if want := int64(len(written) - lostDirty); got != want {
					t.Errorf("%d dirty events, want the %d not lost", got, want)
				}

				r.wantTicks(t, "those not lost", int64(ticks-lostTicks))
			})
		})
	}
}

// The tick runs each quarter of the smallest maximum age among the shares
// bound, read again at each tick: the share that set it dropped, the tick
// already armed runs and the next follows the share left.
func TestTheAgeTickFollowsTheSmallestMaximumAge(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		short, long := r.aged(0, 4*time.Second), r.aged(1, time.Minute)
		r.start(t, short, long)

		for i := range int64(3) {
			r.step(time.Second)
			r.wantTicks(t, "both bound", i+1)
		}

		if err := r.drop(short); err != nil {
			t.Fatal(err)
		}

		r.step(time.Second)
		r.wantTicks(t, "the tick armed before the drop", 4)

		for i := range int64(2) {
			r.step(15*time.Second - 1)
			r.wantTicks(t, "a period of the share left, less 1 ns", 4+i)
			r.step(1)
			r.wantTicks(t, "a period of the share left", 5+i)
		}
	})
}

// A Bind that lowers the smallest maximum age, of a new share or of a served
// one, does not wait out the tick armed for the larger one, nor delays a tick
// already nearer.
func TestABindBringsTheAgeTickForward(t *testing.T) {
	for name, c := range map[string]struct {
		share       int           // the share bound with 4 s
		before      time.Duration // since the tick was armed, 15 s ahead
		first, next time.Duration
	}{
		"a new share":    {1, time.Second, time.Second, time.Second},
		"a served share": {0, time.Second, time.Second, time.Second},
		"a nearer tick is armed": {
			1, 14500 * time.Millisecond, 500 * time.Millisecond, time.Second,
		},
	} {
		t.Run(name, func(t *testing.T) {
			workBubble(t, 2, func(t *testing.T, r *workRig) {
				r.start(t, r.aged(0, time.Minute))
				r.step(c.before)
				r.bind(t, r.aged(c.share, 4*time.Second))
				r.wantTicks(t, "bound", 0)

				r.step(c.first - 1)
				r.wantTicks(t, "1 ns before the first tick", 0)
				r.step(1)
				r.wantTicks(t, "the first tick", 1)
				r.step(c.next)
				r.wantTicks(t, "the next tick", 2)
			})
		})
	}
}

// A journal whose last share was dropped has no tick, and the next share bound
// to it brings one.
func TestAJournalWithNoShareHasNoAgeTick(t *testing.T) {
	workBubble(t, 2, func(t *testing.T, r *workRig) {
		s := r.aged(0, 4*time.Second)
		r.start(t, s)
		r.step(time.Second)
		r.wantTicks(t, "bound", 1)

		if err := r.drop(s); err != nil {
			t.Fatal(err)
		}

		r.pass(10 * time.Minute)
		r.wantTicks(t, "no share bound", 1)

		r.bind(t, r.aged(1, 4*time.Second))
		r.step(time.Second)
		r.wantTicks(t, "another share bound", 2)
	})
}

// Each way a journal gets its first shares starts its tick, and none before
// every share is in the queue, but for one a concurrent Bind is still adding.
func TestTheAgeTickStartsOnceTheSharesAreIn(t *testing.T) {
	t.Run("a late attach", func(t *testing.T) {
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			r.startRefused(t, r.aged(0, 4*time.Second))
			r.attachLate()
			r.wantTicks(t, "attached", 0)
			r.step(time.Second)
			r.wantTicks(t, "a period later", 1)
		})
	})

	t.Run("a Bind", func(t *testing.T) {
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			r.start(t)
			r.bind(t, r.aged(0, 4*time.Second))
			r.step(time.Second)
			r.wantTicks(t, "a period later", 1)
		})
	})

	t.Run("a Start", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			var first *entity.ShardID

			g, _ := r.heldSend(t, func(s workSend) bool {
				if first == nil {
					first = &s.shard
				}

				return s.shard != *first
			})

			started := async(func() error {
				return r.e.Start(context.Background(),
					[]engine.Share{r.aged(0, 4*time.Second), r.aged(1, 4*time.Second)})
			})

			reachedGate(t, "the second share's add", g)
			r.pass(10 * time.Minute)
			r.wantTicks(t, "an add held", 0)

			g.open()

			if err := returned(t, "Start", started); err != nil {
				t.Fatalf("Start = %v", err)
			}

			synctest.Wait()
			r.step(time.Second)
			r.wantTicks(t, "a period after the last add", 1)
		})
	})
}

// Each file a tick posts is one wait for the queue's lock.
func TestStatsCountsTheAgeTicksPosts(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.aged(0, 4*time.Second)
		r.start(t, s)

		for range 3 {
			r.small(t, s)
		}

		for i, want := range []int64{0, 0, 0, 3} {
			r.step(time.Second)
			r.wantTicks(t, "each period", int64(i+1))

			if got := r.e.Stats().WorkQueueLockWaits.Count; got != want {
				t.Errorf("tick %d: %d waits for the queue's lock, want %d", i+1, got, want)
			}
		}
	})
}

// Close waits for the tick it finds under way before it closes the journal the
// tick reads, and only after the last group commit. One held past the stop bound
// is named, the journal left open, and the next Close joins it.
func TestCloseJoinsTheAgeTick(t *testing.T) {
	for name, late := range map[string]bool{
		"within the bound": false,
		"past the bound":   true,
	} {
		t.Run(name, func(t *testing.T) {
			workBubble(t, 1, func(t *testing.T, r *workRig) {
				g := newGate(t)

				r.e.OnQueueEvent(func(event string) bool {
					if event == "age_tick" {
						close(g.entered)
						<-g.release
					}

					return false
				})
				r.start(t, r.aged(0, 4*time.Second))
				r.step(time.Second)
				reachedGate(t, "the tick", g)

				s := r.shares[0]
				f := r.create(t, s)

				if err := r.write(s, f, 1); err != nil {
					t.Fatal(err)
				}

				closed := closing(r.e, context.Background())

				synctest.Wait()

				v, err := r.fs.Store.Existence().Applied(t.Context(), s.ID, f)
				if err != nil {
					t.Fatal(err)
				}

				if v.IsZero() {
					t.Error("no last group commit while Close waits for the tick")
				}

				if late {
					r.clock.Advance(engine.StopBoundDefault)

					err := returned(t, "Close", closed)
					if !unavailable(err) || !strings.Contains(err.Error(), "the age tick") {
						t.Errorf("Close = %v, want ErrUnavailable naming the age tick", err)
					}

					r.pass(2 * time.Minute)

					if r.dog.Live() {
						t.Error("live with a tick stuck past the bound")
					}
				}

				if got := r.ev.list(); len(got) != 0 {
					t.Errorf("closes %v under a tick that still reads the journal, want none", got)
				}

				g.open()
				synctest.Wait()

				if !r.dog.Live() {
					t.Error("not live once the tick ended")
				}

				if late {
					closed = closing(r.e, context.Background())
				}

				if err := returned(t, "Close", closed); err != nil {
					t.Errorf("Close once the tick ended = %v, want nil", err)
				}

				if got := r.ev.list(); !slices.Contains(got, "journal close") {
					t.Errorf("closes %v once the tick ended, want the journal's", got)
				}
			})
		})
	}
}

// A tick that ends while Close is held at the last group commit, before Close
// joins the tick, leaves the node live, also once Close gave up at its bound.
func TestASlowLastGroupCommitStaysLiveOnceTheAgeTickEnds(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		tick, commit := newGate(t), newGate(t)

		r.e.OnQueueEvent(func(event string) bool {
			if event == "age_tick" {
				close(tick.entered)
				<-tick.release
			}

			return false
		})
		r.start(t, r.aged(0, 4*time.Second))
		r.step(time.Second)
		reachedGate(t, "the tick", tick)

		r.e.OnTake(sync.OnceFunc(func() {
			close(commit.entered)
			<-commit.release
		}))

		s := r.shares[0]
		if err := r.write(s, r.create(t, s), 1); err != nil {
			t.Fatal(err)
		}

		closed := closing(r.e, context.Background())
		reachedGate(t, "the last group commit", commit)

		tick.open()
		r.pass(2 * time.Minute)

		if err := returned(t, "Close", closed); !unavailable(err) {
			t.Errorf("Close = %v with its last group commit held, want ErrUnavailable", err)
		}

		if !r.dog.Live() {
			t.Error("not live under a slow last group commit, with the tick ended")
		}

		commit.open()

		if err := r.e.Close(t.Context()); err != nil {
			t.Errorf("Close once the commit landed = %v, want nil", err)
		}
	})
}

// A late attach whose adds end after Close stopped the queue runs no tick: it
// would read a closed journal.
func TestALateAttachStartsNoAgeTickAfterClose(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		g := newGate(t)
		stopped := make(chan struct{})

		var ticks atomic.Int64

		r.e.OnQueueEvent(func(string) bool {
			ticks.Add(1)

			return false
		})
		r.set(func() {
			r.onRebuild = func(entity.ShardID) {
				close(g.entered)
				<-g.release
			}
		})
		r.e.OnJoining(func(what string) {
			if what == "a retried open, the salvage loop or the removal rescan" {
				close(stopped)
			}
		})

		r.startRefused(t, r.aged(0, 4*time.Second))
		r.attachLate()
		reachedGate(t, "the late attach's Rebuild", g)

		closed := closing(r.e, context.Background())

		synctest.Wait()

		select {
		case <-stopped:
		default:
			t.Fatal("Close has not stopped the work queue")
		}

		armed := r.clock.Armed(time.Second) // the period the share's tick would have
		g.open()

		if err := returned(t, "Close", closed); err != nil {
			t.Errorf("Close = %v, want nil", err)
		}

		synctest.Wait()

		select {
		case <-armed:
			t.Error("an age tick's timer armed on a closed engine")
		default:
		}

		r.pass(10 * time.Minute)

		if n := ticks.Load(); n != 0 {
			t.Errorf("%d age ticks on a closed engine, want 0", n)
		}
	})
}

// wantPressure fails unless the journal's pressure changed n times so far and
// its age tick ran ticks times.
func (r *workRig) wantPressure(t *testing.T, when string, n, ticks int64) {
	t.Helper()
	synctest.Wait()

	if got := r.e.Stats().Journals[bubbleDevice].QueueEvents["pressure"]; got != n {
		t.Errorf("%s: %d changes of pressure, want %d", when, got, n)
	}

	r.wantTicks(t, when, ticks)
}

// Pressure is a state: setting the one it has does nothing. A change runs one
// age tick at once, unless another change ran one within a tick's period, and
// leaves the periodic ticks where they were.
func TestAChangeOfPressureRunsOneTickAtOnce(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.aged(0, 4*time.Second)
		r.start(t, s)
		r.step(time.Second)
		r.wantPressure(t, "at 1 s", 0, 1)
		r.step(400 * time.Millisecond)

		f := r.small(t, s)
		r.wantDelivered(t, "before pressure", s)

		for range 1000 {
			r.e.SetPressure(true)
		}

		r.wantPressure(t, "on a thousand times at 1.4 s", 1, 2)
		r.wantDelivered(t, "on at 1.4 s", s, f)

		r.e.SetPressure(false)
		r.wantPressure(t, "off at 1.4 s", 2, 2)
		r.e.SetPressure(true)
		r.wantPressure(t, "on again at 1.4 s", 3, 2)

		r.step(500 * time.Millisecond)
		r.wantPressure(t, "at 1.9 s", 3, 2)
		r.step(100 * time.Millisecond)
		r.wantPressure(t, "the periodic tick at 2 s", 3, 3)

		r.step(400 * time.Millisecond)
		r.e.SetPressure(false)
		r.wantPressure(t, "off a period after the last change's tick", 4, 4)
		r.e.SetPressure(true)
		r.wantPressure(t, "on right after", 5, 4)

		if err := r.drop(s); err != nil {
			t.Fatal(err)
		}

		r.step(time.Minute)
		r.e.SetPressure(false)
		r.wantPressure(t, "off with no share bound", 6, 4)

		r.e.CloseGroupCommits()
		r.e.SetPressure(true) // a journal whose queue is gone takes no change
	})
}

// wantCaps fails unless, since the last call, each of shares was sent once to
// the offload source with the retry cap limit, and none to the removal one.
func (r *workRig) wantCaps(
	t *testing.T,
	when string,
	limit time.Duration,
	shares ...engine.Share,
) {
	t.Helper()
	synctest.Wait()

	sends := r.taken()

	for _, s := range shares {
		if n := sentTo(sends, offloadSource, s); n != 1 {
			t.Errorf("%s: %d sends to offload for shard %d, want 1", when, n, s.Shard)
		}
	}

	if len(sends) != len(shares) {
		t.Errorf("%s: sent %+v, want one send for each of %d shares", when, sends, len(shares))
	}

	for _, s := range sends {
		if s.source != offloadSource || s.tenant.BackoffMax != limit {
			t.Errorf("%s: sent %+v to %s, want the cap %v to offload alone",
				when, s.tenant, s.source, limit)
		}
	}
}

// Pressure lowers the retry cap of each share's offload work and restores it
// as it ends, whether or not the change runs a tick. Removals keep their cap.
func TestPressureLowersTheOffloadRetryCap(t *testing.T) {
	low, high := enginetest.Settings.OffloadRetryMaxPressure, enginetest.Settings.OffloadRetryMax

	t.Run("on and off", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			r.start(t, r.shares...)
			r.taken()

			for _, when := range []string{"with a tick", "with none"} {
				r.e.SetPressure(true)
				r.wantCaps(t, "on "+when, low, r.shares...)
				r.e.SetPressure(false)
				r.wantCaps(t, "off "+when, high, r.shares...)
			}
		})
	})

	t.Run("before the first Apply", func(t *testing.T) {
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			r.e.ForgetSettings()
			r.start(t, r.shares[0])
			r.taken()

			r.e.SetPressure(true)
			r.wantCaps(t, "on", 5*time.Second, r.shares[0])
			r.e.SetPressure(false)
			r.wantCaps(t, "off", time.Minute, r.shares[0])
		})
	})

	t.Run("an Apply while on", func(t *testing.T) {
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			s := r.shares[0]
			r.start(t, s)
			r.e.SetPressure(true)
			synctest.Wait()
			r.taken()

			settings, normal := changedRetry()
			pressed := normal[offloadSource]
			pressed.BackoffMax = settings.OffloadRetryMaxPressure

			if err := r.e.Apply(settings); err != nil {
				t.Fatal(err)
			}

			want := []workSend{
				{source: offloadSource, shard: s.Shard, tenant: pressed},
				{source: removalSource, shard: s.Shard, tenant: normal[removalSource]},
			}
			if got := r.taken(); !slices.Equal(got, want) {
				t.Errorf("Apply sent %+v, want %+v", got, want)
			}

			r.e.SetPressure(false)
			r.wantCaps(t, "off", settings.OffloadRetryMax, s)
		})
	})

	t.Run("a share bound while on", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			r.start(t, r.shares[0])
			r.e.SetPressure(true)
			synctest.Wait()
			r.taken()
			r.bind(t, r.shares[1])

			got := map[string]time.Duration{}
			for _, s := range r.taken() {
				got[s.source] = s.tenant.BackoffMax
			}

			want := map[string]time.Duration{
				offloadSource: low,
				removalSource: 10 * time.Second,
			}
			if !maps.Equal(got, want) {
				t.Errorf("the new share was sent the caps %v, want %v", got, want)
			}
		})
	})

	t.Run("on during a Start", func(t *testing.T) {
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			s := r.shares[0]
			g, _ := r.heldSend(t, func(s workSend) bool {
				return s.source == removalSource
			})

			started := async(func() error {
				return r.e.Start(context.Background(), []engine.Share{s})
			})

			reachedGate(t, "the removal add", g)
			r.taken()
			r.e.SetPressure(true)
			r.wantCaps(t, "while the adds go on", low)
			g.open()

			if err := returned(t, "Start", started); err != nil {
				t.Fatalf("Start = %v", err)
			}

			r.wantCaps(t, "once they ended", low, s)
		})
	})

	t.Run("a cap that changed with no event", func(t *testing.T) {
		workBubble(t, 2, func(t *testing.T, r *workRig) {
			a, b := r.aged(0, 4*time.Second), r.aged(1, 4*time.Second)
			r.start(t, a, b)

			settings := enginetest.Settings
			settings.OffloadRetryMaxPressure = 7 * time.Second

			if err := r.e.Apply(settings); err != nil {
				t.Fatal(err)
			}

			r.taken()
			r.e.SetPressure(true)
			r.wantCaps(t, "on", settings.OffloadRetryMaxPressure, a, b)

			r.e.ForgetSettings() // the cap is 5 s again, and nothing says so
			r.wantCaps(t, "before a tick", 0)
			r.step(time.Second)
			r.wantCaps(t, "the next tick", 5*time.Second, a, b)
			r.step(time.Second)
			r.wantCaps(t, "the tick after", 0)
		})
	})
}

// Under pressure a write offers its file however few its bytes, with no time
// passed. Once pressure is off the next one waits for its maximum age.
func TestAWriteUnderPressureOffersASmallFile(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.aged(0, 4*time.Second)
		r.start(t, s)
		r.e.SetPressure(true)
		r.wantPressure(t, "on", 1, 1)

		pressed := r.small(t, s)
		r.wantDelivered(t, "written under pressure", s, pressed)
		r.offload(t, s, pressed, 1)

		r.e.SetPressure(false)
		synctest.Wait()

		later := r.small(t, s)

		for range 3 {
			r.step(time.Second)
		}

		r.wantDelivered(t, "written after, younger than the maximum age", s, pressed)
		r.step(time.Second)
		r.wantDelivered(t, "written after, at the maximum age", s, pressed, later)
	})
}
