package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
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
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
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
	dog    *monitor.Watchdog
	logs   logRecorder
	shares []engine.Share // the store's shares; a test starts or binds each

	mu    sync.Mutex
	sends []workSend
	ran   []workqueue.Item // what the offload source was handed

	// Set by a test through set: what answers each SetTenant, after it is
	// recorded, and what holds each run, each Rebuild and each Drop.
	onSend    func(context.Context, workSend) error
	onRebuild func(entity.ShardID)
	onRun     func()
	onDropped func()
}

// workBubble runs f in a bubble over a store of n shares, its engine built and
// not started.
func workBubble(t *testing.T, n int, f func(t *testing.T, r *workRig)) {
	t.Helper()

	fs, _ := bubbleFS(t)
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
			logs:   newLogRecorder(),
			shares: shares,
		}
		r.bubble = buildBubble(t, fs, nil, func(d *engine.Deps) {
			r.dog = monitor.NewWatchdog(d.Clock)
			d.Watch = func(loop string) engine.Loop {
				return r.dog.Loop(loop)
			}
			d.Logger = slog.New(r.logs)
		})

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

func (r *workRig) sending(
	ctx context.Context,
	source string,
	shard entity.ShardID,
	tenant workqueue.Tenant,
) error {
	s := workSend{
		source: source,
		shard:  shard,
		tenant: tenant,
	}

	r.mu.Lock()
	r.sends = append(r.sends, s)
	f := r.onSend
	r.mu.Unlock()

	if f == nil {
		return nil
	}

	return f(ctx, s)
}

func (r *workRig) running(_ context.Context, source string, items []workqueue.Item) {
	r.mu.Lock()
	if source == offloadSource {
		r.ran = append(r.ran, items...)
	}

	f := r.onRun
	r.mu.Unlock()

	if f != nil {
		f()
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
		t.Errorf("%s: %d files of share %d reached the offload run %v, want exactly %d, each once",
			when, len(got), s.Shard, got, len(files))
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
		r.onSend = func(ctx context.Context, s workSend) error {
			if !match(s) || entered.Swap(true) {
				return nil
			}

			*held = s

			close(g.entered)

			select {
			case <-g.release:
			case <-ctx.Done():
			}

			return nil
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

// failSends fails the first send of source for the first share sent to it, and
// answers that share's shard once it has.
func (r *workRig) failSends(source string) *entity.ShardID {
	failed := new(entity.ShardID)
	done := false

	r.set(func() {
		r.onSend = func(_ context.Context, s workSend) error {
			r.mu.Lock()
			defer r.mu.Unlock()

			if s.source != source || done {
				return nil
			}

			done = true
			*failed = s.shard

			return errInjected
		}
	})

	return failed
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

	for one, err := range r.fs.Store.Content().UnfinishedRemovals(ctx, s.ID, uint64(s.Shard)) {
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
// is in its scheduler: a share bound meanwhile does not start it.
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
// and the tenant every share is then sent as.
func changedRetry() (engine.Settings, workqueue.Tenant) {
	s := enginetest.Settings
	s.OffloadRetryMin, s.OffloadRetryMax = 2*time.Second, 2*time.Minute

	return s, workqueue.Tenant{
		Weight:     1,
		BackoffMin: s.OffloadRetryMin,
		BackoffMax: s.OffloadRetryMax,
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
			if s.tenant != want {
				t.Errorf("sent %+v to %s, want %+v", s.tenant, s.source, want)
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
					if last[source] != want {
						t.Errorf("the last send to %s was %+v, want %+v",
							source, last[source], want)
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
			r.onSend = func(context.Context, workSend) error {
				g.once.Do(func() {
					close(g.entered)
				})
				<-g.release

				return nil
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

// writeByte writes one byte to a new file of share s.
func (r *workRig) writeByte(t *testing.T, s engine.Share) error {
	t.Helper()

	opts := engine.WriteOpts{
		Done: func() {
		},
	}
	_, err := r.e.Write(context.Background(), s.ID, r.create(t, s), 0, []byte("x"), opts)

	return err
}

// A Bind whose share one source refused answers the error with the share
// served and the other source's work running, and a second Bind makes the
// missing add.
func TestASecondBindMakesAFailedAdd(t *testing.T) {
	for _, c := range []struct {
		fails, keeps string
	}{
		{removalSource, offloadSource},
		{offloadSource, removalSource},
	} {
		t.Run(c.fails, func(t *testing.T) {
			workBubble(t, 1, func(t *testing.T, r *workRig) {
				s := r.shares[0]
				r.start(t)

				files := r.dirty(t, s, 1)
				r.failSends(c.fails)

				err := r.e.Bind(context.Background(), s)
				if !errors.Is(err, errInjected) || !unavailable(err) {
					t.Fatalf("Bind = %v, want ErrUnavailable and the add's error", err)
				}

				r.wantWork(t, "after the failed add", c.fails)
				r.wantWork(t, "after the failed add", c.keeps, s)

				if c.keeps == offloadSource {
					r.wantDelivered(t, "after the failed add", s, files...)
				} else {
					r.wantDelivered(t, "after the failed add", s)
				}

				if err := r.writeByte(t, s); err != nil {
					t.Errorf("write to the served share = %v", err)
				}

				if err := r.e.Bind(context.Background(), s); err != nil {
					t.Fatalf("the second Bind = %v", err)
				}

				r.wantBoth(t, "after the second Bind", s)
				synctest.Wait()

				if n := r.delivered(s)[files[0]]; n != 1 {
					t.Errorf("the dirty file reached Run %d times, want 1", n)
				}
			})
		})
	}
}

// The source that took a share follows an Apply while the other one's add
// waits for a Bind, and once both are in, a Bind adds nothing.
func TestAHalfAddedShareFollowsApply(t *testing.T) {
	workBubble(t, 1, func(t *testing.T, r *workRig) {
		s := r.shares[0]
		r.start(t)
		r.failSends(removalSource)

		if err := r.e.Bind(context.Background(), s); !errors.Is(err, errInjected) {
			t.Fatalf("Bind = %v, want the add's error", err)
		}

		r.taken()

		settings, want := changedRetry()
		if err := r.e.Apply(settings); err != nil {
			t.Fatal(err)
		}

		sent := workSend{
			source: offloadSource,
			shard:  s.Shard,
			tenant: want,
		}
		if got := r.taken(); !slices.Equal(got, []workSend{sent}) {
			t.Errorf("Apply sent %v, want only %v", got, sent)
		}

		if err := r.e.Bind(context.Background(), s); err != nil {
			t.Fatalf("the second Bind = %v", err)
		}

		sent.source = removalSource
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
		workBubble(t, 1, func(t *testing.T, r *workRig) {
			s := r.shares[0]
			r.start(t)
			r.failSends(removalSource)

			if err := r.e.Bind(context.Background(), s); !errors.Is(err, errInjected) {
				t.Fatalf("Bind = %v, want the add's error", err)
			}

			r.taken()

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
			workBubble(t, 2, func(t *testing.T, r *workRig) {
				files := map[entity.ShardID][]journal.FileID{}
				for _, s := range r.shares {
					files[s.Shard] = r.dirty(t, s, 1)
				}

				var failed *entity.ShardID

				r.set(func() {
					r.onSend = func(_ context.Context, s workSend) error {
						r.mu.Lock()
						defer r.mu.Unlock()

						if failed == nil {
							failed = &s.shard
						}

						if s.shard == *failed {
							return errInjected
						}

						return nil
					}
				})

				open(t, r)

				if failed == nil {
					t.Fatal("no share was added")
				}

				out, others := r.byShard(*failed, r.shares)
				other := others[0]

				r.wantBoth(t, "one share refused", other)
				r.wantDelivered(t, "one share refused", other, files[other.Shard]...)
				r.wantRefusalLogged(t, out)

				r.set(func() {
					r.onSend = nil
				})

				if err := r.e.Bind(context.Background(), out); err != nil {
					t.Fatalf("Bind of the refused share = %v", err)
				}

				r.wantBoth(t, "bound again", r.shares...)
				r.wantDelivered(t, "bound again", out, files[out.Shard]...)
			})
		})
	}
}

// wantRefusalLogged fails unless each source's refusal of share s was logged
// once at Error, with the cause, and nothing else was.
func (r *workRig) wantRefusalLogged(t *testing.T, s engine.Share) {
	t.Helper()

	var got []string

	for _, rec := range r.logs.records() {
		if rec.Level < slog.LevelError {
			continue
		}

		got = append(got, attr(rec, "source")+" "+attr(rec, "share")+" "+attr(rec, "err"))
	}

	slices.Sort(got)

	want := []string{
		fmt.Sprintf("%s %v %v", offloadSource, s.ID, errInjected),
		fmt.Sprintf("%s %v %v", removalSource, s.ID, errInjected),
	}
	if !slices.Equal(got, want) {
		t.Errorf("logged at Error %q, want %q", got, want)
	}
}
