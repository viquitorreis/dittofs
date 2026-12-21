//go:build engine_bench

package integration

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/prof"
	filesystem "github.com/cubbit/dittofs/internal/vfs"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/benchdir"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// The benchmark composition's sizes. The share limit holds every burst of a
// run, since nothing frees journal space while it runs; the existence age is
// short enough for the group commit to come due between two bursts and long
// enough that a burst on a fast device ends before it.
const (
	benchShareLimit   = 8 << 30
	benchExistenceAge = time.Second
	benchMaxFiles     = 64 // the group commit's batch bound, G
)

// benchCreators is how many goroutines create a composition's files, so a
// large pool is made in seconds rather than one transaction after another.
const benchCreators = 32

// benchDirEnv names a directory on the device under test. Without it the
// benchmarks skip: the temporary directory may be RAM, and measures no device.
const benchDirEnv = "DITTOFS_BENCH_DIR"

// bench is the filesystem service over the engine as the node composes it
// (composeNode): the journal on a real directory, the metadata store on
// Badger in a directory beside it, and the wall clock read by all of them.
// Counts is the store's kv.Counting: every Update the store committed or
// failed.
type bench struct {
	fs     *filesystem.Filesystem
	e      *engine.Engine
	store  *metadatatest.FS
	share  engine.Share
	admin  vfs.Call
	files  []entity.Handle
	ids    []entity.FileID // each file's ID, in the order of files
	counts *kv.Counting
	txns   *txnRecord    // the committed transactions, classified by the keys they wrote
	// poolIdle waits for the journal's spare pool to write nothing in the
	// background (nodeComposition.awaitPoolIdle).
	poolIdle func(context.Context) error
}

// composeBench builds the benchmark composition, with existence age age, and
// creates n files in the share's root, all before the benchmark's timer
// starts. heapSlack is the live heap growth the profiler allows; zero is its
// default.
func composeBench(b *testing.B, n int, age time.Duration, heapSlack uint64) *bench {
	b.Helper()

	return composeBenchOn(b, n, age, heapSlack, benchJournalSettings, nil)
}

// composeBenchOn is composeBench with the journal's settings set and over the
// storage that storage's option sets on the journal's directory; nil is the
// operating system's.
func composeBenchOn(
	b *testing.B,
	n int,
	age time.Duration,
	heapSlack uint64,
	settings journal.Settings,
	storage func(dir string) journal.Option,
) *bench {
	b.Helper()

	// Registered first, so its checks run after every other cleanup.
	prof.Watch(b, prof.Options{HeapSlack: heapSlack})

	base := benchBase(b)
	ctx := b.Context()
	rec := &txnRecord{}
	nc := composeNode(b, base, nodeParams{
		journal: settings,
		engine: func(s *engine.Settings) {
			s.ExistenceAge = age
			s.GroupCommitMaxFiles = benchMaxFiles
		},
		limit:   benchShareLimit,
		storage: storage,
		wrap: func(db kv.KV) kv.KV {
			rec.KV = db
			return rec
		},
	})
	store := nc.store

	c := &bench{
		fs:       nc.fs,
		e:        nc.e,
		store:    store,
		share:    nc.share,
		counts:   store.Counts,
		txns:     rec,
		poolIdle: nc.awaitPoolIdle,
	}
	c.signIn(b)

	c.files, c.ids = make([]entity.Handle, n), make([]entity.FileID, n)
	created := time.Now()

	if err := togetherWithin(ctx, benchCreators, benchSetupDeadline, func(ctx context.Context, w int) error {
		for i := w; i < n; i += benchCreators {
			name := []byte(fmt.Sprintf("f%05d", i))
			ns := store.Store.Namespace()

			h, f, err := ns.Create(ctx, store.Admin, store.Root, name, metadata.Regular(0o644))
			if err != nil {
				return fmt.Errorf("create file %d: %w", i, err)
			}

			c.files[i], c.ids[i] = h, f.ID
		}

		return nil
	}); err != nil {
		b.Fatalf("bench: files: %v", err)
	}

	b.Logf("bench: %d files created in %v", n, time.Since(created))

	// Only the bench's own files' records are sizes: the node's fold of
	// their directory rewrites its record too, and is no existence commit.
	rec.watch(c.ids)

	printBox(b, base)

	return c
}

// splits is the engine's group commit splits so far,
// engine_group_commit_splits_total: each one a batch's call cut in halves,
// one transaction more.
func (c *bench) splits() int {
	return int(c.e.Stats().GroupCommitSplits)
}

// signIn records the store's administrator as a user holding a uid and its
// SID, so it signs in as itself rather than as the share's anonymous
// principal.
func (c *bench) signIn(b *testing.B) {
	b.Helper()

	cp := c.store.Store.ControlPlane()
	p := c.store.Admin.Principal

	u := entity.User{
		Principal: p,
		Name:      "admin",
		IDs: entity.ProtocolIDs{
			{Scheme: entity.SchemeUID, Value: "100"},
			{Scheme: entity.SchemeSID, Value: "sid-100"},
		},
	}
	// The administrator may already be a user with a grant: each write
	// expects what it replaces.
	old, err := c.store.Store.Principals().User(b.Context(), p)
	if err != nil && !merrs.IsNotFoundError(err) {
		b.Fatalf("bench: admin user: %v", err)
	}
	if _, err := cp.PutUser(b.Context(), u, old.Generation, entity.Alloc{}); err != nil {
		b.Fatalf("bench: admin user: %v", err)
	}

	g, _, err := cp.ShareGrant(b.Context(), c.share.ID, p)
	if err != nil {
		b.Fatalf("bench: admin grant: %v", err)
	}
	grant := entity.ShareGrant{
		Share:     c.share.ID,
		Principal: p,
		Access:    entity.AccessAdmin,
	}
	if _, err := cp.SetGrant(b.Context(), grant, g.Version); err != nil {
		b.Fatalf("bench: admin grant: %v", err)
	}

	c.admin = signedInAdmin(p)
}

// fill writes size bytes to each writer's file and commits their existence
// through the engine at once, so the content is committed without waiting out
// the existence age.
func (c *bench) fill(b *testing.B, size int64) {
	b.Helper()

	ctx := b.Context()
	data := make([]byte, size)

	if err := together(ctx, benchWriters, func(ctx context.Context, w int) error {
		ref := vfs.Anonymous(c.files[w])
		if _, err := c.fs.Write(ctx, c.admin, ref, 0, data, vfs.Unstable); err != nil {
			return err
		}

		return c.e.CommitExistence(ctx, c.share.ID, c.ids[w])
	}); err != nil {
		b.Fatalf("bench: the content to overwrite: %v", err)
	}

	c.awaitSizes(b, size, benchBurstDeadline)
}

// committedSize is file i's size as the store has committed it.
func (c *bench) committedSize(b *testing.B, i int) int64 {
	b.Helper()

	f, err := c.store.Store.Files().Get(b.Context(), c.store.Admin, c.files[i])
	if err != nil {
		b.Fatalf("bench: read file %d's record: %v", i, err)
	}

	return f.Size
}

// committedSizes is the committed size of each writer's file, the first
// benchWriters files.
func (c *bench) committedSizes(b *testing.B) []int64 {
	b.Helper()

	sizes := make([]int64, min(len(c.files), benchWriters))
	for i := range sizes {
		sizes[i] = c.committedSize(b, i)
	}

	return sizes
}

// awaitSizes waits until every writer's file has committed size want, polling the
// store, and fails at the deadline.
func (c *bench) awaitSizes(b *testing.B, want int64, deadline time.Duration) {
	b.Helper()

	ctx, cancel := context.WithTimeout(b.Context(), deadline)
	defer cancel()

	for {
		differ := func(s int64) bool {
			return s != want
		}
		if !slices.ContainsFunc(c.committedSizes(b), differ) {
			return
		}

		select {
		case <-ctx.Done():
			b.Fatalf(
				"bench: committed sizes %v after %v, want every one %d",
				c.committedSizes(b),
				deadline,
				want,
			)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// benchSpares is the journal's spare target: every write holds a spare for as
// long as it runs, so a burst of benchWriters concurrent writes needs one each,
// plus one per stream of the default 16 for its first roll. The default target,
// one per stream, refuses the rest of a 64-writer burst as retry-later.
const benchSpares = benchWriters + 16

// benchJournalSettings are the journal's defaults but for the spare target.
var benchJournalSettings = journal.Settings{SpareTarget: benchSpares}

// benchSettledSettings are benchJournalSettings with idle sealing off, for a
// run that settles the pool before its timer: a segment idle-seals only past
// IdleSealBytes, which none passes at the segment cap. A settle longer than the
// idle seal age could otherwise seal the prefilled segments, and the first
// timed writes would roll them.
var benchSettledSettings = journal.Settings{
	SpareTarget:   benchSpares,
	IdleSealBytes: journaltest.SegmentCap,
}

// benchAppenderSettings are benchJournalSettings for a run that makes one
// more write in flight beside the benchWriters of a burst, over one stream, so
// that the appender's file shares the writers' stream wherever the journal
// places it: one spare per write in flight and one for the stream's first roll.
var benchAppenderSettings = journal.Settings{Streams: 1, SpareTarget: benchWriters + 2}

// benchBase is a fresh directory under benchDirEnv, removed when the benchmark
// ends; the benchmark skips when benchDirEnv is unset.
func benchBase(b *testing.B) string {
	b.Helper()

	root := os.Getenv(benchDirEnv)
	if root == "" {
		b.Skipf("set %s to a directory on the device under test", benchDirEnv)
	}

	dir, err := os.MkdirTemp(root, "engine-bench-")
	if err != nil {
		b.Fatalf("bench: directory under %s: %v", benchDirEnv, err)
	}

	b.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})

	return dir
}

// boxOnce prints the box once per run.
var boxOnce sync.Once

// printBox prints, before the first result line, what each result is
// recorded with, as key: value lines, which benchstat reads as the
// configuration of the results below them; go test prints the CPU, the
// operating system and the architecture the same way.
func printBox(b *testing.B, dir string) {
	b.Helper()
	boxOnce.Do(func() {
		box, err := benchdir.Describe(dir)
		if err != nil {
			b.Fatalf("bench: %v", err)
		}

		box.Print(os.Stdout)
	})
}

// percentile is the p-th percentile of took, nearest rank; zero when empty.
func percentile(took []time.Duration, p int) time.Duration {
	if len(took) == 0 {
		return 0
	}

	s := slices.Clone(took)
	slices.Sort(s)
	rank := (p*len(s) + 99) / 100

	return s[max(rank, 1)-1]
}

// microseconds is d in microseconds, as a metric value.
func microseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Microsecond)
}

// benchBurstDeadline bounds one burst, and every other wait of a benchmark
// on the code under test: a call stuck past it fails the benchmark with the
// workers still running, rather than hanging it.
const benchBurstDeadline = time.Minute

// benchSetupDeadline bounds the creation of a composition's files: 100 000
// files take 10 to 17 s on a quiet box and passed a minute while the disk was
// busy, which is not a burst and must not fail as one.
const benchSetupDeadline = 10 * time.Minute

// together runs fn(ctx, i) for every i below n at once and waits for all of
// them: the calls between two of its barriers are one burst, and the return
// of one call of together is the barrier the next one's writers start from. The first error
// cancels the others' ctx; it returns that error, naming the writer, or, once
// benchBurstDeadline passes, the workers still running.
func together(ctx context.Context, n int, fn func(ctx context.Context, i int) error) error {
	return togetherWithin(ctx, n, benchBurstDeadline, fn)
}

// togetherWithin is together, with deadline in place of benchBurstDeadline.
func togetherWithin(
	ctx context.Context,
	n int,
	deadline time.Duration,
	fn func(ctx context.Context, i int) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errs := make([]error, n)
	running := make([]bool, n)

	var mu sync.Mutex

	done := make(chan struct{})

	var wg sync.WaitGroup

	for i := range n {
		running[i] = true

		wg.Go(func() {
			err := fn(ctx, i)

			mu.Lock()
			errs[i], running[i] = err, false
			mu.Unlock()

			if err != nil {
				cancel()
			}
		})
	}

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(deadline):
		mu.Lock()
		defer mu.Unlock()

		var stuck []int

		for i, r := range running {
			if r {
				stuck = append(stuck, i)
			}
		}

		for i, err := range errs {
			if err != nil {
				return fmt.Errorf(
					"worker %d: %w; workers %v still running after %v",
					i,
					err,
					stuck,
					deadline,
				)
			}
		}

		return fmt.Errorf("workers %v still running after %v", stuck, deadline)
	}

	for i, err := range errs {
		if err != nil {
			return fmt.Errorf("writer %d: %w", i, err)
		}
	}

	return nil
}

// settlePool waits, before a benchmark's timer starts, until the journal's
// spare pool writes nothing in the background, so the timer does not start
// while the pool is still making and conditioning the spares the composition
// asked for. It does not keep the pool idle after that: a timed write that
// takes a spare can set it to work again. It logs how long the wait took, and
// fails the benchmark when the pool did not settle in time.
//
// decision: composeBench does not settle the pool itself: a benchmark calls
// settlePool after its last untimed write, which can take spares and set the
// pool to work again. B9 does not call it: its runs keep the setup they were
// compared on, and moving it to a settled pool is a change of its own.
func (c *bench) settlePool(b *testing.B) {
	b.Helper()

	start := time.Now()

	if err := c.poolIdle(b.Context()); err != nil {
		b.Fatalf("bench: spare pool: %v", err)
	}

	b.Logf("bench: spare pool idle after %v", time.Since(start))
}
