//go:build engine_bench

package integration

import (
	"context"
	"fmt"
	"github.com/cubbit/dittofs/internal/labsync"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// B7's storm, sized in storm_test.go.
const (
	b7Log2G = 6 // log₂ of benchMaxFiles

	// The storm's workers, at most this many chmods at once: b7WarmWorkers for
	// the warm-up burst, then b7Rate × the last burst's chmod latency, up to
	// b7MaxWorkers.
	b7WarmWorkers = 256

	// b7MaxK is the most conflicting files a burst may have and still be
	// evaluated: above 10, k × 6 passes the 63 splits that cut a batch of 64
	// files down to one file a transaction, so the bound cannot fail.
	b7MaxK = 10

	// decision: B7's heap slack is the profiler's default plus what the
	// benchmark itself keeps until the check, each term measured, never a
	// round number; growth above it is a leak. The pool: prof.LiveHeap read
	// 90 745 912 bytes before the 100 000 files were made and 111 444 976
	// after, 207 a file rounded up, 20 700 000 in all. The storm's record:
	// 0, since end lets it go (30 822 entries in a profiled run, none left at
	// the check). The workers' descriptors, which the runtime never frees: 503
	// bytes a goroutine at most, measured over 256, 1 024 and 4 096 finished
	// goroutines, for the largest pool of b7MaxWorkers, 2 060 288. So
	// 16 777 216 + 20 700 000 + 0 + 2 060 288 = 39 537 504. Overturned if a
	// term grows, such as a record kept to the check or a larger pool cap.
	b7HeapPerFile      = 207
	b7HeapPerGoroutine = 503
	b7HeapSlack        = 16<<20 + b7Files*b7HeapPerFile + b7MaxWorkers*b7HeapPerGoroutine

	// b7ExistenceAge is long enough that no group commit comes due by its
	// timer during a run, so each burst's transactions are its fsyncs'
	// stability points alone.
	b7ExistenceAge = 10 * time.Minute
)

// BenchmarkB7 is RFC 8 §15.4's B7, the group commit under a chmod storm: B5's
// overwriting run with 10³ chmods a second on random files of the same
// journal. The engine's transactions per batch, the storm's own taken out, are
// at most 1 + conflicting files × log₂ G (RFC 8 §5.2), and a burst that breaks
// the bound fails the run; the fsync p99 is reported, to
// compare with B5's overwriting run. Like B5's, it is the 6th slowest of the
// run's 512 fsyncs, about the slowest burst's commit, under the name
// fsync-p99-µs that the v1 baseline uses.
//
// decision: B7 runs B5's overwriting run, not its appending one: an append's
// fsync commits no existence, so with the long existence age no transaction
// of a burst could meet the storm and the bound was never exercised. The
// engine's transactions are counted exactly, by the keys each committed
// transaction wrote (txnRecord): one that wrote an existence key is the
// engine's, one that wrote both kinds counts once for the engine and is
// reported as mixed, and the storm's are left out. The conflicting files of a
// burst, k, are the writers' files a storm chmod ran on during it, from the
// storm's own record. A burst's stability points start several batches (each
// the files due when the last one returned), 3 to 7 of them, so the bound is
// checked per batch, through the group commit's splits: the burst fails on
// more than k × 6 splits, or on as many transactions less splits as fsynced
// files (burstTxnError).
//
// Only bursts with k ≤ 10 are evaluated: above 10 the bound passes the 63
// splits of a batch committed file by file, so it cannot fail. Burst 1 is
// never evaluated: its N comes from the warm-up alone, which runs at another N
// and worker count. B7 fails when fewer than half of the other seven bursts of
// a run are evaluated, which is 4 of 7. The metric txn/stability-point is the
// most existence transactions of an evaluated burst, under its earlier name so
// that benchstat pairs it with the baseline.
//
// The storm draws from the first N of the pool's 100 000 files, the writers' 64
// among them, all files of the same journal. N is set before each burst so that
// the expected k is 4: a burst of length D meets about b7Rate × D chmods
// started in it plus the W already running at its start, each on a writer's
// file with chance 64 / N, so N = 64 × (b7Rate × D + W) / 4, within
// [64, 100 000], with W the worker target set for the burst, D the last burst's
// length and a warm-up burst, not evaluated, to measure the first. The rate in
// it is the median of the last three bursts' measured rates, the warm-up's
// counting for burst 1 only, and from the second burst on N stays between half
// and twice the N before it: one burst whose chmods stalled measured 21 chmods
// a second against 251 to 950 for the others, and a raw rate swung N from 560
// to 44 896 within a run, so k left 2 to 10 in more than half the bursts.
// Without W the measured k was about twice the expected k on the bench host,
// and a replay of the logged runs with it put k at about the expected k.
// Overturned if the measured k drifts far from 4 again while D is steady, or
// when the key layout changes (the classifier must follow it).
//
// The storm is a pool of workers paced by a ticker at b7Rate, never one
// goroutine per chmod: the Go runtime never frees a goroutine's descriptor,
// so a storm that started one per chmod left the live heap grown by however
// many were in flight at its peak, about 8 MB in a measured run, more on a
// slow box. A tick that finds every worker busy is skipped, so the storm never
// passes 10³ chmods a second. A chmod takes seconds under the bursts' fsyncs,
// so a fixed pool of 256 reached 23 to 165 chmods a second: before each burst
// the pool is set to b7Rate × the median of the last three bursts' mean chmod
// latencies, the warm-up's counting for burst 1 only, from 1 up to
// b7MaxWorkers, starting from b7WarmWorkers for the warm-up. A line a burst,
// the warm-up as burst 0, goes to b7-bursts.txt in b.ArtifactDir(): its
// workers, rate and chmod latency, its pool and k, and the storm's window.
// The file is for reading burst by burst, not for benchstat, since some of its
// values are often 0; the run's totals benchstat compares are the benchmark's
// own metrics. Without -artifacts Go makes the directory in a temporary place
// and removes it. A burst at the cap still under b7Rate is logged. Overturned
// if bursts reach the cap and stay well under 10³ (the cap, and the
// descriptors it costs, would have to grow), or if chmods return fast enough
// that a fixed handful of workers holds the rate.
//
// The profiler's heap slack for B7 is derived at b7HeapSlack.
//
// The run also reports the steps stepRecorder lists for its fsync bursts
// after the warm-up, the bursts fsync-p99-µs counts, the storm's steps
// recorded during a burst among them.
// The steps are let go before the heap check, so they add nothing to it.
func BenchmarkB7(b *testing.B) {
	b.Run("overwrite/writers=64/chmod=1000ps", benchB7)
}

// stormChmod is one chmod of the storm: which file, when its call started and
// when it returned, zero while it runs.
type stormChmod struct {
	file       int
	start, end time.Time
}

// storm chmods random files of c at b7Rate at most, until stopped, and
// records each. A ticker paces it and a pool of workers makes the calls: a
// tick that finds every worker busy is skipped, so the storm never passes the
// rate. setWorkers resizes the pool between bursts.
type storm struct {
	pool     atomic.Int64 // the storm draws from the first pool files
	target   atomic.Int64 // the workers the pool should have
	live     atomic.Int64 // the workers it has
	peak     atomic.Int64 // the most it ever had
	jobs     chan stormJob
	ctx      context.Context
	c        *bench
	mu       sync.Mutex
	chmods   []stormChmod
	failed   error
	stop     chan struct{}
	ended    chan struct{}
	workers  sync.WaitGroup
	stopOnce sync.Once
}

// stormJob is one chmod a worker makes: the file and the mode it sets.
type stormJob struct {
	file int
	mode uint32
}

func startStorm(ctx context.Context, c *bench) *storm {
	s := &storm{
		jobs:  make(chan stormJob),
		ctx:   ctx,
		c:     c,
		stop:  make(chan struct{}),
		ended: make(chan struct{}),
	}
	s.pool.Store(int64(len(c.files)))
	s.setWorkers(b7WarmWorkers)

	r := rand.New(rand.NewPCG(7, 7))

	go func() {
		defer close(s.ended)
		defer s.workers.Wait()
		defer close(s.jobs)

		tick := time.NewTicker(time.Second / b7Rate)
		defer tick.Stop()

		mode := uint32(0o600)

		for {
			select {
			case <-s.stop:
				return
			case <-tick.C:
			}

			mode ^= 0o040
			j := stormJob{
				file: r.IntN(int(s.pool.Load())),
				mode: mode,
			}

			select {
			case s.jobs <- j:
			default: // every worker is busy: skip the tick rather than pass the rate
			}
		}
	}()

	return s
}

// setWorkers sizes the pool at n: it starts the workers missing at once, and
// a worker beyond n leaves when its chmod returns.
func (s *storm) setWorkers(n int64) {
	s.target.Store(n)

	for {
		l := s.live.Load()
		if l >= n {
			return
		}

		if !s.live.CompareAndSwap(l, l+1) {
			continue
		}

		for p := s.peak.Load(); l+1 > p && !s.peak.CompareAndSwap(p, l+1); p = s.peak.Load() {
		}

		s.workers.Go(s.work)
	}
}

// work makes chmods until the jobs end or the pool has more workers than its
// target.
func (s *storm) work() {
	for j := range s.jobs {
		s.chmod(s.ctx, s.c, j)

		for {
			l := s.live.Load()
			if l <= s.target.Load() {
				break
			}

			if s.live.CompareAndSwap(l, l-1) {
				return
			}
		}
	}

	s.live.Add(-1)
}

// chmod makes one job's chmod and records it.
func (s *storm) chmod(ctx context.Context, c *bench, j stormJob) {
	s.mu.Lock()
	n := len(s.chmods)
	s.chmods = append(s.chmods, stormChmod{
		file:  j.file,
		start: time.Now(),
	})
	s.mu.Unlock()

	ch := vfs.AttrChange{Attrs: entity.Attrs{}.WithMode(j.mode)}
	start := time.Now()
	_, err := c.fs.SetAttr(ctx, c.admin, vfs.Target{H: c.files[j.file]}, ch)
	c.steps.record("chmod", time.Since(start))

	s.mu.Lock()
	defer s.mu.Unlock()

	if err != nil && s.failed == nil {
		s.failed = err
	}

	s.chmods[n].end = time.Now()
}

// started is how many chmods started between from and to, for the rate the
// storm reached in a burst.
func (s *storm) started(from, to time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0

	for _, c := range s.chmods {
		if !c.start.Before(from) && c.start.Before(to) {
			n++
		}
	}

	return n
}

// latency is the mean length of the chmods that started between from and to.
// One that has not returned by to counts as at least to - start long, so the
// slowest chmods, the ones a stalled storm is made of, are not left out; zero
// only when none started.
func (s *storm) latency(from, to time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()

	var sum time.Duration

	n := 0

	for _, c := range s.chmods {
		if !c.start.Before(from) && c.start.Before(to) {
			end := c.end
			if end.IsZero() || end.After(to) {
				end = to
			}

			sum, n = sum+end.Sub(c.start), n+1
		}
	}

	if n == 0 {
		return 0
	}

	return sum / time.Duration(n)
}

// stormWindow is what the storm did in one burst's window, to tell a slow
// burst's cause: the chmods still running at its end and the oldest of them,
// and the chmods that fell on the writers' files against the others.
type stormWindow struct {
	running    int           // started before the end and not returned by it
	oldest     time.Duration // the age at the end of the oldest of those
	onWriters  int           // started in the window on a writer's file
	writersLat time.Duration // mean latency of those that returned in it
	othersLat  time.Duration // and of the chmods on the other files
}

// window is the storm's stormWindow between from and to.
func (s *storm) window(from, to time.Time) stormWindow {
	s.mu.Lock()
	defer s.mu.Unlock()

	var w stormWindow

	var writersSum, othersSum time.Duration

	writersCount, othersCount := 0, 0

	for _, c := range s.chmods {
		if !c.start.Before(to) {
			continue
		}

		if c.end.IsZero() || c.end.After(to) {
			w.running++
			w.oldest = max(w.oldest, to.Sub(c.start))
		}

		if c.start.Before(from) {
			continue
		}

		onWriter := c.file < benchWriters
		if onWriter {
			w.onWriters++
		}

		if c.end.IsZero() || c.end.After(to) {
			continue
		}

		if onWriter {
			writersSum, writersCount = writersSum+c.end.Sub(c.start), writersCount+1
		} else {
			othersSum, othersCount = othersSum+c.end.Sub(c.start), othersCount+1
		}
	}

	if writersCount > 0 {
		w.writersLat = writersSum / time.Duration(writersCount)
	}

	if othersCount > 0 {
		w.othersLat = othersSum / time.Duration(othersCount)
	}

	return w
}

// end stops the storm and waits for its last chmod, at most
// benchBurstDeadline.
func (s *storm) end() error {
	s.stopOnce.Do(func() {
		close(s.stop)
	})

	select {
	case <-s.ended:
	case <-time.After(benchBurstDeadline):
		return fmt.Errorf("the storm's last chmod still running after %v", benchBurstDeadline)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.chmods = nil // the record is not read after the end: let it go before the heap check

	return s.failed
}

// made is how many chmods the storm has started so far.
func (s *storm) made() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.chmods)
}

// touched is the distinct writers' files a chmod ran on at some time between
// from and to: one that started before to and had not returned by from.
func (s *storm) touched(from, to time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	var files []int

	for _, c := range s.chmods {
		running := c.end.IsZero() || c.end.After(from)
		if c.file < benchWriters && c.start.Before(to) && running &&
			!slices.Contains(files, c.file) {
			files = append(files, c.file)
		}
	}

	return len(files)
}

func benchB7(b *testing.B) {
	c := composeBenchOn(b, b7Files, b7ExistenceAge, b7HeapSlack, benchSettledSettings, nil)
	ctx := b.Context()
	data := make([]byte, mib)
	c.fill(b, b5Bursts*mib)
	c.settlePool(b)

	var fsyncs []time.Duration

	steps := stepSamples{}

	most, evaluated, touchedAll, stormTotal := 0, 0, 0, 0

	var stormed time.Duration

	slowest := float64(b7Rate)

	burstFile, err := os.Create(filepath.Join(b.ArtifactDir(), "b7-bursts.txt"))
	if err != nil {
		b.Fatalf("the per-burst file: %v", err)
	}

	b.Cleanup(func() {
		_ = burstFile.Close()
	})

	b.ResetTimer()
	labSyncStart(b)

	for i := range b.N {
		s := startStorm(ctx, c)

		b.Cleanup(func() {
			_ = s.end()
		})

		stormFrom := time.Now()

		var z stormSizer

		// Burst -1 is the warm-up: it measures the first burst's length, and
		// is not evaluated.
		for k := -1; k < b5Bursts; k++ {
			if k >= 0 {
				n, w := z.next()
				s.pool.Store(n)

				if w > 0 {
					s.setWorkers(w)
				}
			}

			workers := s.target.Load()

			off := int64(max(k, 0)) * mib
			if err := together(ctx, benchWriters, func(ctx context.Context, w int) error {
				ref := vfs.Anonymous(c.files[w])
				_, err := c.fs.Write(ctx, c.admin, ref, off, data, vfs.Unstable)

				return err
			}); err != nil {
				b.Fatalf("burst %d of run %d: a write refused: %v", k+1, i+1, err)
			}

			c.txns.take()
			splits := c.splits()

			from := time.Now()

			took := make([]time.Duration, benchWriters)

			c.steps.openWindow()
			labsync.Add("win", "", 1, labsync.Now())
			if err := together(ctx, benchWriters, func(ctx context.Context, w int) error {
				start := time.Now()
				ctx = c.steps.withCallStart(ctx)
				_, err := c.fs.Commit(ctx, c.admin, vfs.Anonymous(c.files[w]), 0, 0)
				took[w] = time.Since(start)

				return err
			}); err != nil {
				b.Fatalf("burst %d of run %d: an fsync failed: %v", k+1, i+1, err)
			}

			labsync.Add("win", "", 0, labsync.Now())
			burstSteps := c.steps.closeWindow()

			engine, mixed := c.txns.take()
			splits = c.splits() - splits
			last := time.Since(from)
			now := time.Now()
			touched := s.touched(from, now)
			rate := float64(s.started(from, now)) / last.Seconds()
			lat := s.latency(from, now)
			win := s.window(from, now)

			z.measured(k, last, rate, lat)

			if k >= 0 {
				slowest = min(slowest, rate)
			}

			if k >= 0 {
				fsyncs = append(fsyncs, took...)

				steps.add(burstSteps)
			}

			b.Logf(
				"burst %d of run %d: N %d, k %d, %d workers, %.1f chmods/s, chmod latency %v, "+
					"engine transactions %d, mixed %d, splits %d",
				k+1,
				i+1,
				s.pool.Load(),
				touched,
				workers,
				rate,
				lat,
				engine,
				mixed,
				splits,
			)

			// A line a burst, written as it goes: a run that fails in burst 5 still
			// leaves bursts 0 to 5. Burst 0 is the warm-up.
			if _, err := burstFile.WriteString(burstLine(b.Name(), k+1, burstMetrics{
				workers:       float64(workers),
				rate:          rate,
				chmodMs:       milliseconds(lat),
				pool:          float64(s.pool.Load()),
				k:             float64(touched),
				windowMs:      milliseconds(last),
				running:       float64(win.running),
				oldestMs:      milliseconds(win.oldest),
				writerChmods:  float64(win.onWriters),
				writerChmodMs: milliseconds(win.writersLat),
				otherChmodMs:  milliseconds(win.othersLat),
				mixedTxns:     float64(mixed),
			})); err != nil {
				b.Fatalf("burst %d of run %d: the per-burst file: %v", k+1, i+1, err)
			}

			if k >= 0 {
				if workers == b7MaxWorkers && rate < b7Rate {
					b.Logf(
						"burst %d of run %d: the pool is at its cap of %d workers and the storm "+
							"reached %.1f chmods/s, under %d",
						k+1,
						i+1,
						b7MaxWorkers,
						rate,
						b7Rate,
					)
				}
			}

			if k < 1 || touched > b7MaxK {
				continue
			}

			// decision: a zero count is a classifier that no longer sees the
			// existence key, never a pass. The bound is RFC 8 §15.4's per batch,
			// checked through the splits (burstTxnError): the committed
			// existence transactions less the splits are at most the burst's
			// batches, which timing sets. TestTheSplitIsBoundedOverAConflictingStore bounds the
			// split over a store that surfaces every conflict; here badger
			// retries a conflict until the engine's bound cuts the call.
			// touched counts each conflicting file once over the burst, stricter
			// than the RFC's per batch bound, since no counter gives a batch's
			// files: a file retried in a later batch can fail a burst the RFC
			// allows. Loosened to a per batch count if a run shows that failure.
			if engine == 0 {
				b.Fatalf(
					"burst %d of run %d: no existence transaction classified, want at least 1",
					k+1,
					i+1,
				)
			}

			if err := burstTxnError(engine, splits, touched*b7Log2G, benchWriters); err != nil {
				b.Fatalf(
					"burst %d of run %d: %d conflicting files: %v",
					k+1,
					i+1,
					touched,
					err,
				)
			}

			most, evaluated = max(most, engine), evaluated+1
			touchedAll += touched
		}

		stormed += time.Since(stormFrom)
		stormTotal += s.made()

		if err := s.end(); err != nil {
			b.Fatalf("run %d: a chmod of the storm failed: %v", i+1, err)
		}
	}

	b.StopTimer()
	labSyncEnd(b)
	b.ReportMetric(0, "ns/op") // the run's wall time is not a latency: keep benchstat off it
	b.ReportMetric(microseconds(percentile(fsyncs, 99)), "fsync-p99-µs")
	b.ReportMetric(float64(most), "txn/stability-point")
	b.ReportMetric(float64(evaluated), "evaluated-bursts")
	b.ReportMetric(float64(touchedAll)/float64(max(evaluated, 1)), "k/evaluated-burst")
	b.ReportMetric(float64(stormTotal)/stormed.Seconds(), "chmods/s")
	b.ReportMetric(slowest, "slowest-burst-chmods/s")
	steps.report(b)

	if bursts := b.N * (b5Bursts - 1); 2*evaluated < bursts {
		b.Fatalf(
			"%d of %d bursts evaluated (burst 1 never is), want at least half: the storm touched "+
				"more than %d of the writers' files during the rest, so the bound went unchecked",
			evaluated,
			bursts,
			b7MaxK,
		)
	}
}

// milliseconds is d in milliseconds, as a metric value.
func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
