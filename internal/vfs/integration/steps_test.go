package integration

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	filesystem "github.com/cubbit/dittofs/internal/vfs"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// stepRecorder keeps how long each step of a benchmark's calls took, by step
// name, while a window is open, and drops what ends outside one. The engine
// benchmarks open a window around each burst they time and report each
// step's p50, p99 and count beside their own metrics, so a slow p99 shows
// where the time went. The steps, each timed by a wrapper the benchmark
// composition owns, never by the code under test:
//
//   - vfs-before-engine: from a call's start to its first engine call, the
//     filesystem's admission of the call and its wait for the file's lock;
//   - engine-overlay, engine-allocation, engine-write and engine-commit: the
//     engine's Overlay, Allocation, Write and Commit;
//   - engine-sync, engine-existence-commit and engine-removal-batch: the
//     engine's spans of those names, from the tracer it is built with;
//   - existence-overwrites: the engine's check for committed content under a
//     stability point;
//   - store-update, store-update-commit, store-view and store-view-wait: the
//     store's transactions, as timedKV says;
//   - chmod: a B7 storm chmod.
//
// A step is kept when it is recorded while a window is open, whoever started
// it, so a step running across a window's edge counts in the window it is
// recorded in.
//
// Steps overlap, so their rows must not be summed: the store reads inside
// engine-allocation, which asks the store, also count in store-view and
// store-view-wait.
//
// decision: the engine's waits after its sync and Badger's sync of each
// round are not timed alone, since no wrapper reaches them. The waits are
// commitThrough, for a commit that overwrites committed content, and the
// marks wait, after every commit; a marks wait that syncs the file again does
// it outside engine-sync. Together they are about engine-commit less
// engine-sync and existence-overwrites. Badger's sync is inside
// store-update-commit, for an Update that succeeds, and store-view-wait; the
// sync of an Update that fails is in store-update only. Time them alone through a span
// or a store metric once a p99 needs them apart.
type stepRecorder struct {
	now func() time.Time

	// open is written under mu; record also reads it without, so that a step
	// that ends outside a window takes no lock.
	open atomic.Bool

	mu   sync.Mutex
	took stepSamples
}

// stepSamples is the durations of each step, by name.
type stepSamples map[string][]time.Duration

// metricReporter is what reports a benchmark's metrics: a *testing.B.
type metricReporter interface {
	ReportMetric(n float64, unit string)
}

func newStepRecorder(now func() time.Time) *stepRecorder {
	return &stepRecorder{now: now}
}

// record keeps that step name took d, if a window is open.
func (s *stepRecorder) record(name string, d time.Duration) {
	if !s.open.Load() {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// The window may have closed before the lock was taken.
	if s.open.Load() {
		s.took[name] = append(s.took[name], d)
	}
}

// openWindow starts keeping what ends from now on.
func (s *stepRecorder) openWindow() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.took = stepSamples{}
	s.open.Store(true)
}

// closeWindow stops keeping and returns what was kept since openWindow.
func (s *stepRecorder) closeWindow() stepSamples {
	s.mu.Lock()
	defer s.mu.Unlock()

	took := s.took
	s.open.Store(false)
	s.took = nil

	return took
}

// add appends o's samples to a's.
func (a stepSamples) add(o stepSamples) {
	for name, d := range o {
		a[name] = append(a[name], d...)
	}
}

// report reports each step's p50 and p99 in microseconds and its count, as
// step-<name>-p50-µs, step-<name>-p99-µs and step-<name>-n.
func (a stepSamples) report(r metricReporter) {
	for _, name := range slices.Sorted(maps.Keys(a)) {
		took := a[name]
		r.ReportMetric(microseconds(percentile(took, 50)), "step-"+name+"-p50-µs")
		r.ReportMetric(microseconds(percentile(took, 99)), "step-"+name+"-p99-µs")
		r.ReportMetric(float64(len(took)), "step-"+name+"-n")
	}
}

// timedKV passes every call through to the store's KV and times Update and
// View: store-update and store-view from the call to its return;
// store-update-commit, for an Update that succeeds, from the last run of fn to
// the return, the Badger commit and the wait for the sync after it;
// store-view-wait from the call to the first run of fn, the wait for the sync
// of what the view reads.
type timedKV struct {
	kv.KV

	steps *stepRecorder
}

func (t timedKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	start := t.steps.now()

	var fnEnd time.Time

	err := t.KV.Update(ctx, func(tx kv.Txn) error {
		err := fn(tx)
		fnEnd = t.steps.now()

		return err
	})

	end := t.steps.now()
	t.steps.record("store-update", end.Sub(start))

	if err == nil {
		t.steps.record("store-update-commit", end.Sub(fnEnd))
	}

	return err
}

func (t timedKV) View(ctx context.Context, fn func(kv.Reader) error) error {
	start := t.steps.now()

	var fnStart time.Time

	err := t.KV.View(ctx, func(r kv.Reader) error {
		if fnStart.IsZero() {
			fnStart = t.steps.now()
		}

		return fn(r)
	})

	end := t.steps.now()
	t.steps.record("store-view", end.Sub(start))

	if !fnStart.IsZero() {
		t.steps.record("store-view-wait", fnStart.Sub(start))
	}

	return err
}

// spanStep is the step name of span op: engine.sync is engine-sync.
var spanStep = strings.NewReplacer(".", "-", "_", "-")

// timedTracer is inner, timing every span from its start to its end.
func timedTracer(steps *stepRecorder, inner engine.Tracer) engine.Tracer {
	return func(ctx context.Context, op string, attrs ...slog.Attr) (context.Context, func(error)) {
		start := steps.now()
		ctx, end := inner(ctx, op, attrs...)

		return ctx, func(err error) {
			end(err)
			steps.record(spanStep.Replace(op), steps.now().Sub(start))
		}
	}
}

// timedExistence is the engine's Existence, timing Overwrites.
type timedExistence struct {
	engine.Existence

	steps *stepRecorder
}

func (t timedExistence) Overwrites(
	ctx context.Context,
	share entity.ShareID,
	file entity.FileID,
	runs []entity.Extent,
) (bool, error) {
	start := t.steps.now()
	yes, err := t.Existence.Overwrites(ctx, share, file, runs)
	t.steps.record("existence-overwrites", t.steps.now().Sub(start))

	return yes, err
}

// timedContent is the engine as the filesystem calls it, timing Overlay,
// Allocation, Write and Commit as engine-overlay, engine-allocation,
// engine-write and engine-commit. A benchmark call marked with withCallStart
// also records vfs-before-engine: from the call's start to the first of these
// it makes, the filesystem's own work before the engine.
type timedContent struct {
	filesystem.Content

	steps *stepRecorder
}

// callStart is when one benchmark call started, and whether its first
// engine call was recorded.
type callStart struct {
	at   time.Time
	seen atomic.Bool
}

// callStartKey is the context key withCallStart sets.
type callStartKey struct{}

// engineCall starts timing the engine call step, and answers the function
// that records it once the call returns.
func (t timedContent) engineCall(ctx context.Context, step string) func() {
	start := t.steps.now()
	if c, ok := ctx.Value(callStartKey{}).(*callStart); ok && c.seen.CompareAndSwap(false, true) {
		t.steps.record("vfs-before-engine", start.Sub(c.at))
	}

	return func() { t.steps.record(step, t.steps.now().Sub(start)) }
}

func (t timedContent) Overlay(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
) (filesystem.Overlay, bool, error) {
	defer t.engineCall(ctx, "engine-overlay")()

	return t.Content.Overlay(ctx, s, f)
}

func (t timedContent) Allocation(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
	off, limit int64,
) (entity.Span, error) {
	defer t.engineCall(ctx, "engine-allocation")()

	return t.Content.Allocation(ctx, s, f, off, limit)
}

func (t timedContent) Write(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
	off int64,
	p []byte,
	o filesystem.WriteOpts,
) (vfs.Verifier, error) {
	defer t.engineCall(ctx, "engine-write")()

	return t.Content.Write(ctx, s, f, off, p, o)
}

func (t timedContent) Commit(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
	off, n int64,
) (vfs.Verifier, uint64, error) {
	defer t.engineCall(ctx, "engine-commit")()

	return t.Content.Commit(ctx, s, f, off, n)
}

// withCallStart marks ctx as one benchmark call that started now.
func (s *stepRecorder) withCallStart(ctx context.Context) context.Context {
	return context.WithValue(ctx, callStartKey{}, &callStart{at: s.now()})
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
