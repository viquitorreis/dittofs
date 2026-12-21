package integration

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	filesystem "github.com/cubbit/dittofs/internal/vfs"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// squareClock answers its k-th read k*k milliseconds after the epoch, so
// every gap between two reads is a different length and a step timed from
// the wrong read shows as a wrong duration.
type squareClock struct {
	mu    sync.Mutex
	reads int64
}

func (c *squareClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.reads++

	return time.UnixMilli(c.reads * c.reads)
}

// metricSink keeps the metrics reported to it, by unit.
type metricSink map[string]float64

func (m metricSink) ReportMetric(n float64, unit string) { m[unit] = n }

// openSteps is a recorder on a fresh squareClock, its window open.
func openSteps() *stepRecorder {
	s := newStepRecorder((&squareClock{}).now)
	s.openWindow()

	return s
}

// wantSteps fails t unless got holds exactly want.
func wantSteps(t *testing.T, got, want stepSamples) {
	t.Helper()

	if !maps.EqualFunc(got, want, slices.Equal) {
		t.Errorf("steps = %v, want %v", got, want)
	}
}

func TestStepRecorderKeepsOnlyTheOpenWindow(t *testing.T) {
	s := newStepRecorder((&squareClock{}).now)
	s.record("before", time.Millisecond)

	s.openWindow()
	s.record("a", 2*time.Millisecond)
	s.record("a", 3*time.Millisecond)
	s.record("b", 4*time.Millisecond)
	first := s.closeWindow()
	s.record("after", 5*time.Millisecond)

	wantSteps(t, first, stepSamples{
		"a": {2 * time.Millisecond, 3 * time.Millisecond},
		"b": {4 * time.Millisecond},
	})

	s.openWindow()
	s.record("a", 6*time.Millisecond)
	second := s.closeWindow()
	wantSteps(t, second, stepSamples{"a": {6 * time.Millisecond}})

	all := stepSamples{}
	all.add(first)
	all.add(second)
	wantSteps(t, all, stepSamples{
		"a": {2 * time.Millisecond, 3 * time.Millisecond, 6 * time.Millisecond},
		"b": {4 * time.Millisecond},
	})
}

func TestStepSamplesReport(t *testing.T) {
	a := make([]time.Duration, 0, 100)
	for i := 100; i >= 1; i-- {
		a = append(a, time.Duration(i)*time.Microsecond)
	}

	got := metricSink{}
	stepSamples{"a": a, "b": {7 * time.Microsecond}}.report(got)

	want := metricSink{
		"step-a-p50-µs": 50, "step-a-p99-µs": 99, "step-a-n": 100,
		"step-b-p50-µs": 7, "step-b-p99-µs": 7, "step-b-n": 1,
	}
	if !maps.Equal(got, want) {
		t.Errorf("reported metrics = %v, want %v", got, want)
	}
}

// openKV is a Badger store under t.TempDir.
func openKV(t *testing.T) kv.KV {
	t.Helper()

	db, err := badgerkv.Open(badgerkv.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}

	t.Cleanup(func() { _ = db.Close() })

	return db
}

// setK sets k to v.
func setK(tx kv.Txn) error { return tx.Set([]byte("k"), []byte("v")) }

// readK reads k in one View of db.
func readK(ctx context.Context, db kv.KV) ([]byte, error) {
	var got []byte

	err := db.View(ctx, func(r kv.Reader) error {
		var err error

		got, err = r.Get([]byte("k"))

		return err
	})

	return got, err
}

func TestTimedKVUpdate(t *testing.T) {
	steps := openSteps()
	db := timedKV{KV: openKV(t), steps: steps}

	// Reads: 1 ms at the call, 4 ms in fn, 9 ms once fn returns, 16 ms on
	// return.
	err := db.Update(t.Context(), func(tx kv.Txn) error {
		steps.now()
		return setK(tx)
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"store-update":        {15 * time.Millisecond},
		"store-update-commit": {7 * time.Millisecond},
	})

	if got, err := readK(t.Context(), db.KV); err != nil || string(got) != "v" {
		t.Errorf("k after the timed update = %q, %v, want %q, nil", got, err, "v")
	}
}

func TestTimedKVView(t *testing.T) {
	steps := openSteps()
	db := timedKV{KV: openKV(t), steps: steps}

	if err := db.KV.Update(t.Context(), setK); err != nil {
		t.Fatalf("update: %v", err)
	}

	// Reads: 1 ms at the call, 4 ms as fn starts, 9 ms in fn, 16 ms on
	// return.
	var got []byte

	err := db.View(t.Context(), func(r kv.Reader) error {
		steps.now()

		var err error

		got, err = r.Get([]byte("k"))

		return err
	})
	if err != nil || string(got) != "v" {
		t.Errorf("timed view of k = %q, %v, want %q, nil", got, err, "v")
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"store-view":      {15 * time.Millisecond},
		"store-view-wait": {3 * time.Millisecond},
	})
}

// A View the store retries counts its wait to the first run of fn: the fault
// answers the first get a conflict, so fn runs twice.
func TestTimedKVViewRetried(t *testing.T) {
	steps := openSteps()
	fault := kvtest.NewFaultKV(openKV(t))
	db := timedKV{KV: fault, steps: steps}

	if err := fault.Update(t.Context(), setK); err != nil {
		t.Fatalf("update: %v", err)
	}

	schedule, err := sim.NewSchedule(1, nil, sim.Rule{
		Op:     kvtest.OpGet,
		Key:    "*",
		Count:  1,
		Action: sim.FaultAction{Err: kv.ErrConflict},
	})
	if err != nil {
		t.Fatalf("schedule: %v", err)
	}

	fault.SetFault(schedule)

	// Reads: 1 ms at the call, 4 ms as fn first starts, 9 and 16 ms in its
	// two runs, 25 ms on return.
	runs := 0

	err = db.View(t.Context(), func(r kv.Reader) error {
		steps.now()

		runs++
		_, err := r.Get([]byte("k"))

		return err
	})
	if err != nil || runs != 2 {
		t.Errorf("retried view = %v after %d runs of fn, want nil after 2", err, runs)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"store-view":      {24 * time.Millisecond},
		"store-view-wait": {3 * time.Millisecond},
	})
}

// An Update the store retries counts its commit from the last run of fn: the
// fault answers the first get a conflict, so fn runs twice.
func TestTimedKVUpdateRetried(t *testing.T) {
	steps := openSteps()
	fault := kvtest.NewFaultKV(openKV(t))
	db := timedKV{KV: fault, steps: steps}

	if err := fault.Update(t.Context(), setK); err != nil {
		t.Fatalf("update: %v", err)
	}

	schedule, err := sim.NewSchedule(1, nil, sim.Rule{
		Op:     kvtest.OpGet,
		Key:    "*",
		Count:  1,
		Action: sim.FaultAction{Err: kv.ErrConflict},
	})
	if err != nil {
		t.Fatalf("schedule: %v", err)
	}

	fault.SetFault(schedule)

	// Reads: 1 ms at the call, 4 and 9 ms in and after the first run of fn,
	// 16 and 25 ms in and after the second, 36 ms on return.
	runs := 0

	err = db.Update(t.Context(), func(tx kv.Txn) error {
		steps.now()

		runs++
		_, err := tx.Get([]byte("k"))

		return err
	})
	if err != nil || runs != 2 {
		t.Errorf("retried update = %v after %d runs of fn, want nil after 2", err, runs)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"store-update":        {35 * time.Millisecond},
		"store-update-commit": {11 * time.Millisecond},
	})
}

func TestTimedKVUpdateThatFails(t *testing.T) {
	steps := openSteps()
	db := timedKV{KV: openKV(t), steps: steps}
	failed := errors.New("failed")

	// Reads: 1 ms at the call, 4 ms once fn returns, 9 ms on return.
	if err := db.Update(t.Context(), func(kv.Txn) error { return failed }); !errors.Is(err, failed) {
		t.Fatalf("timed update = %v, want %v", err, failed)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{"store-update": {8 * time.Millisecond}})
}

func TestTimedTracer(t *testing.T) {
	c := compose(t)
	before := len(c.Spans())

	steps := openSteps()

	// The kit's tracer, reading the clock once as each span opens, so the
	// opening takes an interval of its own and a span timed from after it
	// shows.
	ticking := func(ctx context.Context, op string, attrs ...slog.Attr) (context.Context, func(error)) {
		steps.now()

		return c.Trace(ctx, op, attrs...)
	}
	trace := timedTracer(steps, ticking)

	// Reads: 1, 4 and 9 ms for the outer span's start, its opening and the
	// inner span's start, 16 ms for the inner opening, 25 and 36 ms for their
	// ends.
	ctx, endOuter := trace(t.Context(), "engine.sync")
	_, endInner := trace(ctx, "engine.existence_commit")
	endInner(nil)
	endOuter(nil)

	// The engine kit's tracer keeps a span once ended, under the span of the
	// context it was opened in.
	got := c.Spans()[before:]
	if len(got) != 2 || got[0].Name != "engine.existence_commit" || got[1].Name != "engine.sync" {
		t.Fatalf("spans ended = %v, want engine.existence_commit then engine.sync", got)
	}

	if got[0].Parent != got[1] {
		t.Errorf("parent of %s = %v, want the engine.sync span", got[0].Name, got[0].Parent)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"engine-existence-commit": {16 * time.Millisecond},
		"engine-sync":             {35 * time.Millisecond},
	})
}

// tickingExistence passes Overwrites through, reading the clock once inside
// it, so the call takes an interval of its own and a step timed from the wrong
// side of it shows.
type tickingExistence struct {
	engine.Existence

	now func() time.Time
}

func (t tickingExistence) Overwrites(
	ctx context.Context,
	share entity.ShareID,
	file entity.FileID,
	runs []entity.Extent,
) (bool, error) {
	t.now()

	return t.Existence.Overwrites(ctx, share, file, runs)
}

// tickingContent is tickingExistence for the engine calls timedContent times.
type tickingContent struct {
	filesystem.Content

	now func() time.Time
}

func (t tickingContent) Overlay(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
) (filesystem.Overlay, bool, error) {
	t.now()

	return t.Content.Overlay(ctx, s, f)
}

func (t tickingContent) Allocation(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
	off, limit int64,
) (entity.Span, error) {
	t.now()

	return t.Content.Allocation(ctx, s, f, off, limit)
}

func (t tickingContent) Write(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
	off int64,
	p []byte,
	o filesystem.WriteOpts,
) (vfs.Verifier, error) {
	t.now()

	return t.Content.Write(ctx, s, f, off, p, o)
}

func (t tickingContent) Commit(
	ctx context.Context,
	s entity.ShareID,
	f entity.FileID,
	off, n int64,
) (vfs.Verifier, uint64, error) {
	t.now()

	return t.Content.Commit(ctx, s, f, off, n)
}

func TestTimedExistenceOverwrites(t *testing.T) {
	c := compose(t)
	_, id := c.File("f")

	steps := openSteps()

	var e engine.Existence = timedExistence{
		Existence: tickingExistence{Existence: c.FS.Store.Existence(), now: steps.now},
		steps:     steps,
	}

	runs := []entity.Extent{{Offset: 0, Length: 7}}

	// Reads: 1, 4 and 9 ms before, in and after the first call, 16, 25 and
	// 36 ms for the second.
	got, err := e.Overwrites(t.Context(), c.Share.ID, id, runs)
	if err != nil || got {
		t.Errorf("timed Overwrites of empty f = %v, %v, want false, nil", got, err)
	}

	got, err = e.Overwrites(t.Context(), c.Share.ID, entity.NewFileID(), runs)
	if !errors.Is(err, entity.ErrStale) || got {
		t.Errorf("timed Overwrites of a missing file = %v, %v, want false, ErrStale", got, err)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"existence-overwrites": {8 * time.Millisecond, 20 * time.Millisecond},
	})
}

func TestTimedContentFirstEngineCall(t *testing.T) {
	steps := openSteps()
	c := composeOver(t, func(_ *composition, e filesystem.Content) filesystem.Content {
		return timedContent{Content: tickingContent{Content: e, now: steps.now}, steps: steps}
	})
	h, _ := c.File("f")

	write := func(ctx context.Context) {
		t.Helper()

		_, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(h), 0, []byte("content"), vfs.FileSync)
		if err != nil {
			t.Fatalf("write f: %v", err)
		}
	}

	// Each engine call reads the clock before, in and after it. The first
	// write lands past the size of an empty file: Overlay, Overlay, Write,
	// Overlay, Commit, after one read for the call's start (1 ms).
	write(steps.withCallStart(t.Context()))

	wantSteps(t, steps.closeWindow(), stepSamples{
		"vfs-before-engine": {3 * time.Millisecond},
		"engine-overlay":    {12 * time.Millisecond, 24 * time.Millisecond, 48 * time.Millisecond},
		"engine-write":      {36 * time.Millisecond},
		"engine-commit":     {60 * time.Millisecond},
	})

	// The second writes over that content, so Allocation is asked for it.
	steps.openWindow()
	write(steps.withCallStart(t.Context()))

	wantSteps(t, steps.closeWindow(), stepSamples{
		"vfs-before-engine": {35 * time.Millisecond},
		"engine-overlay":    {76 * time.Millisecond, 100 * time.Millisecond, 124 * time.Millisecond},
		"engine-allocation": {88 * time.Millisecond},
		"engine-write":      {112 * time.Millisecond},
		"engine-commit":     {136 * time.Millisecond},
	})

	// No call start: the engine calls are timed, nothing before them.
	steps.openWindow()

	if _, err := c.fs.Commit(t.Context(), c.admin, vfs.Anonymous(h), 0, 0); err != nil {
		t.Fatalf("commit f: %v", err)
	}

	wantSteps(t, steps.closeWindow(), stepSamples{
		"engine-overlay": {148 * time.Millisecond},
		"engine-commit":  {160 * time.Millisecond},
	})
}
