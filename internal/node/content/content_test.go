package content_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/node/content"
	"github.com/cubbit/dittofs/internal/prof"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/health/monitor"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/kit"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/raw"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/openstate"
	"github.com/cubbit/dittofs/pkg/sim"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// Compose over a real store and an initialised journal directory, its
// caller passing no clock to the journal: Open opens the journal recorded
// under the expected identity and refuses another, the Tracer's span ends,
// and a clone's hold taken through Holds is held by the table Compose
// returned.
func TestCompose(t *testing.T) {
	ctx := t.Context()
	w := composed(t)
	table, d, dir := w.table, w.deps, w.deps.Devices[0]

	j, err := d.Open(ctx, dir, journal.Version{}, w.id, nil)
	if err != nil {
		t.Fatalf("Open of the journal under its own identity: got %v, want it opened", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("close the journal: %v", err)
	}
	if j, err := d.Open(ctx, dir, journal.Version{}, journal.JournalID{9}, nil); err == nil {
		_ = j.Close()
		t.Errorf("Open under another identity: got the journal, want a refusal")
	}

	if _, end := d.Tracer(ctx, "span"); end == nil {
		t.Errorf("Tracer: got a nil end, want a function ending the span")
	} else {
		end(nil)
	}

	o, err := d.Holds.Hold(ctx, w.cloned(t))
	if err != nil {
		t.Fatalf("Hold of the clone's source: %v", err)
	}
	if err := table.Opens().CloneClose(ctx, o); err != nil {
		t.Errorf("CloneClose on Compose's table of the hold Holds took: got %v, want the table holding it", err)
	}
}

// wiring is what composed built.
type wiring struct {
	fs    *metadatatest.FS
	table *openstate.Table
	deps  engine.Deps
	e     *engine.Engine
	id    journal.JournalID // the journal initialised in the one device
	dir   string            // the device's journal directory
}

// composed is Compose over a real store and an initialised journal, its
// caller passing no clock to the journal, and the engine built from it.
func composed(t *testing.T) wiring {
	t.Helper()
	return composedWith(t, nil)
}

// composedWith is composed over the host's tracer, nil for none.
func composedWith(t *testing.T, tr trace.Tracer) wiring {
	t.Helper()
	fs := metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		db, err := badgerkv.Open(badgerkv.Options{})
		if err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		return db
	})
	dir := t.TempDir()
	// Two append streams: at the default sixteen a journal makes a content and
	// a headroom spare per stream, a pool the first write waits on while each
	// refused retry spends a version.
	opts := []journal.Option{journaltest.SuitableMount(), journal.WithSettings(journal.Settings{Streams: 2})}
	id, err := journal.Init(t.Context(), dir, journal.InstallationID{1}, opts...)
	if err != nil {
		t.Fatalf("journal init: %v", err)
	}
	table, d, err := content.Compose(content.Params{
		Node:    node,
		Devices: []string{dir},
		Store:   fs.Store,
		Clock:   sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Watch:   monitor.NewWatchdog(sim.NewTestClock(time.Time{})),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Journal: opts,
		Tracer:  tr,
	})
	if err != nil {
		t.Fatalf("Compose: %v", err)
	}
	e, err := engine.New(d)
	if err != nil {
		t.Fatalf("engine: %v", err)
	}
	return wiring{fs: fs, table: table, deps: d, e: e, id: id, dir: dir}
}

// The composition hands the engine no Salvage and no salvage.path, so a
// default node, offload off, runs no salvage round: its stranded tags stay
// held as before, nothing is exported and no stranded_export_failed is
// raised. A composition that turns salvage on fails here.
func TestComposeRunsNoSalvage(t *testing.T) {
	d := composed(t).deps
	if d.Salvage != nil || d.SalvagePath != "" || d.SalvageCheck != nil {
		t.Errorf("composed Deps: Salvage %v, SalvagePath %q, SalvageCheck set %v; want none, salvage off until offload is on", d.Salvage, d.SalvagePath, d.SalvageCheck != nil)
	}
}

// node is the node composed builds for.
var node = entity.NodeID{1}

// failingClose is the engine with its Close failing on cue, as one whose
// clone batches did not finish within the close's bound does.
type failingClose struct {
	*engine.Engine
	fail bool
}

func (f *failingClose) Close(ctx context.Context) error {
	if f.fail {
		return errors.New("injected")
	}
	return f.Engine.Close(ctx)
}

// epoch is the node epoch the store records for node.
func epoch(t *testing.T, s *metadata.Store) uint64 {
	t.Helper()
	rec, _, err := s.Nodes().Node(t.Context(), node)
	if err != nil {
		t.Fatalf("read the node's record: %v", err)
	}
	return rec.Epoch
}

// Open state is running between Start and Stop, and stopped once Stop closed
// the engine. An engine whose close fails leaves open state running, a
// shard still served, and a later Stop closes the engine and stops open
// state. Open state starts before the engine, so a Start the engine refuses
// has raised the node epoch, and stops open state again. A stopped table
// refuses serving a shard.
func TestStartAndStop(t *testing.T) {
	prof.Watch(t, prof.Options{})
	noOrder := func(entity.FileID) func() { return func() {} }

	w := composed(t)
	if err := content.Start(t.Context(), w.table, w.e, &enginetest.Sink{}, noOrder, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := w.table.Recovery().ServeShard(t.Context(), w.fs.Share.ID, w.fs.Share.Shard, 1); err != nil {
		t.Errorf("serve a shard after Start: got %v, want open state running", err)
	}
	if err := content.Stop(t.Context(), w.table, w.e); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := w.table.Recovery().ServeShard(t.Context(), w.fs.Share.ID, w.fs.Share.Shard, 2); !errors.Is(err, openstate.ErrStopped) {
		t.Errorf("serve a shard after Stop: got %v, want ErrStopped", err)
	}

	w = composed(t)
	if err := content.Start(t.Context(), w.table, w.e, &enginetest.Sink{}, noOrder, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	e := &failingClose{Engine: w.e, fail: true}
	if err := content.Stop(t.Context(), w.table, e); err == nil || !strings.HasPrefix(err.Error(), "engine: ") {
		t.Fatalf("Stop with the engine's close failing: got %v, want the engine's error", err)
	}
	if err := w.table.Recovery().ServeShard(t.Context(), w.fs.Share.ID, w.fs.Share.Shard, 1); err != nil {
		t.Errorf("serve a shard after a Stop whose engine close failed: got %v, want open state still running", err)
	}
	e.fail = false
	if err := content.Stop(t.Context(), w.table, e); err != nil {
		t.Fatalf("a second Stop once the engine closes: %v", err)
	}
	if err := w.table.Recovery().ServeShard(t.Context(), w.fs.Share.ID, w.fs.Share.Shard, 2); !errors.Is(err, openstate.ErrStopped) {
		t.Errorf("serve a shard after the second Stop: got %v, want ErrStopped", err)
	}

	w = composed(t)
	if err := w.e.Close(t.Context()); err != nil {
		t.Fatalf("close the engine before its start: %v", err)
	}
	before := epoch(t, w.fs.Store)
	if err := content.Start(t.Context(), w.table, w.e, &enginetest.Sink{}, noOrder, nil); err == nil || !strings.HasPrefix(err.Error(), "engine: ") {
		t.Fatalf("Start of a closed engine: got %v, want the engine's refusal", err)
	}
	if got := epoch(t, w.fs.Store); got != before+1 {
		t.Errorf("node epoch after a Start the engine refused: got %d, want %d, open state started first", got, before+1)
	}
	if err := w.table.Recovery().ServeShard(t.Context(), w.fs.Share.ID, w.fs.Share.Shard, 1); !errors.Is(err, openstate.ErrStopped) {
		t.Errorf("serve a shard after a Start the engine refused: got %v, want ErrStopped", err)
	}
}

// conditionNamed is the condition named name among cs, and whether there is one.
func conditionNamed(cs []engine.Condition, name string) (engine.Condition, bool) {
	for _, c := range cs {
		if c.Name == name {
			return c, true
		}
	}

	return engine.Condition{}, false
}

// plant writes the bytes of segment id into the device's journal directory.
func (w wiring) plant(t *testing.T, id uint64, b []byte) {
	t.Helper()

	if err := os.WriteFile(filepath.Join(w.dir, fmt.Sprintf("%020d.seg", id)), b, 0o600); err != nil {
		t.Fatalf("plant segment %d: %v", id, err)
	}
}

// An open that meets a record this journal never writes, a verifying record
// whose version carries an epoch, fails Start: it is no refusal of the open,
// no retry can clear it, so the engine raises no journal_open_refused and
// arms no retry. The damage the open once refused for, a named predecessor
// cut short, it counts and opens over: the whole missing end is a range that
// names no record, counted against its reconcile record, and Start succeeds.
// The journal then owes the metadata reconcile, which this version does not
// run, so the engine keeps the journal open and refuses its shares under
// journal_unreconciled.
func TestStartOverARecoveryRefusal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		plant  func(t *testing.T, w wiring)
		failed error // what Start's error must wrap, nil when Start succeeds
	}{
		{
			name: "a record of another writer",
			plant: func(t *testing.T, w wiring) {
				b := raw.SegmentHeader{Identity: w.id, ID: 1}.Bytes()
				b = append(b, raw.Record{
					Identity: w.id, Segment: 1, Kind: 1, Seq: 100,
					FileID:       [16]byte{7},
					Length:       32,
					Version:      raw.Version{Epoch: 1, Counter: 5},
					RecordOffset: uint32(len(b)),
					Write:        &raw.WriteBody{MTime: 1, Payload: make([]byte, 32)},
				}.Bytes()...)
				w.plant(t, 1, b)
			},
			failed: journal.ErrUnknownFormat,
		},
		{
			name: "a named predecessor cut short",
			plant: func(t *testing.T, w wiring) {
				w.plant(t, 1, make([]byte, 20))
				w.plant(t, 2, raw.SegmentHeader{Identity: w.id, ID: 2, Predecessor: 1}.Bytes())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := composed(t)
			tc.plant(t, w)

			if err := w.fs.Store.RecordJournal(t.Context(), w.id, node, entity.JournalDir(w.dir)); err != nil {
				t.Fatalf("record the journal: %v", err)
			}

			share := enginetest.ShareOf(t, w.fs.Store, w.fs.Share.ID, 1<<20)
			noOrder := func(entity.FileID) func() { return func() {} }
			err := content.Start(t.Context(), w.table, w.e, &enginetest.Sink{}, noOrder, []engine.Share{share})

			if tc.failed != nil {
				if !errors.Is(err, tc.failed) {
					t.Fatalf("Start = %v, want it failed with %v", err, tc.failed)
				}

				if cs := w.e.Stats().Journals[w.dir].Conditions; len(cs) != 0 {
					t.Errorf("conditions after a failed Start = %+v, want none: no journal_open_refused, no retry", cs)
				}

				return
			}

			if err != nil {
				t.Fatalf("Start = %v, want nil: the counted range is opened over, never refused", err)
			}

			t.Cleanup(func() { _ = content.Stop(context.Background(), w.table, w.e) })

			for _, c := range w.e.Stats().Journals[w.dir].Conditions {
				if c.Name == "journal_open_refused" {
					t.Errorf("journal_open_refused was raised over a counted range: %+v", c)
				}
			}

			st := w.e.Stats().Journals[w.dir].Stats
			if st == nil {
				t.Fatal("the journal's snapshot is nil after a Start that opened it")
			}
			if !st.Recovery.Owed {
				t.Errorf("the counted range left the journal's Recovery.Owed false, want the reconcile owed")
			}
			if len(st.Recovery.Ranges) == 0 {
				t.Errorf("the whole missing end counts no range: Recovery.Ranges is empty, want the counted range")
			}

			c, ok := conditionNamed(w.e.Stats().Journals[w.dir].Conditions, "journal_unreconciled")
			if !ok {
				t.Error("journal_unreconciled was not raised over a journal that owes the reconcile")
			} else if !strings.Contains(c.Detail, "this open counted 1 lost synced tail(s) or range(s) that name no record") {
				t.Errorf("Detail = %q, want the counted range named", c.Detail)
			}

			if w.e.Stats().Shares[share.ID].Refused == nil {
				t.Error("the share is not refused, want it refused: the debt is not served over")
			}
		})
	}
}

// Compose over a tracer adapts it into the journal's Tracer option: a commit
// and a repack pass each reach the recorder as a span named
// journal.<op>, and every journal span, whatever its op, carries the journal
// as its identity attribute — the hex of the identity the open resolved. With no tracer,
// TestCompose covers the same composition: the journal opens with no tracer
// at all, and its drives work.
func TestComposeAdaptsTheTracerToTheJournal(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)).Tracer("dittofs")

	w := composedWith(t, tracer)
	j, err := w.deps.Open(t.Context(), w.dir, journal.Version{}, w.id, nil)
	if err != nil {
		t.Fatalf("Open of the journal under its own identity: got %v, want it opened", err)
	}
	t.Cleanup(func() { _ = j.Close() })

	// The journal issues no version until its first limit, as the fixture
	// sets one on every open of its own. Every refused retry below spends a
	// version, so the limit exceeds what RetrySpare can spend: the loop ends
	// on a spare or on RetrySpare's own bound, never on the version limit.
	if err := j.SetVersionLimit(journal.Version{Counter: 2 * journaltest.SpareAttempts}); err != nil {
		t.Fatalf("SetVersionLimit of the composed journal: %v", err)
	}
	h, err := j.Share(journal.ShareTag(1), 0, journal.Version{})
	if err != nil {
		t.Fatalf("Share of the opened journal: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	file := journal.NewFileID([16]byte{'t'})
	// A fresh open fills its spare pool in the background, so the first
	// write retries until the pool has one, as the journal's own fixtures do.
	if err := journaltest.RetrySpare(func() error {
		_, err := h.WriteAt(t.Context(), file, 0, []byte("the traced write"), 0)
		return err
	}); err != nil {
		t.Fatalf("WriteAt through the composed journal: %v", err)
	}
	if _, err := h.Sync(t.Context(), file); err != nil {
		t.Fatalf("Sync through the composed journal: %v", err)
	}
	if _, err := j.Repack(t.Context(), journaltest.FixtureSegmentCap, journal.RepackScope{}); err != nil && !errors.Is(err, journal.ErrNotImplemented) {
		t.Fatalf("Repack through the composed journal: %v", err)
	}

	counts := map[string]int{}
	var ident string
	for _, s := range sr.Ended() {
		if !strings.HasPrefix(s.Name(), "journal.") {
			continue
		}
		counts[s.Name()]++
		named := false
		for _, a := range s.Attributes() {
			if string(a.Key) == "journal" {
				ident, named = a.Value.AsString(), true
				if want := hex.EncodeToString(w.id[:]); ident != want {
					t.Errorf("span %s names the journal %s, want the hex of the identity Open resolved, %s", s.Name(), ident, want)
				}
			}
		}
		if !named {
			t.Errorf("span %s carries no journal attribute, want every journal span to name its journal", s.Name())
		}
	}
	for _, name := range []string{"journal.sync", "journal.repack_pass"} {
		if counts[name] < 1 {
			t.Errorf("no %s span after the drives, want at least the one the commit or the repack pass ran (spans seen: %v)", name, counts)
		}
	}
	if ident == "" {
		t.Fatalf("no journal span carried the journal attribute (spans seen: %v)", counts)
	}
}

// RFC 8 §2.5 step 1, RFC 28 §3.3: the composed Open hands the journal the
// sync marks it is given. Over a real directory with the power loss
// simulated beneath the journal, a record is written and synced, the power
// lost, and the record's bytes flipped on disk. Opened with the mark its
// sync returned, the journal knows the record was acknowledged and does not
// cut it as a torn tail: it opens with the record recovered as a synced loss,
// which the engine serves as Lost. Opened with no marks, the same directory
// opens with the record cut and no loss reported, which is the open the
// engine made before it passed the marks.
func TestComposeOpensTheJournalWithItsMarks(t *testing.T) {
	for _, c := range []struct {
		name  string
		marks bool
	}{
		{"with the sync's marks", true},
		{"with no marks", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			seam, err := kit.NewSeam(dir)
			if err != nil {
				t.Fatalf("seam: %v", err)
			}
			clock := sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			// Small segments and few streams: the open after the crash
			// scans every segment, and the format's own size makes that
			// scan, not the open's decision, the test's whole cost.
			settings := journal.Settings{Streams: 2, SpareTarget: 2}
			journaltest.SetSegmentCap(&settings, journaltest.FixtureSegmentCap)
			opts := []journal.Option{journaltest.SuitableMount(), journal.WithStorage(seam.FS()), journal.WithClock(clock), journal.WithSettings(settings)}
			id, err := journal.Init(ctx, dir, journal.InstallationID{1}, opts...)
			if err != nil {
				t.Fatalf("journal init: %v", err)
			}

			j, err := journal.Open(ctx, dir, journal.Version{}, id, nil, opts...)
			if err != nil {
				t.Fatalf("Open before the crash: %v", err)
			}
			// Every retry RetrySpare makes for want of a spare spends a
			// version, so the limit exceeds what it can spend: the write
			// ends on a spare or on RetrySpare's own bound, never on the
			// version limit.
			if err := j.SetVersionLimit(journal.Version{Counter: 2 * journaltest.SpareAttempts}); err != nil {
				t.Fatalf("SetVersionLimit: %v", err)
			}
			h, err := j.Share(journal.ShareTag(1), 0, journal.Version{})
			if err != nil {
				t.Fatalf("Share: %v", err)
			}
			file := journal.NewFileID([16]byte{'l'})
			p := []byte(strings.Repeat("lost", 1024))
			if err := journaltest.RetrySpare(func() error {
				_, err := h.WriteAt(ctx, file, 0, p, 0)
				return err
			}); err != nil {
				t.Fatalf("WriteAt: %v", err)
			}
			synced, err := h.Sync(ctx, file)
			if err != nil || len(synced) != 1 {
				t.Fatalf("Sync returned marks %v, %v; want the record's one mark", synced, err)
			}
			if err := seam.Crash(); err != nil {
				t.Fatalf("crash: %v", err)
			}
			_ = h.Close()
			_ = j.Close()
			flipRecord(t, seam, p)

			var marks []entity.SyncMark
			if c.marks {
				for _, m := range synced {
					marks = append(marks, entity.SyncMark(m))
				}
			}
			// The crash closed every file the seam served, so the journal
			// the wiring opens takes the seam's storage as it is now.
			fs := metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
				db, err := badgerkv.Open(badgerkv.Options{})
				if err != nil {
					tb.Fatal(err)
				}
				tb.Cleanup(func() { _ = db.Close() })
				return db
			})
			_, d, err := content.Compose(content.Params{
				Node: node, Devices: []string{dir}, Store: fs.Store, Clock: clock,
				Watch:   monitor.NewWatchdog(clock),
				Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
				Journal: []journal.Option{journaltest.SuitableMount(), journal.WithStorage(seam.FS()), journal.WithSettings(settings)},
			})
			if err != nil {
				t.Fatalf("Compose: %v", err)
			}

			ej, err := d.Open(ctx, dir, journal.Version{}, id, marks)
			if c.marks {
				if err != nil {
					t.Fatalf("Open with the sync's mark = %v, want the journal open with the record recovered as lost", err)
				}
				defer func() { _ = ej.Close() }()
				// Only the mark the sync returned proves the record synced, so
				// only it turns the flipped record into a synced loss of its
				// file, which the engine's replay reads as Lost.
				if !slices.ContainsFunc(ej.Stats().Losses, func(l journal.LossEvent) bool {
					return l.File == file && l.Synced
				}) {
					t.Fatalf("Open with the sync's mark reported losses %+v, want a synced loss of the flipped record's file", ej.Stats().Losses)
				}
				return
			}
			if err != nil {
				t.Fatalf("Open with no marks = %v, want the record cut as a torn tail", err)
			}
			defer func() { _ = ej.Close() }()
			if losses := ej.Stats().Losses; len(losses) != 0 {
				t.Errorf("Open with no marks reported losses %+v, want none", losses)
			}
		})
	}
}

// The Lifecycle Compose hands the engine logs a sync mark it leaves out to
// the engine's logger: a key under J‖journal‖sm too short for a stream is
// logged there, with its journal and key, when the journal's marks are read.
func TestComposeLogsASkippedMarkToTheEnginesLogger(t *testing.T) {
	var db kv.KV
	fs := metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		var err error
		if db, err = badgerkv.Open(badgerkv.Options{}); err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		return db
	})
	j := [16]byte{'j'}
	// J‖journal‖sm then one byte where the stream's four belong: J is 0x2e
	// and sm 0x01, as metadata's golden test pins them.
	key := append(append([]byte{0x2e}, j[:]...), 0x01, 7)
	if err := db.Update(t.Context(), func(tx kv.Txn) error { return tx.Set(key, []byte{1}) }); err != nil {
		t.Fatalf("store the malformed mark key: %v", err)
	}

	var logs bytes.Buffer
	_, d, err := content.Compose(content.Params{
		Node: node, Store: fs.Store,
		Clock:  sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Watch:  monitor.NewWatchdog(sim.NewTestClock(time.Time{})),
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("Compose: %v", err)
	}
	if _, _, err := d.Lifecycle.SyncMarks(t.Context(), j); err != nil {
		t.Fatalf("SyncMarks: %v", err)
	}
	want := fmt.Sprintf(`journal=%s device="" key=07`, hex.EncodeToString(j[:]))
	if !strings.Contains(logs.String(), want) {
		t.Errorf("the engine's logger holds %q, want a warning naming %q", logs.String(), want)
	}
}

// A clone batch that carries a source ref whose block record is gone logs
// it at Error to the engine's logger through the content view Compose
// builds, as the store logs it once the batch commits.
func TestComposeLogsALostCarryToTheEnginesLogger(t *testing.T) {
	var db kv.KV
	fs := metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		var err error
		if db, err = badgerkv.Open(badgerkv.Options{}); err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		return db
	})
	var logs bytes.Buffer
	_, d, err := content.Compose(content.Params{
		Node: node, Store: fs.Store,
		Clock:  sim.NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Watch:  monitor.NewWatchdog(sim.NewTestClock(time.Time{})),
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("Compose: %v", err)
	}
	ctx := t.Context()
	const n = 4 * 1024 // the one chunk's bytes
	share := fs.Share.ID
	_, src := fs.Create(t, fs.Admin, fs.Root, "src", metadata.Regular(0o644))
	_, dst := fs.Create(t, fs.Admin, fs.Root, "dst", metadata.Regular(0o644))
	v := entity.VersionOf(1)
	if failed, err := fs.Store.Existence().Commit(ctx, []metadata.PendingExistence{{Share: share, File: src.ID,
		Ops: []metadata.PendingOp{{Version: v, Kind: metadata.OpWrite, Extent: entity.Extent{Length: n}}}}}, nil); err != nil || failed[src.ID] != nil {
		t.Fatalf("commit the source's existence: %v, %v", err, failed[src.ID])
	}
	ns := enginetest.ShareOf(t, fs.Store, share, 0).Namespace
	block, chunk := entity.BlockName{1}, entity.ChunkHash{2}
	if err := fs.Store.Content().Intend(ctx, ns, block, metadata.Intent{Domain: metadata.DomainShard}); err != nil {
		t.Fatalf("Intend: %v", err)
	}
	if res, err := fs.Store.Content().Commit(ctx, metadata.BlockCommit{Namespace: ns, Name: block, Size: n,
		Chunks: []metadata.ChunkAt{{Hash: chunk, Length: n}},
		Files:  []metadata.FileCommit{{Share: share, File: src.ID, Refs: []entity.ChunkRef{{Length: n, Chunk: chunk, Oldest: v, Newest: v}}}}}); err != nil || len(res[src.ID]) == 0 {
		t.Fatalf("Commit the source's ref: offloaded %v, %v; want its extent", res[src.ID], err)
	}
	if err := db.Update(ctx, func(tx kv.Txn) error { return tx.Delete(keys.ID(keys.ID([]byte{keys.KindB}, ns[:]), block[:])) }); err != nil {
		t.Fatalf("drop the block's record: %v", err)
	}
	op := metadata.CloneOp{Share: share, File: dst.ID, Version: entity.VersionOf(5), Time: time.Unix(1_900_000_005, 0),
		Spec: entity.CloneSpec{SrcShare: share, Src: src.ID, Len: n}}
	if err := fs.Store.Existence().Clone(ctx, op, nil); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	if _, err := d.Content.Resume(ctx, share, dst.ID); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	want := fmt.Sprintf(`level=ERROR msg="a clone carried a source ref with no chunk as lost" share=%s file=%s`, share, dst.ID)
	if !strings.Contains(logs.String(), want) {
		t.Errorf("the engine's logger holds %q, want a line holding %q", logs.String(), want)
	}
}

// flipRecord flips the first byte of p in every journal file whose durable
// image holds it, and makes the flip durable.
func flipRecord(t *testing.T, seam *kit.Seam, p []byte) {
	t.Helper()
	names, err := seam.List()
	if err != nil {
		t.Fatalf("list the journal's files: %v", err)
	}
	flipped := false
	for _, name := range names {
		image, err := seam.Durable(name)
		if err != nil {
			continue
		}
		at := strings.Index(string(image), string(p))
		if at < 0 {
			continue
		}
		f, err := seam.Open(name)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		if _, err := f.WriteAt([]byte{^image[at]}, int64(at)); err != nil {
			t.Fatalf("flip a byte of %s: %v", name, err)
		}
		if err := f.Sync(); err != nil {
			t.Fatalf("sync %s: %v", name, err)
		}
		_ = f.Close()
		flipped = true
	}
	if !flipped {
		t.Fatal("no journal file holds the record")
	}
}

// Compose refuses a missing watchdog by name: the engine it feeds would be
// handed a Watch over none, and panic at the first share it serves.
func TestComposeRefusesAMissingWatchdog(t *testing.T) {
	fs := metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		db, err := badgerkv.Open(badgerkv.Options{})
		if err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		return db
	})

	_, _, err := content.Compose(content.Params{
		Node:   node,
		Store:  fs.Store,
		Clock:  sim.NewTestClock(time.Time{}),
		Logger: slog.New(slog.DiscardHandler),
	})
	if err == nil || !strings.Contains(err.Error(), "Params.Watch ") {
		t.Fatalf("Compose with no watchdog = %v, want Params.Watch refused", err)
	}
}
