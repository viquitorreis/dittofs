package enginetest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/node/content"
	"github.com/cubbit/dittofs/internal/prof"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/health/monitor"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/kit"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/openstate"
	"github.com/cubbit/dittofs/pkg/sim"
)

// Settings are the engine settings the fixture applies. The existence age is
// far past the journal's sync bound, so a test that moves the clock by the
// sync bound makes a write durable without making its group commit due. The
// offload keys are RFC 13 Appendix B's proposed values. A test that needs
// another value copies this and overrides only that field.
var Settings = engine.Settings{
	ExistenceAge:            time.Minute,
	GroupCommitMaxFiles:     64,
	CloneMaxLen:             1 << 30,
	OffloadRetryMin:         time.Second,
	OffloadRetryMax:         time.Minute,
	OffloadRetryMaxPressure: 5 * time.Second,
	RemovalRescan:           time.Minute,
	RepackThreshold:         0.10,
	EvictionTarget:          0.85,
	FillLowWater:            0.10,
}

// ShareSettings are the share settings the node's content wiring binds every
// share with, and so every share ShareOf and AddShare return: RFC 13 Appendix
// B's proposed values. A test building a Share by hand starts from it.
var ShareSettings = content.Binding(entity.Share{}, 0).Settings

// fixtureStart is when the fixture's clock starts.
var fixtureStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// fixtureInstall is the installation ID the fixture's journal is created
// under.
var fixtureInstall = journal.InstallationID{'e', 'n', 'g', 'i', 'n', 'e'}

// Streams is how many streams the fixture's journal has, each of which takes a
// spare of the pool at its first roll.
const Streams = 2

// fixtureSettings keeps each open's spare pool at 4 segments (2 content, 1
// headroom, 1 reserve) instead of the defaults' 18 of 256 MiB each.
var fixtureSettings = journal.Settings{Streams: Streams, SpareTarget: 2}

// fixtureDefaultMaxBytes is the journal maximum the fixture opens with when
// a test names none: large enough for every row's spares and writes, and
// independent of the host filesystem's size.
const fixtureDefaultMaxBytes = 64 << 30

// SegmentCap is the format's segment size, in bytes: what every segment the
// fixture's journal opens gives unless the row names another with
// WithSegmentCap. A row derives from it how many content spares a reservation
// raised at once takes - one per cap its bytes cross, plus one - which the
// pool must hold ready before the call is served.
const SegmentCap = journaltest.SegmentCap

// sparesBackstop bounds the wait for a journal's first spares.
const sparesBackstop = 10 * time.Second

// awaitSpares returns once j's pool holds n ready content spares: Open
// returns while the pool is still making them, and a write that needs one
// before it lands is refused for want of a spare. It polls the real
// condition, since the pool works in real time and no clock can be injected
// there, and fails once the backstop passes.
func awaitSpares(ctx context.Context, j engine.Journal, n int) error {
	ctx, cancel := context.WithTimeout(ctx, sparesBackstop)
	defer cancel()

	for j.Stats().Spares < n {
		select {
		case <-ctx.Done():
			return fmt.Errorf("fixture: the journal's pool made %d of %d spares: %w",
				j.Stats().Spares, n, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}

	return nil
}

// fixtureNode is the node the fixture's engine runs as.
var fixtureNode = entity.NodeID{'n', 'o', 'd', 'e'}

// Fixture is the engine as production composes it: one device's real journal
// on a temporary directory, reached through the journal's crash-simulating
// seam; the real metadata store on an in-memory kv.KV holding one share; the
// real open-state table over the same store, serving the share's shard; and
// one test clock read by all of them. Everything runs under the journal's
// profiler, which fails the test on a leaked goroutine, descriptor or heap.
//
// Every failure of the fixture's own is reported with the prefix "fixture:",
// so a test failing in it is never mistaken for one failing its own check.
type Fixture struct {
	E     *engine.Engine   // the engine running now; Restart and Crash replace it
	FS    *metadatatest.FS // the store, its share and the share's root
	Opens *openstate.Table // the open-state table running now, replaced with E
	Seam  *kit.Seam
	Clock *sim.TestClock
	Share engine.Share // the share as the engine binds it
	// Second is a second share of the store, on the same journal, or on the
	// second device's under WithDevices, which no Start binds: a row binds it
	// through Bind. SecondRoot is its root.
	Second     engine.Share
	SecondRoot entity.Handle
	// Journal is the ID Init gave the fixture's journal, which the store
	// records for Node and Dir, so its Lifecycle view answers it there.
	Journal journal.JournalID
	Node    entity.NodeID // the node the engine runs as, its Deps.Node
	Dir     string        // the journal's directory, the engine's first device
	// Offload is the offload path's content wiring of the process running
	// now: its carver, chain, material and puts. Every start composes it,
	// whatever a row asks.
	Offload *content.Offload
	wiring  wiring

	t      *testing.T
	logger *slog.Logger
	faults *kvtest.FaultKV // the store's kv.KV, failing or stalling its calls as a row asks
	starts uint64          // the processes started, each serving the shard under a new grace instance
	// crashed fences the running engine's existence and content views: once
	// set, by Crash, that engine's closing changes nothing in the store.
	crashed *atomic.Bool
	// stalled holds every existence commit until its context ends, as a
	// store that commits nothing does; Stall sets it.
	stalled atomic.Bool

	// refusing holds each device directory whose Open the engine's opener
	// answers as a journal does for a directory the platform profile refuses.
	refusing sync.Map // string → bool
	// others are the devices WithDevices adds after Dir, each with its own
	// journal, whose shares the fixture places there.
	others []device
	// perDevice turns on the engine's per-device journals: WithDevices sets it.
	perDevice bool
	// failAfterOpen names the segment whose reads fail once each open of the
	// journal returns: see FailReadsAfterOpen.
	failAfterOpen atomic.Pointer[[]string]
	// refuseSecond hands every start the second share with a zero tag, so the
	// engine refuses it: see WithRefusedSecond.
	refuseSecond bool
	// handSecond hands the next start the second share as well, set by the
	// restarts that hand Start every share the stopped process had bound.
	handSecond bool
	// refuseFirst hands every later start the first share with invalid
	// settings, which the engine refuses, and the second share valid: see
	// RefuseFirstServeSecond.
	refuseFirst atomic.Bool

	// asked is every component the options asked for: see refuseMissing.
	asked []component
	// noReadahead binds every share with read-ahead off: see
	// WithoutReadahead.
	noReadahead bool

	// watch, the seam's one fault for the fixture's life, records the
	// segment written last, so FailNextWindow fails one segment alone.
	watch *seamFaults
	// stale names the segment FailNextWindow made serve its durable image,
	// until the next process's journal open gives its page cache back.
	stale atomic.Pointer[string]

	// cloneGate, once set by HoldNextClone, holds the next clone's phase 1.
	cloneGate atomic.Pointer[gate]
	// commitGate, once set by HoldNextCommit, holds the next existence commit.
	commitGate atomic.Pointer[gate]
	// appliedGate, once set by HoldNextApplied, holds the next read of an
	// applied version.
	appliedGate atomic.Pointer[gate]
	// startGate, once set by HoldNextStart, holds the next engine start.
	startGate atomic.Pointer[gate]
	// salvageGate, once set by HoldNextSalvage, holds the next salvage export.
	salvageGate atomic.Pointer[gate]
	// salvage is the salvage.path SalvageTo set, nil while the salvage rounds
	// are off; seal seals their exports.
	salvage *string
	seal    engine.Salvage
	// forgetFault, once set by FailForget, fails every Forget of the journal.
	forgetFault atomic.Pointer[error]
	handles     sync.Map                          // journal.ShareTag → the handle the running engine opened on it
	shareOpens  sync.Map                          // journal.ShareTag → *atomic.Int64, the Share opens of it by every process
	opened      atomic.Pointer[engine.Journal]    // the journal the running engine opened
	sink        atomic.Pointer[Sink]              // the open-state table's Sink under WithCloseReports
	closes      bool                              // WithCloseReports: the table's Sink records its closes
	handedIn    atomic.Pointer[[]entity.SyncMark] // the marks the last Open was handed

	kv      *failingKV                // the store's kv.KV, failing Updates when a test asks
	holds   runHolds                  // the removal runs BlockNextRun blocks
	batches atomic.Pointer[batchHold] // holds every removal batch at its span while set
	ended   chan struct{}             // one value per removal batch span that ended
	spansMu sync.Mutex
	spans   []*Span        // every span ended, in the order they ended
	open    map[string]int // spans begun and not yet ended, by name

	// syncs is every sync a handle of the real journal answered, and stored
	// every sync mark the store holds from this fixture's processes: those an
	// Open was handed and those an existence commit it acknowledged carried.
	// Both outlive a crash, as the journal and the store do.
	marksMu   sync.Mutex
	syncs     []SyncCall
	stored    []entity.SyncMark
	afterSync func([]journal.FileID) bool // see AfterSync; nil once it answered true

	compose  func(*Fixture, *engine.Engine) Service // builds the service each process start composes; nil for none
	built    func(*engine.Engine)                   // see WithBuilt
	settings journal.Settings                       // the settings every open of the journal in Dir takes
	// journalFormatVersion is the journal format version the fixture's
	// installation records as active, and the version its journal writes.
	journalFormatVersion uint16
	engine               *engine.Settings // the settings every engine applies; nil applies Settings
	failed               *engine.Engine   // the engine of the last failed start, kept running until the next stop
	openTimesMu          sync.Mutex
	openTimes            []time.Time                     // the clock's time at each of the engine's opens of the journal in Dir, refused ones included
	block                uint64                          // the engine's version block; zero is its default
	free                 func(dir string) (int64, error) // the engine's free-space read; nil asks the filesystem
	heapSlack            uint64                          // the live heap growth the test may leave; 0 is prof's default
	dogs                 *watchdogs                      // the running engine's loops, which Liveness reads
	svc                  Service                         // the service running now, built by compose
	serving              bool                            // svc was started and is not yet stopped
}

// batchHold holds the removal batches of the engine running now at their span
// until released, or until that engine stops.
type batchHold struct {
	release chan struct{}
	once    sync.Once
	held    chan struct{} // closed once a batch reached the hold
	heldOne sync.Once
}

// Stall makes the store commit no existence from now on: each commit waits
// until its context ends. The test's cleanup lifts it before the fixture's
// close, whose last group commit would otherwise wait out its bound.
func (f *Fixture) Stall() {
	f.stalled.Store(true)
	f.t.Cleanup(func() { f.stalled.Store(false) })
}

// HoldNextClone holds the next clone's phase 1 at the store, with both of
// its files registered, until release is called; entered is closed once it
// arrives. A test's cleanup releases it.
func (f *Fixture) HoldNextClone() (entered <-chan struct{}, release func()) {
	return f.holdNext(&f.cloneGate)
}

// HoldNextCommit holds the store's next existence commit until release is
// called, as Stall holds every one; entered is closed once it arrives. A
// test's cleanup releases it.
func (f *Fixture) HoldNextCommit() (entered <-chan struct{}, release func()) {
	return f.holdNext(&f.commitGate)
}

// HoldNextApplied holds the store's next read of a file's applied version
// until release is called; entered is closed once it arrives. Unlike the other
// holds it does not end when the caller's context does, as a store call that
// does not observe cancellation does not: a test pins a caller inside the
// store with it, and only release frees it. A test's cleanup releases it.
func (f *Fixture) HoldNextApplied() (entered <-chan struct{}, release func()) {
	return f.holdNext(&f.appliedGate)
}

// HoldNextStart holds the next raise of the shards' incarnations at the
// store: the next engine start's, inside its start steps after its journal
// is open, or a first attach's if one comes first. It holds until release is
// called; entered is closed once it arrives. A test's cleanup releases it.
func (f *Fixture) HoldNextStart() (entered <-chan struct{}, release func()) {
	return f.holdNext(&f.startGate)
}

// holdNext sets a gate at p for the next store call that takes it.
func (f *Fixture) holdNext(p *atomic.Pointer[gate]) (entered <-chan struct{}, release func()) {
	g := &gate{entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release = func() { once.Do(func() { close(g.release) }) }
	f.t.Cleanup(release)
	p.Store(g)
	return g.entered, release
}

// gate is a held store call: entered is closed when it arrives, and it waits
// for release.
type gate struct{ entered, release chan struct{} }

// pass takes the gate set at p, if one is, and waits for its release or for
// ctx to end. A nil p is a fence with no gate: it passes at once.
func pass(ctx context.Context, p *atomic.Pointer[gate]) error {
	if p == nil {
		return nil
	}
	g := p.Swap(nil)
	if g == nil {
		return nil
	}
	close(g.entered)
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// seamFaults is the seam's one fault for the fixture's life: it records which
// segment the journal wrote last, so FailNextWindow fails one segment alone,
// and carries the behavior faults the fixture's methods set, each over the
// last, as Seam.Schedule installs them. Installed before the journal opens, it
// sees every write the journal makes, and an install never resets another
// fault's counts.
type seamFaults struct {
	mu       sync.Mutex
	last     string         // the ".seg" name written last, "" once no one was
	written  map[string]int // how many writes each ".seg" name has had
	behavior sim.Fault      // nil passes every call through
}

func newSeamFaults() *seamFaults {
	return &seamFaults{written: map[string]int{}}
}

// At records a segment write, then hands the call to the behavior fault.
func (w *seamFaults) At(op string, key []byte) (time.Duration, int, error) {
	name := string(key)

	w.mu.Lock()
	if op == kit.OpWrite && sim.Match("*.seg", name) {
		w.last = name
		w.written[name]++
	}
	behavior := w.behavior
	w.mu.Unlock()

	if behavior == nil {
		return 0, 0, nil
	}

	return behavior.At(op, key)
}

// rules replaces the behavior fault with a schedule of rules, as
// Seam.Schedule installs them over the seam's fault.
func (w *seamFaults) rules(rules ...kit.Rule) error {
	behavior, err := sim.NewSchedule(1, nil, rules...)
	if err != nil {
		return err
	}

	w.mu.Lock()
	w.behavior = behavior
	w.mu.Unlock()

	return nil
}

// target is the segment written last: the one that holds the journal's most
// recent record append.
func (w *seamFaults) target() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.last
}

// segments is how many distinct segments the journal has ever written, spares
// made by the pool included: a write that raises it took a segment no write
// had touched, and the pool refills one in the real time of the background.
func (w *seamFaults) segments() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.written)
}

// FailNextSync makes the journal's next fsync of a segment fail, so the sync
// window it belongs to fails. A spare's sync as it is made is not one.
func (f *Fixture) FailNextSync() {
	f.t.Helper()
	if err := f.watch.rules(kit.Failing(kit.OpSync, "*.seg", 1, errors.New("fixture: an injected sync failure"))); err != nil {
		f.t.Fatalf("fixture: schedule a sync failure: %v", err)
	}
}

// FailNextWindow makes the segment that holds the journal's most recent write
// fail its next fsync and serve its durable image to every later read, so the
// failed sync's window does not verify and fails with loss records instead of
// being re-appended. Exactly one stream's sync fails, the one written to, and
// the stale reads end with the window's consumption: the failure ends that
// segment, which takes no record after and whose durable image is exactly its
// synced bytes, so every later write of the stream lands on a segment made
// after, which reads as written. That holds while the process runs: the next
// process's open adopts the segment again and appends to it, so the stale
// reads end once that open returns. It fails the test, refusing, before the
// journal wrote any segment.
func (f *Fixture) FailNextWindow() {
	f.t.Helper()
	target := f.watch.target()
	if target == "" {
		f.t.Fatalf("fixture: FailNextWindow before the journal wrote a segment")
	}

	f.Seam.StaleReads(target)
	f.stale.Store(&target)

	if err := f.watch.rules(kit.Failing(kit.OpSync, target, 1, errors.New("fixture: an injected sync failure"))); err != nil {
		f.t.Fatalf("fixture: schedule a sync failure: %v", err)
	}
}

// SegmentHolding is the name of the journal's durable segment holding p, the
// segment a fault on its reads leaves the record of p unread. It fails the
// test when no segment holds p.
func (f *Fixture) SegmentHolding(p []byte) string {
	f.t.Helper()

	names := f.SegmentsHolding(p)
	if len(names) == 0 {
		f.t.Fatalf("fixture: no durable segment holds the bytes")
	}

	return names[0]
}

// SegmentsHolding is the names of every durable segment of the journal that
// holds p, oldest first.
func (f *Fixture) SegmentsHolding(p []byte) []string {
	f.t.Helper()

	names, err := f.Seam.List()
	if err != nil {
		f.t.Fatalf("fixture: list the journal's files: %v", err)
	}

	var out []string

	for _, name := range names {
		if !sim.Match("*.seg", name) {
			continue
		}

		if image, err := f.Seam.Durable(name); err == nil && bytes.Contains(image, p) {
			out = append(out, name)
		}
	}

	return out
}

// FailReadsAfterOpen makes every read of the named segments fail with the
// device's EIO from the moment each later open of the journal returns, until
// HealReads, so the journal opens over it and the engine's start then meets
// records no read returns. The fault is installed by the open, never before
// it, as an open that cannot read a segment is refused instead.
func (f *Fixture) FailReadsAfterOpen(segments ...string) {
	f.t.Helper()
	f.failAfterOpen.Store(&segments)
}

// FailReads makes every read of the named segments fail with the device's EIO
// from now until HealReads, in the running journal as well as in a later open.
// Each call replaces the segments an earlier one named.
func (f *Fixture) FailReads(segment string, more ...string) {
	f.t.Helper()
	segments := append([]string{segment}, more...)
	f.FailReadsAfterOpen(segments...)
	if err := f.watch.rules(readFaults(segments)...); err != nil {
		f.t.Fatalf("fixture: schedule a read failure: %v", err)
	}
}

// FailReadOnce makes the next read of the named segment fail with the
// device's EIO, and the reads after it succeed: a fault the journal's
// bounded retry outlasts.
func (f *Fixture) FailReadOnce(segment string) {
	f.t.Helper()
	if err := f.watch.rules(kit.Failing(kit.OpRead, segment, 1, syscall.EIO)); err != nil {
		f.t.Fatalf("fixture: schedule a read failure: %v", err)
	}
}

// readFaults is a rule per segment failing every read of it with the device's EIO.
func readFaults(segments []string) []kit.Rule {
	rules := make([]kit.Rule, len(segments))
	for i, seg := range segments {
		rules[i] = kit.Failing(kit.OpRead, seg, 0, syscall.EIO)
	}

	return rules
}

// HealReads ends the fault FailReadsAfterOpen and FailReads set: later reads succeed.
func (f *Fixture) HealReads() {
	f.t.Helper()
	f.failAfterOpen.Store(nil)
	if err := f.watch.rules(); err != nil {
		f.t.Fatalf("fixture: clear the read failure: %v", err)
	}
}

// SegmentsWritten is how many distinct segments the journal has ever written,
// spares made by the pool included: a write step that raises it made its
// stream take a segment no write had touched, whose spare the pool refills in
// the real time of the background.
func (f *Fixture) SegmentsWritten() int {
	return f.watch.segments()
}

// HoldFirstRepack holds the first repack pass mid-way, its segments selected
// and none yet returned, until release; reached is closed once it is there.
// It holds the pass where it removes a segment it retired. A test's cleanup
// releases it.
func (f *Fixture) HoldFirstRepack() (reached <-chan struct{}, release func()) {
	f.t.Helper()
	h := f.Seam.HoldFirst(f.t, "remove", "*")

	return h.Reached(), h.Release
}

// HoldBatches holds every removal batch the engine running now, and the
// engines started after it, starts at its span, until ReleaseBatches. Call it
// before the Crash or Restart whose start posts the removals.
func (f *Fixture) HoldBatches() {
	f.batches.Store(&batchHold{release: make(chan struct{}), held: make(chan struct{})})
}

// HoldBetweenBatches holds the removal queue after the first batch of the next
// clone's phase 2 has committed and before the second starts, until release
// is called; entered is closed once the first batch has committed. It holds
// one batch boundary only, after any hold HoldBatches set is released. Like
// HoldBatches it holds at the traced batch span, so it needs no engine hook.
// It refuses by name until the fixture holds at the second span.
func (f *Fixture) HoldBetweenBatches() (entered <-chan struct{}, release func()) {
	f.t.Helper()
	f.t.Fatal(refuse("the hold between two removal batches"))
	return nil, nil
}

// WaitHeldBatch returns once a removal batch is held at its span by the hold
// HoldBatches set: the loop is running it, rather than having it queued.
func (f *Fixture) WaitHeldBatch() {
	f.t.Helper()

	select {
	case <-f.batches.Load().held:
	case <-f.t.Context().Done():
		f.t.Fatal("fixture: no removal batch reached the hold")
	}
}

// ReleaseBatches lets the held removal batches run, and every later one.
func (f *Fixture) ReleaseBatches() {
	if h := f.batches.Load(); h != nil {
		h.once.Do(func() {
			close(h.release)
		})
	}
}

// WaitBatches returns once n removal batch spans of the running process have
// ended since the last call or the process's start.
func (f *Fixture) WaitBatches(n int) {
	f.t.Helper()

	for range n {
		select {
		case <-f.ended:
		case <-f.t.Context().Done():
			f.t.Fatal("fixture: the removal queue ran fewer batches than the test waited for")
		}
	}
}

// KeysOf is every key in the store, in hex, that holds file id's ID, whatever
// it is under: a released file leaves its removal, the removal's index entry,
// its fences and its version-floor entry until its prune deletes them.
func (f *Fixture) KeysOf(id entity.FileID) []string {
	f.t.Helper()

	var out []string

	err := f.kv.View(f.t.Context(), func(r kv.Reader) error {
		out = nil

		for row, err := range r.Scan(nil, nil) {
			if err != nil {
				return err
			}

			if bytes.Contains(row.Key, id[:]) {
				out = append(out, fmt.Sprintf("%x", row.Key))
			}
		}

		return nil
	})
	if err != nil {
		f.t.Fatalf("fixture: scan the store: %v", err)
	}

	return out
}

// FailUpdatesSetting fails every Update whose transaction sets a key match
// accepts, as a store refusing one file's records does, and lets every
// other through. A nil match, or the next Crash, clears it.
func (f *Fixture) FailUpdatesSetting(match func(key []byte) bool) {
	if match == nil {
		f.kv.setting.Store(nil)
		return
	}
	f.kv.setting.Store(&match)
}

// SetsRemoval reports whether key is a removal record of file id in the first
// share, for FailUpdatesSetting.
func (f *Fixture) SetsRemoval(key []byte, id entity.FileID) bool {
	file := keys.ID(keys.ID([]byte{keys.KindF}, f.Share.ID[:]), id[:])

	return bytes.HasPrefix(key, append(file, keys.FRm))
}

// FailUpdatesAfter lets the store's next n Updates through and fails every
// one after them, as a store that stopped between two batches of a removal
// does. The next Crash clears it.
func (f *Fixture) FailUpdatesAfter(n int) {
	f.t.Helper()
	f.kv.left.Store(int64(n))
}

// Span is a span the fixture's Trace was handed: its name, its attributes and
// the span the context it was opened in carried, nil for a root.
type Span struct {
	Name   string
	Attrs  []slog.Attr
	Parent *Span
}

// spanKey is the context key under which Trace carries the span it opened.
type spanKey struct{}

// Trace is the engine's Tracer, and opens a test's own spans: it opens a span
// named name as a child of the one ctx carries and keeps it once ended, for
// Spans. It also holds a removal batch while a hold is set and counts the
// removal batch spans that end.
func (f *Fixture) Trace(
	ctx context.Context,
	name string,
	attrs ...slog.Attr,
) (context.Context, func(error)) {
	parent, _ := ctx.Value(spanKey{}).(*Span)
	sp := &Span{Name: name, Attrs: attrs, Parent: parent}
	f.spansMu.Lock()
	if f.open == nil {
		f.open = map[string]int{}
	}
	f.open[name]++
	f.spansMu.Unlock()
	batch := name == "engine.removal_batch"
	if h := f.batches.Load(); batch && h != nil {
		h.heldOne.Do(func() { close(h.held) })
		select {
		case <-h.release:
		case <-ctx.Done():
		}
	}

	return context.WithValue(ctx, spanKey{}, sp), func(error) {
		f.spansMu.Lock()
		f.spans = append(f.spans, sp)
		f.open[name]--
		f.spansMu.Unlock()
		if !batch {
			return
		}
		select {
		case f.ended <- struct{}{}:
		default:
		}
	}
}

// Spans is every span ended so far, in the order they ended, across restarts.
func (f *Fixture) Spans() []*Span {
	f.spansMu.Lock()
	defer f.spansMu.Unlock()

	return slices.Clone(f.spans)
}

// Open is how many spans named name are open now: begun and not yet ended.
func (f *Fixture) Open(name string) int {
	f.spansMu.Lock()
	defer f.spansMu.Unlock()

	return f.open[name]
}

// New creates the journal and the store, then starts a process over them: the
// open-state table and the engine, the engine started with the share bound.
// Everything is closed when the test ends.
func New(t *testing.T, opts ...Option) *Fixture {
	t.Helper()

	return newFixture(t, nil, opts...)
}

// Option changes what New composes.
type Option func(*Fixture)

// WithEngineSettings has every engine the fixture starts apply s in place of
// Settings, for a row that needs one of its durations or thresholds changed.
func WithEngineSettings(s engine.Settings) Option {
	return func(f *Fixture) { f.engine = &s }
}

// WithJournalMax gives the journal in Dir a maximum footprint of n bytes over
// segments of segmentCap bytes, so it fills and its engine evicts and
// repacks on occupancy. A maximum below one segment per stream, twice, and
// one spare cannot hold the journal's own footprint, so it fails by name.
func WithJournalMax(n, segmentCap int64) Option {
	return func(f *Fixture) {
		f.t.Helper()
		if least := int64(2*f.settings.Streams+1) * segmentCap; n < least {
			f.t.Fatalf("fixture: a journal maximum of %d bytes is below the %d its streams and spare take at a segment cap of %d", n, least, segmentCap)
		}
		WithSegmentCap(segmentCap)(f)
		f.settings.MaxBytes = n
	}
}

// JournalOpenTimes is the fixture clock's time at each of the engine's opens
// of the journal in Dir, refused opens included, across every process the
// fixture started, in call order.
func (f *Fixture) JournalOpenTimes() []time.Time {
	f.openTimesMu.Lock()
	defer f.openTimesMu.Unlock()
	return slices.Clone(f.openTimes)
}

// WithSpares has every open of the journal in Dir keep n content spares, and
// the fixture wait for all n before the engine's first write. Every write holds
// a spare of the pool for as long as it runs, so a row with more concurrent
// writers than the fixture's two spares has the excess refused retry-later,
// and how often depends on how fast the pool refills in real time: such a row
// asks for a spare per concurrent writer, plus one per stream's first roll.
func WithSpares(n int) Option {
	return func(f *Fixture) { f.settings.SpareTarget = n }
}

// WithSegmentCap has every open of the journal in Dir give its segments a
// cap of n bytes instead of the format's own, so the preallocated tail a
// row reopens over is as small as the row chooses. A row whose writes stay
// far below the cap pays nothing for it; a row that would roll under it
// names none. The idle sealer's threshold scales with the cap - a sixteenth
// of it, the same ratio the journal's own fixture gives its own - for the
// default would otherwise ask for more payload than a segment under the
// cap can hold, and a sixteenth never outranks the cap it scales from.
func WithSegmentCap(n int64) Option {
	return func(f *Fixture) {
		journaltest.SetSegmentCap(&f.settings, n)
		f.settings.IdleSealBytes = n / 16
	}
}

// WithJournalFormatVersion makes the fixture's installation record v as its
// active journal format version and its journal write it. The default is the
// newest version this binary reads.
func WithJournalFormatVersion(v uint16) Option {
	return func(f *Fixture) { f.journalFormatVersion = v }
}

// WithRefusedSecond hands every start the second share beside the first with
// a zero tag, which the engine refuses, so a start reads the clones of the
// first share's files to hold back the shares a refused one is tied to.
func WithRefusedSecond() Option {
	return func(f *Fixture) { f.refuseSecond = true }
}

// RefuseFirstServeSecond hands every later start the first share with invalid
// settings, which the engine refuses, beside the second share, valid: for a
// start where a refused share holds the files under test and another share is
// a candidate to serve.
func (f *Fixture) RefuseFirstServeSecond() {
	f.refuseFirst.Store(true)
}

// WithVersionBlock has every engine the fixture builds raise each share's
// version limit by n versions, falling due below n/2, in place of RFC 8
// §2.7's 2²⁴, so a row reaches a raise in a few versions.
func WithVersionBlock(n uint64) Option {
	return func(f *Fixture) { f.block = n }
}

// WithHeapSlack lets the test leave the live heap grown by up to n bytes
// when it ends, for a test whose stores hold more than prof's default slack
// at its end: the fixture's stores are still reachable when the check runs.
func WithHeapSlack(n uint64) Option {
	return func(f *Fixture) { f.heapSlack = n }
}

// WithFreeSpace has every engine the fixture builds read the free space of
// the journal directory's filesystem through free, so a row that fills the
// device through the seam reports the room it gives back.
func WithFreeSpace(free func(dir string) (int64, error)) Option {
	return func(f *Fixture) { f.free = free }
}

// Service is what a compose hook builds over the fixture's open-state table
// and engine: the table's Sink, with Admission its Order, started after the
// engine and drained and stopped before it.
type Service interface {
	openstate.Sink
	Admission(f entity.FileID) (unlock func())
	Start(ctx context.Context) error
	Drain(ctx context.Context) error
	Stop() error
}

// WithCompose has every process start, New's, Restart's and Crash's, build a
// service with compose over the open-state table it built (f.Opens) and
// engine e, both not yet started. The fixture then starts the table with the
// service as its Sink and Order, then the engine, then the service, which
// serves the shards itself; a stop drains and stops the service, then closes
// the engine, then stops the table. Without it the table's Sink hears no one.
//
// decision: the hook builds a service and nothing around it, no node and no
// protocol adapter, since the tier it composes runs the service over the
// engine alone. Withdraw it once the node's own constructor composes these
// pieces and the tier runs over that instead.
func WithCompose(compose func(f *Fixture, e *engine.Engine) Service) Option {
	return func(f *Fixture) { f.compose = compose }
}

// Logger is the logger the fixture hands the engine and open state.
func (f *Fixture) Logger() *slog.Logger { return f.logger }

// StopService drains and stops the composed service, leaving the open-state
// table and the engine running until the fixture's own stop.
func (f *Fixture) StopService() {
	f.t.Helper()
	f.stopService(true)
}

// stopService drains and stops the composed service, if one was built.
// clean is false after a crash, when a failure is only logged.
func (f *Fixture) stopService(clean bool) {
	f.t.Helper()
	if f.svc == nil {
		return
	}
	report := f.t.Errorf
	if !clean {
		report = f.t.Logf
	}
	if f.serving {
		if err := f.svc.Drain(context.Background()); err != nil {
			report("fixture: service drain: %v", err)
		}
	}
	if err := f.svc.Stop(); err != nil {
		report("fixture: service stop: %v", err)
	}
	f.svc, f.serving = nil, false
}

// WithBuilt runs built on each engine a start builds, a crash's restart
// included, before that engine starts: a hook set later misses what a start
// queues.
func WithBuilt(built func(*engine.Engine)) Option {
	return func(f *Fixture) { f.built = built }
}

// FloorEntries is the smallest entry limit a store opens over, which leaves K at
// the key budget's floor.
const FloorEntries = metadatatest.FloorEntries

// NewWithSmallBatches is New over a store whose transactions hold at most
// entries keys, so a removal of several holes takes several batches.
func NewWithSmallBatches(t *testing.T, entries int, opts ...Option) *Fixture {
	t.Helper()

	return newFixture(t, func(db kv.KV) kv.KV {
		return limitedKV{
			KV:      db,
			entries: entries,
		}
	}, opts...)
}

// NewWithCountedBatches is NewWithSmallBatches with every transaction of its
// store counted by the kv.Counting it answers, so a test reads the most keys
// one of them wrote.
func NewWithCountedBatches(t *testing.T, entries int, opts ...Option) (*Fixture, *kv.Counting) {
	t.Helper()

	c := &kv.Counting{}
	f := newFixture(t, func(db kv.KV) kv.KV {
		c.KV = limitedKV{KV: db, entries: entries}
		return c
	}, opts...)
	return f, c
}

// failingKV is a kv.KV that lets left Updates through and then fails each
// one; a negative left fails none. While setting holds a match, it also
// fails each Update whose transaction sets a key the match accepts.
type failingKV struct {
	kv.KV
	left    atomic.Int64
	setting atomic.Pointer[func(key []byte) bool]
}

func (k *failingKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	if k.fails() {
		return errors.New("fixture: an injected store failure")
	}

	match := k.setting.Load()
	if match == nil {
		return k.KV.Update(ctx, fn)
	}

	return k.KV.Update(ctx, func(txn kv.Txn) error {
		w := &settingTxn{Txn: txn, match: *match}
		if err := fn(w); err != nil {
			return err
		}
		if w.hit {
			return ErrMatchedUpdate
		}

		return nil
	})
}

// fails takes one Update from left and reports whether it fails. The take is
// one compare-and-swap, so an Update racing FailUpdatesAfter never writes a
// count over the one the call set: a restore to none stays none.
func (k *failingKV) fails() bool {
	for {
		n := k.left.Load()
		if n < 0 {
			return false
		}
		if n == 0 {
			return true
		}
		if k.left.CompareAndSwap(n, n-1) {
			return false
		}
	}
}

// settingTxn is a transaction that notes whether it set a key match accepts.
type settingTxn struct {
	kv.Txn
	match func(key []byte) bool
	hit   bool
}

func (t *settingTxn) Set(key, value []byte) error {
	if t.match(key) {
		t.hit = true
	}

	return t.Txn.Set(key, value)
}

// limitedKV is a kv.KV whose transactions hold at most entries keys.
type limitedKV struct {
	kv.KV
	entries int
}

func (l limitedKV) Limits() kv.TxnLimits {
	lim := l.KV.Limits()
	lim.TxnEntries = l.entries

	return lim
}

func newFixture(t *testing.T, wrap func(kv.KV) kv.KV, opts ...Option) *Fixture {
	t.Helper()

	// Registered first, so its checks run after every other cleanup has
	// closed what it opened. The options are read off a probe, as the
	// fixture they set up is built after it; each only sets fields or fails
	// the test, so applying them twice is safe.
	probe := &Fixture{t: t, settings: fixtureSettings}
	for _, o := range opts {
		o(probe)
	}
	prof.Watch(t, prof.Options{HeapSlack: probe.heapSlack})

	dir := t.TempDir()
	seam, err := kit.NewSeam(dir)
	if err != nil {
		t.Fatalf("fixture: seam: %v", err)
	}
	watch := newSeamFaults()
	seam.SetFault(watch)
	clock := sim.NewTestClock(fixtureStart)
	f := &Fixture{
		Seam:                 seam,
		Clock:                clock,
		Node:                 fixtureNode,
		Dir:                  dir,
		t:                    t,
		logger:               slog.New(slog.NewTextHandler(t.Output(), nil)),
		ended:                make(chan struct{}, 64),
		settings:             fixtureSettings,
		journalFormatVersion: journal.FormatVersion,
		watch:                watch,
	}
	for _, o := range opts {
		o(f)
	}
	if f.settings.MaxBytes == 0 {
		f.settings.MaxBytes = fixtureDefaultMaxBytes
	}
	// Before journal.Init, so a refused fixture opens no journal and no store.
	f.refuseMissing()

	if f.Journal, err = journal.Init(t.Context(), dir, fixtureInstall, f.journalOptions()...); err != nil {
		t.Fatalf("fixture: journal init: %v", err)
	}

	f.FS = metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		db := memKV(tb)

		if wrap != nil {
			db = wrap(db)
		}

		f.faults = kvtest.NewFaultKV(db)
		f.kv = &failingKV{KV: f.faults}
		f.kv.left.Store(-1)

		return f.kv
	})
	metadatatest.WriteActive(t, f.kv, map[entity.Format]uint32{
		entity.FormatJournal: uint32(f.journalFormatVersion),
	})

	err = f.FS.Store.RecordJournal(
		t.Context(),
		f.Journal,
		f.Node,
		entity.JournalDir(f.Dir),
	)
	if err != nil {
		t.Fatalf("fixture: record the journal: %v", err)
	}

	// The share's tag and shard are the ones the store minted when it put
	// the share; the share value the FS kept from before the put has neither.
	f.Share = ShareOf(t, f.FS.Store, f.FS.Share.ID, 0)

	f.addSecond()
	f.addOthers()
	if f.noReadahead {
		f.Share.Settings.ReadaheadBytes = NoReadaheadBytes
		f.Second.Settings.ReadaheadBytes = NoReadaheadBytes
	}

	t.Cleanup(func() { f.stop(true) })
	f.start()
	return f
}

// Restart stops the process cleanly and starts a new one over the same
// journal directory and store.
func (f *Fixture) Restart() {
	f.t.Helper()
	f.stop(true)
	f.start()
}

// Unstall lifts Stall: existence commits reach the store again.
func (f *Fixture) Unstall() { f.stalled.Store(false) }

// ShareOpens is how many times an engine of the fixture, in any process it
// started, opened a handle on tag through the journal's Share.
func (f *Fixture) ShareOpens(tag journal.ShareTag) int64 {
	n, ok := f.shareOpens.Load(tag)
	if !ok {
		return 0
	}
	return n.(*atomic.Int64).Load()
}

// RefuseOpens makes every Open of the engine, those of a process started
// later included, answer the refusal a journal gives for a directory the
// platform profile refuses, naming the rule and the directory (RFC 1 §3), or
// stops doing so. The journal's own check is not run.
func (f *Fixture) RefuseOpens(on bool) {
	f.RefuseOpensOn(f.Dir, on)
}

// RestartAfter stops the process cleanly, runs change over the stopped
// journal directory and store, and starts a new process over them.
func (f *Fixture) RestartAfter(change func()) {
	f.t.Helper()
	f.stop(true)
	change()
	f.start()
}

// Reinit replaces the journal in the fixture's directory with a new, empty
// one, as an operator re-initialising a lost device would, and returns its
// identity. It records nothing in the store. Call it only while the process
// is stopped, inside RestartAfter.
func (f *Fixture) Reinit() journal.JournalID {
	f.t.Helper()

	// Removed through the seam, which would otherwise still serve the files
	// it tracks under their old names.
	names, err := f.Seam.List()
	if err != nil {
		f.t.Fatalf("fixture: list the journal: %v", err)
	}

	for _, name := range names {
		if err := f.Seam.Remove(name); err != nil {
			f.t.Fatalf("fixture: remove the journal: %v", err)
		}
	}

	if err := f.Seam.SyncDir(); err != nil {
		f.t.Fatalf("fixture: remove the journal: %v", err)
	}

	id, err := journal.Init(f.t.Context(), f.Dir, fixtureInstall, f.journalOptions()...)
	if err != nil {
		f.t.Fatalf("fixture: journal init: %v", err)
	}

	return id
}

// Crash simulates a power loss under the journal and starts a new process on
// what it left; the store keeps what it committed. The engine from before the
// crash is closed through a view of the seam the crash ended, so nothing it
// does while closing reaches the directory. opts are the seam's crash
// variants.
func (f *Fixture) Crash(opts ...kit.CrashOption) {
	f.t.Helper()

	if refused := f.CrashOrPlain(opts...); refused != nil {
		f.t.Fatalf("fixture: crash: %v", refused)
	}
}

// CrashAfter is Crash, with change run over the crashed journal directory and
// the store after the old engine stops and before the new one starts: a
// device that dies with the process.
func (f *Fixture) CrashAfter(change func()) {
	f.t.Helper()
	_ = f.crash(change) // no crash variants, so the disk has none to refuse
}

// CrashAll is Crash, except that the restart's Start is handed every share
// the fixture had bound, the second included, so whatever start resumes on
// either runs in Start rather than at a later Bind. opts are the seam's crash
// variants.
func (f *Fixture) CrashAll(opts ...kit.CrashOption) {
	f.t.Helper()
	f.handingBound(func() { f.Crash(opts...) })
}

// CrashOption is a variant of a crash.
type CrashOption = kit.CrashOption

// The variants a crash takes, which choose the unsynced writes it keeps: the
// disk kit's options of the same names, for tests that may not import the kit.
var (
	Keeping   = kit.Keeping
	Torn      = kit.Torn
	Reordered = kit.Reordered
)

// CrashOrPlain is Crash, except that when the disk refuses opts it crashes
// with none, which keeps no unsynced write, and returns the refusal.
func (f *Fixture) CrashOrPlain(opts ...kit.CrashOption) (refused error) {
	f.t.Helper()
	return f.crash(nil, opts...)
}

// crash simulates the power loss, stops the old engine, runs change, if
// any, and starts a new process; it answers the disk's refusal of opts.
func (f *Fixture) crash(change func(), opts ...kit.CrashOption) (refused error) {
	f.t.Helper()
	f.crashed.Store(true) // before the crash, so nothing the old engine runs meanwhile reaches the store
	f.kv.left.Store(-1)
	f.kv.setting.Store(nil)
	f.holds.end()
	err := f.Seam.Crash(opts...)
	if errors.Is(err, kit.ErrCrashRefused) {
		refused = err
		err = f.Seam.Crash()
	}

	if err != nil {
		f.t.Fatalf("fixture: crash: %v", err)
	}

	f.stop(false)
	if change != nil {
		change()
	}
	f.start()

	return refused
}

// File creates a regular file in the share's root and returns its handle and
// ID.
func (f *Fixture) File(name string) (entity.Handle, entity.FileID) {
	f.t.Helper()
	h, file := f.FS.Create(f.t, f.FS.Admin, f.FS.Root, name, metadata.Regular(0o644))
	return h, file.ID
}

// Handle is the handle the running engine opened on the share's tag, for a
// row that reads back what the journal holds.
func (f *Fixture) Handle() engine.Handle {
	f.t.Helper()

	return f.HandleOf(f.Share.Tag)
}

// addSecond creates the second share, with the fixture's administrator
// granted on it, bound in the first share's namespace so a clone between the
// two is admitted.
func (f *Fixture) addSecond() {
	ctx := f.t.Context()
	f.Second = AddShare(f.t, f.FS.Store, "second", 0)
	f.Second.Namespace = f.Share.Namespace
	grant := entity.ShareGrant{
		Share:     f.Second.ID,
		Principal: f.FS.Admin.Principal,
		Access:    entity.AccessAdmin,
	}

	if _, err := f.FS.Store.ControlPlane().SetGrant(ctx, grant, 0); err != nil {
		f.t.Fatalf("fixture: grant on the second share: %v", err)
	}

	root, _, err := f.FS.Store.Files().Root(ctx, f.FS.Admin, f.Second.ID)
	if err != nil {
		f.t.Fatalf("fixture: the second share's root: %v", err)
	}

	f.SecondRoot = root
}

// AwaitSpares returns once the real journal's pool holds n ready content
// spares, for a row whose call takes them at once: a write's roll took one
// and the pool makes it back in real time, so a reservation that follows
// before the refill lands is refused the spare limit, answered retry-later.
// It fails the row over the fake journal, which has no pool, or once the
// backstop passes.
func (f *Fixture) AwaitSpares(n int) {
	f.t.Helper()

	j := f.opened.Load()
	if j == nil {
		f.t.Fatal("fixture: no real journal was opened")
	}

	if err := awaitSpares(f.t.Context(), *j, n); err != nil {
		f.t.Fatal(err)
	}
}

// OpenedWithMarks is the sync marks the last Open of the real journal was
// handed: what the store recorded for it when the engine started.
func (f *Fixture) OpenedWithMarks() []entity.SyncMark {
	f.t.Helper()

	m := f.handedIn.Load()
	if m == nil {
		f.t.Fatal("fixture: no real journal was opened")
	}

	return *m
}

// JournalSyncMarks is the sync marks of the journal the running engine opened,
// as it serves them to the group commit, for a row that compares them with
// what the store recorded.
func (f *Fixture) JournalSyncMarks() []entity.SyncMark {
	f.t.Helper()

	j := f.opened.Load()
	if j == nil {
		f.t.Fatal("fixture: no real journal is open")
	}

	return (*j).SyncMarks()
}

// SyncCall is one sync a handle of the real journal answered without error:
// the files it named and the marks it returned.
type SyncCall struct {
	IDs   []journal.FileID
	Marks []entity.SyncMark
}

// Syncs is every sync the handles of the real journal answered, across every
// process of the fixture, in the order they returned.
func (f *Fixture) Syncs() []SyncCall {
	f.marksMu.Lock()
	defer f.marksMu.Unlock()

	return slices.Clone(f.syncs)
}

// RecordedMarks is every sync mark the store holds from the fixture's
// processes: those each Open of the real journal was handed and those each
// existence commit the store acknowledged carried. A mark a sync returned is
// proven on disk only once one of these covers it (RFC 8 §5.1).
func (f *Fixture) RecordedMarks() []entity.SyncMark {
	f.marksMu.Lock()
	defer f.marksMu.Unlock()

	return slices.Clone(f.stored)
}

func (f *Fixture) synced(ids []journal.FileID, marks []entity.SyncMark) {
	f.marksMu.Lock()
	f.syncs = append(f.syncs, SyncCall{IDs: slices.Clone(ids), Marks: slices.Clone(marks)})
	after := f.afterSync
	f.marksMu.Unlock()

	if after != nil && after(ids) {
		f.marksMu.Lock()
		f.afterSync = nil
		f.marksMu.Unlock()
	}
}

// AfterSync runs fn after each sync of the real journal that succeeded, on
// the goroutine that asked for it, with the files it named, until fn answers
// true. A group commit's sync returns before the batch commits, so fn sees
// the batch captured and not yet committed.
func (f *Fixture) AfterSync(fn func(ids []journal.FileID) bool) {
	f.marksMu.Lock()
	defer f.marksMu.Unlock()

	f.afterSync = fn
}

func (f *Fixture) store(marks []entity.SyncMark) {
	f.marksMu.Lock()
	f.stored = append(f.stored, marks...)
	f.marksMu.Unlock()
}

// openedHandle notes h, which an engine of the fixture opened on tag.
func (f *Fixture) openedHandle(tag journal.ShareTag, h engine.Handle) {
	f.handles.Store(tag, h)
	n, _ := f.shareOpens.LoadOrStore(tag, new(atomic.Int64))
	n.(*atomic.Int64).Add(1)
}

// HandleOf is the handle the running engine opened on tag.
func (f *Fixture) HandleOf(tag journal.ShareTag) engine.Handle {
	f.t.Helper()

	h, ok := f.handles.Load(tag)
	if !ok {
		f.t.Fatalf("fixture: the engine opened no handle on tag %d", tag)
	}

	return h.(engine.Handle)
}

// Committed is file h's record as the store has committed it.
func (f *Fixture) Committed(h entity.Handle) entity.File {
	f.t.Helper()
	file, err := f.FS.Store.Files().Get(context.Background(), f.FS.Admin, h)
	if err != nil {
		f.t.Fatalf("fixture: read a file's record: %v", err)
	}
	return file
}

// start builds the open-state table and the engine over the fixture's
// journal directory and store, and the composed service over both when one
// is asked for, then starts them in that order. It wraps a composed Deps
// field, never replaces it, so what production composes runs in every row.
func (f *Fixture) start() {
	f.t.Helper()
	if err := f.startOrErr(); err != nil {
		f.t.Fatalf("fixture: start: %v", err)
	}
}

// startOrErr is start, answering Start's error rather than failing the test.
// On that error f.E is nil, and the engine whose Start failed stays open, in
// f.failed, until the next stop closes it, so a row can see what it left
// behind.
func (f *Fixture) startOrErr() error {
	t := f.t
	t.Helper()
	ctx := t.Context()

	// WaitBatches counts this process's spans: the stopped one's, a held batch
	// its stop cancelled among them, are dropped.
	for len(f.ended) > 0 {
		<-f.ended
	}

	f.crashed = new(atomic.Bool)
	// New ones for each engine: a crashed process closes no loop.
	f.dogs = &watchdogs{
		clock: f.Clock,
		dogs:  map[string]*monitor.Watchdog{},
	}
	opens, d, err := content.Compose(content.Params{
		Node:             f.Node,
		Devices:          f.devices(),
		JournalPerDevice: f.perDevice,
		Store:            f.FS.Store,
		Clock:            f.Clock,
		Watch:            f.dogs.loop,
		Logger:           f.logger,
		Journal:          append(f.journalOptions(), journal.WithSettings(f.settings)),
	})
	if err != nil {
		t.Fatalf("fixture: open state: %v", err)
	}
	f.Opens = opens
	f.composeOffload(ctx)
	d.VersionBlock = f.block
	d.FreeSpace = f.free
	f.salvageDeps(&d)
	open := d.Open
	crashed := f.crashed
	// decision: the refuse branch answers without the composed opener, as
	// fault injection: a row that runs it tests the refusal, not the shipped
	// opener. Every other open goes through it.
	d.Open = func(ctx context.Context, dir string, floor journal.Version, expect journal.JournalID, marks []entity.SyncMark) (engine.Journal, error) {
		if dir == f.Dir {
			f.openTimesMu.Lock()
			f.openTimes = append(f.openTimes, f.Clock.Now())
			f.openTimesMu.Unlock()
		}
		if on, _ := f.refusing.Load(dir); on == true {
			return nil, fmt.Errorf(
				"journal: directory %s refused: mount has no barriers: %w",
				dir, journal.ErrUnsuitableStorage,
			)
		}
		if dir != f.Dir {
			return f.openOther(ctx, dir, floor, expect, marks, crashed)
		}
		f.handedIn.Store(&marks)
		f.store(marks)
		if f.failAfterOpen.Load() != nil {
			// The fault of the process before ends here: this open reads the
			// device, and the fault returns when it has.
			if err := f.watch.rules(); err != nil {
				return nil, err
			}
		}
		j, err := open(ctx, dir, floor, expect, marks)
		if err != nil {
			return nil, err
		}
		// The page cache of a process lives no longer than the process, so
		// a segment whose fsync failed reads what it holds once a new open
		// has proven its tail from the durable image: the open adopts it
		// and appends to it, and the new records read back as written.
		if seg := f.stale.Swap(nil); seg != nil {
			f.Seam.FreshReads(*seg)
		}
		if err := awaitSpares(ctx, j, f.settings.SpareTarget); err != nil {
			_ = j.Close()
			return nil, err
		}
		if segs := f.failAfterOpen.Load(); segs != nil {
			if err := f.watch.rules(readFaults(*segs)...); err != nil {
				_ = j.Close()
				return nil, err
			}
		}

		wj := wrapJournal(j, crashed, f.openedHandle, f.synced)
		wj.(*wrappedJournal).forgetFault = &f.forgetFault
		f.opened.Store(&wj)
		return wj, nil
	}
	d.Existence = fencedExistence{
		Existence:   d.Existence,
		crashed:     f.crashed,
		stalled:     &f.stalled,
		cloneGate:   &f.cloneGate,
		commitGate:  &f.commitGate,
		appliedGate: &f.appliedGate,
		stored:      f.store,
	}
	d.Content = fencedContent{Content: d.Content, crashed: f.crashed, holds: &f.holds}
	d.Lifecycle = gatedLifecycle{Lifecycle: d.Lifecycle, startGate: &f.startGate}
	trace := d.Tracer
	d.Tracer = func(ctx context.Context, name string, attrs ...slog.Attr) (context.Context, func(error)) {
		ctx, end := trace(ctx, name, attrs...)
		ctx, mine := f.Trace(ctx, name, attrs...)
		return ctx, func(err error) { mine(err); end(err) }
	}

	e, err := engine.New(d)
	if err != nil {
		t.Fatalf("fixture: engine: %v", err)
	}

	if f.built != nil {
		f.built(e)
	}

	if f.closes && f.compose != nil {
		t.Fatal("fixture: WithCloseReports and WithCompose: the composed service owns the table's close reports")
	}
	var sink openstate.Sink = quietSink{}
	if f.closes {
		// A fresh Sink per start, so ClosedReports holds the running engine's.
		recorder := &Sink{}
		f.sink.Store(recorder)
		sink = recorder
	}
	order := openstate.Order(noOrder)
	if f.compose != nil {
		f.svc = f.compose(f, e)
		sink, order = f.svc, f.svc.Admission
	}
	applied := Settings
	if f.engine != nil {
		applied = *f.engine
	}
	if err := e.Apply(applied); err != nil {
		t.Fatalf("fixture: engine settings: %v", err)
	}
	shares := []engine.Share{f.Share}
	if len(f.others) > 0 || f.handSecond {
		shares = append(shares, f.Second) // on its own device every start serves it; else a restart hands it as bound
	}
	if f.refuseFirst.Load() {
		refused := f.Share
		refused.Settings.MaxAge = 0
		shares = []engine.Share{refused, f.Second}
	}
	// Every share Start is handed has its shard served, as a node serves the
	// shard of every share it holds, refused or not; the zero-tag copy below
	// names a shard already in the list.
	served := slices.Clone(shares)
	if f.refuseSecond {
		refused := f.Second
		refused.Tag = 0
		shares = append(shares, refused)
	}
	if err := content.Start(ctx, f.Opens, e, sink, order, shares); err != nil {
		// Kept running until the next stop, so a row can see what a failed
		// start left behind, such as a retry it should not have armed.
		f.failed = e
		return err
	}
	f.E = e
	if f.svc == nil {
		f.starts++
		for _, s := range served {
			if err := f.Opens.Recovery().ServeShard(ctx, s.ID, s.Shard, f.starts); err != nil {
				t.Fatalf("fixture: serve shard: %v", err)
			}
		}
	}

	if f.svc != nil {
		if err := f.svc.Start(ctx); err != nil {
			t.Fatalf("fixture: service start: %v", err)
		}
		f.serving = true
	}
	return nil
}

// journalOptions are the options every journal of the fixture's directory
// opens or initialises with: a mount taken as suitable, reached through the
// crash-simulating seam, reading the fixture's clock.
func (f *Fixture) journalOptions() []journal.Option {
	return []journal.Option{
		journaltest.SuitableMount(), journal.WithStorage(f.Seam.FS()), journal.WithClock(f.Clock),
		journal.WithFormatVersion(f.journalFormatVersion),
	}
}

// closeDeadline bounds the fixture's engine close. The fixture closes over a
// clock it never advances, so this deadline is what ends a wait the clock
// cannot; a close that can finish does so at once, so it is generous, and a
// clean stop on a busy machine does not miss it.
const closeDeadline = time.Minute

// stop stops the composed service, if one was built, closes the engine
// running now, if one started, and stops the open-state table. clean is false
// after a crash, when the engine's close is expected to fail and is only
// logged.
func (f *Fixture) stop(clean bool) {
	f.t.Helper()
	if e := f.failed; e != nil {
		f.failed = nil
		ctx, cancel := context.WithTimeout(context.Background(), closeDeadline)
		defer cancel()
		if err := e.Close(ctx); err != nil {
			f.t.Logf("fixture: closing the engine of a failed start: %v", err)
		}
	}
	f.stopService(clean)
	if f.E != nil {
		// A frozen test clock can hold the engine's own stop waits off
		// forever, so the close runs under a deadline: ended by it, the
		// close reports its stuck step, logged on the crash path. The
		// cleanup path runs once the test's context is already cancelled,
		// and a Close over it would report every join stuck at once, so
		// the deadline stands on its own there.
		parent := f.t.Context()
		if parent.Err() != nil {
			parent = context.Background()
		}
		ctx, cancel := context.WithTimeout(parent, closeDeadline)
		defer cancel()
		if err := content.Stop(ctx, f.Opens, f.E); err != nil {
			if clean {
				f.t.Errorf("fixture: stop: %v", err)
			} else {
				f.t.Logf("fixture: stopping the crashed engine: %v", err)
			}
		}
		f.E = nil
	}
	// Open state is stopped here too, as a stop whose engine close failed
	// leaves it running, and a test leaves no timer behind; a second Stop
	// does nothing.
	if f.Opens != nil {
		f.Opens.Stop()
		f.Opens = nil
	}
}

// memKV is a fresh in-memory kv.KV, closed when the test ends.
func memKV(tb testing.TB) kv.KV {
	db, err := badgerkv.Open(badgerkv.Options{})
	if err != nil {
		tb.Fatalf("fixture: store: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// quietSink is open state's Sink with no client and no service behind it:
// the fixture serves no protocol, so nothing it raises has anyone to reach.
type quietSink struct{}

func (quietSink) ClientEnded(_ entity.ClientID, _ []openstate.ShardID, _ openstate.RevokeReason, told func()) {
	if told != nil {
		told()
	}
}
func (quietSink) Closed(entity.FileID, openstate.CloseResult)                   {}
func (quietSink) LockWaitOver(openstate.LockWaiter, bool)                       {}
func (quietSink) RecallGrant(openstate.CachingGrant)                            {}
func (quietSink) RecallAny(entity.ClientID, int)                                {}
func (quietSink) Revoked(openstate.Revocation)                                  {}
func (quietSink) Notify(entity.ClientID, openstate.WatchID, []openstate.Change) {}
func (quietSink) GraceEnded(entity.ShareID, openstate.ShardID)                  {}

// Sink is open state's Sink with no client and no service behind it,
// recording each Closed: a file's last open closed, an orphan among them.
type Sink struct {
	quietSink
	mu     sync.Mutex
	closed []Closed
}

// Closed is one Sink.Closed call.
type Closed struct {
	File   entity.FileID
	Result openstate.CloseResult
}

func (s *Sink) Closed(f entity.FileID, r openstate.CloseResult) {
	s.mu.Lock()
	s.closed = append(s.closed, Closed{f, r})
	s.mu.Unlock()
}

// ClosedCalls is every Closed so far, oldest first.
func (s *Sink) ClosedCalls() []Closed {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.closed)
}

// noOrder takes no admission lock: the fixture has no service holding one.
func noOrder(entity.FileID) func() { return func() {} }

// errCrashed answers a store change the crashed process's engine makes.
var errCrashed = errors.New("fixture: the process crashed: its engine commits nothing")

// fencedExistence is the store's existence view, keeping every change from
// the store once crashed is set: a crashed process's engine closing must not
// commit what only recovery may, or a row after the crash would pass without
// recovery.
type fencedExistence struct {
	engine.Existence
	crashed     *atomic.Bool
	stalled     *atomic.Bool
	cloneGate   *atomic.Pointer[gate]
	commitGate  *atomic.Pointer[gate]
	appliedGate *atomic.Pointer[gate]
	// stored takes the marks of each commit the store acknowledged; nil for
	// none.
	stored func([]entity.SyncMark)
}

// Applied waits out a hold set by HoldNextApplied, ignoring ctx, then reads
// the applied version.
func (x fencedExistence) Applied(ctx context.Context, share entity.ShareID, file entity.FileID) (entity.JournalVersion, error) {
	if g := x.appliedGate.Swap(nil); g != nil {
		close(g.entered)
		<-g.release
	}

	return x.Existence.Applied(ctx, share, file)
}

// Commit answers a crashed process's existence commit as done and writes
// nothing: the store never sees it, as with a refusal, but the old engine's
// close, whose last group commit waits for every pending file, ends rather
// than retrying until a stop bound that runs on the fixture's clock.
func (x fencedExistence) Commit(ctx context.Context, pending []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	// decision: a crashed process's existence commit answers done, not
	// refused, so the old engine's close ends; nothing reaches the store.
	// Withdraw it if a row reads an answer the crashed engine gave.
	if x.crashed.Load() {
		return nil, nil
	}
	if x.stalled.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := pass(ctx, x.commitGate); err != nil {
		return nil, err
	}

	failed, err := x.Existence.Commit(ctx, pending, marks)
	if err == nil && marks != nil && x.stored != nil {
		x.stored(marks.Marks)
	}

	return failed, err
}

func (x fencedExistence) Probe(ctx context.Context, journal [16]byte) error {
	if x.crashed.Load() {
		return errCrashed
	}
	return x.Existence.Probe(ctx, journal)
}

func (x fencedExistence) Remove(ctx context.Context, share entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp, marks *metadata.MarksWrite) error {
	if x.crashed.Load() {
		return errCrashed
	}
	err := x.Existence.Remove(ctx, share, file, epoch, op, pending, marks)
	if err == nil && marks != nil && x.stored != nil {
		x.stored(marks.Marks)
	}

	return err
}

func (x fencedExistence) Clone(ctx context.Context, op metadata.CloneOp, pending []metadata.PendingOp) error {
	// The crash check follows the gate: a clone held across a crash and then
	// released must not commit its phase 1 into the restarted process.
	if err := pass(ctx, x.cloneGate); err != nil {
		return err
	}
	if x.crashed.Load() {
		return errCrashed
	}
	return x.Existence.Clone(ctx, op, pending)
}

// gatedLifecycle is the store's lifecycle view, holding the raise of the
// shards' incarnations at start while HoldNextStart's gate is set.
type gatedLifecycle struct {
	engine.Lifecycle
	startGate *atomic.Pointer[gate]
}

func (l gatedLifecycle) RaiseAtStart(ctx context.Context, shards []entity.ShardID) (map[entity.ShardID]uint64, error) {
	if err := pass(ctx, l.startGate); err != nil {
		return nil, err
	}
	return l.Lifecycle.RaiseAtStart(ctx, shards)
}

// fencedContent is the store's content view, refusing its changes once
// crashed is set, as fencedExistence's Remove and Clone do. Its Resume blocks
// the runs of holds.
type fencedContent struct {
	engine.Content
	crashed *atomic.Bool
	holds   *runHolds
}

func (c fencedContent) Resume(
	ctx context.Context,
	share entity.ShareID,
	file entity.FileID,
	held entity.JournalVersion,
) (bool, error) {
	// A crashed engine's run leaves the holds to the next process.
	if !c.crashed.Load() {
		c.holds.block(share)
	}
	if c.crashed.Load() {
		return false, errCrashed
	}
	return c.Content.Resume(ctx, share, file, held)
}

func (c fencedContent) PruneRemovals(ctx context.Context, share entity.ShareID, file entity.FileID, atOrBelow entity.JournalVersion) error {
	if c.crashed.Load() {
		return errCrashed
	}
	return c.Content.PruneRemovals(ctx, share, file, atOrBelow)
}

// ErrMatchedUpdate is the failure of an Update that FailUpdatesSetting's match
// accepted, so a row can tell its injected refusal from any other.
var ErrMatchedUpdate = errors.New("fixture: an injected store failure of a matched key")

// errFaulted is what a store call FailWrites fails answers.
var errFaulted = errors.New("fixture: an injected store failure")

// FailWrites makes every write transaction of the store fail at once from
// now on, its reads served. The channel closes once one has been tried.
func (f *Fixture) FailWrites() <-chan struct{} {
	return f.fault(sim.Rule{Op: kvtest.OpUpdate, Key: "*", Action: sim.FaultAction{Err: errFaulted}})
}

// HoldNextWrite holds the store's next write transaction for d on the clock,
// then fails it with err, or runs it when err is nil. The channel closes once
// it reached the store.
func (f *Fixture) HoldNextWrite(d time.Duration, err error) <-chan struct{} {
	return f.fault(sim.Rule{Op: kvtest.OpUpdate, Key: "*", Count: 1, Action: sim.FaultAction{Delay: d, Err: err}})
}

// HoldWrites holds every write transaction of the store for d on the clock,
// then runs it, from now on. The channel closes once one has been tried.
func (f *Fixture) HoldWrites(d time.Duration) <-chan struct{} {
	return f.fault(sim.Rule{
		Op:     kvtest.OpUpdate,
		Key:    "*",
		Action: sim.FaultAction{Delay: d},
	})
}

// FailFile makes every existence commit of file id fail for that file alone,
// as an absent record, the other files of the same commit committing. The
// channel closes once a write transaction reached the store.
func (f *Fixture) FailFile(id entity.FileID) <-chan struct{} {
	key := keys.Describe(keys.ID(keys.ID([]byte{keys.KindF}, f.Share.ID[:]), id[:]))
	return f.fault(sim.Rule{Op: kvtest.OpGet, Key: key, Action: sim.FaultAction{Err: kv.ErrNotFound}})
}

// Heal lifts every fault: the store serves every call from now on.
func (f *Fixture) Heal() { f.faults.SetFault(nil) }

// FaultStore makes the store consult s before every call, as kvtest.FaultKV
// applies it, replacing any fault set before, HoldNextWrite's, HoldWrites'
// and FailFile's included; Heal lifts it. Crash leaves it in place, so one
// schedule spans a run's crashes. The test's cleanup heals it before the
// fixture's close, whose last group commit would otherwise meet it.
func (f *Fixture) FaultStore(s sim.Fault) {
	f.t.Helper()
	f.t.Cleanup(f.Heal)
	f.faults.SetFault(s)
}

// PutRecord writes value at key in the fixture's store, under no
// transaction of the engine's, as a record a bug or a bit flip left behind
// would be; restore puts back what key held before, or deletes it if it held
// nothing. The test's cleanup restores it too, so the fixture's close never
// meets it.
func (f *Fixture) PutRecord(key, value []byte) (restore func()) {
	f.t.Helper()

	var old []byte
	err := f.kv.Update(f.t.Context(), func(tx kv.Txn) error {
		v, err := tx.Get(key)
		switch {
		case errors.Is(err, kv.ErrNotFound):
			old = nil
		case err != nil:
			return err
		default:
			old = bytes.Clone(v) // the store may reuse v once the transaction ends
		}
		return tx.Set(key, value)
	})
	if err != nil {
		f.t.Fatalf("fixture: put the record at %x: %v", key, err)
	}

	done := false
	restore = func() {
		f.t.Helper()
		if done {
			return
		}
		done = true
		// Not the test's context: the cleanup runs once it is cancelled.
		if err := f.kv.Update(context.WithoutCancel(f.t.Context()), func(tx kv.Txn) error {
			if old == nil {
				return tx.Delete(key)
			}
			return tx.Set(key, old)
		}); err != nil {
			f.t.Errorf("fixture: restore the record at %x: %v", key, err)
		}
	}
	f.t.Cleanup(restore)

	return restore
}

// fault replaces the store's faults with rules, delays on the fixture's
// clock, and answers a channel closed once the store first runs a write
// transaction under them. The test's cleanup heals them before the fixture's
// close, whose last group commit would otherwise wait out its bound on a file
// they keep failing.
func (f *Fixture) fault(rules ...sim.Rule) <-chan struct{} {
	f.t.Helper()
	f.t.Cleanup(f.Heal)
	e, err := newEntered(f.Clock, rules)
	if err != nil {
		f.t.Fatalf("fixture: fault schedule: %v", err)
	}
	f.faults.SetFault(e)
	return e.ch
}

// newEntered is the schedule of rules, delays on clock, its channel open.
func newEntered(clock sim.Waiter, rules []sim.Rule) (*entered, error) {
	e := &entered{
		clock: clock,
		holds: slices.ContainsFunc(rules, func(r sim.Rule) bool { return r.Action.Delay > 0 }),
		ch:    make(chan struct{}),
	}
	s, err := sim.NewSchedule(1, e, rules...)
	if err != nil {
		return nil, err
	}
	e.Schedule = s
	return e, nil
}

// entered is a schedule that closes its channel when the store first runs a
// write transaction under it: once the transaction's hold is armed on the
// clock, or, under faults that hold nothing, once a write transaction's fault
// is decided. Closed before the hold is armed, a test advancing the clock on
// it would move the clock past a hold not yet counting, which then waits from
// the later time.
type entered struct {
	*sim.Schedule
	clock sim.Waiter
	holds bool // a rule holds: only an armed hold closes ch
	once  sync.Once
	ch    chan struct{}
}

func (e *entered) At(op string, key []byte) (time.Duration, int, error) {
	d, tear, err := e.Schedule.At(op, key)
	if op == kvtest.OpUpdate && !e.holds {
		e.once.Do(func() { close(e.ch) })
	}
	return d, tear, err
}

// After is the schedule's clock: it arms a hold, then closes the channel.
// Only a write transaction is held by the fixture's faults.
func (e *entered) After(d time.Duration) <-chan struct{} {
	ch := e.clock.After(d)
	e.once.Do(func() { close(e.ch) })
	return ch
}
