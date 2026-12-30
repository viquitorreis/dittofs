//go:build engine_offload

package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/remote"
	"github.com/cubbit/dittofs/pkg/remote/memory"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// The health, drain and scheduler rows, RFC 8 §15.2. Rows read the engine's
// conditions from Stats, by the names RFC 8 §11.1 gives them, the scheduler's
// figures from JournalStats.Work by source and shard, and the store's own
// put and get state from the share's flow, never from the engine's Stats:
// store_put_unhealthy and store_get_unhealthy are the syncer's, not the
// engine's.
//
// A number a condition names (a tag, a shard) is matched in decimal or in
// Go's 0x hex, since RFC 8 names the value and not its form.

const (
	// removalSource is the name the engine registers its removal batches and
	// prunes under on the work scheduler.
	removalSource = "removal"
	// watchdogBound is the watchdog's liveness bound: a loop that has not
	// turned within it fails liveness (RFC 25 §3.5).
	watchdogBound = 60 * time.Second
	// stallBound is how long a share's dirty bytes see nothing offloaded before
	// offload_stalled stands.
	stallBound = 5 * time.Minute
	// stallStep is the clock's step while a row waits for offload_stalled: one
	// age tick or more per step.
	stallStep = 10 * time.Second
	// fillSteps is the steps of stallStep in which OffloadHealth's writer fills
	// the journal: three times stallBound.
	fillSteps = int64(3 * stallBound / stallStep)
	// conflictWait bounds one pass of OffloadHealth in real time: its commit
	// conflicts on every try, and the store retries it until its context ends.
	conflictWait = 100 * time.Millisecond
	// healthFile is the bytes each small file of these rows holds.
	healthFile = 8192
	// stranded is the bytes left under a tag no share names.
	stranded = 64 << 10
	// notReturned is how long a call is watched not returning while what it must
	// wait for is held: no clock reaches the wait, so a bounded wait is the
	// assertion.
	notReturned = 200 * time.Millisecond
	// wedgeHorizon is how long a wedged removal is left retrying before the
	// row checks it is still held: past any backoff cap a removal source sets.
	wedgeHorizon = time.Hour

	// removalCap is the longest a failing removal waits between two tries: the
	// removal source's own cap, not offload.retry_max. No delay of the
	// scheduler is above it, jitter included (RFC 8 §6.1.1).
	removalCap = 10 * time.Second
)

// errPutsDown is every put's answer while the store refuses puts.
var errPutsDown = fmt.Errorf("puts refused: %w", remote.ErrTransient)

// errDrift is a put probe's answer once the store's Recheck finds a service
// setting changed under it (RFC 4 §4.11): a store no wait will fix.
var errDrift = fmt.Errorf("versioning drifted to suspended: %w", remote.ErrInvalid)

// §11.1 health per direction: with every put failing and gets succeeding,
// offload passes stop, a read of a Remote extent succeeds, and the share's
// one condition is offload_stalled with the put error as its cause; with the
// store's recheck reporting drift, the same with the drift as its cause, and
// both clear once the store takes puts again.
func TestRFC8B_HealthPerDirection(t *testing.T) {
	f := offloadFixture(t)
	r := f.Remote()

	// A file offloaded and evicted while the store is healthy, so a read of
	// it is a get.
	_, cold := f.File("cold")
	want := pattern(blockTarget, 11)
	offWrite(t, f, cold, 0, want)
	ageOut(f)
	offPass(t, f)
	if err := f.Evict(cold); err != nil {
		t.Fatalf("evict the cold file: %v", err)
	}

	puts := countPuts(t, r)
	putProbe := memory.Rule{Op: "health", Dir: remote.DirPut}
	legs := []struct {
		name  string
		cause error
		// fault makes the store put-unhealthy and returns its lift.
		fault func() (lift func())
	}{
		{"every put fails", errPutsDown, func() func() {
			// Every put, the put probe's included, so the flow sees it too.
			a := r.Inject(memory.Rule{Op: "put"}, memory.Fail(errPutsDown))
			b := r.Inject(putProbe, memory.Fail(errPutsDown))
			return func() { a(); b() }
		}},
		{"the recheck reports drift", errDrift, func() func() {
			return r.Inject(putProbe, memory.Fail(errDrift))
		}},
	}
	for i, leg := range legs {
		lift := leg.fault()
		// The flow learns of the fault before the leg's file is written, so no
		// pass offloads it in between and no put is counted before it.
		settled(t, leg.name+": the flow reports the store put-unhealthy", func() bool {
			f.Clock.Advance(stallStep)
			return f.FlowHealth(remote.DirPut) != nil
		})
		_, dirty := f.File(fmt.Sprintf("dirty-%d", i))
		offWrite(t, f, dirty, 0, pattern(healthFile, uint64(20+i)))
		ageOut(f)

		settled(t, leg.name+": offload_stalled raised with the put cause", func() bool {
			f.Clock.Advance(stallStep)
			_ = f.RunPass(bounded(t), f.Share.ID) // its error is the fault's
			return stalledBy(f, f.Share.ID, leg.cause)
		})

		// Passes stop: a pass over a put-unhealthy store is skipped and its
		// files returned, never failed, and none attempts a put. The syncer
		// refuses puts itself, so the answer is the check; the count backs it.
		before := puts.Load()
		for range 3 {
			f.Clock.Advance(stallStep)
			if err := f.RunPass(bounded(t), f.Share.ID); err != nil {
				t.Errorf("%s: a pass over the put-unhealthy store answered %v, want it skipped with nil", leg.name, err)
			}
		}
		if got := puts.Load(); got != before {
			t.Errorf("%s: %d puts attempted once offload_stalled stood, want none", leg.name, got-before)
		}
		if got := carvedOf(t, f, dirty, 0, healthFile); len(got) != 0 {
			t.Errorf("%s: the dirty file has committed refs %v while the store is put-unhealthy, want none", leg.name, got)
		}
		conds := f.E.Stats().Shares[f.Share.ID].Conditions
		if !slices.Contains(names(conds), "offload_stalled") {
			t.Errorf("%s: the share's conditions are %v, want offload_stalled", leg.name, names(conds))
		}
		// A condition names its direction in its name, as store_get_unhealthy
		// does: a whole word of it, so no name holding "target" or "budget" matches.
		for _, c := range conds {
			if slices.Contains(strings.Split(c.Name, "_"), "get") {
				t.Errorf("%s: the share raises %s, naming the get direction while gets succeed", leg.name, c.Name)
			}
		}
		if err := f.FlowHealth(remote.DirGet); err != nil {
			t.Errorf("%s: the flow reports the store get-unhealthy (%v) while gets succeed", leg.name, err)
		}
		if got := offRead(t, f, cold, 0, int64(len(want))); !bytes.Equal(got, want) {
			t.Errorf("%s: the Remote extent of the cold file reads other than its bytes", leg.name)
		}

		lift()
		settled(t, leg.name+": the dirty file offloaded and offload_stalled cleared once the store takes puts", func() bool {
			f.Clock.Advance(stallStep)
			_ = f.RunPass(bounded(t), f.Share.ID)
			return len(carvedOf(t, f, dirty, 0, healthFile)) > 0 && !healthNamed(f, "offload_stalled")
		})
	}
}

// §11.1 offload health: with the remote healthy and every offload commit of
// one file conflicting, the share raises offload_stalled with the conflict as
// its cause, distinct from the remote being unreachable, before the journal
// fills: a writer that fills the journal in three times the stall bound has
// every write accepted and no journal_full until the condition stands.
func TestRFC8B_OffloadHealth(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	capacity := f.E.Stats().Journals[f.Dir].Stats.MaxBytes
	if capacity == 0 {
		t.Fatal("the journal reports a capacity of 0 bytes, so no fill is bounded")
	}
	// Each write of the file's refs conflicts, so its store retries the
	// commit until the commit's context ends, as a commit losing every race
	// for the file does; the file's other records commit. Each pass gets a
	// short context of its own, so a retried commit ends in conflictWait.
	f.FaultStore(conflictOn{describedFile(f, id) + "‖ref*"})

	chunk := capacity / fillSteps
	for off := int64(0); off+chunk <= capacity; off += chunk {
		if err := boundedWrite(t, f, f.Share.ID, id, off, pattern(chunk, uint64(off))); err != nil {
			t.Fatalf("the write at %d of a %d-byte journal, before offload_stalled: %v", off, capacity, err)
		}
		f.Clock.Advance(stallStep)
		ctx, cancel := context.WithTimeout(t.Context(), conflictWait)
		_ = f.RunPass(ctx, f.Share.ID) // its answer is the conflict, or its context's end
		cancel()
		if healthNamed(f, "journal_full") {
			t.Fatalf("journal_full raised at %d of %d bytes before offload_stalled", off+chunk, capacity)
		}
		if stalledBy(f, f.Share.ID, metadata.ErrConflict) {
			return
		}
	}
	t.Fatalf("the journal took %d bytes over %v with no offload_stalled caused by the conflict; the share's conditions: %v",
		capacity, time.Duration(fillSteps)*stallStep, names(f.E.Stats().Shares[f.Share.ID].Conditions))
}

// The extents of TestRFC8B_JournalRangeUnreadableWhileServing's file, each
// healthFile bytes, and the seeds of their bytes.
const (
	remoteOff, remoteSeed   = 0, 80              // offloaded, its record kept
	journalOff, journalSeed = healthFile, 81     // committed below applied, never offloaded
	aboveOff, aboveSeed     = 2 * healthFile, 82 // synced, never committed: above applied
)

// remoteGets counts the gets that reached remote store r.
func remoteGets(r *memory.Wrapper) int {
	n := 0
	for _, c := range r.Load().Calls {
		if c.Op == "get" {
			n++
		}
	}
	return n
}

// §11.1 journal_range_unreadable while serving, the reads of a file whose
// records are unread: an extent whose offloaded bit is set still reads,
// resolved as Remote, and an extent only the journal holds fails; once a
// record above the file's applied version is unread, the whole file is
// unread and every read of it fails, the offloaded extent included (RFC 28
// §3.3). The condition the range raises is not asserted here, nor the
// header-only whole-file case: the journal applies a header-only record from
// memory while it serves, so only an open's scan finds one unread.
func TestRFC8B_JournalRangeUnreadableWhileServing(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")

	remoteHeld := pattern(healthFile, remoteSeed)
	offWrite(t, f, id, remoteOff, remoteHeld)
	ageOut(f)
	offPass(t, f)
	if got, want := f.Offloaded(id), []entity.Extent{{Offset: remoteOff, Length: healthFile}}; !slices.Equal(got, want) {
		t.Fatalf("after the pass the journal marks %v offloaded, want %v", got, want)
	}

	journalOnly := pattern(healthFile, journalSeed)
	offWrite(t, f, id, journalOff, journalOnly)
	if _, _, err := f.E.Commit(t.Context(), f.Share.ID, id, journalOff, healthFile); err != nil {
		t.Fatalf("Commit of the journal-only extent: %v", err)
	}
	if err := f.E.CommitExistence(t.Context(), f.Share.ID, id); err != nil {
		t.Fatalf("CommitExistence past the journal-only extent: %v", err)
	}

	// The journal refuses a Sync naming a file that holds any unread content
	// record, and the stop's last group commit makes one.
	f.FailReads(f.SegmentHolding(remoteHeld), f.SegmentHolding(journalOnly))
	t.Cleanup(f.HealReads)

	// The journal today refuses every read of a file holding a live unread
	// content record that is not offloaded, whatever its version, so this leg
	// needs the read path to resolve the offloaded extent as Remote past that
	// refusal.
	before := remoteGets(f.Remote())
	got := make([]byte, healthFile)
	if n, err := f.E.Read(t.Context(), f.Share.ID, id, remoteOff, got); err != nil || n != healthFile || !bytes.Equal(got, remoteHeld) {
		t.Errorf("read of the offloaded extent of an unread record: got %d bytes, err %v, want %d from the remote", n, err, healthFile)
	}
	if after := remoteGets(f.Remote()); after == before {
		t.Errorf("read of the offloaded extent of an unread record: %d gets reached the remote store, want at least one", after-before)
	}
	if n, err := f.E.Read(t.Context(), f.Share.ID, id, journalOff, make([]byte, healthFile)); !errors.Is(err, vfserr.ErrIO) || n != 0 {
		t.Errorf("read of the journal-only extent of an unread record: got n=%d err=%v, want 0 bytes and ErrIO", n, err)
	}

	// Healed, the journal Sync of the third extent tries the held records
	// again and they read, so none stays unread. The fault then returns on
	// the third record's segment alone, and the one access before the read of
	// the offloaded extent is the read of the third, which leaves its record,
	// above applied, the only one unread. A segment fault cannot pick one
	// record of a segment several share, so isolation rests on that order.
	f.HealReads()
	above := pattern(healthFile, aboveSeed)
	offWrite(t, f, id, aboveOff, above)
	if _, err := f.Handle().Sync(t.Context(), journal.NewFileID(id)); err != nil {
		t.Fatalf("journal Sync of the extent above applied: %v", err)
	}
	f.FailReads(f.SegmentHolding(above))
	if _, err := f.E.Read(t.Context(), f.Share.ID, id, aboveOff, make([]byte, healthFile)); !errors.Is(err, vfserr.ErrIO) {
		t.Fatalf("read of the extent above applied with its segment failing: err %v, want ErrIO, the access that finds its record unread", err)
	}

	if n, err := f.E.Read(t.Context(), f.Share.ID, id, remoteOff, make([]byte, healthFile)); !errors.Is(err, vfserr.ErrIO) || n != 0 {
		t.Errorf("read of the offloaded extent of a file unread whole: got n=%d err=%v, want 0 bytes and ErrIO, never the remote store's bytes", n, err)
	}
}

// §11.1 stranded_export_failed: a stranded tag's salvage export refused by
// its directory names the tag while the share is served, and once the
// directory accepts writes a retry exports the tag and the condition clears
// with no restart. The directory first lies under a regular file, which
// refuses even a root process; the file is then replaced by a directory.
func TestRFC8B_StrandedExportFailed(t *testing.T) {
	f := enginetest.New(t, enginetest.WithChain())
	const tag journal.ShareTag = 0xfee1 // no share record names it

	blocker := filepath.Join(t.TempDir(), "salvage")
	dir := filepath.Join(blocker, "exports")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatalf("write the regular file the salvage path runs under: %v", err)
	}
	f.LeaveTag(tag, pattern(stranded, 43))
	f.SalvageTo(dir)
	f.Restart()

	named := func() bool { return healthNamedNumber(f, "stranded_export_failed", uint64(tag)) }
	settled(t, "stranded_export_failed raised naming the tag", func() bool {
		f.Clock.Advance(stallStep)
		return named()
	})

	// Service continues while the export fails.
	_, id := f.File("served")
	p := pattern(healthFile, 41)
	offWrite(t, f, id, 0, p)
	if got := offRead(t, f, id, 0, healthFile); !bytes.Equal(got, p) {
		t.Error("the share reads other than what was written while the export fails")
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatalf("remove the regular file under the salvage path: %v", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("make the salvage path a directory: %v", err)
	}
	settled(t, "stranded_export_failed cleared once the export retried", func() bool {
		f.Clock.Advance(stallStep)
		return !named()
	})
	if entries, err := os.ReadDir(dir); err != nil || len(entries) == 0 {
		t.Errorf("the salvage directory holds %d entries, %v, once the condition cleared, want the tag's export", len(entries), err)
	}
}

// RFC 1 §3 stranded tag salvaged after serving, its single-node legs without
// the recovery import (RFC 8 §2.5 step 5): with salvage.path unset the
// export fails, stranded_export_failed names the tag, its bytes stay held and
// the share serves; with a path set, the share serves while the export is
// held, and once it runs the tag is exported sealed, with no byte of it in
// plaintext, and only then forgotten, the condition gone.
func TestRFC8A_StrandedTagSalvagedAfterServing(t *testing.T) {
	f := enginetest.New(t)
	const tag journal.ShareTag = 0xfee2 // no share record names it
	left := pattern(stranded, 47)
	f.LeaveTag(tag, left)

	f.SalvageTo("")
	f.Restart()
	settled(t, "stranded_export_failed raised naming the tag while salvage.path is unset", func() bool {
		return healthNamedNumber(f, "stranded_export_failed", uint64(tag))
	})
	if got := heldBy(f, tag); got != stranded {
		t.Errorf("tag %d holds %d bytes while its export fails, want %d", tag, got, stranded)
	}
	served(t, f, "unset")

	dir := t.TempDir()
	f.SalvageTo(dir)
	entered, release := f.HoldNextSalvage()
	f.Restart()
	select {
	case <-entered:
	case <-time.After(backstop):
		t.Fatalf("the stranded tag's export did not begin within %v of serving", backstop)
	}
	served(t, f, "held")
	if got := heldBy(f, tag); got != stranded {
		t.Errorf("tag %d holds %d bytes while its export is held, want %d", tag, got, stranded)
	}
	release()
	settled(t, "the tag forgotten once exported, and stranded_export_failed clear", func() bool {
		return heldBy(f, tag) == 0 && !healthNamedNumber(f, "stranded_export_failed", uint64(tag))
	})

	exports, err := filepath.Glob(filepath.Join(dir, "*", fmt.Sprintf("tag-%d-*.salvage", tag)))
	if err != nil || len(exports) != 1 {
		t.Fatalf("the salvage path holds the exports %v (%v), want one of tag %d", exports, err, tag)
	}
	b, err := os.ReadFile(exports[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(b) <= stranded || bytes.Contains(b, left[:pageSize]) {
		t.Errorf("the export of %d bytes holds the tag's bytes in plaintext, or fewer bytes than the tag's %d", len(b), stranded)
	}
}

// heldBy is the bytes tag holds in the fixture's journal, 0 when it holds
// none.
func heldBy(f *enginetest.Fixture, tag journal.ShareTag) int64 {
	st := f.E.Stats().Journals[f.Dir].Stats
	if st == nil {
		return 0
	}
	return st.Shares[tag].HeldBytes
}

// served writes a file of the share and reads it back, failing the test,
// labelled by when, if the share does not serve it.
func served(t *testing.T, f *enginetest.Fixture, when string) {
	t.Helper()
	_, id := f.File("served-" + when)
	p := pattern(healthFile, 59)
	offWrite(t, f, id, 0, p)
	if got := offRead(t, f, id, 0, healthFile); !bytes.Equal(got, p) {
		t.Errorf("the share reads other than what was written while the export is %s", when)
	}
}

// §11.4 drain names its blocker: with one file whose offered reader fails
// every read, WaitOffloaded waits; an older file, kept pending, is truncated
// while it waits; at the wait's end the error names the failing file and
// file_offload_failing, never the truncated one, which a drain naming its
// oldest file left would name had the truncate not removed it.
//
// The wait's deadline is its context's, in real time, which the fixture's
// clock cannot reach, so the row ends it by cancelling the context once the
// truncate has returned: the deterministic form of the deadline passing.
func TestRFC8B_DrainNamesItsBlocker(t *testing.T) {
	f := enginetest.New(t, enginetest.WithSegmentCap(mebi),
		enginetest.WithCarver(), enginetest.WithChain(), enginetest.WithSyncer())

	// Every put is held from the start, so the truncated file stays pending:
	// nothing of it commits before the truncate. The failing file never puts.
	holdPuts(t, f.Remote())

	// The truncated file fills a whole segment first, so the failing file's
	// bytes start in a later one; that segment must hold none of the
	// truncated file's bytes, or its reads would fail too.
	_, truncated := f.File("truncated")
	pt := pattern(mebi, 51)
	offWrite(t, f, truncated, 0, pt)
	_, failing := f.File("failing")
	pf := pattern(healthFile, 53)
	offWrite(t, f, failing, 0, pf)
	ageOut(f)

	bad := f.SegmentHolding(pf)
	if image, err := f.Seam.Durable(bad); err != nil || bytes.Contains(image, pt[len(pt)-pageSize:]) {
		t.Fatalf("segment %s holds the truncated file's last page too (%v), so its reads would fail as well", bad, err)
	}
	f.FailReads(bad)

	// The first pass holds the truncated file in its put; later passes skip
	// that file and offer the failing one.
	goPass(t, f)
	settled(t, "file_offload_failing raised naming the failing file", func() bool {
		f.Clock.Advance(enginetest.Settings.OffloadRetryMax)
		_ = f.RunPass(bounded(t), f.Share.ID)
		return healthNamed(f, "file_offload_failing", failing.String())
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waited := make(chan error, 1)
	go func() { waited <- f.E.WaitOffloaded(ctx) }()

	// No clock reaches the wait: a bounded wait is the assertion that it does
	// not return while a file is left.
	select {
	case err := <-waited:
		t.Fatalf("WaitOffloaded returned %v with a failing file left, want it waiting", err)
	case <-time.After(notReturned):
	}
	if got := carvedOf(t, f, truncated, 0, mebi); len(got) != 0 {
		t.Fatalf("the truncated file has committed refs %v before its truncate, so the truncate proves nothing", got)
	}
	if err := f.E.Truncate(bounded(t), f.Share.ID, truncated, 0); err != nil {
		t.Fatalf("truncate mid-drain: %v", err)
	}
	cancel()

	err := recv(t, waited, "WaitOffloaded once its context ended")
	if err == nil {
		t.Fatal("WaitOffloaded returned nil with a file whose reads fail, want its end's error")
	}
	msg := err.Error()
	if !strings.Contains(msg, failing.String()) || !strings.Contains(msg, "file_offload_failing") {
		t.Errorf("WaitOffloaded's error %q, want it naming file %v and file_offload_failing", msg, failing)
	}
	if strings.Contains(msg, truncated.String()) {
		t.Errorf("WaitOffloaded's error %q names the truncated file %v, older but removed", msg, truncated)
	}
}

// §6.1.1 a stuck run, over the engine's instances: with two tenants holding
// work, runs of one that ignore their ctx and block in every slot that tenant
// may hold are reported stalled, under the source and that tenant alone, within
// twice RunTimeout, the overdue count rises by each of them, and the other
// tenant's work still runs; with every slot of the source held by overdue runs
// and an entry due, liveness fails within the watchdog's bound, naming the
// scheduler's loop. The lost-dispatch-wakeup leg is the scheduler's own
// single-instance test, which no engine row can reach.
//
// The row reads the stall from JournalStats.Work, whose Stalled is what
// work_queue_stalled stands on. Overdue is a gauge of the runs overdue now;
// engine_work_runs_overdue_total is OverdueRuns, which counts each run once, as
// it goes overdue. Each blocked run takes one truncate's removal: the row
// truncates one file per blocked slot and waits for its run before the next, so
// no run batches two.
func TestRFC8B_AStuckRun(t *testing.T) {
	f := enginetest.New(t)
	one, other := f.Share.Shard, f.Second.Shard

	// One slot blocked whatever the source's limits, so the row meets the
	// control before it reads them.
	f.BlockNextRun(removalSource, one)
	limits := f.E.Stats().Journals[f.Dir].WorkLimits[removalSource]
	if limits.Concurrency < 2 {
		t.Fatalf("the removal source runs %d at once, want at least 2, one left for the other tenant", limits.Concurrency)
	}
	if err := f.E.Bind(bounded(t), f.Second); err != nil {
		t.Fatalf("Bind the second share: %v", err)
	}

	// Every slot but one: what one tenant may hold while another holds work.
	for i := range limits.Concurrency - 1 {
		if i > 0 {
			f.BlockNextRun(removalSource, one)
		}
		_, id := f.File(fmt.Sprintf("stuck-%d", i))
		stuckWrite(t, f, f.Share.ID, id)
		stuckTruncate(t, f, f.Share.ID, id)
		settled(t, fmt.Sprintf("stuck run %d blocked", i+1), func() bool { return f.BlockedRuns() == i+1 })
	}
	// Every file is written before the clock moves: a blocked run is a store
	// call that does not return, and behind one the node fences itself and
	// refuses writes, though not a truncate down (RFC 8 §11.2).
	theirs, again := secondOf(t, f, "theirs"), secondOf(t, f, "again")
	_, due := f.File("due")
	stuckWrite(t, f, f.Second.ID, theirs)
	stuckWrite(t, f, f.Second.ID, again)
	stuckWrite(t, f, f.Share.ID, due)

	// Exactly to the overdue bound, so a raise later than it fails; then the
	// clock stays still.
	f.Clock.Advance(2 * limits.RunTimeout)
	settled(t, "the removal source stalled for the tenant of the stuck runs", func() bool {
		return shardWork(f, one).Stalled
	})

	wantOverdue := func(when string) {
		t.Helper()

		stuck := limits.Concurrency - 1
		if st := shardWork(f, one); st.Overdue != stuck || st.OverdueRuns != uint64(stuck) {
			t.Errorf("%s: %d runs overdue and %d counted, want %d of each, one per stuck run",
				when, st.Overdue, st.OverdueRuns, stuck)
		}

		if st := shardWork(f, other); st.Stalled || st.Overdue != 0 || st.OverdueRuns != 0 {
			t.Errorf("%s: the other tenant's figures are %+v, want no stall and no overdue run",
				when, st)
		}
	}
	wantOverdue("at twice RunTimeout")

	// The other tenant's work still runs: its truncate's removal finishes. The
	// clock moves only between its runs: moved under a slow one it passes the
	// run's bound and cuts it short.
	stuckTruncate(t, f, f.Second.ID, theirs)
	settled(t, "the other tenant's removal finishes while the first's runs are stuck", func() bool {
		if shardWork(f, other).Running == 0 {
			f.Clock.Advance(removalBackoff)
		}
		return len(healthUnfinished(t, f, f.Second)) == 0
	})
	// With a slot free, liveness holds past the watchdog's bound: the clock is
	// still while the row waits, so only a turn of a late loop brings it back.
	stepPastWatchdog(f, func() {
		settled(t, "liveness holds with a slot of the source free", func() bool {
			return f.Liveness() == nil
		})
	})
	// Each stuck run is counted once, however often the scheduler looks at it.
	wantOverdue("past the watchdog's bound")

	// The last slot held too, and one more removal due: every slot of a
	// source with an entry due holds an overdue run.
	f.BlockNextRun(removalSource, other)
	stuckTruncate(t, f, f.Second.ID, again)
	settled(t, "the last slot's run blocked", func() bool { return f.BlockedRuns() == limits.Concurrency })
	stuckTruncate(t, f, f.Share.ID, due)
	settled(t, "the last removal due", func() bool { return shardWork(f, one).Pending > 0 })

	// A pass that read the clock before it moves reports its turn at the new
	// time. The pass that finds the last run overdue finds every slot held too,
	// and none after it reports. The clock moves in the wait because a pass may
	// set its timer from the new time.
	f.Clock.Advance(2 * limits.RunTimeout)
	settled(t, "the last slot's run overdue", func() bool {
		if shardWork(f, other).Overdue == 1 {
			return true
		}

		f.Clock.Advance(stallStep)

		return false
	})
	// The same steps as with a slot free: only the held slots differ. The wait
	// in real time is the assertion: a scheduler that reports a turn here needs
	// a moment to do it, and a pass with every slot held changes no figure to
	// wait for. A slow machine can hide that defect but never fail a correct
	// scheduler. TestEverySlotOverdueFailsLiveness of pkg/workqueue checks the
	// same with no real time.
	stepPastWatchdog(f, func() {
		time.Sleep(20 * time.Millisecond)
	})
	loop := "engine.sched." + f.Dir
	err := f.Liveness()
	if err == nil || !strings.Contains(err.Error(), loop) && !strings.Contains(err.Error(), removalSource) {
		t.Errorf("liveness = %v with every slot of %q overdue and an entry due, want it failing naming %q or the source", err, removalSource, loop)
	}
}

// stepPastWatchdog moves the clock past the watchdog's bound in steps below
// it, and calls after each for the engine's loops to take their turns.
func stepPastWatchdog(f *enginetest.Fixture, after func()) {
	for moved := time.Duration(0); moved <= watchdogBound; moved += stallStep {
		f.Clock.Advance(stallStep)
		after()
	}
}

// §2.5 join: Close with an offload parked in a stalled put closes no
// component while the pass runs: Close returns only after the pass, which
// commits its block once the put is released.
func TestRFC8B_JoinWaitsForAPassInAStalledPut(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	p := pattern(blockTarget, 81)
	offWrite(t, f, id, 0, p)
	ageOut(f)

	entered, release := holdPuts(t, f.Remote())
	passed := goPass(t, f)
	recv(t, entered, "the pass's put held")

	closed := make(chan error, 1)
	go func() { closed <- f.E.Close(context.WithoutCancel(t.Context())) }()

	// No clock reaches the join: a bounded wait is a first check that Close
	// does not return while the pass is held in its put. The real proof is
	// the commit below, which lands only on components Close left open.
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while a pass was held in its put, want it joining the pass", err)
	case <-time.After(notReturned):
	}

	release()
	if err := recv(t, passed, "the held pass's return"); err != nil {
		t.Errorf("the pass held across Close: %v, want its commit to land on open components", err)
	}
	if err := recv(t, closed, "Close's return once the pass returned"); err != nil {
		t.Errorf("Close: %v", err)
	}
	if got := carvedOf(t, f, id, 0, blockTarget); len(got) == 0 {
		t.Error("the held pass committed no ref, so Close's join is unproved")
	}
}

// §8.1 removal wedge, the undecodable ref: a truncate over a file whose ref
// record does not decode, and a clone from a source whose ref record does
// not decode, each retry at the backoff cap, removal_stalled names each file,
// other removals complete meanwhile, and both finish within one cap once the
// records are repaired. The wedged items stay counted for their shard, never
// dropped or expired, however long they retry.
func TestRFC8B_RemovalWedgeUndecodableRef(t *testing.T) {
	f := enginetest.New(t)
	shard := f.Share.Shard

	files := map[string]entity.FileID{}
	for _, name := range []string{"bad", "src", "dst", "good"} {
		h, id := f.File(name)
		offWrite(t, f, id, 0, bytes.Repeat([]byte(name[:1]), healthFile))
		healthSettle(t, f, h)
		files[name] = id
	}
	bad, src, dst, good := files["bad"], files["src"], files["dst"], files["good"]

	// A ref record no decoder reads: one byte where a ref's fields are.
	undecodable := []byte{0xff}
	repairs := []func(){
		f.PutRecord(keys.Uint64(refPrefix(f.Share.ID, bad), 0), undecodable),
		f.PutRecord(keys.Uint64(refPrefix(f.Share.ID, src), 0), undecodable),
	}

	truncated := make(chan error, 1)
	go func() { truncated <- f.E.Truncate(bounded(t), f.Share.ID, bad, 0) }()
	cloned := make(chan error, 1)
	go func() {
		cloned <- f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{Len: healthFile})
	}()

	// With no removal source registered on the scheduler no figure can ever
	// show the retry, so the row fails at once rather than at the backstop.
	if _, ok := f.E.Stats().Journals[f.Dir].WorkLimits[removalSource]; !ok {
		t.Fatalf("the removal source reports no retry of the wedged file: no %q source is registered on the work scheduler", removalSource)
	}
	settled(t, "the removal source reports no retry of the wedged file", func() bool {
		f.Clock.Advance(removalBackoff)
		return shardWork(f, shard).Backoff > 0
	})

	// Retried at the cap: an hour of retries on, both items are still held,
	// neither dropped nor expired. Each step of one cap runs both again, and
	// waits for both to be backing off before the next.
	backing := func() bool {
		return shardWork(f, shard).Backoff >= 2
	}
	settled(t, "both wedged items backing off", backing)
	for range wedgeHorizon / removalCap {
		ran := removalRuns(f)
		f.Clock.Advance(removalCap)
		settled(t, "both wedged items retried within one cap and backing off again", func() bool {
			return removalRuns(f) >= ran+2 && backing()
		})
	}
	if st := shardWork(f, shard); st.Pending+st.Backoff+st.Running < 2 || st.Dropped != 0 || st.Expired != 0 {
		t.Errorf("Work[%q][%v] = %+v after %v of retries, want both wedged items held, none dropped or expired", removalSource, shard, st, wedgeHorizon)
	}
	for _, id := range []entity.FileID{bad, dst} {
		if !healthNamed(f, "removal_stalled", id.String()) {
			t.Errorf("removal_stalled does not name file %v", id)
		}
	}

	// The other file's removal starts while both are wedged.
	if err := f.E.Truncate(bounded(t), f.Share.ID, good, 0); err != nil {
		t.Fatalf("the other file's truncate: %v", err)
	}
	settled(t, "the other file's removal finishes while the wedged ones retry", func() bool {
		f.Clock.Advance(removalBackoff)
		return !healthPending(t, f, good)
	})

	for _, repair := range repairs {
		repair()
	}
	// One cap, then the clock stays still: both retry within it.
	f.Clock.Advance(removalCap)
	settled(t, "both wedged removals finish within one cap once their records are repaired", func() bool {
		return !healthPending(t, f, bad) && !healthPending(t, f, dst) && !healthNamed(f, "removal_stalled")
	})
	for what, ch := range map[string]chan error{"truncate": truncated, "clone": cloned} {
		if err := recv(t, ch, "the wedged "+what+"'s answer"); err != nil {
			t.Errorf("the wedged %s: %v", what, err)
		}
	}
	if got := offRead(t, f, dst, 0, healthFile); !bytes.Equal(got, bytes.Repeat([]byte("s"), healthFile)) {
		t.Error("the clone's destination reads other than its source once the clone finished")
	}
}

// conflictOn is a store fault that answers every set of a key matching its
// pattern with a serialisation conflict, which the store's Update retries:
// one file's commits lose every race while the rest of the store serves.
type conflictOn struct{ pattern string }

func (c conflictOn) At(op string, key []byte) (time.Duration, int, error) {
	if op == "set" && sim.Match(c.pattern, string(key)) {
		return 0, 0, metadata.ErrConflict
	}
	return 0, 0, nil
}

// describedFile is how the store's fault seam names file id's record: the file
// kind, then the first four bytes of the share and of the file, in hex.
func describedFile(f *enginetest.Fixture, id entity.FileID) string {
	return fmt.Sprintf("F‖share=%x‖file=%x", f.Share.ID[:4], id[:4])
}

// countPuts counts every put the remote store is asked for, letting each
// through; the test's cleanup removes the rule.
func countPuts(t *testing.T, r *memory.Wrapper) *atomic.Int64 {
	var n atomic.Int64
	// When answers false, so the rule never fires: it only sees the call.
	t.Cleanup(r.Inject(memory.Rule{Op: "put", When: func(memory.Match) bool {
		n.Add(1)
		return false
	}}, memory.Fail(errPutsDown)))
	return &n
}

// removalRuns is how many removal runs the engine has counted, whatever their
// result.
func removalRuns(f *enginetest.Fixture) int64 {
	var n int64
	for _, runs := range f.E.Stats().RemovalRuns {
		n += runs
	}

	return n
}

// stuckWrite writes the small file id of share s that stuckTruncate truncates.
func stuckWrite(t *testing.T, f *enginetest.Fixture, s entity.ShareID, id entity.FileID) {
	t.Helper()
	if _, err := f.E.Write(bounded(t), s, id, 0, pattern(healthFile, 60), engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatalf("write %v: %v", id, err)
	}
}

// stuckTruncate truncates file id of share s to zero, posting one removal.
func stuckTruncate(t *testing.T, f *enginetest.Fixture, s entity.ShareID, id entity.FileID) {
	t.Helper()
	if err := f.E.Truncate(bounded(t), s, id, 0); err != nil {
		t.Fatalf("truncate %v: %v", id, err)
	}
}

// shardWork is the removal source's figures for shard.
func shardWork(f *enginetest.Fixture, shard entity.ShardID) workqueue.Stats {
	return f.E.Stats().Journals[f.Dir].Work[removalSource][shard]
}

// healthConds is every condition Stats raises: the node's, the fixture's
// device's and every share's.
func healthConds(f *enginetest.Fixture) []engine.Condition {
	st := f.E.Stats()
	out := append(st.Node.Conditions, st.Journals[f.Dir].Conditions...)
	for _, s := range st.Shares {
		out = append(out, s.Conditions...)
	}
	return out
}

// healthNamed reports whether Stats raises the condition name, in any scope,
// with every one of words in its subject or its detail.
func healthNamed(f *enginetest.Fixture, name string, words ...string) bool {
	for _, c := range healthConds(f) {
		if c.Name != name {
			continue
		}
		text := c.Subject.ID + " " + c.Subject.Name + " " + c.Detail
		all := true
		for _, w := range words {
			all = all && strings.Contains(text, w)
		}
		if all {
			return true
		}
	}
	return false
}

// healthNamedNumber is healthNamed naming n, in decimal or in 0x hex, among
// the words.
func healthNamedNumber(f *enginetest.Fixture, name string, n uint64, words ...string) bool {
	return healthNamed(f, name, append(words, fmt.Sprint(n))...) ||
		healthNamed(f, name, append(words, fmt.Sprintf("%#x", n))...)
}

// stalledBy reports whether share s raises offload_stalled with a cause that
// is cause.
func stalledBy(f *enginetest.Fixture, s entity.ShareID, cause error) bool {
	for _, c := range f.E.Stats().Shares[s].Conditions {
		if c.Name == "offload_stalled" && errors.Is(c.Cause, cause) {
			return true
		}
	}
	return false
}

// names is the names of conds, for a failure message.
func names(conds []engine.Condition) []string {
	out := make([]string, len(conds))
	for i, c := range conds {
		out[i] = c.Name
	}
	return out
}

// healthSettle moves the clock an existence age at a time until the store has
// committed file h's size and the engine has seen that commit: the clock moved
// under it, so until then the node may read as fenced and refuse a write.
func healthSettle(t *testing.T, f *enginetest.Fixture, h entity.Handle) {
	t.Helper()
	settled(t, "the existence commit", func() bool {
		f.Clock.Advance(enginetest.Settings.ExistenceAge)
		return f.Committed(h).Size == healthFile && !healthNamed(f, "node_fenced")
	})
}

// healthUnfinished is the removals of share s, on its shard, not yet pruned.
func healthUnfinished(t *testing.T, f *enginetest.Fixture, s engine.Share) []metadata.UnfinishedRemoval {
	t.Helper()
	var out []metadata.UnfinishedRemoval
	for u, err := range f.FS.Store.Content().UnfinishedRemovals(
		t.Context(),
		s.ID,
		uint64(s.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatalf("UnfinishedRemovals: %v", err)
		}
		out = append(out, u)
	}
	return out
}

// healthPending reports whether file id of the fixture's share has a removal
// not yet pruned.
func healthPending(t *testing.T, f *enginetest.Fixture, id entity.FileID) bool {
	t.Helper()
	for _, u := range healthUnfinished(t, f, f.Share) {
		if u.File == id {
			return true
		}
	}
	return false
}
