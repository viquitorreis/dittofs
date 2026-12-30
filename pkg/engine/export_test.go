package engine

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine/offload"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/syncer"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// SetFlowForTest opens carved reads of share s on flow f, as offload's attach
// will once it opens the share's flow. It sets the binding in place, so call
// it after the share's last Bind and before its reads: a rebind drops it.
func (e *Engine) SetFlowForTest(s entity.ShareID, f syncer.Flow) {
	e.table()[s].flow = f
}

// RetryWaitsForTest reports whether a retried open waits to attach share s:
// a Bind answered ErrDelay while its device's open is retried.
func (e *Engine) RetryWaitsForTest(s entity.ShareID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.retrying.latest[s]
	return ok
}

// InWorkQueueForTest reports whether share s is bound, not removed, and in
// every source of its journal's work queue, so a Bind of it makes no add.
func (e *Engine) InWorkQueueForTest(s entity.ShareID) bool {
	b := e.table()[s]
	return b != nil && !b.removed && !b.gc.queue.lacks(b)
}

// ReadStateFilesForTest is how many files the read table remembers.
func (e *Engine) ReadStateFilesForTest() int {
	n := 0
	for i := range e.spec.reads.shards {
		sh := &e.spec.reads.shards[i]
		sh.mu.Lock()
		n += len(sh.m)
		sh.mu.Unlock()
	}
	return n
}

// SpeculationIdleForTest reports whether share s has no read-ahead hint
// queued and no consumer running, and the engine no fill in flight.
func (e *Engine) SpeculationIdleForTest(s entity.ShareID) bool {
	b := e.table()[s]
	b.hints.mu.Lock()
	defer b.hints.mu.Unlock()
	return len(b.hints.q) == 0 && b.hints.running == 0 && e.FillingIdleForTest()
}

// FillingIdleForTest reports whether no fill and no read-ahead consumer runs
// in the engine.
func (e *Engine) FillingIdleForTest() bool { return e.filling.st.Load()&^shutBit == 0 }

// ReadWindowForTest is file f's read-ahead window in blocks, and whether the
// read table remembers f.
func (e *Engine) ReadWindowForTest(f entity.FileID) (int64, bool) {
	sh := e.spec.reads.shard(f)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	el, ok := sh.m[f]
	if !ok {
		return 0, false
	}
	return el.Value.(*readState).window, true
}

// SpeculationWaitingForTest is how many of share s's read-ahead consumers
// wait for room in its speculation budget.
func (e *Engine) SpeculationWaitingForTest(s entity.ShareID) int {
	return int(e.table()[s].spec.waiting.Load())
}

// QueuedHintsForTest is how many read-ahead hints share s has queued.
func (e *Engine) QueuedHintsForTest(s entity.ShareID) int {
	b := e.table()[s]
	b.hints.mu.Lock()
	defer b.hints.mu.Unlock()
	return len(b.hints.q)
}

// ReadaheadBlock is the block the read-ahead window counts in.
const ReadaheadBlock = readaheadBlock

// CopyBuf is the window a clone resolves and copies its source in.
const CopyBuf = copyBuf

// HintConsumers is the most read-ahead consumers one share runs at once.
const HintConsumers = hintConsumers

// Quarter is how much of its block a read may miss, 1/Quarter of it, and
// still ask for only its chunks.
const Quarter = quarter

// FillBoundBytes is the bytes of fills a share holds in flight.
const FillBoundBytes = fillBoundBytes

// DefaultVersionBlock is the version block of an engine whose Deps leave it
// zero.
const DefaultVersionBlock = defaultVersionBlock

// UnreadableRetry is the interval of the retry of a file a start skipped.
const UnreadableRetry = unreadableRetry

// MaxHeldConditions is how many held files of one share file_replay_held lists.
const MaxHeldConditions = maxHeldConditions

// ErrNotStarted is the answer of a Bind while no journal is open.
var ErrNotStarted = errNotStarted

// The errors start answers and refuses shares with, for a test to match.
var (
	ErrUnbuilt          = errUnbuilt
	ErrSourceNotServed  = errSourceNotServed
	ErrUndecodableClone = errUndecodableClone
	ErrStarted          = errStarted
	ErrJournalLost      = errJournalLost
	ErrNotRecorded      = errNotRecorded
	ErrUnidentified     = errUnidentified
	ErrNotRaised        = errNotRaised
	ErrReconcileOwed    = errReconcileOwed
)

// AppliedSettings is the settings the engine holds: what the last Apply it
// took stored.
func (e *Engine) AppliedSettings() Settings {
	return *e.settings.Load()
}

// SetJournalsForTest sets the journals the engine has open, the i-th on the
// i-th device Deps names, each with the limit last passed read from the
// journal itself.
func (e *Engine) SetJournalsForTest(js ...Journal) {
	vls := make([]*versionLimit, 0, len(js))

	for i, j := range js {
		vl := newVersionLimit(j, marks{dir: e.d.Devices[i]})
		vl.last.Store(j.Stats().VersionLimit.Counter)
		vls = append(vls, vl)
	}

	e.mu.Lock()
	e.journals = vls
	e.mu.Unlock()
}

// TrackRaisesForTest counts the version limit raise goroutines alive and
// keeps the clock channels they wait on to retry, for WaitRaises, and counts
// every one started, for RaisesStarted. Call it before Start or Bind.
func (e *Engine) TrackRaisesForTest() {
	e.raising.count = &atomic.Int32{}
	e.raising.started = &atomic.Int64{}
	e.raising.timers = &sync.Map{}
}

// RaisesStarted is how many raise goroutines started since
// TrackRaisesForTest.
func (e *Engine) RaisesStarted() int64 {
	return e.raising.started.Load()
}

// WaitRaises returns once every version limit raise has ended or waits on
// the test clock to retry, so a test reads what the raises did. It fails the
// test when a raise does neither within 5 s, which only wrong code reaches.
// A raise counts as waiting while the clock channel it waits on is still
// open: one the clock has closed but whose raise has not run yet is not, so a
// test that advances the clock then waits for the retry. Other waits on the
// clock, as the group commit's, are not counted.
func (e *Engine) WaitRaises(t testing.TB) {
	t.Helper()

	count, timers := e.raising.count, e.raising.timers

	if count == nil {
		t.Fatal("WaitRaises: TrackRaisesForTest was not called")
	}

	// Correct raises settle at once; the deadline is met only by a raise
	// stuck on something other than the clock.
	deadline := time.Now().Add(5 * time.Second)

	for {
		n := count.Load()

		if n == 0 || int(n) <= openTimers(timers) {
			return
		}

		if time.Now().After(deadline) {
			t.Fatal("WaitRaises: a raise neither ended nor waits to retry")
		}

		runtime.Gosched()
	}
}

// RaisesWaiting is how many version limit raises wait on the test clock to
// retry, as WaitRaises tells it. TrackRaisesForTest is called first.
func (e *Engine) RaisesWaiting() int {
	return openTimers(e.raising.timers)
}

// MarkRaisedForTest records shard as raised by this process, as Start does.
func (e *Engine) MarkRaisedForTest(shard entity.ShardID) {
	e.mu.Lock()
	e.raised[shard] = struct{}{}
	e.mu.Unlock()
}

// RaisedForTest reports whether shard is recorded as raised by this process.
func (e *Engine) RaisedForTest(shard entity.ShardID) bool {
	e.mu.Lock()

	defer e.mu.Unlock()

	_, ok := e.raised[shard]

	return ok
}

// IncarnationForTest is the incarnation on share s's binding, zero when it
// has no binding.
func (e *Engine) IncarnationForTest(s entity.ShareID) uint64 {
	b := e.table()[s]

	if b == nil {
		return 0
	}

	return b.incarnation
}

// TableForTest is the share table's pointer, compared for identity.
func (e *Engine) TableForTest() any {
	return e.shares.Load()
}

// StateOf is share s's binding state, zero when it has no binding.
func (e *Engine) StateOf(s entity.ShareID) ShareState {
	b := e.table()[s]

	if b == nil {
		return 0
	}

	return ShareState(b.state.Load())
}

// SettingsOf is share s's settings in force, false when it has no binding.
func (e *Engine) SettingsOf(s entity.ShareID) (ShareSettings, bool) {
	b := e.table()[s]

	if b == nil || b.removed || b.settings.Load() == nil {
		return ShareSettings{}, false
	}

	return *b.settings.Load(), true
}

// LifecycleFree reports whether the lifecycle mutex is free now.
func (e *Engine) LifecycleFree() bool {
	if !e.mu.TryLock() {
		return false
	}

	e.mu.Unlock()

	return true
}

// HoldLifecycle takes the lifecycle mutex and returns the function that
// releases it.
func (e *Engine) HoldLifecycle() (release func()) {
	e.mu.Lock()

	return e.mu.Unlock
}

// BindingOf reports whether share s is bound, through the content path's
// own lookup.
func (e *Engine) BindingOf(s entity.ShareID) error {
	_, err := e.bindingOf(s)
	return err
}

// FileEntries is the count of files holding an entry.
func (e *Engine) FileEntries() int {
	n := 0
	for i := range e.files.shards {
		sh := &e.files.shards[i]
		sh.mu.Lock()
		n += len(sh.m)
		sh.mu.Unlock()
	}
	return n
}

// HasEntry reports whether f has an entry, through entryOf.
func (e *Engine) HasEntry(f entity.FileID) bool { return e.files.entryOf(f) != nil }

// SameShard reports whether a and b share a shard of the entry map.
func (e *Engine) SameShard(a, b entity.FileID) bool { return e.files.shardOf(a) == e.files.shardOf(b) }

// HoldEntry takes f's entry lock, inserting the entry, and returns the
// function that releases it, as a call adding to it would.
func (e *Engine) HoldEntry(f entity.FileID) func() {
	fe := e.files.lockFor(f)
	return func() { e.files.unlock(f, fe) }
}

// AddPending adds a pending write of [off, off+n) to f's entry, and returns
// the function that drops it again, as a commit would, bumping the removal
// counter.
func (e *Engine) AddPending(f entity.FileID, off, n int64) (drop func()) {
	fe := e.files.lockFor(f)
	fe.ops = append(fe.ops, pendingOp{kind: opWrite})
	fe.ops[len(fe.ops)-1].extent.Off, fe.ops[len(fe.ops)-1].extent.Len = off, n
	e.files.unlock(f, fe)
	return func() {
		fe := e.files.lockOf(f)
		if fe == nil {
			return
		}
		if len(fe.ops) > 0 {
			fe.ops = fe.ops[1:]
			e.files.removals.Add(1)
		}
		e.files.unlock(f, fe)
	}
}

// FileStateWaiting is the callers waiting for an entry lock now.
func (e *Engine) FileStateWaiting() int64 { return e.files.waits.waiting.Load() }

// PendingOpType is the pending operation's type, for a check of its fields.
type PendingOpType = pendingOp

// SetPrimary sets share s's verifier inputs from its shard's primary, as
// Bind will from the start transaction, copying the share table as a
// binding's change does.
func (e *Engine) SetPrimary(s entity.ShareID, node entity.NodeID, nodeEpoch, incarnation uint64) {
	t := bindings{}
	for k, v := range *e.shares.Load() {
		t[k] = v
	}
	old := t[s]
	b := &binding{
		share:       old.share,
		j:           old.j,
		vl:          old.vl,
		h:           old.h,
		incarnation: incarnation,
		primary:     primary{node, nodeEpoch},
		gc:          old.gc,
		dev:         old.dev,
	}
	b.state.Store(old.state.Load())
	b.settings.Store(old.settings.Load())
	t[s] = b
	e.shares.Store(&t)
}

// NewInstance draws the process instance again, as a new process would.
func (e *Engine) NewInstance() { e.instance = instanceID() }

// PendingView is one pending operation as a test reads it.
type PendingView struct {
	Version   journal.Version
	Off, Len  int64
	At        time.Time
	SetsMtime bool
	HasDone   bool
}

// Pending is f's pending operations, in the entry's order.
func (e *Engine) Pending(f entity.FileID) []PendingView {
	fe := e.files.lockOf(f)
	if fe == nil {
		return nil
	}
	defer e.files.unlock(f, fe)
	var out []PendingView
	for _, op := range fe.ops {
		out = append(out, PendingView{op.version, op.extent.Off, op.extent.Len, op.at, op.setsMtime, op.done != nil})
	}
	return out
}

// AddOp adds a pending deallocate of [off, off+n), or with truncate a pending
// truncate to off, to f's entry at version v, as those calls will once built.
func (e *Engine) AddOp(f entity.FileID, v uint64, truncate bool, off, n int64) {
	op := pendingOp{version: journal.Version{Counter: v}, kind: opDeallocate, extent: journal.Extent{Off: off, Len: n}}
	if truncate {
		op.kind, op.extent.Len = opTruncate, 0
	}
	fe := e.files.lockFor(f)
	fe.insert(op)
	e.files.unlock(f, fe)
}

// AddWriteOp adds a pending write of [off, off+n) to f's entry at version v.
func (e *Engine) AddWriteOp(f entity.FileID, v uint64, off, n int64) {
	fe := e.files.lockFor(f)
	fe.insert(pendingOp{version: journal.Version{Counter: v}, kind: opWrite, extent: journal.Extent{Off: off, Len: n}})
	e.files.unlock(f, fe)
}

// ClearOps drops f's pending operations, as a commit of their existence does.
func (e *Engine) ClearOps(f entity.FileID) {
	fe := e.files.lockFor(f)
	fe.ops = nil
	e.files.removals.Add(1)
	e.files.unlock(f, fe)
}

// CommitThrough is commitThrough on share s's file f, through version v.
func (e *Engine) CommitThrough(ctx context.Context, s entity.ShareID, f entity.FileID, v journal.Version) error {
	b, err := e.bindingOf(s)
	if err != nil {
		return err
	}
	return e.commitThrough(ctx, b, f, v)
}

// WaitBatch is waitBatch on f.
func (e *Engine) WaitBatch(ctx context.Context, f entity.FileID) error { return e.waitBatch(ctx, f) }

// OnLookup runs f in lockFor between its lookup and its lock.
func (e *Engine) OnLookup(f func()) { e.files.afterLookup = f }

// OnTake runs f after each batch's take, before its capture.
func (e *Engine) OnTake(f func()) { e.hooks.taken.Store(&f) }

// OnLoop runs f in each pass of a group commit's loop, before its take.
func (e *Engine) OnLoop(f func()) { e.beforeTake.Store(&f) }

// DueNow reports whether f is on journal j's due set, asked for now.
func (e *Engine) DueNow(j Journal, f entity.FileID) bool {
	g := e.groupCommitFor(j, marks{})
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.due[f] != nil && g.due[f].now
}

// GroupCommitWaits reports whether journal j's group commit waits with its
// timer set and has looked at every write noted before this call.
func (e *Engine) GroupCommitWaits(j Journal) bool {
	g := e.groupCommitFor(j, marks{})
	if g.idleOrPark() != nil {
		return false
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	return g.parkTimer != nil
}

// Due reports whether f is on journal j's due set.
func (e *Engine) Due(j Journal, f entity.FileID) bool {
	g := e.groupCommitFor(j, marks{})
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.due[f] != nil
}

// LostWhole is lostWhole on journal j.
func (e *Engine) LostWhole(j Journal) { e.lostWhole(j) }

// OnDrain runs f in each drain that read new losses, before it marks writes.
func (e *Engine) OnDrain(f func()) { e.hooks.drained.Store(&f) }

// SyncFile syncs file f of share s through the engine's one sync function.
func (e *Engine) SyncFile(ctx context.Context, s entity.ShareID, f entity.FileID) error {
	b, err := e.bindingOf(s)
	if err != nil {
		return err
	}
	return e.sync(ctx, b, fileID(f))
}

// Failing reports whether existence_commit_failing names f on journal j.
func (e *Engine) Failing(j Journal, f entity.FileID) bool {
	g := e.groupCommitFor(j, marks{})
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failing[f] != nil && g.failing[f].raised
}

// SetConflictBound sets how long one store call the engine retries may run.
func (e *Engine) SetConflictBound(d time.Duration) { e.conflictBound.Store(int64(d)) }

// RetryingOwner reports whether ctx carries the retrying-owner mark.
func RetryingOwner(ctx context.Context) bool { return ownerOf(ctx) != nil }

// ErrStopped is what a test's SetAfterRegister hook returns to stop a clone
// once registered: a test of admission alone.
var ErrStopped = errors.New("engine test: the clone stopped once registered")

// SetAfterRegister makes h run once each clone's registrations are
// installed, before it enters its shares' gates. An error from h stops the
// clone there, its registrations undone, and the clone answers it; nil lets
// it run on. A nil h removes the hook.
func (e *Engine) SetAfterRegister(h func() error) { e.afterRegister = h }

// SetAwaiting makes h run in each AwaitClones once it has read the clones it
// waits for, before it waits. A nil h removes the hook.
func (e *Engine) SetAwaiting(h func()) { e.awaiting = h }

// SetCloneMarkerHook makes h run for each clone marker start step 3 finds,
// standing in for the clone's rebuild.
func (e *Engine) SetCloneMarkerHook(h cloneMarkerFunc) {
	e.cloneMarker = h
}

// SetCloneRemovalHook makes h run for each clone removal start step 4 finds,
// standing in for the clone's rebuild.
func (e *Engine) SetCloneRemovalHook(h cloneRemovalFunc) {
	e.cloneRemoval = h
}

// LoopSteps is the count of obligations the runs of the share's journal's
// removal source ran and of the runs that worked on a file's removals.
func (e *Engine) LoopSteps(s entity.ShareID) int64 {
	b, err := e.bindingOf(s)
	if err != nil {
		return 0
	}

	q := b.gc.queue
	if q == nil {
		return 0
	}

	n := q.removals.steps.Load()
	q.removalsQuiet()

	return n
}

// LoopParked reports whether the share's journal's removal source has nothing
// running or due, so one Advance past a backoff runs the first due.
func (e *Engine) LoopParked(s entity.ShareID) bool {
	b, err := e.bindingOf(s)
	if err != nil {
		return false
	}

	return b.gc.queue.removalsQuiet()
}

// KeptOfClone is how many extents the clone running into dst keeps as copied,
// for a caller on the goroutine that copies it.
func (e *Engine) KeptOfClone(dst entity.FileID) int {
	fe := e.files.lockOf(dst)
	defer e.files.unlock(dst, fe)

	return len(fe.running().kept)
}

// Registrations is the count of f's source and destination registrations.
func (e *Engine) Registrations(f entity.FileID) (src, dst int) {
	fe := e.files.lockOf(f)
	if fe == nil {
		return 0, 0
	}
	defer e.files.unlock(f, fe)
	for _, r := range fe.regs {
		if r.dst {
			dst++
		} else {
			src++
		}
	}
	return src, dst
}

// PendingWrites is the count of f's pending writes overlapping [off, end).
func (e *Engine) PendingWrites(f entity.FileID, off, end int64) int {
	fe := e.files.lockOf(f)
	if fe == nil {
		return 0
	}
	defer e.files.unlock(f, fe)
	n := 0
	for _, op := range fe.ops {
		if op.kind == opWrite && op.extent.Off < end && off < op.extent.Off+op.extent.Len {
			n++
		}
	}
	return n
}

// Writing is the count of writes admitted to file f and not yet in its entry.
func (e *Engine) Writing(f entity.FileID) int {
	fe := e.files.lockOf(f)
	if fe == nil {
		return 0
	}

	defer e.files.unlock(f, fe)

	return len(fe.writing)
}

// JoinRaisesForTest returns once every raise of the version limit has ended, as
// Close will: the group Add happens before a raise starts. A test calls it
// only while nothing can issue a version, since an Add with the counter at
// zero must not race this Wait.
func (e *Engine) JoinRaisesForTest() {
	e.raising.wg.Wait()
}

// AwaitSharePassesForTest returns once every share pass has ended. A test
// calls it only while no refusal can start one, since an Add with the counter
// at zero must not race this Wait.
func (e *Engine) AwaitSharePassesForTest() {
	e.passing.wg.Wait()
}

// VersionLimitWatch is the channel a call refused by share s's journal waits
// on for the raise: it closes when a raise changes the limit or the journal
// refuses one.
func (e *Engine) VersionLimitWatch(s entity.ShareID) <-chan struct{} {
	return e.table()[s].vl.watch()
}

// OnRefused sets f to run when a refused call is about to wait for the raise.
func (e *Engine) OnRefused(f func()) {
	e.seams.refused.Store(&f)
}

// TrackSharePassesForTest counts every share pass started from now on, for
// SharePassesStarted. Call it before any refusal of a share's own limit.
func (e *Engine) TrackSharePassesForTest() {
	e.passing.started = &atomic.Int64{}
}

// SharePassesStarted is how many share passes started since
// TrackSharePassesForTest, the refusals that joined one not counted.
func (e *Engine) SharePassesStarted() int64 {
	return e.passing.started.Load()
}

// OnSharePass sets f to run when a share pass has started and before its
// sync begins: a refusal that arrives while f blocks joins the pass.
func (e *Engine) OnSharePass(f func()) {
	e.seams.passing.Store(&f)
}

// NotifyVersionLimitForTest wakes the calls waiting for share s's journal's
// raise, as a raise that changed the limit would.
func (e *Engine) NotifyVersionLimitForTest(s entity.ShareID) {
	e.table()[s].vl.notify()
}

// GuardHeld reports whether a removal holds f's guard.
func (e *Engine) GuardHeld(f entity.FileID) bool {
	fe := e.files.entryOf(f)
	return fe != nil && fe.guarded.Load()
}

// OffloadPass is an offload pass over share s's files, at limit, as the
// engine hands one to offload.Run: its Offers the share's handle, its Store
// the engine's content view, its Capture and Guard the engine's own, and its files
// each as old as the zero time, so every tail is cut. Register, Removed, the
// carver, its settings and the block target are the caller's.
//
// ponytail: the engine's half of a pass is built here, in test code, until
// the offload source builds it; move it into the engine then, and point this
// at it, so the tests exercise the production seam.
func (e *Engine) OffloadPass(s entity.ShareID, files []entity.FileID, limit int64) (offload.Deps, offload.Pass, error) {
	b, err := e.boundOf(s)
	if err != nil {
		return offload.Deps{}, offload.Pass{}, err
	}
	pf := make([]offload.File, len(files))
	for i, f := range files {
		pf[i] = offload.File{ID: f}
	}
	return offload.Deps{Offers: b.h, Store: e.d.Content, Clock: e.d.Clock, Tracer: e.d.Tracer}, offload.Pass{
		Share:     s,
		Files:     pf,
		Limit:     limit,
		Namespace: b.share.Namespace,
		MaxAge:    b.settings.Load().MaxAge,
		Stats:     offload.NewStats(),
		Failures:  offload.NewFailures(),
		Capture: func(ctx context.Context, files []entity.FileID) ([]journal.Capture, func(), error) {
			return e.offerCapture(ctx, b, files)
		},
		Guard: func(ctx context.Context, files []entity.FileID) (func(), error) {
			if err := e.fenceGate(b); err != nil {
				return nil, err
			}
			return e.offerGuard(ctx, files)
		},
	}, nil
}

// OfferGuard takes files' guards as an offload pass's capture does.
func (e *Engine) OfferGuard(ctx context.Context, files ...entity.FileID) (unlock func(), err error) {
	return e.offerGuard(ctx, identityOrder(files))
}

// HoldUnapplied holds share s's file f out of service, as a start that
// skipped its step 3 does, with no retry of it.
func (e *Engine) HoldUnapplied(s entity.ShareID, f entity.FileID) {
	e.unapplied.mu.Lock()
	// No retry goroutine: the test drives no re-run, and none starts for
	// this engine's later holds either.
	e.unapplied.running = true
	e.unapplied.mu.Unlock()
	e.holdUnapplied([]unappliedFile{{key: unappliedKey{share: s, file: f}}})
}

// GuardTaken reports whether f's guard is held, by a removal or a pass.
func (e *Engine) GuardTaken(f entity.FileID) bool {
	fe := e.files.lockOf(f)
	if fe == nil {
		return false
	}
	defer e.files.unlock(f, fe)
	return fe.guardDone != nil
}

// removalsQuiet reports whether the removal source runs nothing and has
// nothing due. As idleOrNext, it wakes the dispatcher for what is due.
func (q *journalQueue) removalsQuiet() bool {
	if q == nil {
		return true
	}

	for _, st := range q.sched.Stats(q.sources[removalWork].id) {
		if st.Pending > 0 || st.Runs > 0 {
			if q.removals.steps.Load() > 0 {
				q.sched.Start()
			}

			return false
		}
	}

	return true
}

// listed is the count of obligations listed and of files with removals listed,
// and whether f has any that is removal_stalled.
func (q *journalQueue) listed(f entity.FileID) (n int, stalled bool) {
	if q == nil {
		return 0, false
	}

	q.removals.mu.Lock()
	defer q.removals.mu.Unlock()

	for _, list := range q.removals.lists {
		n += len(list.obligations)

		if len(list.removals) > 0 {
			n++
		}

		if list.f != f {
			continue
		}

		stalled = list.stalled || slices.ContainsFunc(list.obligations, func(o *obligation) bool {
			return o.stalled
		})
	}

	return n, stalled
}

// RemovalStalled reports whether f has removal work that is removal_stalled.
func (e *Engine) RemovalStalled(f entity.FileID) bool {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	for _, g := range e.gcs {
		if _, stalled := g.queue.listed(f); stalled {
			return true
		}
	}

	return false
}

// RemovalsPending is the obligations listed and the files with removals
// listed: unlike engine_removals_pending, it counts a file once.
func (e *Engine) RemovalsPending() int {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	n := 0

	for _, g := range e.gcs {
		k, _ := g.queue.listed(entity.FileID{})
		n += k
	}

	return n
}

// WakeQueues has every journal's work queue look at the clock, once it has run
// its first removal: a test's scheduler timers stand still (see apartClock).
// It answers whether no removal of any of them runs or is due.
func (e *Engine) WakeQueues() (quiet bool) {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	quiet = true

	for _, g := range e.gcs {
		quiet = g.queue.removalsQuiet() && quiet
	}

	return quiet
}

// StopRemovalWork ends every journal's work queue and removal work, as Close
// does before its last group commit, and leaves the group commits running.
func (e *Engine) StopRemovalWork() {
	e.gcMu.Lock()
	gs := slices.Collect(maps.Values(e.gcs))
	e.gcMu.Unlock()

	for _, g := range gs {
		g.queue.stop(nil)
	}
}

// StageGrow stages on f, at the journal's next version, a grow to size,
// which the store refuses as a truncate down when size is below the file's
// committed size: a pending operation the store will not commit.
func (e *Engine) StageGrow(s entity.ShareID, f entity.FileID, size int64) error {
	b, err := e.bindingOf(s)
	if err != nil {
		return err
	}
	v, err := b.j.Draw()
	if err != nil {
		return err
	}
	fe := e.files.lockFor(f)
	defer e.files.unlock(f, fe)
	fe.insert(pendingOp{version: v, kind: opTruncate, extent: journal.Extent{Off: size}, grow: true})
	return nil
}

// The calls below are what Close and Drop will run once built; until then
// only tests call them, so they live here rather than in the engine.

// HoldRemovalLoop builds j's group commit and work scheduler as the first Start
// would, and runs the group commit but not the scheduler, so what Start posts
// stays there, counted by RemovalsPending. The function returned starts it,
// once.
//
// It copies how groupCommitFor assembles a group commit, so the two must
// change together: a field groupCommitFor sets that this does not leaves the
// held one different from the one Start builds.
func (e *Engine) HoldRemovalLoop(j Journal) (run func()) {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	g := &groupCommit{
		e:        e,
		j:        j,
		due:      map[entity.FileID]*dueFile{},
		returned: make(chan struct{}),
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	g.ctx, g.cancel = context.WithCancel(withRetryingOwner(context.Background()))
	g.queue = newJournalQueue(e, "held")
	g.queue.claimed = true // Start leaves the scheduler to run

	if e.gcs == nil {
		e.gcs = map[Journal]*groupCommit{}
	}

	e.gcs[j] = g

	go g.run()

	var once sync.Once

	return func() {
		once.Do(func() {
			g.queue.sched.Start()
		})
	}
}

// HoldAgeTick stands an age tick not yet returned in j's queue, so Close waits
// for it, its closed state set and the retry of refused journals not yet
// cancelled. The function returned ends the tick, once.
func (e *Engine) HoldAgeTick(j Journal) (end func()) {
	q := e.queueOf(j)
	ticking := make(chan struct{})

	q.mu.Lock()
	q.ticking = ticking
	q.mu.Unlock()

	return sync.OnceFunc(func() {
		close(ticking)
	})
}

// LifecycleMutexFree reports whether the lifecycle mutex is free now, for a
// test that holds a call in I/O and asserts the mutex is not held across it.
func (e *Engine) LifecycleMutexFree() bool {
	if !e.mu.TryLock() {
		return false
	}

	e.mu.Unlock()

	return true
}

// CloseGroupCommits stops every journal's group commit and its work queue
// and joins their goroutines, without the rest of Close: a batch in flight
// has its context cancelled, and no batch starts after it. As in Close, the
// goroutines of the clones end between the two: one whose caller left still
// uses its journal's queue.
func (e *Engine) CloseGroupCommits() {
	e.gcMu.Lock()
	e.gcsClosed = true
	gs := slices.Collect(maps.Values(e.gcs))
	e.gcMu.Unlock()

	for _, g := range gs {
		g.queue.stop(nil)
	}

	e.cloning.shut()
	_ = e.cloning.wait(context.Background(), nil)

	for _, g := range gs {
		g.queue.joinTick(nil)
		g.halt(nil)

		// A stopped group commit has no scheduler to add a share to.
		e.gcMu.Lock()
		g.queue = nil
		e.gcMu.Unlock()
	}
}

// TenantOf is shard s as its journal's scheduler knows it.
func TenantOf(s entity.ShardID) workqueue.TenantID {
	return tenantOf(s)
}

// ShardOf is the shard TenantOf made t from.
func ShardOf(t workqueue.TenantID) entity.ShardID {
	return shardOf(t)
}

// KindOffload is the kind of an offload's key.
const KindOffload = kindOffload

// WorkKey is the key of one file's work of one kind.
func WorkKey(shard entity.ShardID, kind uint8, file [16]byte) workqueue.Key {
	return workKey(shard, kind, file)
}

// OnQueueEvent sets f to be asked, once per event of a work queue, whether to
// lose that event: "dirty", "age_tick" or a removal's own "removal_pending",
// never one of a rescan or of a rebuild.
func (e *Engine) OnQueueEvent(f func(event string) bool) {
	e.seams.dropping.Store(&f)
}

// ForgetSettings takes e back to before its first Apply.
func (e *Engine) ForgetSettings() {
	e.settings.Store(nil)
}

// SetPressure turns pressure on or off in the work queue of every journal.
func (e *Engine) SetPressure(on bool) {
	e.gcMu.Lock()
	gcs := slices.Collect(maps.Values(e.gcs))
	e.gcMu.Unlock()

	for _, g := range gcs {
		g.queue.pressure(on)
	}
}

// OnWorkTenant sets f to run before each SetTenant of a work queue, with its
// ctx, its source's name and what it sends. It answers nothing.
func (e *Engine) OnWorkTenant(
	f func(ctx context.Context, source string, shard entity.ShardID, t workqueue.Tenant),
) {
	e.work.tenant.Store(&f)
}

// SetWorkTotals sizes the offload and removal sources' totals of the work
// queues built after it, before Start, so a test fills one with few files. A
// total of zero keeps the production one.
func (e *Engine) SetWorkTotals(offload, removal int) {
	e.workTotals[offloadWork] = offload
	e.workTotals[removalWork] = removal
}

// OnWorkRebuild sets f to run as the offload source begins a shard's Rebuild.
func (e *Engine) OnWorkRebuild(f func(shard entity.ShardID)) {
	e.work.rebuild.Store(&f)
}

// OnWorkRun sets f to run in each Run of a work queue, with its source's name
// and the items it was handed.
func (e *Engine) OnWorkRun(f func(ctx context.Context, source string, items []workqueue.Item)) {
	e.work.run.Store(&f)
}

// OnWorkDropped sets f to run once a Drop cancelled its share's work, before
// the share's handle is closed.
func (e *Engine) OnWorkDropped(f func(shard entity.ShardID)) {
	e.work.dropped.Store(&f)
}

// HoldGuard marks file f's entry guarded for good, as a removal whose phase 1
// the stop cut short leaves it. The file must hold a pending operation.
func (e *Engine) HoldGuard(f entity.FileID) {
	fe := e.files.lockFor(f)
	fe.guardDone = make(chan struct{})
	fe.guarded.Store(true)
	e.files.unlock(f, fe)
}

// OnRaiseExit sets a function called as each version limit raise goroutine
// ends, before Close sees the raise joined. Call it before Start or Bind.
func (e *Engine) OnRaiseExit(f func()) {
	e.raising.exited = f
}

// RaisesAlive is how many raise goroutines are alive since TrackRaisesForTest.
func (e *Engine) RaisesAlive() int32 {
	return e.raising.count.Load()
}

// CommitAll commits the pending existence of every file of journal j, as
// commitNow does for one, and as Close's last group commit will: it marks
// every due file due now and returns once the due set is empty and no batch
// is in flight, or at ctx's end.
func (e *Engine) CommitAll(ctx context.Context, j Journal) error {
	g := e.groupCommitFor(j, marks{})
	for {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return errClosed
		}
		files := slices.Collect(maps.Keys(g.due))
		done := len(files) == 0 && !g.inFlight
		returned := g.returned
		g.mu.Unlock()
		if done {
			return nil
		}
		// A file a removal's guard holds is committed by that removal's own
		// phase 1, and a batch would only skip it: wait for the guard rather
		// than ask for batch after batch.
		var guard <-chan struct{}
		asked := false
		for _, f := range files {
			if ch := e.guardOf(f); ch != nil {
				guard = ch
				continue
			}
			g.mu.Lock()
			if d := g.due[f]; d != nil {
				d.now, asked = true, true
			}
			g.mu.Unlock()
		}
		if asked {
			g.poke()
		}
		select {
		case <-returned:
		case <-guard:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// DropShare takes share s's files off the due set of journal j and ends
// its removal work, as Drop does, and returns once no batch is in flight there,
// so none of them is committed after.
func (e *Engine) DropShare(ctx context.Context, j Journal, s entity.ShareID) error {
	g := e.groupCommitFor(j, marks{})

	if b := e.table()[s]; b != nil {
		g.queue.drop(b)

		if err := g.queue.joinRemovals(ctx, b); err != nil {
			return err
		}

		g.queue.dropRemovals(b)
	}

	_, err := g.takeDue(ctx, s)

	return err
}

// EntryLocked reports whether f's entry lock is held: a probe that takes and
// gives back the lock when it is free.
func (e *Engine) EntryLocked(f entity.FileID) bool {
	fe := e.files.entryOf(f)
	if fe == nil || !fe.mu.TryLock() {
		return fe != nil
	}
	fe.mu.Unlock()
	return false
}

// openTimers is how many of the raises' clock channels the clock has not
// closed yet.
func openTimers(timers *sync.Map) int {
	n := 0

	timers.Range(func(_, v any) bool {
		select {
		case <-v.(<-chan struct{}):
		default:
			n++
		}

		return true
	})

	return n
}

// WithRetryingOwner is ctx with the retrying-owner mark, so a test calls the
// recorded store views as an owner that retries them does.
func WithRetryingOwner(ctx context.Context) context.Context { return withRetryingOwner(ctx) }

// StoreViews are the store views as the engine calls them, recorded by the
// self-fence.
func (e *Engine) StoreViews() (Existence, Content, Lifecycle) {
	return e.d.Existence, e.d.Content, e.d.Lifecycle
}

// CommitSplit is the group commit's split of one batch committing files of
// share s, with no operations, under a retrying owner of its own; it answers
// how many files the split failed.
func (e *Engine) CommitSplit(ctx context.Context, s entity.ShareID, files ...entity.FileID) int {
	pending := make([]metadata.PendingExistence, len(files))
	for i, f := range files {
		pending[i] = metadata.PendingExistence{Share: s, File: f}
	}
	failed := map[entity.FileID]error{}
	_, _ = e.commitSplit(withRetryingOwner(ctx), pending, nil, failed, map[entity.FileID]bool{})
	return len(failed)
}

// FenceBusy is the self-fence's count of write transactions outstanding and
// whether a retrying owner's latest attempt failed.
func (e *Engine) FenceBusy() (outstanding int64, failing bool) {
	return e.fence.outstanding.Load(), e.fence.failing.Load() > 0
}

// EnqueueHeld lists an obligation of share s, on a file of its own, that
// calls run, which the test holds, and then ends; end is called if the lists
// end first.
func (e *Engine) EnqueueHeld(s entity.ShareID, run func(ctx context.Context), end func()) error {
	b, err := e.bindingOf(s)
	if err != nil {
		return err
	}

	b.gc.queue.addObligation(&obligation{
		b:    b,
		f:    entity.NewFileID(),
		kind: entity.RemoveTruncate,
		run: func(ctx context.Context) answer {
			run(ctx)

			return itemDone
		},
		end: end,
	})

	return nil
}

// RemovalRuns is the runs a journal's removal source has at once.
const RemovalRuns = removalConcurrency

// StopBoundDefault is the stop bound of a Close whose context has no
// deadline.
const StopBoundDefault = stopDefault

// OnDraining sets the seam Close fires when its wait for the lifecycle calls
// in progress has to wait.
func (e *Engine) OnDraining(f func()) {
	e.seams.draining.Store(&f)
}

// OnJoining sets the seam Close fires each time a join has to wait, with
// what the join waits for.
func (e *Engine) OnJoining(f func(what string)) {
	e.seams.joining.Store(&f)
}

// Served reports whether share s has a binding in the share table.
func (e *Engine) Served(s entity.ShareID) bool {
	return e.table()[s] != nil
}

// EnterForTest registers one unit of work on share s's gate, as a content
// call does, and answers the function that withdraws it.
func (e *Engine) EnterForTest(s entity.ShareID) (leave func(), err error) {
	b, err := e.enter(s)
	if err != nil {
		return nil, err
	}

	return b.gate.leave, nil
}

// InFlightForTest is the count of units entered on share s's gate and not
// withdrawn.
func (e *Engine) InFlightForTest(s entity.ShareID) int64 {
	return e.table()[s].gate.st.Load() &^ shutBit
}

// LifecycleLockFree reports whether the lifecycle mutex is free now.
func (e *Engine) LifecycleLockFree() bool {
	if !e.mu.TryLock() {
		return false
	}

	e.mu.Unlock()

	return true
}

// EnqueueKind lists an obligation of kind for file f of share s, even when the
// share refuses calls, that calls run and then finishes, or, with retry, asks
// to run again; end is called if it is ended before it finished.
func (e *Engine) EnqueueKind(
	s entity.ShareID,
	f entity.FileID,
	kind entity.RemovalKind,
	retry bool,
	run func(ctx context.Context),
	end func(),
) {
	b := e.table()[s]

	b.gc.queue.addObligation(&obligation{
		b:    b,
		f:    f,
		kind: kind,
		run: func(ctx context.Context) answer {
			run(ctx)

			if retry {
				return itemRetry
			}

			return itemDone
		},
		end: end,
	})
}

// EnqueueAnswer queues an obligation of file f in share s's removal work; run
// says whether it is to be retried.
func (e *Engine) EnqueueAnswer(s entity.ShareID, f entity.FileID, run func() bool) {
	b := e.table()[s]

	b.gc.queue.addObligation(&obligation{
		b:    b,
		f:    f,
		kind: entity.RemoveTruncate,
		run: func(context.Context) answer {
			if run() {
				return itemRetry
			}

			return itemDone
		},
		end: func() {},
	})
}

// WakeRaiseForTest starts share s's journal's raise, or marks it to run once
// more, as a version drawn within the trigger does.
func (e *Engine) WakeRaiseForTest(s entity.ShareID) {
	e.wake(e.table()[s].vl)
}

// HoldRaiseLockForTest takes share s's journal's raise lock, so a raise waits
// for it, and answers the function that frees it.
func (e *Engine) HoldRaiseLockForTest(ctx context.Context, s entity.ShareID) (func(), error) {
	vl := e.table()[s].vl
	if err := vl.acquire(ctx); err != nil {
		return nil, err
	}

	return vl.release, nil
}

// SettledForTest reports whether the answer to a refusal by limit l, with left
// bytes to free and another pass running or not, is retry-later.
func SettledForTest(l journal.Limit, left int64, others bool) bool {
	return !settled(refusal{limit: l}, left, others).noSpace
}

// DeviceRoomBytes is the free space a full device must regain before
// journal_full clears.
const DeviceRoomBytes = deviceRoomBytes

// OnFullCheck runs f each time the group commit's loop has judged the room
// of a refusal that raised journal_full, under the lock that judge took, so
// f must not block on the engine.
func (e *Engine) OnFullCheck(f func()) { e.fullChecked.Store(&f) }

// OnFullJudging runs f in each judge of journal_full's room, after its
// reads and before its verdict, so a test can raise a refusal in between.
func (e *Engine) OnFullJudging(f func()) { e.fullJudging.Store(&f) }

// FullJudgedForTest reports whether the group commit's loop of share s's
// journal has judged the room of the latest refusal that raised
// journal_full, and so waits for the clock before judging it again.
func (e *Engine) FullJudgedForTest(s entity.ShareID) bool {
	c := &e.table()[s].gc.cap
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.full != nil && !c.checkAt.IsZero()
}

// RoomPendingForTest reports whether the latest refusal of share s's journal
// that raised journal_full waits for room, as one naming the device or the
// maximum does, for the group commit's loop to judge.
func (e *Engine) RoomPendingForTest(s entity.ShareID) bool {
	c := &e.table()[s].gc.cap
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.full != nil
}

// RaiseFullForTest runs the raise of journal_full for a refusal of share s's
// journal by its headroom, as a refused write does.
func (e *Engine) RaiseFullForTest(s entity.ShareID) {
	err := &journal.NoSpaceError{Limit: journal.LimitHeadroom}

	e.raiseFull(e.table()[s], refusal{limit: journal.LimitHeadroom}, err)
}

// NoteWritableForTest runs what a sync's drain on device dir does when its
// journal takes writes.
func (e *Engine) NoteWritableForTest(dir string) { e.noteReadOnly(dir, false, nil) }

// AcceptedWriteForTest runs what an accepted write of share s does to
// journal_full.
func (e *Engine) AcceptedWriteForTest(s entity.ShareID) {
	e.acceptedWrite(e.table()[s])
}

// HeadroomNamedForTest reports whether the latest journal_full refusal of
// share s's journal named the headroom, so the next accepted write clears it.
func (e *Engine) HeadroomNamedForTest(s entity.ShareID) bool {
	return e.table()[s].gc.cap.headroom.Load()
}

// SetDoneClones lowers how many done clones the node remembers, so a test
// evicts one without running doneClones clones.
func (e *Engine) SetDoneClones(n int) {
	e.doneMu.Lock()
	e.doneCap = n
	e.doneMu.Unlock()
}

// DoneIn is the count of done clones f's entry holds, 0 with no entry.
func (e *Engine) DoneIn(f entity.FileID) int {
	fe := e.files.lockOf(f)
	if fe == nil {
		return 0
	}
	defer e.files.unlock(f, fe)
	return len(fe.done)
}

// DoneClones is the count of done clones the node remembers.
func (e *Engine) DoneClones() int {
	e.doneMu.Lock()
	defer e.doneMu.Unlock()
	return e.done.Len()
}

// JournalReadErr is journalReadErr: how the engine answers an error the
// journal's read returned.
func (e *Engine) JournalReadErr(err error) error { return e.journalReadErr(e.d.Devices[0], err) }

// DefaultUploadWorkers is the pass bound, in block targets, an engine takes
// at New.
const DefaultUploadWorkers = defaultUploadWorkers

// UploadWorkers is the pass bound, in block targets, the engine hands
// offloadDue.
func (e *Engine) UploadWorkers() int { return e.uploadWorkers }

// StagedBytes is f's staged-bytes count: what Write staged since its last
// offloaded pass, zero when f has no entry.
func (e *Engine) StagedBytes(f entity.FileID) int64 { return e.files.stagedBytes(f) }

// PassDone zeroes f's staged-bytes count, as a pass's Done for f does.
func (e *Engine) PassDone(f entity.FileID) { e.files.offloaded(f) }

// ErrSalvageUnset is the refusal of an unset salvage.path.
var ErrSalvageUnset = errSalvageUnset

// SalvageRefused is why the last Start refused Deps.SalvagePath, nil when it
// took it.
func (e *Engine) SalvageRefused() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.salvageRefused
}

// SlotsInUse is the removals holding in-memory work, of every journal.
func (e *Engine) SlotsInUse() int {
	return e.WatchSlots()()
}

// HoldRemovalLists holds the lock of every journal's removal lists, and
// answers what lets go of it.
func (e *Engine) HoldRemovalLists() (release func()) {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	var held []*removalLists

	for _, g := range e.gcs {
		if g.queue != nil {
			g.queue.removals.mu.Lock()
			held = append(held, g.queue.removals)
		}
	}

	return func() {
		for _, l := range held {
			l.mu.Unlock()
		}
	}
}

// RemovalListsWaiting is the callers waiting for a removal lists' lock now.
func (e *Engine) RemovalListsWaiting() int64 {
	return e.queueWaits.waiting.Load()
}

// WatchSlots answers SlotsInUse over the journals of now, whose count can
// then be read once Close let go of them.
func (e *Engine) WatchSlots() func() int {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	var lists []*removalLists

	for _, g := range e.gcs {
		if g.queue != nil {
			lists = append(lists, g.queue.removals)
		}
	}

	return func() int {
		n := 0

		for _, l := range lists {
			l.mu.Lock()
			n += l.slots
			l.mu.Unlock()
		}

		return n
	}
}
