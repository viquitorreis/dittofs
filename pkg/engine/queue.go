package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// The sources of a journal's work scheduler, each the index of its row in
// journalQueue.sources: the offload of dirty files, and the removals.
const (
	offloadWork = iota
	removalWork
	workSources
)

// kindOffload is the key kind of an offload pass over one file (RFC 8 §6.1).
// Zero is no kind, so a key built without one is told apart.
const kindOffload uint8 = 1

// kindRemoval is the key kind of the removals of one file (RFC 8 §6.1).
const kindRemoval uint8 = 2

// The limits of a journal's sources (RFC 8 §6.1).
const (
	// queueTotal is the most entries each source holds in one journal's
	// scheduler, over every shard.
	queueTotal = 131072
	// sourceWeight is each source's weight against the other, and shareWeight
	// each share's against the others of a source.
	sourceWeight = 1
	shareWeight  = 1
	// offloadBatch and removalBatch are the most files one run takes.
	offloadBatch = 64
	removalBatch = 1
	// offloadConcurrency and removalConcurrency are the most runs of a source
	// at once.
	offloadConcurrency = 4
	removalConcurrency = 4
	// offloadRunTimeout and removalRunTimeout bound one run.
	offloadRunTimeout = 5 * time.Minute
	removalRunTimeout = time.Minute
)

// The retry bounds a share is added with before the first Apply, as the
// scheduler takes no tenant without them.
const (
	retryMinUnset         = time.Second
	retryMaxUnset         = time.Minute
	retryMaxPressureUnset = 5 * time.Second
)

// workHooks are a test's hooks on every journal's queue, unset in production.
type workHooks struct {
	// tenant runs before each SetTenant, with its ctx, its source's name and
	// what it sends, and answers nothing: the scheduler decides.
	tenant atomic.Pointer[func(context.Context, string, entity.ShardID, workqueue.Tenant)]
	// rebuild runs as the offload source begins the Rebuild of a shard.
	rebuild atomic.Pointer[func(shard entity.ShardID)]
	// run runs in each Run, with the items it was handed.
	run atomic.Pointer[func(ctx context.Context, source string, items []workqueue.Item)]
	// dropped runs once a Drop cancelled its share's work, before the share's
	// handle is closed.
	dropped atomic.Pointer[func(shard entity.ShardID)]
}

// workSource is one source of a journal's scheduler, as it was registered.
type workSource struct {
	name   string
	id     workqueue.SourceID
	limits workqueue.Limits
}

// journalQueue is one journal's work scheduler: its two sources, the shares
// whose shards are their tenants, and the loop the node's watchdog watches it
// by. A nil one, that of a group commit asked for after the stop, takes no
// share.
type journalQueue struct {
	e       *Engine
	sched   *workqueue.Scheduler
	loop    Loop
	sources [workSources]workSource
	dirtied atomic.Int64 // the Dirty events
	ticks   atomic.Int64 // the age ticks
	changes atomic.Int64 // the changes of pressure
	tick    ageTick

	// pressed is whether pressure is on. It is set under mu, so of two sends of
	// a share's retry bounds the later follows the state in force, and read
	// without it by a write.
	pressed atomic.Bool
	// changed is set by a change of pressure the tick's goroutine has not seen.
	changed atomic.Bool
	// removals is what the removal source has to run.
	removals *removalLists

	// mu guards the fields below. It is held across a re-send and a cancel,
	// so a share dropped is sent nothing more, and across no Rebuild.
	mu      sync.Mutex
	claimed bool
	shares  map[entity.ShardID]*queueShare
	// ticking is closed as the age tick under way ends; nil before the first.
	ticking chan struct{}
}

// ageTick is the goroutine that runs a journal's age ticks.
type ageTick struct {
	ctx    context.Context // ended as a stop of the queue begins
	cancel context.CancelFunc
	wake   chan struct{} // holds one request to read the shares and the pressure again
	loop   sync.WaitGroup
}

// queueShare is what a journal's queue knows of one share.
//
// ponytail: a dropped share's stays for the engine's life, as its removed
// binding does in the share table. Delete both together when that count shows
// in a profile.
type queueShare struct {
	b *binding // nil once dropped
	// adding is set while one caller makes the share's missing adds.
	adding bool
	// dropped is set by the share's Drop and never cleared.
	dropped bool
	// sent is what each source was last sent; the zero Tenant, whose weight no
	// send carries, is a source the share is not in.
	sent [workSources]workqueue.Tenant
}

// newJournalQueue builds the scheduler of the journal open on device dir, with
// its sources registered and no share. It dispatches nothing until the caller
// that claimed it starts it.
//
// decision: both sources' limits, their totals included, are proposals until a
// benchmark measures them, and no setting changes them: an offload run takes
// up to 64 files, and a removal runs alone. Every share weighs 1, where RFC 8
// §6.1 weighs a shard by its share's budget: no setting or record holds one,
// and RFC 24 §1.1 leaves weights per share out. Weigh by the budget once a share
// has one.
func newJournalQueue(e *Engine, dir string) *journalQueue {
	q := &journalQueue{
		e:      e,
		loop:   e.d.Watch("engine.sched." + dir),
		shares: map[entity.ShardID]*queueShare{},
		tick: ageTick{
			wake: make(chan struct{}, 1),
		},
	}
	q.tick.ctx, q.tick.cancel = context.WithCancel(context.Background())
	q.removals = newRemovalLists(e, q)
	q.sched = workqueue.New(e.d.Clock, q.loop)

	total := func(i int) int {
		if e.workTotals[i] > 0 {
			return e.workTotals[i]
		}

		return queueTotal
	}

	offload := workqueue.Limits{
		Batch:       offloadBatch,
		Concurrency: offloadConcurrency,
		Weight:      sourceWeight,
		Total:       total(offloadWork),
		RunTimeout:  offloadRunTimeout,
	}
	removal := workqueue.Limits{
		Batch:       removalBatch,
		Concurrency: removalConcurrency,
		Weight:      sourceWeight,
		Total:       total(removalWork),
		RunTimeout:  removalRunTimeout,
	}

	q.sources[offloadWork] = workSource{
		name:   "offload",
		id:     q.sched.Register(&offloadSource{q: q}, offload),
		limits: offload,
	}
	q.sources[removalWork] = workSource{
		name:   "removal",
		id:     q.sched.Register(&removalSource{q: q}, removal),
		limits: removal,
	}

	return q
}

// queueOf is the work queue of journal j, nil when j serves no share yet.
func (e *Engine) queueOf(j Journal) *journalQueue {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()

	if g := e.gcs[j]; g != nil {
		return g.queue
	}

	return nil
}

// tenantOf is shard s as a scheduler's tenant: the shard's four bytes, big
// endian, after twelve zero ones.
func tenantOf(s entity.ShardID) workqueue.TenantID {
	var t workqueue.TenantID

	binary.BigEndian.PutUint32(t[12:], uint32(s))

	return t
}

// shardOf is the shard tenantOf made t from.
func shardOf(t workqueue.TenantID) entity.ShardID {
	return entity.ShardID(binary.BigEndian.Uint32(t[12:]))
}

// workKey is the key of one file's work of one kind. It carries no version and
// no attempt, so however often that work is posted it is one entry, with one
// run at a time and one backoff (RFC 8 §6.1).
//
// ponytail: a table checks this key and the queue around it, where RFC 8 §15.3
// proposes fuzzing the queue against a model. Add that target once a table
// check misses a bug a random input would have found.
func workKey(shard entity.ShardID, kind uint8, file [16]byte) workqueue.Key {
	return workqueue.Key{
		Tenant: tenantOf(shard),
		Kind:   kind,
		ID:     file,
	}
}

// removalRetryMax is the longest a removal waits between two tries, whatever
// offload.retry_max is.
//
// decision: a failing removal keeps the node fenced once fenceAfter passes with
// no commit, and on a quiet node only its own next try lifts the fence. A wait
// up to offload.retry_max would refuse writes for as long after the store
// healed, and fence a healthy node on one failure. A third of fenceAfter leaves
// room for two more tries before the fence. It costs a try of each failing
// removal every ten seconds or less through an outage. An offload.retry_min
// above it wins, and a fence can then outlast the outage by that wait: wake the
// removals at a commit instead if one is ever set so high.
const removalRetryMax = fenceAfter / 3

// retryTenant is what every share is sent to source i as: the offload retry
// bounds in force, and the weight newJournalQueue's decision gives. Pressure
// lowers the cap of an offload, which frees room in the journal, and not that
// of a removal (RFC 8 §6.1), which is removalRetryMax when offload.retry_max is
// longer. Every shard counts as put-healthy, as no share has a store here to be
// unhealthy.
func (q *journalQueue) retryTenant(i int) workqueue.Tenant {
	t := workqueue.Tenant{
		Weight:     shareWeight,
		BackoffMin: retryMinUnset,
		BackoffMax: retryMaxUnset,
	}
	pressed := retryMaxPressureUnset

	if s := q.e.settings.Load(); s != nil {
		t.BackoffMin, t.BackoffMax = s.OffloadRetryMin, s.OffloadRetryMax
		pressed = s.OffloadRetryMaxPressure
	}

	if i == offloadWork && q.pressed.Load() {
		t.BackoffMax = pressed
	}

	if i == removalWork {
		t.BackoffMax = max(t.BackoffMin, min(t.BackoffMax, removalRetryMax))
	}

	return t
}

// claim reports whether the caller is the first to ask: the one that starts
// the scheduler, once its adds have ended. No Bind starts it ahead of a late
// attach, which claims it before it publishes its shares, nor of a Start, which
// claims it after but holds every Bind off until its adds have ended.
func (q *journalQueue) claim() bool {
	if q == nil {
		return false
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	first := !q.claimed
	q.claimed = true

	return first
}

// addFailure is one source that refused a share.
type addFailure struct {
	source string
	err    error
}

// add makes b's share a tenant of each source it is missing from, which runs
// that source's Rebuild in the caller. It answers the sources that refused
// the share: the others keep it, so its work there goes on. While another
// caller adds the share it answers ErrDelay. A dropped share is left out. Its
// caller sweeps the removal lists once its adds are done, failed ones
// included, as each took room from the other shares while its Rebuild ran.
//
// decision: a first add runs without mu, as an Apply or a Drop would wait on
// its Rebuild under it. Only the sends that follow it are ordered by mu, and
// each reads the settings under it, so of two Apply calls the older never
// wins. Take mu for the first add too if no Rebuild reads the journal.
func (q *journalQueue) add(b *binding) ([]addFailure, error) {
	if q == nil {
		return nil, nil
	}

	s, err := q.beginAdd(b)
	if s == nil {
		return nil, err
	}

	defer q.endAdd(s)

	var failed []addFailure

	for i := range q.sources {
		if err := q.addTo(i, b.share.Shard, s); err != nil {
			failed = append(failed, addFailure{source: q.sources[i].name, err: err})
		}
	}

	return failed, nil
}

// beginAdd marks b's share as being added and returns its entry. It returns
// none for a share that was dropped, or, with ErrDelay, that another caller
// is adding.
func (q *journalQueue) beginAdd(b *binding) (*queueShare, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	s := q.shares[b.share.Shard]

	switch {
	case s == nil:
		s = &queueShare{b: b}
		q.shares[b.share.Shard] = s
		q.wakeTick()
	case s.dropped:
		return nil, nil
	case s.adding:
		return nil, &vfserr.Delay{Cause: vfserr.DelayConflict}
	}

	s.adding = true

	return s, nil
}

// endAdd ends what beginAdd began.
func (q *journalQueue) endAdd(s *queueShare) {
	q.mu.Lock()
	defer q.mu.Unlock()

	s.adding = false
}

// addTo adds share s, on shard, to source i, unless it is there or was
// dropped. A Drop during the add may have found no tenant to cancel, so the
// add then cancels its own; an Apply during it left the share out, so the add
// sends the settings again when they changed.
func (q *journalQueue) addTo(i int, shard entity.ShardID, s *queueShare) error {
	q.mu.Lock()

	if s.dropped || s.in(i) {
		q.mu.Unlock()

		return nil
	}

	t := q.retryTenant(i)
	q.mu.Unlock()

	err := q.send(i, shard, t)

	q.mu.Lock()
	defer q.mu.Unlock()

	if s.dropped {
		q.sched.CancelTenant(q.sources[i].id, tenantOf(shard))

		return nil
	}

	if err != nil {
		return err
	}

	s.sent[i] = t

	if i == removalWork {
		q.removals.admit(shard)
	}

	return q.resend(i, shard, s)
}

// in reports whether the share is a tenant of source i. The caller holds the
// queue's mu.
func (s *queueShare) in(i int) bool {
	return s.sent[i] != workqueue.Tenant{}
}

// send is one SetTenant, under the engine's ctx for adds.
func (q *journalQueue) send(i int, shard entity.ShardID, t workqueue.Tenant) error {
	ctx := q.e.adds.ctx

	if f := q.e.work.tenant.Load(); f != nil {
		(*f)(ctx, q.sources[i].name, shard, t)
	}

	return q.sched.SetTenant(ctx, q.sources[i].id, tenantOf(shard), t)
}

// resend sends the settings in force to source i, which share s is in, unless
// they are the last it was sent. It runs no Rebuild. The caller holds mu, so
// SetTenant must find the tenant: one it does not hold is added and rebuilt in
// this call, and the Rebuild of either source waits for mu.
func (q *journalQueue) resend(i int, shard entity.ShardID, s *queueShare) error {
	t := q.retryTenant(i)
	if t == s.sent[i] {
		return nil
	}

	if err := q.send(i, shard, t); err != nil {
		return err
	}

	s.sent[i] = t

	return nil
}

// lacks reports whether b's share is missing from a source it may still be
// added to: an add failed, or is under way.
func (q *journalQueue) lacks(b *binding) bool {
	if q == nil {
		return false
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	s := q.shares[b.share.Shard]
	if s == nil {
		return true
	}

	return !s.dropped && (!s.in(offloadWork) || !s.in(removalWork))
}

// applyWork sends every journal's shares the retry bounds in force, where
// they changed. A share is left out of a source it is not in yet: its add
// reads them.
func (e *Engine) applyWork() {
	e.gcMu.Lock()
	gcs := slices.Collect(maps.Values(e.gcs))
	e.gcMu.Unlock()

	for _, g := range gcs {
		if g.queue != nil {
			g.queue.apply()
		}
	}
}

// apply is applyWork for one journal, and wakes the rescan of its removals,
// whose period may be new.
func (q *journalQueue) apply() {
	select {
	case q.removals.applied <- struct{}{}:
	default:
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for shard, s := range q.shares {
		if s.dropped {
			continue
		}

		for i := range q.sources {
			if !s.in(i) {
				continue
			}

			if err := q.resend(i, shard, s); err != nil {
				q.e.d.Logger.Error("share kept its last retry bounds",
					"share", s.b.share.ID, "source", q.sources[i].name, "err", err)
			}
		}
	}
}

// drop ends the work of b's share: its entries go, its runs' ctxs end, and it
// is sent nothing more. It waits for no run.
//
// decision: Drop waits for the share's removal runs before it closes the
// handle, as a removal's end may use it. It waits for no offload run, none of
// which touches a handle, and for no age tick, which only asks the handle for
// the share's dirty files, a list in memory that a closed handle still answers.
// Wait for those too once one does more.
func (q *journalQueue) drop(b *binding) {
	if q == nil {
		return
	}

	shard := b.share.Shard

	q.mu.Lock()

	s := q.shares[shard]
	if s == nil {
		s = &queueShare{}
		q.shares[shard] = s
	}

	s.b, s.dropped = nil, true

	for _, src := range q.sources {
		q.sched.CancelTenant(src.id, tenantOf(shard))
	}

	q.removals.sweep()
	q.mu.Unlock()
	q.wakeTick()

	if f := q.e.work.dropped.Load(); f != nil {
		(*f)(shard)
	}
}

// bindingOf is the binding of the share on shard, nil once it is dropped.
func (q *journalQueue) bindingOf(shard entity.ShardID) *binding {
	q.mu.Lock()
	defer q.mu.Unlock()

	if s := q.shares[shard]; s != nil {
		return s.b
	}

	return nil
}

// dirty is the Dirty event of a write that left f's staged bytes in the
// journal of b's share: it offers f if offloadDue finds it due, and never waits
// for room in the queue (RFC 8 §6.1). A file it does not offer, or that finds
// its shard's part of the queue full, stays in the journal's dirty list.
func (q *journalQueue) dirty(b *binding, f dirtyFile, now time.Time) {
	if q == nil || q.e.losesEvent(eventDirty) {
		return
	}

	q.dirtied.Add(1)
	q.offer(b, now, f)
}

// offer posts those of files, dirty files of b's share, that offloadDue finds
// due, the oldest first, until the queue refuses one: the share's part of it
// is full, and an age tick finds the rest again.
func (q *journalQueue) offer(b *binding, now time.Time, files ...dirtyFile) {
	stats := journalStats{
		Workers:  q.e.uploadWorkers,
		Pressure: q.pressed.Load(),
	}
	view := shareView{
		Share:  b.share.ID,
		MaxAge: b.settings.Load().MaxAge,
		Target: blockTarget,
		Files:  files,
	}

	for _, pass := range offloadDue(now, stats, []shareView{view}) {
		for _, f := range pass.Files {
			if !q.post(offloadWork, workKey(b.share.Shard, kindOffload, f.ID)) {
				return
			}
		}
	}
}

// post offers one key to source i and times the wait for the scheduler's lock.
// It reports false for a key the scheduler refused, which it does not keep: the
// age tick finds an offload's work again, and the removal lists see to theirs.
func (q *journalQueue) post(i int, key workqueue.Key) bool {
	start := q.e.d.Clock.Elapsed()

	kept := q.sched.Post(q.sources[i].id, workqueue.Item{
		Key: key,
	})
	q.e.queueWaits.record(q.e.d.Clock.Elapsed() - start)

	return kept
}

// The events of a work queue, as Stats counts them.
const (
	eventDirty          = "dirty"
	eventAgeTick        = "age_tick"
	eventPressure       = "pressure"
	eventRemovalPending = "removal_pending"
)

// losesEvent asks a test's seam whether to lose an event of a work queue.
func (e *Engine) losesEvent(event string) bool {
	f := e.seams.dropping.Load()

	return f != nil && (*f)(event)
}

// events is how many events of each kind were posted.
func (q *journalQueue) events() map[string]int64 {
	if q == nil {
		return nil
	}

	return map[string]int64{
		eventDirty:          q.dirtied.Load(),
		eventAgeTick:        q.ticks.Load(),
		eventPressure:       q.changes.Load(),
		eventRemovalPending: q.removals.offered.Load(),
	}
}

// startTick starts the age tick, once the scheduler started. After a stop it
// starts none: a late attach's adds may end after Close stopped the queue.
func (q *journalQueue) startTick() {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.tick.ctx.Err() != nil {
		return
	}

	q.tick.loop.Add(1)

	go q.runTicks()
}

// wakeTick has the age tick's goroutine read again what it runs by: a share was
// bound or dropped, its maximum age changed, or pressure did. It never blocks.
func (q *journalQueue) wakeTick() {
	if q == nil {
		return
	}

	select {
	case q.tick.wake <- struct{}{}:
	default:
	}
}

// runTicks runs an age tick each tickPeriod until the queue stops, and one at a
// change of pressure, as pressure's decision limits them. It sends the shares
// the retry cap each change gives, and again at each tick under pressure.
//
// decision: one tick serves every share of the journal, at a quarter of the
// smallest offload.max_age among those bound, where RFC 8 §6.1 runs one timer
// per journal and the setting is a share's: each share's files are offered
// within its own age plus a quarter of it, and those of a share with a larger
// age no later. A smaller period is taken at once, but never puts off a tick
// already nearer, and a larger one is taken at the next tick. Its cost is the
// journal's dirty files once for each share, as the journal walks its whole
// list to answer for one. Give each share its own tick if those of a share with
// a short age are seen to hold up another's offload.
func (q *journalQueue) runTicks() {
	defer q.tick.loop.Done()

	var (
		timer <-chan struct{} // nil while no tick is armed
		due   time.Duration   // when the armed tick runs, on the clock's Elapsed
		// The last tick a change of pressure ran, if any did.
		ranAt time.Duration
		ran   bool
	)

	for {
		period := q.tickPeriod()
		now := q.e.d.Clock.Elapsed()

		switch {
		case period == 0:
			timer = nil
		case timer == nil || now+period < due:
			timer, due = q.e.d.Clock.After(period), now+period
		}

		if q.changed.Swap(false) {
			q.apply()

			if period != 0 && (!ran || now-ranAt >= period) {
				ranAt, ran = now, true

				q.ageTick()
			}
		}

		select {
		case <-q.tick.ctx.Done():
			return
		case <-q.tick.wake:
		case <-timer:
			timer = nil

			if q.pressed.Load() {
				q.apply()
			}

			q.ageTick()
		}
	}
}

// pressure sets whether the journal is under capacity pressure, for the
// Pressure(on) and Pressure(off) events of RFC 8 §6.1: while it is on, every
// file with dirty bytes is due and a failed offload is retried sooner. Setting
// the state it has does nothing. It reads no journal and sends nothing itself:
// a change is handed to the age tick's goroutine, so a write may call it.
//
// decision: of RFC 8 §6.1's "runs the age tick at once, at most once per tick
// period", the limit counts only the ticks a change ran. A periodic one ran
// within the last period at any time, so counting those too would leave no
// change a tick of its own. The next change runs one again once exactly a period
// has passed. One held back waits for the next periodic tick, and a change to
// off is limited as one to on. Overturned if the ticks of a journal that hovers
// at its threshold show in a profile.
//
// decision: it lands before its callers. The capacity checks that turn pressure
// on and off come later, and call this.
func (q *journalQueue) pressure(on bool) {
	if q == nil {
		return
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.pressed.Load() == on {
		return
	}

	q.pressed.Store(on)
	q.changes.Add(1)
	q.changed.Store(true)
	q.wakeTick()
}

// tickPeriod is a quarter of the smallest maximum age among the shares bound,
// and 0 when none is.
func (q *journalQueue) tickPeriod() time.Duration {
	var smallest time.Duration

	for _, b := range q.bound() {
		if age := b.settings.Load().MaxAge; smallest == 0 || age < smallest {
			smallest = age
		}
	}

	if smallest == 0 {
		return 0
	}

	return max(smallest/4, 1) // an age under 4 ns still has a period
}

// bound is the bindings of the shares not dropped, those whose add failed
// included.
func (q *journalQueue) bound() []*binding {
	q.mu.Lock()
	defer q.mu.Unlock()

	bs := make([]*binding, 0, len(q.shares))

	for _, s := range q.shares {
		if s.b != nil {
			bs = append(bs, s.b)
		}
	}

	return bs
}

// ageTick offers each bound share's due files as the journal lists them, so a
// file whose write's event was lost or refused is still offered (RFC 8 §6.1).
// It holds no lock of the queue while it reads the journal or posts.
func (q *journalQueue) ageTick() {
	ended := make(chan struct{})
	defer close(ended)

	q.mu.Lock()

	if q.tick.ctx.Err() != nil {
		q.mu.Unlock()

		return
	}

	q.ticking = ended
	q.mu.Unlock()

	if q.e.losesEvent(eventAgeTick) {
		return
	}

	q.ticks.Add(1)

	for _, b := range q.bound() {
		if q.tick.ctx.Err() != nil {
			return
		}

		var files []dirtyFile

		for f, oldest := range b.h.DirtyFiles() {
			id := entity.FileID(f.Bytes())
			files = append(files, dirtyFile{
				ID:     id,
				Dirty:  q.e.files.stagedBytes(id),
				Oldest: oldest,
			})
		}

		q.offer(b, q.e.d.Clock.Now(), files...)
	}
}

// The joins of a journal's work queue: its scheduler's and its age tick's.
const (
	whatWorkQueue = "the work queue"
	whatAgeTick   = "the age tick"
)

// stop cancels the age tick, closes the removal lists, stops the scheduler,
// joins its runs within the bound b and ends the removal work left. It answers
// "" once all of it ended, or names what is still held at the end of b. It does
// not join a tick under way, which joinTick does. The scheduler's loop stays
// open while a run or such a tick holds the journal, so liveness fails for as
// long as either is stuck. It closes once the runs are joined and the tick
// ended; after a stop that gave up on a run, a later stop joins again and
// closes it.
func (q *journalQueue) stop(b *stopBound) string {
	if q == nil {
		return ""
	}

	q.mu.Lock()
	q.tick.cancel()
	ticking := q.ticking
	q.mu.Unlock()

	q.removals.close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var err error

	done := make(chan struct{})

	go func() {
		err = q.sched.Stop(ctx)

		close(done)
	}()

	if !b.join(done, whatWorkQueue) {
		cancel()
		<-done // Stop returns once its ctx ends
	}

	if err != nil {
		return whatWorkQueue
	}

	if !q.removals.endAll(b) {
		return whatWorkQueue
	}

	// The dispatcher that reported the loop is gone: once the tick ends, an open
	// loop would fail liveness for a slow last group commit.
	go func() {
		if ticking != nil {
			<-ticking
		}

		q.loop.Close()
	}()

	return ""
}

// joinTick joins the age tick that stop cancelled, within the bound b. It
// answers "" once the tick ended, with the scheduler's loop closed, or names it
// when it is still running at the end of b.
func (q *journalQueue) joinTick(b *stopBound) string {
	if q == nil {
		return ""
	}

	q.mu.Lock()
	ticking := q.ticking
	q.mu.Unlock()

	if ticking != nil && !b.join(ticking, whatAgeTick) {
		return whatAgeTick
	}

	q.tick.loop.Wait() // with no tick under way, its goroutine ends at once
	q.loop.Close()

	return ""
}

// stats is the figures of each source, by its name and then by shard, and the
// limits each was registered with.
func (q *journalQueue) stats() (
	map[string]map[entity.ShardID]workqueue.Stats,
	map[string]workqueue.Limits,
) {
	if q == nil {
		return nil, nil
	}

	work := make(map[string]map[entity.ShardID]workqueue.Stats, workSources)
	limits := make(map[string]workqueue.Limits, workSources)

	for _, src := range q.sources {
		shards := map[entity.ShardID]workqueue.Stats{}

		for t, st := range q.sched.Stats(src.id) {
			shards[shardOf(t)] = st
		}

		work[src.name] = shards
		limits[src.name] = src.limits
	}

	return work, limits
}

// addShares adds each share bs serves to q, their journal's, and then starts
// q's scheduler and age tick when the caller claimed it. A failed add is
// logged, and the other shares go on. It reports false when a Close cut an add
// short.
//
// decision: a share whose add failed stays published and served: its writes
// are safe in the journal, and only their offload waits. A Bind of the share
// makes the missing add. A late attach's share gets one from the node, which
// binds it until it is accepted; one Start added gets none until its state or
// its journal limit changes, so until then, or a restart, its dirty files stay
// in the journal alone. The scheduler refuses a share only past its total of
// shares on one journal. Retry the add here if a node ever comes near it.
func (e *Engine) addShares(q *journalQueue, claimed bool, bs bindings) bool {
	whole := true

	for id, b := range bs {
		if b.removed {
			continue
		}

		// The error is that a Bind adds the share: it answers for the add.
		failed, _ := q.add(b)

		if e.adds.ctx.Err() != nil {
			// A Close ended the add, which is no failure of the share.
			whole = whole && len(failed) == 0

			continue
		}

		for _, f := range failed {
			e.d.Logger.Error("share not added to its journal's work queue",
				"share", id, "source", f.source, "err", f.err)
		}
	}

	if q != nil {
		q.removals.sweep()
	}

	if claimed {
		// decision: a share a concurrent Bind is adding may join after this
		// Start, as its add answered ErrDelay here. The scheduler takes a
		// tenant while it runs, and holds what its Rebuild posts until that
		// Rebuild returns, so none of the share's work runs before it is in.
		// Wait for that add here if a run ever needs every share of the
		// journal in first.
		q.serve()
	}

	return whole
}

// addShare adds the share b binds to its journal's work queue, for a Bind of
// it, and starts the scheduler and the age tick if no one claimed them before.
func (e *Engine) addShare(b *binding) error {
	q := b.gc.queue
	claimed := q.claim()

	failed, err := q.add(b)

	if q != nil {
		q.removals.sweep()
	}

	if claimed {
		q.serve()
	}

	if err != nil {
		return err
	}

	// Read after the add, which answers nil for a share with nothing to
	// rebuild even when a Close ended its ctx.
	if e.adds.ctx.Err() != nil {
		return errClosed
	}

	errs := make([]error, 0, len(failed))

	for _, f := range failed {
		errs = append(errs, fmt.Errorf("engine: add share %v to its journal's %s work: %w: %w",
			b.share.ID, f.source, f.err, vfserr.ErrUnavailable))
	}

	return errors.Join(errs...)
}

// offloadSource is the source of the files to offload.
type offloadSource struct {
	q *journalQueue
}

// Rebuild posts one key for each dirty file of the share on the tenant's
// shard, as the journal's index lists them, so every start offers each one
// again (RFC 8 §6.1). It reads ctx before each file, the first included, so a
// Close that begins meanwhile ends it.
func (o *offloadSource) Rebuild(
	ctx context.Context,
	t workqueue.TenantID,
	post func(workqueue.Item),
) error {
	shard := shardOf(t)

	if f := o.q.e.work.rebuild.Load(); f != nil {
		(*f)(shard)
	}

	b := o.q.bindingOf(shard)
	if b == nil {
		return nil // dropped since, and its tenant cancelled
	}

	for f := range b.h.DirtyFiles() {
		if err := ctx.Err(); err != nil {
			return err
		}

		post(workqueue.Item{
			Key: workKey(shard, kindOffload, f.Bytes()),
		})
	}

	return nil
}

// Run answers every item Done and uploads nothing.
//
// decision: no offload pass runs yet, so a file handed to Run stays dirty in
// the journal, and each age tick that finds it due offers it again. It touches
// no handle, so a Drop may close one while it runs. Both end when the pass is
// Run's body.
func (o *offloadSource) Run(
	ctx context.Context,
	batch []workqueue.Item,
	done func(int, workqueue.Result),
) {
	o.q.runDone(ctx, offloadWork, batch, done)
}

// removalSource is the source of the removals.
type removalSource struct {
	q *journalQueue
}

// Rebuild posts one key for each file of the share on the tenant's shard with
// removals unfinished.
func (r *removalSource) Rebuild(
	ctx context.Context,
	t workqueue.TenantID,
	post func(workqueue.Item),
) error {
	b := r.q.bindingOf(shardOf(t))
	if b == nil {
		return nil // dropped since, and its tenant cancelled
	}

	return r.q.removals.rebuild(ctx, b, post)
}

// Run runs what each item's file has left: the work only memory knows, then the
// removals whose phase 1 committed.
func (r *removalSource) Run(
	ctx context.Context,
	batch []workqueue.Item,
	done func(int, workqueue.Result),
) {
	r.q.ran(ctx, removalWork, batch)

	for n, it := range batch {
		done(n, workqueue.Result{
			Outcome: r.q.removals.run(ctx, it.Key),
		})
		r.q.removals.after(it.Key)
	}
}

// runDone answers Done for each item of a batch of source i.
func (q *journalQueue) runDone(
	ctx context.Context,
	i int,
	batch []workqueue.Item,
	done func(int, workqueue.Result),
) {
	q.ran(ctx, i, batch)

	for n := range batch {
		done(n, workqueue.Result{
			Outcome: workqueue.Done,
		})
	}
}

// ran hands a test the batch a Run of source i took.
func (q *journalQueue) ran(ctx context.Context, i int, batch []workqueue.Item) {
	if f := q.e.work.run.Load(); f != nil {
		(*f)(ctx, q.sources[i].name, batch)
	}
}
