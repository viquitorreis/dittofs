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

// queueTotal is the most entries each source holds in one journal's
// scheduler, over every shard (RFC 8 §6.1).
const queueTotal = 131072

// The retry bounds a share is added with before the first Apply, as the
// scheduler takes no tenant without them.
const (
	retryMinUnset = time.Second
	retryMaxUnset = time.Minute
)

// workHooks are a test's hooks on every journal's queue, unset in production.
type workHooks struct {
	// tenant runs before each SetTenant, with its ctx, its source's name and
	// what it sends; an error is answered in the SetTenant's place.
	tenant atomic.Pointer[func(context.Context, string, entity.ShardID, workqueue.Tenant) error]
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

	// mu guards the fields below. It is held across a re-send and a cancel,
	// so a share dropped is sent nothing more, and across no Rebuild.
	mu      sync.Mutex
	claimed bool
	shares  map[entity.ShardID]*queueShare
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
	}
	q.sched = workqueue.New(e.d.Clock, q.loop)

	offload := workqueue.Limits{
		Batch:       64,
		Concurrency: 4,
		Weight:      1,
		Total:       queueTotal,
		RunTimeout:  5 * time.Minute,
	}
	removal := workqueue.Limits{
		Batch:       1,
		Concurrency: 4,
		Weight:      1,
		Total:       queueTotal,
		RunTimeout:  time.Minute,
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

// retryTenant is what every share is sent to every source as: the offload
// retry bounds in force, and the weight newJournalQueue's decision gives.
func (e *Engine) retryTenant() workqueue.Tenant {
	t := workqueue.Tenant{
		Weight:     1,
		BackoffMin: retryMinUnset,
		BackoffMax: retryMaxUnset,
	}

	if s := e.settings.Load(); s != nil {
		t.BackoffMin, t.BackoffMax = s.OffloadRetryMin, s.OffloadRetryMax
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
// caller adds the share it answers ErrDelay. A dropped share is left out.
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

	t := q.e.retryTenant()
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
		if err := (*f)(ctx, q.sources[i].name, shard, t); err != nil {
			return err
		}
	}

	return q.sched.SetTenant(ctx, q.sources[i].id, tenantOf(shard), t)
}

// resend sends the settings in force to source i, which share s is in, unless
// they are the last it was sent. It runs no Rebuild. The caller holds mu.
func (q *journalQueue) resend(i int, shard entity.ShardID, s *queueShare) error {
	t := q.e.retryTenant()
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

// apply is applyWork for one journal.
func (q *journalQueue) apply() {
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
// decision: the share's handle is closed right after, with a run perhaps
// still in flight, as no run touches a handle. Wait for the share's runs
// before that close once one does.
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

	q.mu.Unlock()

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

// whatWorkQueue names the join of a journal's work scheduler.
const whatWorkQueue = "the work queue"

// stop stops the scheduler, joins its runs within the bound b and closes its
// loop. It reports false when a run is still held at the end of b: the loop
// then stays open, so liveness fails for as long as the run holds the
// journal, and a later stop joins again.
func (q *journalQueue) stop(b *stopBound) bool {
	if q == nil {
		return true
	}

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
		return false
	}

	q.loop.Close()

	return true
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
// q's scheduler when the caller claimed it. A failed add is logged, and the
// other shares go on. It reports false when a Close cut an add short.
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

	if claimed {
		q.sched.Start()
	}

	return whole
}

// addShare adds the share b binds to its journal's work queue, for a Bind of
// it, and starts the scheduler if no one claimed it before.
func (e *Engine) addShare(b *binding) error {
	q := b.gc.queue
	claimed := q.claim()

	failed, err := q.add(b)

	if claimed {
		q.sched.Start()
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
			Key: workqueue.Key{
				Tenant: t,
				Kind:   kindOffload,
				ID:     f.Bytes(),
			},
		})
	}

	return nil
}

// Run answers every item Done and uploads nothing.
//
// decision: no offload pass runs yet, so a file handed to Run stays dirty in
// the journal, and nothing offers it again before the next Rebuild of its
// share. It touches no handle, so a Drop may close one while it runs. Both
// end when the pass is Run's body.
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

// Rebuild posts nothing, as the journal's removal loop holds every removal.
func (r *removalSource) Rebuild(
	context.Context,
	workqueue.TenantID,
	func(workqueue.Item),
) error {
	return nil
}

// Run answers every item Done; none is posted.
//
// decision: the journal's removal loop runs every removal, and this source is
// registered beside it with no work, so no removal runs twice and none is
// lost. The loop goes once this source rebuilds and runs the removals.
func (r *removalSource) Run(
	ctx context.Context,
	batch []workqueue.Item,
	done func(int, workqueue.Result),
) {
	r.q.runDone(ctx, removalWork, batch, done)
}

// runDone answers Done for each item of a batch of source i.
func (q *journalQueue) runDone(
	ctx context.Context,
	i int,
	batch []workqueue.Item,
	done func(int, workqueue.Result),
) {
	if f := q.e.work.run.Load(); f != nil {
		(*f)(ctx, q.sources[i].name, batch)
	}

	for n := range batch {
		done(n, workqueue.Result{
			Outcome: workqueue.Done,
		})
	}
}
