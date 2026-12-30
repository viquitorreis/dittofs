package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// errCloneFoundAtBind is a clone not done that a Bind found among its share's
// removals: only a start rebuilds one, with the hold on its source.
var errCloneFoundAtBind = errors.New(
	"engine: an unfinished clone waits for a restart to be rebuilt",
)

// listedRemoval is one removal whose record phase 1 committed, or whose
// batches are done and whose record is still to be pruned.
type listedRemoval struct {
	version entity.JournalVersion
	kind    entity.RemovalKind
	done    bool
	bad     bool      // its entry could not be read, so no run finishes it
	seen    time.Time // when the engine listed it
}

// removalList is the removals one file has left, which its one key runs. The
// lists' lock guards every field but b and f, which never change.
type removalList struct {
	b        *binding
	f        entity.FileID
	removals []listedRemoval
	// bad is why an entry of the file could not be listed: its runs finish
	// the file's other removals and fail with it, so the file never reads as
	// finished.
	bad     error
	fails   int           // failed runs in a row
	since   time.Duration // Elapsed at the first of them
	stalled bool
}

// lostRemovals is what a full queue made the engine forget of one share.
type lostRemovals struct {
	share  entity.ShareID
	count  int64
	oldest time.Time
}

// removalLists is the removals of one journal that wait for their batches or
// their prune, by the key of their file. The removal source runs them.
//
// mu is taken after the engine's and the queue's, and before the scheduler's.
// It is held across a post and across no run, store call or file entry's lock.
type removalLists struct {
	e     *Engine
	q     *journalQueue
	owner *ownerState // the self-fence's retrying owner of every run

	runs  [runResults]atomic.Int64
	steps atomic.Int64

	mu    sync.Mutex
	lists map[workqueue.Key]*removalList
	// indexed is the shards whose unfinished removals start already listed.
	indexed map[entity.ShardID]bool
	// admitted is the shards that are tenants of the removal source: a post
	// refused for one found the queue full.
	admitted map[entity.ShardID]bool
	dropped  map[entity.ShardID]bool
	lost     map[entity.ShardID]lostRemovals
	closed   bool
	next     chan struct{} // closed as the next run begins
}

func newRemovalLists(e *Engine, q *journalQueue) *removalLists {
	return &removalLists{
		e:        e,
		q:        q,
		owner:    &ownerState{},
		lists:    map[workqueue.Key]*removalList{},
		indexed:  map[entity.ShardID]bool{},
		admitted: map[entity.ShardID]bool{},
		dropped:  map[entity.ShardID]bool{},
		lost:     map[entity.ShardID]lostRemovals{},
		next:     make(chan struct{}),
	}
}

// removalKeyOf is the key of file f's removals.
//
// decision: a key names the file and no version, so the removals of one file
// are one entry however many they are (RFC 8 §6.1): the store's Resume runs
// all of them in version order anyway. Name the version if two removals of a
// file are ever to run at once.
func removalKeyOf(b *binding, f entity.FileID) workqueue.Key {
	return workKey(b.share.Shard, kindRemoval, f)
}

// addRemoval lists r, whose phase 1 committed, and posts its file. A nil q,
// that of a journal whose work has stopped, leaves r to the next start.
func (q *journalQueue) addRemoval(r *removal) {
	if q == nil {
		return
	}

	q.removals.add(r.b, r.f, listedRemoval{
		version: entity.JournalVersion(r.v.Bytes()),
		kind:    r.kind,
	})
}

// add lists removals of file f and posts its key.
func (l *removalLists) add(b *binding, f entity.FileID, removals ...listedRemoval) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if list := l.keep(b, f, removals); list != nil {
		l.post(removalKeyOf(b, f), list)
	}
}

// keep puts removals on f's list, one per version, and answers the list. It
// answers nil once the lists or the share ended, and for a file that would
// make more lists than the source holds entries, whose removals are counted
// as lost. The caller holds mu.
func (l *removalLists) keep(b *binding, f entity.FileID, removals []listedRemoval) *removalList {
	if l.closed || l.dropped[b.share.Shard] {
		return nil
	}

	k := removalKeyOf(b, f)
	list := l.lists[k]
	fresh := list == nil

	if fresh {
		list = &removalList{
			b: b,
			f: f,
		}
	}

	now := l.e.d.Clock.Now()

	for _, r := range removals {
		if slices.ContainsFunc(
			list.removals,
			func(x listedRemoval) bool { return x.version == r.version },
		) {
			continue
		}

		r.seen = now
		list.removals = append(list.removals, r)
	}

	if fresh && len(l.lists) >= l.q.sources[removalWork].limits.Total {
		l.lose(list)

		return nil
	}

	l.lists[k] = list

	return list
}

// post posts list's key. A post refused before the share is a tenant keeps
// the list, which the add posts. One a full queue refused drops the list: the
// store holds every removal on it, and the next start lists them again. The
// caller holds mu.
func (l *removalLists) post(k workqueue.Key, list *removalList) {
	if l.q.post(removalWork, k) || !l.admitted[list.b.share.Shard] {
		return
	}

	delete(l.lists, k)
	l.unstall(list)
	l.lose(list)
}

// lose counts the removals not done of a list the queue has no room for.
//
// decision: a removal lost here is counted until a restart, though a later
// run of its file finishes it, since the run does not know what was lost: the
// gauge reads too high rather than hide a removal left behind. Until then
// or a restart its space stays taken, so this must not ship without a rescan of
// the unfinished-removal index, which posts it again and recounts.
func (l *removalLists) lose(list *removalList) {
	shard := list.b.share.Shard
	was := l.lost[shard]
	was.share = list.b.share.ID

	for _, r := range list.removals {
		if r.done {
			continue
		}

		was.count++

		if was.oldest.IsZero() || r.seen.Before(was.oldest) {
			was.oldest = r.seen
		}
	}

	l.lost[shard] = was
}

// index records that start listed the unfinished removals of b's share, so
// its Rebuild does not read the index again.
func (q *journalQueue) index(b *binding) {
	if q == nil {
		return
	}

	q.removals.mu.Lock()
	defer q.removals.mu.Unlock()

	q.removals.indexed[b.share.Shard] = true
}

// rebuild lists the unfinished removals of b's share, unless start did, and
// posts each file the share has a list for, those listed while it was no
// tenant included (RFC 8 §6.1).
//
// decision: an entry that cannot be read leaves its file failing at its
// backoff until it stalls, and the Bind goes on, where a start refuses to
// serve: a share bound at run time has no clone of this node reading it, and
// refusing it would keep every other file of it away. A clone not done is
// treated the same, as its batches must not run without the hold on its
// source, which only a start rebuilds.
func (l *removalLists) rebuild(ctx context.Context, b *binding, post func(workqueue.Item)) error {
	shard := b.share.Shard

	l.mu.Lock()
	indexed := l.indexed[shard]
	l.mu.Unlock()

	if !indexed {
		for u, err := range l.e.d.Content.UnfinishedRemovals(ctx, b.share.ID, uint64(shard)) {
			if err != nil && u.File.IsZero() {
				return fmt.Errorf(
					"engine: list the unfinished removals of share %v: %w",
					b.share.ID,
					err,
				)
			}

			if err == nil && u.Removal.Kind == entity.RemoveClone && !u.Removal.Done {
				err = errCloneFoundAtBind
			}

			l.found(b, u, err)
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.indexed[shard] = true

	for k := range l.lists {
		if shardOf(k.Tenant) == shard {
			post(workqueue.Item{Key: k})
		}
	}

	return nil
}

// found lists one entry of the index, err why it could not be read. Of a file's
// errors a clone found not done is the one kept: it alone stops every run.
func (l *removalLists) found(b *binding, u entity.UnfinishedRemoval, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	r := listedOf(u)
	r.bad = err != nil

	list := l.keep(b, u.File, []listedRemoval{r})
	if list == nil || err == nil || errors.Is(list.bad, errCloneFoundAtBind) {
		return
	}

	list.bad = fmt.Errorf("engine: the unfinished removal at version %x: %w", u.Version, err)
}

// listedOf is u as a list holds it.
func listedOf(u entity.UnfinishedRemoval) listedRemoval {
	return listedRemoval{
		version: u.Version,
		kind:    u.Removal.Kind,
		done:    u.Removal.Done,
	}
}

// admit records that shard is a tenant of the removal source. A Rebuild's
// post answers nothing, so when the source refused one each list is posted
// again: the ones with an entry change nothing and the others are dropped.
func (l *removalLists) admit(shard entity.ShardID) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.admitted[shard] = true

	if l.q.sched.Stats(l.q.sources[removalWork].id)[tenantOf(shard)].Dropped == 0 {
		return
	}

	for k, list := range l.lists {
		if shardOf(k.Tenant) == shard {
			l.post(k, list)
		}
	}
}

// begun tells whoever waits for the next run that one began.
func (l *removalLists) begun() {
	l.mu.Lock()
	defer l.mu.Unlock()

	close(l.next)
	l.next = make(chan struct{})
}

// run is one run of the file of key k: the batches its removals have left,
// then the prune of their records.
//
// A file with nothing listed answers Done, as one whose last run finished
// what a later post was for. So does a file whose share is unbound, with its
// list kept: the share's Drop ends it.
//
// decision: a file a clone is being copied into answers Retry, counted as no
// failure: the store's Resume would run the clone's batches too, before the
// source is held. It runs again at its backoff, up to a minute after the
// clone ends. Post the file from the clone's end if that wait shows.
func (l *removalLists) run(ctx context.Context, k workqueue.Key) workqueue.Outcome {
	l.begun()

	l.mu.Lock()

	list := l.lists[k]
	if list == nil || l.closed || list.b.gate.isShut() {
		l.mu.Unlock()

		return workqueue.Done
	}

	newest, kind, pending := list.left()
	bad := list.bad
	l.mu.Unlock()

	ctx, end := l.e.d.Tracer(withOwner(ctx, l.owner), "engine.removal_batch",
		slog.String("kind", kind.String()))
	defer end(nil)

	defer l.steps.Add(1)

	advanced, err := false, bad

	if !errors.Is(bad, errCloneFoundAtBind) {
		finish, ok := l.e.beginResume(list.f)
		if !ok {
			return workqueue.Retry
		}

		advanced, err = l.resume(ctx, list, newest, pending)

		finish()
	}

	return l.settle(ctx, k, list, newest, kind, advanced, err, bad)
}

// left is the newest version of the list, the kind of the oldest removal not
// done, which is the one a run works on first, or of the newest when all are
// done, and whether any is not done. The caller holds the lists' lock.
func (r *removalList) left() (newest entity.JournalVersion, kind entity.RemovalKind, pending bool) {
	var oldest entity.JournalVersion

	for _, x := range r.removals {
		if !x.done && (!pending || x.version.Less(oldest)) {
			oldest, kind, pending = x.version, x.kind, true
		}

		if entity.MaxVersion(newest, x.version) == x.version {
			newest = x.version

			if !pending {
				kind = x.kind
			}
		}
	}

	return newest, kind, pending
}

// resume runs the file's batches, unless all are done, and prunes its records
// at or below newest, within the conflict bound.
func (l *removalLists) resume(
	ctx context.Context,
	list *removalList,
	newest entity.JournalVersion,
	pending bool,
) (advanced bool, err error) {
	ctx, cancel := l.e.bounded(ctx)
	defer cancel()

	share := list.b.share.ID

	if pending {
		if advanced, err = l.e.d.Content.Resume(ctx, share, list.f); err != nil {
			return advanced, err
		}
	}

	return advanced, l.e.d.Content.PruneRemovals(ctx, share, list.f, newest)
}

// settle records how a run of list ended and answers its key's outcome: Done
// once every removal up to newest is finished; Done with the key posted again
// when the run advanced, so the next batch waits no backoff; else Retry,
// removal_stalled at the fifth failure in a row. A run its share's Drop or
// the stop cut is no failure. bad is the list's own error, which fails a run
// that finished the file's other removals.
func (l *removalLists) settle(
	ctx context.Context,
	k workqueue.Key,
	list *removalList,
	newest entity.JournalVersion,
	kind entity.RemovalKind,
	advanced bool,
	err, bad error,
) workqueue.Outcome {
	clean := err == nil
	if clean && bad != nil {
		advanced, err = false, bad
	}

	if err != nil && callerEnded(ctx) {
		return workqueue.Retry
	}

	res, a := phase2Result(advanced, err)
	l.runs[res].Add(1)

	l.mu.Lock()
	defer l.mu.Unlock()

	// An entry that cannot be read fails until it is listed again, whatever
	// the file's other removals come to.
	if bad == nil && a != itemRetry {
		l.unstall(list)

		list.fails = 0
	}

	if clean {
		list.removals = slices.DeleteFunc(list.removals, func(r listedRemoval) bool {
			return !r.bad && !newest.Less(r.version)
		})
	}

	switch a {
	case itemDone:
		if len(list.removals) == 0 {
			delete(l.lists, k)
			l.e.fence.forget(l.owner, list.f)
		}

		return workqueue.Done
	case itemAdvanced:
		l.post(k, list)

		return workqueue.Done
	}

	if list.fails == 0 {
		list.since = l.e.d.Clock.Elapsed()
	}

	list.fails++

	if list.fails >= stallAfter && !list.stalled {
		l.stall(list, kind)
	}

	return workqueue.Retry
}

// stall raises removal_stalled for list, its oldest removal not done of kind.
// The caller holds mu.
func (l *removalLists) stall(list *removalList, kind entity.RemovalKind) {
	list.stalled = true

	why := "retried at its backoff"
	if list.bad != nil {
		why = list.bad.Error()
	}

	of := "file " + list.f.String()
	if kind != 0 {
		of += ", kind " + kind.String()
	}

	l.e.raiseCondition(condKey{conditionRemovalStalled, list}, raising{
		Condition: Condition{
			Name:    conditionRemovalStalled,
			Subject: Subject{Scope: ScopeShare, ID: list.b.share.ID.String()},
			Cause:   errRemovalStalled,
			Detail:  of + ": " + why,
		},
		level: stallLevel(kind),
		held:  l.e.d.Clock.Elapsed() - list.since,
		attrs: []any{"file", list.f, "kind", kind},
	})
}

// unstall clears removal_stalled for list. The caller holds mu.
func (l *removalLists) unstall(list *removalList) {
	if list.stalled {
		list.stalled = false

		l.e.clearCondition(condKey{conditionRemovalStalled, list})
	}
}

// joinRemovals waits until the removal runs in flight for b's share have
// returned, or until ctx ends, answering its error.
func (q *journalQueue) joinRemovals(ctx context.Context, b *binding) error {
	if q == nil {
		return nil
	}

	src, t := q.sources[removalWork].id, tenantOf(b.share.Shard)

	if q.sched.Stats(src)[t].Runs > 0 {
		if f := q.e.seams.joining.Load(); f != nil {
			(*f)(whatRemovalBatch)
		}
	}

	return q.sched.WaitTenant(ctx, src, t)
}

// dropRemovals ends the lists of b's share, whose runs have returned, and
// takes none of it again.
func (q *journalQueue) dropRemovals(b *binding) {
	if q == nil {
		return
	}

	l, shard := q.removals, b.share.Shard

	l.mu.Lock()
	defer l.mu.Unlock()

	l.dropped[shard] = true

	delete(l.lost, shard)

	for k, list := range l.lists {
		if shardOf(k.Tenant) == shard {
			l.end(k, list)
		}
	}
}

// end forgets list, its removals left to the next start. The caller holds mu.
func (l *removalLists) end(k workqueue.Key, list *removalList) {
	delete(l.lists, k)
	l.unstall(list)
	l.e.fence.forget(l.owner, list.f)
}

// close takes no removal from then on, so a run that has not begun does
// nothing.
func (l *removalLists) close() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.closed = true
}

// endAll ends every list left, once no run is in flight, and releases the
// self-fence's owner: a stopped owner fails no more.
func (l *removalLists) endAll() {
	l.mu.Lock()
	defer l.mu.Unlock()

	for k, list := range l.lists {
		l.end(k, list)
	}

	l.e.fence.release(l.owner)
}

// removalFiguresOf is the removals not done of each share on the lists, those
// a full queue made the engine forget included.
func (q *journalQueue) removalFiguresOf() map[entity.ShareID]removalFigures {
	if q == nil {
		return nil
	}

	l := q.removals
	now := l.e.d.Clock.Now()
	out := map[entity.ShareID]removalFigures{}

	l.mu.Lock()
	defer l.mu.Unlock()

	for _, list := range l.lists {
		f := out[list.b.share.ID]

		for _, r := range list.removals {
			if !r.done {
				f.pending++
				f.oldest = max(f.oldest, now.Sub(r.seen))
			}
		}

		out[list.b.share.ID] = f
	}

	for _, lost := range l.lost {
		if lost.count == 0 {
			continue
		}

		f := out[lost.share]
		f.pending += lost.count
		f.oldest = max(f.oldest, now.Sub(lost.oldest))
		out[lost.share] = f
	}

	return out
}

// idleOrNext is nil when no removal of the journal is running or due, else a
// channel closed as the next run begins. It waits for the runs in flight
// itself, answering ctx's error when ctx ends first.
//
// A test clock that moves between the dispatcher's read of it and its timer
// leaves the timer a whole wait late, so an entry found due wakes the
// dispatcher too, once a first run shows it started. Only Idle, which no
// server code calls, comes here.
func (q *journalQueue) idleOrNext(ctx context.Context) (<-chan struct{}, error) {
	if q == nil {
		return nil, nil
	}

	src := q.sources[removalWork].id

	for {
		// Taken before the read, so a run that begins after it is not missed.
		q.removals.mu.Lock()
		next := q.removals.next
		q.removals.mu.Unlock()

		due, running := false, false

		for t, st := range q.sched.Stats(src) {
			due = due || st.Pending > 0

			if st.Runs > 0 {
				running = true

				if err := q.sched.WaitTenant(ctx, src, t); err != nil {
					return nil, err
				}
			}
		}

		switch {
		case running:
		case due:
			if q.removals.steps.Load() > 0 {
				q.sched.Start()
			}

			return next, nil
		default:
			return nil, nil
		}
	}
}

// beginResume marks file f as having its removals run, unless a clone is
// being copied into it, and answers what ends the mark. The registration is
// looked at and the mark set under one hold of the entry's lock, so a clone
// registered later finds the mark and awaitResume waits for it.
func (e *Engine) beginResume(f entity.FileID) (finish func(), ok bool) {
	fe := e.files.lockFor(f)
	defer e.files.unlock(f, fe)

	if fe.running() != nil {
		return nil, false
	}

	mark := make(chan struct{})
	fe.resuming = mark

	return func() {
		fe := e.files.lockFor(f)
		fe.resuming = nil
		e.files.unlock(f, fe)
		close(mark)
	}, true
}

// awaitResume waits until the run of f's removals that began before the
// caller registered its clone on f has ended: it would run the clone's
// batches with the source not held yet. None begins while the clone is
// registered.
func (e *Engine) awaitResume(ctx context.Context, f entity.FileID) error {
	fe := e.files.lockOf(f)
	if fe == nil {
		return nil
	}

	mark := fe.resuming
	e.files.unlock(f, fe)

	if mark == nil {
		return nil
	}

	if f := e.seams.joining.Load(); f != nil {
		(*f)(whatFileRemovals)
	}

	select {
	case <-mark:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
