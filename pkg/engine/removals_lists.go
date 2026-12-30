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
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// errCloneNotRebuilt is why a file waits behind a clone not done that this node
// does not run: only a start rebuilds one, with the hold on its source.
var errCloneNotRebuilt = errors.New(
	"engine: waiting behind an unfinished clone",
)

// listedRemoval is one removal whose record phase 1 committed, or whose
// batches are done and whose record is still to be pruned.
type listedRemoval struct {
	version entity.JournalVersion
	kind    entity.RemovalKind
	done    bool
	seen    time.Time // when the engine listed it
	// bad is why its entry could not be read, nil when it was: no run finishes
	// it until a rescan reads it.
	bad error
}

// removalList is the work one file has left, which its one key runs. The
// lists' lock guards every field but b and f, which never change.
type removalList struct {
	b *binding
	f entity.FileID
	// obligations is what only memory knows of, in the order it runs.
	obligations []*obligation
	removals    []listedRemoval

	streak // of the removals' runs
}

// lostRemovals is what a share's full room made the engine forget of it: in
// all, and since the rescan last began at the start of the share's index.
type lostRemovals struct {
	share entity.ShareID
	all   lostCount
	turn  lostCount
}

// lostCount is a number of removals and when the first of them was seen.
type lostCount struct {
	count  int64
	oldest time.Time
}

// add counts one removal more, seen at.
func (c *lostCount) add(at time.Time) {
	c.count++

	if c.oldest.IsZero() || at.Before(c.oldest) {
		c.oldest = at
	}
}

// removalLists is the removal work of one journal, by the key of its file: the
// removals that wait for their batches or their prune, and the obligations
// only memory knows of. The removal source runs them.
//
// mu is taken after the engine's and the queue's, and before the scheduler's.
// It is held across a post and across no run, end, store call or file entry's
// lock.
type removalLists struct {
	e     *Engine
	q     *journalQueue
	owner *ownerState // the self-fence's retrying owner of every run

	ctx    context.Context // removalCtx answers it
	cancel context.CancelFunc

	runs  [runResults]atomic.Int64
	steps atomic.Int64
	// offered is the RemovalPending events: one each time a removal or work in
	// memory is listed for a file, and one per file the rebuild of a share or a
	// rescan reads in the index. A file posted again from its list is none.
	offered atomic.Int64

	mu    timedMutex // area work_queue
	lists map[workqueue.Key]*removalList
	// indexed is the shards whose unfinished removals start already listed.
	indexed map[entity.ShardID]bool
	// admitted is the shards that are tenants of the removal source: a post
	// refused for one found the queue full.
	admitted map[entity.ShardID]bool
	dropped  map[entity.ShardID]bool
	lost     map[entity.ShardID]lostRemovals
	// refused is each share's files the queue took no post for and that owe
	// memory something, so their lists are kept.
	refused map[entity.ShardID]map[workqueue.Key]bool
	// swept is each share's count of dropped keys at its last sweep.
	swept map[entity.ShardID]uint64
	// marks is where the next rescan of each share's index goes on.
	marks map[entity.ShardID]rescanMark
	// slots is the removals holding work in memory (reserve).
	slots  int
	closed bool
	next   chan struct{} // closed as the next run begins

	applied chan struct{} // wakes the rescan to new settings
	missed  chan struct{} // wakes the rescan to removals lost
}

func newRemovalLists(e *Engine, q *journalQueue) *removalLists {
	owner := &ownerState{}
	ctx, cancel := context.WithCancel(withOwner(context.Background(), owner))

	return &removalLists{
		e:        e,
		q:        q,
		owner:    owner,
		ctx:      ctx,
		cancel:   cancel,
		mu:       timedMutex{clock: e.d.Clock, waits: &e.queueWaits},
		lists:    map[workqueue.Key]*removalList{},
		indexed:  map[entity.ShardID]bool{},
		admitted: map[entity.ShardID]bool{},
		dropped:  map[entity.ShardID]bool{},
		lost:     map[entity.ShardID]lostRemovals{},
		refused:  map[entity.ShardID]map[workqueue.Key]bool{},
		swept:    map[entity.ShardID]uint64{},
		marks:    map[entity.ShardID]rescanMark{},
		next:     make(chan struct{}),
		applied:  make(chan struct{}, 1),
		missed:   make(chan struct{}, 1),
	}
}

// reserve counts one removal that is about to hold work in memory, before its
// journal step and with no guard held, and answers what gives its room back,
// once however often it is called. At the removal source's total it counts
// nothing and answers DelayResources (RFC 24 §5.1): a removal between its
// journal step and its phase 1 lives in memory alone, its guard held, so a
// store that stops committing would otherwise pile them up without end.
//
// decision: every truncate, deallocate, release and clone reserves, a grow
// among them, since only the journal step tells a grow from a cut. A grow so
// answers DelayResources at the cap too, though it leaves nothing in memory.
// Reserve after the size is known if grows are seen refused at the cap.
func (q *journalQueue) reserve() (free func(), err error) {
	if q == nil {
		return func() {}, nil
	}

	l := q.removals

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.slots >= q.sources[removalWork].limits.Total {
		return nil, &vfserr.Delay{Cause: vfserr.DelayResources}
	}

	return l.countSlot(), nil
}

// reserveRebuilt is reserve for a clone rebuilt from what a crash left, which
// is counted past the cap too: its marker or its removal record is already on
// disk, and no caller waits to be told to retry.
func (q *journalQueue) reserveRebuilt() (free func()) {
	if q == nil {
		return func() {}
	}

	q.removals.mu.Lock()
	defer q.removals.mu.Unlock()

	return q.removals.countSlot()
}

// countSlot counts one removal and answers what uncounts it. The caller holds
// l.mu.
func (l *removalLists) countSlot() func() {
	l.slots++

	return sync.OnceFunc(func() {
		l.mu.Lock()
		defer l.mu.Unlock()

		l.slots--
	})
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

	list, kept := l.keep(b, f, removals)
	if list == nil {
		return
	}

	heard := l.pending()

	switch {
	case !kept:
		l.lose(list)
	case heard:
		l.post(removalKeyOf(b, f), list)
	}
}

// pending counts the RemovalPending event of a file just listed, and reports
// false for one a test's seam loses: its list waits for the next rescan.
func (l *removalLists) pending() bool {
	if l.e.losesEvent(eventRemovalPending) {
		return false
	}

	l.offered.Add(1)

	return true
}

// keep puts removals on f's list, one per version, and answers the list. It
// answers no list once the lists or the share ended, and one it did not keep
// for a file that would make more lists than the source holds entries. The
// caller holds mu.
func (l *removalLists) keep(
	b *binding,
	f entity.FileID,
	removals []listedRemoval,
) (list *removalList, kept bool) {
	if l.closed || l.dropped[b.share.Shard] {
		return nil, false
	}

	k := removalKeyOf(b, f)
	list = l.lists[k]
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

		// decision: the record holds no time, so the age of a removal the start
		// or a rescan finds counts from then, and one a share's full room
		// made the engine forget is young again once found. Keep a time in the
		// record if an alarm on the oldest removal is ever late for it.
		r.seen = now
		list.removals = append(list.removals, r)
	}

	if fresh && len(l.lists) >= l.q.sources[removalWork].limits.Total {
		return list, false
	}

	l.lists[k] = list

	return list, true
}

// post posts list's key, as offer does, and counts the removals of a list its
// share's full room made the engine forget. The caller holds mu.
func (l *removalLists) post(k workqueue.Key, list *removalList) bool {
	held, lost := l.offer(k, list)
	if lost {
		l.lose(list)
	}

	return held
}

// lose is forgotten for a list that a rescan's read of the index did not offer,
// and brings the next rescan forward to find it again.
func (l *removalLists) lose(list *removalList) {
	l.forgotten(list)

	select {
	case l.missed <- struct{}{}:
	default:
	}
}

// forgotten counts the removals not done of a list its share has no room for.
//
// decision: a removal lost here is counted until the rescan has read the whole
// index, though a later run of its file finishes it, since the run does not
// know what was lost: the gauge reads too high rather than hide a removal left
// behind. Count by file if a gauge high for that long misleads.
func (l *removalLists) forgotten(list *removalList) {
	shard := list.b.share.Shard
	was := l.lost[shard]
	was.share = list.b.share.ID

	for _, r := range list.removals {
		if r.done {
			continue
		}

		was.all.add(r.seen)
		was.turn.add(r.seen)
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
// backoff until a rescan reads it, and the Bind goes on, where a start refuses
// to serve. The share is one the start was not given, so its journal and its
// index may hold a clone of this node not done, which only a start rebuilds.
// Its batches never run meanwhile: the store refuses them to a caller that
// does not hold the source, so its file waits for a restart, and refusing the
// share would keep every other file of it away too. Withdraw it once a Bind
// rebuilds such a clone, or refuses a share that holds work only a start does.
func (l *removalLists) rebuild(ctx context.Context, b *binding, post func(workqueue.Item)) error {
	shard := b.share.Shard

	l.mu.Lock()
	indexed := l.indexed[shard]
	l.mu.Unlock()

	if !indexed {
		var last entity.FileID // the index lists a file's removals together

		for u, err := range l.e.d.Content.UnfinishedRemovals(
			ctx,
			b.share.ID,
			uint64(shard),
			entity.FileID{},
			entity.JournalVersion{},
		) {
			if err != nil && u.File.IsZero() {
				return fmt.Errorf(
					"engine: list the unfinished removals of share %v: %w",
					b.share.ID,
					err,
				)
			}

			if u.File != last {
				last = u.File
				l.offered.Add(1)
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

// found lists one entry of the index, err why it could not be read.
func (l *removalLists) found(b *binding, u entity.UnfinishedRemoval, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	list, kept := l.keepFound(b, u.File, []foundRemoval{{u, err}})
	if !kept && list != nil {
		l.lose(list)
	}
}

// keepFound is keep for entries of the index. The caller holds mu.
func (l *removalLists) keepFound(
	b *binding,
	f entity.FileID,
	found []foundRemoval,
) (list *removalList, kept bool) {
	removals := make([]listedRemoval, len(found))
	for i, u := range found {
		removals[i] = listedOf(u.UnfinishedRemoval, u.err)
	}

	return l.keep(b, f, removals)
}

// listedOf is u as a list holds it, err why its entry could not be read.
func listedOf(u entity.UnfinishedRemoval, err error) listedRemoval {
	r := listedRemoval{
		version: u.Version,
		kind:    u.Removal.Kind,
		done:    u.Removal.Done,
	}

	if err != nil {
		r.bad = fmt.Errorf("engine: the unfinished removal at version %x: %w", u.Version, err)
	}

	return r
}

// unread is the versions of the list's entries that could not be read, and why
// the first of them could not. The caller holds the lists' lock.
func (r *removalList) unread() (versions []entity.JournalVersion, why error) {
	for _, x := range r.removals {
		if x.bad == nil {
			continue
		}

		if why == nil {
			why = x.bad
		}

		versions = append(versions, x.version)
	}

	return versions, why
}

// admit records that shard is a tenant of the removal source. A Rebuild's post
// answers nothing: the sweep that follows finds what the source refused.
func (l *removalLists) admit(shard entity.ShardID) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.admitted[shard] = true
}

// begun tells whoever waits for the next run that one began.
func (l *removalLists) begun() {
	l.mu.Lock()
	defer l.mu.Unlock()

	close(l.next)
	l.next = make(chan struct{})
}

// run is one run of the file of key k: its obligations, then the batches its
// removals have left and the prune of their records.
//
// A file with nothing listed answers Done, as one whose last run finished
// what a later post was for. So does a file whose share is unbound, with its
// list kept: the share's Drop ends it.
//
// decision: when one part of a run advances and another fails, the run
// answers Done and the file runs again at once: the failure is neither counted
// nor cleared, so a part that only fails still stalls once it runs alone.
// Count it if a file is found to advance forever beside a failing part.
func (l *removalLists) run(ctx context.Context, k workqueue.Key) workqueue.Outcome {
	l.begun()

	l.mu.Lock()

	list := l.lists[k]
	if list == nil || l.closed {
		l.mu.Unlock()

		return workqueue.Done
	}

	shut := list.b.gate.isShut()
	todo := slices.Clone(list.obligations)
	l.mu.Unlock()

	if shut {
		todo = slices.DeleteFunc(todo, func(o *obligation) bool {
			return !o.ofClone()
		})
	}

	s := l.runObligations(ctx, list, todo)

	if !shut {
		s.durable, s.kind, s.why = l.runRemovals(ctx, list)
		s.advanced = s.advanced || s.durable == itemAdvanced
		s.retry = s.retry || s.durable == itemRetry || s.durable == itemRetryUncounted
	}

	return l.settle(k, list, s)
}

// runRemovals is one run of the removals the store holds of list's file, kind
// that of the one it worked on, and why what its failure waits on, nil when
// only its retry.
//
// It holds no clone's source, so the store refuses it every clone not done:
// the one this node runs is its own obligation's, and any other waits for a
// restart, the file stalled on it once the removals older than it are done.
//
// decision: a file a clone is being copied into answers no failure: the
// store's Resume would refuse the clone, which this run does not hold, and
// count a failure. It runs again at its backoff, at most removalRetryMax after
// the clone ends by default, and the clone's own hold, listed meanwhile, waits
// for that run too: a clone right after a truncate of its destination may
// answer a second or two late. Post the file from the clone's end instead if
// that wait shows.
func (l *removalLists) runRemovals(
	ctx context.Context,
	list *removalList,
) (a answer, kind entity.RemovalKind, why error) {
	l.mu.Lock()
	newest, kind, pending := list.left()
	unread, bad := list.unread()
	none, owes := len(list.removals) == 0, len(list.obligations) > 0
	l.mu.Unlock()

	if none {
		return itemDone, kind, nil
	}

	ctx, end := l.span(ctx, kind)
	defer end(nil)

	defer l.steps.Add(1)

	finish, ok := l.e.beginResume(list.f)
	if !ok && owes {
		return itemDone, kind, nil
	}

	if !ok {
		return itemRetryUncounted, kind, nil
	}

	advanced, err := l.resume(ctx, list, newest, pending)

	finish()

	clean := err == nil
	if clean && bad != nil {
		advanced, err = false, bad
	}

	if err != nil && runEnded(ctx) {
		return itemRetryUncounted, kind, nil
	}

	why = bad
	if errors.Is(err, entity.ErrCloneNotHeld) {
		kind, why = entity.RemoveClone, errCloneNotRebuilt
	}

	res, a := phase2Result(advanced, err)
	l.runs[res].Add(1)

	l.mu.Lock()
	defer l.mu.Unlock()

	// An entry that cannot be read fails until a rescan reads it, whatever
	// the file's other removals come to.
	if bad == nil && a != itemRetry {
		l.clear(list, &list.streak)
	}

	// One a rescan read while this ran was not there for the batches to do.
	if clean {
		list.removals = slices.DeleteFunc(list.removals, func(r listedRemoval) bool {
			return !newest.Less(r.version) && !slices.Contains(unread, r.version)
		})
	}

	return a, kind, why
}

// span begins the span of one part of a run, whose store calls name the lists'
// owner.
func (l *removalLists) span(
	ctx context.Context,
	kind entity.RemovalKind,
) (context.Context, func(error)) {
	return l.e.d.Tracer(withOwner(ctx, l.owner), "engine.removal_batch",
		slog.String("kind", kind.String()))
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
		if advanced, err = l.e.d.Content.Resume(
			ctx,
			share,
			list.f,
			entity.JournalVersion{},
		); err != nil {
			return advanced, err
		}
	}

	return advanced, l.e.d.Content.PruneRemovals(ctx, share, list.f, newest)
}

// owes reports whether the removal at version v is an obligation of the list.
// The caller holds the lists' lock.
func (r *removalList) owes(v entity.JournalVersion) bool {
	return slices.ContainsFunc(r.obligations, func(o *obligation) bool { return o.version == v })
}

// settling is what the parts of one run came to.
type settling struct {
	advanced bool // a part came further and has more to do now
	left     bool // the run's time ended before a part began
	retry    bool // a part is to be tried again
	failed   []*obligation
	// durable is what the removals the store holds answered, zero when they
	// did not run, kind that of the one they worked on, and why what a failure
	// of theirs waits on.
	durable answer
	kind    entity.RemovalKind
	why     error
}

// settle answers the outcome of a run of list: Done with the key posted again
// when a part advanced and has more to do, so it waits no backoff; Retry when a
// part is to be tried again, removal_stalled at its fifth failure in a row; Done
// with the key posted again when the run's time left a part out; else Done.
//
// A part left out is no progress, so it never hides a failure: it waits for
// the retry, uncounted.
//
// The post here marks the key while it runs, so the file keeps its place when
// its share's room is full; the one in after is for a tenant past its room,
// which loses the mark with the key.
func (l *removalLists) settle(k workqueue.Key, list *removalList, s settling) workqueue.Outcome {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(list.obligations) == 0 && len(list.removals) == 0 {
		l.forget(k, list)

		return workqueue.Done
	}

	if s.advanced || s.left && !s.retry {
		l.post(k, list)

		return workqueue.Done
	}

	for _, o := range s.failed {
		l.fail(o, &o.streak, list, o.kind, o.why)
	}

	if s.durable == itemRetry {
		why := ""
		if s.why != nil {
			why = s.why.Error()
		}

		l.fail(list, &list.streak, list, s.kind, why)
	}

	if s.retry {
		return workqueue.Retry
	}

	return workqueue.Done
}

// fail counts one more failure of part, an obligation of list or list itself
// for its removals, and raises removal_stalled at the fifth; each failure
// after it brings the condition's kind and reason up to date. The caller holds
// mu.
func (l *removalLists) fail(
	part any,
	s *streak,
	list *removalList,
	kind entity.RemovalKind,
	why string,
) {
	if s.fails == 0 {
		s.since = l.e.d.Clock.Elapsed()
	}

	s.fails++

	if s.fails < stallAfter {
		return
	}

	s.stalled = true

	if why == "" {
		why = stallCause
	}

	of := "file " + list.f.String()
	if kind != 0 {
		of += ", kind " + kind.String()
	}

	l.e.raiseCondition(condKey{conditionRemovalStalled, part}, raising{
		Condition: Condition{
			Name:    conditionRemovalStalled,
			Subject: Subject{Scope: ScopeShare, ID: list.b.share.ID.String()},
			Cause:   errRemovalStalled,
			Detail:  of + ": " + why,
		},
		level: stallLevel(kind),
		held:  l.e.d.Clock.Elapsed() - s.since,
		attrs: []any{"file", list.f, "kind", kind},
	})
}

// clear ends part's failures in a row, and its removal_stalled. The caller
// holds mu.
func (l *removalLists) clear(part any, s *streak) {
	s.fails = 0

	if s.stalled {
		s.stalled = false

		l.e.clearCondition(condKey{conditionRemovalStalled, part})
	}
}

// forget takes list off: its work is finished, or left to a rescan or to the
// next start. The caller holds mu.
func (l *removalLists) forget(k workqueue.Key, list *removalList) {
	delete(l.lists, k)
	delete(l.refused[list.b.share.Shard], k)
	l.clear(list, &list.streak)
	l.e.fence.forget(l.owner, list.f)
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
// takes none of it again. It answers the files that owed memory something:
// their guards are Drop's to free.
func (q *journalQueue) dropRemovals(b *binding) []entity.FileID {
	if q == nil {
		return nil
	}

	l, shard := q.removals, b.share.Shard

	var (
		files []entity.FileID
		owed  []*obligation
	)

	l.mu.Lock()

	l.dropped[shard] = true

	for k, list := range l.lists {
		if shardOf(k.Tenant) != shard {
			continue
		}

		if len(list.obligations) > 0 {
			files = append(files, list.f)
			owed = append(owed, l.disown(list)...)
		}

		l.forget(k, list)
	}

	delete(l.lost, shard)
	delete(l.refused, shard)
	delete(l.swept, shard)
	delete(l.marks, shard)
	delete(l.admitted, shard)
	l.mu.Unlock()

	for _, o := range owed {
		o.finish()
	}

	return files
}

// disown takes list's obligations off it, for the caller to end each once. The
// caller holds mu.
func (l *removalLists) disown(list *removalList) []*obligation {
	owed := list.obligations
	list.obligations = nil

	for _, o := range owed {
		l.clear(o, &o.streak)
	}

	return owed
}

// close takes no removal work from then on, so a run that has not begun does
// nothing, and ends the context of what runs outside the source.
func (l *removalLists) close() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.closed = true
	l.cancel()
}

// endAll ends every list left, once no run is in flight, then releases the
// self-fence's owner: a stopped owner fails no more. It reports false when b
// ended first, the obligations not ended yet kept for the next stop.
//
// decision: the ends run one at a time and b is looked at before each, since a
// clone's end releases its hold within the conflict bound and not within b's.
// The last one begun may so end one conflict bound past the stop's. Pass b to
// the ends if that shows.
func (l *removalLists) endAll(b *stopBound) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for k, list := range l.lists {
		for len(list.obligations) > 0 {
			if b.over() {
				return false
			}

			o := list.obligations[0]
			list.obligations = list.obligations[1:]

			l.clear(o, &o.streak)

			l.mu.Unlock()
			o.finish()
			l.mu.Lock()
		}

		l.forget(k, list)
	}

	l.e.fence.release(l.owner)

	return true
}

// removalFiguresOf is the removals not done of each share on the lists: its
// obligations, and those a share's full room made the engine forget, included.
// One both listed and owed to memory, as a rescan lists a clone still running,
// is counted once.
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
			if !r.done && !list.owes(r.version) {
				f.pending++
				f.oldest = max(f.oldest, now.Sub(r.seen))
			}
		}

		for _, o := range list.obligations {
			f.pending++
			f.oldest = max(f.oldest, now.Sub(o.queued))
		}

		out[list.b.share.ID] = f
	}

	for _, lost := range l.lost {
		if lost.all.count == 0 {
			continue
		}

		f := out[lost.share]
		f.pending += lost.all.count
		f.oldest = max(f.oldest, now.Sub(lost.all.oldest))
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
// caller registered its clone on f has ended: it does not hold the clone's
// source, so the store would refuse it the clone and it would count a failure.
// None begins while the clone is registered.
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
