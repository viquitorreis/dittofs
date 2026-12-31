package engine

import (
	"bytes"
	"cmp"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

const (
	// rescanRead is the most entries one read of the unfinished-removal index
	// takes: a page of the store, so one transaction.
	rescanRead = 256
	// rescanUnset is the time between two rescans before the first Apply.
	rescanUnset = time.Minute
)

// rescanMark is an entry of a shard's unfinished-removal index, the last one a
// rescan is done with. The zero mark is the start of the index, and a zero
// version is before the file's first entry.
type rescanMark struct {
	file    entity.FileID
	version entity.JournalVersion
}

// compare orders marks as the index does.
func (m rescanMark) compare(o rescanMark) int {
	return cmp.Or(bytes.Compare(m.file[:], o.file[:]), m.version.Compare(o.version))
}

// foundRemoval is one entry of the index, with why it could not be read.
type foundRemoval struct {
	entity.UnfinishedRemoval
	err error
}

// serve starts the scheduler, the age tick and the rescan of the removals, once
// every share known so far is in. The caller claimed q.
func (q *journalQueue) serve() {
	q.sched.Start()
	q.startTick()
	q.e.retrying.wg.Add(1)

	go q.removals.rescanLoop(q.e.d.Clock.Elapsed())
}

// rescanLoop posts the journal's unfinished removals again every
// removal.rescan, counted from the end of the last rescan, until the lists
// close, and the engine joins it with its retries. The first comes one period
// after since: the start posted what the index held. New settings move the
// next one, and never put it off by being applied. A removal a share's full
// room made the engine forget brings it forward, to offload.retry_min after
// the last one, so a room that stays full is not read for over and over.
func (l *removalLists) rescanLoop(since time.Duration) {
	defer l.e.retrying.wg.Done()

	missed := false

	for {
		if l.ctx.Err() != nil {
			return
		}

		left := since + l.e.rescanEvery(missed) - l.e.d.Clock.Elapsed()
		if left > 0 {
			select {
			case <-l.ctx.Done():
				return
			case <-l.applied:
			case <-l.missed:
				missed = true
			case <-l.e.d.Clock.After(left):
			}

			continue
		}

		l.rescan()

		missed = false
		since = l.e.d.Clock.Elapsed()
	}
}

// rescanEvery is the time from one rescan to the next in the settings last
// applied: removal.rescan, or offload.retry_min when shorter and a removal was
// missed.
//
// decision: a missed removal does not start a rescan at once. A share whose
// room stays full refuses one at every truncate, and each would read the index
// again for nothing. Rescan at once if a removal waiting offload.retry_min for
// the room just given back is seen to hold space a client needs.
//
// decision: a rescan that stopped at a full room does not bring the next one
// forward either, so after a storm of deletes a share gets back one room of
// removals per removal.rescan, however fast the room empties. Come again after
// offload.retry_min when the rescan listed something new, if the deletion-storm
// benchmark shows the space coming back too late.
func (e *Engine) rescanEvery(missed bool) time.Duration {
	s := e.settings.Load()

	switch {
	case s == nil:
		return rescanUnset
	case missed:
		return min(s.OffloadRetryMin, s.RemovalRescan)
	default:
		return s.RemovalRescan
	}
}

// rescan reads again the entries that could not be read, posts again every list
// and then, shard by shard, the files of the index from where the last rescan
// stopped, so a removal a share's full room made the engine forget is not left
// to the next start (RFC 8 §6.1).
//
// decision: a queue whose every place is held by files that keep failing
// refuses each rescan at the same file, and what is behind it waits until one
// of them ends: a file listed is never put aside for one that is not. Give
// the place of a stalled file away if a share is found stuck so.
func (l *removalLists) rescan() {
	for _, list := range l.unreadLists() {
		l.reread(list)
	}

	for _, shard := range l.repost() {
		if b := l.q.bindingOf(shard); b != nil {
			l.rescanShard(b)
		}
	}
}

// unreadLists is the lists of the shares served with an entry that could not be
// read.
func (l *removalLists) unreadLists() []*removalList {
	l.mu.Lock()
	defer l.mu.Unlock()

	var lists []*removalList

	for _, list := range l.lists {
		if _, why := list.unread(); why != nil && !list.b.gate.isShut() {
			lists = append(lists, list)
		}
	}

	return lists
}

// reread reads again the entries of list that could not be read. One that
// reads is a removal as any other, and one gone from the index leaves the
// list. Once none is left unread the file's failures and its removal_stalled
// clear: they were of what could not be read.
//
// The read holds no lock, so it may miss a removal listed meanwhile: it says
// something only of the entries unread as it began, which no transaction
// writes again. One that fails, or meets a key that does not decode, which may
// be of this file, says nothing.
func (l *removalLists) reread(list *removalList) {
	l.mu.Lock()
	versions, _ := list.unread()
	l.mu.Unlock()

	found, err := l.readFile(list)
	if err != nil {
		if l.ctx.Err() == nil {
			l.e.d.Logger.Warn("unfinished removals of a file not read again",
				"share", list.b.share.ID, "file", list.f, "err", err)
		}

		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// The file may have a new list since, or none.
	if l.lists[removalKeyOf(list.b, list.f)] != list {
		return
	}

	list.removals = slices.DeleteFunc(list.removals, func(r listedRemoval) bool {
		_, ok := found[r.version]

		return !ok && slices.Contains(versions, r.version)
	})

	for i, r := range list.removals {
		if slices.Contains(versions, r.version) {
			list.removals[i] = found[r.version]
			list.removals[i].seen = r.seen
		}
	}

	if _, why := list.unread(); why == nil {
		l.clear(list, &list.streak)
	}
}

// readFile reads the entries of the index of list's file, by version, within
// the conflict bound and with no lock held.
func (l *removalLists) readFile(
	list *removalList,
) (map[entity.JournalVersion]listedRemoval, error) {
	ctx, cancel := l.e.bounded(l.ctx)
	defer cancel()

	found := map[entity.JournalVersion]listedRemoval{}

	for u, err := range l.e.d.Content.UnfinishedRemovals(
		ctx,
		list.b.share.ID,
		uint64(list.b.share.Shard),
		list.f,
		entity.JournalVersion{},
	) {
		if err != nil && u.File.IsZero() {
			return nil, err
		}

		if u.File != list.f {
			break
		}

		found[u.Version] = listedOf(u, err)
	}

	return found, nil
}

// repost posts every list again, those that owe memory something first, and
// answers the shards whose index is to be read.
func (l *removalLists) repost() []entity.ShardID {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return nil
	}

	for _, owing := range []bool{true, false} {
		for k, list := range l.lists {
			if len(list.obligations) > 0 == owing {
				l.post(k, list)
			}
		}
	}

	return slices.Sorted(maps.Keys(l.admitted))
}

// rescanShard goes on through the index of b's shard from its mark, back to
// the start once past the end, until the queue refuses a file or the whole
// index was read once. A read that fails says nothing of what it did not
// answer, so the shard waits for the next rescan with its mark as it was.
func (l *removalLists) rescanShard(b *binding) {
	l.mu.Lock()
	from := l.marks[b.share.Shard]
	l.mu.Unlock()

	at, around := from, from == rescanMark{}

	for {
		if at == (rescanMark{}) {
			l.beginTurn(b)
		}

		found, end, err := l.readIndex(b, at)
		if err != nil {
			if l.ctx.Err() == nil {
				l.e.d.Logger.Warn("unfinished removals not read again",
					"share", b.share.ID, "err", err)
			}

			return
		}

		if !l.offerFound(b, found, end) {
			return
		}

		if len(found) > 0 {
			last := found[len(found)-1]
			at = rescanMark{file: last.File, version: last.Version}
		}

		switch {
		case end && around:
			return
		case end:
			at, around = rescanMark{}, true
		case around && from != rescanMark{} && at.compare(from) >= 0:
			return
		}
	}
}

// beginTurn has the losses of b's shard counted anew, for a read from the start
// of its index.
func (l *removalLists) beginTurn(b *binding) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if lost, ok := l.lost[b.share.Shard]; ok {
		lost.turn = lostCount{}
		l.lost[b.share.Shard] = lost
	}
}

// readIndex reads up to rescanRead entries of the index of b's shard after at,
// within the conflict bound and with no lock held, and whether they are its
// last.
//
// An entry whose key does not decode is stepped past: nobody can name its
// file. A start of the engine refuses to serve on it, and a runtime Bind
// answers an error.
func (l *removalLists) readIndex(
	b *binding,
	at rescanMark,
) (found []foundRemoval, end bool, err error) {
	ctx, cancel := l.e.bounded(l.ctx)
	defer cancel()

	for u, err := range l.e.d.Content.UnfinishedRemovals(
		ctx,
		b.share.ID,
		uint64(b.share.Shard),
		at.file,
		at.version,
	) {
		switch {
		case errors.Is(err, entity.ErrRemovalKeyUnread):
			l.e.d.Logger.Error("unfinished removal skipped", "share", b.share.ID, "err", err)

			continue
		case err != nil && u.File.IsZero():
			return nil, false, err
		}

		found = append(found, foundRemoval{UnfinishedRemoval: u, err: err})

		if len(found) == rescanRead {
			return found, false, nil
		}
	}

	return found, true, nil
}

// offerFound lists what a read of the index of b's shard found and posts its
// files, and moves the shard's mark past them, or to the start when they are
// the index's last. It reports false when the shard's rescan is over: the
// share ended, or the queue refused a file. The mark then stays before that
// file's first entry, since a refused file keeps no list, the entries an
// earlier read put on it included.
func (l *removalLists) offerFound(b *binding, found []foundRemoval, end bool) bool {
	shard := b.share.Shard

	l.mu.Lock()
	defer l.mu.Unlock()

	if b.gate.isShut() {
		return false
	}

	for len(found) > 0 {
		f := found[0].File

		n := slices.IndexFunc(found, func(x foundRemoval) bool { return x.File != f })
		if n < 0 {
			n = len(found)
		}

		if !l.offerFile(b, f, found[:n]) {
			l.marks[shard] = rescanMark{file: f}

			return false
		}

		l.marks[shard] = rescanMark{file: f, version: found[n-1].Version}
		found = found[n:]
	}

	if end {
		l.marks[shard] = rescanMark{}

		// Every entry since the start of the index is on a list, so only what
		// was lost since that start may still be on none.
		if lost, ok := l.lost[shard]; ok {
			lost.all = lost.turn
			l.lost[shard] = lost
		}
	}

	return true
}

// offerFile lists the entries found of file f and posts it, and reports
// whether the queue holds it. Only a file that had a list is counted as lost
// when refused: any other was not listed before either. The caller holds mu.
func (l *removalLists) offerFile(b *binding, f entity.FileID, found []foundRemoval) bool {
	k := removalKeyOf(b, f)
	known := l.lists[k] != nil

	list, kept := l.keepFound(b, f, found)
	if list != nil {
		l.offered.Add(1)
	}

	if !kept {
		return false
	}

	held, lost := l.offer(k, list)
	if lost && known {
		l.forgotten(list)
	}

	return held
}

// offer posts list's key and reports whether the queue holds it. A list with an
// obligation is kept when the queue refuses it, to be posted again; so is one
// whose share is no tenant yet, which the add posts. Any other refused for
// its share's full room is dropped, which lost reports: the store holds every
// removal on it, and a rescan lists them again. A list whose run would do
// nothing is not posted. The caller holds mu.
//
// decision: a post of a file in backoff waits for its retry, at most
// removalRetryMax by default, and does not bring it forward: only the queue
// spaces the attempts of a failing file. Run it at once if that wait shows.
func (l *removalLists) offer(k workqueue.Key, list *removalList) (held, lost bool) {
	if !list.postable() {
		return false, false
	}

	shard := list.b.share.Shard

	if l.q.post(removalWork, k) {
		delete(l.refused[shard], k)

		return true, false
	}

	switch {
	case len(list.obligations) > 0:
		if l.refused[shard] == nil {
			l.refused[shard] = map[workqueue.Key]bool{}
		}

		l.refused[shard][k] = true
	case l.admitted[shard]:
		l.forget(k, list)

		return false, true
	}

	return false, false
}
