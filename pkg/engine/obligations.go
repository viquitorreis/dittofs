package engine

import (
	"context"
	"errors"
	"slices"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// isDropped reports whether Drop ended the removal work of b's share.
func (q *journalQueue) isDropped(b *binding) bool {
	if q == nil {
		return false
	}

	q.removals.mu.Lock()
	defer q.removals.mu.Unlock()

	return q.removals.dropped[b.share.Shard]
}

// removalCtx is the context of removal work outside a run: it ends when Close
// ends the lists, and names the owner whose later runs retry what fails.
func (q *journalQueue) removalCtx() context.Context {
	if q == nil {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		return ctx
	}

	return q.removals.ctx
}

// countRun counts one phase-2 run's result.
func (q *journalQueue) countRun(res runResult) {
	if q != nil {
		q.removals.runs[res].Add(1)
	}
}

// addObligation lists o and posts its file. Once the lists or its share ended,
// or for the nil q of a journal whose work has stopped, it ends o at once.
func (q *journalQueue) addObligation(o *obligation) {
	if q == nil || !q.removals.oblige(o) {
		o.finish()
	}
}

// finish ends o, which no list holds any more.
func (o *obligation) finish() {
	if o.end != nil {
		o.end()
	}
}

// oblige puts o on its file's list, in the order of the removals' versions,
// and posts the file. It reports false once the lists or the share ended.
//
// decision: the count of lists the source allows never refuses an obligation:
// only memory knows it, where the store holds every removal of a list.
func (l *removalLists) oblige(o *obligation) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed || l.dropped[o.b.share.Shard] {
		return false
	}

	k := removalKeyOf(o.b, o.f)

	list := l.lists[k]
	if list == nil {
		list = &removalList{
			b: o.b,
			f: o.f,
		}
		l.lists[k] = list
	}

	o.queued = l.e.d.Clock.Now()

	at := len(list.obligations)
	if !o.version.IsZero() {
		at = slices.IndexFunc(list.obligations, func(x *obligation) bool {
			return x.version.IsZero() || o.version.Less(x.version)
		})
		if at < 0 {
			at = len(list.obligations)
		}
	}

	list.obligations = slices.Insert(list.obligations, at, o)

	if l.pending() {
		l.post(k, list)
	}

	return true
}

// postable reports whether a run of list would do anything: once its share is
// unbound, only a clone's work goes on, since Unbind waits for it. The caller
// holds the lists' lock.
func (r *removalList) postable() bool {
	return !r.b.gate.isShut() || slices.ContainsFunc(r.obligations, (*obligation).ofClone)
}

// ofClone reports whether o is the work of a clone.
func (o *obligation) ofClone() bool {
	return o.kind == entity.RemoveClone
}

// runObligations runs what list's file owes memory, the oldest removal first,
// each settled as it returns.
//
// Past the time a run may start work in, the rest is left to the next run, so
// a file that owes much never has its run cut. The first always starts.
func (l *removalLists) runObligations(
	ctx context.Context,
	list *removalList,
	todo []*obligation,
) (s settling) {
	over := l.e.runTime()

	for i, o := range todo {
		if i > 0 && over() {
			s.left = true

			return s
		}

		a := l.runObligation(ctx, o)

		if a == itemRetry && runEnded(ctx) {
			a = itemRetryUncounted
		}

		switch a {
		case itemAdvanced, itemGoesOn:
			s.advanced = true
		case itemRetry:
			s.retry = true
			s.failed = append(s.failed, o)
		case itemRetryUncounted:
			s.retry = true
		}

		l.settled(list, o, a)
		l.steps.Add(1)
	}

	return s
}

// runEnded reports that ctx, a run's, was ended by the stop or by its share's
// Drop, which is no failure of what it ran. The end of its time is one: a
// store that hangs past it is what removal_stalled is for.
func runEnded(ctx context.Context) bool {
	return callerEnded(ctx) && !errors.Is(context.Cause(ctx), context.DeadlineExceeded)
}

// runObligation is one run of o, in its own span.
func (l *removalLists) runObligation(ctx context.Context, o *obligation) answer {
	ctx, end := l.span(ctx, o.kind)
	defer end(nil)

	return o.run(ctx)
}

// settled applies what a run of o answered, but a failure, which is counted
// once the whole run is known.
func (l *removalLists) settled(list *removalList, o *obligation, a answer) {
	l.mu.Lock()
	defer l.mu.Unlock()

	switch a {
	case itemDone:
		l.clear(o, &o.streak)

		list.obligations = slices.DeleteFunc(list.obligations, func(x *obligation) bool {
			return x == o
		})
	case itemAdvanced:
		l.clear(o, &o.streak)
	}
}

// after is called once the run of key k reported. A tenant past its room lets
// go of a key as its run ends, so a file with work left is posted again; then
// the lists refused for a share's full room are, for the room the run left.
//
// decision: a refused file is not posted on a timer of its own. It waits for a
// run of its share to end, for the shares of the queue to change or for the
// next rescan, whichever is first. A run that fails keeps its place, so while
// files that only fail fill the share's room, the refused one waits for one of
// them to go on, or for a restart: its guard stays held and its caller waits to
// its own deadline. Post the refused files first when a failed run ends if a
// share is ever found full of failing files.
func (l *removalLists) after(k workqueue.Key) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return
	}

	if list := l.lists[k]; list != nil {
		l.post(k, list)
	}

	shard := shardOf(k.Tenant)

	for k := range l.refused[shard] {
		if list := l.lists[k]; list.postable() && !l.post(k, list) {
			return
		}
	}
}

// sweep posts again what a change of the journal's shares made the queue
// refuse or let go: a share added shrinks the room of the others, one dropped
// widens it. Only a share with something refused, or whose count of dropped
// keys moved since its last sweep, is looked at.
func (l *removalLists) sweep() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return
	}

	stats := l.q.sched.Stats(l.q.sources[removalWork].id)
	due := map[entity.ShardID]bool{}

	for shard := range l.admitted {
		// Kept as read before the posts below, so one refused now is looked
		// at again by the next sweep.
		if n := stats[tenantOf(shard)].Dropped; n != l.swept[shard] {
			l.swept[shard] = n
			due[shard] = true
		}

		for k := range l.refused[shard] {
			due[shard] = due[shard] || l.lists[k].postable()
		}
	}

	if len(due) == 0 {
		return
	}

	for k, list := range l.lists {
		if due[shardOf(k.Tenant)] {
			l.post(k, list)
		}
	}
}
