package workqueue

import (
	"cmp"
	"container/heap"
	"context"
	"slices"
	"time"
)

// entry is a key's one entry, pending or running; an absent key has none.
type entry struct {
	item    Item
	due     time.Duration // on the clock's Elapsed
	seq     uint64        // the post that made it pending: orders one due time
	running bool
	redo    bool // posted while running: pending again once its run reports
	held    bool // pending, its key still in a cancelled tenant's run: not dispatched
	index   int  // its place in its tenant's heap while pending
}

// row is the part of a tenant's Stats its runs carry on past a cancel. A tenant
// added back while one of them is in flight takes the same row.
type row struct {
	dropped  uint64 // posts refused for want of room, and entries evicted
	runs     int    // runs in flight, a cancelled tenant's too
	lastDone time.Time
}

// tenant is one tenant's entries within its source.
type tenant struct {
	*row

	id        TenantID
	conf      Tenant // stored for the backoff and the shares that read it
	entries   map[Key]*entry
	due       dueHeap         // the pending entries but the held ones, earliest due first
	held      dueHeap         // the held ones
	room      int             // its reservation: the entries it may have
	ctx       context.Context // its Runs' and its Rebuild's
	stop      context.CancelFunc
	cancelled bool // for good: SetTenant adds it back as a new tenant
}

// post applies a post to its key, as §6.1.1's state table says: an absent key
// becomes pending, a pending one keeps the earlier due time, a running one is
// marked to run again. held says a cancelled tenant's run still has the key. It
// reports false for an absent key past the reservation, dropped and counted.
//
// ponytail: the state table is checked by a table test, not by a model: one
// entry per key is the property a model target would check (RFC 8 §15.3). Add
// the target when a table check misses a bug a random input would have found.
func (t *tenant) post(it Item, due time.Duration, seq uint64, held bool) bool {
	e := t.entries[it.Key]

	switch {
	case e == nil && len(t.entries) >= t.room:
		t.dropped++

		return false
	case e == nil:
		e = &entry{
			item: it,
			due:  due,
			seq:  seq,
			held: held,
		}
		t.entries[it.Key] = e
		heap.Push(t.heapOf(e), e)
	case e.running:
		e.redo = true
	case due < e.due:
		e.due, e.item.NotBefore = due, it.NotBefore
		heap.Fix(t.heapOf(e), e.index)
	}

	return true
}

// heapOf returns the heap a pending entry is in.
func (t *tenant) heapOf(e *entry) *dueHeap {
	if e.held {
		return &t.held
	}

	return &t.due
}

// free lets k's entry, if it was held, be dispatched once due.
func (t *tenant) free(k Key) {
	e := t.entries[k]
	if e == nil || !e.held {
		return
	}

	heap.Remove(&t.held, e.index)
	e.held = false
	heap.Push(&t.due, e)
}

// evict drops the entries past the reservation, the latest due first. An entry
// in a run stays until its item reports: see settle.
//
// ponytail: it sorts every pending entry under the scheduler's lock, about
// 100 ms of CPU to halve a tenant of 131,072 entries, and only when a
// reservation shrinks. Every tenant added to a full source pays that sort for
// each tenant it shrinks, however few entries it drops. Select the entries to
// drop without a full sort if a profile shows posts waiting on it.
func (t *tenant) evict() {
	over := len(t.entries) - t.room
	if over <= 0 {
		return
	}

	pending := slices.Concat(t.due, t.held)
	slices.SortFunc(pending, func(a, b *entry) int {
		return cmp.Or(cmp.Compare(b.due, a.due), cmp.Compare(b.seq, a.seq))
	})

	for _, e := range pending[:min(over, len(pending))] {
		heap.Remove(t.heapOf(e), e.index)
		delete(t.entries, e.item.Key)
		t.dropped++
	}
}

// take removes up to n entries due by now, earliest first, and marks them
// running.
func (t *tenant) take(now time.Duration, n int) []*entry {
	var out []*entry

	for len(out) < n && len(t.due) > 0 && t.due[0].due <= now {
		e, _ := heap.Pop(&t.due).(*entry)
		e.running = true
		out = append(out, e)
	}

	return out
}

// settle moves a key whose run reported: to absent, or to pending at once if a
// post marked it while it ran. A tenant with more entries than its reservation
// lets the key go instead, its mark dropped and counted.
func (t *tenant) settle(e *entry, now time.Duration, seq uint64) {
	e.running = false

	over := len(t.entries) > t.room
	if e.redo && over {
		t.dropped++
	}

	if !e.redo || over {
		delete(t.entries, e.item.Key)

		return
	}

	e.redo, e.due, e.seq = false, now, seq
	heap.Push(&t.due, e)
}

// dueHeap orders pending entries by due time, then by post.
type dueHeap []*entry

func (h dueHeap) Len() int {
	return len(h)
}

func (h dueHeap) Less(i, j int) bool {
	if h[i].due != h[j].due {
		return h[i].due < h[j].due
	}

	return h[i].seq < h[j].seq
}

func (h dueHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *dueHeap) Push(x any) {
	e, _ := x.(*entry)
	e.index = len(*h)
	*h = append(*h, e)
}

func (h *dueHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]

	return e
}
