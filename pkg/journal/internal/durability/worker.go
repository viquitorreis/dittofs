package durability

import (
	"cmp"
	"context"
	"errors"
	"github.com/cubbit/dittofs/internal/labsync"
	"log/slog"
	"slices"
	"time"

	"github.com/cubbit/dittofs/pkg/journal/internal/core"
	"github.com/cubbit/dittofs/pkg/journal/internal/format"
	"github.com/cubbit/dittofs/pkg/journal/internal/segment"
)

// run is one stream's worker: on each wake it takes the windows of the
// segments that ended, fails their content records and re-appends the rest
// (or, once the journal is read-only, fails every unsynced record of the
// stream), records the losses of the
// corrupt records reads handed it, completes the entries a
// sync covered, stamps the ones it has not seen, issues the sync a waiter asked for
// or the sync bound's timer calls for, and arms the timer, until Stop closes
// done.
func (d *Durability) run(st *stream) {
	defer d.wg.Done()
	var fire <-chan struct{} // the one outstanding timer, nil when none is
	var probes []idleProbe
	for {
		fired := false
		if len(probes) > 0 {
			// A probe waits for this worker to have no ready wake or fired
			// timer; answer it only once none is ready, after processing any
			// that are, and hold until WaitIdle releases the snapshot.
			select {
			case <-d.done:
				return
			case <-st.kick:
			case <-fire:
				fire, fired = nil, true
			default:
				for _, p := range probes {
					close(p.ready)
				}
				for _, p := range probes {
					select {
					case <-p.resume:
					case <-d.done:
						return
					}
				}
				probes = nil
				continue
			}
		} else {
			select {
			case <-d.done:
				return
			case <-st.kick:
			case <-fire:
				fire, fired = nil, true
			case p := <-st.barrier:
				probes = append(probes, p)
				continue
			}
		}
		// The pass's own reading, the stamp Track gives a record while a
		// timer is outstanding: read before anything of the pass, so it is
		// never later than any record the pass goes on to see.
		lab := labsync.On.Load()
		var lt [7]int64
		if lab {
			lt[0] = labsync.Now()
		}
		passNow := d.clock.Elapsed()
		st.mu.Lock()
		st.passAt = max(st.passAt, passNow)
		st.mu.Unlock()
		d.takeWindows(st)
		if d.Admit() != nil {
			d.failReadOnly(st)
		} else {
			d.resolveWindows(st)
		}
		d.reappendStep(st)
		if d.afterHolds != nil {
			d.afterHolds()
		}
		if lab {
			lt[1] = labsync.Now()
		}
		d.drainCorrupt(st)
		if lab {
			lt[2] = labsync.Now()
		}
		d.complete(st)
		if lab {
			lt[3] = labsync.Now()
		}
		d.stamp(st)
		if lab {
			lt[4] = labsync.Now()
		}
		syncsBefore := st.syncs.Load()
		d.syncStep(st, fired)
		if lab {
			lt[5] = labsync.Now()
			f := int64(0)
			if fired {
				f = 1
			}
			st.mu.Lock()
			ledger := int64(len(st.ledger))
			st.mu.Unlock()
			labsync.Add("pass", "", int64(st.no), f, lt[0], lt[1], lt[2], lt[3], lt[4], lt[5], int64(st.syncs.Load()-syncsBefore), ledger)
		}
		if fire == nil {
			fire = d.arm(st)
		}
		if d.afterPass != nil {
			d.afterPass()
		}
		if fired && d.afterFiredPass != nil {
			d.afterFiredPass()
		}
	}
}

// syncStep issues the sync a waiter asked for, or, when the timer fired and the
// oldest uncovered record is past the bound, the bound's sync, with no lock
// held, unless the journal is read-only.
// A failure is recorded against the segment the sync was of, as the stream
// reports it, and is never retried: the segment's tracker froze at the
// failure and will not report it again.
//
// ponytail: a sync covers the whole active segment, so a file that syncs
// often waits for what another writer appended. The cost is bounded by what
// one stream accepts in one sync's latency. Upgrade to a stream of its own for
// a frequently flushing file when a check of mixed durability shows the
// latency rising.
func (d *Durability) syncStep(st *stream, fired bool) {
	var now time.Duration
	if fired {
		now = d.clock.Elapsed()
	}
	st.mu.Lock()
	if d.Admit() != nil {
		// A read-only journal issues no sync, neither one a waiter asked for
		// nor the bound's: every record it would cover is failed, and its
		// failure would overwrite the counters that describe the entering
		// one and end the active segment for nothing.
		st.want = false
		st.wantSync = false
		st.mu.Unlock()
		return
	}
	waiter := st.want && st.wantSync
	if !st.want {
		seen, ok := st.oldestLocked()
		if !fired || !ok || now-seen < core.SyncBound {
			st.mu.Unlock()
			return
		}
	}
	st.want = false
	st.wantSync = false
	st.syncing = true
	// A bound's sync stamps from its own now every record it will not cover,
	// so the next bound's sync falls a whole bound after this one.
	if fired {
		st.passAt = max(st.passAt, now)
	}
	st.mu.Unlock()

	var end func(error)
	if d.tracer != nil {
		_, end = d.tracer(context.Background(), core.SpanSync, slog.Uint64("stream", uint64(st.no)))
	}
	start := d.clock.Elapsed()
	var (
		seg    core.SegmentID
		issued bool
		err    error
	)
	labS := labsync.Now()
	if waiter {
		seg, issued, err = st.s.SyncSegmentForWaiter()
	} else {
		seg, issued, err = st.s.SyncSegment()
	}
	took := d.clock.Elapsed() - start
	if labsync.On.Load() {
		wv, iv := int64(0), int64(0)
		if waiter {
			wv = 1
		}
		if issued {
			iv = 1
		}
		labsync.Add("round", "", int64(st.no), int64(seg), wv, iv, labS, labsync.Now())
	}
	if d.afterSync != nil {
		d.afterSync()
	}

	// The failure's time is read before the lock: the clock is never read
	// under mu.
	var failedAt time.Time
	var failedMono time.Duration
	if issued && err != nil && !errors.Is(err, segment.ErrStreamClosed) && !errors.Is(err, segment.ErrSegmentEnded) {
		failedAt, failedMono = d.clock.Now(), d.clock.Elapsed()
	}

	st.mu.Lock()
	failed := false
	closing := errors.Is(err, segment.ErrStreamClosed)
	ended := errors.Is(err, segment.ErrSegmentEnded)
	switch {
	case closing:
		// The stream closed under the worker: nothing failed, so waiters get
		// core.ErrClosed from check and no failure is counted or recorded.
		st.closed = true
		d.log.Debug("journal sync skipped, stream closed", "stream", st.no)
	case ended:
		// A failed append or seal ended the segment first: no sync was
		// issued for it and nothing new failed, so nothing is counted. Its
		// end event is on its way and takes the window.
		if _, kept := st.failed[seg]; !kept {
			st.ending[seg] = struct{}{}
		}
		d.log.Debug("journal sync skipped, segment ended", "stream", st.no, "segment", seg)
	case !issued:
		// The stream answered without an fsync, as for a sealed segment: no
		// sync was issued, so none is counted as issued or as failed. A
		// refusal still fails the waiters of that segment.
		if err != nil {
			st.failed[seg] = err
			d.log.Debug("journal sync refused, no fsync issued", "stream", st.no, "err", err)
		}
	default:
		st.syncs.Add(1)
		st.sum.Add(int64(took))
		st.buckets[bucketOf(took)].Add(1)
		if err != nil {
			failed = true
			st.failures.Add(1)
			st.lastFail.Store(&failStamp{SyncFailure: SyncFailure{Err: err, At: failedAt}, mono: failedMono})
			st.counted[seg] = struct{}{}
			// The failure belongs to the segment SyncSegment reported, which
			// a roll after the sync cannot move. The first failure of a
			// segment stands.
			if _, dup := st.failed[seg]; !dup {
				st.failed[seg] = err
			}
			d.log.Error("journal sync failed", "stream", st.no, "err", err)
		}
	}
	// The stream is active on the segment synced, so a record of an older
	// segment is no longer the active one's to lead a sync for. The mark only
	// moves forward: it is the newest segment the stream is known to have
	// reached, whether through a Track or a sync, and a segment that holds no
	// tracked record must not hand the lead back to an older segment whose
	// record no sync of the newer one can cover.
	if seg != 0 {
		st.noteSegmentLocked(seg)
		if !st.haveLast || st.segOrder[seg] > st.segOrder[st.lastSeg] {
			st.lastSeg, st.haveLast = seg, true
		}
	}
	st.syncing = false
	d.notifyAll()
	st.mu.Unlock()
	if end != nil {
		end(err)
	}
	if failed {
		// The failed segment takes no further append, not even a seal marker
		// (R13). The failure stands whatever End answers: a failed sync is
		// never retried.
		if eerr := st.s.End(seg, err); eerr != nil && !errors.Is(eerr, segment.ErrStreamClosed) {
			d.log.Error("journal could not end the failed segment", "stream", st.no, "segment", seg, "err", eerr)
		}
	}
}

// bucketOf returns the histogram bucket a sync of duration d falls in.
func bucketOf(d time.Duration) int {
	for i, b := range SyncDurationBounds {
		if d <= b {
			return i
		}
	}
	return len(SyncDurationBounds)
}

// complete drops every covered entry from the ledger: each is marked
// done under its file's append domain, one domain at a time, so a record whose
// sync landed is never dropped in the gap between a writer's append and the
// accounting it does under that same domain. A content record's superseded
// extents stop being retained under the same hold, and the original of a
// re-appended record is registered in the copy table there, before the entry
// is done, so a Sync that returns on the record finds the copy. Corrupt can
// take an uncovered entry out between the steps, which moves the later ones
// down, so each covered entry is found again by its count; Corrupt never takes
// a covered one, so it is always there.
func (d *Durability) complete(st *stream) {
	st.mu.Lock()
	if !st.reported {
		st.mu.Unlock()
		return
	}
	st.reported = false
	st.scratch = st.scratch[:0]
	for i := range st.ledger {
		if e := &st.ledger[i]; !e.done && st.covered(e.w.Loc) {
			st.scratch = append(st.scratch, e.tracked)
		}
	}
	nos := st.scratch
	st.mu.Unlock()
	if len(nos) == 0 {
		return
	}
	labOn := labsync.On.Load()
	var labStart, labLockWait, labLift, labReg int64
	labFiles := map[core.FileID]struct{}{}
	if labOn {
		labStart = labsync.Now()
		defer func() {
			labsync.Add("complete", "", int64(st.no), labStart, labsync.Now(), int64(len(nos)), int64(len(labFiles)), labLockWait, labLift, labReg)
		}()
	}

	for _, no := range nos {
		st.mu.Lock()
		i, ok := st.findLocked(no)
		var w segment.Written
		var orig *copyEntry
		if ok {
			w, orig = st.ledger[i].w, st.ledger[i].original
		}
		st.mu.Unlock()
		if !ok {
			continue
		}
		if orig != nil {
			// The copy is registered with no lock of this layer held, and
			// before the entry is done, so a Sync that returns on the record
			// finds it. Corrupt never takes a covered entry, so the entry is
			// still there when it is marked done below.
			//
			// decision: a re-appended record's original is registered only
			// here, once the new place's sync has completed, never at the
			// append. Between the append and this pass a read that finds
			// the new place corrupt finds no registered copy and drops the
			// record, writing its loss record, although the original may
			// still verify on disk, which RFC 28 §3.3, which loses a record
			// only when no copy verifies and sets no sync condition on that
			// copy, would not drop. The drop is accepted because the record
			// came out of a failed window and has never been acknowledged
			// durable at any point: Sync and WaitDurable return on it only
			// after this pass. Its loss record excludes the original as
			// well at recovery, by sequence number (RFC 1 §3.8), and
			// registerOriginal's contract asks for this order, so the table
			// names a copy only of a record synced at its new place.
			// Overturned by a ruling that the drop of a never-acknowledged
			// record is a loss under RFC 28 §3.3. The cheap upgrade then is
			// for Corrupt to consult the new place's ledger entry, whose
			// original names the verified place before any registration,
			// and serve from it, so the table still never names a copy of
			// an unsynced record; registering at the append is the other way.
			var r0 int64
			if labOn {
				r0 = labsync.Now()
			}
			d.registerOriginal(st, *orig)
			if labOn {
				labReg += labsync.Now() - r0
			}
		}
		var l0 int64
		if labOn {
			labFiles[w.File] = struct{}{}
			l0 = labsync.Now()
		}
		unlock := d.domains.Lock(w.File)
		if labOn {
			l1 := labsync.Now()
			labLockWait += l1 - l0
			l0 = l1
		}
		if isContent(w) {
			// st.mu is not held: the index takes the file's lock and the
			// account is the caller's. The entry is done only after the
			// lift, so a Sync that returns on it sees the lift. The lift's
			// report is gated on the record's own place, the superseder's.
			d.lift(w.File, w.Version, w.Extent, w.Loc)
		}
		if labOn {
			labLift += labsync.Now() - l0
		}
		st.mu.Lock()
		if i, ok := st.findLocked(no); ok {
			st.ledger[i].done = true
		}
		if w.Kind.IsRemoval() {
			st.noteRemovalLocked(w.File, w.Loc, w.Seq)
		}
		st.mu.Unlock()
		unlock()
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	st.removeLocked(func(e *entry) bool { return e.done }, func(e entry) {
		if e.w.Kind == format.KindForget {
			// A forget's final place is what its completion confirms as
			// the identity's durable primary, and the wait may be asked
			// after this entry is gone. Keep the move chain; forget
			// records are few, so the entries stay bounded by them.
			return
		}
		st.forgetMovedLocked(e.w.Loc)
	})
	// A Sync waits for its records to be completed, not only covered.
	d.notifyAll()
	// A held record leaves its hold on the pass after its new place completes,
	// which the step over the holds, run before this one, decides: that pass is
	// asked for now rather than left to the next tick of the sync bound.
	if st.placingLocked() {
		st.wake()
	}
	live := st.live
	clear(live)
	// A segment with a pending window keeps its failure and its synced value.
	for _, w := range st.windows {
		live[w.seg] = struct{}{}
	}
	for i := range st.ledger {
		live[st.ledger[i].w.Loc.Segment] = struct{}{}
	}
	for seg := range st.synced {
		if _, ok := live[seg]; !ok && (!st.haveLast || seg != st.lastSeg) {
			delete(st.synced, seg)
		}
	}
	for seg := range st.failed {
		if _, ok := live[seg]; !ok && (!st.haveLast || seg != st.lastSeg) {
			delete(st.failed, seg)
		}
	}
	for seg := range st.ending {
		if _, ok := live[seg]; !ok {
			delete(st.ending, seg)
		}
	}
}

// findLocked returns the index of the ledger entry whose Track count is no,
// and false when it is gone. The ledger is in Track order. The caller holds
// mu.
func (st *stream) findLocked(no uint64) (int, bool) {
	return slices.BinarySearchFunc(st.ledger, no, func(e entry, no uint64) int { return cmp.Compare(e.tracked, no) })
}

// stamp records when the worker first saw each entry Track left unstamped.
// The clock is read outside mu, and only entries tracked before the read are
// stamped, so such a stamp is never earlier than the record's arrival; an
// entry Track stamped while a timer was outstanding keeps its own, earlier
// one. They are told by their Track count, not by position: Corrupt may take
// an entry out in between.
func (d *Durability) stamp(st *stream) {
	st.mu.Lock()
	upto, more := st.trackedN, st.stamped < len(st.ledger)
	st.mu.Unlock()
	if !more {
		return
	}
	now := d.clock.Elapsed()
	st.mu.Lock()
	i := st.stamped
	for ; i < len(st.ledger) && st.ledger[i].tracked <= upto; i++ {
		if e := &st.ledger[i]; !e.seenSet {
			e.seen, e.seenSet = now, true
		}
	}
	st.stamped = i
	st.mu.Unlock()
}
