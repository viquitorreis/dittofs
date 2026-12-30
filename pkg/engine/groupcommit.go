package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// groupCommit commits the pending existence of one journal's files: one
// batch at a time, on a goroutine of its own, each batch the files due first,
// at most group_commit.max_files of them, synced then committed together.
//
// ponytail: one batch per journal at a time caps existence throughput at one
// transaction chain per journal. Pipeline batches when stability points are
// measured queueing behind one.
type groupCommit struct {
	e *Engine
	j Journal

	mu       sync.Mutex
	due      map[entity.FileID]*dueFile
	inFlight bool          // a batch is between its capture and its return
	closed   bool          // the engine closed: no batch runs, no file is noted
	halted   bool          // the journal's device is lost: no batch runs, no file is noted
	returned chan struct{} // closed, and replaced, each time a batch returns
	nextAt   time.Time     // when the loop's timer fires; zero, none is set
	losses   losses
	failing  map[entity.FileID]*failure
	// wideBackoff is the last backoff after a failure that blamed no file,
	// and wideCap the most files a batch takes after one that timed out;
	// both zero once a batch commits.
	wideBackoff time.Duration
	wideCap     int
	marks       marks
	// round is the cut-off of the group commit under way: the files staged at
	// or before it are taken with it, over as many batches as it needs. Zero
	// between group commits: a failure that blames no file ends one. took is
	// the files its batches took: the sweep takes each once, so a file put
	// back on the due set during the round, as one a batch could not capture,
	// waits for a later group commit unless it is due by itself.
	round time.Time
	took  map[entity.FileID]bool
	// narrow is that only files asked for now started the round: its sweep
	// then commits each file only through its first record no sync covers.
	narrow bool
	// byAge is that a file due by its age, no retry, started the round.
	byAge bool

	wake   chan struct{} // a file became due sooner than the timer, or now
	stop   chan struct{}
	done   chan struct{}
	ctx    context.Context // the batches' context, cancelled at stop
	cancel context.CancelFunc

	removals *removalLoop  // the journal's removal work
	queue    *journalQueue // the journal's work scheduler; nil on a closed one
	stopOnce sync.Once     // the stop is signalled once, however often Close joins it

	cap capState // the journal's refusals: passes running, failing steps, journal_full's figures

	// What a test reads to wait for the loop to go idle: pokes counts every
	// poke; parked, under mu, is that the loop waits, having seen parkSeen
	// pokes, with parkTimer armed; parkedCh, made by a waiter, is closed at
	// the next park.
	pokes     atomic.Uint64
	parked    bool
	parkSeen  uint64
	parkTimer <-chan struct{}
	parkedCh  chan struct{}
}

// marks is what a group commit knows of its journal's sync marks. Its
// journal and gen are the ones Start read for the open, carried on the open's
// versionLimit; a journal no start opened, a fixture's, records under the
// zero identity at open generation 0, which a J‖journal‖og never raised
// matches.
type marks struct {
	journal   [16]byte          // the journal's identity
	dir       string            // the device the journal lives on, as Deps.Devices names it
	gen       entity.OpenGen    // the open generation of the journal's current open
	recorded  []entity.SyncMark // what the last committed marks write recorded
	reads     uint64            // the marks reads made so far
	readAt    uint64            // the read whose marks are recorded
	ask       bool              // a stability point waits for marks read after the last read, or a failed write is retried
	backoff   time.Duration     // a marks write that failed: its last backoff
	notBefore time.Time         // and the next one's earliest time
	failed    bool              // a marks write failed and no store call has succeeded since
	stopped   bool              // another open replaced this one: no marks are recorded again
}

// errClosed answers a write after the engine's group commits stopped.
var errClosed = fmt.Errorf("engine: closed: %w", vfserr.ErrUnavailable)

// errLost is note's answer once the journal's device is lost whole.
var errLost = fmt.Errorf("engine: journal device lost: %w", vfserr.ErrUnavailable)

// dueFile is a file with uncommitted operations, waiting for a batch.
type dueFile struct {
	b         *binding
	oldest    time.Time       // when its oldest uncommitted operation was staged
	now       bool            // a stability point, recovery or a clone asked for it
	asked     journal.Version // the highest version a commitThrough asked now through
	notBefore time.Time       // a failed commit's retry, not taken before this
}

// failure is a file whose existence commit failed: retried alone in the next
// batch, then, failing alone, backed off by itself.
type failure struct {
	alone    bool          // it failed beside other files: its next batch holds it alone
	backoff  time.Duration // its last backoff, once it failed alone
	conflict bool          // its last failure was a metadata conflict
	noSpace  bool          // its last failure was the store's device full
	raised   bool          // existence_commit_failing names it
	since    time.Duration // the clock's Elapsed at its first failure
}

// Its stability points answer this while it fails: DelayConflict for a
// conflict, else DelayCommit.
func (f *failure) cause() vfserr.DelayCause {
	if f.conflict {
		return vfserr.DelayConflict
	}
	return vfserr.DelayCommit
}

// ponytail: a file failing alone is retried on a fixed doubling schedule,
// 100 ms to 30 s, not the shared scheduler's offload.retry_min and
// offload.retry_max. Move it onto that scheduler when offload brings one.
const (
	backoffMin = 100 * time.Millisecond
	backoffMax = 30 * time.Second
)

// nextBackoff is the backoff after one of d: doubled, within the bounds.
func nextBackoff(d time.Duration) time.Duration { return min(max(2*d, backoffMin), backoffMax) }

// captured is one file of a batch: its share and its entry, whose claimed
// operations stay there until the batch returns.
type captured struct {
	b  *binding
	f  entity.FileID
	fe *fileEntry
	// capped is that the batch claimed only operations a sync already made
	// durable, so its sync does not name the file.
	capped bool
}

// pending is c's claimed operations as the store commits them, read under the
// entry's lock after the batch's sync, so a loss the sync's drain marked is
// committed lost.
//
// decision: a corrupt loss the journal reports after this read and before
// the store commits the batch is committed as written, charged, and the
// batch's return drops the mark with the operation: the window is one store
// call long. Close it with a loss path for committed, unoffloaded content,
// which records such a loss against the File once its write has committed.
func (e *Engine) pending(c captured) entity.PendingExistence {
	e.files.lock(c.fe)
	defer c.fe.mu.Unlock()
	p := entity.PendingExistence{Share: c.b.share.ID, File: c.f, Ops: make([]entity.PendingOp, 0, len(c.fe.ops))}
	var w earlier
	for _, op := range c.fe.ops {
		over := w.over(op)
		if !op.claimed || op.dropped {
			continue
		}
		var mtime time.Time
		if op.setsMtime {
			mtime = op.at
		}
		ps := storeOp(op, mtime)
		ps.Over = over
		p.Ops = append(p.Ops, ps)
	}
	return p
}

// earlier is the union of the writes pending before the operation a walk of
// a file's entry has reached, merged and in offset order. A walk calls over
// for each operation in version order, so each write's superseded runs cost a
// search of the union, not a pass over every write before it: an entry that
// gathers thousands of overwrites between batches commits in linear time.
//
// ponytail: a write the union does not already hold is inserted in place,
// shifting the runs after it, so k writes scattered over a large file cost
// O(k²) word moves, though no allocation or comparison per earlier write.
// Hold the union in a tree once a profile shows the shift.
type earlier []entity.Extent

// over is where op, a write, overlaps an earlier write pending in its file's
// entry, merged and in offset order: the runs whose older bytes it
// supersedes. They are computed from the writes the engine holds, since the
// journal's index may have lost the older write by the commit (RFC 8 §5.1).
// Every existence commit that passes pending writes takes its Over from
// here, united with op.over, the runs the journal's Since named for a write a
// replay or a clone's rebuild re-applies, which the engine does not ask the
// journal for at any other time. It then adds op to the union, when op is a
// write still pending.
func (w *earlier) over(op pendingOp) []entity.Extent {
	x := entity.Extent{Offset: op.extent.Off, Length: op.extent.Len}
	runs := slices.Clone(op.over)
	u := *w
	// The first run of the union that ends past x's start.
	i, _ := slices.BinarySearchFunc(u, x.Offset, func(e entity.Extent, off int64) int { return cmp.Compare(e.End(), off+1) })
	for _, e := range u[i:] {
		if e.Offset >= x.End() {
			break
		}
		if r := x.Intersect(e); !r.IsEmpty() {
			runs = append(runs, r)
		}
	}
	if op.kind == opWrite && !op.dropped && !x.IsEmpty() {
		// The runs x overlaps or touches, from the first ending at or past
		// its start to the last starting at or before its end.
		lo, _ := slices.BinarySearchFunc(u, x.Offset, func(e entity.Extent, off int64) int { return cmp.Compare(e.End(), off) })
		hi := lo
		for hi < len(u) && u[hi].Offset <= x.End() {
			hi++
		}
		m := x
		if hi > lo {
			m = entity.ExtentOf(min(x.Offset, u[lo].Offset), max(x.End(), u[hi-1].End()))
		}
		*w = slices.Replace(u, lo, hi, m)
	}
	return entity.MergeExtents(runs)
}

// storeOp is op as the store commits it: a write, with the runs of it the
// journal lost, all of it for a write lost whole, or a truncate up.
func storeOp(op pendingOp, mtime time.Time) entity.PendingOp {
	o := entity.PendingOp{
		Version: entity.JournalVersion(op.version.Bytes()),
		Kind:    entity.OpWrite,
		Extent:  entity.Extent{Offset: op.extent.Off, Length: op.extent.Len},
		Mtime:   mtime,
		Ctime:   op.at,
	}
	if op.grow {
		o.Kind, o.Extent, o.Size = entity.OpGrow, entity.Extent{}, op.extent.Off
	} else {
		o.Lost = op.lost
	}
	return o
}

// groupCommitFor is journal j's group commit, started on first use with
// open's journal and gen, the identity and open generation its marks writes
// carry. Only the first caller's open counts: once j's group commit exists,
// open is ignored, so a caller that passes the zero marks (lostWhole, the
// test helpers) fixes the zero identity if it runs before the binding that
// carries the open's. Once the engine's group commits are closed it starts
// none: it answers a closed one, which runs no goroutine and notes no file.
func (e *Engine) groupCommitFor(j Journal, open marks) *groupCommit {
	e.gcMu.Lock()
	defer e.gcMu.Unlock()
	// decision: gcs is keyed by the Journal value, so a Journal must be
	// comparable: a non-comparable one panics here, on its first share.
	// Every implementation is a pointer, whose identity is the journal's,
	// so the key needs nothing the engine does not already hold. Key by the
	// journal's ID instead if a Journal is ever a value that copies.
	if g := e.gcs[j]; g != nil {
		return g
	}
	g := &groupCommit{
		e:        e,
		j:        j,
		marks:    open,
		due:      map[entity.FileID]*dueFile{},
		returned: make(chan struct{}),
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	g.ctx, g.cancel = context.WithCancel(withRetryingOwner(context.Background()))
	g.removals = newRemovalLoop(e)
	// decision: Close sets gcsClosed once the lifecycle calls it waits for
	// have ended, and so does the test helper that stops group commits, so a
	// journal's group commit asked for after the stop began is a closed one:
	// it runs no goroutine and notes no file. Delete the field and the branch
	// if Close keeps a journal's group commit from starting some other way.
	if e.gcsClosed {
		g.closed = true
		g.cancel()
		close(g.done)
		g.removals.closed = true // never started: nothing to join
		close(g.removals.done)
		return g
	}

	g.queue = newJournalQueue(e, open.dir)

	if e.gcs == nil {
		e.gcs = map[Journal]*groupCommit{}
	}
	e.gcs[j] = g
	go g.run()
	go g.removals.run()
	return g
}

// halt stops the group commit's goroutine and joins it within the bound b,
// reporting false when the join did not end in b. Its context is cancelled,
// so a batch in flight is cut short, and no batch starts again; the waiters
// then find the group commit closed. The stop is signalled once, so a halt
// that follows one whose join timed out joins again.
func (g *groupCommit) halt(b *stopBound) bool {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()

	g.stopOnce.Do(func() {
		g.cancel()
		close(g.stop)
	})

	if !b.join(g.done, "a group commit") {
		return false
	}

	g.mu.Lock()
	g.broadcastLocked() // every waiter then finds the group commit closed
	g.mu.Unlock()

	return true
}

// takeDue takes every file of share s off the due set, clearing the failure
// that backed it off, and waits until no batch is in flight, so no later batch
// captures one of them. It answers the files it took, and ctx's error if ctx
// ends first. A batch that gave a file back as due is waited for again.
func (g *groupCommit) takeDue(ctx context.Context, s entity.ShareID) ([]entity.FileID, error) {
	var files []entity.FileID

	for {
		g.mu.Lock()

		for f, d := range g.due {
			if d.b.share.ID == s {
				delete(g.due, f)
				g.clearFailingLocked(f)

				files = append(files, f)
			}
		}

		inFlight, returned := g.inFlight && !g.closed, g.returned

		g.mu.Unlock()

		if !inFlight {
			return files, nil
		}

		if f := g.e.seams.joining.Load(); f != nil {
			(*f)(whatGroupBatch)
		}

		select {
		case <-returned:
		case <-ctx.Done():
			return files, ctx.Err()
		}
	}
}

// commitAll commits the pending existence of every file of the journal that
// no removal guards, in as many batches as it takes, and reports false when
// the bound ended first. A file whose guard is held is left out: with the
// removal loops stopped nothing releases it, a phase 1 cut short is left for
// the next start (RFC 8 §2.5 step 2), and committing the file would commit
// the writes above the cut operation.
//
// A journal found read-only, before the first batch or while one runs, is
// left alone and commitAll reports true: the engine refuses every sync of it,
// so its files would be asked again until the bound ended (RFC 8 §2.5). The
// pending existence stays in the journal for the next start's recovery.
//
// decision: the batch in flight is read after the files are marked, not
// before. The loop's own timer can take a file between the two, which the
// marking then finds gone and asks for nothing; a batch that took one and
// already returned shows as a new returned channel. Read before the marking,
// the flag is stale and commitAll reports true over a batch that halt then
// cuts.
func (g *groupCommit) commitAll(b *stopBound) bool {
	cleared := make(map[entity.FileID]bool)
	// decision: the closing engine overrides a file's retry backoff once per
	// Close: a backoff earned before the Close began must not hold the last
	// group commit off — take() still honours notBefore for a file marked
	// due now, and a backoffMax backoff is the stop bound's equal, so
	// honouring it never commits and reports the close as stuck. A backoff
	// earned by a batch this Close asked for is kept: the store is failing
	// under this Close too, and retrying it every synchronisation round for
	// the whole bound turns a quiet wait into a hot loop on a failing store.
	// It is once per Close call, not once per engine: a Close after a stuck
	// one re-runs the steps and overrides the backoff again. Overturned if a
	// cooler schedule is measured to land commits the immediate retry misses.
	for {
		if ro := g.j.Stats().ReadOnly; ro.ReadOnly {
			g.e.d.Logger.Warn("close left a read-only journal's pending existence to the next start",
				"err", ro.Err)

			return true
		}

		g.mu.Lock()
		files := slices.Collect(maps.Keys(g.due))
		returned := g.returned
		g.mu.Unlock()

		asked := false

		for _, f := range files {
			if g.e.guardOf(f) != nil {
				continue
			}

			g.mu.Lock()

			// decision: a file whose start step 3 was skipped for an unread
			// record is not asked for: its writes are left in the journal for the
			// next start, as a guarded file's are, since nothing commits them
			// before the retry applies the backlog below them. Overturned by a
			// retry that applies the backlog and the writes together.
			if d := g.due[f]; d != nil && !g.e.unapplied.has(unappliedKey{share: d.b.share.ID, file: f}) {
				d.now, asked = true, true
				if !cleared[f] {
					cleared[f] = true
					d.notBefore = time.Time{}
				}
			}

			g.mu.Unlock()
		}

		g.mu.Lock()
		again := g.inFlight || g.returned != returned
		g.mu.Unlock()

		if !asked && !again {
			return true
		}

		if asked {
			g.poke()
		}

		if !b.join(returned, "the last group commit") {
			return false
		}
	}
}

// note puts f on the due set, its oldest uncommitted operation staged at
// oldest, unless it is there already, waking the loop when f is due before
// its timer fires. It answers errClosed once the group commit is closed and
// errLost once the journal's device is lost. The caller holds f's entry lock,
// so a write is either noted before lostWhole takes the due set or refused
// after.
func (g *groupCommit) note(b *binding, f entity.FileID, oldest time.Time) error {
	age, _ := g.e.groupSettings()
	g.mu.Lock()
	if err := g.refusedLocked(); err != nil {
		g.mu.Unlock()
		return err
	}
	if g.due[f] == nil {
		g.due[f] = &dueFile{b: b, oldest: oldest}
	}
	sooner := g.nextAt.IsZero() || (age >= 0 && oldest.Add(age).Before(g.nextAt))
	g.mu.Unlock()
	if sooner {
		g.poke()
	}
	return nil
}

// refused is the error a write is refused with once the group commit closed
// or its journal's device was lost, or nil while it accepts writes.
func (g *groupCommit) refused() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.refusedLocked()
}

// refusedLocked is refused; the caller holds g.mu.
func (g *groupCommit) refusedLocked() error {
	switch {
	case g.closed:
		return errClosed
	case g.halted:
		return errLost
	}
	return nil
}

func (g *groupCommit) poke() {
	g.pokes.Add(1) // before the send, so a waiter never misses a poke the loop has not seen
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

func (g *groupCommit) run() {
	defer close(g.done)
	defer g.e.fence.release(ownerOf(g.ctx)) // a stopped owner fails no more
	for {
		select {
		case <-g.stop:
			return
		default:
		}

		seen := g.pokes.Load()
		if h := g.e.beforeTake.Load(); h != nil {
			(*h)()
		}
		start := g.e.d.Clock.Now()
		// The room of a refusal is judged before the take, so files falling
		// due on every pass do not keep journal_full up on a journal with
		// room again: the marks ride on the batch; the judge runs before it.
		if g.fullDue(start) == 0 {
			g.checkFull()
		}

		batch, cut, last, wait := g.take()
		if h := g.e.hooks.taken.Load(); h != nil && len(batch) > 0 {
			(*h)()
		}
		if len(batch) > 0 {
			// The marks ride on the batch that ends the group commit, or on
			// any batch while a stability point waits for them, so a ready set
			// that never empties does not hold them back.
			g.commit(g.ctx, batch, cut, last || g.marksDue() == 0)
			continue
		}
		switch mw := g.marksDue(); {
		case mw == 0:
			g.commitMarks(g.ctx)
			continue
		case mw > 0 && (wait < 0 || mw < wait):
			wait = mw
		}
		switch fw := g.fullDue(start); {
		case fw == 0: // a refusal raised since the judge above
			continue
		case fw > 0 && (wait < 0 || fw < wait):
			wait = fw
		}
		var timer <-chan struct{}
		if wait >= 0 {
			timer = g.e.d.Clock.After(wait)
			// The timer counts wait from when it is armed: a clock that
			// reached the deadline since take read it would leave it a
			// whole wait late, so take looks again.
			if !g.e.d.Clock.Now().Before(start.Add(wait)) {
				continue
			}
		}

		g.park(seen, timer)
		select {
		case <-g.wake:
		case <-timer:
		case <-g.stop:
			return
		}

		g.mu.Lock()
		g.parked = false
		g.mu.Unlock()
	}
}

// park records that the loop waits, having seen seen pokes, with timer armed,
// and wakes a test waiting for it.
func (g *groupCommit) park(seen uint64, timer <-chan struct{}) {
	g.mu.Lock()

	g.parked, g.parkSeen, g.parkTimer = true, seen, timer
	if g.parkedCh != nil {
		close(g.parkedCh)
		g.parkedCh = nil
	}
	g.mu.Unlock()
}

// Idle returns once the share's journal's group commit, removal loop and
// removal source all wait with nothing due: no batch in flight, no poke or
// timer fire the group commit has not looked at, and no removal running or
// past its backoff. It waits on the loops' parks and the source's runs, never
// on time, and answers ctx's error when ctx ends first; an ended ctx asks
// whether they are idle now.
//
// decision: the group commit is checked again after the removal loop, since
// a removal step that ended between the two checks may have noted a file.
//
// decision: exported for tests outside the package, the soak among them. It
// waits on two owners of the self-fence's write transactions only, not on
// the lifecycle raises, a clone or a caller's own store write, and it needs
// a clock whose After closes its channel (idleOrPark), which Clock does not
// require. Drop it once no test calls it.
func (e *Engine) Idle(ctx context.Context, s entity.ShareID) error {
	b, err := e.bindingOf(s)
	if err != nil {
		return err
	}

	g, l := b.gc, b.gc.removals
	for {
		gp, lp := g.idleOrPark(), l.idleOrPark()

		// Read after the loop, whose steps post removals to the queue.
		next, err := g.queue.idleOrNext(ctx)
		if err != nil {
			return err
		}

		if gp == nil && lp == nil && next == nil {
			if gp = g.idleOrPark(); gp == nil {
				return nil
			}
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		select {
		case <-gp:
		case <-lp:
		case <-next:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// idleOrPark is nil when the loop waits with nothing to look at, else a
// channel closed at its next park.
func (g *groupCommit) idleOrPark() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()

	fired := false

	// This read takes nothing from the loop only because the clock's After
	// closes its channel, as the test clock does: a channel that sent one value
	// would hand the fire to this read, and the loop would never wake to it.
	select {
	case <-g.parkTimer:
		fired = true
	default:
	}

	if g.parked && !fired && len(g.wake) == 0 && g.pokes.Load() == g.parkSeen {
		return nil
	}

	if g.parkedCh == nil {
		g.parkedCh = make(chan struct{})
	}

	return g.parkedCh
}

// groupSettings is existence_age and group_commit.max_files, or, before the
// first Apply, no age that makes a file due and batches of one.
func (e *Engine) groupSettings() (age time.Duration, maxFiles int) {
	if s := e.settings.Load(); s != nil {
		return s.ExistenceAge, s.GroupCommitMaxFiles
	}
	return -1, 1
}

// take removes the next batch's files from the due set: those asked for now,
// then those whose oldest operation was staged existence_age ago, oldest
// first, at most group_commit.max_files. Once one file is due, a group commit
// starts: every file staged by then and not backed off is taken with it, over
// as many batches as it needs. last is that no file of the round is left, due
// or swept in, so the batch ends its group commit. When none is due it answers
// how long until the first is, or -1 when the set holds none that the clock
// makes due.
//
// decision: the engine cannot see the journal's timer sync, so a group commit
// starts once a file's oldest uncommitted operation was staged existence_age
// ago by the clock, which is no later than the sync that made it recoverable
// plus existence_age, or once a file is asked for now. Every file synced since
// the last group commit is committed in it (RFC 8 §5.2). The round's cut-off is
// its first clock reading: the sweep takes a file staged at or before it, and
// leaves one staged after it to its own age. A swept file can commit earlier
// than its own existence_age, which is a ceiling. A round only files asked for
// now started commits each swept file only through its first record no sync
// covers yet, read from the journal when the batch captures it, and does not
// name the file in its sync: its group commit never waits for a record of a
// file it did not ask for, and every file synced since the last group commit
// is committed through what the sync made durable. What the cap leaves still
// commits by its own age. A round a file due by age
// started sweeps synced and unsynced files alike, so a share with no fsync
// keeps one transaction per round. Before the first Apply no file is due by
// age, so a file the sweep leaves waits for the next ask; Apply comes before
// Start. A removal needs no trigger: its first phase commits the file's
// pending existence itself.
func (g *groupCommit) take() (batch []taken, cut cutOff, last bool, wait time.Duration) {
	age, maxFiles := g.e.groupSettings()
	now := g.e.d.Clock.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	defer func() {
		g.nextAt = time.Time{}
		if len(batch) == 0 && wait >= 0 {
			g.nextAt = now.Add(wait)
		}
	}()
	if g.inFlight || g.closed || g.halted {
		return nil, cutOff{}, false, -1
	}
	type cand struct {
		f      entity.FileID
		now    bool
		oldest time.Time
		alone  bool
		retry  bool
	}

	var ready, rest []cand
	wait = -1
	for f, d := range g.due {
		at := d.oldest.Add(age)
		if d.now {
			at = now
		}
		at = later(at, d.notBefore)

		c := cand{
			f:      f,
			now:    d.now,
			oldest: d.oldest,
			alone:  g.failing[f] != nil && g.failing[f].alone,
			// A failed file keeps its age, and a caller its writes do not
			// concern can clear its now, so neither tells a retry.
			retry: g.failing[f] != nil || !d.notBefore.IsZero(),
		}
		if (d.now || age >= 0) && !at.After(now) {
			ready = append(ready, c)
			continue
		}

		if !d.notBefore.After(now) {
			rest = append(rest, c)
		}
		if d.now || age >= 0 {
			if w := at.Sub(now); wait < 0 || w < wait {
				wait = w
			}
		}
	}

	if len(ready) > 0 || !g.round.IsZero() {
		if g.round.IsZero() {
			g.round, g.took = now, map[entity.FileID]bool{}
			g.narrow = !slices.ContainsFunc(ready, func(c cand) bool {
				return !c.now
			})
			g.byAge = slices.ContainsFunc(ready, func(c cand) bool {
				return !c.now && !c.retry
			})
		}

		var swept []cand
		for _, c := range rest {
			if !c.oldest.After(g.round) && !g.took[c.f] {
				swept = append(swept, c)
			}
		}

		ready = append(ready, swept...)
	}
	slices.SortFunc(ready, func(a, b cand) int {
		if a.alone != b.alone { // a file to retry alone goes first, in a batch of its own
			if a.alone {
				return -1
			}
			return 1
		}
		if a.now != b.now {
			if a.now {
				return -1
			}
			return 1
		}
		return a.oldest.Compare(b.oldest)
	})
	if g.wideCap > 0 {
		maxFiles = min(maxFiles, g.wideCap)
	}
	if len(ready) > 0 && ready[0].alone {
		maxFiles = 1
	}
	for _, c := range ready[:min(len(ready), maxFiles)] {
		// decision: a file that turns due by age after a round began is capped
		// like every other file the round takes, as RFC 8 §5.2 words it: the
		// round was started by requests to commit now alone, and the file's
		// unsynced tail waits for the next round.
		batch = append(batch, taken{c.f, g.due[c.f].b, g.narrow && !c.now})
		delete(g.due, c.f)
		g.took[c.f] = true
	}
	if len(batch) > 0 {
		g.inFlight = true
	}

	cut = cutOff{at: g.round, byAge: g.byAge}
	if len(batch) == len(ready) {
		g.round, g.took = time.Time{}, nil
	}

	return batch, cut, len(batch) == len(ready), wait
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// cutOff is what a batch reports of its group commit: its cut-off, the first
// clock reading, and whether it is due by age, so opens an existence interval
// (RFC 8 §5.1). A retry, or only files asked for now, opens none.
type cutOff struct {
	at    time.Time
	byAge bool
}

// taken is a file take removed from the due set for a batch, with its share.
type taken struct {
	f entity.FileID
	b *binding
	// capped is a file a round only files asked for now swept in: its batch
	// claims only the operations a sync already made durable.
	capped bool
}

// commit runs one batch: it captures each file, syncs the files in the
// journal, commits their existence, then settles each file's entry. A file
// whose operations start with one no batch captures, a removal's, goes back
// on the due set, due again with a later group commit, at most one
// existence_age later. The last batch of a group commit also records the
// journal's sync marks.
func (g *groupCommit) commit(ctx context.Context, files []taken, cut cutOff, last bool) {
	var batch []captured
	for _, t := range files {
		c, ok, held := g.e.capture(t.b, t.f, t.capped)
		switch {
		case ok:
			batch = append(batch, c)
		case !held:
			// Its writes left another way, dropped or committed by another
			// path, so no failure of it is left to report. A file released
			// while it holds pending writes is cleared by its removal.
			g.clearFailing(t.f)
		case held:
			g.mu.Lock()
			if g.due[t.f] == nil {
				g.due[t.f] = &dueFile{b: t.b, oldest: g.e.d.Clock.Now()}
			}
			g.mu.Unlock()
		}
	}

	failed, alone, syncErr := g.e.syncAndCommit(ctx, g, batch, cut, last)
	// A failed sync or a store-wide failure blames no file: the files keep
	// their batch and wait out one backoff the whole group commit shares
	// (RFC 8 §5.2).
	wide, timedOut := syncErr, false
	for _, err := range failed {
		if storeWide(err) {
			wide = err
			timedOut = timedOut || (ctx.Err() == nil && !errors.Is(err, merrs.ErrClosed))
		}
	}
	var shared time.Time
	if wide != nil {
		shared = g.widen(wide, len(batch), timedOut)
	} else if len(batch) > 0 {
		g.narrowed()
	}
	var dones []func()
	for _, c := range batch {
		err := failed[c.f]
		retry := shared
		if err == nil || (syncErr == nil && !storeWide(err)) {
			retry = g.outcome(c.b, c.f, err, len(batch) == 1 || alone[c.f])
		}
		dones = append(dones, g.e.settle(g, c, err == nil, retry)...)
	}
	// The Dones run before the waiters wake, so a commitNow this batch
	// answers returns with its writes' reservations released, not still
	// held beside the usage the batch charged.
	//
	// decision: a commitNow that finds its writes covered without waiting,
	// between a batch's settle and these calls, may still return first, and
	// so may a waitBatch caller (a removal's begin, a clone's journal step),
	// since settle closes the file's batchDone before these run. Either sees
	// the batch's reservations still held beside the usage it charged, which
	// counts the bytes twice for that moment and errs strict, never lets a
	// write past quota. Closing it needs the settle to keep the file
	// uncovered until its Dones ran. Do it if a caller is seen to rely on
	// the order there.
	runAll(dones)
	g.mu.Lock()
	g.inFlight = false
	// Every batch that took a file changed the due set, so its waiters look
	// again. A taken file no batch can capture went back as due with a later
	// group commit, and commitThrough waits on the guard of a removal
	// holding a file rather than make it due now again, so no waiter is
	// woken in a loop.
	g.broadcastLocked()
	g.mu.Unlock()
}

// widen backs the whole group commit off after a failure that blames no
// file, doubling from backoffMin to backoffMax, and answers when its files
// may be taken again.
func (g *groupCommit) widen(err error, files int, timedOut bool) time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.wideBackoff == 0 {
		// decision: a failure that blames no file names no share either, a
		// batch spanning every share of the journal, so it is raised for
		// the journal, which RFC 25's registry does not list for this
		// condition. Raise it per share of the batch if the evaluator ever
		// needs a share scope for it.
		g.e.raiseCondition(condKey{conditionExistenceCommitFailing, g}, raising{
			Condition: Condition{
				Name:    conditionExistenceCommitFailing,
				Subject: journalSubject(g.marks.dir),
				Cause:   err,
				Detail:  fmt.Sprintf("a batch of %d files failed and no file is blamed: the group commit backs off whole", files),
			},
			level: slog.LevelError,
		})
	}
	g.wideBackoff = nextBackoff(g.wideBackoff)
	// The group commit ends with its failed batch: the files it has not taken
	// yet go with a later one instead of following that batch to the failed
	// store (RFC 8 §5.2).
	g.round, g.took = time.Time{}, nil
	if timedOut {
		// A store slower than the bound for this batch may still commit a
		// smaller one: halve it, so a healthy slow store makes progress
		// where retrying the batch whole would time out for good.
		g.wideCap = max(1, files/2)
	}
	return g.e.d.Clock.Now().Add(g.wideBackoff)
}

// narrowed ends a failure that blamed no file once a batch commits.
func (g *groupCommit) narrowed() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.wideBackoff != 0 {
		g.e.clearCondition(condKey{conditionExistenceCommitFailing, g})
	}
	g.wideBackoff, g.wideCap = 0, 0
}

// outcome records f's commit in a batch of one file or more: a success clears
// its failure; a failure beside other files has it retried alone in the next
// batch, and one alone backs it off by itself and raises
// existence_commit_failing naming it, for b's share. It answers when f may be
// taken again.
func (g *groupCommit) outcome(b *binding, f entity.FileID, err error, alone bool) (retry time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	fl := g.failing[f]
	if err == nil {
		g.clearFailingLocked(f)
		return time.Time{}
	}
	if fl == nil {
		fl = &failure{since: g.e.d.Clock.Elapsed()}
		if g.failing == nil {
			g.failing = map[entity.FileID]*failure{}
		}
		g.failing[f] = fl
	}
	fl.conflict = errors.Is(err, merrs.ErrTxnConflict)
	fl.noSpace = errors.Is(err, syscall.ENOSPC)
	if !alone {
		fl.alone = true
		return time.Time{}
	}
	fl.backoff = nextBackoff(fl.backoff)
	if !fl.raised {
		fl.raised = true
		g.e.raiseCondition(condKey{conditionExistenceCommitFailing, fl}, raising{
			Condition: Condition{
				Name:    conditionExistenceCommitFailing,
				Subject: Subject{Scope: ScopeShare, ID: b.share.ID.String()},
				Cause:   err,
				Detail:  "file " + f.String() + ": backed off as failing; its stability points answer retry-later until its existence commits",
			},
			level: slog.LevelError,
			held:  g.e.d.Clock.Elapsed() - fl.since,
			attrs: []any{"file", f},
		})
	}
	return g.e.d.Clock.Now().Add(fl.backoff)
}

// clearFailing forgets f's failure, clearing existence_commit_failing, and
// its failure at the store in the self-fence: the group commit calls it
// wherever it stops retrying f.
func (g *groupCommit) clearFailing(f entity.FileID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.clearFailingLocked(f)
}

// clearFailingLocked is clearFailing; the caller holds g.mu.
func (g *groupCommit) clearFailingLocked(f entity.FileID) {
	g.e.fence.forget(ownerOf(g.ctx), f)
	if fl := g.failing[f]; fl != nil {
		delete(g.failing, f)
		if fl.raised {
			g.e.clearCondition(condKey{conditionExistenceCommitFailing, fl})
		}
	}
}

// failAnswer is what f's stability points answer at their deadline while it
// fails: no space when the store refused its commit for a full device, as
// the capacity table answers a full journal device, else ErrDelay with its
// failure's cause, DelayCommit when it has none.
func (e *Engine) failAnswer(b *binding, f entity.FileID) error {
	g := b.gc
	g.mu.Lock()
	defer g.mu.Unlock()
	fl := g.failing[f]
	switch {
	case fl == nil:
		return &vfserr.Delay{Cause: vfserr.DelayCommit}
	case fl.noSpace:
		return row{noSpace: true, why: "the metadata store's device is full"}.answer()
	}
	return &vfserr.Delay{Cause: fl.cause()}
}

// capture claims f's leading writes in place under its entry's lock and marks
// the entry in-batch: the operations stay in the entry, so Overlay and Read
// keep answering them until the batch returns. It claims the claimable ones,
// and a file with none is not captured.
//
// decision: a file whose guard a removal holds is skipped without its
// entry's lock, which a truncate holds across its journal call, and is taken
// in a later batch: no file's commit waits on another's removal, and the
// removal's phase 1 commits the writes below it itself. Correctness never
// rests on the skip (the check under the lock below is what does), which only spares a retried phase 1 a batch claiming
// beside it: the stop at the removal is what keeps applied and every Settle
// below it.
//
// decision: a file whose start step 3 was skipped for an unread record is held
// the same way: committing the writes it took meanwhile would raise applied
// above the backlog the retry has still to apply, and the store skips a
// version at or below applied as already committed. The file is asked again
// with a later group commit, until the retry applies it. Overturned by a retry
// that applies the backlog and the writes together.
//
// capped claims only the operations below the file's first record no sync
// covers yet, read under the entry's lock: every operation the entry holds
// was tracked by the journal before it was inserted, so none below that
// record is unsynced. A file the journal owes a failure, or whose cap leaves
// nothing, goes back on the due set with its oldest operation's age.
func (e *Engine) capture(b *binding, f entity.FileID, capped bool) (c captured, ok, held bool) {
	if e.unapplied.has(unappliedKey{share: b.share.ID, file: f}) {
		return captured{}, false, true
	}
	if fe := e.files.entryOf(f); fe != nil && fe.guarded.Load() {
		return captured{}, false, true
	}
	fe := e.files.lockOf(f)
	if fe == nil {
		return captured{}, false, false
	}
	defer e.files.unlock(f, fe)
	// decision: this check, not the lock-free one above, keeps every batch
	// out of a removal's phase 1: guard sets guarded under this lock before
	// begin waits out a batch in flight, and clears it only after phase 1, so
	// no batch claim coexists with phase 1's hold. holdBelow keeps its hold
	// apart from a claim anyway, but nothing reaches that split while this
	// check stands and no test pins it: pin it before removing this check.
	if fe.guarded.Load() {
		return captured{}, false, true
	}

	n := claimable(fe.ops, journal.Version{})
	if n == 0 {
		// An entry kept alive only by done clones holds nothing to wait for:
		// held, it would go back on the due set at every batch.
		return captured{}, false, !fe.idle()
	}

	if capped {
		// capped stays set for a file with nothing unsynced too: the batch's
		// sync must not name it, or a write landing before the sync runs
		// would make the sync wait for that newer write.
		u := b.h.Unsynced(fileID(f))

		if n = claimable(fe.ops, u.From); u.Owed {
			n = 0
		}

		if n == 0 {
			b.gc.mu.Lock()
			if b.gc.due[f] == nil {
				b.gc.due[f] = &dueFile{b: b, oldest: fe.ops[0].at}
			}
			b.gc.mu.Unlock()

			return captured{}, false, true
		}
	}
	for i := range n {
		fe.ops[i].claimed = true
	}
	fe.inBatch = true
	fe.batchDone = make(chan struct{})

	return captured{b: b, f: f, fe: fe, capped: capped}, true, true
}

// claimable is how many of a file's operations, in version order, a batch
// claims: those before the first that is not a write or a grow, and, when
// from is not zero, before the first at or above from. The first is a
// removal, whose phase 1 commits it, so no batch raises applied or settles
// the journal at or above a removal whose phase 1 has not committed; from is
// the file's first record no sync covers yet.
func claimable(ops []pendingOp, from journal.Version) int {
	for n, op := range ops {
		removal := op.kind != opWrite && !op.grow
		if removal || from != (journal.Version{}) && op.version.Compare(from) >= 0 {
			return n
		}
	}
	return len(ops)
}

// syncAndCommit syncs the batch's files in the journal, one Sync per share,
// then commits their existence in one Existence.Commit, which splits by the
// key budget itself, carrying the journal's sync marks, read after the syncs,
// when withMarks. A sync that fails fails the batch, answered as syncErr:
// nothing is committed that the journal did not make recoverable.
//
// The span of the commit reports its group commit's cut-off, cut. A batch
// whose sync fails opens no span, so its cut-off is not reported.
//
// decision: since_cut_off is a duration and due_by_age a trace-shape boolean,
// neither one of RFC 25 §6.1's operation fields. The spans start after the
// journal sync, so without them no trace shows how far apart two group commits
// began. A duration keeps the clock's monotonic reading, which a time in an
// attribute drops. Withdraw them if a span covers a whole group commit.
func (e *Engine) syncAndCommit(
	ctx context.Context,
	g *groupCommit,
	batch []captured,
	cut cutOff,
	withMarks bool,
) (failed map[entity.FileID]error, alone map[entity.FileID]bool, syncErr error) {
	failed, alone = map[entity.FileID]error{}, map[entity.FileID]bool{}
	if len(batch) == 0 {
		return failed, alone, nil
	}
	byShare := map[*binding][]journal.FileID{}
	for _, c := range batch {
		// A capped file's claimed records are durable already: naming it
		// would wait for its newer ones. A share of capped files only still
		// syncs, naming none, which drains its losses and refuses a
		// read-only journal.
		ids := byShare[c.b]
		if !c.capped {
			ids = append(ids, fileID(c.f))
		}

		byShare[c.b] = ids
	}
	for b, ids := range byShare {
		if err := e.sync(ctx, b, ids...); err != nil {
			for _, c := range batch {
				failed[c.f] = err
			}
			return failed, alone, err
		}
	}
	pending := make([]entity.PendingExistence, len(batch))
	for i, c := range batch {
		pending[i] = e.pending(c)
	}
	var mw *entity.MarksWrite
	var read uint64
	if withMarks {
		mw, read = g.readMarks()
	}

	ctx, end := e.d.Tracer(
		ctx,
		"engine.existence_commit",
		slog.Int("files", len(batch)),
		slog.Duration("since_cut_off", e.d.Clock.Now().Sub(cut.at)),
		slog.Bool("due_by_age", cut.byAge),
	)
	recorded, err := e.commitSplit(ctx, pending, mw, failed, alone)
	switch {
	case recorded:
		g.recorded(mw, read)
	case mw != nil:
		g.marksFailed(mw, err)
	}
	end(nil)
	return failed, alone, nil
}

// readMarks is the journal's sync marks as a marks write of its current
// open, and the number of the read, which answers a stability point's ask
// made before it; nil once marks are stopped.
func (g *groupCommit) readMarks() (*entity.MarksWrite, uint64) {
	g.mu.Lock()
	if g.marks.stopped {
		g.mu.Unlock()
		return nil, 0
	}
	g.marks.ask = false
	g.marks.reads++
	m := g.marks
	g.mu.Unlock()
	return &entity.MarksWrite{Journal: m.journal, Gen: m.gen, Marks: g.j.SyncMarks()}, m.reads
}

// recorded notes mw's marks, of the read-th read, as recorded, then hands
// them to the journal.
func (g *groupCommit) recorded(mw *entity.MarksWrite, read uint64) {
	g.mu.Lock()
	g.marks.recorded, g.marks.readAt = mw.Marks, read
	g.marks.backoff, g.marks.notBefore = 0, time.Time{}
	g.marks.failed = false
	g.mu.Unlock()
	g.j.MarksRecorded(mw.Marks)
}

// marksFailed handles marks mw that did not commit, err why. On
// ErrOpenGenMoved the write is dropped, and when it carried the current
// open's generation another open replaced this one, so marks stop. Any other
// failure retries marks alone once a backoff, doubling as a failing file's
// does, has passed.
func (g *groupCommit) marksFailed(mw *entity.MarksWrite, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if errors.Is(err, entity.ErrOpenGenMoved) {
		if mw.Gen == g.marks.gen && !g.marks.stopped {
			// decision: a process another open replaced stops recording
			// marks but goes on committing existence for the journal,
			// since nothing else stops two processes on one journal
			// directory and the open generation fences only the marks.
			// Overturned if a double open is seen outside a test: then
			// fence the process off the journal.
			g.marks.stopped = true
			g.e.d.Logger.Warn("sync marks stopped: another open replaced this one", "err", err)
		}
		return
	}
	g.marks.ask = true
	g.marks.failed = true
	g.marks.backoff = nextBackoff(g.marks.backoff)
	g.marks.notBefore = g.e.d.Clock.Now().Add(g.marks.backoff)
}

// marksDue is how long until a write of marks alone is due: -1 when no
// stability point asks for one, else 0 once a failed one's backoff has
// passed.
func (g *groupCommit) marksDue() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.marks.ask || g.marks.stopped || g.closed || g.halted {
		return -1
	}
	return max(0, g.marks.notBefore.Sub(g.e.d.Clock.Now()))
}

// commitMarks records the journal's sync marks in a call of their own, for a
// stability point waiting on them while no batch is due, or retrying a
// failed write, and wakes the waiters.
func (g *groupCommit) commitMarks(ctx context.Context) {
	if mw, read := g.readMarks(); mw != nil {
		if err := g.e.commitMarksAlone(ctx, mw); err == nil {
			g.recorded(mw, read)
		} else {
			g.marksFailed(mw, err)
		}
	}
	g.mu.Lock()
	g.broadcastLocked()
	g.mu.Unlock()
}

// broadcastLocked wakes every waiter on returned; the caller holds g.mu.
func (g *groupCommit) broadcastLocked() {
	close(g.returned)
	g.returned = make(chan struct{})
}

var (
	// errMarksNotRecorded ends a removal's wait for marks whose write failed:
	// its own store call would fail the same way, so it retries rather than
	// waits out a backoff.
	errMarksNotRecorded = errors.New("engine: sync marks not recorded")
	// errMarksStopped ends that wait when another open replaced this one: the
	// removal commits without marks, as every existence commit of a replaced
	// process does.
	errMarksStopped = errors.New("engine: sync marks stopped")
)

// awaitMarks returns once a committed transaction recorded marks read after
// the read-th read, asking the group commit for them, or at ctx's end. With
// failFast, a failed marks write ends the wait at once and a stopped one
// answers errMarksStopped, so a removal never commits ahead of its mark and
// never waits on a store that cannot write it.
func (g *groupCommit) awaitMarks(ctx context.Context, read uint64, failFast bool) error {
	probed := false
	for {
		g.mu.Lock()
		done, closed, lost, returned := g.marks.readAt > read, g.closed, g.halted, g.returned
		failed := failFast && g.marks.failed
		stopped := failFast && g.marks.stopped
		if !done && !closed && !lost && !failed && !stopped {
			g.marks.ask = true
		}
		g.mu.Unlock()
		if failed && !done && !closed && !lost && !stopped && !probed {
			probed = true
			// A marks write failed, but the store may have healed since: a
			// write that changes nothing is the probe, and a healthy store
			// lets the group commit's own retry record the marks.
			if err := g.e.d.Existence.Probe(ctx, g.marks.journal); err != nil {
				return errMarksNotRecorded
			}
			g.mu.Lock()
			g.marks.failed = false
			g.marks.backoff, g.marks.notBefore = 0, time.Time{}
			g.marks.ask = true
			g.mu.Unlock()
			g.poke()
			continue
		}
		switch {
		case done:
			return nil
		case closed:
			return errClosed
		case lost:
			return errLost
		case stopped:
			return errMarksStopped
		case failed:
			return errMarksNotRecorded
		}
		g.poke()
		select {
		case <-returned:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// commitSplit commits pending's existence, recording in failed each file that
// failed: those the store names in its map, the others having committed in
// the same call, and, for an error of the whole call that is not store-wide,
// each file the halves leave failing alone, which alone records as already
// failed alone. Each call to the store is bounded, past which a conflict the
// store keeps retrying is answered as one. A conflict or any other failure of one
// file therefore fails no other, and no conflict holds the journal's batches.
//
// A non-nil mw rides on the first call, and through a split on the first
// half, until it commits: recorded answers whether it did, and err why not.
// The marks never split the batch nor fail a file: a marks error has the
// call's existence retried at once without them, and when the file left
// beside them fails alone they go in a call of their own.
//
// ponytail: the split is checked by its table of failure shapes rather than
// fuzzed: it parses nothing, and its inputs are the store's answers. Fuzz it
// if the store's failure shapes grow beyond a file in the map and a whole
// call.
func (e *Engine) commitSplit(ctx context.Context, pending []entity.PendingExistence, mw *entity.MarksWrite, failed map[entity.FileID]error, alone map[entity.FileID]bool) (recorded bool, err error) {
	bound := time.Duration(e.conflictBound.Load())
	if len(pending) > 1 {
		bound = min(bound, batchConflictBound)
	}
	return e.splitUnder(ctx, bound, pending, mw, failed, alone)
}

// splitUnder is commitSplit with each store call cut at bound, the batch's
// own for every call of its split, the leaves' included, so a leaf that keeps
// conflicting holds the half after it no longer than any other call.
func (e *Engine) splitUnder(ctx context.Context, bound time.Duration, pending []entity.PendingExistence, mw *entity.MarksWrite, failed map[entity.FileID]error, alone map[entity.FileID]bool) (recorded bool, err error) {
	cctx, cancel := context.WithTimeoutCause(ctx, bound, errBoundCut)
	m, err := e.d.Existence.Commit(cctx, pending, mw)
	cancel()
	if mw != nil && (errors.Is(err, entity.ErrOpenGenMoved) || errors.Is(err, entity.ErrSyncMarks)) {
		_, _ = e.splitUnder(ctx, bound, pending, nil, failed, alone) // no marks: it reports through failed
		return false, err
	}
	if err == nil {
		for f, ferr := range m {
			if ferr != nil {
				failed[f] = ferr
				alone[f] = len(pending) == 1
			}
		}
		return mw != nil, nil
	}
	if mw != nil && ctx.Err() == nil && !errors.Is(err, merrs.ErrTxnConflict) {
		// A whole-call failure that is no conflict, a store-wide one
		// included, sends the marks alone, once, at once, and the files go on
		// without them, so none is backed off without having been tried
		// without the marks (RFC 8 §5.2).
		merr := e.commitMarksAlone(ctx, mw)
		_, _ = e.splitUnder(ctx, bound, pending, nil, failed, alone) // no marks: it reports through failed
		return merr == nil, merr
	}
	if len(pending) == 1 || ctx.Err() != nil || storeWide(err) {
		for _, p := range pending {
			failed[p.File] = err
			alone[p.File] = len(pending) == 1
		}
		if mw == nil || len(pending) > 1 || ctx.Err() != nil || storeWide(err) {
			return false, err
		}
		if err := e.commitMarksAlone(ctx, mw); err != nil {
			return false, err
		}
		return true, nil
	}
	e.splits.Add(1)
	mid := len(pending) / 2
	recorded, err = e.splitUnder(ctx, bound, pending[:mid], mw, failed, alone)
	_, _ = e.splitUnder(ctx, bound, pending[mid:], nil, failed, alone) // no marks: it reports through failed
	return recorded, err
}

// commitMarksAlone writes mw in a call with no pending existence, under the
// bound every existence commit runs under.
func (e *Engine) commitMarksAlone(ctx context.Context, mw *entity.MarksWrite) error {
	cctx, cancel := e.bounded(ctx)
	defer cancel()
	_, err := e.d.Existence.Commit(cctx, nil, mw)
	return err
}

// retryingOwner marks a context whose store calls their caller retries
// itself, the group commit's, the removal loop's and the version limit's
// raise, so the self-fence counts a whole-call failure of one as failing and
// a file's own failure not (RFC 8 §11.2). The mark carries the owner's state:
// an owner creates it once, when its loop starts, and calls the store under
// it for its whole life, so every attempt it retries is the same owner's.
type retryingOwner struct{}

// ownerState is one retrying owner's part of the self-fence: whether its
// latest attempt failed at the store, and the items whose latest attempt
// failed at the store since the owner last committed (fence.end). One lock
// holds both, so an item forgotten off the owner's goroutine cannot end the
// failing of an attempt that just marked another.
type ownerState struct {
	mu      sync.Mutex
	failing bool
	stored  map[any]bool
}

// fail marks o failing and items failing at the store, and reports that o
// was not failing before.
func (o *ownerState) fail(items []any) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.stored == nil {
		o.stored = map[any]bool{}
	}
	for _, it := range items {
		o.stored[it] = true
	}
	was := o.failing
	o.failing = true
	return !was
}

// settle clears items, every item when items is nil, and ends o's failing
// once none is left failing at the store, reporting that it did.
func (o *ownerState) settle(items []any) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if items == nil {
		clear(o.stored)
	}
	for _, it := range items {
		delete(o.stored, it)
	}
	if !o.failing || len(o.stored) > 0 {
		return false
	}
	o.failing = false
	return true
}

// withRetryingOwner is ctx marked as a new retrying owner's.
func withRetryingOwner(ctx context.Context) context.Context {
	return withOwner(ctx, &ownerState{})
}

// ownerOf is the retrying owner ctx is marked with, or nil.
func ownerOf(ctx context.Context) *ownerState {
	o, _ := ctx.Value(retryingOwner{}).(*ownerState)
	return o
}

// storeWide reports that err fails every file alike, so halving the batch
// would only repeat it: the store closed, or a call that ran out its bound
// with no conflict, as a store that answers nothing does. Any other error of
// the whole call, a conflict or one file's record the store cannot decode, is
// split until the file it belongs to stands alone.
func storeWide(err error) bool {
	return errors.Is(err, merrs.ErrClosed) ||
		(errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, merrs.ErrTxnConflict))
}

// bounded is ctx cut at the conflict bound, which bounds each store call the
// engine retries itself, an existence commit's, a phase 1's or a phase 2's,
// so a conflict the store keeps retrying is answered to the caller as one.
//
// ponytail: one bound, a second, for every such call, a slow one's included.
// Make it a setting, or derive it from the store's transaction limits, when a
// healthy commit is seen to take near it.
func (e *Engine) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, time.Duration(e.conflictBound.Load()), errBoundCut)
}

// batchConflictBound bounds an existence commit of more than one file, so a
// batch the store keeps retrying on a conflict splits after about one attempt
// rather than after the whole conflict bound: under a steady stream of
// namespace writes every level of the split conflicts again, and at a second
// a level the files beside the conflicting one waited seconds, not the few
// extra transactions the split promises (RFC 8 §5.2). Every call of such a
// batch's split takes it, a leaf's included, so a leaf that keeps conflicting
// holds the half after it no longer; a batch of one file keeps the conflict
// bound, since nothing waits behind it.
//
// ponytail: a fixed 50 ms. The bound only stops the store's retries on a
// backend whose attempt ignores its context, but a backend that cuts an
// attempt at it reads a healthy batch slower than 50 ms as a store-wide
// failure and backs the batch off. Upgrade to a one-attempt update for the
// group commit, a change to kv's Update and Existence.Commit that answers a
// conflict after a single attempt, when a batch is seen to take near the
// bound or a backend cuts attempts at their context.
const batchConflictBound = 50 * time.Millisecond

// errBoundCut is the cause of a store call's context the conflict bound cut,
// or a batch's batchConflictBound, which tells the self-fence that cut from
// the caller's own (callerEnded).
var errBoundCut = errors.New("engine: the conflict bound cut the store call")

// settle ends c's part in its batch under its entry's lock: a committed file
// loses the operations the batch claimed, whose Dones it returns, is settled
// in the journal through the newest of them, and is put back on the due set
// if it holds others; a failed one has its claim released, keeps them and is
// retried at retry. A claimed write a failed window dropped leaves either way,
// its Done having run when it was dropped. The in-batch mark is cleared and
// its waiters woken; the entry is dropped once it holds nothing.
func (e *Engine) settle(g *groupCommit, c captured, ok bool, retry time.Time) (dones []func()) {
	fe := c.fe
	e.files.lock(fe)
	var through journal.Version
	kept := fe.ops[:0]
	for _, op := range fe.ops {
		switch {
		case !op.claimed:
			kept = append(kept, op)
		case op.dropped: // a failed window took it out of the batch; its Done ran then
		case ok:
			through = op.version // the claimed are in version order: the last is the newest
			if op.done != nil {
				dones = append(dones, op.done)
			}
			e.pendingApplied.Add(1)
		default: // the claim is released for the retry
			op.claimed = false
			kept = append(kept, op)
		}
	}
	clear(fe.ops[len(kept):])
	fe.ops = kept
	if through != (journal.Version{}) {
		e.files.removals.Add(1) // committed operations left the entry: see Allocation
	}
	fe.inBatch = false
	close(fe.batchDone)
	fe.batchDone = nil
	if len(fe.ops) > 0 {
		g.mu.Lock()
		d := g.due[c.f]
		if d == nil {
			d = &dueFile{b: c.b, oldest: fe.ops[0].at}
			g.due[c.f] = d
		}
		if !ok {
			// A failed file is retried as soon as its backoff allows, not
			// once its age comes round again.
			d.now, d.notBefore = true, retry
		}
		g.mu.Unlock()
	} else if !ok {
		// Its writes left the batch dropped, so nothing of it is retried.
		g.clearFailing(c.f)
	}
	e.files.unlock(c.f, fe)
	if ok && through != (journal.Version{}) {
		// The journal may drop what it keeps for recovery of f's existence
		// through the version the store now holds.
		c.b.h.Settle(fileID(c.f), through)
	}
	return dones
}

// commitNow commits f's pending existence now, joining the group commit: it
// marks f due at once and waits until a batch covers every operation f held
// when called, which a batch already in flight that captured fewer does not,
// or until ctx ends. An operation the group commit does not capture, a
// removal's, is waited for until ctx ends. Over a read-only journal, which no
// batch syncs, f holding operations answers at once as journalErr does (RFC 8
// §11.2); f holding none answers nil, a read-only journal or not.
func (e *Engine) commitNow(ctx context.Context, b *binding, f entity.FileID) error {
	fe := e.files.lockOf(f)
	if fe == nil {
		return nil
	}
	if len(fe.ops) == 0 { // alive for an admitted write or a registration only
		e.files.unlock(f, fe)
		return nil
	}
	target := fe.ops[len(fe.ops)-1].version
	e.files.unlock(f, fe)
	return e.commitThrough(ctx, b, f, target)
}

// commitThrough is commitNow covering f's operations at or below target only.
// A journal read-only when it starts, or turned read-only while it waits, as
// when the batch it drove fails its sync, answers at once as journalErr does;
// operations a batch already committed answer nil first.
func (e *Engine) commitThrough(ctx context.Context, b *binding, f entity.FileID, target journal.Version) error {
	g := b.gc
	for {
		g.mu.Lock()
		closed, lost, returned := g.closed, g.halted, g.returned
		g.mu.Unlock()
		if e.covered(f, target) {
			g.mu.Lock()
			// The ask is answered, unless a later caller asked through a
			// version above target; a later write is due by its age.
			if d := g.due[f]; d != nil && d.now && d.asked.Compare(target) <= 0 {
				d.now = false
			}
			g.mu.Unlock()
			return nil
		}
		if closed {
			return errClosed
		}
		if lost {
			return errLost
		}
		if ro := b.j.Stats().ReadOnly; ro.ReadOnly {
			return e.journalErr(b.dev, readOnly(ro))
		}
		// A removal holding f's guard commits f's operations below it in its
		// own phase 1, and no batch captures f meanwhile: wait for the guard
		// rather than asking a batch that would only skip f again.
		if ch := e.guardOf(f); ch != nil {
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		g.mu.Lock()
		d := g.due[f]
		if d == nil {
			d = &dueFile{b: b, oldest: e.d.Clock.Now()}
			g.due[f] = d
		}
		d.now = true
		if target.Compare(d.asked) > 0 {
			d.asked = target
		}
		g.mu.Unlock()
		g.poke()
		select {
		case <-returned:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// covered reports that f holds no operation at or below v.
func (e *Engine) covered(f entity.FileID, v journal.Version) bool {
	fe := e.files.lockOf(f)
	if fe == nil {
		return true
	}
	defer e.files.unlock(f, fe)
	return len(fe.ops) == 0 || fe.ops[0].version.Compare(v) > 0
}

// waitBatch returns once f is in no batch, or at ctx's end: a commit of f
// that starts after it cannot overtake one in flight.
func (e *Engine) waitBatch(ctx context.Context, f entity.FileID) error {
	for {
		fe := e.files.lockOf(f)
		if fe == nil || !fe.inBatch {
			if fe != nil {
				e.files.unlock(f, fe)
			}
			return nil
		}
		ch := fe.batchDone
		e.files.unlock(f, fe)
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
