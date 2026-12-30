package engine

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// defaultVersionBlock is the version block of an engine whose Deps leave it
// zero (RFC 8 §2.7, proposal: 2²⁴ versions).
const defaultVersionBlock = 1 << 24

var (
	// errJournalLost refuses the shares of a device whose recorded journal
	// is missing or foreign: a lost device, until an operator acknowledges
	// the loss (RFC 8 §2.5).
	errJournalLost = errors.New("engine: the journal recorded for the device is missing or foreign")
	// errNotRecorded refuses the shares of a device the store records no
	// journal for, while its directory holds one: foreign, or of this
	// installation and not recorded (RFC 8 §2.5).
	errNotRecorded = errors.New("engine: no journal is recorded for the device")
	// errUnidentified refuses the shares of a device the store records no
	// journal for, while its directory holds segments and no format file
	// (RFC 28 §3.4).
	errUnidentified = errors.New("engine: the device holds segments and no format file")
	// errNotRaised fails a Start whose raise answered no incarnation for a
	// shard it serves (RFC 8 §2.5, step 2).
	errNotRaised = errors.New("engine: the start raise answered no incarnation for a served shard")
	// errReconcileOwed refuses the shares of a journal whose metadata
	// reconcile is still owed at start: a debt the journal cannot settle
	// itself, or one whose start-time settle did not finish (RFC 8 §2.5).
	errReconcileOwed = errors.New(
		"engine: the journal owes a metadata reconcile, which this version does not run",
	)
)

// unsuitableRetry is the interval of the retried open of a journal refused as
// unsuitable: the probe constant of RFC 1 §5.4, which RFC 8 §2.5 names for
// unsuitable storage.
const unsuitableRetry = 30 * time.Second

// unreadableRetry is the interval of the retried open of a journal refused on
// an unread range, which waits on a device rather than a probe (RFC 8 §2.5).
const unreadableRetry = 60 * time.Second

// opened is what start steps 1 and 2 leave for Start to publish: the
// journal with its version limit, nil when the journal did not open (a
// journal that owes a reconcile is refused and stays open); the share
// table; the shares refused and the conditions raised; and the shards step 2
// raised.
type opened struct {
	dir     string // the device
	journal *versionLimit
	table   bindings
	stats   Stats
	raised  []entity.ShardID

	// unsuitable is set when the device's Open refused the journal — a
	// directory the platform profile refuses, or a refusal the journal makes
	// itself at recovery: the shares stay unattached and the open is to be
	// retried.
	unsuitable bool

	// owed is set when the journal opened owing a metadata reconcile that
	// is still owed after the start-time settle: it stays open and its
	// shares are refused for good, as no retry clears the debt.
	owed bool

	// tags is what the store records for each share's tag, read at step 1.
	tags map[entity.ShareID]entity.TagRecord

	// stranded is the tags step 5 stranded, which the salvage rounds export.
	stranded []journal.ShareTag

	// removals are the work steps 3 and 4 found, listed for their journal's
	// removal source once the table is published.
	removals []queuedRemoval

	// undoRebuilds takes back, in reverse, what the rebuilt clones put on the
	// files: their registrations and the destination's guard and entry. A
	// start step that fails after a rebuild runs it, so Start can run again.
	undoRebuilds []func()

	// unapplied are the files step 3 skipped for an unread or undecodable
	// record, held out of service once the table is published.
	unapplied []unappliedFile

	// cloneFiles are the source and destination files of the clones steps 3
	// and 4 rebuilt.
	cloneFiles []unappliedKey
}

// takeBack takes back, in reverse, what the clones the steps rebuilt put on
// the files.
func (o *opened) takeBack() {
	for i := len(o.undoRebuilds) - 1; i >= 0; i-- {
		o.undoRebuilds[i]()
	}
}

// openJournal is start step 1 for device dir (RFC 8 §2.5): over id, the
// journal identity the store records for it, shares, the handed shares that
// live there, and tags, the share records that do, it reads the shares'
// version limits and floors from the store, opens the journal with the
// identity and the largest floor, forgets the tags of finished removals,
// placed or not, gives each served share its handle, then writes every served
// share's version limit and passes it to the journal. all is every share
// record of the installation, whose tags step 5 strands none of. held is the
// handed shares the placement holds back, which hold back the shares an
// unfinished clone ties to them. Each thing it opens is pushed on u, for
// Start to close on a failure.
func (e *Engine) openJournal(
	ctx context.Context,
	dir string,
	id journal.JournalID,
	shares []Share,
	held []heldShare,
	tags, all map[entity.ShareID]entity.TagRecord,
	u *undo,
) (opened, error) {
	ids := floorShares(shares, tags)

	limits, err := e.d.Lifecycle.VersionLimits(ctx, ids)
	if err != nil {
		return opened{}, fmt.Errorf("engine: start: read the version limits: %w", err)
	}

	// decision: the start's reads take Start's ctx, which carries no
	// deadline, so on a store that is down or answers only conflicts a start
	// waits rather than fails, as every read here does: a deadline on one of
	// them would only move the wait to the next. No read here grows with the
	// installation past what one store transaction holds, so a wait is the
	// store's, never a read that cannot fit. Overturned if a start is seen
	// waiting where an operator needed it to fail, when Start gets a deadline
	// of its own.
	stored, err := e.d.Content.VersionFloor(ctx, ids)
	if err != nil {
		return opened{}, fmt.Errorf("engine: start: read the version floor: %w", err)
	}

	floor := journal.VersionFromBytes(openFloor(stored, limits))

	// A device with no journal recorded has no marks either, and Open
	// refuses it: reading them would only raise the zero identity's open
	// generation.
	var recorded []entity.SyncMark
	var gen entity.OpenGen
	if id != (journal.JournalID{}) {
		if recorded, gen, err = e.d.Lifecycle.SyncMarks(ctx, id); err != nil {
			return opened{}, fmt.Errorf("engine: start: read the sync marks of %s: %w", dir, err)
		}
	}

	j, err := e.d.Open(ctx, dir, floor, id, recorded)
	if err != nil {
		return e.refuseDevice(dir, id, shares, tags, err)
	}

	u.push(j.Close)

	if err := forgetFinished(ctx, j, all); err != nil {
		return opened{}, err
	}

	vl := newVersionLimit(j, marks{journal: id, gen: gen, dir: dir})

	// decision: RFC 8 §2.5 gates each file until the reconcile visits it. A
	// debt of lost writes alone is settled here: the open recovered their
	// extents, so the replay applies them and the shares serve. A debt the
	// journal cannot account for — a corrupt record whose replacement loss
	// does not carry its effect, a range no verifying header covers, or one
	// an earlier open left unfollowed — refuses the whole journal, kept open
	// so a removed share's tag can still be forgotten and Close closes it,
	// and with the tags kept, or the unclaimed-tag step would strand every
	// share's. Withdraw the refusal when the engine runs the reconcile at
	// start.
	rec := j.Stats().Recovery
	if rec.Owed && !rec.UnnamedDebt {
		// The open proved every lost record's identity: the reconcile owes
		// only its bookkeeping. Settle it before any share is served, so a
		// restart does not count the ranges again; a settle that cannot
		// finish leaves the debt and falls through to the refusal.
		if err := j.Reconciled(ctx); err != nil {
			e.d.Logger.Debug("settle the journal's reconcile", "device", dir, "err", err)
		}
		rec = j.Stats().Recovery
		// decision: a settle held back by a snapshot hold, headroom or
		// a device error fails closed until the next restart re-offers
		// the steps. Start has no bounded event to wait for; overturned
		// by a runtime retry that can wait on the hold or the headroom.
	}
	if rec.Owed {
		o := e.refuse(
			dir, shares, tags, errReconcileOwed,
			unreconciledCondition(dir, id, rec.Ranges, rec.UnnamedDebt, rec.Unaccounted),
		)
		o.dir, o.journal, o.tags, o.owed = dir, vl, all, true

		return o, nil
	}

	o := opened{
		dir:     dir,
		journal: vl,
		table:   removedBindings(dir, tags),
		stats:   newStats(),
		tags:    all,
	}

	// A share Bind would refuse is refused here alone: it is not attached,
	// Stats names it and Start logs it, while the other shares are served.
	refused := map[entity.ShareID]error{}

	for _, s := range shares {
		if _, removed := o.table[s.ID]; !removed {
			if err := validShare(s); err != nil {
				refused[s.ID] = err
			}
		}
	}

	// A share the placement holds back is refused as one refused here is, so
	// a clone between it and a share of this device holds that share back;
	// it is not served here either way. One whose removal reached its offload
	// step ties nothing, as a removed share placed here does not.
	tied := slices.Clip(shares)
	for _, h := range held {
		if st := all[h.ID].State; st == entity.TagOffloaded || st == entity.TagForgotten {
			continue
		}
		refused[h.ID] = h.err
		tied = append(tied, h.Share)
	}

	if len(refused) > 0 {
		if err := e.holdBackClones(ctx, j, tied, o.table, refused, floor); err != nil {
			return opened{}, err
		}
	}

	var served []Share

	for _, s := range shares {
		if _, removed := o.table[s.ID]; removed {
			continue
		}

		if err := refused[s.ID]; err != nil {
			o.stats.Shares[s.ID] = ShareStats{Device: dir, Refused: err}

			continue
		}

		// The journal's floor is at least the share's floor and limit.
		h, err := j.Share(s.Tag, s.Limit, floor)
		if err != nil {
			return opened{}, fmt.Errorf("engine: start: open share %v on %s: %w", s.ID, dir, err)
		}

		u.push(h.Close)

		b := &binding{
			share: s,
			dev:   dir,
			j:     j,
			vl:    vl,
			h:     h,
			seq:   e.opened.Add(1),
		}
		b.state.Store(uint32(s.State))
		b.settings.Store(&s.Settings)
		o.table[s.ID] = b
		served = append(served, s)
	}

	limit, err := e.writeLimits(ctx, j, served)
	if err != nil {
		return opened{}, err
	}

	vl.last.Store(limit.Counter)

	return o, nil
}

// cloneEdge is a clone not done between two shares Start was handed: into a
// file of dst, from a file of src.
type cloneEdge struct{ dst, src entity.ShareID }

// holdBackClones adds to refused every share an unfinished clone ties to a
// refused one, until none is added: the destination of a clone whose source
// is refused, which cannot be rebuilt without its source, and the source of a
// clone whose destination is refused, whose registration only the
// destination's rebuild installs, so a write into its cloned range would
// otherwise be admitted before the clone is done. Each stays refused until
// the next start, as a share refused for its settings does. The clones are
// read as start steps 3 and 4 read them: each share's clone markers above its
// applied version in the journal, and its clone removals not done in the
// store.
//
// ponytail: the read is a second pass over every handed share's journal
// changes above applied and its unfinished-removal index, run on a device when
// one of its shares is refused, and on every device while the placement holds
// back a handed share, each such share adding a removal-index read and a
// handle on a journal that may hold none of its records. Fold it into steps 3
// and 4 if a start with a refused share is seen taking twice as long.
//
// decision: a share refused for a zero tag or a negative limit has no journal
// handle to open, so only its removals are read, not its markers: a clone
// before its phase 1 into such a share leaves its source served. Read its
// markers too once the journal can list a tag's files without a handle.
func (e *Engine) holdBackClones(
	ctx context.Context,
	j Journal,
	shares []Share,
	removed bindings,
	refused map[entity.ShareID]error,
	floor journal.Version,
) error {
	handed := map[entity.ShareID]bool{}
	var edges []cloneEdge
	var unreadShares []entity.ShareID // shares holding a file whose clone markers could not be read

	for _, s := range shares {
		if _, gone := removed[s.ID]; gone {
			continue
		}

		handed[s.ID] = true

		srcs, unread, err := e.cloneSources(ctx, j, s, floor)
		if err != nil {
			return err
		}

		if unread {
			unreadShares = append(unreadShares, s.ID)
		}

		for _, src := range srcs {
			edges = append(edges, cloneEdge{dst: s.ID, src: src})
		}
	}

	for added := true; added; {
		added = false

		for _, c := range edges {
			if !handed[c.dst] || !handed[c.src] || (refused[c.dst] == nil) == (refused[c.src] == nil) {
				continue
			}

			if refused[c.src] != nil {
				refused[c.dst] = fmt.Errorf("engine: share %v: an unfinished clone into it reads share %v, refused at start: %w",
					c.dst, c.src, vfserr.ErrUnavailable)
			} else {
				refused[c.src] = fmt.Errorf("engine: share %v: the source of an unfinished clone into share %v, refused at start: %w",
					c.src, c.dst, vfserr.ErrUnavailable)
			}

			added = true
		}

		// decision: a share holding a file whose journal record is unread is
		// refused as the destination of an unfinished clone from any share
		// refused at start, whether or not the file holds one: its clone
		// markers cannot be read, so the clone's source cannot be read, and serving
		// the destination could let a rebuild read a refused share. It fails
		// closed. The share stays refused until the next start, as every
		// share this pass refuses does, and that start reads the markers once
		// the record reads and refuses it only for a clone it finds. A share
		// the placement holds back at Start counts on every device, as its
		// former device is unknown, so one unmatched share refuses such a
		// share on each device. Overturned by a retry that re-evaluates a
		// refused share within the process.
		for _, dst := range unreadShares {
			if refused[dst] != nil {
				continue
			}

			for _, src := range shares {
				if src.ID == dst || !handed[src.ID] || refused[src.ID] == nil {
					continue
				}

				refused[dst] = fmt.Errorf("engine: share %v: a file's journal record is unread, so an unfinished clone into it from share %v, refused at start, cannot be ruled out: %w",
					dst, src.ID, vfserr.ErrUnavailable)
				added = true

				break
			}
		}

		// decision: a share refused for any reason that holds a file whose
		// journal record is unread also holds back every other share Start was
		// handed: the file's clone markers cannot be read, so a clone into it
		// may read any of them, and a destination refused at start refuses its
		// source (above). The ceiling is every handed share, whether or not any
		// clone exists. Overturned by a journal that names the clones of an
		// unread file.
		for _, dst := range unreadShares {
			if refused[dst] == nil {
				continue
			}

			for _, src := range shares {
				if src.ID == dst || !handed[src.ID] || refused[src.ID] != nil {
					continue
				}

				refused[src.ID] = fmt.Errorf("engine: share %v: share %v, refused at start, holds a file whose journal record is unread, so an unfinished clone from this share cannot be ruled out: %w",
					src.ID, dst, vfserr.ErrUnavailable)
				added = true
			}
		}
	}

	return nil
}

// cloneSources is the source share of every clone not done into a file of
// share s: from its journal markers above the file's applied version, and
// from its clone removals not done. unread is that a file of the share was
// left out because its journal record is unread, so its markers cannot be read.
func (e *Engine) cloneSources(ctx context.Context, j Journal, s Share, floor journal.Version) (srcs []entity.ShareID, unread bool, err error) {
	var out []entity.ShareID

	for u, err := range e.d.Content.UnfinishedRemovals(
		ctx,
		s.ID,
		uint64(s.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			return nil, false, listingError(s.ID, u, err)
		}

		if u.Removal.Kind == entity.RemoveClone && !u.Removal.Done && u.Removal.Clone != nil {
			out = append(out, u.Removal.Clone.SrcShare)
		}
	}

	if s.Tag == 0 || s.Limit < 0 {
		return out, false, nil
	}

	h, err := j.Share(s.Tag, s.Limit, floor)
	if err != nil {
		return nil, false, fmt.Errorf("engine: start: open share %v to read its clones: %w", s.ID, err)
	}

	defer func() { _ = h.Close() }()

	for id := range h.Files() {
		f := entity.FileID(id.Bytes())

		applied, err := e.d.Existence.Applied(ctx, s.ID, f)
		if errors.Is(err, entity.ErrStale) {
			continue
		}

		if err != nil {
			return nil, false, fmt.Errorf("engine: start: read the applied version of file %v: %w", f, err)
		}

		changes, err := changesSince(ctx, h, id, journal.VersionFromBytes(applied))
		if errors.Is(err, journal.ErrUnreadable) {
			// The replay skips the file too; its clone markers stay unread
			// here, which holdBackClones reads as a clone it cannot rule out.
			unread = true

			continue
		}

		if err != nil {
			return nil, false, fmt.Errorf("engine: start: read the journal's changes of file %v: %w", f, err)
		}

		for _, c := range changes {
			if c.Kind == journal.ChangeCloneTarget && c.Clone != nil {
				out = append(out, entity.ShareID(c.Clone.SrcShare))
			}
		}
	}

	return out, unread, nil
}

// retryUnsuitable is the retried open of a journal Start refused — as
// unsuitable, or with the journal's own refusal at recovery — one goroutine
// for the journal: every retryInterval it runs
// the start steps again over shares, until the journal attaches or Close
// cancels it (RFC 8 §2.5); atStart is the handed shares Start's placement held
// back, which tie clones at each retry. It runs only once Start has
// published, so a Start that fails leaves none.
func (e *Engine) retryUnsuitable(dir string, shares []Share, atStart []heldShare) {
	defer e.retrying.wg.Done()

	for {
		select {
		case <-e.d.Clock.After(e.retryInterval(dir)):
		case <-e.retrying.ctx.Done():
			return
		}

		if e.attachLate(e.retrying.ctx, dir, e.latestShares(shares), atStart) {
			return
		}
	}
}

// latestShares is shares with each replaced by the newest Share a Bind
// carried for it while the retry waited.
//
// decision: a Bind during the retry replaces only a share Start was handed;
// a share Start was not handed is not attached by the retry, and its Bind
// after the attach binds it as any Bind does. Widen it if a node is seen
// waiting on a share that only the attach could bind.
func (e *Engine) latestShares(shares []Share) []Share {
	e.mu.Lock()
	defer e.mu.Unlock()

	out := slices.Clone(shares)
	for i, s := range out {
		if l, ok := e.retrying.latest[s.ID]; ok {
			out[i] = l
		}
	}

	return out
}

// retryInterval is the wait before the next retried open: that of the
// condition the latest open published, so each retry follows its cause. Any
// other cause retries at the unsuitable interval.
func (e *Engine) retryInterval(dir string) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, c := range e.health.Journals[dir].Conditions {
		if c.Name == conditionJournalRangeUnreadable {
			return unreadableRetry
		}
	}

	return unsuitableRetry
}

// attachLate is one retried open and, when it succeeds, the late attach: the
// start steps for the journal, whose shares are then published as Start's
// are. It reports whether the retry is over, because the shares attached, were
// refused for good, or the engine is closing.
//
// The closed state Close sets is checked before the open, and again under the
// lifecycle mutex before anything is published, so a retry inside Open when
// Close begins starts no group commit and no work scheduler after Close stopped
// them (RFC 8 §2.5 stop steps 2 and 3: no background work outlives a
// component it uses). The mutex covers only that check and the publish;
// what the retry opened is closed after it is released, never across I/O
// (RFC 8 §2.3), and Close joins the retry before it closes anything.
func (e *Engine) attachLate(ctx context.Context, dir string, shares []Share, atStart []heldShare) bool {
	if e.closed.Load() {
		return true
	}

	var u undo

	p, err := e.place(ctx)
	if err == nil {
		var tags map[entity.ShareID]entity.TagRecord

		// The device's shares as placed now: one moved off the device since
		// is not attached here, and is held back with those the match refuses.
		// Start's held shares tie clones here too.
		//
		// decision: a share Start held stays held at every retry, even one
		// corrected onto this device since: Bind refuses it too until the next
		// start, so it is served nowhere before then. Drop the atStart entries
		// p.on now places here if Bind ever serves a corrected share.
		//
		// ponytail: a share a Bind refuses after Start ties no clone at a
		// retried open, since atStart is fixed at Start and e.unmatched keeps
		// no Share. Keep the refused Share beside its refusal if a clone into
		// a share a Bind refused is seen served at a late attach.
		held := p.held(e.d.Devices, dir, shares)
		shares, tags = p.on(e.d.Devices, dir, shares)

		var o opened

		o, err = e.startOver(ctx, dir, p.ids[dir], shares, append(slices.Clip(atStart), held...), tags, p.tags, &u)
		if err == nil {
			return e.attached(dir, p, o, held, &u)
		}

		err = u.unwind(err)
	}

	e.retryFailed(ctx, dir, err)

	return false
}

// attached ends a retried open of device dir whose steps succeeded: a journal
// open is published as Start's is, unless Close began, and o's refusal ends
// the retry or not as retryRefused says; held is the shares the retry was
// for that the placement holds back, recorded once the retry is over. It
// reports whether the retry is over.
func (e *Engine) attached(dir string, p placement, o opened, held []heldShare, u *undo) bool {
	if o.journal == nil {
		return e.retryRefused(&o, held)
	}

	// The lines come before the publish, as retryRefused's do, and before the
	// lock: once published, Bind may write the map they read.
	e.logRefused(&o)

	var (
		q       *journalQueue
		claimed bool
	)

	e.mu.Lock()

	closed := e.closed.Load()
	if !closed {
		for _, b := range o.table {
			if !b.removed {
				b.gc = e.groupCommitFor(b.j, b.vl.open)
			}
		}

		// Claimed before the publish, so no Bind that follows it starts the
		// scheduler before these shares are in.
		q = e.queueOf(o.journal.j)
		claimed = q.claim()

		e.publishOpened(&o)

		// A share placed here at Start whose shards moved since is not
		// attached: it forgets its old device and is held back as Start
		// holds one the match refuses, since its records in this device's
		// journal are not replayed anywhere else.
		for id, d := range e.placed {
			if d == dir && p.of[id] != dir {
				delete(e.placed, id)
			}
		}

		for id, d := range p.of {
			if d == dir {
				e.placed[id] = d
			}
		}

		e.hold(held)
	}

	e.mu.Unlock()

	if closed {
		o.takeBack()

		_ = u.unwind(errClosed)
	} else {
		e.logHeld(dir, held)
		// decision: unlike Start's, these adds run with Binds let in, so a
		// Bind of a share while its add is under way may answer
		// ErrDelay(DelayConflict), and its caller binds again; nothing is
		// lost, as that add completes the share or, if it fails, a later
		// Bind's add does. Hold Binds off here if a caller cannot retry.
		e.addShares(q, claimed, o.table)
	}

	return true
}

// retryRefused is the end of a retried open that opened no journal and failed
// no step: Open refused the shares again, or found the journal lost or not
// recorded. A refusal as unsuitable goes on, with what Stats names for it
// now; any other outcome is final, as it is at Start: a journal missing or
// foreign raises journal_lost and waits for an operator, and one not recorded
// raises nothing, as its content is intact (RFC 8 §2.5). A final outcome also
// records held, the waited shares the placement holds back. It reports whether
// the retry is over.
func (e *Engine) retryRefused(o *opened, held []heldShare) bool {
	// The retry ends here, as a refused Start leaves its shares: each share
	// is logged at Warn, so an operator sees why the timer stopped. The lines
	// come before the publish below, which is the event a caller waits on.
	if !o.unsuitable {
		e.logRefused(o)
		e.logHeld(o.dir, held)
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	e.publishHealth(o)

	// Recorded only once the retry is over: while it goes on, Bind answers
	// the retry's delay.
	if !o.unsuitable {
		e.hold(held)
	}

	return !o.unsuitable
}

// hold records each held share's refusal until the next start, as Start
// records one the match refuses. The caller holds mu.
func (e *Engine) hold(held []heldShare) {
	for _, h := range held {
		e.unmatched[h.ID] = h.err
	}
}

// logHeld logs each share a retried open of device dir held back, at Warn.
func (e *Engine) logHeld(dir string, held []heldShare) {
	for _, h := range held {
		e.d.Logger.Warn("share refused at a retried open", "share", h.ID, "device", dir, "err", h.err)
	}
}

// publishHealth makes o's refusals and conditions the health of o's device,
// replacing what it held for that device alone, and records whether the
// device waits for a retried open. The caller holds mu.
func (e *Engine) publishHealth(o *opened) {
	h := e.health.clone()

	for id, sh := range h.Shares {
		if sh.Device == o.dir {
			delete(h.Shares, id)
		}
	}

	delete(h.Journals, o.dir)
	maps.Copy(h.Shares, o.stats.Shares)
	maps.Copy(h.Journals, o.stats.Journals)
	e.health = h

	if o.unsuitable {
		e.unsuitable[o.dir] = true
	} else {
		delete(e.unsuitable, o.dir)
	}
}

// logRefused logs each share the retried open refused for good, at Warn.
func (e *Engine) logRefused(o *opened) {
	for id, sh := range o.stats.Shares {
		e.d.Logger.Warn(
			"share refused by the retried open, which is not retried again",
			"share", id, "device", sh.Device, "err", sh.Refused,
		)
	}
}

// retryFailed records err, which stopped a retried open or its late attach,
// as the cause Stats names for the unattached shares and journal_unsuitable
// carries, and logs it. An error of a context Close cancelled is no cause.
//
// decision: only journal_unsuitable's cause is refreshed when a retried open
// fails at a step rather than a refusal, so journal_open_refused and
// journal_range_unreadable keep the refusal that armed the retry while each
// share's Refused names the newer error; refresh them too once anything
// reads their cause across a failed retry.
func (e *Engine) retryFailed(ctx context.Context, dir string, err error) {
	if ctx.Err() != nil {
		return
	}

	e.d.Logger.Warn("retried open of the journal failed", "device", dir, "err", err)

	e.mu.Lock()
	defer e.mu.Unlock()

	h := e.health.clone()

	for id, sh := range h.Shares {
		if sh.Device == dir {
			sh.Refused = err
			h.Shares[id] = sh
		}
	}

	js := h.Journals[dir]

	for i, c := range js.Conditions {
		if c.Name == conditionJournalUnsuitable {
			js.Conditions[i].Cause = err
		}
	}

	h.Journals[dir] = js
	e.health = h
}

// raiseAtStart is start step 2 (RFC 8 §2.5): it raises the incarnation of
// the shard of every share step 1 gave a handle, in the start form, as the
// restart lost the shards' open state (RFC 16 §3), and puts the incarnation
// it wrote on each share's binding. It is one store call, which splits the
// shards into transactions of at most K keys. The table is published only
// after it returns, so no write answers a verifier before the last of them
// commits. A failure fails Start, and the next Start raises every shard
// again, those an earlier attempt raised included. So does an answer that
// names no incarnation for a served shard: bound at zero, the shard would
// repeat its verifier and its grace instance.
func (e *Engine) raiseAtStart(ctx context.Context, o *opened) error {
	var shards []entity.ShardID

	for _, b := range o.table {
		if !b.removed {
			shards = append(shards, b.share.Shard)
		}
	}

	incs, err := e.d.Lifecycle.RaiseAtStart(ctx, shards)
	if err != nil {
		return fmt.Errorf("engine: start: raise the shards' incarnations: %w", err)
	}

	for _, b := range o.table {
		if b.removed {
			continue
		}

		inc, ok := incs[b.share.Shard]
		if !ok {
			return fmt.Errorf(
				"engine: start: shard %d of share %v: %w",
				b.share.Shard,
				b.share.ID,
				errNotRaised,
			)
		}

		b.incarnation = inc
	}

	for id := range incs {
		o.raised = append(o.raised, id)
	}

	return nil
}

// refuseDevice answers an Open that failed. A refusal it makes leaves every
// share on the device unattached and named, with the device and the cause,
// and Start goes on; a lost journal raises journal_lost, a directory the
// platform profile refuses raises journal_unsuitable, and a refusal the
// journal makes itself at recovery — a record its recovery cannot copy, an
// unreadable range — raises journal_open_refused or
// journal_range_unreadable, each left to the retried open (RFC 8 §2.5,
// RFC 1 §3, RFC 28 §4.4). Any other error fails Start.
//
// decision: an error a check meets, rather than a refusal it makes, still
// fails Start as any other failing step does, and stops every share of the
// node. The journal declares its own open refusals — ErrOpenRefused for the
// recovery rules, ErrUnreadable for bytes no bounded read completed — and
// those are refused below and retried, told from a check's error by the
// sentinel they carry; ErrNotImplemented, which an unbuilt operation answers
// and which is never retried, is no refusal of the open and fails Start as
// any other error does. Every other error Open returns as itself (RFC 1 §3),
// the engine cannot tell it from an error of recovery, and it gets the answer
// an I/O error at recovery gets (RFC 8 §2.5). Overturned with the rule for every
// error at open, once a journal that fails to open at start for any cause
// but a missing or foreign journal is left closed and retried, as a refused
// reopen is.
//
// ponytail: withdrawn — the journal declares ErrUnreadable for a range it
// cannot read, and the open refuses on it below, raising
// journal_range_unreadable and retried as this marker asked, so the ceiling
// it named, one unreadable sector stopping the node, is gone. What stays
// narrow is the condition's detail: the ranges are named in one Detail
// string, not in a field of their own, until a consumer needs them as
// values.
//
// decision: with no journal recorded for the device, an empty directory fails
// Start and a segment with no format file refuses the device's shares (RFC 8
// §2.5, step 1). A node with any device that has nothing recorded and whose
// directory holds neither a journal nor a segment does not start: it is a
// configuration error, not a lost device. Overturned by a
// deployment that must serve its other devices while one is still being
// initialised.
func (e *Engine) refuseDevice(
	dir string,
	expect journal.JournalID,
	shares []Share,
	tags map[entity.ShareID]entity.TagRecord,
	err error,
) (opened, error) {
	if errors.Is(err, journal.ErrUnsuitableStorage) {
		o := e.refuse(dir, shares, tags, err, unsuitableCondition(dir, expect, err))
		o.unsuitable = true

		return o, nil
	}

	// decision: the refusal branch keys on ErrOpenRefused, the sentinel the
	// journal declares for the refusals its recovery makes and leaves the
	// directory standing for, so a retry meets the same answer until the
	// recovery stops making it. ErrNotImplemented is left to fail Start: an
	// unbuilt operation is never retried, and retrying it every interval
	// would claim an answer the journal says no retry changes.
	if errors.Is(err, journal.ErrOpenRefused) {
		o := e.refuse(dir, shares, tags, err, openRefusedCondition(dir, expect, err))
		o.unsuitable = true

		return o, nil
	}

	if errors.Is(err, journal.ErrUnreadable) {
		o := e.refuse(dir, shares, tags, err, unreadableCondition(dir, expect, err))
		o.unsuitable = true

		return o, nil
	}

	cause, lost := openRefusal(expect, err)
	if cause == nil {
		if expect == (journal.JournalID{}) && errors.Is(err, journal.ErrNoJournal) {
			return opened{}, fmt.Errorf("engine: start: %s holds no journal and none is recorded for it: not initialised: %w", dir, err)
		}

		return opened{}, fmt.Errorf("engine: start: open the journal of %s: %w", dir, err)
	}

	if !lost {
		return e.refuse(dir, shares, tags, cause, nil), nil
	}

	c := Condition{
		Name: conditionJournalLost,
		Subject: Subject{
			Scope: ScopeJournal,
			ID:    hex.EncodeToString(expect[:]),
			Name:  dir,
		},
		Cause: err,
		Detail: "the journal recorded for the device is missing or foreign; " +
			"its shares wait for an operator to acknowledge the loss",
	}

	return e.refuse(dir, shares, tags, cause, &c), nil
}

// unsuitableCondition is journal_unsuitable for the device dir, whose open
// failed with cause: the platform profile's refusal, or, at a retry, the
// error that kept the shares unattached.
func unsuitableCondition(dir string, id journal.JournalID, cause error) *Condition {
	return &Condition{
		Name: conditionJournalUnsuitable,
		Subject: Subject{
			Scope: ScopeJournal,
			ID:    hex.EncodeToString(id[:]),
			Name:  dir,
		},
		Cause:  cause,
		Detail: fmt.Sprintf("the device's shares are not attached; the open is retried every %v", unsuitableRetry),
	}
}

// unreconciledCondition is journal_unreconciled for the device dir, whose
// journal opened owing a metadata reconcile that is still owed after the
// start-time settle, and names why: the lost removals or ranges this open
// counted, a corrupt record whose effect the journal cannot account for,
// the lost synced tails of a named debt whose settle did not finish, or an
// earlier open's debt when it counted none. No retry is armed: the debt is
// on disk.
func unreconciledCondition(
	dir string,
	id journal.JournalID,
	ranges []journal.NamedRange,
	unnamed bool,
	unaccounted bool,
) *Condition {
	cause := "the debt comes from an earlier open"
	switch {
	case len(ranges) > 0:
		r := ranges[0]
		what := "range(s) whose loss the journal accounts for"
		if unnamed {
			what = "lost synced tail(s) or range(s) that name no record"
		}
		cause = fmt.Sprintf(
			"this open counted %d %s, the first in segment %v at bytes %d to %d",
			len(ranges), what, r.Segment, r.Start, r.End,
		)
	case unaccounted:
		cause = "this open found a corrupt record whose effect the journal cannot account for"
	}

	return &Condition{
		Name: conditionJournalUnreconciled,
		Subject: Subject{
			Scope: ScopeJournal,
			ID:    hex.EncodeToString(id[:]),
			Name:  dir,
		},
		Cause: errReconcileOwed,
		Detail: cause + "; the device's shares are not served: " +
			"content a damaged range replaced could read as current",
	}
}

// openRefusedCondition is journal_open_refused for the device dir, whose
// open the journal itself refused with cause: a recovery rule the open
// cannot satisfy, retried with the open.
func openRefusedCondition(dir string, id journal.JournalID, cause error) *Condition {
	detail := "the journal refuses its own open at recovery; "

	return &Condition{
		Name: conditionJournalOpenRefused,
		Subject: Subject{
			Scope: ScopeJournal,
			ID:    hex.EncodeToString(id[:]),
			Name:  dir,
		},
		Cause:  cause,
		Detail: detail + "the device's shares are not attached; the open is retried every " + unsuitableRetry.String(),
	}
}

// unreadableCondition is journal_range_unreadable for the device dir, whose
// open the journal refused on bytes no bounded read completed. The ranges
// are read from the error's value, never from its text: one condition for
// the journal, counting them and listing the maxUnreadSample lowest by
// segment and offset.
func unreadableCondition(dir string, id journal.JournalID, cause error) *Condition {
	tail := fmt.Sprintf("the device's shares are not attached; the open is retried every %v", unreadableRetry)
	detail := "no segment ranges the value names; " + tail

	var ure *journal.UnreadableRangesError
	switch {
	case errors.As(cause, &ure) && ure.Format:
		// The format file carries no segment ranges: the value names the file.
		detail = "the format file is unreadable; " + tail
	case ure != nil && len(ure.Ranges) > 0:
		// A recovery appends its ranges phase by phase, so they are sorted
		// before the cut to list the lowest.
		ranges := slices.SortedFunc(slices.Values(ure.Ranges), func(a, b journal.SegmentRange) int {
			return cmp.Or(cmp.Compare(a.Segment, b.Segment), cmp.Compare(a.Off, b.Off))
		})
		sample := make([]unreadAt, min(len(ranges), maxUnreadSample))
		for i := range sample {
			sample[i].SegmentRange = ranges[i]
		}

		detail = unreadDetail(sample, len(ure.Ranges), tail)
	}

	return &Condition{
		Name: conditionJournalRangeUnreadable,
		Subject: Subject{
			Scope: ScopeJournal,
			ID:    hex.EncodeToString(id[:]),
			Name:  dir,
		},
		Cause:  cause,
		Detail: detail,
	}
}

// refuse is what Start publishes for a device whose shares stay unattached,
// each named with the device and cause, and the condition c the refusal
// raises for the device, if any.
func (e *Engine) refuse(
	dir string,
	shares []Share,
	tags map[entity.ShareID]entity.TagRecord,
	cause error,
	c *Condition,
) opened {
	o := opened{
		dir:   dir,
		table: removedBindings(dir, tags),
		stats: newStats(),
	}

	for _, id := range deviceShares(shares, tags) {
		o.stats.Shares[id] = ShareStats{
			Device:  dir,
			Refused: cause,
		}
	}

	if c != nil {
		o.stats.Journals[dir] = JournalStats{
			// The refusal shape carries no snapshot: nil is what no journal
			// open behind this entry reads as, not a zero Stats.
			Conditions: []Condition{*c},
		}
	}

	return o
}

// openRefusal is the cause the device's shares are refused with when Open
// failed with err under expect, and whether the journal is lost; nil when
// err is no refusal, and fails Start. With a journal recorded, one missing,
// foreign or unidentifiable is a lost device (RFC 8 §2.5, RFC 28 §3.4); with
// none recorded, a journal in the directory is not recorded, never a lost
// one, and segments with no format file are unidentified.
func openRefusal(expect journal.JournalID, err error) (cause error, lost bool) {
	recorded := expect != (journal.JournalID{})

	switch {
	case recorded && (errors.Is(err, journal.ErrNoJournal) ||
		errors.Is(err, journal.ErrIdentityMismatch) ||
		errors.Is(err, journal.ErrUnidentified)):
		return fmt.Errorf("%w: %w", errJournalLost, err), true
	case !recorded && errors.Is(err, journal.ErrIdentityMismatch):
		return fmt.Errorf("%w: %w", errNotRecorded, err), false
	case !recorded && errors.Is(err, journal.ErrUnidentified):
		return fmt.Errorf("%w: %w", errUnidentified, err), false
	}

	return nil, false
}

// forgetFinished runs Forget for every tag the journal names whose share's
// removal reads forgotten, before any share attaches (RFC 8 §2.5 step 1).
func forgetFinished(ctx context.Context, j Journal, tags map[entity.ShareID]entity.TagRecord) error {
	forgotten := map[journal.ShareTag]bool{}

	for _, r := range tags {
		if r.State == entity.TagForgotten {
			forgotten[journal.ShareTag(r.Tag)] = true
		}
	}

	for tag := range j.Stats().Shares {
		if !forgotten[tag] {
			continue
		}

		if err := j.Forget(ctx, tag); err != nil {
			return fmt.Errorf("engine: start: forget tag %d: %w", tag, err)
		}
	}

	return nil
}

// writeLimits writes every served share's version limit a block above the
// journal's next version, as a tracked max-write in transactions of at most
// K keys, and only once they have committed passes it to the journal (RFC 8
// §2.7). It returns the limit it passed.
//
// decision: a share the store records as being removed, whose removal has
// not reached its offload step, is attached, so its resumed removal can
// unbind it and drop its tag, but the store skips its limit, and with no
// other share served the journal is passed a limit no store key holds. That
// is safe because such a share draws no version: admission refuses every
// call into it from the removal's mark (RFC 16 §2.3.2, step 1), its unbind
// admits nothing new (RFC 8 §2.3), and its tag's forget record carries no
// version (RFC 28 §3.3). A share bound later writes the journal's limit as
// its own before it draws one. Overturned if a share being removed can draw
// a version: then the start write covers it too.
func (e *Engine) writeLimits(
	ctx context.Context,
	j Journal,
	served []Share,
) (journal.Version, error) {
	limit := startLimit(j.NextVersion(), e.block)
	to := make(map[entity.ShareID]entity.JournalVersion, len(served))

	for _, s := range served {
		to[s.ID] = entity.JournalVersion(limit.Bytes())
	}

	if err := e.d.Lifecycle.RaiseVersionLimits(ctx, to); err != nil {
		return journal.Version{}, fmt.Errorf("engine: start: write the version limits: %w", err)
	}

	if err := j.SetVersionLimit(limit); err != nil {
		return journal.Version{}, fmt.Errorf("engine: start: set the version limit: %w", err)
	}

	return limit, nil
}

// removedBindings is a table holding a removed binding for every share whose
// removal has reached its offload step: its tag and no handle, so a content
// call or a Bind naming it answers ErrStale (RFC 8 §12.1).
func removedBindings(dir string, tags map[entity.ShareID]entity.TagRecord) bindings {
	t := bindings{}

	for id, r := range tags {
		if r.State != entity.TagOffloaded && r.State != entity.TagForgotten {
			continue
		}

		t[id] = &binding{
			share: Share{
				ID:  id,
				Tag: journal.ShareTag(r.Tag),
			},
			dev:     dir,
			removed: true,
		}
	}

	return t
}

// deviceShares is every share on the device and not being removed: each
// share record that is served, and each share handed to Start.
func deviceShares(shares []Share, tags map[entity.ShareID]entity.TagRecord) []entity.ShareID {
	seen := map[entity.ShareID]bool{}

	var out []entity.ShareID

	add := func(id entity.ShareID) {
		if seen[id] {
			return
		}

		seen[id] = true
		out = append(out, id)
	}

	for _, s := range shares {
		if r, ok := tags[s.ID]; !ok || r.State == entity.TagServing {
			add(s.ID)
		}
	}

	for id, r := range tags {
		if r.State == entity.TagServing {
			add(id)
		}
	}

	return out
}

// floorShares is every share whose version floor and limit count in the
// floor the journal opens with: every share record of the installation,
// being removed included, and every share handed to Start.
func floorShares(shares []Share, tags map[entity.ShareID]entity.TagRecord) []entity.ShareID {
	out := make([]entity.ShareID, 0, len(tags)+len(shares))

	for id := range tags {
		out = append(out, id)
	}

	for _, s := range shares {
		if _, ok := tags[s.ID]; !ok {
			out = append(out, s.ID)
		}
	}

	return out
}

// openFloor is the floor the journal opens with: the largest of the shares'
// version floor, which the store reads as one number over every share, and
// every share's version limit (RFC 8 §2.5 step 1, RFC 28 §3.1).
//
// decision: the floor is the largest of them, one number for the journal,
// above every version issued before a crash; the journal's own doc names the
// smallest limit, which is also safe, while RFC 8 §2.5 and §2.7, RFC 28 §3.1
// and RFC 1 §3 take the largest, which also covers a share whose limit was
// raised ahead of the others. Overturned if those RFCs name another number.
func openFloor(floor entity.JournalVersion, limits map[entity.ShareID]entity.JournalVersion) entity.JournalVersion {
	top := floor

	for _, v := range limits {
		top = entity.MaxVersion(top, v)
	}

	return top
}

// startLimit is the version limit start writes for every served share: a
// block above the journal's next version, with a zero epoch (RFC 1 §4.3).
func startLimit(next journal.Version, block uint64) journal.Version {
	return journal.Version{
		Counter: limitTarget(0, next.Counter, block),
	}
}

// undo is what Start has opened, closed in reverse when a step fails.
type undo struct {
	closers []func() error
}

// push records c to run when Start fails.
func (u *undo) push(c func() error) {
	u.closers = append(u.closers, c)
}

// unwind runs every closer in reverse and returns err, joined with any
// close that failed too.
func (u *undo) unwind(err error) error {
	errs := []error{err}

	for i := len(u.closers) - 1; i >= 0; i-- {
		if cerr := u.closers[i](); cerr != nil {
			errs = append(errs, cerr)
		}
	}

	if len(errs) == 1 {
		return err
	}

	return errors.Join(errs...)
}

// The version limit while the journal serves (RFC 8 §2.7).
const (
	rateWindow          = 60          // the seconds the peak version rate looks back over
	triggerSampling     = time.Second // the trigger's own sampling
	defaultExistenceAge = time.Second // RFC 13's proposed existence_age, with no settings
	retryFirst          = 10 * time.Millisecond
	retryMost           = time.Second
)

// The states of a journal's raise: none running, one running, and one running
// with a wake that came during it.
const (
	raiseIdle int32 = iota
	raiseRunning
	raisePending
)

// errLimitRefused is a raise whose limit the journal refused to take: no
// retry changes it.
var errLimitRefused = errors.New("engine: the journal refused the version limit")

// versionLimit is one journal's version limit while it serves: the limit last
// passed with SetVersionLimit, the versions drawn in each second, the raise
// lock, and the state of its raise.
type versionLimit struct {
	j    Journal
	open marks         // the identity and open generation Start read for this open of j; its group commit's marks writes carry them
	last atomic.Uint64 // the counter of the limit last passed with SetVersionLimit
	rate rateBuckets

	// lock is the raise lock, a one-slot channel so that a wait for it can
	// end at a context (RFC 0 §10.3): a raise holds it from its read of the
	// counter to its SetVersionLimit, across a store call, and an attach from
	// its limit write to its publish.
	lock  chan struct{}
	state atomic.Int32 // raiseIdle, raiseRunning or raisePending

	// refused is set once the journal refuses a limit: no raise changes
	// that, so no version wakes a raise again until the journal is opened
	// anew. refusal is the error that raise returned, which a Bind that
	// attaches a share to the journal fails with (RFC 8 §2.7); it is written
	// before refused is set and, like every other read of it, read under the
	// raise lock.
	refused atomic.Bool
	refusal error

	// changed is closed, and replaced, whenever a raise passes a new limit to
	// the journal or the journal refuses one, so a call refused by the version
	// limit waits on it for the raise (RFC 8 §10.2); waitMu guards the swap.
	waitMu  sync.Mutex
	changed chan struct{}
}

// newVersionLimit is the version limit of journal j for the open whose
// identity and open generation are open, its raise lock free.
func newVersionLimit(j Journal, open marks) *versionLimit {
	return &versionLimit{j: j, open: open, lock: make(chan struct{}, 1), changed: make(chan struct{})}
}

// acquire takes the raise lock, or gives up with ctx's error when ctx ends
// first. The caller releases it with release.
func (vl *versionLimit) acquire(ctx context.Context) error {
	select {
	case vl.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// watch is the channel that closes the next time a raise changes the limit or
// the journal refuses one. A call takes it before its journal call, so a
// change that lands between the refusal and the wait is not lost.
func (vl *versionLimit) watch() <-chan struct{} {
	vl.waitMu.Lock()
	defer vl.waitMu.Unlock()

	return vl.changed
}

// notify wakes every call waiting on watch's channel, and arms the next.
func (vl *versionLimit) notify() {
	vl.waitMu.Lock()
	defer vl.waitMu.Unlock()

	close(vl.changed)

	vl.changed = make(chan struct{})
}

// release frees the raise lock.
func (vl *versionLimit) release() { <-vl.lock }

// raises is the version limit raises running: the context they run under,
// which stopping cancels, and the group that joins them. count and started,
// nil in production, count the raise goroutines alive and every one started,
// and timers holds the clock channel each raise waiting to retry waits on,
// once a test sets them.
type raises struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	exited  func()
	count   *atomic.Int32
	started *atomic.Int64
	timers  *sync.Map
}

// rateBuckets counts the versions drawn in each of the last rateWindow
// seconds. Each bucket packs the second it counts, in the high 32 bits, and
// its count, in the low 32, so one compare-and-swap moves it to a new second
// and counts there, with no lock on the request path (RFC 8 §1.1).
type rateBuckets struct {
	b [rateWindow]atomic.Uint64
}

// add counts one version drawn in second sec and returns the peak.
func (r *rateBuckets) add(sec uint64) uint64 {
	slot := &r.b[sec%rateWindow]

	for {
		old := slot.Load()
		n := uint64(1)

		if old>>32 == sec {
			n = old&math.MaxUint32 + 1
		}

		if slot.CompareAndSwap(old, sec<<32|n) {
			break
		}
	}

	return r.peak(sec)
}

// peak is the highest count of versions drawn in any one second of the
// rateWindow seconds up to sec.
func (r *rateBuckets) peak(sec uint64) uint64 {
	var top uint64

	for i := range r.b {
		v := r.b[i].Load()
		at := v >> 32

		if at > sec || at+rateWindow <= sec {
			continue
		}

		top = max(top, v&math.MaxUint32)
	}

	return top
}

// headroom is how many versions the journal can still issue below limit
// once it has issued v: a journal issues no version at or above its limit
// (RFC 1 §4.3), so the next is v+1 and the last limit-1, as the journal's
// Stats reports its versions left.
func headroom(limit, v uint64) uint64 {
	if v+1 >= limit {
		return 0
	}

	return limit - v - 1
}

// limitTarget is the limit a raise writes: a block above the larger of the
// limit last passed and the journal's next version. From the limit alone, a
// counter an attach moved far above it would leave the journal refusing
// writes for many raises; from the counter alone, a rate term above a block
// would raise nothing while versions are left.
func limitTarget(last, next, block uint64) uint64 {
	return max(last, next) + block
}

// due reports whether left versions are fewer than the trigger: the larger of
// half a block and the peak version rate times the margin (RFC 8 §2.7).
func due(left, peak uint64, margin time.Duration, block uint64) bool {
	secs := uint64(margin / time.Second)
	frac := uint64(margin % time.Second)
	rate := peak*secs + peak*frac/uint64(time.Second)

	return left < max(block/2, rate)
}

// margin is how long the headroom must last at the peak rate: the
// self-fence's 30 s, plus the existence age, since the fence can count from a
// commit up to one existence age before the stall, plus the trigger's own
// sampling (RFC 8 §2.7). It reads the settings at each check, so a changed
// existence age applies to the next version.
func (e *Engine) margin() time.Duration {
	age := defaultExistenceAge

	if s := e.settings.Load(); s != nil {
		age = s.ExistenceAge
	}

	return fenceAfter + age + triggerSampling
}

// second is the clock's second now, the bucket a version drawn now counts in.
func (e *Engine) second() uint64 {
	return uint64(e.d.Clock.Elapsed() / time.Second)
}

// issued counts version v, just drawn from vl's journal, and wakes the
// journal's raise when the versions left are fewer than the trigger. It is
// evaluated on every version issued, never on a timer, and waits for
// nothing: the raise runs on its own goroutine, so the request that drew v
// never waits for a transaction (RFC 8 §1.1, §2.7). A journal that refused a
// limit wakes no raise again.
//
// decision: the headroom is sized by time, not by count alone, so that the
// version limit does not refuse writes before the 30 s self-fence would at
// any rate the last minute has seen. The block size is a proposal;
// overturned by the sustained-rate stall check failing at a measured peak
// rate, which then sets the block.
//
// ponytail: the trigger looks back one minute, so a burst at a stall's start
// faster than the larger of about 280 000 versions a second (half a block
// over 30 s) and 1.07 times the last minute's peak (32 s of it over 30 s)
// spends the headroom before the fence: 500 000 a second after a minute at
// 100 000 is refused retry-later about 13 s before the fence would. The cost
// is a retry, never a failure. Raise by a larger block, or size the margin
// from the device's peak IOPS rather than the last minute, when the burst
// check is refused at a rate a deployment reaches.
func (e *Engine) issued(vl *versionLimit, v journal.Version) {
	peak := vl.rate.add(e.second())

	if vl.refused.Load() {
		return
	}

	if !due(headroom(vl.last.Load(), v.Counter), peak, e.margin(), e.block) {
		return
	}

	e.wake(vl)
}

// wake starts vl's raise, or, when one runs, marks it to run once more, so
// one raise runs at a time per journal and a wake during it is not lost.
func (e *Engine) wake(vl *versionLimit) {
	for {
		switch vl.state.Load() {
		case raiseIdle:
			if !vl.state.CompareAndSwap(raiseIdle, raiseRunning) {
				continue
			}

			if c := e.raising.count; c != nil {
				c.Add(1)
			}

			if c := e.raising.started; c != nil {
				c.Add(1)
			}

			e.raising.wg.Add(1)

			go e.raiseLoop(vl)

			return
		case raiseRunning:
			if vl.state.CompareAndSwap(raiseRunning, raisePending) {
				return
			}
		default:
			return
		}
	}
}

// again ends one pass of vl's raise: true when a wake came during it, so the
// raise runs once more, and false, leaving no raise running, otherwise.
func (vl *versionLimit) again() bool {
	for {
		if vl.state.CompareAndSwap(raisePending, raiseRunning) {
			return true
		}

		if vl.state.CompareAndSwap(raiseRunning, raiseIdle) {
			return false
		}
	}
}

// raiseLoop is vl's raise: it raises, runs once more for a wake that came
// meanwhile, and retries a raise that failed until it commits, waiting
// between attempts, off the request path (RFC 8 §11.2). A limit the journal
// refused is not retried: no retry changes it.
//
// decision: a failed raise waits 10 ms before its first retry, doubling to
// at most 1 s, and starts again from 10 ms after a raise that commits. RFC 8
// does not set the wait; it bounds how hard a failing store is called and
// how soon a returning one is used. Overturned if RFC 8 sets a retry wait for
// the owners that retry their write transactions.
func (e *Engine) raiseLoop(vl *versionLimit) {
	defer e.raising.wg.Done()

	if f := e.raising.exited; f != nil {
		defer f()
	}

	// Every way out of the loop wakes the calls waiting for it, one that
	// the engine's close cancels included. The state is idle before each
	// exit, so a woken call finds no raise in flight. A wake with nothing
	// changed is harmless.
	defer vl.notify()

	if c := e.raising.count; c != nil {
		defer c.Add(-1)
	}

	// Each raise loop is one retrying owner, for its whole life.
	ctx := withRetryingOwner(e.raising.ctx)
	defer e.fence.release(ownerOf(ctx)) // a stopped owner fails no more

	wait := retryFirst

	for {
		// A raise woken before the journal refused a limit runs no store
		// call: the refusal persists, so it ends here, logging nothing.
		if vl.refused.Load() {
			vl.state.Store(raiseIdle)

			return
		}

		// A wake that came before this pass reads the counter is taken
		// here, so the pass covers it and the end of the pass does not run
		// the raise once more for it. A wake left pending is seen by again
		// either way, so none is lost.
		vl.state.CompareAndSwap(raisePending, raiseRunning)

		err := e.raiseOnce(ctx, vl)
		switch {
		case err == nil:
			wait = retryFirst

			if !vl.again() {
				return
			}

			continue
		case errors.Is(err, errLimitRefused):
			e.d.Logger.Error("version limit raise refused by the journal; not retried", "err", err)

			// Going idle drops a wake that came during this raise. The
			// refusal persists, so a retry would be refused again.
			// raiseLocked has marked the journal refused: a version issued
			// after the mark wakes no raise, and at most a raise woken just
			// before it runs, ending at the top of its loop with no store
			// call and no log.
			vl.state.Store(raiseIdle)

			return
		case ctx.Err() != nil:
			vl.state.Store(raiseIdle)

			return
		}

		e.d.Logger.Warn("version limit raise failed; retrying", "wait", wait, "err", err)

		if !e.retryWait(ctx, wait) {
			vl.state.Store(raiseIdle)

			return
		}

		wait = min(2*wait, retryMost)
	}
}

// stillDue reports whether vl's journal is still within the trigger, read
// from the limit last passed, the counter and the settings now.
func (e *Engine) stillDue(vl *versionLimit) bool {
	next := vl.j.NextVersion().Counter
	left := headroom(vl.last.Load(), max(next, 1)-1)

	return due(left, vl.rate.peak(e.second()), e.margin(), e.block)
}

// retryWait waits d on the clock before a retry, and reports false when ctx
// ends first.
func (e *Engine) retryWait(ctx context.Context, d time.Duration) bool {
	after := e.d.Clock.After(d)

	if m := e.raising.timers; m != nil {
		key := new(byte)
		m.Store(key, after)

		defer m.Delete(key)
	}

	select {
	case <-after:
		return true
	case <-ctx.Done():
		return false
	}
}

// raiseOnce is one raise of vl under its raise lock, when the trigger still
// holds once the lock is taken: a Bind's raise, or one that ended while this
// one waited, may have covered it, or had the journal refuse a limit.
func (e *Engine) raiseOnce(ctx context.Context, vl *versionLimit) error {
	if err := vl.acquire(ctx); err != nil {
		return err
	}

	defer vl.release()

	if vl.refused.Load() || !e.stillDue(vl) {
		return nil
	}

	return e.raiseLocked(ctx, vl, nil)
}

// raiseLocked raises the limit of every share served on vl's journal, and of
// the shares in also, to a block above the larger of the limit last passed
// and the journal's next version, in one call the store splits into
// transactions of at most K keys, and passes it to the journal only once it
// has committed (RFC 8 §2.7, RFC 1 §4.3). The limit keeps a zero epoch. The
// caller holds the raise lock.
func (e *Engine) raiseLocked(ctx context.Context, vl *versionLimit, also []entity.ShareID) error {
	next := vl.j.NextVersion()
	mark := journal.Version{
		Counter: limitTarget(vl.last.Load(), next.Counter, e.block),
	}
	v := entity.JournalVersion(mark.Bytes())
	to := map[entity.ShareID]entity.JournalVersion{}

	for id, b := range e.table() {
		// A removed binding carries no journal, so it is not vl's.
		if b.vl != vl {
			continue
		}

		to[id] = v
	}

	for _, id := range also {
		to[id] = v
	}

	if err := e.d.Lifecycle.RaiseVersionLimits(ctx, to); err != nil {
		return err
	}

	if err := vl.j.SetVersionLimit(mark); err != nil {
		vl.refusal = fmt.Errorf("%w: %w", errLimitRefused, err)
		vl.refused.Store(true)
		vl.notify()

		return vl.refusal
	}

	vl.last.Store(mark.Counter)
	vl.notify()

	return nil
}

// attachLimit writes share s's limit at the limit last passed, or, when the
// journal's counter its Share raised leaves fewer versions than the trigger,
// raises every served share's limit and s's itself first (RFC 8 §2.5). The
// caller holds the raise lock.
func (e *Engine) attachLimit(ctx context.Context, s Share, vl *versionLimit) error {
	// A journal that refused a limit takes no new share: no raise will lift
	// it, and its refusal is not retried (RFC 8 §2.7).
	if vl.refused.Load() {
		return e.journalErr(vl.open.dir, vl.refusal)
	}

	if e.stillDue(vl) {
		if err := e.raiseLocked(ctx, vl, []entity.ShareID{s.ID}); err != nil {
			if errors.Is(err, errLimitRefused) {
				return e.journalErr(vl.open.dir, err)
			}

			return storeErr(err)
		}

		return nil
	}

	to := map[entity.ShareID]entity.JournalVersion{
		s.ID: entity.JournalVersion(journal.Version{Counter: vl.last.Load()}.Bytes()),
	}

	if err := e.d.Lifecycle.RaiseVersionLimits(ctx, to); err != nil {
		return storeErr(err)
	}

	return nil
}
