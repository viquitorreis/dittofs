package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/syncer"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// errNotStarted answers a Bind while no journal is open.
var errNotStarted = fmt.Errorf("engine: no journal open: %w", vfserr.ErrUnavailable)

// errRemoved answers a content call or a Bind naming a share being removed or
// retired (RFC 8 §12.1).
var errRemoved = fmt.Errorf("engine: the share is being removed: %w", vfserr.ErrStale)

// binding is one bound share's storage: the share as it was attached, its
// journal, the journal's version limit and its handle there, its state, and
// the incarnation the raise at its attach or at start wrote. A removed binding
// is a share being removed that start found past its offload step: it holds
// the share's ID and tag and no journal or handle.
type binding struct {
	share Share  // as attached: Limit is the limit the handle uses
	dev   string // the device the share lives on; empty for a removed binding no start placed
	j     Journal
	vl    *versionLimit
	h     Handle
	state atomic.Uint32 // a ShareState: a state change stores it and swaps nothing
	// settings are the share's settings in force: a change stores new ones
	// whole, so a reader of the table, which takes no lock, never sees one
	// half written. share.Settings stays as attached.
	settings    atomic.Pointer[ShareSettings]
	incarnation uint64       // the incarnation the start or attach raise wrote, for the verifier
	primary     primary      // the verifier's other inputs from the shard's primary
	gc          *groupCommit // the group commit of j
	removed     bool
	gate        gate
	files       []entity.FileID // the files Drop took off the lists and has not settled
	seq         uint64          // the order bindings were made in, which Close undoes in reverse
	refusals    refusalLimiter  // when a refused write of this share is logged
	// flow is the share's syncer flow, which carved reads fetch through; nil
	// while offload opens none, and then a carved run reads unavailable.
	flow syncer.Flow
	// fillBound is the bytes of the share's demanded fills in flight.
	fillBound fillBound
	// hints is the share's queued read-ahead and its consumers, and spec
	// its speculative bytes in flight.
	hints hints
	spec  specBudget
}

// quiesced answers whether the share is quiesced.
func (b *binding) quiesced() bool { return b.state.Load() == uint32(Quiesced) }

// holdsNoJournal reports whether b, which may be nil, is no share the engine
// serves: a share with no binding, or a removed one that holds only its tag,
// which the journal waiting for a retried open still has to forget (RFC 8
// §2.5).
func (b *binding) holdsNoJournal() bool {
	return b == nil || b.j == nil
}

// bindings is the share table, read on every content call without a lock. A
// removed binding holds no journal or handle: a loop over the table skips it.
//
// decision: the share table is copy-on-write: a share's attach or removal
// copies the whole table, up to 10⁴ entries, once per change, so the hot path
// reads it without a lock. Overturned if share churn is measured in changes
// per second.
type bindings = map[entity.ShareID]*binding

// bindingOf is the binding of share s, read from the share table without a
// lock, for a content call: boundOf's answers, and a quiesced share is a
// Delay with DelayFrozen, which the caller retries until the share serves
// again (RFC 16 §2.3.1). A call admitted before the quiesce runs to its end.
func (e *Engine) bindingOf(s entity.ShareID) (*binding, error) {
	b, err := e.boundOf(s)
	if err != nil {
		return nil, err
	}

	if b.quiesced() {
		return nil, &vfserr.Delay{Cause: vfserr.DelayFrozen}
	}

	return b, nil
}

// boundOf is the binding of share s, read from the share table without a
// lock, whatever its state; a share with no binding is a Delay with
// DelayFrozen, its binding still to come, and a share with a removed binding
// is ErrStale. Neither touches a journal.
func (e *Engine) boundOf(s entity.ShareID) (*binding, error) {
	if e.closed.Load() {
		return nil, errClosed
	}

	b := e.table()[s]

	switch {
	case b == nil:
		return nil, &vfserr.Delay{Cause: vfserr.DelayFrozen}
	case b.removed || b.gate.isShut():
		return nil, errRemoved
	}

	return b, nil
}

// enter is bindingOf plus the registration of one unit of work on the share's
// gate, with the same answers: the share's calls leave it by b.gate.leave.
func (e *Engine) enter(s entity.ShareID) (*binding, error) {
	b, err := e.bindingOf(s)
	if err != nil {
		return nil, err
	}

	if !b.gate.enter() {
		return nil, errRemoved
	}

	return b, nil
}

// table is the share table now, nil before the first attach.
func (e *Engine) table() bindings {
	if t := e.shares.Load(); t != nil {
		return *t
	}

	return nil
}

// Bind attaches a share the engine does not serve, above its floor, or
// applies a state change or a new journal limit to one it serves (RFC 8
// §2.3, §2.5). An invalid share is refused before any I/O, and the binding it
// had is kept. A new limit the journal refuses leaves the share's state change
// applied and its old limit, and Bind's error asks the caller to retry. A
// second lifecycle call on a share while one runs answers ErrDelay, which its
// caller retries, and so does a Bind while Start runs, the share not attached
// yet; a share being removed answers ErrStale. A share whose journal waits for
// a retried open (RFC 8 §2.5) answers ErrDelay too, and one whose journal's
// metadata reconcile is still owed at start answers ErrUnavailable, every
// time, and so does one the journal match refused, at start or at a Bind,
// until the next start. A share its journal's work queue refused is served all
// the same: Bind answers ErrUnavailable, and each later Bind of it adds it
// where it is missing. The lifecycle mutex
// is held to read and swap the table, and across the journal's Share that
// replaces a served share's limit, which does no I/O; never across I/O.
func (e *Engine) Bind(ctx context.Context, s Share) error {
	if err := validShare(s); err != nil {
		return err
	}

	// Answered before deviceFor, which reads the store with per-device
	// journals on; with them off it reads nothing, and the checks below
	// answer in their order.
	e.mu.Lock()
	switch {
	case e.closed.Load():
		e.mu.Unlock()

		return errClosed
	case e.starting:
		e.mu.Unlock()

		return &vfserr.Delay{Cause: vfserr.DelayFrozen}
	case e.d.JournalPerDevice && !e.started && len(e.journals) == 0:
		e.mu.Unlock()

		return errNotStarted
	case e.unmatched[s.ID] != nil && e.table()[s.ID] == nil:
		// Held back before deviceFor, whose match a corrected shard would
		// pass, and before the retried open's ErrDelay.
		cause := e.unmatched[s.ID]
		e.mu.Unlock()

		return heldBack(s.ID, cause)
	}
	e.mu.Unlock()

	dir, placeErr := e.deviceFor(ctx, s.ID)

	e.mu.Lock()
	_, busy := e.busy[s.ID]
	b := e.table()[s.ID]

	switch {
	case e.closed.Load():
		e.mu.Unlock()

		return errClosed
	case e.starting:
		e.mu.Unlock()

		return &vfserr.Delay{Cause: vfserr.DelayFrozen}
	case b == nil && unmatched(placeErr):
		e.unmatched[s.ID] = placeErr
		e.mu.Unlock()
		e.d.Logger.Warn("share refused at bind", "share", s.ID, "err", placeErr)

		return fmt.Errorf("engine: %w: %w", placeErr, vfserr.ErrUnavailable)
	case b == nil && placeErr != nil:
		e.mu.Unlock()

		return storeErr(placeErr)
	case e.unsuitable[dir] && b.holdsNoJournal():
		if e.retrying.latest == nil {
			e.retrying.latest = map[entity.ShareID]Share{}
		}

		e.retrying.latest[s.ID] = s
		e.mu.Unlock()

		return &vfserr.Delay{Cause: vfserr.DelayFrozen}
	case busy:
		e.mu.Unlock()

		return &vfserr.Delay{Cause: vfserr.DelayConflict}
	case b != nil && (b.removed || b.gate.isShut()):
		e.mu.Unlock()

		return errRemoved
	case b == nil && e.owed[dir]:
		e.health.Shares[s.ID] = ShareStats{Device: dir, Refused: errReconcileOwed}
		e.mu.Unlock()

		return fmt.Errorf("share %v: %w: %w", s.ID, errReconcileOwed, vfserr.ErrUnavailable)
	case b == nil && e.journalOn(dir) != nil && e.health.Shares[s.ID].Refused != nil:
		e.mu.Unlock()

		return heldBack(s.ID, e.health.Shares[s.ID].Refused)
	case b != nil:
		err := b.change(s)
		if err == nil && s.Limit != b.share.Limit {
			err = b.limit(s)
		}

		// Marked busy under this mutex, so one Bind alone makes the add, and
		// no Drop runs with it.
		mend := err == nil && b.gc.queue.lacks(b)
		if mend {
			e.busy[s.ID] = struct{}{}
		}
		e.mu.Unlock()

		if err != nil {
			return err
		}

		// decision: a served share's Store is not changed by a Bind, only
		// logged, because no flow is opened on it yet and so nothing reads
		// the binding's Store: the next start binds the new one. Refuse or
		// apply the change once offload opens a flow on a share's Store.
		if s.Store != b.share.Store {
			e.d.Logger.Warn("store change applies only when the share is bound again", "share", s.ID)
		}

		if !mend {
			return nil
		}

		defer e.endCall(s.ID)

		return e.addShare(b)
	}

	vl := e.journalOn(dir)
	if vl == nil {
		e.mu.Unlock()

		return errNotStarted
	}

	_, raised := e.raised[s.Shard]
	e.busy[s.ID] = struct{}{}
	e.mu.Unlock()

	defer e.endCall(s.ID)

	return e.attach(ctx, s, vl, raised)
}

// heldBack refuses a Bind of share id, which Start refused over an open
// journal, for its settings or for an unfinished clone tying it to a share
// so refused, or which a failed retried open left unattached, or which the
// journal match refused at Start or at an earlier Bind;
// cause is that refusal, named in the text so the caller's record keeps the
// setting at fault, and not wrapped, so ErrUnavailable is the one sentinel.
//
// decision: a share Start refused is not attached by a later Bind, even with
// valid settings, because Start's replay, clone rebuild and removal
// collection (RFC 8 §2.5 steps 3 and 4) did not complete for it, whether
// Start refused it or a retried open failed after replaying, and Bind runs
// none of them: attaching it would serve its files without the state its
// journal holds. It is served from the next start. Withdraw this once a Bind of such a
// share runs those steps for it, or Start runs them and holds back only the
// publish.
//
// decision: a share the journal match refused is held back the same way,
// whether Start or a Bind met the refusal, so a Bind after its shards are
// corrected still answers ErrUnavailable and the share attaches at the next
// start (RFC 8 §2.5). Nothing in the engine changes the match, so the node
// treats the refusal as final and binds again only when the share list
// moves. Withdraw it if a Bind is to attach a share once its shards match.
func heldBack(id entity.ShareID, cause error) error {
	return fmt.Errorf("engine: share %v: refused (%v), and Bind does not attach a refused share: served from the next start: %w",
		id, cause, vfserr.ErrUnavailable)
}

// validShare refuses a share Bind cannot attach: a zero ID or tag, a
// negative limit, a state the engine does not know or a setting not
// positive.
func validShare(s Share) error {
	var why string

	switch {
	case s.ID.IsZero():
		why = "the share ID is zero"
	case s.Tag == 0:
		why = "the tag is zero"
	case s.Limit < 0:
		why = "the journal limit is negative"
	case s.State != Serving && s.State != Quiesced:
		why = "the state is unknown"
	default:
		return validSettings(s)
	}

	return fmt.Errorf("engine: share %v: %s: %w", s.ID, why, vfserr.ErrInvalid)
}

// validSettings refuses share s's settings when one is not positive. Start
// checks them alone, refusing that share and serving the rest.
func validSettings(s Share) error {
	var why string

	switch {
	case s.Settings.MaxAge <= 0:
		why = fmt.Sprintf("offload.max_age %v is not positive", s.Settings.MaxAge)
	case s.Settings.ReadaheadBlocks <= 0:
		why = fmt.Sprintf("readahead.max_blocks %d is not positive", s.Settings.ReadaheadBlocks)
	case s.Settings.ReadaheadBytes <= 0:
		why = fmt.Sprintf("readahead.max_bytes %d is not positive", s.Settings.ReadaheadBytes)
	case s.Settings.SpeculationBudget <= 0:
		why = fmt.Sprintf("speculation budget %d is not positive", s.Settings.SpeculationBudget)
	default:
		return nil
	}

	return fmt.Errorf("engine: share %v: %s: %w", s.ID, why, vfserr.ErrInvalid)
}

// change applies s, which validShare took, to the served share's binding: its
// state and its settings. A share's shard is drawn once and never reused (RFC
// 16 §2.3.1), and its tag is never given twice (RFC 16 §4.2), so a Bind
// naming others is refused, and changes nothing.
func (b *binding) change(s Share) error {
	var why string

	switch {
	case s.Tag != b.share.Tag:
		why = "a served share's tag never changes"
	case s.Shard != b.share.Shard:
		why = "a served share's shard never changes"
	default:
		b.state.Store(uint32(s.State))
		b.settings.Store(&s.Settings)
		b.spec.wake()         // a consumer waiting for room tries the new budget
		b.gc.queue.wakeTick() // a smaller maximum age brings the age tick forward

		return nil
	}

	return fmt.Errorf("engine: share %v: %s: %w", s.ID, why, vfserr.ErrInvalid)
}

// limit replaces the served share's journal limit with s's: the journal's
// Share of a tag whose handle is open replaces that handle's limit and
// returns it, raising nothing with a zero floor (RFC 1 §3). The caller holds
// the engine's mutex, under which alone Bind reads the limit as attached.
func (b *binding) limit(s Share) error {
	h, err := b.j.Share(s.Tag, s.Limit, journal.Version{})
	if err != nil {
		return fmt.Errorf("engine: share %v: replace its journal limit: %w", s.ID, err)
	}

	// The journal hands back the open handle of the tag. Another means the
	// binding's own was closed under it, which only a rebind may mend.
	if h != b.h {
		return fmt.Errorf("engine: share %v: the journal returned a handle other than the share's: %w", s.ID, vfserr.ErrInvalid)
	}

	b.share.Limit = s.Limit

	return nil
}

// journalOn is the journal open on device dir, with its version limit; nil
// when none is. The caller holds mu.
func (e *Engine) journalOn(dir string) *versionLimit {
	for _, vl := range e.journals {
		if vl.open.dir == dir {
			return vl
		}
	}

	return nil
}

// endCall ends the lifecycle call on share id.
func (e *Engine) endCall(id entity.ShareID) {
	e.mu.Lock()
	delete(e.busy, id)
	e.lifecycleEnded()
	e.mu.Unlock()
}

// attach opens the share's handle on the journal above its floor, raises the
// shard's incarnation, then writes the share's limit at the journal's,
// publishes the binding (RFC 8 §2.5) and adds the share to its journal's work
// queue. A failure before the publish closes the handle and publishes nothing,
// and one of the add keeps the share served; the incarnation and the limit,
// once raised, stay raised, as neither is ever lowered.
//
// The incarnation is raised before the limit write, outside the journal's
// raise lock, so a Bind waiting on the store for it never holds up another
// share's Bind on the same journal; RFC 8 §2.5 and RFC 0 §1.4 allow either
// order. The lock still covers the limit write and the publish, the window in
// which a raise must not run.
//
// decision: a share with no record in the store is bound like any other, not
// refused. A share has no record only once its removal has finished (RFC 16
// §2.3.2), its ShareID and tag never reused, and nothing deletes a share
// record before that step, so no live share reaches Bind without one; the
// filesystem's admission refuses a share with no record before any operation
// reaches the engine. Should such a share reach Bind, the cost is small: the
// start raise reads its deleted shard record as zero and writes it again, an
// orphan shard key that collides with nothing, as shard numbers are never
// reused (RFC 16 §2.3.1). Overturned by a path that deletes a share record
// while the share is still served.
func (e *Engine) attach(ctx context.Context, s Share, vl *versionLimit, raised bool) error {
	ids := []entity.ShareID{s.ID}

	floor, err := e.d.Content.VersionFloor(ctx, ids)
	if err != nil {
		return storeErr(err)
	}

	limits, err := e.d.Lifecycle.VersionLimits(ctx, ids)
	if err != nil {
		return storeErr(err)
	}

	floor = entity.MaxVersion(floor, limits[s.ID])

	h, err := vl.j.Share(s.Tag, s.Limit, journal.VersionFromBytes(floor))
	if err != nil {
		return e.journalErr(vl.open.dir, err)
	}

	var b *binding

	inc, err := e.raise(ctx, s, raised)
	if err == nil {
		b, err = e.limitAndPublish(ctx, s, vl, h, inc)
	}

	if err != nil {
		// The counter Share raised stays raised, and a journal at its limit
		// issues no version to evaluate the trigger: hand the raise to the
		// journal's raise, which retries until it commits (RFC 8 §2.7).
		if e.stillDue(vl) {
			e.wake(vl)
		}

		if cerr := h.Close(); cerr != nil {
			return errors.Join(err, e.journalErr(vl.open.dir, cerr))
		}

		return err
	}

	// decision: the share is published before it is added to its journal's
	// work queue, so an add that fails leaves it served, its writes safe in
	// the journal, and a repeated Bind makes the add. The caller's ctx does
	// not end the add, only Close does, as a share served by then must have
	// its files offered. Publish after the add if the filesystem ever admits
	// calls into a share whose Bind failed.
	return e.addShare(b)
}

// limitAndPublish writes share s's limit at the journal's and publishes its
// binding, holding the journal's raise lock across both, from its first line
// to its return, so no raise in between passes the journal a limit above the
// new share's (RFC 1 §4.3). The wait for the lock ends at ctx, as a raise may
// hold it across a store call (RFC 0 §10.3).
func (e *Engine) limitAndPublish(
	ctx context.Context,
	s Share,
	vl *versionLimit,
	h Handle,
	inc uint64,
) (*binding, error) {
	if err := vl.acquire(ctx); err != nil {
		return nil, err
	}

	defer vl.release()

	if err := e.attachLimit(ctx, s, vl); err != nil {
		return nil, err
	}

	b := &binding{
		share:       s,
		dev:         vl.open.dir,
		j:           vl.j,
		vl:          vl,
		h:           h,
		incarnation: inc,
		gc:          e.groupCommitFor(vl.j, vl.open),
		seq:         e.opened.Add(1),
	}
	b.state.Store(uint32(s.State))
	b.settings.Store(&s.Settings)

	if err := e.publish(b); err != nil {
		return nil, err
	}

	return b, nil
}

// raise raises the shard's incarnation: keeping its grace instance when this
// process has raised the shard already, and opening a new one otherwise
// (RFC 16 §3). It returns the incarnation it wrote.
func (e *Engine) raise(ctx context.Context, s Share, raised bool) (uint64, error) {
	if raised {
		inc, err := e.d.Lifecycle.RaiseAtAttach(ctx, s.Shard)
		if err != nil {
			return 0, storeErr(err)
		}

		return inc, nil
	}

	incs, err := e.d.Lifecycle.RaiseAtStart(ctx, []entity.ShardID{s.Shard})
	if err != nil {
		return 0, storeErr(err)
	}

	return incs[s.Shard], nil
}

// publish puts b in a copy of the share table and swaps it in, and records
// its shard as raised. It publishes nothing once Close has begun and answers
// errClosed, so a Bind that was past its switch when Close set the closed
// state does not leave a handle open over a journal Close is closing.
func (e *Engine) publish(b *binding) error {
	e.mu.Lock()

	defer e.mu.Unlock()

	if e.closed.Load() {
		return errClosed
	}

	t := make(bindings, len(e.table())+1)
	maps.Copy(t, e.table())
	t[b.share.ID] = b
	e.shares.Store(&t)
	e.raised[b.share.Shard] = struct{}{}

	return nil
}

// storeErr is Bind's answer for an error the store returned: the error of
// the call's own context as itself, and any other as ErrUnavailable, so no
// store type crosses the engine's boundary.
func storeErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	return fmt.Errorf("engine: store: %v: %w", err, vfserr.ErrUnavailable)
}
