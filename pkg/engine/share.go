package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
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
	share Share // as attached: Limit is the limit the handle uses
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
	files       []entity.FileID // the files Drop took off the loops and has not settled
	seq         uint64          // the order bindings were made in, which Close undoes in reverse
	refusals    refusalLimiter  // when a refused write of this share is logged
}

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

	if ShareState(b.state.Load()) == Quiesced {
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
// applies a state change to one it serves (RFC 8 §2.3, §2.5). An invalid
// share is refused before any I/O, and the binding it had is kept. A second
// lifecycle call on a share while one runs answers ErrDelay, which its caller
// retries, and so does a Bind while Start runs, the share not attached yet; a
// share being removed answers ErrStale. A share whose journal waits for a
// retried open (RFC 8 §2.5) answers ErrDelay too, and one whose journal owes a
// metadata reconcile answers ErrUnavailable, every time. The lifecycle mutex
// is held only to read and swap the table, never across I/O.
func (e *Engine) Bind(ctx context.Context, s Share) error {
	if err := validShare(s); err != nil {
		return err
	}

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
	case e.unsuitable && b.holdsNoJournal():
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
	case b == nil && e.owed:
		e.health.Shares[s.ID] = ShareStats{Device: e.d.Devices[0], Refused: errReconcileOwed}
		e.mu.Unlock()

		return fmt.Errorf("engine: share %v: %w: %w", s.ID, errReconcileOwed, vfserr.ErrUnavailable)
	case b == nil && len(e.journals) > 0 && e.health.Shares[s.ID].Refused != nil:
		e.mu.Unlock()

		return heldBack(s.ID, e.health.Shares[s.ID].Refused)
	case b != nil:
		err := b.change(s)
		e.mu.Unlock()

		if err != nil {
			return err
		}

		// decision: a served share whose journal limit changed keeps the
		// limit its handle opened with, and the change is logged: the
		// journal gives a handle no call that changes its limit (RFC 1 §3),
		// so the new limit applies only when the share is bound again. Until
		// the RFC adds that call, a lower new limit lets the share grow in
		// the journal up to the old one meanwhile.
		if s.Limit != b.share.Limit {
			e.d.Logger.Warn("journal limit change applies only when the share is bound again", "share", s.ID)
		}
		// decision: a served share's Store is not changed by a Bind, only
		// logged, because no flow is opened on it yet and so nothing reads
		// the binding's Store: the next start binds the new one. Refuse or
		// apply the change once offload opens a flow on a share's Store.
		if s.Store != b.share.Store {
			e.d.Logger.Warn("store change applies only when the share is bound again", "share", s.ID)
		}

		return nil
	}

	vl, err := e.onlyJournal()
	if err != nil {
		e.mu.Unlock()

		return err
	}

	_, raised := e.raised[s.Shard]
	e.busy[s.ID] = struct{}{}
	e.mu.Unlock()

	defer e.endCall(s.ID)

	return e.attach(ctx, s, vl, raised)
}

// heldBack refuses a Bind of share id, which Start refused over an open
// journal, for its settings or for an unfinished clone tying it to a share
// so refused, or which a failed retried open left unattached;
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
func heldBack(id entity.ShareID, cause error) error {
	return fmt.Errorf("engine: share %v: refused at start (%v), and Bind does not attach a share start refused: served from the next start: %w",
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

		return nil
	}

	return fmt.Errorf("engine: share %v: %s: %w", s.ID, why, vfserr.ErrInvalid)
}

// onlyJournal is the journal a share attaches to, with its version limit: the
// one open. The caller holds mu. With more than one open, the share's journal
// is not known, as nothing the engine reads names it yet.
func (e *Engine) onlyJournal() (*versionLimit, error) {
	switch len(e.journals) {
	case 0:
		return nil, errNotStarted
	case 1:
		return e.journals[0], nil
	}

	return nil, fmt.Errorf("engine: more than one journal open, and nothing names the share's: %w", errUnbuilt)
}

// endCall ends the lifecycle call on share id.
func (e *Engine) endCall(id entity.ShareID) {
	e.mu.Lock()
	delete(e.busy, id)
	e.lifecycleEnded()
	e.mu.Unlock()
}

// attach opens the share's handle on the journal above its floor, raises the
// shard's incarnation, then writes the share's limit at the journal's and
// publishes the binding (RFC 8 §2.5). A failure closes the handle and
// publishes nothing; the incarnation and the limit, once raised, stay raised,
// as neither is ever lowered.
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
		return e.journalErr(err)
	}

	inc, err := e.raise(ctx, s, raised)
	if err == nil {
		err = e.limitAndPublish(ctx, s, vl, h, inc)
	}

	if err != nil {
		// The counter Share raised stays raised, and a journal at its limit
		// issues no version to evaluate the trigger: hand the raise to the
		// journal's raise, which retries until it commits (RFC 8 §2.7).
		if e.stillDue(vl) {
			e.wake(vl)
		}

		if cerr := h.Close(); cerr != nil {
			return errors.Join(err, e.journalErr(cerr))
		}

		return err
	}

	return nil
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
) error {
	if err := vl.acquire(ctx); err != nil {
		return err
	}

	defer vl.release()

	if err := e.attachLimit(ctx, s, vl); err != nil {
		return err
	}

	b := &binding{
		share:       s,
		j:           vl.j,
		vl:          vl,
		h:           h,
		incarnation: inc,
		gc:          e.groupCommitFor(vl.j, vl.open),
		seq:         e.opened.Add(1),
	}
	b.state.Store(uint32(s.State))
	b.settings.Store(&s.Settings)

	return e.publish(b)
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
