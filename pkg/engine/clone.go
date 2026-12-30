package engine

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// reg is one running clone's registration on a file: the extent it holds,
// whether the file is the clone's destination or its source, and whether
// the clone waits for journal space. Each registration names its clone,
// whose end a call behind it waits for (AwaitClones), and a retry of the
// clone finds it on the destination's (joinable) for as long as that
// registration is installed.
type reg struct {
	entity.Extent
	dst   bool
	run   *cloneRun   // the clone
	space atomic.Bool // the clone waits for journal space to copy: a call behind it carries DelayCapacity
}

// delay is the answer to a call behind r: DelayCapacity while its clone
// waits for journal space, DelayClone otherwise.
func (r *reg) delay() error {
	if r.space.Load() {
		return &vfserr.Delay{Cause: vfserr.DelayCapacity}
	}
	return delayClone()
}

// delayClone is the answer to a call behind a running clone.
//
// decision: a call behind a clone answers at once and the engine never waits
// inside it: RFC 17 §5.9 puts the held wait, bounded by the call's WithHold,
// in the filesystem service, which waits through AwaitClones, holding none of
// the file's locks across a clone past its admission (WithAdmitted), and a
// call held behind a clone holds no entry mutex (RFC 14 §11). Withdraw it if RFC 17 moves that hold
// into the engine.
func delayClone() error { return &vfserr.Delay{Cause: vfserr.DelayClone} }

// refuseWrite answers delayClone() if x of the file overlaps an extent a
// clone registered on it, source or destination; nil otherwise. The caller
// holds the entry's lock.
func (fe *fileEntry) refuseWrite(x entity.Extent) error {
	for _, r := range fe.regs {
		if r.Overlaps(x) {
			return r.delay()
		}
	}
	return nil
}

// refuseRead answers delayClone() if x of the file overlaps an extent a
// clone registered on it as its destination, whose content the clone is
// changing; a source extent reads as it is. The caller holds the entry's lock.
func (fe *fileEntry) refuseRead(x entity.Extent) error {
	for _, r := range fe.regs {
		if r.dst && r.Overlaps(x) {
			return r.delay()
		}
	}
	return nil
}

// refuseChange answers delayClone() if a change to x of the file, a clone
// into it or a truncate or deallocate of it, meets a clone registered on it:
// one overlapping x, source or destination, or any clone into the file,
// which holds one clone into it at a time and must not change under it. The
// caller holds the entry's lock.
func (fe *fileEntry) refuseChange(x entity.Extent) error {
	for _, r := range fe.regs {
		if r.dst || r.Overlaps(x) {
			return r.delay()
		}
	}
	return nil
}

// running is the clone registered into the file, nil when none is: a file
// takes one clone into it at a time (refuseChange). The caller holds the
// entry's lock.
func (fe *fileEntry) running() *cloneRun {
	for _, r := range fe.regs {
		if r.dst {
			return r.run
		}
	}
	return nil
}

// leave removes x, one admitted write, from those writing, and wakes a
// registration waiting for it. The caller holds the entry's lock.
func (fe *fileEntry) leave(x entity.Extent) {
	if i := slices.Index(fe.writing, x); i >= 0 {
		fe.writing = slices.Delete(fe.writing, i, i+1)
	}
	fe.staged.Broadcast()
}

// register installs r on f's entry and waits until every write admitted
// before it into r's extent has its operation in the entry, so the clone
// reads the file as those writes leave it. A destination extent is refused
// delayClone() where it overlaps any registration on f, as a write there
// would be, and on a file another clone already writes into, which holds
// one clone into it at a time; a source extent only where it overlaps a
// destination extent, so
// several clones may share a source, none of them changing it. The
// registration keeps the entry alive. It answers ctx's error, registering
// nothing, if ctx ends first.
func (e *Engine) register(ctx context.Context, f entity.FileID, r *reg) error {
	fe := e.files.lockFor(f)
	for {
		// The registrations are checked before any wait, so an extent a
		// running clone holds, whose guard that clone may hold, is answered
		// at once rather than behind the guard.
		var err error
		if r.dst {
			err = fe.refuseChange(r.Extent)
		} else {
			err = fe.refuseRead(r.Extent)
		}
		if err != nil {
			e.files.unlock(f, fe)
			return err
		}
		// A removal in flight over the extent is waited out: it checked the
		// file's registrations before this one, so its phase 1 must end
		// before the clone reads the file.
		if fe.removing == nil || !fe.removing.Overlaps(r.Extent) {
			break
		}
		// decision: a call carrying an admitted hook answers a removal in
		// flight DelayConflict at once rather than waiting it out. Its caller,
		// the filesystem, holds both files' admission locks until the hook
		// runs, and a removal under the filesystem holds the file's admission
		// lock through its own phase 1, so one met here is one the removal
		// runs retry, keeping its guard for as long as the store refuses it:
		// waiting would hold an open, a close or a lock of either file that
		// long. A copy's later chunk, whose locks are gone, ends the copy short
		// the same way. Withdraw it if the filesystem stops holding the locks
		// to the hook.
		if hasAdmitted(ctx) {
			e.files.unlock(f, fe)
			return &vfserr.Delay{Cause: vfserr.DelayConflict}
		}
		if fe, err = e.awaitGuard(ctx, f, fe); err != nil {
			return err
		}
	}
	fe.regs = append(fe.regs, r)
	err := fe.awaitWrites(ctx, func() bool { return slices.ContainsFunc(fe.writing, r.Overlaps) })
	if err != nil {
		fe.drop(r)
	}
	e.files.unlock(f, fe)
	return err
}

// AwaitClones answers nil once every clone registered on file f when it is
// called has ended, at once when none is, or ctx's error if ctx ends first.
// It holds no lock while it waits: a call answered DelayClone waits here,
// outside the engine, for what refused it to end, and is then run again.
// A clone registered after the call is not waited for.
func (e *Engine) AwaitClones(ctx context.Context, f entity.FileID) error {
	var runs []*cloneRun
	if fe := e.files.lockOf(f); fe != nil {
		for _, r := range fe.regs {
			runs = append(runs, r.run)
		}
		e.files.unlock(f, fe)
	}
	if h := e.awaiting; h != nil {
		h()
	}
	for _, c := range runs {
		select {
		case <-c.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// unregister removes r from f's entry, which it kept alive.
func (e *Engine) unregister(f entity.FileID, r *reg) {
	fe := e.files.lockOf(f)
	if fe == nil {
		return
	}
	fe.drop(r)
	e.files.unlock(f, fe)
}

// drop removes r from the entry's registrations. The caller holds its lock.
func (fe *fileEntry) drop(r *reg) {
	if i := slices.Index(fe.regs, r); i >= 0 {
		fe.regs = slices.Delete(fe.regs, i, i+1)
	}
}

// Clone makes x of dst the content of x of src, atomically, answered when
// done. Each file is named with its own share: on one node a clone between
// two shares of one namespace reaches the engine.
//
// Admission refuses, before any journal or store call, a share with no
// binding on either side (DelayFrozen), a zero or negative length or offset,
// overlapping extents of one file and a length over clone_max_len
// (ErrInvalid), two write namespaces (ErrCross with CrossNamespace), and an
// extent a running clone holds (DelayClone). A call naming the source,
// destination, offsets and length of a clone running into the destination
// joins it (RFC 8 §9.1), starting no second clone, once ctx's admitted hook
// (WithAdmitted) has run; one naming another spec meets the running clone's
// registrations, answering DelayClone. One naming a done clone's spec,
// neither extent changed since, answers nil at once (doneBefore). Otherwise
// it registers the source extent and the destination extent, runs ctx's
// admitted hook, whose error undoes both registrations, then runs step 1
// on the call (prepare), whose refusal undoes both registrations and changes
// nothing, then from the journal step on its own goroutine (runClone) and in
// the destination's removal runs (clonePhase2), where it fails only if the
// engine closes or the share is dropped first, answering ErrUnavailable, until
// its phase 2 is done. The call, and every
// one that joins the clone, waits for it within its own context, whose end, a
// deadline or a cancel, answers DelayClone and leaves the clone running, as
// the clone may already have changed the destination and only a call that
// changed nothing answers refused.
//
// decision: a clone between two shares on one node is admitted, as both
// shards are this node's and no failover or handover can split them while
// the clone runs; RFC 8 §9.1 refuses a clone across shards only in a cluster.
// Withdraw it when a node can lose one of the two shards mid-clone.
//
// decision: an incomplete source is refused by the filesystem service (RFC
// 17 §5.9 step 2), which reads the File record: the engine reads none, and
// the store keeps no incomplete flag for it to check.
func (e *Engine) Clone(ctx context.Context, srcShare entity.ShareID, src entity.FileID, dstShare entity.ShareID, dst entity.FileID, x vfserr.Extent) error {
	sb, err := e.enter(srcShare)
	if err != nil {
		return err
	}
	defer sb.gate.leave()

	db, err := e.enter(dstShare)
	if err != nil {
		return err
	}
	defer db.gate.leave()
	// decision: a clone or copy whose source or destination is a file whose
	// start step 3 was skipped for an unread or undecodable record is answered
	// retry-later (DelayCommit) before anything registers. The destination
	// commits existence through the clone's phase 1, which would raise its
	// applied version past the backlog the re-run has yet to apply, and the
	// source is read for its size and extents from existence that lacks the
	// backlog; RFC 8 §2.5 step 3 says a held file serves no read and commits no
	// existence. Nothing rebuilds into a held destination today: a start cannot
	// read the marker of an unread file, a start fails rather than hold a file
	// whose store record does not decode when a clone it rebuilds touches it,
	// and the re-run refuses a backlog that holds a marker. The guard's
	// exemption for a clone's own removal exists for the rebuild a later start
	// makes. A copy rides Clone. Overturned by a clone that waits for the
	// re-run instead of being refused.
	if e.unapplied.has(unappliedKey{share: srcShare, file: src}) || e.unapplied.has(unappliedKey{share: dstShare, file: dst}) {
		return &vfserr.Delay{Cause: vfserr.DelayCommit}
	}
	st := e.settings.Load()
	switch {
	case st == nil:
		return fmt.Errorf("engine: no settings applied: %w", vfserr.ErrUnavailable)
	case invalid(x, src == dst):
		return vfserr.ErrInvalid
	case x.Len > st.CloneMaxLen:
		return vfserr.ErrInvalid
	}
	// decision: the namespace check compares the two shares' write
	// namespaces, the one each Share names. A share listing two during a
	// re-home (RFC 27) needs the whole list, which the store's phase 1 also
	// compares, as a backstop; widen it here once re-homes are built.
	//
	// decision: the check holds only once Bind fills Share.Namespace. Until
	// then every bound share carries the zero namespace, so two shares of
	// different namespaces compare equal here and are refused only by the
	// store's phase 1, after the journal step. Bind's test must then clone
	// between two shares Bind gave different namespaces and see ErrCross
	// with no journal call.
	if sb.share.Namespace != db.share.Namespace {
		return &vfserr.CrossError{Kind: vfserr.CrossNamespace}
	}
	// The clone entry names its source in the destination's journal, and a
	// start rebuilds it from that journal's shares alone, so both shares must
	// live on one device's journal.
	if sb.dev != db.dev {
		return &vfserr.CrossError{Kind: vfserr.OtherShard}
	}
	// decision: a clone is joined only once its step 1 is done (preparing): a
	// retry meeting it in step 1, where the first call's own context still
	// governs and its end refuses the clone, meets its registrations and
	// answers DelayClone, and the client retries again. The window grows with
	// the clone: step 1 commits the source, reads CloneFree and reserves over
	// the whole extent, up to clone_max_len, so a long clone's retries answer
	// DelayClone for longer. Join it there too if retries are seen answered
	// DelayClone behind clones that were not slow.
	//
	// decision: the filesystem service does not reach the join today: its
	// sizing reads the destination's Allocation before calling the engine,
	// and the running clone's registration refuses that DelayClone, so its
	// retry answers DelayClone until the clone is done and is then answered
	// by doneBefore. The join serves engine-direct calls, a copy continued
	// from a running chunk among them; its hook is pinned by an engine test.
	// Overturned by retries through the filesystem seen answered DelayClone
	// for long behind clones, which would let a joining retry past its sizing.
	req := cloneRequest{srcShare: srcShare, dstShare: dstShare, src: src, dst: dst, ext: x}
	if c := e.joinable(req); c != nil {
		if err := Admitted(ctx); err != nil {
			return err
		}
		return c.wait(ctx)
	}
	if e.doneBefore(req) {
		return nil
	}

	free, err := db.gc.queue.reserve()
	if err != nil {
		return err
	}

	c := &cloneRun{
		sb:      sb,
		db:      db,
		src:     src,
		dst:     dst,
		req:     req,
		suspend: Suspended(ctx),
		free:    free,
		done:    make(chan struct{}),
	}
	c.preparing.Store(true)
	rs := &reg{Extent: entity.Extent{Offset: x.SrcOff, Length: x.Len}, run: c}
	rd := &reg{Extent: entity.Extent{Offset: x.DstOff, Length: x.Len}, dst: true, run: c}
	c.rs, c.rd = rs, rd
	// abandon ends the clone refused before it entered the shares: both
	// registrations go, either one a call may have met, and its done is
	// raised, for that call's wait (AwaitClones) to end with it.
	abandon := func(err error) error {
		e.unregister(dst, rd)
		e.unregister(src, rs)
		c.free()
		close(c.done)
		return err
	}
	if err := e.register(ctx, src, rs); err != nil {
		return abandon(err)
	}
	if err := e.register(ctx, dst, rd); err != nil {
		return abandon(err)
	}
	if h := e.afterRegister; h != nil {
		if err := h(); err != nil { // a test of admission alone stops the clone here
			return abandon(err)
		}
	}
	if !c.enterShares() { // an Unbind began since the call entered: nothing changed
		return abandon(errRemoved)
	}
	// decision: the admitted hook runs once the registrations are installed
	// and before step 1 (prepare), so step 1's sync of the source, its
	// CloneFree read and its reservation run with the filesystem's locks
	// already released, and only a refusal at admission leaves the
	// destination's mode alone. RFC 17 §5.9 still clears setuid and setgid in
	// its step 3, before the engine is called; this order stands until it
	// names the hook. Overturned by a refusal in step 1 that must leave the
	// mode alone, which would move the hook past prepare and step 1's sync
	// back under both locks.
	if err := Admitted(ctx); err != nil {
		e.endClone(c, err)
		return err
	}
	if err := e.prepare(ctx, c, x); err != nil {
		e.endClone(c, err)
		return err
	}

	c.preparing.Store(false) // a retry joins it from here

	if !e.cloning.enter() { // Close joined the clones since the call entered: nothing changed
		e.endClone(c, errClosed)

		return errClosed
	}

	go func() {
		defer e.cloning.leave()

		e.runClone(c)
	}()

	return c.wait(ctx)
}

// admittedKey is the context key of a Clone call's admitted hook.
type admittedKey struct{}

// WithAdmitted returns ctx carrying admitted, which Clone, each of Copy's
// chunks included, calls on the calling goroutine with none of the engine's
// locks held: on a new clone once its admission's refusals have passed and
// it holds its registrations, before step 1 and before anything changes the
// destination; on a join once it has found the running clone, which may
// already have changed the destination. A retry of a done clone answers
// without calling it. Its error refuses the call, changing nothing; on a
// copy's later chunk it ends the copy short. The filesystem service clears
// setuid and setgid there and releases the files' locks, since from there
// the registrations order every call meeting the clone's extents (RFC 17
// §5.9). A clone the engine's admission refuses therefore leaves the mode
// alone; one refused in step 1 or at its journal step leaves the bits
// cleared, as a write the engine refuses does. admitted must not be nil.
func WithAdmitted(ctx context.Context, admitted func() error) context.Context {
	return context.WithValue(ctx, admittedKey{}, admitted)
}

// Admitted runs the admitted hook ctx carries, if any, and answers its
// error: what Clone calls, and what another Content calls at the same point.
func Admitted(ctx context.Context) error {
	if h, ok := ctx.Value(admittedKey{}).(func() error); ok {
		return h()
	}
	return nil
}

// hasAdmitted reports whether ctx carries an admitted hook: whether the
// caller holds its own locks until the hook runs.
func hasAdmitted(ctx context.Context) bool {
	_, ok := ctx.Value(admittedKey{}).(func() error)
	return ok
}

// wait answers c's outcome once it is done, or DelayClone at ctx's end,
// leaving it running: it may have changed the destination, so it is never
// answered as refused.
func (c *cloneRun) wait(ctx context.Context) error {
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return delayClone()
	}
}

// cloneRequest is a Clone call's request as a retry of it repeats it (RFC 8
// §9.1): the shares and files on each side and the extent. A clone keeps the
// one it was made from (cloneRun.req), compared whole by joinable.
type cloneRequest struct {
	srcShare, dstShare entity.ShareID
	src, dst           entity.FileID
	ext                vfserr.Extent
}

// joinable is the clone running into req's destination when it was made
// from req, past its step 1; nil otherwise. The running clone is the one its
// destination registration names, so a clone is found from the moment that
// registration is installed until it is dropped, however it was made.
// A retry of a clone done is answered by doneBefore.
func (e *Engine) joinable(req cloneRequest) *cloneRun {
	fe := e.files.lockOf(req.dst)
	if fe == nil {
		return nil
	}
	c := fe.running()
	e.files.unlock(req.dst, fe)
	if c == nil || c.preparing.Load() || c.req != req {
		return nil
	}
	return c
}

// invalid reports whether x is refused ErrInvalid whatever its length: a
// zero or negative length or offset, an end past EndOfFile, or, oneFile when
// source and destination are one file, a source and destination that overlap.
func invalid(x vfserr.Extent, oneFile bool) bool {
	return x.Len <= 0 || x.SrcOff < 0 || x.DstOff < 0 || x.Len > entity.EndOfFile-max(x.SrcOff, x.DstOff) ||
		oneFile && entity.Extent{Offset: x.SrcOff, Length: x.Len}.Overlaps(entity.Extent{Offset: x.DstOff, Length: x.Len})
}

// copyChunk is the longest clone a copy runs: a writer of the source meeting
// a copy waits behind one chunk, not the whole copy.
//
// decision: the copy chunk is fixed, not a setting: it bounds how long a
// writer of the source is held, and a held writer resumes when the chunk ends
// rather than after a client's retry pause, so the wait a client sees is the
// chunk's own time. 64 MiB is a proposal, not a measurement; overturned if
// the source-write wait measured at the client during a COPY shows writers
// stalling for a visible fraction of their deadline.
//
// decision: a copy's edges. The chunk is the smaller of copyChunk and
// clone_max_len, so no chunk is one the length rule refuses. At the caller's
// deadline Copy answers the bytes of the chunks done and leaves the running
// chunk to finish, starting no other; with no chunk done it answers the first chunk's error, a
// Delay, never 0, which an NFSv4.2 client would read as nothing left to copy.
const copyChunk = 64 << 20

// chunks yields xs in order, each cut into clones of at most the smaller of
// copyChunk and maxLen, in offset order.
func chunks(xs []vfserr.Extent, maxLen int64) iter.Seq[vfserr.Extent] {
	n := min(copyChunk, maxLen)
	return func(yield func(vfserr.Extent) bool) {
		for _, x := range xs {
			for at := int64(0); at < x.Len; at += n {
				if !yield(vfserr.Extent{SrcOff: x.SrcOff + at, DstOff: x.DstOff + at, Len: min(n, x.Len-at)}) {
					return
				}
			}
		}
	}
}

// Copy copies xs of src into dst in order, as clones of at most a chunk
// each, and answers the bytes copied. Every extent is validated as Clone
// validates one before any chunk runs, so an invalid one, an overlap within
// one file included, answers ErrInvalid with nothing copied. A chunk's
// failure after earlier chunks are done answers the short count of those and
// nil, from which the client continues; only the first chunk's failure
// answers its error. A chunk that meets the caller's deadline is left
// running and is not counted, and a deadline met between two chunks starts
// no further one (copyChunk). With the count it answers the destination's
// write verifier, sampled before the first chunk is staged, or at its start
// when xs is empty, as Write samples its own (RFC 8 §4.1): a loss while the
// copy runs makes the destination's next Commit answer another. The
// destination share is entered first, so its refusal wins when neither share
// is usable, and a copy of no extent into an unusable one is refused.
func (e *Engine) Copy(ctx context.Context, srcShare entity.ShareID, src entity.FileID, dstShare entity.ShareID, dst entity.FileID, xs []vfserr.Extent) (int64, vfserr.Verifier, error) {
	for _, x := range xs {
		if invalid(x, src == dst) {
			return 0, vfserr.Verifier{}, vfserr.ErrInvalid
		}
	}
	st := e.settings.Load()
	if st == nil {
		return 0, vfserr.Verifier{}, fmt.Errorf("engine: no settings applied: %w", vfserr.ErrUnavailable)
	}
	db, err := e.enter(dstShare)
	if err != nil {
		return 0, vfserr.Verifier{}, err
	}
	v := e.verifier(db) // before any chunk: each chunk's Clone enters the share again
	db.gate.leave()
	var done int64
	for c := range chunks(xs, st.CloneMaxLen) {
		if done > 0 && ctx.Err() != nil {
			return done, v, nil // past the deadline: start no chunk the count will not include
		}
		if err := e.Clone(ctx, srcShare, src, dstShare, dst, c); err != nil {
			if done > 0 {
				return done, v, nil
			}
			return 0, vfserr.Verifier{}, err
		}
		done += c.Len
	}
	return done, v, nil
}

// cloneRun is one clone past its admission: its two files and bindings,
// their registrations, its spec, the source's held runs it copies, one copy
// write each, how far its sizing came, the source extents the destination
// already holds synced copies of, the reservation taken for the rest, and the
// newest copy's version.
type cloneRun struct {
	sb, db    *binding
	src, dst  entity.FileID
	req       cloneRequest    // the request it was made from, which a retry of it repeats (joinable)
	suspend   entity.TimeMask // the times it leaves alone, as its first call's context carried them (Suspended)
	preparing atomic.Bool     // in its step 1, on its call: not joined until it is done
	rs, rd    *reg
	spec      journal.CloneSpec
	runs      []journal.Held   // those left to copy
	sized     int64            // the bytes of the extent size resolved, their runs in runs
	kept      []journal.Extent // source offsets: copies are not made again for them
	res       Reservation      // nil when none is held
	copied    bool             // the copies are written and synced
	newest    journal.Version
	done      chan struct{}
	err       error
	leave     func() // withdraws the clone from both shares' gates (enterShares), once
	free      func() // gives back its room among the removals with work in memory (reserve), once
}

// enterShares counts c as work of both its shares until it ends (endClone,
// or clonePhase2 once it released its source), so an Unbind of either waits for it (RFC 8 §2.3); it reports false, having
// entered neither, once either share is being unbound.
func (c *cloneRun) enterShares() bool {
	if !c.sb.gate.enter() {
		return false
	}
	if !c.db.gate.enter() {
		c.sb.gate.leave()
		return false
	}

	leave := leaveOnce(&c.sb.gate, &c.db.gate)
	c.leave = func() {
		c.free()
		leave()
	}

	return true
}

// copyBuf is the clone's copy buffer: the source is resolved and copied in
// windows of it.
const copyBuf = 1 << 20

// prepare is the clone's step 1, on the call: the source's pending existence
// committed, which syncs it; a source extent past the source's committed end
// refused ErrInvalid; a clone not done into the destination or over the
// source extent, by the store's own read, DelayClone; then the sizing pass
// and the reservation (size).
// Nothing it does changes the destination.
func (e *Engine) prepare(ctx context.Context, c *cloneRun, x vfserr.Extent) error {
	if err := e.commitNow(ctx, c.sb, c.src); err != nil {
		return e.waitErr(c.sb, c.src, err)
	}
	size, err := e.d.Existence.Size(ctx, c.sb.share.ID, c.src)
	if err != nil {
		return e.storeErr(err)
	}
	if x.SrcOff+x.Len > size {
		return vfserr.ErrInvalid
	}
	// The store's phase 1 delays a clone while one not done still writes
	// into the destination or over the source extent; read here, it delays
	// the call instead, as nothing may refuse the clone past its journal step.
	if err := e.d.Existence.CloneFree(ctx, entity.CloneOp{Share: c.db.share.ID, File: c.dst,
		Spec: entity.CloneSpec{SrcShare: c.sb.share.ID, Src: c.src, SrcOff: x.SrcOff, DstOff: x.DstOff, Len: x.Len}}); err != nil {
		return e.storeErr(err)
	}
	c.spec = journal.CloneSpec{SrcShare: journal.ShareID(c.sb.share.ID), Src: fileID(c.src),
		SrcOff: x.SrcOff, DstOff: x.DstOff, Len: x.Len}

	asOf, err := e.size(ctx, c, true, neverOver)
	if err != nil {
		if answeredRefusal(err) || errors.Is(err, vfserr.ErrStale) { // a stale source is the store's answer, as narrow maps it
			return err
		}

		return e.journalErr(c.db.dev, err)
	}
	c.spec.AsOf = asOf
	return nil
}

// size resolves the source extent in windows of copyBuf, keeping its held
// runs but where the adoption takes their bytes (narrow) or the destination
// already holds their copies (kept), and reserves on the destination's
// handle every record byte and write the copies need, so no copy is refused
// part-way. It answers the newest version the source was read at.
//
// It goes on from the window the last call of it came to, and answers
// errRunOver when over cuts it between two windows. A refused reservation
// has the next call start from the first window: what offload took while the
// clone waited is not copied.
//
// The reservation is answered by the refusal table. With client set, a clone
// of a caller waits for a version raise, and counts and logs each refusal;
// a removal run's size, with client unset, takes the table's answer only,
// with no wait, count or warning, and a later run retries it.
//
// ponytail: a clone reads its source's held bytes twice, here to size them
// and in its copies. Give the handle RFC 1 §3.7's Extents to size without
// reading when clone time on journal-held sources shows in a profile.
func (e *Engine) size(
	ctx context.Context, c *cloneRun, client bool, over func() bool,
) (journal.Version, error) {
	end := c.spec.SrcOff + c.spec.Len
	buf := make([]byte, min(copyBuf, c.spec.Len))
	var asOf journal.Version
	var n int64

	for off := c.spec.SrcOff + c.sized; off < end; off += int64(len(buf)) {
		w := buf[:min(int64(len(buf)), end-off)]
		_, _, held, at, err := c.sb.h.ReadAt(ctx, fileID(c.src), off, w)
		if err != nil {
			return journal.Version{}, err
		}
		if held, err = e.narrow(ctx, c, off, int64(len(w)), held); err != nil {
			return journal.Version{}, err
		}
		c.runs = append(c.runs, held...)
		c.sized += int64(len(w))
		asOf = newer(asOf, at)

		if c.sized < c.spec.Len && over() {
			return journal.Version{}, errRunOver
		}
	}
	c.kept = merged(c.kept)
	c.runs = uncovered(c.runs, c.kept)
	for _, h := range c.runs {
		n += c.db.j.WriteCharge(h.Extent.Len)
	}
	if len(c.runs) > 0 {
		reserve := func() (Reservation, error) {
			return c.db.h.Reserve(n, len(c.runs))
		}

		var (
			res Reservation
			err error
		)

		if client {
			res, err = answeringRefusals(ctx, e, c.db, true, reserve)
		} else {
			// A removal run's reservation answers no caller, so it is
			// answered by the table without waiting, counting or warning;
			// a later run retries it as before.
			res, err = reserve()
			if answer, ok := tableAnswer(err); ok {
				err = answer
			}
		}

		if err != nil {
			c.unsize()

			return journal.Version{}, err
		}

		c.res = res
	}
	return asOf, nil
}

// narrow is held, the source's runs the journal holds in [off, off+n), with
// every piece cut out that a carved span of the source's covering lookup
// over that window covers, its chunk located and its ref's Newest at or
// above the piece's version: the adoption takes such a piece's bytes from
// the ref, so it is not copied (RFC 8 §9.1, per span, never per whole run).
// A piece over a ref whose chunk is gone, or under no ref, stays, so the
// journal's copy serves it rather than the missing-chunk backstop; so does
// one under a zero ref, which has no Loc, at the cost of its copy.
//
// decision: a clone is narrowed only when both its shares have a flow, so a
// node with offload off looks nothing up and copies every held run, as
// before offload, and a destination never depends for a held piece on a ref
// it cannot read. Refs carved while offload was on are then copied over as
// well, which costs journal capacity, never content. Narrow every clone once
// offload is on by default.
//
// ponytail: each window's lookup joins the location, two batch reads more
// per window, though narrow reads only whether Loc is present. Look up
// without the join here if clone time shows it in a profile.
//
// ponytail: each carved span rescans and rebuilds the window's held runs,
// so a window costs runs times spans: microseconds for ordinary layouts,
// milliseconds for a window of a few hundred small offloaded rewrites. Cut
// in one pass over both, as both are sorted, if a fragmented clone's wait
// shows in a profile.
func (e *Engine) narrow(ctx context.Context, c *cloneRun, off, n int64, held []journal.Held) ([]journal.Held, error) {
	if c.sb.flow == nil || c.db.flow == nil || len(held) == 0 {
		return held, nil
	}
	for sp, err := range e.d.Content.Covering(ctx, c.sb.share.ID, c.src, off, n) {
		if err != nil {
			return nil, e.storeErr(err)
		}
		if sp.Class != entity.Carved || sp.Loc.Block == (entity.BlockName{}) {
			continue
		}
		newest := journal.VersionFromBytes(sp.Ref.Newest)
		held = cutOut(held, journal.Extent{Off: sp.Offset, Len: sp.Length}, func(h journal.Held) bool {
			return h.Version.Compare(newest) <= 0
		})
	}
	return held, nil
}

// runClone is the clone from its journal step on, on its own goroutine under
// the removal work's context: a run of the destination's removals
// in flight waited out, the destination's guard, a batch in flight on it
// waited out, CloneTarget with the clone's operation in the entry, then what
// attempt runs. A failure before CloneTarget changes nothing and fails the
// clone; from CloneTarget on it never fails: what attempt cannot finish, the
// destination's removal runs retry, the guard held.
func (e *Engine) runClone(c *cloneRun) {
	ctx := c.db.gc.queue.removalCtx()

	var r *removal

	err := e.awaitResume(ctx, c.dst)
	if err == nil {
		r, err = e.begin(ctx, c.db, c.dst, entity.RemoveClone, c.rd.Extent)
	}

	if err == nil {
		dx := journal.Extent{Off: c.spec.DstOff, Len: c.spec.Len}
		// This step answers no caller, so a capacity refusal is
		// answered by the table at once, with no repack, wait, count or warning,
		// as size does for a run's reservation. stage returns the refusal
		// raw, its entry lock released.
		_, err = e.stage(ctx, r, func(*fileEntry) (journal.Version, error) {
			return c.db.h.CloneTarget(journal.WithSuspended(ctx, journal.TimeMask(c.suspend)), fileID(c.dst), c.spec)
		}, opClone, dx, nil)
		if answer, ok := tableAnswer(err); ok {
			err = answer
		}

		if err != nil {
			e.release(r, false)
		}
	}
	if err != nil { // before the journal step: nothing changed
		if errors.Is(err, context.Canceled) {
			err = errClosed
		}
		e.endClone(c, err)
		return
	}

	if e.attempt(ctx, c, r, neverOver) != itemDone {
		e.retryClone(c, r)
	}
}

// attempt runs what the clone has left past its journal step: its copies in
// synced batches, until over cuts them, then its phase 1, bounded by the
// conflict bound. It answers itemDone once its phase 1 committed, its phase
// 2 listed, or once the clone ended; another answer for a later run of the
// file to take it up (copyAll), itemRetry when phase 1 failed.
//
// decision: once the journal step dropped the destination extent no undo
// exists, so a copy, a sync or a phase 1 that fails is retried by the
// file's runs at their backoff, the guard held and both files registered, and five
// failures in a row raise removal_stalled. A copy refused because a loss
// split a run past what was reserved is retried after sizing and reserving
// again. Sizing again narrows again, so a source the store answers stale
// for, or fails for, fails the copies here, before phase 1's check for an
// ended destination; the source's registration keeps it from going, as at
// phase 1. A failure that never clears pins the destination's guard and both
// registrations until Close, which leaves the clone to the next start's
// rebuild from the journal's marker. Withdraw it if a clone can ever be
// undone after its journal step.
func (e *Engine) attempt(
	ctx context.Context, c *cloneRun, r *removal, over func() bool,
) answer {
	if !c.copied {
		if a, err := e.copyAll(ctx, c, over); err != nil {
			switch {
			case ctx.Err() != nil, errors.Is(err, errRunOver):
			case errors.Is(err, journal.ErrJournalReadOnly):
				// Refused until the journal is reopened: noteReadOnly logs
				// the state once, not once per retry.
				e.noteReadOnly(c.db.dev, true, err)
				e.d.Logger.Debug("a clone's copies refused by the read-only journal: retried", "src", c.src, "dst", c.dst, "err", err)
			case c.rd.space.Load():
				// decision: a clone waiting for journal space waits as any
				// capacity refusal does, uncounted toward removal_stalled,
				// as space is freed by offload and eviction, not by this
				// clone; the calls behind it answer DelayCapacity meanwhile.
				// Count it if a clone is seen waiting with nothing of the
				// journal's own reporting the shortage.
				e.d.Logger.Debug("a clone's copies wait for journal space: retried", "src", c.src, "dst", c.dst, "err", err)
			default:
				e.d.Logger.Error("a clone's copies failed after its journal step: retried", "src", c.src, "dst", c.dst, "err", err)
			}

			return a
		}

		c.copied = true
	}
	pctx, cancel := e.bounded(ctx)
	defer cancel()
	err := e.tryClonePhase1(pctx, c, r)
	switch {
	case err == nil:
		c.db.gc.queue.addObligation(e.clonePhase2(c, r))
		return itemDone
	case errors.Is(err, entity.ErrStale):
		// The store answers stale for either file gone; only the
		// destination's end ends the clone, its record gone with it.
		if _, serr := e.d.Existence.Size(ctx, c.db.share.ID, c.dst); errors.Is(serr, entity.ErrStale) {
			e.cloneEnded(c, r, err)
			return itemDone
		}
		// decision: a source gone after the journal step is retried, the
		// guard held, as nothing may fail past it; until phase 1 writes the
		// source's durable open, the source's registration answers its
		// release pending, so only a path that bypasses the engine reaches
		// it. Withdraw it if such a path is built.
		e.d.Logger.Error("a clone's source went after its journal step: retried", "src", c.src, "dst", c.dst, "err", err)
	case errors.Is(err, entity.ErrDelay):
		e.d.Logger.Warn("a clone's phase 1 was delayed by a clone not done: retried", "src", c.src, "dst", c.dst, "err", err)
	case merrs.IsInvalidArgumentError(err):
		e.d.Logger.Error("a clone's phase 1 was refused after its journal step: retried", "src", c.src, "dst", c.dst, "err", err)
	}
	return itemRetry
}

// removalRunTime is how long a run of the removal work goes on starting work:
// past it, a clone's sizing starts no further window and its copies no
// further batch, and the next run goes on from there. The rest of the run's
// deadline is for what it started to end.
const removalRunTime = 10 * time.Second

// errRunOver cuts a clone's sizing or copies at the end of a run's time. It
// is no failure: the next run goes on from where they came to.
var errRunOver = errors.New("engine: a clone's run is over: the next goes on")

// errCopyLost fails a batch of a clone's copies the journal lost some of
// before they were durable.
var errCopyLost = errors.New("engine: a clone's copies were lost before their sync")

// neverOver is the time of a clone outside the removal work, which has no
// end: its caller's goroutine, and its own, hold up no other file.
func neverOver() bool { return false }

// runTime answers what reports a run that starts now past its removalRunTime.
func (e *Engine) runTime() func() bool {
	end := e.d.Clock.Elapsed() + removalRunTime

	return func() bool {
		return e.d.Clock.Elapsed() >= end
	}
}

// unsize forgets c's sizing, so the next one starts from the first window.
func (c *cloneRun) unsize() {
	c.runs, c.sized = nil, 0
}

// copyAll writes the clone's copies in batches of at most copyBuf bytes, each
// synced before the next, through a reservation, sized first unless one is
// held. A batch synced is never copied again (kept). It answers itemDone and
// nil once no run is left. With an error, the clone is run again:
// itemAdvanced when a batch was synced, itemGoesOn when only its sizing
// came further, itemRetryUncounted when it waits for journal space, and
// itemRetry when nothing of it advanced.
//
// The first window and the first batch of a run always start, whatever over
// reports, so a clone goes on however slow its source is.
//
// decision: a clone cut between two batches keeps its reservation, and the
// share's capacity with it, until the run that copies the rest, or its end
// (settleClone). Given back, the clone could be refused for space halfway,
// behind the writes it holds off. Give it back if a share is seen refusing
// writes behind a waiting clone's reservation.
//
// ponytail: one sync of the destination for each copyBuf bytes, where one
// used to cover the whole clone. Copy larger batches if a clone's time is
// seen going to its syncs.
func (e *Engine) copyAll(
	ctx context.Context, c *cloneRun, over func() bool,
) (answer, error) {
	if c.res == nil {
		from := c.sized
		_, err := e.size(ctx, c, false, over)

		var d *vfserr.Delay

		// size answers a refusal for space by the table, as DelayCapacity.
		space := errors.As(err, &d) && d.Cause == vfserr.DelayCapacity
		c.rs.space.Store(space)
		c.rd.space.Store(space)

		switch {
		case err == nil:
		case space:
			return itemRetryUncounted, err
		case c.sized > from:
			return itemGoesOn, err
		default:
			return itemRetry, err
		}
	}

	failed := itemRetry
	buf := make([]byte, copyBuf)

	for {
		kept, err := e.copyBatch(ctx, c, buf)
		if kept {
			failed = itemAdvanced
		}

		if err == nil && len(c.runs) > 0 {
			if !over() {
				continue
			}

			return failed, errRunOver
		}

		if c.res != nil {
			if cerr := c.res.Close(); err == nil && cerr != nil {
				err = cerr
			}

			c.res = nil
		}

		if err != nil {
			c.unsize()

			return failed, err
		}

		return itemDone, nil
	}
}

// copyBatch copies the first runs left, as many as copyBuf bytes take, syncs
// the destination, and moves what the sync made durable from the runs to
// those kept. It reports whether the batch left the clone less to copy; a copy
// lost fails it.
func (e *Engine) copyBatch(ctx context.Context, c *cloneRun, buf []byte) (bool, error) {
	n, size := 0, int64(0)

	for n < len(c.runs) && size+c.runs[n].Extent.Len <= int64(len(buf)) {
		size += c.runs[n].Extent.Len
		n++
	}

	copies, err := e.copyRuns(ctx, c, c.runs[:n], buf)
	if err == nil {
		err = e.sync(ctx, c.db, fileID(c.dst))
	}

	if err != nil {
		return false, err
	}

	c.runs = c.runs[n:]
	kept, whole := e.keptCopies(c, copies)
	c.kept = append(c.kept, kept...)

	if !whole {
		return len(kept) > 0, errCopyLost
	}

	return true, nil
}

// keptCopies is the source extents copies, synced, still cover, and whether
// that is all of them: a loss before the sync took its writes out of the
// entry, or marked the runs of them it lost.
func (e *Engine) keptCopies(c *cloneRun, copies []journal.Held) ([]journal.Extent, bool) {
	fe := e.files.lockFor(c.dst)
	defer e.files.unlock(c.dst, fe)

	var kept []journal.Extent

	whole := true

	for _, w := range copies {
		i, ok := slices.BinarySearchFunc(fe.ops, w.Version, func(op pendingOp, v journal.Version) int {
			return op.version.Compare(v)
		})
		if !ok {
			whole = false

			continue
		}

		whole = whole && len(fe.ops[i].lost) == 0
		kept = append(kept, keptRuns(replayStep{
			extent: w.Extent,
			lost:   fe.ops[i].lost,
		}, c.spec)...)
	}

	return kept, whole
}

// copyRuns copies runs, of those size kept, into the destination, through the
// reservation, each a pending write of the destination's above the clone's
// version, with no Done, as no client write is charged; it answers the copies
// it wrote, and raises the clone's newest to them, those of a batch that
// fails included, as they are committed too. A run the journal no longer holds is
// copied as far as it still holds it: the rest is the source's uncarved
// content, which the destination reads lost, never zeros.
//
// decision: a clone copies the source's unoffloaded bytes through the
// journal rather than offloading them first, so a clone never waits on the
// remote tier; the price is journal capacity, a second upload of those
// bytes, and source writes held for one clone's length, capped by
// clone_max_len for CLONE, by one chunk for a copy. Offload first instead,
// as one path, if clones of large dirty extents are shown to push the
// journal into pacing. A held piece size left to the adoption is read from
// the source's refs again by each batch, after size: the source's writes
// answer ErrDelay through the clone, so a ref an offload commits over the
// piece meanwhile carries the same bytes at or above its version, and that
// ref's chunk stays live while the ref names it.
func (e *Engine) copyRuns(
	ctx context.Context, c *cloneRun, runs []journal.Held, buf []byte,
) ([]journal.Held, error) {
	var copies []journal.Held

	now := e.d.Clock.Now()
	mtime := now.UnixNano()
	if c.suspend&entity.TimeModify != 0 {
		mtime = 0 // the journal's mark of a write that leaves the modification time alone
	}

	for _, run := range runs {
		p := buf[:run.Extent.Len]
		_, _, held, _, err := c.sb.h.ReadAt(ctx, fileID(c.src), run.Extent.Off, p)
		if err != nil {
			return copies, err
		}
		for _, h := range held {
			at := h.Extent.Off - run.Extent.Off
			off := c.spec.DstOff + h.Extent.Off - c.spec.SrcOff
			v, err := c.res.WriteAt(ctx, fileID(c.dst), off, p[at:at+h.Extent.Len], mtime)
			if err != nil {
				return copies, err
			}
			fe := e.files.lockFor(c.dst)
			fe.insert(pendingOp{version: v, kind: opWrite, extent: journal.Extent{Off: off, Len: h.Extent.Len},
				at: now, setsMtime: mtime != 0, copy: true})
			e.files.unlock(c.dst, fe)
			e.issued(c.db.vl, v)
			c.newest = newer(c.newest, v)
			copies = append(copies, journal.Held{
				Extent:  journal.Extent{Off: off, Len: h.Extent.Len},
				Version: v,
			})
		}
	}

	return copies, nil
}

// tryClonePhase1 runs the clone's phase 1 once: the destination's pending
// operations held, the copies and the clone's own aside, the destination
// synced, and the store's Clone handed them; once it commits, they leave the
// entry with the clone's operation and its copies, the guard is released and
// the journal settled through the newest version it committed, and the
// held writes' Dones run. A failure releases the hold and keeps the guard.
func (e *Engine) tryClonePhase1(ctx context.Context, c *cloneRun, r *removal) error {
	if err := e.holdAll(ctx, r); err != nil {
		return err
	}
	marks, err := e.syncMarks(ctx, c.db, fileID(c.dst))
	if err != nil {
		e.unhold(r)
		return err
	}
	op := entity.CloneOp{Share: c.db.share.ID, File: c.dst, Version: entity.JournalVersion(r.v.Bytes()),
		Copied: entity.JournalVersion(c.newest.Bytes()), Time: r.at, Suspend: c.suspend,
		Spec: entity.CloneSpec{SrcShare: c.sb.share.ID, Src: c.src, SrcOff: c.spec.SrcOff, DstOff: c.spec.DstOff,
			Len: c.spec.Len, AsOf: entity.JournalVersion(c.spec.AsOf.Bytes())}}
	// The clone target is header-only: its mark is recorded before the clone
	// commits, or a rot of the record reads as a torn tail and the destination
	// content it removed comes back.
	if err := e.marksWait(ctx, c.db, c.db.share.ID, c.dst, 0, 0, marks, true, true); err != nil && !errors.Is(err, errMarksStopped) {
		e.unhold(r)
		return err
	}
	held := e.held(r)
	if err := e.d.Existence.Clone(ctx, op, held); err != nil {
		e.unhold(r)
		return err
	}
	dones := e.committed(r)
	r.through = newer(r.through, c.newest)
	e.release(r, true)
	runAll(dones)
	return nil
}

// holdAll holds r's file's live operations but r's own and a clone's
// copies, for a clone's phase 1, once no write admitted to the file is
// still in the journal. A write staged between the clone's version and its
// copies' newest that phase 1 did not hold would be skipped as applied by
// every later commit once the store's Clone sets applied past it; the hold
// is what has phase 1 commit it. No new write is admitted while it waits,
// as stage holds them, so a stream of writes cannot hold phase 1 off.
func (e *Engine) holdAll(ctx context.Context, r *removal) error {
	fe := e.files.lockFor(r.f)
	defer e.files.unlock(r.f, fe)
	defer fe.endStaging()
	if err := fe.stageAfterWrites(ctx); err != nil {
		return err
	}
	for i := range fe.ops {
		op := &fe.ops[i]
		if !op.dropped && !op.copy && op.version != r.v {
			op.held = true
			r.through = newer(r.through, op.version)
		}
	}
	return nil
}

// retryClone hands the rest of the clone, which its goroutine could not
// finish, to the destination's removal runs, which run attempt again at their
// backoff, the guard held, so no group commit raises applied above the
// clone. A destination found gone ends it; Close leaves it to the
// next start.
//
// decision: the store's phase 1 refuses an overlap, a source past its end
// and two namespaces, and delays a clone not done into the destination or
// over the source extent, after the journal step RFC 8 §9.1 says no refusal
// may follow. Admission refuses the first three and step 1 reads the last
// two (CloneFree), so one is met here only when the store changed under a
// registered extent by a path this part does not have, the rebuild at start
// among them; met anyway, it is logged, counted a failed batch toward
// removal_stalled, retried and never fails or undoes. One that never clears
// pins the destination's guard, which a group commit's capture skips.
// Withdraw it once phase 1 runs no check admission does not run first.
func (e *Engine) retryClone(c *cloneRun, r *removal) {
	c.db.gc.queue.addObligation(e.cloneItem(c, r))
}

// cloneItem is the obligation running what clone c has left past its journal
// step, r its removal of the destination extent.
func (e *Engine) cloneItem(c *cloneRun, r *removal) *obligation {
	return &obligation{
		b:       c.db,
		f:       c.dst,
		kind:    entity.RemoveClone,
		version: entity.JournalVersion(r.v.Bytes()),
		run: func(ctx context.Context) answer {
			return e.attempt(ctx, c, r, e.runTime())
		},
		end: func() {
			e.endClone(c, errClosed)
		},
	}
}

// cloneEnded ends a clone whose phase 1 will not commit as its destination
// is gone, err its store error. The destination loses the clone's copies
// with its own operation: committed as writes, they would raise the
// destination's applied above the clone, and the next start's rebuild of it
// would then be skipped as applied. Both registrations go, and the call
// answers why.
//
// Close's end of the removal lists ends the clone with
// endClone alone: the destination is left as it is, its operations, the
// clone's and its copies included, staying in the entry and its guard held,
// so no group commit after it commits any, and the journal's marker leaves
// the clone to the next start, as a removal's cut short phase 1 is left
// (RFC 8 §2.5 step 2).
func (e *Engine) cloneEnded(c *cloneRun, r *removal, err error) {
	fe := e.files.lockFor(c.dst)
	fe.ops = slices.DeleteFunc(fe.ops, func(op pendingOp) bool { return op.copy })
	e.files.unlock(c.dst, fe)
	e.unstage(r, err)
	e.endClone(c, e.storeErr(err))
}

// endClone ends c, answering err, and leaves both shares' gates: see
// settleClone.
func (e *Engine) endClone(c *cloneRun, err error) {
	e.settleClone(c, err)
	c.leave()
}

// settleClone is endClone short of leaving the gates: its reservation, when
// one is held, is given back, both registrations go, the destination's
// taking it out of the running clones, a done clone's spec taking their
// place (remember), which a release answered
// pending behind them sees at its next look, and its done signal is raised. A
// clone settles with a nil err once its phase 2 is done, before its hold on
// the source is released, and leaves the gates after that release
// (clonePhase2), so an Unbind of either share waits for it.
func (e *Engine) settleClone(c *cloneRun, err error) {
	if c.res != nil {
		_ = c.res.Close()
		c.res = nil
	}
	if err == nil {
		e.remember(c)
	} else {
		e.unregister(c.dst, c.rd)
		e.unregister(c.src, c.rs)
	}
	c.err = err
	close(c.done)
}

// doneClones is how many done clones the node remembers at most (D7's FIFO).
const doneClones = 1024

// doneClone is a done clone's spec, remembered in both its files' entries,
// which it keeps alive, and in the node's done list, until a write or
// removal overlapping either extent, an Unbind of either share, or the list's
// eviction of the oldest past doneCap drops it.
type doneClone struct {
	cloneRequest               // the request the clone was made from, which a retry of it repeats
	gone         atomic.Bool   // dropped: whoever set it removes it from the entries and the list
	el           *list.Element // its place in the done list, under doneMu; nil when not in it
}

// on reports whether the clone's extent on file f, as source or destination
// or both, overlaps x.
func (d *doneClone) on(f entity.FileID, x entity.Extent) bool {
	return d.src == f && x.Overlaps(entity.Extent{Offset: d.ext.SrcOff, Length: d.ext.Len}) ||
		d.dst == f && x.Overlaps(entity.Extent{Offset: d.ext.DstOff, Length: d.ext.Len})
}

// doneBefore reports whether a clone made from req is done and neither of
// its extents changed since: a retry of it (RFC 8 §9.1), answered success at
// once with no journal call. The destination's entry holds every remembered
// clone into it.
//
// ponytail: the memory is lost at restart and after doneClones later clones,
// so a retry then runs the clone again, which leaves the same content.
// Persist it in the clone's Removal record, kept done until pruned, if
// retries after a restart show in logs.
func (e *Engine) doneBefore(req cloneRequest) bool {
	fe := e.files.lockOf(req.dst)
	if fe == nil {
		return false
	}
	defer e.files.unlock(req.dst, fe)
	return slices.ContainsFunc(fe.done, func(d *doneClone) bool {
		return !d.gone.Load() && d.cloneRequest == req
	})
}

// remember puts c's spec in both its files' entries in place of its
// registrations, each swap under one lock so no write meets the extent
// between them, nor a retry the clone neither running (joinable) nor done
// (doneBefore), then at the back of the done list, dropping the oldest past
// doneCap. A clone within one file puts it in that file's entry once. A spec
// dropped before it reaches an entry or the list is not put there.
func (e *Engine) remember(c *cloneRun) {
	d := &doneClone{cloneRequest: c.req}
	for i, s := range []struct {
		f entity.FileID
		r *reg
	}{{c.dst, c.rd}, {c.src, c.rs}} {
		fe := e.files.lockFor(s.f)
		fe.drop(s.r)
		if !d.gone.Load() && (i == 0 || c.src != c.dst) {
			fe.done = append(fe.done, d)
		}
		e.files.unlock(s.f, fe)
	}
	var old *doneClone
	e.doneMu.Lock()
	if !d.gone.Load() {
		d.el = e.done.PushBack(d)
		if e.done.Len() > e.doneCap {
			old = e.done.Remove(e.done.Front()).(*doneClone)
			old.el = nil
		}
	}
	e.doneMu.Unlock()
	if old != nil && old.gone.CompareAndSwap(false, true) {
		e.unremember(old)
	}
}

// forgetOver drops, from f's entry, every remembered clone whose extent on f
// overlaps x, which a write or removal is about to change, and answers them
// for unremember once the entry's lock is released. The caller holds it.
func (fe *fileEntry) forgetOver(f entity.FileID, x entity.Extent) []*doneClone {
	if len(fe.done) == 0 {
		return nil
	}
	var gone []*doneClone
	fe.done = slices.DeleteFunc(fe.done, func(d *doneClone) bool {
		if !d.on(f, x) || !d.gone.CompareAndSwap(false, true) {
			return d.gone.Load()
		}
		gone = append(gone, d)
		return true
	})
	return gone
}

// unremember takes each of ds, already marked gone, out of both its files'
// entries, releasing what it kept alive, then out of the done list: each
// entry's lock is taken once, and doneMu once after them. The caller holds no
// entry's lock.
func (e *Engine) unremember(ds ...*doneClone) {
	if len(ds) == 0 {
		return
	}
	gone := make(map[*doneClone]bool, len(ds))
	files := make(map[entity.FileID]bool)
	for _, d := range ds {
		gone[d], files[d.src], files[d.dst] = true, true, true
	}
	for f := range files {
		if fe := e.files.lockOf(f); fe != nil {
			fe.done = slices.DeleteFunc(fe.done, func(o *doneClone) bool { return gone[o] })
			e.files.unlock(f, fe)
		}
	}
	e.doneMu.Lock()
	for _, d := range ds {
		if d.el != nil {
			e.done.Remove(d.el)
			d.el = nil
		}
	}
	e.doneMu.Unlock()
}

// forgetShare drops every remembered clone with share s on either side: once
// unbound, its files may change where this node does not see it.
func (e *Engine) forgetShare(s entity.ShareID) {
	var gone []*doneClone
	e.doneMu.Lock()
	for el := e.done.Front(); el != nil; el = el.Next() {
		if d := el.Value.(*doneClone); (d.srcShare == s || d.dstShare == s) && d.gone.CompareAndSwap(false, true) {
			gone = append(gone, d)
		}
	}
	e.doneMu.Unlock()
	e.unremember(gone...)
}
