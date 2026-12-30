package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// answer is what one run of a piece of a file's removal work answers.
type answer uint8

const (
	itemDone           answer = iota + 1 // it is finished
	itemRetry                            // it failed: retried after the backoff, counted toward a stall
	itemRetryUncounted                   // it is held by something outside it: retried, never counted
	itemAdvanced                         // it advanced and has more to do: run again at once, its failures reset
	itemGoesOn                           // came further: run again at once, its failures kept
)

// runResult is a phase-2 run's outcome, one bounded Resume and the prune
// after it, as engine_removal_runs_total labels it.
type runResult uint8

const (
	runDone runResult = iota
	runAdvanced
	runConflict
	runError
	runResults
)

var runResultNames = [runResults]string{"done", "advanced", "conflict", "error"}

// stallAfter is the count of consecutive failures after which a removal is
// removal_stalled.
const stallAfter = 5

// stallCause is the detail of a removal_stalled whose work names no other.
const stallCause = "retried at its backoff"

// obligation is removal work only memory knows: a phase 1 the call that began
// it could not finish, an existence commit after one that failed for good, a
// clone's work past its journal step, or a release waiting behind a clone.
// Its file's list owns it until its run answers itemDone or its end runs, so
// exactly one of the two finishes it.
type obligation struct {
	b    *binding
	f    entity.FileID
	kind entity.RemovalKind
	// version is its removal's, which orders the file's obligations; zero for
	// one with none yet, which runs last.
	version entity.JournalVersion
	run     func(ctx context.Context) answer
	// end is called once if the lists end, or its share is dropped, before the
	// obligation finished; nil when there is nothing to end.
	end func()
	// why names what it waits on in its stall's detail, stallCause when empty.
	// Its own runs alone write and read it.
	why string

	streak
	queued time.Time // when it was listed
}

// streak is the failed runs in a row of an obligation or of a list's own
// removals. The lists' lock guards it.
type streak struct {
	fails   int
	since   time.Duration // Elapsed at the first of them
	stalled bool
}

// removalFigures is a share's removals not done and the age of the oldest.
type removalFigures struct {
	pending int64
	oldest  time.Duration
}

// stallLevel is removal_stalled's level at its raise: Error for a clone's,
// which holds its destination's writes and is unhealthy, Warn for the rest,
// which are degraded; its clear is logged at Info (RFC 25 section 3.4).
func stallLevel(k entity.RemovalKind) slog.Level {
	if k == entity.RemoveClone {
		return slog.LevelError
	}
	return slog.LevelWarn
}

// phase2 is a run of clone removal r's batches and the prune of its record: the
// store's Resume runs every batch of the file's removals not done, and the
// prune, with no pass in flight, is at r's own version. One bound covers a
// run; a run the bound cuts after a batch committed advanced, so a removal
// larger than one bound's worth of batches is never counted toward
// removal_stalled while each run moves its cursor.
func (e *Engine) phase2(ctx context.Context, r *removal) answer {
	ctx, cancel := e.bounded(ctx)
	defer cancel()

	share, v := r.b.share.ID, entity.JournalVersion(r.v.Bytes())

	advanced, err := e.d.Content.Resume(ctx, share, r.f, v)
	if err == nil {
		err = e.d.Content.PruneRemovals(ctx, share, r.f, v)
	}

	res, a := phase2Result(advanced, err)
	r.b.gc.queue.countRun(res)

	return a
}

// phase2Result is a phase-2 run's result and answer from whether Resume
// advanced and the run's error, Resume's or the prune's.
func phase2Result(advanced bool, err error) (runResult, answer) {
	switch {
	case err == nil:
		return runDone, itemDone
	case advanced:
		return runAdvanced, itemAdvanced
	case errors.Is(err, merrs.ErrTxnConflict):
		return runConflict, itemRetry
	default:
		return runError, itemRetry
	}
}

// clonePhase2 is clone c's obligation once its phase 1 committed, r the clone's
// removal of the destination extent: phase2, each run preceded by the
// hold on the source and followed by the clone's end, its registrations
// dropped and its done signal raised, then the hold's release, and only then
// its leave of both shares' gates. Hold and Release are each bounded by the
// conflict bound, and a failed one is retried counted, as a phase 2 run is.
// It runs with no entry lock or guard held.
func (e *Engine) clonePhase2(c *cloneRun, r *removal) *obligation {
	o := &obligation{
		b:       r.b,
		f:       r.f,
		kind:    r.kind,
		version: entity.JournalVersion(r.v.Bytes()),
	}
	var (
		asked, held, p2done bool
		hold                entity.OpenID
	)
	// decision: a clone's source open is keyed in its share's own shard, the
	// one Bind named; nothing the engine receives names a finer shard. A share
	// split into per-child shards needs Existence.Clone to return the hold's key.
	//
	// decision: the hold names the clone's version v, not asOf, as the store's
	// phase 1 records the source's open with v and CloneOpen matches on it,
	// while CloneSrc.AsOf says asOf. Pass asOf once the store records it, or
	// rename the field if v is kept.
	src := CloneSrc{Share: c.sb.share.ID, Shard: c.sb.share.Shard, File: c.src, Dst: c.dst,
		AsOf: entity.JournalVersion(r.v.Bytes())}
	release := func(ctx context.Context) error {
		ctx, cancel := e.bounded(ctx)
		defer cancel()
		return e.d.Holds.Release(ctx, hold)
	}
	o.run = func(ctx context.Context) answer {
		if !asked {
			hctx, cancel := e.bounded(ctx)
			id, err := e.d.Holds.Hold(hctx, src)
			cancel()
			var d *vfserr.Delay
			switch {
			case errors.As(err, &d) && d.Cause == vfserr.DelayFrozen:
				// decision: a shard not yet served is retried uncounted with no
				// ceiling, as serving it is open state's to raise, not a fault
				// of this removal. A shard never served keeps both
				// registrations, so writes to either extent keep answering
				// DelayClone, and raises no removal_stalled. Count it toward
				// the stall if a shard is seen staying unserved with nothing
				// of open state's own reporting it.
				return itemRetryUncounted
			case errors.Is(err, entity.ErrStale):
				// decision: a Hold refused for good, the source holding no
				// open of the clone's, holds nothing and phase 2 runs on, with
				// no Release after it; any other error is retried below. The
				// clone's registration on the source keeps a release of it
				// pending until the clone ends, so its bytes stay; opens of
				// the source are refused meanwhile. Hold it back instead if a
				// release is ever seen passing a source whose Hold failed.
				e.d.Logger.Error("a clone's hold on its source was refused: phase 2 runs without it",
					"src", c.src, "dst", c.dst, "err", err)
			case err != nil:
				e.d.Logger.Warn("a clone's hold on its source failed: retried", "src", c.src, "dst", c.dst, "err", err)
				return itemRetry
			default:
				hold, held = id, true
			}
			asked = true
		}
		if !p2done {
			if a := e.phase2(ctx, r); a != itemDone {
				return a
			}
			p2done = true
			// decision: the clone ends once its last batch set the removal
			// done, before the Release: its registrations drop, the
			// destination extent is served and the call answered, and a
			// failed Release is retried alone. Neither registration guards
			// anything past that batch: every ref of the destination is
			// written, the source extent is no longer read, and the clone's
			// open, which the Release closes, refuses a release of the source
			// until then, deferring it to the open's close: open state's rule,
			// which TestASourceUnlinkedBeforeTheHoldIsReleasedAfterTheClone
			// checks over the real table. Keep the registrations until the
			// Release instead if a source is seen released while the clone's
			// open is still held. The clone leaves both shares' gates only
			// after the Release, so an Unbind of the source's share returns
			// with the source released.
			e.settleClone(c, nil)
		}
		if held {
			if err := release(ctx); err != nil {
				e.d.Logger.Warn("a clone's release of its source failed: retried", "src", c.src, "dst", c.dst, "err", err)
				return itemRetry
			}
			held = false
		}
		c.leave()
		return itemDone
	}
	o.end = func() {
		// The lists ended, their context with them: the release runs under its
		// own, and only once the clone is done or its share was dropped. A clone
		// that Close stopped before its last batch takes no Release, so the
		// source's clone-kind open record stays and the next start's rebuild
		// holds the source from it, its phase 2 left to finish (RFC 8 §2.5
		// step 2).
		//
		// decision: a dropped destination share releases the hold mid-clone,
		// as the share's removal takes the clone's removal record with it,
		// leaving no start to rebuild it. The source's clone-kind open record
		// stays in the source share, and holds it again at a start before
		// then, until the share's removal deletes both. Keep the hold instead
		// if a dropped share is ever served again.
		if held && (p2done || c.db.gc.queue.isDropped(c.db)) {
			if err := release(context.Background()); err != nil {
				e.d.Logger.Warn(
					"a clone's release of its source at its end failed",
					"src", c.src,
					"dst", c.dst,
					"err", err,
				)
			}
		}
		if !p2done { // a clone done already settled, its Release alone left
			e.settleClone(c, errClosed)
		}
		c.leave()
	}

	return o
}

// finish ends r after its phase 1 committed: the guard released, the
// journal settled through it, and its phase 2 posted to its journal's queue.
func (e *Engine) finish(r *removal) {
	e.release(r, true)
	r.b.gc.queue.addRemoval(r)
}

// retryLater hands r's phase 1, which its call could not commit, to its
// file's list, whose runs retry it keeping the guard and the in-flight mark
// until it commits, until the file is found gone, or until a read-only
// journal is found to have undone it. outcome, when not nil,
// is told once how it ended: nil once it commits, or once a release finds its
// file gone.
//
// decision: a phase 1 the lists' end cuts short, as Close's stop of the work
// queue does, leaves its file as it is: every pending operation, the
// removal's own included, stays in the entry and the guard stays held, so no
// group commit after it, Close's last included, commits any of them, and the
// journal's unsettled marker leaves the removal to the next start's recovery
// (RFC 8 §2.5 step 2). A caller waiting on the guard waits to its own
// deadline. Withdraw it if the lists can ever end while the engine still
// serves the file.
func (e *Engine) retryLater(r *removal, op entity.RemoveOp, outcome func(error)) {
	tell := func(err error) {
		if outcome != nil {
			outcome(err)
		}
	}

	o := &obligation{
		b:       r.b,
		f:       r.f,
		kind:    r.kind,
		version: entity.JournalVersion(r.v.Bytes()),
		end: func() {
			r.giveBack() // the guard stays held, for no later removal to pass
			tell(errClosed)
		},
	}
	o.run = func(ctx context.Context) answer {
		ctx, cancel := e.bounded(ctx)
		defer cancel()

		err := e.tryPhase1(ctx, r, op)
		o.why = ""

		switch {
		case err == nil:
			tell(nil)
			return itemDone
		case errors.Is(err, entity.ErrFileHeld):
			tell(e.abort(r))
			return itemDone
		case undid(err):
			tell(e.undone(r, err))
			return itemDone
		case r.kind == entity.RemoveRelease && errors.Is(err, entity.ErrStale):
			// The guard lets no other release in, so an earlier try committed and
			// its answer was lost: what follows a commit is still owed.
			e.holdBelow(r)
			dones := e.committed(r)
			e.finish(r)
			runAll(dones)
			tell(nil)

			return itemDone
		case terminal(err):
			e.unstage(r, err)
			tell(e.storeErr(err))

			return itemDone
		case errors.Is(err, entity.ErrDelay):
			// The store refuses it for a clone not done into the file. One this
			// node runs is registered there, and no removal passes it.
			o.why = errCloneNotRebuilt.Error()
		}

		return itemRetry
	}

	r.b.gc.queue.addObligation(o)
}
