package engine

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// refusal is a capacity refusal as the journal named it: the limit that
// refused, or a full device, which is no limit.
type refusal struct {
	limit  journal.Limit
	device bool
	stale  int64 // the share's figure above the set's, a diagnostic the table ignores
}

// row is what the refusal table answers for one refusal.
type row struct {
	wait    bool              // wait for the version limit's raise before answering
	delay   vfserr.DelayCause // the cause of the retry-later answer
	noSpace bool              // answer ErrNoSpace at once
	why     string            // what the no-space answer names; the full device when empty
}

// capacityRefusal reports whether err is a capacity refusal and which. A
// read-only journal is not one, whatever it wraps: RFC 8 §11.2 answers it by
// the error that entered the state, apart from the table below.
func capacityRefusal(err error) (refusal, bool) {
	var noSpace *journal.NoSpaceError

	switch {
	case errors.Is(err, journal.ErrJournalReadOnly):
		return refusal{}, false
	case errors.As(err, &noSpace):
		return refusal{limit: noSpace.Limit, stale: noSpace.Stale}, true
	case errors.Is(err, syscall.ENOSPC):
		return refusal{device: true}, true
	}

	return refusal{}, false
}

// refusalTable is the one table that decides every capacity refusal, by what
// refused it (RFC 8 §10.2).
//
// decision: the first two rows of RFC 8 §10.2 split on one criterion, whether
// the system clears the cause by itself. A limit the journal drains by itself
// answers retry-later, so the client waits; a full device is cleared only by
// an operator, so waiting on it would hold every writer's call open for as
// long as no one acts, and it answers no space at once. Overturned if a store
// gains a signal that an operator is acting.
var refusalTable = map[journal.Limit]row{
	journal.LimitShare:    {delay: vfserr.DelayCapacity},
	journal.LimitJournal:  {delay: vfserr.DelayCapacity},
	journal.LimitIndex:    {delay: vfserr.DelayCapacity},
	journal.LimitHeadroom: {delay: vfserr.DelayCapacity},
	journal.LimitVersion:  {wait: true, delay: vfserr.DelayCommit},
	journal.LimitSpare:    {delay: vfserr.DelayCapacity},
}

// deviceRow is the row of a full device.
var deviceRow = row{noSpace: true}

// rowOf is the table's row for r, and false when it has none.
func rowOf(r refusal) (row, bool) {
	if r.device {
		return deviceRow, true
	}

	got, ok := refusalTable[r.limit]

	return got, ok
}

// refusalLogEvery is how often a share's refused writes are logged at Warn: a
// line that names something noisy is rate-limited to once a minute per
// subject, with the count suppressed (RFC 25 §5.2).
const refusalLogEvery = time.Minute

// refusalLimiter decides, for one share, when a refused write is logged: the
// first, then one a minute later with the count of those in between. It holds
// no lock and starts no goroutine; it reads the engine's clock where it is
// asked.
type refusalLimiter struct {
	last       atomic.Int64 // the Elapsed of the last line, plus one; zero before any
	suppressed atomic.Int64
}

// take reports whether a refusal at engine time now is logged, and how many
// were suppressed since the last line.
func (l *refusalLimiter) take(now time.Duration) (bool, int64) {
	for {
		last := l.last.Load()

		if last != 0 && now-time.Duration(last-1) < refusalLogEvery {
			l.suppressed.Add(1)

			return false, 0
		}

		if l.last.CompareAndSwap(last, int64(now)+1) {
			return true, l.suppressed.Swap(0)
		}
	}
}

// due reports whether take would log a line at now, counting nothing.
func (l *refusalLimiter) due(now time.Duration) bool {
	last := l.last.Load()

	return last == 0 || now-time.Duration(last-1) >= refusalLogEvery
}

// unknownRow is the answer to a limit the table has no row for: retry-later
// for capacity, never an I/O error and never a false disk full.
var unknownRow = row{delay: vfserr.DelayCapacity}

// answer is the error a client gets for a refusal with this row.
func (r row) answer() error {
	if r.noSpace {
		why := r.why
		if why == "" {
			why = "the journal's device is full"
		}

		return fmt.Errorf("engine: %s: %w", why, vfserr.ErrNoSpace)
	}

	return &vfserr.Delay{Cause: r.delay}
}

// tableAnswer is err as the table answers it when err is a capacity refusal,
// without counting or logging it: for a call that answers no client.
//
// decision: a refusal answered here cancels no read-ahead, as answeringRefusals'
// cancelFor does: the calls that come here (a removal run's clone reserve,
// a clone's staging, Forget at Drop) answer no client and retry, and a fill
// that meets the same limit is refused by the journal, so the cost is a
// prefetch's remote bytes wasted, never a write refused or data lost.
// Withdrawn if background refusals are measured wasting remote egress on
// prefetches.
func tableAnswer(err error) (error, bool) {
	r, ok := capacityRefusal(err)
	if !ok {
		return nil, false
	}

	rw, known := rowOf(r)
	if !known {
		rw = unknownRow
	}

	return rw.answer(), true
}

// answered is err as the table answers it when err is a capacity refusal of
// b's journal, which it counts and logs, and false for any other error.
func (e *Engine) answered(b *binding, err error) (error, bool) {
	r, ok := capacityRefusal(err)
	if !ok {
		return nil, false
	}

	rw, known := rowOf(r)
	if !known {
		rw = unknownRow

		if _, seen := e.unknownLimits.LoadOrStore(r.limit, struct{}{}); !seen {
			e.d.Logger.Error("journal refused by an unknown limit", "limit", r.limit.String())
		}
	}

	return e.answeredAs(b, err, r, rw), true
}

// answeredAs is the answer of row rw to the refusal err of b's journal, which
// it counts and logs, and for which it raises journal_full when the refusal is
// the journal's own.
func (e *Engine) answeredAs(b *binding, err error, r refusal, rw row) error {
	e.refusals.Add(1)

	answer := rw.answer()

	if logged, suppressed := b.refusals.take(e.d.Clock.Elapsed()); logged {
		e.d.Logger.Warn("write refused",
			"share", b.share.ID.String(),
			"limit", r.String(),
			"stale", r.stale,
			"answer", answer.Error(),
			"suppressed", suppressed,
		)
	}

	e.raiseFull(b, r, err)

	return answer
}

// String names the refusal for a log line: its limit, or the device.
func (r refusal) String() string {
	if r.device {
		return "device"
	}

	return r.limit.String()
}

// answeredRefusal reports whether err is an answer the engine already gave
// for a refusal: the table's, or an unavailable journal that the refusal path
// found closed and logged. Mapping it again would log it a second time.
func answeredRefusal(err error) bool {
	return errors.Is(err, vfserr.ErrDelay) ||
		errors.Is(err, vfserr.ErrNoSpace) ||
		errors.Is(err, vfserr.ErrUnavailable)
}

// answeringRefusals runs call, a journal call of binding b's, and answers a
// capacity refusal it returns as the table rules; any other error is returned
// as it is. A call that wait allows, refused by the version limit, waits for
// the raise of the limit and runs again each time the raise changes it, until
// the caller's context ends, which answers retry-later with the refusal's own
// cause and never the context's error (RFC 8 §10.2). It does not wait when the
// journal refused its limit, since no raise will come, nor when the context's
// deadline has already passed on the engine's clock.
func answeringRefusals[T any](
	ctx context.Context,
	e *Engine,
	b *binding,
	wait bool,
	call func() (T, error),
) (T, error) {
	var at step

	for {
		changed := b.vl.watch()

		got, err := call()
		if err == nil {
			return got, nil
		}

		r, ok := capacityRefusal(err)
		if !ok {
			return got, err
		}

		e.spec.cancelFor(b, r)

		if wait && e.mayWait(ctx, b, r, changed) && e.awaitRaise(ctx, changed, b.gate.shutdown()) {
			if ctx.Err() != nil {
				answer, _ := e.answered(b, err)

				return got, answer
			}

			continue
		}

		if relieves(r) {
			if answer, again := e.relieved(ctx, b, err, r, &at); !again {
				return got, answer
			}

			continue
		}

		answer, _ := e.answered(b, err)

		return got, answer
	}
}

// closed reports whether c is closed.
func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// awaitRaise waits until the raise changes the limit or the journal refuses
// one, which is when changed closes, and reports true; or until ctx ends or
// the share's gate is shut, which is when down closes, and reports false. A
// change that already happened does not wait. A hook tells a test when a call
// is about to block.
func (e *Engine) awaitRaise(ctx context.Context, changed, down <-chan struct{}) bool {
	select {
	case <-changed:
	default:
		if h := e.seams.refused.Load(); h != nil {
			(*h)()
		}

		select {
		case <-changed:
		case <-down:
			return false
		case <-ctx.Done():
			return false
		}
	}

	return true
}

// mayWait reports whether a call refused with r waits for the raise: the table
// says its row waits, a raise is in flight for the journal or has changed the
// limit since the call took changed, no raise is known to be refused, the
// share's gate is not shut, and its context has not ended nor passed its
// deadline by the engine's clock.
//
// decision: a raise is in flight when its state is not raiseIdle, running or
// running with a wake pending, so a goroutine is raising or will raise again.
// The wake channel was taken before the journal call and the state is read
// after the refusal. A commit and a refusal by the journal wake the channel
// when they happen, and every exit of the raise wakes it once the state is
// idle, a cancellation by the engine's close included. A failed attempt wakes
// none: a woken call is refused again, finds the raise still running and
// waits again. A raise that ends between the call and the read has closed the
// channel, so the call runs again; with none in flight and the channel open
// the call answers retry-later at once. A wake with nothing changed is
// harmless: the call retries and, with no raise in flight, answers
// retry-later. A call inside a gate that Unbind shut does not wait: the
// raise may never commit while the store fails, and the shut gate would never
// drain, so Close behind the Unbind would end stuck; the shut wakes the
// waiting calls, which answer retry-later. Overturned if a version refusal
// must wait with no raise triggered, or must outlast an Unbind.
func (e *Engine) mayWait(
	ctx context.Context,
	b *binding,
	r refusal,
	changed <-chan struct{},
) bool {
	if row, known := rowOf(r); !known || !row.wait || b.vl.refused.Load() {
		return false
	}

	if b.gate.isShut() {
		return false
	}

	if b.vl.state.Load() == raiseIdle && !closed(changed) {
		return false
	}

	if ctx.Err() != nil {
		return false
	}

	deadline, ok := ctx.Deadline()

	return !ok || e.d.Clock.Now().Before(deadline)
}

// refusing is answeringRefusals for a call whose other errors are the
// journal's own: they are mapped as journalErr maps them, so the caller returns
// the error as it is.
func refusing[T any](
	ctx context.Context,
	e *Engine,
	b *binding,
	wait bool,
	call func() (T, error),
) (T, error) {
	got, err := answeringRefusals(ctx, e, b, wait, call)
	if err != nil && !answeredRefusal(err) {
		err = e.journalErr(b.dev, err)
	}

	return got, err
}

// relieved runs the next step of the repack path for a refusal err by r, which
// the caller retries when again is true, and otherwise answers: by what is left
// to free once the last step ran (RFC 8 §10.2), retry-later of the same cause
// at once when the caller's deadline has passed or its context ended, never no
// space (RFC 0 §10.3), and an unavailable journal when it is closed. A pass is
// counted on its journal from its first step to its answer.
func (e *Engine) relieved(
	ctx context.Context,
	b *binding,
	err error,
	r refusal,
	at *step,
) (answer error, again bool) {
	if e.expired(ctx) {
		return e.answeredAs(b, err, r, row{delay: vfserr.DelayCapacity}), false
	}

	if *at == stepLast {
		others := b.gc.cap.passes.Load() > 0
		answer := settled(r, e.left(b, r), others)

		// A reservation still in flight can hand the caller room without a
		// free — its write lands, or it rolls back — so a share holding one
		// never settles as no space: the refusal stays a delay until the
		// reservation's own outcome does something (RFC 8 section 10.2,
		// the table's first row). The postponement lasts one reservation's
		// lifetime at most: the engine's only reservation is a clone's
		// copy-plus-sync attempt, retaken per retry, so the window ends and
		// the no-space answer is never put off for ever.
		if answer.noSpace && r.limit == journal.LimitShare &&
			b.j.Stats().Shares[b.share.Tag].ReservedBytes > 0 {
			answer = row{delay: vfserr.DelayCapacity}
		}

		return e.answeredAs(b, err, r, answer), false
	}

	// The last step syncs, then repacks; the retry's own refusal reads what
	// is left. A share's own limit runs it as the share's pass, which the
	// refusal joins before its sync begins, or else waits for the next one,
	// for at most a tenth of the time left to its deadline.
	var serr error
	if r.limit == journal.LimitShare {
		p := e.passFor(b)
		if !e.awaitPass(ctx, b, p) {
			return e.answeredAs(b, err, r, row{delay: vfserr.DelayCapacity}), false
		}

		serr, *at = p.err, stepLast
	} else {
		serr = e.relieve(ctx, b, r, at)
	}

	if serr != nil {
		if errors.Is(serr, journal.ErrClosed) {
			return e.journalErr(b.dev, serr), false
		}

		return e.answeredAs(b, err, r, row{delay: vfserr.DelayCapacity}), false
	}

	// A context that ended during the step must not reach the retry, which
	// would answer its error and not the refusal's retry-later (RFC 8 §10.2).
	if ctx.Err() != nil {
		return e.answeredAs(b, err, r, row{delay: vfserr.DelayCapacity}), false
	}

	return nil, true
}
