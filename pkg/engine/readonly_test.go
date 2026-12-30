package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// readOnlyOnStaged turns u's journal read-only for cause once a removal of
// f is staged, before its phase 1's sync, h the share's handle, the removal
// undone by the journal when undid.
func readOnlyOnStaged(u *unit, h *hookedHandle, f entity.FileID, cause error, undid bool) {
	h.guardedSync(&h.sync, f, func() {
		var undone []journal.FileID
		if undid {
			undone = append(undone, journal.NewFileID(f))
		}
		u.j.ReadOnly(cause, undone...)
	})
}

// removeCounter counts the store's Removes.
func removeCounter(n *atomic.Int32) func(*engine.Deps) {
	return onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, f entity.FileID, epoch uint64, op metadata.RemoveOp, p []metadata.PendingOp) error {
		n.Add(1)
		return next.Remove(ctx, s, f, epoch, op, p, nil)
	})
}

// A removal the journal undid when it turned read-only, between the
// removal's journal step and its phase 1, fails by the journal's cause: the
// store's Remove is never called, the removal's pending operation goes, a
// truncate leaves the committed size, and the guard is released.
func TestARemovalAReadOnlyJournalUndidFails(t *testing.T) {
	truncate := func(t *testing.T, u *unit, f entity.FileID) error {
		return u.e.Truncate(t.Context(), u.share.ID, f, 5)
	}
	for _, c := range []struct {
		name  string
		cause error
		check func(t *testing.T, u *unit, f entity.FileID) error
		want  error
	}{
		{"truncate, EROFS", fmt.Errorf("write segment: %w", syscall.EROFS), truncate, vfserr.ErrReadOnly},
		{"truncate, EIO", syscall.EIO, truncate, &vfserr.Delay{Cause: vfserr.DelayJournal}},
		{"release", syscall.EIO, func(t *testing.T, u *unit, f entity.FileID) error {
			retry, err := u.e.Delete(t.Context(), u.share.ID, f)
			if retry != nil {
				t.Error("the release is pending, want it failed")
			}
			return err
		}, vfserr.ErrUnavailable},
	} {
		t.Run(c.name, func(t *testing.T) {
			var removes atomic.Int32
			u, h := newHookedUnit(t, removeCounter(&removes))
			f := u.committedFile(t, "a", fill(10, 'a'))
			readOnlyOnStaged(u, h, f, c.cause, true)
			if err := c.check(t, u, f); !errors.Is(err, c.want) {
				t.Fatalf("removal: %v, want %v", err, c.want)
			}
			if n := removes.Load(); n != 0 {
				t.Errorf("the store's Remove ran %d times, want never", n)
			}
			if n := u.size(t, f); n != 10 {
				t.Errorf("size %d, want 10 kept", n)
			}
			if p := u.e.Pending(f); len(p) != 0 {
				t.Errorf("pending %+v, want the removal gone", p)
			}
			if u.e.GuardHeld(f) {
				t.Error("the guard is still held")
			}

			u.wantSlots(t, "the journal undid the removal", 0)
		})
	}
}

// A truncate whose record the journal synced before it turned read-only is
// past its journal step, so it does not fail (RFC 8 §8.1): it answers
// retry-later, its guard held for the queue's retry, and a read is served to
// the truncated size, with no loss.
func TestATruncateSyncedBeforeTheJournalTurnedReadOnlyIsRetried(t *testing.T) {
	for _, cause := range []error{syscall.EIO, fmt.Errorf("write segment: %w", syscall.EROFS)} {
		t.Run(cause.Error(), func(t *testing.T) {
			var removes atomic.Int32
			u, h := newHookedUnit(t, removeCounter(&removes))
			f := u.committedFile(t, "a", fill(10, 'a'))
			readOnlyOnStaged(u, h, f, cause, false)
			if err := u.e.Truncate(t.Context(), u.share.ID, f, 5); !errors.Is(err, &vfserr.Delay{Cause: vfserr.DelayJournal}) {
				t.Fatalf("Truncate: %v, want ErrDelay (DelayJournal)", err)
			}
			if !u.e.GuardHeld(f) {
				t.Error("the guard is released, want it held for the retry")
			}
			if n := removes.Load(); n != 0 {
				t.Errorf("the store's Remove ran %d times, want never", n)
			}
			p := make([]byte, 10)
			n, err := u.e.Read(t.Context(), u.share.ID, f, 0, p)
			if err != nil || n != 5 || string(p[:n]) != string(fill(5, 'a')) {
				t.Errorf("read [0, 10): %d bytes %q, %v; want the 5 kept, no error", n, p[:n], err)
			}
		})
	}
}

// A write to a read-only journal is ErrReadOnly when EROFS entered the state,
// and retry-later for any other cause.
func TestAWriteToAReadOnlyJournal(t *testing.T) {
	for _, c := range []struct {
		cause error
		want  func(error) bool
	}{
		{fmt.Errorf("write segment: %w", syscall.EROFS), func(err error) bool { return errors.Is(err, vfserr.ErrReadOnly) }},
		{syscall.EIO, func(err error) bool { return errors.Is(err, &vfserr.Delay{Cause: vfserr.DelayJournal}) }},
	} {
		t.Run(c.cause.Error(), func(t *testing.T) {
			u := newUnit(t)
			f := u.create(t, "a")
			u.j.ReadOnly(c.cause)
			if _, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(4, 'a'), engine.WriteOpts{Done: func() {}}); !c.want(err) {
				t.Errorf("Write: %v", err)
			}
		})
	}
}

// CommitExistence on a file with a write staged before the journal turned
// read-only answers at once, by the error that entered the state: ErrReadOnly
// for EROFS, retry-later naming the journal otherwise, never a wait the group
// commit, which syncs nothing, cannot end. A file with nothing pending
// answers nil.
func TestCommitExistenceOverAReadOnlyJournal(t *testing.T) {
	for _, c := range []struct {
		cause error
		want  error
	}{
		{fmt.Errorf("write segment: %w", syscall.EROFS), vfserr.ErrReadOnly},
		{syscall.EIO, &vfserr.Delay{Cause: vfserr.DelayJournal}},
	} {
		t.Run(c.cause.Error(), func(t *testing.T) {
			u := newUnit(t)
			f := u.create(t, "a")
			clean := u.create(t, "b")
			u.write(t, f, 0, fill(4, 'a'))
			u.j.ReadOnly(c.cause)
			// A wait for the group commit would end at this deadline with
			// DelayCommit, the answer this refuses.
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := u.e.CommitExistence(ctx, u.share.ID, f); !errors.Is(err, c.want) {
				t.Errorf("CommitExistence: %v, want %v", err, c.want)
			}
			if err := u.e.CommitExistence(t.Context(), u.share.ID, clean); err != nil {
				t.Errorf("CommitExistence of a file with nothing pending: %v, want nil", err)
			}
		})
		// The journal turns read-only while the call waits: the batch it
		// drove fails its sync, and the call answers then, not at its
		// deadline.
		t.Run(c.cause.Error()+" while waiting", func(t *testing.T) {
			hook := &armed{}
			u := newUnitWith(t, unitConfig{wrap: func(h engine.Handle) engine.Handle { return afterSync{h, hook} }})
			f := u.create(t, "a")
			u.write(t, f, 0, fill(4, 'a'))
			hook.set(func() { u.j.ReadOnly(c.cause) })
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := u.e.CommitExistence(ctx, u.share.ID, f); !errors.Is(err, c.want) {
				t.Errorf("CommitExistence: %v, want %v", err, c.want)
			}
		})
	}
}

// The group commit commits nothing over a read-only journal, though the
// journal's Sync, with nothing left unsynced, answers nil: the write falling
// due stays pending, back on the due set, and the committed size is
// unchanged.
func TestTheGroupCommitCommitsNothingOverAReadOnlyJournal(t *testing.T) {
	u := newUnit(t)
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	f := u.create(t, "a")
	u.write(t, f, 0, fill(4, 'a'))
	u.j.ReadOnly(syscall.EIO)
	taken := make(chan struct{})
	var once sync.Once
	u.e.OnTake(func() { once.Do(func() { close(taken) }) })
	eventually(t, "the group commit's timer is set", func() bool {
		return u.e.GroupCommitWaits(u.rec)
	})
	u.clock.Advance(time.Second)
	<-taken
	eventually(t, "the batch settles f", func() bool { return u.e.Due(u.rec, f) || !u.e.HasEntry(f) })
	if n := u.size(t, f); n != 0 {
		t.Errorf("size %d, want 0: the write committed", n)
	}
	if len(u.e.Pending(f)) != 1 {
		t.Errorf("pending %+v, want the write", u.e.Pending(f))
	}
}

// readOnlyCause is the cause of u's journal_read_only, and whether it is
// raised.
func readOnlyCause(u *unit) (error, bool) {
	for _, js := range u.e.Stats().Journals {
		for _, c := range js.Conditions {
			if c.Name == "journal_read_only" && c.Subject.Scope == engine.ScopeJournal {
				return c.Cause, true
			}
		}
	}
	return nil, false
}

// A read-only journal raises journal_read_only naming its device and the
// error that entered the state, and a writable one raises none.
func TestAReadOnlyJournalRaisesItsCondition(t *testing.T) {
	u := newUnit(t)
	if _, ok := readOnlyCause(u); ok {
		t.Fatal("journal_read_only raised on a writable journal")
	}
	u.j.ReadOnly(syscall.EIO)
	if cause, ok := readOnlyCause(u); !ok || !errors.Is(cause, syscall.EIO) {
		t.Errorf("journal_read_only %v, %v; want it naming EIO", cause, ok)
	}
}

// journal_read_only names the check the journal's probe found failing,
// which keeps it read-only, over the error that entered the state.
func TestAReadOnlyJournalNamesItsFailedCheck(t *testing.T) {
	u := newUnit(t)
	check := errors.New("probe: write test block")
	u.j.ReadOnly(syscall.EIO)
	u.j.FailCheck(check)
	if cause, ok := readOnlyCause(u); !ok || !errors.Is(cause, check) {
		t.Errorf("journal_read_only %v, %v; want it naming the failed check", cause, ok)
	}
}

// A stable Commit over a journal turned read-only by EROFS is ErrReadOnly:
// the sync's refusal carries the journal's cause.
func TestAStableCommitOverAReadOnlyJournalAnswersItsCause(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, fill(4, 'a'))
	u.j.ReadOnly(fmt.Errorf("write segment: %w", syscall.EROFS))
	if _, _, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 4); !errors.Is(err, vfserr.ErrReadOnly) {
		t.Errorf("Commit: %v, want ErrReadOnly", err)
	}
}

// afterSync is a handle whose Sync runs its hook, once a test arms it,
// after the journal's Sync answered.
type afterSync struct {
	engine.Handle
	hook *armed
}

func (h afterSync) Sync(ctx context.Context, ids ...journal.FileID) ([]entity.SyncMark, error) {
	marks, err := h.Handle.Sync(ctx, ids...)
	h.hook.run()
	return marks, err
}

// The journal's state is read after its Sync: a journal turned read-only
// while the group commit's Sync ran commits nothing.
func TestTheGroupCommitReadsTheStateAfterTheSync(t *testing.T) {
	hook := &armed{}
	u := newUnitWith(t, unitConfig{wrap: func(h engine.Handle) engine.Handle { return afterSync{h, hook} }})
	f := u.create(t, "a")
	u.write(t, f, 0, fill(4, 'a'))
	hook.set(func() { u.j.ReadOnly(syscall.EIO) })
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_ = u.e.CommitExistence(ctx, u.share.ID, f)
	if n := u.size(t, f); n != 0 {
		t.Errorf("size %d, want 0: the write committed", n)
	}
}

// A release retried from the queue that the journal then undid, turning
// read-only, fails: its channel yields ErrUnavailable and the guard is
// released.
func TestARetriedReleaseAReadOnlyJournalUndidFails(t *testing.T) {
	var u *unit
	var f entity.FileID
	var first atomic.Bool
	u = newUnit(t, onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, id entity.FileID, epoch uint64, op metadata.RemoveOp, p []metadata.PendingOp) error {
		if first.CompareAndSwap(false, true) {
			u.j.ReadOnly(syscall.EIO, journal.NewFileID(f))
			return metadata.ErrConflict
		}
		return next.Remove(ctx, s, id, epoch, op, p, nil)
	}))
	f = u.unlinked(t, enginetest.NewReservations(t))
	ch, err := u.e.Delete(t.Context(), u.share.ID, f)
	if ch == nil || err != nil {
		t.Fatalf("Delete: %v, %v; want a channel and nil", ch, err)
	}
	var got error
	u.until(t, "the channel yields", func() bool {
		select {
		case got = <-ch:
			return true
		default:
			return false
		}
	})
	if !errors.Is(got, vfserr.ErrUnavailable) {
		t.Errorf("the channel yields %v, want ErrUnavailable", got)
	}
	if u.e.GuardHeld(f) {
		t.Error("the guard is still held")
	}
}

// A journal turning read-only is logged at Error once, however many writes
// it then refuses.
func TestAReadOnlyJournalIsLoggedOnce(t *testing.T) {
	var errs atomic.Int64
	u := newUnit(t, func(d *engine.Deps) { d.Logger = slog.New(countHandler{errors: &errs}) })
	f := u.create(t, "a")
	u.j.ReadOnly(syscall.EIO)
	for range 100 {
		if _, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(4, 'a'), engine.WriteOpts{Done: func() {}}); err == nil {
			t.Fatal("a write to a read-only journal succeeded")
		}
	}
	if n := errs.Load(); n != 1 {
		t.Errorf("%d records at Error, want 1", n)
	}
}

// A clone past its journal step whose copies the read-only journal refuses
// is retried without logging at Error each retry: the transition is logged
// once. Each attempt logs its refusal at Debug after any Error it logs, so
// the test waits for several attempts' Debug records before counting.
func TestACloneRetriedOverAReadOnlyJournalLogsOnce(t *testing.T) {
	logs := newLogRecorder()
	u, h := clonedHookedUnit(t, func(d *engine.Deps) { d.Logger = slog.New(logs) })
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	h.cloneTarget.set(func() { u.j.ReadOnly(syscall.EIO) }) // after the clone's journal step
	_ = u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	count := func() (errs, retries int) {
		for _, r := range logs.records() {
			if r.Level == slog.LevelError {
				errs++
			}
			if strings.Contains(r.Message, "refused by the read-only journal: retried") {
				retries++
			}
		}
		return errs, retries
	}
	const attempts = 5
	u.until(t, fmt.Sprintf("%d attempts of the clone's copies", attempts), func() bool {
		_, n := count()
		return n >= attempts
	})
	if n, _ := count(); n != 1 {
		t.Errorf("%d records at Error over %d attempts, want 1", n, attempts)
	}
}

// A refused sync reads "engine:" once.
func TestARefusedSyncNamesTheEngineOnce(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, fill(4, 'a'))
	u.j.ReadOnly(fmt.Errorf("write segment: %w", syscall.EROFS))
	_, _, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 4)
	if err == nil || strings.Count(err.Error(), "engine:") != 1 {
		t.Errorf("Commit: %v, want one engine: prefix", err)
	}
}
