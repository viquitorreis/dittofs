package engine_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// clonedUnit is a cloneUnit whose clones hold their sources in the real
// open-state table, behind a faultHolds that opts may set.
func clonedUnit(t *testing.T, opts ...func(*engine.Deps)) *unit {
	t.Helper()
	return clonedUnitWith(t, unitConfig{deps: opts})
}

// clonedUnitWith is clonedUnit as c asks. A faultHolds a dep sets with no
// next answers through the unit's open-state table.
func clonedUnitWith(t *testing.T, c unitConfig) *unit {
	t.Helper()
	c.openState = true
	var table engine.CloneHold
	c.deps = append([]func(*engine.Deps){func(d *engine.Deps) { table, d.Holds = d.Holds, &faultHolds{} }}, c.deps...)
	c.deps = append(c.deps, func(d *engine.Deps) {
		if h, ok := d.Holds.(*faultHolds); ok && h.next == nil {
			h.next = table
		}
	})
	return cloneUnitWith(t, c)
}

// committedFile creates a file holding p at 0, its existence committed.
func (u *unit) committedFile(t *testing.T, name string, p []byte) entity.FileID {
	t.Helper()
	f := u.create(t, name)
	u.write(t, f, 0, p)
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	return f
}

func (u *unit) read(t *testing.T, f entity.FileID, off int64, n int) []byte {
	t.Helper()
	p := make([]byte, n)
	if _, err := u.e.Read(t.Context(), u.share.ID, f, off, p); err != nil {
		t.Fatalf("read [%d, %d): %v", off, off+int64(n), err)
	}
	return p
}

// clone runs a clone of x and fails the test on its error.
func (u *unit) clone(t *testing.T, src, dst entity.FileID, x vfserr.Extent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := u.e.Clone(ctx, u.share.ID, src, u.share.ID, dst, x); err != nil {
		t.Fatalf("Clone: %v", err)
	}
}

// startClone runs a clone of x from src onto dst on a goroutine of its own,
// under ctx, and answers the channel of its answer.
func (u *unit) startClone(ctx context.Context, src, dst entity.FileID, x vfserr.Extent) <-chan error {
	errc := make(chan error, 1)
	go func() { errc <- u.e.Clone(ctx, u.share.ID, src, u.share.ID, dst, x) }()
	return errc
}

// answered waits for errc's answer, advancing the clock as until does.
func (u *unit) answered(t *testing.T, what string, errc <-chan error) (err error) {
	t.Helper()
	u.until(t, what, func() bool {
		select {
		case err = <-errc:
			return true
		default:
			return false
		}
	})
	return err
}

// cloneFn answers a clone's phase 1 in place of the store, next.
type cloneFn func(ctx context.Context, next engine.Existence, op metadata.CloneOp, pending []metadata.PendingOp) error

// cloneHook is the store with its clones' phase 1 answered by f.
type cloneHook struct {
	engine.Existence
	f cloneFn
}

func (x cloneHook) Clone(ctx context.Context, op metadata.CloneOp, pending []metadata.PendingOp) error {
	return x.f(ctx, x.Existence, op, pending)
}

// onClone has f answer the unit's clones' phase 1.
func onClone(f cloneFn) func(*engine.Deps) {
	return func(d *engine.Deps) { d.Existence = cloneHook{d.Existence, f} }
}

// clonedHookedUnit is clonedUnit with its share's handle a hookedHandle.
func clonedHookedUnit(t *testing.T, deps ...func(*engine.Deps)) (*unit, *hookedHandle) {
	t.Helper()
	c, h := hooked(unitConfig{deps: deps})
	u := clonedUnitWith(t, c)
	h.e = u.e
	return u, h
}

// cloneMarkers is every clone target marker the journal holds for f,
// settled or not.
func (u *unit) cloneMarkers(f entity.FileID) []journal.Change {
	return slices.DeleteFunc(u.j.Markers(journal.NewFileID(f)), func(c journal.Change) bool {
		return c.Kind != journal.ChangeCloneTarget
	})
}

// heldIn is the versions of the pieces handle h holds of file f inside
// [off, off+n), in version order: a clone's copies, when [off, off+n) is its
// destination extent.
func heldIn(t *testing.T, h engine.Handle, f entity.FileID, off, n int64) []journal.Version {
	t.Helper()
	var vs []journal.Version
	for c, err := range h.Since(t.Context(), journal.NewFileID(f), journal.Version{}) {
		if err != nil {
			t.Fatal(err)
		}
		if c.Kind == journal.ChangeWrite && c.Extent.Off >= off && c.Extent.Off+c.Extent.Len <= off+n {
			vs = append(vs, c.Version)
		}
	}
	return vs
}

// heldBeforePhase1 starts a clone of x and returns once it is held between
// its copies' sync and its phase 1, h the share's handle, with the function
// that lets it go on and the channel of its answer.
func (u *unit) heldBeforePhase1(t *testing.T, h *hookedHandle, src, dst entity.FileID, x vfserr.Extent) (release func(), answer <-chan error) {
	t.Helper()
	held, hold := make(chan struct{}), make(chan struct{})
	h.guardedSync(&h.synced, dst, func() {
		close(held)
		<-hold
	})
	errc := u.startClone(context.Background(), src, dst, x)
	select {
	case <-held:
	case err := <-errc:
		t.Fatalf("the clone answered %v before its phase 1", err)
	}
	var released sync.Once
	t.Cleanup(func() { released.Do(func() { close(hold) }) })
	return func() { released.Do(func() { close(hold) }) }, errc
}

// A reservation the journal refuses for a journal-wide limit fails the clone
// with the mapped error before its journal step: both registrations are gone,
// the destination reads its prior content, and the journal saw no
// CloneTarget. A share's own limit is not a row: its pass relieves the
// refusal, and the fake refuses one Reserve only, so the retried clone is
// served.
func TestARefusedReservationChangesNothing(t *testing.T) {
	u := clonedUnit(t)
	src := u.committedFile(t, "src", fill(2*mib, 's'))
	dst := u.committedFile(t, "dst", fill(2*mib, 'd'))
	u.j.RefuseReserve(&journal.NoSpaceError{Limit: journal.LimitJournal, Missing: 1, Unit: journal.UnitBytes})
	err := u.e.Clone(t.Context(), u.share.ID, src, u.share.ID, dst, vfserr.Extent{Len: 2 * mib})
	if !isDelay(err, vfserr.DelayCapacity) {
		t.Fatalf("a refused reservation: %v, want DelayCapacity", err)
	}
	if m := u.cloneMarkers(dst); len(m) != 0 {
		t.Errorf("the journal holds clone markers %+v after a refused reservation, want none", m)
	}
	for _, f := range []entity.FileID{src, dst} {
		if s, d := u.e.Registrations(f); s+d != 0 {
			t.Errorf("registrations left on %v: %d source, %d destination", f, s, d)
		}
	}
	if _, err := u.e.Write(t.Context(), u.share.ID, src, 0, []byte("x"), engine.WriteOpts{Done: func() {}}); err != nil {
		t.Errorf("a write into the source extent after the refusal: %v, want served", err)
	}
	if got := u.read(t, dst, 0, 2*mib); !bytes.Equal(got, fill(2*mib, 'd')) {
		t.Error("the destination lost its prior content to a refused clone")
	}

	u.wantSlots(t, "the clone was refused", 0)
}

// A source extent past the source's end is refused ErrInvalid before the
// journal step: no CloneTarget, the destination unchanged.
func TestACloneOfASourcePastItsEndIsRefused(t *testing.T) {
	u := clonedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.committedFile(t, "dst", fill(2*mib, 'd'))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err := u.e.Clone(ctx, u.share.ID, src, u.share.ID, dst, vfserr.Extent{Len: 2 * mib})
	if !errors.Is(err, vfserr.ErrInvalid) {
		t.Fatalf("a clone past the source's end: %v, want ErrInvalid", err)
	}
	if m := u.cloneMarkers(dst); len(m) != 0 {
		t.Errorf("the journal holds clone markers %+v, want none", m)
	}
	if got := u.read(t, dst, 0, 2*mib); !bytes.Equal(got, fill(2*mib, 'd')) {
		t.Error("the destination lost its prior content to a refused clone")
	}
}

// The reservation is sized from the source's held runs at asOf, and every
// copy goes through it above the clone's version: three held runs and two
// holes reserve the runs' record bytes. Phase 1 commits the copies
// through Copied: the destination's applied is at or above the newest copy,
// and the copied runs read the source.
func TestACloneReservesItsCopiesAndWritesThemAboveItsVersion(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.create(t, "src")
	u.write(t, src, 0, fill(mib, 'a'))
	u.write(t, src, 2*mib, fill(mib, 'b'))
	u.write(t, src, 4*mib, fill(mib/2, 'c'))
	dst := u.create(t, "dst")
	var reserved atomic.Int64 // the journal's reserved bytes at the clone's journal step
	h.cloneTarget.set(func() { reserved.Store(u.j.Stats().ReservedBytes) })
	u.clone(t, src, dst, vfserr.Extent{Len: 4*mib + mib/2})

	if n, want := reserved.Load(), 2*u.j.WriteCharge(mib)+u.j.WriteCharge(mib/2); n != want {
		t.Errorf("reserved %d bytes at the journal step, want %d", n, want)
	}
	if n := u.j.Stats().ReservedBytes; n != 0 {
		t.Errorf("%d bytes still reserved after the clone, want none", n)
	}
	ct := u.cloneMarkers(dst)
	if len(ct) != 1 {
		t.Fatalf("the journal holds clone markers %+v, want one", ct)
	}
	copies := heldIn(t, u.h, dst, 0, 4*mib+mib/2)
	if len(copies) != 3 {
		t.Fatalf("the destination holds %d copies, want 3", len(copies))
	}
	newest := copies[0]
	for _, v := range copies {
		if v.Compare(ct[0].Version) <= 0 {
			t.Errorf("a copy at %v, at or below the clone's %v", v, ct[0].Version)
		}
		if newest.Compare(v) < 0 {
			newest = v
		}
	}
	applied, err := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, dst)
	if err != nil {
		t.Fatal(err)
	}
	if applied.Less(entity.JournalVersion(newest.Bytes())) {
		t.Errorf("the destination's applied %v is below the newest copy %v", applied, newest)
	}
	if got := u.read(t, dst, 2*mib, mib); !bytes.Equal(got, fill(mib, 'b')) {
		t.Error("a copied run of the destination does not read the source")
	}
	if len(u.e.Pending(dst)) != 0 {
		t.Errorf("the destination's entry kept %+v after phase 1, want nothing", u.e.Pending(dst))
	}
	for c, err := range u.h.Since(t.Context(), journal.NewFileID(dst), journal.Version{}) {
		if err != nil {
			t.Fatal(err)
		}
		if c.Kind == journal.ChangeCloneTarget {
			t.Errorf("the clone's journal marker at %v is still unsettled after phase 1", c.Version)
		}
	}
}

// While the clone is held in its phase 1's store call, the destination's
// guard keeps its operations out of every batch: a batch that commits
// another file, the destination due beside it, commits none of the
// destination's, the write below the clone included, and settles nothing of
// it; the clone then commits. The hold is outside the journal, so a batch
// that took the file would find nothing to wait on.
func TestTheGuardKeepsACloneOutOfEveryBatch(t *testing.T) {
	entered, hold := make(chan struct{}), make(chan struct{})
	var once sync.Once
	u := clonedUnit(t, onClone(func(ctx context.Context, next engine.Existence, op metadata.CloneOp, pending []metadata.PendingOp) error {
		once.Do(func() { close(entered); <-hold })
		return next.Clone(ctx, op, pending)
	}))
	var released sync.Once
	release := func() { released.Do(func() { close(hold) }) }
	t.Cleanup(release)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'w')) // below the clone, outside its extent
	other := u.create(t, "other")
	u.write(t, other, 0, fill(10, 'o'))
	answer := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	select {
	case <-entered:
	case err := <-answer:
		t.Fatalf("the clone answered %v before its phase 1", err)
	}
	settings := enginetest.Settings
	settings.ExistenceAge = time.Nanosecond
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	u.clock.Advance(time.Second) // the destination is due
	if err := u.e.CommitExistence(t.Context(), u.share.ID, other); err != nil {
		t.Fatalf("another file's commit while the clone holds the destination: %v", err)
	}
	if applied, _ := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, other); applied.IsZero() {
		t.Fatal("the other file's batch committed nothing")
	}
	if applied, _ := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, dst); !applied.IsZero() {
		t.Errorf("a batch committed the destination's write at %v while the clone held its guard", applied)
	}
	if s := u.j.Settled(journal.NewFileID(dst)); s != (journal.Version{}) {
		t.Errorf("the destination settled at %v while the clone is held in its phase 1", s)
	}
	release()
	if err := <-answer; err != nil {
		t.Fatalf("the clone: %v", err)
	}
	if got := u.read(t, dst, 4*mib, 10); !bytes.Equal(got, fill(10, 'w')) {
		t.Error("the destination's earlier write did not survive the clone")
	}
}

// Phase 1 passes each pending write of the destination with the runs
// where it overlaps an earlier one, as a batch does: a write outside the
// extent and an overwrite of part of it, both pending below the clone, leave
// an overwrite record over the overlapped run once phase 1 commits, whose
// edges cut the destination's committed runs.
func TestAClonesPhase1PassesTheRunsEachWriteSupersedes(t *testing.T) {
	u := clonedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'a'))
	u.write(t, dst, 4*mib+2, fill(4, 'b')) // supersedes [2, 6) of the first
	u.clone(t, src, dst, vfserr.Extent{Len: mib})
	var runs []entity.Extent
	for sp, err := range u.fs.Store.Content().Covering(t.Context(), u.share.ID, dst, 4*mib, 10) {
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, sp.Extent)
	}
	want := []entity.Extent{entity.ExtentOf(4*mib, 4*mib+2), entity.ExtentOf(4*mib+2, 4*mib+6), entity.ExtentOf(4*mib+6, 4*mib+10)}
	if !slices.Equal(runs, want) {
		t.Errorf("the destination's committed runs over the writes: %v, want them cut by an overwrite record at %v", runs, want[1])
	}
}

// The clone's journal step raises the destination's overlay to the extent's
// end. A write to the destination outside the extent, staged after the
// journal step and before phase 1, growing the file past a hole, reads back after
// the clone, and the store records its size and the hole: phase 1 applies
// it after the clone, so no later commit skips it.
func TestAWriteOutsideTheExtentDuringACloneSurvives(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(2*mib, 's'))
	if err := u.e.Deallocate(t.Context(), u.share.ID, src, mib, mib); err != nil {
		t.Fatal(err)
	}
	dst := u.create(t, "dst")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{Len: 2 * mib})
	if o, _, err := u.e.Overlay(t.Context(), u.share.ID, dst); err != nil || o.Size != 2*mib {
		t.Errorf("the empty destination's overlay during the clone: %+v, %v; want the extent's end", o, err)
	}
	if _, err := u.e.Write(t.Context(), u.share.ID, dst, 3*mib, fill(10, 'w'), engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatalf("a write outside the extent during the clone: %v", err)
	}
	release()
	if err := <-answer; err != nil {
		t.Fatalf("the clone: %v", err)
	}
	if got := u.read(t, dst, 3*mib, 10); !bytes.Equal(got, fill(10, 'w')) {
		t.Error("the write outside the extent did not read back after the clone")
	}
	size, err := u.fs.Store.Existence().Size(t.Context(), u.share.ID, dst)
	if err != nil || size != 3*mib+10 {
		t.Errorf("the destination's committed size: %d, %v; want %d", size, err, 3*mib+10)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, dst); err != nil {
		t.Fatal(err)
	}
	if again, _ := u.fs.Store.Existence().Size(t.Context(), u.share.ID, dst); again != size {
		t.Errorf("a later commit changed the size to %d", again)
	}
}

// After phase 1 over the real store, when the clone takes its hold, the
// source holds an open record of the clone kind naming the destination and
// the clone's version, and the destination's covering lookup over the
// extent waits for the clone to be done; once done, the record is gone.
func TestPhase1HoldsTheSourceAndHoldsTheDestinationExtent(t *testing.T) {
	h := &faultHolds{}
	u := clonedUnit(t, func(d *engine.Deps) { d.Holds = h })
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	cloneOpens := func() (n int, v entity.JournalVersion) {
		opens, err := u.fs.Store.Opens().Of(context.Background(), u.share.ID, src)
		if err != nil {
			t.Error(err)
		}
		for _, o := range opens {
			if o.Kind == entity.OpenCloneSource && o.CloneDst == dst {
				n, v = n+1, o.CloneVersion
			}
		}
		return n, v
	}
	var (
		atHold   int
		heldAt   entity.JournalVersion
		covering error
	)
	h.onHold = func(context.Context) error {
		atHold, heldAt = cloneOpens()
		for _, err := range u.fs.Store.Content().Covering(context.Background(), u.share.ID, dst, 0, mib) {
			covering = err
			break
		}
		return nil
	}
	u.clone(t, src, dst, vfserr.Extent{Len: mib})
	v := entity.JournalVersion(u.cloneMarkers(dst)[0].Version.Bytes())
	if atHold != 1 || heldAt != v {
		t.Errorf("the source's clone-kind opens at the hold: %d at %v; want one naming the destination at %v", atHold, heldAt, v)
	}
	if !errors.Is(covering, entity.ErrDelay) {
		t.Errorf("the destination extent served before the clone is done: %v", covering)
	}
	if n, _ := cloneOpens(); n != 0 {
		t.Errorf("%d clone-kind opens left on the source after the clone, want the last batch to delete it", n)
	}
}

// A source run the journal lost after its existence committed is copied as
// far as the journal holds it: the destination reads the source around it,
// and lost there, never zeros, once phase 2 adopts the source.
func TestAnUncarvedSourceRunReadsLostInTheDestination(t *testing.T) {
	u := clonedUnit(t)
	src := u.committedFile(t, "src", fill(3*mib, 's'))
	u.lose(src, mib, mib)
	dst := u.create(t, "dst")
	u.clone(t, src, dst, vfserr.Extent{Len: 3 * mib})
	if _, err := u.fs.Store.Content().Resume(
		t.Context(),
		u.share.ID,
		dst,
		entity.JournalVersion{},
	); err != nil {
		t.Fatal(err)
	}
	if got := u.read(t, dst, 0, mib); !bytes.Equal(got, fill(mib, 's')) {
		t.Error("the destination does not read the source before the lost run")
	}
	if got := u.read(t, dst, 2*mib, mib); !bytes.Equal(got, fill(mib, 's')) {
		t.Error("the destination does not read the source after the lost run")
	}
	_, err := u.e.Read(t.Context(), u.share.ID, dst, mib, make([]byte, mib))
	if !errors.Is(err, vfserr.ErrLost) {
		t.Errorf("the lost run in the destination: %v, want ErrLost", err)
	}
}

// A release of the source while a clone holds it is pending before the
// journal's Delete, which it never reaches; its channel yields DelayClone
// once the clone is done, and nothing after.
func TestAReleaseOfARegisteredSourceIsPending(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{Len: mib})
	ch, err := u.e.Delete(t.Context(), u.share.ID, src)
	if err != nil || ch == nil {
		t.Fatalf("a release of a registered source: %v, %v; want a pending channel", ch, err)
	}
	ran := u.e.LoopSteps(u.share.ID)
	u.until(t, "the pending release's item running once more", func() bool { return u.e.LoopSteps(u.share.ID) > ran })
	select {
	case early := <-ch:
		t.Fatalf("the pending release answered %v while the clone still held the source", early)
	default:
	}
	release()
	if err := <-answer; err != nil {
		t.Fatalf("the clone: %v", err)
	}
	var got error
	u.until(t, "the pending release's outcome", func() bool {
		select {
		case got = <-ch:
			return true
		default:
			return false
		}
	})
	if !isDelay(got, vfserr.DelayClone) {
		t.Errorf("the pending release's outcome: %v, want DelayClone", got)
	}
	held := false
	for c, err := range u.h.Since(t.Context(), journal.NewFileID(src), journal.Version{}) {
		if err != nil {
			t.Fatal(err)
		}
		if c.Kind == journal.ChangeDelete {
			t.Errorf("the journal holds a Delete of the source at %v for a release behind a clone", c.Version)
		}
		held = held || c.Kind == journal.ChangeWrite
	}
	if !held {
		t.Error("the journal no longer holds the source's bytes after a release behind a clone")
	}
	u.clock.Advance(10 * time.Second)
	time.Sleep(10 * time.Millisecond)
	select {
	case again := <-ch:
		t.Errorf("the channel answered twice: %v", again)
	default:
	}
}

// refusingClone refuses its clones' phase 1 left times, then passes them
// on, through its clone, a cloneFn.
type refusingClone struct {
	left  atomic.Int64
	calls atomic.Int64
	err   error // the failure; a store refusal when nil
	// entered and hold, when set, hold the second call until hold closes,
	// closing entered once it is held.
	entered, hold chan struct{}
}

func (x *refusingClone) clone(ctx context.Context, next engine.Existence, op metadata.CloneOp, pending []metadata.PendingOp) error {
	if x.calls.Add(1) == 2 && x.hold != nil {
		close(x.entered)
		<-x.hold
	}
	if x.left.Add(-1) >= 0 {
		if x.err != nil {
			return x.err
		}
		// A store refusal, as the store answers one: a clone of nothing.
		return next.Clone(ctx, metadata.CloneOp{}, nil)
	}
	return next.Clone(ctx, op, pending)
}

// A phase 1 refused after the journal step is not a failure: the clone is
// logged at Error and retried, and completes on the next attempt.
func TestARefusedClonePhase1IsRetried(t *testing.T) {
	x := &refusingClone{}
	x.left.Store(1)
	var logged lockedBuffer
	u := clonedUnit(t, onClone(x.clone), func(d *engine.Deps) { d.Logger = slog.New(slog.NewTextHandler(&logged, nil)) })
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	if got := u.answered(t, "the retried clone's answer", errc); got != nil {
		t.Fatalf("a clone refused once at phase 1: %v, want it retried to success", got)
	}
	if n := strings.Count(logged.String(), "phase 1 was refused"); n != 1 {
		t.Errorf("the refusal was logged %d times, want once", n)
	}
	if !strings.Contains(logged.String(), "level=ERROR") {
		t.Error("the refusal was not logged at Error")
	}
}

// Six refusals in a row raise removal_stalled for the destination, keep its
// guard, so a group commit between two attempts captures none of its
// operations, and block no other file's commit on the journal.
func TestARefusedClonePinsItsGuardAndNothingElse(t *testing.T) {
	x := &refusingClone{}
	x.left.Store(6)
	u := clonedUnit(t, onClone(x.clone))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'w'))
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	u.until(t, "removal_stalled for the destination", func() bool { return u.e.RemovalStalled(dst) })
	other := u.create(t, "other")
	u.write(t, other, 0, fill(10, 'o'))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, other); err != nil {
		t.Errorf("another file's commit behind the pinned guard: %v", err)
	}
	if applied, _ := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, dst); !applied.IsZero() {
		t.Errorf("a batch committed the destination at %v while the clone held its guard", applied)
	}
	if err := u.answered(t, "the clone's answer", errc); err != nil {
		t.Errorf("the clone: %v", err)
	}
}

// A clone whose phase 1 the store delays for another clone not done into its
// destination is that file's failure alone: past twice the self-fence's bound
// with no commit beside it, the node does not fence and another file's write is
// acknowledged. The clone finishes once the other is done.
func TestACloneBehindAnotherCloneDoesNotFenceTheNode(t *testing.T) {
	left := entity.VersionOf(1)

	var (
		refused atomic.Int64
		phase1  sync.Mutex // held while a phase 1 is asked of the store
	)

	u := clonedUnit(t, onClone(func(
		ctx context.Context,
		next engine.Existence,
		op metadata.CloneOp,
		pending []metadata.PendingOp,
	) error {
		phase1.Lock()
		defer phase1.Unlock()

		if refused.Load() == 0 {
			first := op
			first.Version, first.Copied = left, left

			if err := next.Clone(ctx, first, nil); err != nil {
				t.Errorf("the other clone's phase 1: %v", err)
			}
		}

		err := next.Clone(ctx, op, pending)
		if errors.Is(err, entity.ErrDelay) {
			refused.Add(1)
		}

		return err
	}))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst, other := u.create(t, "dst"), u.create(t, "other")
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	u.until(t, "removal_stalled for the destination", func() bool {
		return u.e.RemovalStalled(dst)
	})

	for range 61 {
		if err := u.e.Idle(t.Context(), u.share.ID); err != nil {
			t.Fatal(err)
		}

		u.clock.Advance(time.Second)
	}

	if _, err := u.e.Write(t.Context(), u.share.ID, other, 0, []byte("x"),
		engine.WriteOpts{Done: func() {}}); err != nil {
		t.Errorf("a write to another file = %v, want it acknowledged", err)
	}

	if n := u.e.Stats().SelfFences; n != 0 {
		t.Errorf("the node fenced %d times, want 0", n)
	}

	if n := refused.Load(); n < 5 {
		t.Fatalf("the store delayed the clone %d times, want 5 at least", n)
	}

	// The engine's own phase 1 waits until Resume returns: one committed as the
	// other clone's last batch ends would be a clone this Resume may not run.
	phase1.Lock()
	_, err := u.fs.Store.Content().Resume(t.Context(), u.share.ID, dst, left)
	phase1.Unlock()

	if err != nil {
		t.Fatal(err)
	}

	if err := u.answered(t, "the clone's answer", errc); err != nil {
		t.Errorf("the clone once the other is done: %v", err)
	}
}

// gatedCommit is the store's existence view holding its commits while on.
// The held commit reads, once it returns, whether the clone's phase 1 was in
// the store by then.
type gatedCommit struct {
	on            atomic.Bool
	entered, open chan struct{}
	cloned        func() bool // the clone's phase 1 is in the store
	overtaken     atomic.Bool // cloned answered true when the held commit returned
}

func (x *gatedCommit) commit(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	if !x.on.CompareAndSwap(true, false) {
		return next.Commit(ctx, p, marks)
	}
	close(x.entered)
	<-x.open
	failed, err := next.Commit(ctx, p, marks)
	x.overtaken.Store(x.cloned())
	return failed, err
}

// A batch held between its capture and its existence commit on the
// destination is waited out: the clone's phase 1 starts only once it
// returns. Until phase 1, the store holds the destination's first byte as
// nothing, or as the hole the batch's write past the end leaves; phase 1
// makes it the clone's, or answers a lookup there delayed.
func TestACloneWaitsOutABatchInFlight(t *testing.T) {
	var u *unit
	var dst entity.FileID
	x := &gatedCommit{entered: make(chan struct{}), open: make(chan struct{}), cloned: func() bool {
		for sp, err := range u.fs.Store.Content().Covering(context.Background(), u.share.ID, dst, 0, 1) {
			return err != nil || sp.Class != entity.Hole
		}
		return false
	}}
	u = clonedUnit(t, onCommit(x.commit))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst = u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'w'))
	x.on.Store(true)
	committed := make(chan error, 1)
	go func() { committed <- u.e.CommitExistence(context.Background(), u.share.ID, dst) }()
	<-x.entered
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	// A bounded wait is the assertion: a phase 1 that does not wait out the
	// batch runs within it, and nothing signals one that waits.
	time.Sleep(50 * time.Millisecond)
	if x.cloned() {
		t.Error("the clone's phase 1 ran while a batch on the destination was in flight")
	}
	close(x.open)
	if err := <-committed; err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatalf("the clone: %v", err)
	}
	if x.overtaken.Load() {
		t.Error("the clone's phase 1 overtook the batch in flight")
	}
	if !x.cloned() {
		t.Error("the clone's phase 1 is not in the store once the clone answered")
	}
}

// Phase 1 syncs the destination before the store records it: a write
// outside the extent staged during the clone, then left undurable by
// another file's failed sync window, is durable by the time the store's
// Clone runs.
func TestAClonesPhase1SyncsWhatItCommits(t *testing.T) {
	var u *unit
	var dst entity.FileID
	var durable atomic.Bool // the destination was durable when the store's Clone was called
	var h *hookedHandle
	u, h = clonedHookedUnit(t, onClone(func(ctx context.Context, next engine.Existence, op metadata.CloneOp, pending []metadata.PendingOp) error {
		durable.Store(u.j.Durable(journal.NewFileID(dst)))
		return next.Clone(ctx, op, pending)
	}))
	src := u.committedFile(t, "src", fill(mib, 's'))
	other := u.committedFile(t, "other", fill(10, 'o'))
	dst = u.create(t, "dst")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{Len: mib})
	if _, err := u.e.Write(t.Context(), u.share.ID, dst, 3*mib, fill(10, 'w'), engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatal(err)
	}
	u.j.FailSync(journal.NewFileID(other), journal.Extent{Off: 0, Len: 10}, journal.NewFileID(dst))
	release()
	if err := <-answer; err != nil {
		t.Fatalf("the clone: %v", err)
	}
	if !durable.Load() {
		t.Error("the store's Clone ran over a destination not synced since its last write")
	}
}

// retriedClone starts a clone of the first MiB of src onto dst whose phase 1
// the store refuses until x.left runs out, and returns once a run retried
// it, with the clone's version and the channel of its answer. dst's first
// pending operation is a write below the clone, which makes it due.
func (u *unit) retriedClone(t *testing.T, x *refusingClone, src, dst entity.FileID) (journal.Version, <-chan error) {
	t.Helper()
	x.left.Store(1 << 30)
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	// The clock stays still until the clone guards dst: moved past the
	// existence age before that, it has the write below committed by its age.
	eventually(t, "the clone's first phase 1", func() bool { return x.calls.Load() >= 1 })
	u.until(t, "a run retrying the clone's phase 1", func() bool { return x.calls.Load() >= 2 })
	p := u.e.Pending(dst)
	if len(p) != 3 || p[1].Off != 0 || p[1].Len != mib {
		t.Fatalf("the destination's pending operations %+v, "+
			"want the write below, the clone's and its copy", p)
	}
	return p[1].Version, errc
}

// A clone whose retried phase 1 Close's stop of the work queue cuts short
// stays out of the last group commit: the destination's write outside the
// extent, staged above the clone, is not committed, no Settle reaches the
// clone's version, the entry keeps the clone's operation and its copies for
// the next start's rebuild, and the call answers unavailable. Dropping the
// clone's operation at its end lets the last group commit commit the
// write above it, and settle past it.
func TestALoopEndingLeavesARetriedCloneForRecovery(t *testing.T) {
	x := &refusingClone{}
	u := clonedUnit(t, onClone(x.clone))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'w'))
	cv, errc := u.retriedClone(t, x, src, dst)
	u.write(t, dst, 6*mib, fill(10, 'z'))
	before := len(u.e.Pending(dst))
	u.e.StopRemovalWork()
	if err := <-errc; !errors.Is(err, vfserr.ErrUnavailable) {
		t.Errorf("a clone the queue's end cut short: %v, want ErrUnavailable", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	_ = u.e.CommitAll(ctx, u.rec) // the last group commit
	cancel()
	if applied, _ := u.fs.Store.Existence().Applied(t.Context(), u.share.ID, dst); !applied.IsZero() {
		t.Errorf("the last group commit committed the destination at %v", applied)
	}
	if got := u.j.Settled(journal.NewFileID(dst)); got.Compare(cv) >= 0 {
		t.Errorf("settled at %v, at or above the cut-short clone's %v", got, cv)
	}
	if p := u.e.Pending(dst); len(p) != before || p[1].Version != cv {
		t.Errorf(
			"after the lists ended the entry holds %+v, want its %d, the clone's among them",
			p,
			before,
		)
	}
}

// probeHandle holds the clone's first copy read once CloneTarget is done,
// and, while gated, a write once the journal gave it its version.
type probeHandle struct {
	engine.Handle
	targeted, goClone chan struct{}
	reads             atomic.Int64
	gate              atomic.Bool
	staged, goWrite   chan struct{}
}

func (h *probeHandle) ReadAt(ctx context.Context, id journal.FileID, off int64, p []byte) (int, []journal.Extent, []journal.Held, journal.Version, error) {
	if h.reads.Add(1) == 2 { // the first copy's read, after CloneTarget
		close(h.targeted)
		<-h.goClone
	}
	return h.Handle.ReadAt(ctx, id, off, p)
}

func (h *probeHandle) WriteAt(ctx context.Context, id journal.FileID, off int64, p []byte, m int64) (journal.Version, error) {
	v, err := h.Handle.WriteAt(ctx, id, off, p, m)
	if h.gate.CompareAndSwap(true, false) {
		close(h.staged)
		<-h.goWrite
	}
	return v, err
}

// A write to the destination outside the extent that the journal gave a
// version between the clone's and its copies' newest, still on its way into
// the entry when phase 1 claims, is waited out and claimed: phase 1 records
// it, rather than setting applied past it, which every later commit would
// skip.
func TestAWriteInFlightDuringPhase1IsClaimed(t *testing.T) {
	called := make(chan struct{}) // closed once the store's Clone returned
	h := &probeHandle{targeted: make(chan struct{}), goClone: make(chan struct{}), staged: make(chan struct{}), goWrite: make(chan struct{})}
	u := clonedUnitWith(t, unitConfig{
		deps: []func(*engine.Deps){onClone(func(ctx context.Context, next engine.Existence, op metadata.CloneOp, pending []metadata.PendingOp) error {
			defer close(called)
			return next.Clone(ctx, op, pending)
		})},
		wrap: func(x engine.Handle) engine.Handle {
			h.Handle = x
			return h
		},
	})
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	h.reads.Store(0)
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	<-h.targeted
	h.gate.Store(true)
	werr := make(chan error, 1)
	go func() {
		_, err := u.e.Write(context.Background(), u.share.ID, dst, 3*mib, fill(10, 'w'), engine.WriteOpts{Done: func() {}})
		werr <- err
	}()
	<-h.staged // the write has its version, above the clone's, below the copies
	close(h.goClone)
	select {
	case <-called:
		t.Error("phase 1 ran while a write to the destination was still on its way into the entry")
	case <-time.After(200 * time.Millisecond):
	}
	close(h.goWrite)
	if err := <-werr; err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, dst); err != nil {
		t.Fatal(err)
	}
	if size, _ := u.fs.Store.Existence().Size(t.Context(), u.share.ID, dst); size != 3*mib+10 {
		t.Errorf("the destination's committed size %d, want %d: the write was skipped as applied", size, 3*mib+10)
	}
}

// A release or a truncate of a destination a clone holds is answered at
// once, the release pending and the truncate DelayClone, rather than behind
// the clone's guard.
func TestARemovalOfAClonesDestinationAnswersAtOnce(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{Len: mib})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if ch, err := u.e.Delete(ctx, u.share.ID, dst); err != nil || ch == nil {
		t.Errorf("a release of the clone's destination: %v, %v; want a pending channel", ch, err)
	}
	if err := u.e.Truncate(ctx, u.share.ID, dst, 4*mib); !isDelay(err, vfserr.DelayClone) {
		t.Errorf("a truncate of the clone's destination: %v, want DelayClone", err)
	}
	release()
	// The release waiting behind the clone has the file at its backoff, which
	// the clone's phase 2 waits out too.
	if err := u.answered(t, "the clone", answer); err != nil {
		t.Fatal(err)
	}
}

// A file holds one clone into it at a time: a second clone into another
// extent of a destination a clone writes is refused DelayClone.
func TestASecondCloneIntoADestinationIsRefused(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(2*mib, 's'))
	dst := u.create(t, "dst")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{Len: mib})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := u.e.Clone(ctx, u.share.ID, src, u.share.ID, dst, vfserr.Extent{SrcOff: mib, DstOff: 4 * mib, Len: mib})
	if !isDelay(err, vfserr.DelayClone) {
		t.Errorf("a second clone into the destination: %v, want DelayClone", err)
	}
	if _, d := u.e.Registrations(dst); d != 1 {
		t.Errorf("%d destination registrations on the file, want the first clone's alone", d)
	}

	u.wantSlots(t, "the second clone was refused", 1)
	release()
	if err := <-answer; err != nil {
		t.Fatal(err)
	}
}

// An allocation of an empty destination cloned far from its start answers a
// hole from 0 up to the extent, which the clone's journal step leaves.
func TestAnAllocationBeforeAFarCloneIsAHole(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{DstOff: 8 * mib, Len: mib})
	sp, err := u.e.Allocation(t.Context(), u.share.ID, dst, 0, 0)
	if err != nil || sp.Class != entity.Hole || sp.Offset != 0 || sp.End() != 8*mib {
		t.Errorf("an allocation from 0 of the destination: %+v, %v; want a hole up to 8 MiB", sp, err)
	}
	release()
	if err := <-answer; err != nil {
		t.Fatal(err)
	}
}

// A loss that splits a source run after the clone sized its copies takes one
// more copy write than it reserved: the copy is refused, retried by the queue
// with a reservation sized again, and the clone completes, the source read
// around the loss.
func TestACopyPastItsReservationIsRetried(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	h.cloneTarget.set(func() { u.lose(src, mib/4, mib/4) }) // after the clone sized its copies
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	if got := u.answered(t, "the clone's answer", errc); got != nil {
		t.Fatalf("a clone whose copies outran their reservation: %v, want it retried to success", got)
	}
	if n := len(heldIn(t, u.h, dst, 0, mib)); n != 2 {
		t.Errorf("the destination holds %d copies, want the retry's 2 around the loss", n)
	}
	if n := u.j.Stats().ReservedBytes; n != 0 {
		t.Errorf("%d bytes still reserved after the retried clone, want none", n)
	}
	if got := u.read(t, dst, mib/2, mib/2); !bytes.Equal(got, fill(mib/2, 's')) {
		t.Error("the destination does not read the source after the loss")
	}
}

// A phase 1 failing on a conflict is retried without being logged as a
// refusal, and the clone completes.
func TestAConflictedClonePhase1IsRetriedQuietly(t *testing.T) {
	x := &refusingClone{err: errors.Join(metadata.ErrConflict, context.DeadlineExceeded)}
	x.left.Store(1)
	var logged lockedBuffer
	u := clonedUnit(t, onClone(x.clone), func(d *engine.Deps) { d.Logger = slog.New(slog.NewTextHandler(&logged, nil)) })
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	if got := u.answered(t, "the clone's answer", errc); got != nil {
		t.Fatalf("a clone conflicted once at phase 1: %v", got)
	}
	if strings.Contains(logged.String(), "refused") {
		t.Errorf("a conflict was logged as a refusal: %q", logged.String())
	}
}

// A share dropped while its queue is running its clone's phase 1 ends the
// clone once that run returns, unavailable, and leaves the destination off
// the group commit's due set.
func TestADroppedShareEndsItsCloneAndNotesNothing(t *testing.T) {
	x := &refusingClone{entered: make(chan struct{}), hold: make(chan struct{})}
	x.left.Store(1 << 30)
	u := clonedUnit(t, onClone(x.clone))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'w'))
	errc := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})
	u.until(t, "a run doing the clone's phase 1", func() bool {
		select {
		case <-x.entered:
			return true
		default:
			return false
		}
	})

	joining := joinOf(u.e, "a removal batch")
	dropped := make(chan error, 1)

	go func() {
		dropped <- u.e.DropShare(context.Background(), u.rec, u.share.ID)
	}()

	reached(t, joining, dropped) // the drop waits for the run in flight
	close(x.hold)

	if err := returned(t, "the drop", dropped); err != nil {
		t.Fatal(err)
	}

	if err := u.answered(t, "the dropped clone's answer", errc); !errors.Is(err, vfserr.ErrUnavailable) {
		t.Errorf("a clone of a dropped share: %v, want ErrUnavailable", err)
	}
	if u.e.Due(u.rec, dst) {
		t.Error("the dropped share's destination was noted for a commit again")
	}
}

// The copies never reach the store's Clone, which Copied covers: the store
// records no overwrite at a copy's version over the destination, which it
// would for a copy handed to it as a write, and phase 1 records the
// destination's one write outside the extent.
func TestACloneHandsTheStoreNoCopy(t *testing.T) {
	u := clonedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.write(t, dst, 4*mib, fill(10, 'w'))
	u.clone(t, src, dst, vfserr.Extent{Len: mib})
	copies := map[entity.JournalVersion]bool{}
	for _, v := range heldIn(t, u.h, dst, 0, mib) {
		copies[entity.JournalVersion(v.Bytes())] = true
	}
	written := false
	for sp, err := range u.fs.Store.Content().Covering(t.Context(), u.share.ID, dst, 0, 4*mib+10) {
		if err != nil {
			t.Fatal(err)
		}
		if copies[sp.Overwrite] {
			t.Errorf("the store records an overwrite of %+v at a copy's version %v", sp.Extent, sp.Overwrite)
		}
		written = written || sp.Offset == 4*mib && sp.Class == entity.Uncarved
	}
	if !written {
		t.Error("phase 1 did not record the destination's write outside the extent")
	}
}

// A clone's phase 1 committing the destination's pending write after the
// store answers and before the entry is read makes the pass read again:
// destination data [0, 2m), a pending write [2m, 2m+8k), then a clone into
// [0, 1m) commits it between the two reads, and a write at 5m is staged
// after. Read as one pass, Allocation(2m) would answer hole [2m, 5m). The
// clone lands below the offset asked, since a store lookup over a clone not
// done waits for it.
func TestAllocationReadsAgainAfterAClonesPhase1BetweenItsReads(t *testing.T) {
	ce := &committing{}
	u := clonedUnit(t, onAllocation(ce.allocation))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.committedFile(t, "dst", fill(2*mib, 'd'))
	u.write(t, dst, 2*mib, fill(8*kib, 'w'))
	ce.after = func() {
		u.clone(t, src, dst, vfserr.Extent{Len: mib})
		u.write(t, dst, 5*mib, fill(2*kib, 'l'))
	}
	u.allocations(t, dst, run{2 * mib, 8 * kib, false})
}

// A store answering stale at phase 1 for a source gone, the destination
// still there, does not end the clone past its journal step: it is retried,
// and once phase 1 commits the destination reads the source's bytes.
func TestAStaleSourceAtPhase1IsRetried(t *testing.T) {
	x := &refusingClone{err: fmt.Errorf("the source: %w", entity.ErrStale)}
	x.left.Store(1)
	u := clonedUnit(t, onClone(x.clone))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	u.clone(t, src, dst, vfserr.Extent{Len: mib})
	if got := u.read(t, dst, 0, mib); !bytes.Equal(got, fill(mib, 's')) {
		t.Error("the destination does not read the source's bytes")
	}
}

// A clone into a destination whose earlier clone the store still records
// as not done is answered DelayClone before its journal step, rather than
// taking it and retrying phase 1 with the destination's guard held.
func TestACloneIntoADestinationStillCloningIsDelayedBeforeItsJournalStep(t *testing.T) {
	// Its Resume runs no batch and answers done: the store keeps the clone not done.
	u := clonedUnit(t, onResume(func(context.Context, heldResume, entity.ShareID, entity.FileID) (bool, error) { return false, nil }))
	src := u.committedFile(t, "src", fill(2*mib, 's'))
	dst := u.create(t, "dst")
	u.clone(t, src, dst, vfserr.Extent{Len: mib}) // its Resume runs no batch: the store keeps it not done
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := u.e.Clone(ctx, u.share.ID, src, u.share.ID, dst, vfserr.Extent{SrcOff: mib, DstOff: mib, Len: mib})
	if !isDelay(err, vfserr.DelayClone) {
		t.Fatalf("a second clone into the destination: %v, want DelayClone", err)
	}
	if n := len(u.cloneMarkers(dst)); n != 1 {
		t.Errorf("the journal holds %d clone markers, want the first clone's alone", n)
	}
	if err := u.e.Truncate(ctx, u.share.ID, dst, 4*mib); err != nil {
		t.Errorf("a grow of the destination: %v, want its guard free", err)
	}
}

// A clone from a running clone's destination extent is answered DelayClone
// at once, not behind that clone's guard.
func TestACloneFromARunningClonesDestinationAnswersAtOnce(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	other := u.create(t, "other")
	release, answer := u.heldBeforePhase1(t, h, src, dst, vfserr.Extent{Len: mib})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := u.e.Clone(ctx, u.share.ID, dst, u.share.ID, other, vfserr.Extent{Len: mib}); !isDelay(err, vfserr.DelayClone) {
		t.Errorf("a clone from the running clone's destination: %v, want DelayClone", err)
	}
	release()
	if err := <-answer; err != nil {
		t.Fatal(err)
	}
}

// A call cancelled once its clone took the journal step answers DelayClone,
// never the cancel, which would read as refused with nothing changed: the
// clone runs on and changes the destination.
func TestACancelledCloneCallAnswersDelayClone(t *testing.T) {
	u, h := clonedHookedUnit(t)
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")
	held, hold := make(chan struct{}), make(chan struct{})
	h.guardedSync(&h.synced, dst, func() {
		close(held)
		<-hold
	})
	ctx, cancel := context.WithCancel(t.Context())
	errc := u.startClone(ctx, src, dst, vfserr.Extent{Len: mib})
	<-held
	cancel()
	if err := <-errc; !isDelay(err, vfserr.DelayClone) {
		t.Errorf("a clone call cancelled past its journal step: %v, want DelayClone", err)
	}
	close(hold)
	u.until(t, "the clone's phase 1", func() bool { _, d := u.e.Registrations(dst); return d == 0 })
	if got := u.read(t, dst, 0, mib); !bytes.Equal(got, fill(mib, 's')) {
		t.Error("the destination does not read the source's bytes")
	}
}

// A clone whose context suspends the modification time stages its copies of
// the source's held bytes leaving it alone: before its phase 1, the
// destination's overlay moves the change time and no modification time; a
// clone suspending nothing moves both.
func TestASuspendedClonesCopiesLeaveTheModifyTimeAlone(t *testing.T) {
	for _, suspend := range []entity.TimeMask{entity.TimeModify, 0} {
		t.Run(fmt.Sprintf("suspending %v", suspend), func(t *testing.T) {
			u, h := clonedHookedUnit(t)
			src := u.committedFile(t, "src", fill(mib, 's'))
			dst := u.create(t, "dst")
			held, hold := make(chan struct{}), make(chan struct{})
			h.guardedSync(&h.synced, dst, func() {
				close(held)
				<-hold
			})
			var released sync.Once
			release := func() { released.Do(func() { close(hold) }) }
			t.Cleanup(release)
			answer := u.startClone(engine.WithSuspended(context.Background(), suspend), src, dst, vfserr.Extent{Len: mib})
			select {
			case <-held:
			case err := <-answer:
				t.Fatalf("the clone answered %v before its phase 1", err)
			}
			o, _, err := u.e.Overlay(t.Context(), u.share.ID, dst)
			if err != nil {
				t.Fatal(err)
			}
			if o.Ctime.IsZero() || o.Mtime.IsZero() != (suspend != 0) {
				t.Errorf("the destination's overlay before phase 1 of a clone suspending %v: mtime %v, ctime %v; want ctime set and mtime set only with nothing suspended", suspend, o.Mtime, o.Ctime)
			}
			release()
			if err := <-answer; err != nil {
				t.Fatalf("the clone: %v", err)
			}
		})
	}
}
