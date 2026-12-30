package engine_test

import (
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

// hookedHandle is the unit's handle with seams inside its removals.
type hookedHandle struct {
	engine.Handle
	e           *engine.Engine
	truncate    func()    // run inside Truncate, after the journal's removal
	settle      func()    // run inside Settle, before the journal's
	cloneTarget armed     // run inside CloneTarget, after the journal's, once set
	sync        filesHook // run inside Sync, before the journal's, once set
	synced      filesHook // run inside Sync, after the journal's, once set
	written     armed     // run inside WriteAt, after the journal's, once set
	reserved    armed     // run inside Reserve, after the journal's, once set
}

func (h *hookedHandle) Truncate(ctx context.Context, id journal.FileID, size int64) (journal.Version, error) {
	v, err := h.Handle.Truncate(ctx, id, size)
	if h.truncate != nil {
		h.truncate()
	}
	return v, err
}

func (h *hookedHandle) CloneTarget(ctx context.Context, id journal.FileID, spec journal.CloneSpec) (journal.Version, error) {
	v, err := h.Handle.CloneTarget(ctx, id, spec)
	h.cloneTarget.run()
	return v, err
}

func (h *hookedHandle) Sync(ctx context.Context, ids ...journal.FileID) ([]entity.SyncMark, error) {
	h.sync.run(ids)
	marks, err := h.Handle.Sync(ctx, ids...)
	h.synced.run(ids)
	return marks, err
}

func (h *hookedHandle) WriteAt(ctx context.Context, id journal.FileID, off int64, p []byte, mtime int64) (journal.Version, error) {
	v, err := h.Handle.WriteAt(ctx, id, off, p, mtime)
	h.written.run()
	return v, err
}

func (h *hookedHandle) Reserve(n int64, records int) (engine.Reservation, error) {
	res, err := h.Handle.Reserve(n, records)
	h.reserved.run()

	return res, err
}

func (h *hookedHandle) Settle(id journal.FileID, v journal.Version) {
	if h.settle != nil {
		h.settle()
	}
	h.Handle.Settle(id, v)
}

// filesHook is a hook handed the files of the call it runs in, once set.
type filesHook struct {
	f atomic.Pointer[func([]journal.FileID)]
}

func (a *filesHook) set(f func([]journal.FileID)) { a.f.Store(&f) }

func (a *filesHook) run(ids []journal.FileID) {
	if f := a.f.Load(); f != nil {
		(*f)(ids)
	}
}

// guardedSync has hook run fn once, in the first Sync naming f made while
// f's guard is held: a removal's or a clone's own sync, as a batch captures
// no guarded file. A removal's phase 1 syncs right after its journal step
// and its hold on the operations below it; a clone syncs its copies right
// before its phase 1.
func (h *hookedHandle) guardedSync(hook *filesHook, f entity.FileID, fn func()) {
	id := journal.NewFileID(f)
	var once atomic.Bool
	hook.set(func(ids []journal.FileID) {
		if slices.Contains(ids, id) && h.e.GuardHeld(f) && once.CompareAndSwap(false, true) {
			fn()
		}
	})
}

// hooked is c with the unit's share's handle a hookedHandle over the one c
// wraps, which it returns: its e is set once the unit is built.
func hooked(c unitConfig) (unitConfig, *hookedHandle) {
	h := &hookedHandle{}
	inner := c.wrap
	c.wrap = func(x engine.Handle) engine.Handle {
		if inner != nil {
			x = inner(x)
		}
		if h.Handle != nil {
			return x // another share's
		}
		h.Handle = x
		return h
	}
	return c, h
}

// newHookedUnit is newUnit with its share's handle a hookedHandle.
func newHookedUnit(t *testing.T, deps ...func(*engine.Deps)) (*unit, *hookedHandle) {
	t.Helper()
	return newHookedUnitWith(t, unitConfig{deps: deps})
}

// newHookedUnitWith is newUnitWith with its share's handle a hookedHandle
// over the one c wraps.
func newHookedUnitWith(t *testing.T, c unitConfig) (*unit, *hookedHandle) {
	t.Helper()
	c, h := hooked(c)
	u := newUnitWith(t, c)
	h.e = u.e
	return u, h
}

// removing is the store's existence view counting its removals.
type removing struct {
	removes atomic.Int32
	on      func() // run before each removal reaches the store
}

func (x *removing) remove(ctx context.Context, next engine.Existence, share entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
	x.removes.Add(1)
	if x.on != nil {
		x.on()
	}
	return next.Remove(ctx, share, file, epoch, op, pending, nil)
}

func (u *unit) size(t *testing.T, f entity.FileID) int64 {
	t.Helper()
	n, err := u.fs.Store.Existence().Size(t.Context(), u.share.ID, f)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// A truncate answers once its phase 1 committed the new size and the writes
// below it, each Done once; the journal is settled once, at the truncate's
// version, after the guard is released; and the entry keeps neither the
// truncate's operation nor the writes it committed.
func TestATruncateCommitsItsPhase1(t *testing.T) {
	u, h := newHookedUnit(t)
	res := enginetest.NewReservations(t)
	f := u.create(t, "a")
	o, answered := res.Opts()
	_, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(16, 'a'), o)
	answered(err)
	written := u.e.Pending(f)[0].Version
	var guarded atomic.Bool
	var pending atomic.Int32
	h.settle = func() {
		guarded.Store(u.e.GuardHeld(f))
		pending.Store(int32(len(u.e.Pending(f))))
	}
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 3); err != nil {
		t.Fatal(err)
	}
	if n := u.size(t, f); n != 3 {
		t.Errorf("committed size %d, want 3", n)
	}
	if n := res.Outstanding(); n != 0 {
		t.Errorf("%d writes without their Done", n)
	}
	if got := u.j.Settled(journal.NewFileID(f)); got.Compare(written) <= 0 {
		t.Errorf("settled through %v, want the truncate's version, above the write's %v", got, written)
	}
	if guarded.Load() || pending.Load() != 0 {
		t.Errorf("at the settle: guard %v, %d pending; want it after the guard's release, the entry emptied before it", guarded.Load(), pending.Load())
	}
	if p := u.e.Pending(f); len(p) != 0 {
		t.Errorf("after phase 1 the entry holds %+v, want nothing", p)
	}
}

// A write staged between the journal's truncate and phase 1 is above the
// truncate and stays pending: phase 1 commits only below it, and the write
// commits after, so the file ends the truncate's size grown by the write.
// Claiming it with the rest raises applied past the truncate, which the store
// then skips, leaving the size from before. The write is staged while phase
// 1 retries a conflict, so the retry's hold finds it in the entry.
func TestAWriteAboveATruncateCommitsAfterIt(t *testing.T) {
	x := &conflictingRemove{}
	u := newUnit(t, onRemove(x.remove))
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	u.retriedTruncate(t, x, f, 3, 8, 4)
	x.on.Store(false)
	u.until(t, "phase 1 committing", func() bool { return !u.e.GuardHeld(f) })
	if n := u.size(t, f); n != 3 {
		t.Errorf("after phase 1 the size is %d, want 3", n)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if n := u.size(t, f); n != 12 {
		t.Errorf("after the write's commit the size is %d, want 12", n)
	}
}

// A group commit while a truncate's journal call is blocked commits the
// journal's other files and skips the truncated one, without waiting on the
// entry lock the truncate holds.
func TestAGroupCommitSkipsAGuardedFile(t *testing.T) {
	u, h := newHookedUnit(t)
	f, g := u.create(t, "f"), u.create(t, "g")
	u.write(t, f, 0, fill(8, 'f'))
	u.write(t, g, 0, fill(8, 'g'))
	settings := enginetest.Settings
	settings.ExistenceAge = time.Nanosecond
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	blocked, unblock := make(chan struct{}), make(chan struct{})
	h.truncate = func() { close(blocked); <-unblock }
	done := make(chan error, 1)
	go func() { done <- u.e.Truncate(context.Background(), u.share.ID, f, 2) }()
	<-blocked
	u.clock.Advance(time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.e.CommitExistence(ctx, u.share.ID, g); err != nil {
		t.Errorf("g's commit while f's truncate holds its entry: %v", err)
	}
	close(unblock)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := u.size(t, f); n != 2 {
		t.Errorf("f's size %d, want 2", n)
	}
}

// A truncate waits out a batch in flight on its file: its phase 1 starts
// only once the batch returned, and the batch's writes are committed once.
func TestATruncateWaitsOutABatchInFlight(t *testing.T) {
	u, jh := newHookedUnit(t)
	res := enginetest.NewReservations(t)
	f := u.create(t, "a")
	o, answered := res.Opts()
	_, err := u.e.Write(t.Context(), u.share.ID, f, 0, fill(16, 'a'), o)
	answered(err)
	held, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool // not a sync.Once, whose Do would hold the truncate's own sync too
	var freed sync.Once
	free := func() { freed.Do(func() { close(release) }) }
	defer free() // a failure below still lets the batch, and the unit's cleanup, finish
	jh.sync.set(func([]journal.FileID) {
		if once.CompareAndSwap(false, true) {
			close(held)
			<-release
		}
	})
	commit := make(chan error, 1)
	go func() { commit <- u.e.CommitExistence(context.Background(), u.share.ID, f) }()
	<-held
	truncated := make(chan error, 1)
	go func() { truncated <- u.e.Truncate(context.Background(), u.share.ID, f, 4) }()
	select {
	case err := <-truncated:
		t.Fatalf("the truncate answered %v while a batch held its file", err)
	case <-time.After(100 * time.Millisecond):
	}
	free()
	for _, c := range []chan error{commit, truncated} {
		select {
		case err := <-c:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the commit or the truncate never returned once the batch was released")
		}
	}
	if n := u.size(t, f); n != 4 {
		t.Errorf("size %d, want 4", n)
	}
	if n := res.Outstanding(); n != 0 {
		t.Errorf("%d writes without their Done", n)
	}
}

// A clone registering the extent of a truncate in flight waits until the
// truncate's phase 1 committed.
func TestACloneWaitsOutATruncateInFlight(t *testing.T) {
	x := &removing{}
	c, h := hooked(unitConfig{deps: []func(*engine.Deps){onRemove(x.remove)}})
	u := cloneUnitWith(t, c)
	h.e = u.e
	f, dst := u.create(t, "src"), u.create(t, "dst")
	u.write(t, f, 0, fill(16, 'a'))
	var phase1 atomic.Bool
	u.e.SetAfterRegister(func() error {
		if !phase1.Load() {
			t.Error("the clone registered before the truncate's phase 1")
		}
		return engine.ErrStopped
	})
	cloned := make(chan error, 1)
	h.guardedSync(&h.sync, f, func() {
		go func() {
			cloned <- u.e.Clone(context.Background(), u.share.ID, f, u.share.ID, dst, vfserr.Extent{SrcOff: 0, DstOff: 0, Len: 8})
		}()
		time.Sleep(50 * time.Millisecond)
	})
	x.on = func() { phase1.Store(true) }
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err != nil {
		t.Fatal(err)
	}
	if err := <-cloned; err != engine.ErrStopped {
		t.Errorf("clone: %v, want it stopped once registered", err)
	}
}

// A truncate or a deallocate into an extent a clone registered as its
// source, or anywhere in a file holding its destination, answers DelayClone
// with nothing removed; a deallocate starting a byte past the source extent
// is served.
func TestAChangeIntoARegistrationIsDelayClone(t *testing.T) {
	truncate := func(u *unit, f entity.FileID, _ int64) error { return u.e.Truncate(t.Context(), u.share.ID, f, 4) }
	deallocate := func(u *unit, f entity.FileID, off int64) error {
		return u.e.Deallocate(t.Context(), u.share.ID, f, off, 4)
	}
	for _, c := range []struct {
		name    string
		change  func(u *unit, f entity.FileID, off int64) error
		onDst   bool
		off     int64
		refused bool
	}{
		{"a truncate of the source", truncate, false, 0, true},
		{"a truncate of the destination", truncate, true, 0, true},
		{"a deallocate inside the source extent", deallocate, false, 2, true},
		{"a deallocate a byte past the source extent", deallocate, false, 8, false},
		{"a deallocate in the destination, outside its extent", deallocate, true, 0, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			u := cloneUnit(t)
			src, dst := u.create(t, "src"), u.create(t, "dst")
			u.write(t, src, 0, fill(16, 's'))
			in, out := make(chan struct{}), make(chan struct{})
			u.e.SetAfterRegister(func() error { close(in); <-out; return engine.ErrStopped })
			cloned := u.startClone(context.Background(), src, dst, vfserr.Extent{DstOff: 1 << 20, Len: 8})
			<-in
			f := src
			if c.onDst {
				f = dst
			}
			err := c.change(u, f, c.off)
			close(out)
			if err := <-cloned; !errors.Is(err, engine.ErrStopped) {
				t.Errorf("clone: %v, want it stopped once registered", err)
			}
			if c.refused && !isDelay(err, vfserr.DelayClone) {
				t.Errorf("%s: %v, want ErrDelay(DelayClone)", c.name, err)
			}
			if !c.refused && err != nil {
				t.Errorf("%s: %v, want it served", c.name, err)
			}
		})
	}
}

// A truncate at or above the size the file's operations leave is a grow: no
// phase 1, and the group commit commits the new size.
func TestATruncateUpIsAGrow(t *testing.T) {
	x := &removing{}
	u := newUnit(t, onRemove(x.remove))
	h, made := u.fs.Create(t, u.fs.Admin, u.fs.Root, "a", metadata.Regular(0o644))
	f := made.ID
	u.clock.Advance(time.Since(u.clock.Now()) + time.Hour) // past the store's own time of the create
	u.write(t, f, 0, fill(4, 'a'))
	u.clock.Advance(time.Minute)
	at := u.clock.Now()
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 100); err != nil {
		t.Fatal(err)
	}
	if n := x.removes.Load(); n != 0 {
		t.Errorf("a truncate up made %d removals", n)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if n := u.size(t, f); n != 100 {
		t.Errorf("size %d, want 100", n)
	}
	// POSIX ftruncate moves both times whenever the size changes, up as well
	// as down.
	got, err := u.fs.Store.Files().Get(t.Context(), u.fs.Admin, h)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Modify.Equal(at) || !got.Change.Equal(at) {
		t.Errorf("modify %v, change %v; want both the truncate's %v", got.Modify, got.Change, at)
	}
}

// A Commit on a file whose truncate is in flight waits for the truncate
// rather than asking batch after batch, each of which skips the file.
func TestACommitWaitsOutATruncateInFlight(t *testing.T) {
	u, h := newHookedUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, fill(8, 'a'))
	var takes atomic.Int32
	u.e.OnTake(func() { takes.Add(1) })
	blocked, unblock := make(chan struct{}), make(chan struct{})
	// Held in phase 1's sync, past the journal's truncate: the guard is held
	// and the entry's lock is free.
	h.guardedSync(&h.sync, f, func() { close(blocked); <-unblock })
	done := make(chan error, 1)
	go func() { done <- u.e.Truncate(context.Background(), u.share.ID, f, 2) }()
	<-blocked
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_ = u.e.CommitExistence(ctx, u.share.ID, f)
	close(unblock)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := takes.Load(); n > 2 {
		t.Errorf("%d batches took the guarded file while its Commit waited, want at most 2", n)
	}
}

// A deallocate's phase 1 records the extent as one hole at once, stages no
// zeros through the journal's write, drawing the journal's one version for
// its marker alone, and a write into the extent after it reads back.
func TestADeallocateRecordsItsHoleAtOnce(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	next := u.j.Stats().NextVersion.Counter
	if err := u.e.Deallocate(t.Context(), u.share.ID, f, 4, 8); err != nil {
		t.Fatal(err)
	}
	if n := u.j.Stats().NextVersion.Counter - next; n != 1 {
		t.Errorf("a deallocate drew %d versions from the journal, want its marker's alone", n)
	}
	run, hole, err := u.fs.Store.Existence().Allocation(t.Context(), u.share.ID, f, 4, 0)
	if err != nil || !hole || run != (entity.Extent{Offset: 4, Length: 8}) {
		t.Errorf("at 4 after phase 1: %+v hole %v, %v; want the hole [4, 12)", run, hole, err)
	}
	u.write(t, f, 6, []byte("bb"))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := u.e.Read(t.Context(), u.share.ID, f, 4, got); err != nil || string(got) != "\x00\x00bb" {
		t.Errorf("read [4, 8): %q, %v; want two zeros then the write", got, err)
	}
}

// conflictingRemove is the store's existence view answering every removal a
// conflict while on, counting the removals it answered.
type conflictingRemove struct {
	on    atomic.Bool
	calls atomic.Int32
}

func (x *conflictingRemove) remove(ctx context.Context, next engine.Existence, share entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
	x.calls.Add(1)
	if x.on.Load() {
		return metadata.ErrConflict
	}
	return next.Remove(ctx, share, file, epoch, op, pending, nil)
}

// retriedTruncate truncates f to size with its phase 1 conflictingRemove,
// staging a write of [off, off+n) above it while phase 1 retries, and
// returns once the queue retried phase 1 at least once, with the truncate's
// version.
func (u *unit) retriedTruncate(t *testing.T, x *conflictingRemove, f entity.FileID, size, off int64, n int) journal.Version {
	t.Helper()
	x.on.Store(true)
	var d *vfserr.Delay
	if err := u.e.Truncate(t.Context(), u.share.ID, f, size); !errors.As(err, &d) || d.Cause != vfserr.DelayConflict {
		t.Fatalf("a conflictingRemove truncate: %v, want ErrDelay(DelayConflict)", err)
	}
	u.write(t, f, off, fill(n, 'b'))
	u.until(t, "the queue retrying phase 1", func() bool { return x.calls.Load() >= 2 })
	p := u.e.Pending(f)
	if len(p) < 2 || p[len(p)-2].Len != 0 {
		t.Fatalf("pending %+v, want the truncate and the write above it last", p)
	}
	return p[len(p)-2].Version
}

// RFC 8 §5.1, R48: a removal's phase 1 commits the writes pending below it
// with the runs each supersedes, as the group commit does.
func TestARemovalsPhaseOnePassesTheRunsEachWriteSupersedes(t *testing.T) {
	var mu sync.Mutex
	var ops []metadata.PendingOp // the pending operations each Remove commits
	u := newUnit(t, onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
		mu.Lock()
		ops = append(ops, pending...)
		mu.Unlock()
		return next.Remove(ctx, s, file, epoch, op, pending, nil)
	}))
	f := u.create(t, "a")
	u.write(t, f, 0, make([]byte, 8))
	u.write(t, f, 2, make([]byte, 4))
	if err := u.e.Truncate(t.Context(), u.share.ID, f, 4); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := [][]entity.Extent{nil, {entity.ExtentOf(2, 6)}}
	if len(ops) != len(want) {
		t.Fatalf("phase 1 committed %d operations, want the %d writes", len(ops), len(want))
	}
	for i, op := range ops {
		if !slices.Equal(op.Over, want[i]) {
			t.Errorf("write %d passed Over %v, want %v", i, op.Over, want[i])
		}
	}
}

// commitAll over a file whose removal holds its guard waits for the guard
// rather than asking for batch after batch that each skip the file.
func TestCommitAllWaitsForARemovalsGuardWithoutSpinning(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{}) // each Remove, once entered is closed, holds until release is
	var once sync.Once
	u := newUnit(t, onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
		once.Do(func() { close(entered) })
		<-release
		return next.Remove(ctx, s, file, epoch, op, pending, nil)
	}))
	f := u.create(t, "a")
	u.write(t, f, 0, make([]byte, 8))
	truncated := make(chan error, 1)
	go func() { truncated <- u.e.Truncate(context.Background(), u.share.ID, f, 4) }()
	<-entered
	var takes atomic.Int64
	u.e.OnTake(func() { takes.Add(1) })
	all := make(chan error, 1)
	go func() { all <- u.e.CommitAll(context.Background(), u.rec) }()
	time.Sleep(100 * time.Millisecond)
	if n := takes.Load(); n > 5 {
		t.Errorf("%d batches in 100 ms while a removal held the only due file", n)
	}
	close(release)
	if err := <-truncated; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-all:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("commitAll did not return once the removal's guard was released")
	}
}

// A truncate waits only for the writes admitted before it: writes arriving
// while it waits wait for it in turn, so writers overlapping each other do
// not hold it, and its guard, to its deadline.
func TestATruncateWaitsOnlyForTheWritesAdmittedBeforeIt(t *testing.T) {
	u, jh := newHookedUnit(t)
	f := u.create(t, "a")
	jh.written.set(func() { time.Sleep(5 * time.Millisecond) }) // each write stays admitted a while
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(w) * time.Millisecond) // staggered, so one is always admitted
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = u.e.Write(context.Background(), u.share.ID, f, int64(8*w), make([]byte, 8), engine.WriteOpts{Done: func() {}})
			}
		}()
	}
	defer func() { close(stop); wg.Wait() }()
	time.Sleep(20 * time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := u.e.Truncate(ctx, u.share.ID, f, 4); err != nil {
		t.Fatalf("a truncate among overlapping writers: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("the truncate took %v among overlapping writers, waiting on writes admitted after it", took)
	}
}

// A write arriving while a truncate waits out an earlier write reaches the
// journal after the truncate, never ahead of it with a lower version, so the
// truncate does not cut it.
func TestAWriteArrivingWhileATruncateWaitsLandsAfterIt(t *testing.T) {
	u, jh := newHookedUnit(t)
	f := u.create(t, "a")
	hold, held := make(chan struct{}), make(chan struct{})
	var first sync.Once
	jh.written.set(func() { first.Do(func() { close(held); <-hold }) })
	wrote := make(chan error, 2)
	go func() {
		_, err := u.e.Write(context.Background(), u.share.ID, f, 0, make([]byte, 8), engine.WriteOpts{Done: func() {}})
		wrote <- err
	}()
	<-held // the first write is admitted and in the journal, not yet inserted
	truncated := make(chan error, 1)
	go func() { truncated <- u.e.Truncate(context.Background(), u.share.ID, f, 4) }()
	time.Sleep(20 * time.Millisecond) // the truncate waits out the first write
	go func() {
		_, err := u.e.Write(context.Background(), u.share.ID, f, 8, make([]byte, 8), engine.WriteOpts{Done: func() {}})
		wrote <- err
	}()
	time.Sleep(20 * time.Millisecond) // the second write arrives while the truncate waits
	close(hold)
	for range 2 {
		if err := <-wrote; err != nil {
			t.Fatal(err)
		}
	}
	if err := <-truncated; err != nil {
		t.Fatal(err)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if n := u.size(t, f); n != 16 {
		t.Errorf("size %d, want 16: the write that arrived while the truncate waited was cut by it", n)
	}
}

// A removal whose phase 1 the store refuses for a pending operation below it,
// a grow under the committed size here, through the real store, ends: the
// refused operations leave the entry, logged as lost, and the guard is
// released, rather than committing the same operations again forever with
// the guard held.
func TestARemovalRefusedForAnOperationBelowItEnds(t *testing.T) {
	logs := newLogRecorder()
	u := newUnit(t, func(d *engine.Deps) { d.Logger = slog.New(logs) })
	f := u.create(t, "a")
	u.write(t, f, 0, make([]byte, 100))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if err := u.e.StageGrow(u.share.ID, f, 10); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.e.Truncate(ctx, u.share.ID, f, 4); !errors.Is(err, vfserr.ErrInvalid) {
		t.Errorf("a truncate the store refuses: %v, want ErrInvalid, as a retry fails the same way", err)
	}
	eventually(t, "the refused removal releases the guard", func() bool { return !u.e.GuardHeld(f) })
	if n := u.e.FileEntries(); n != 0 {
		t.Errorf("%d entries left: the refused operations stayed pending", n)
	}
	lost := 0
	for _, r := range logs.records() {
		if strings.Contains(r.Message, "dropped as lost") {
			lost++
		}
	}
	if lost != 1 {
		t.Errorf("%d logs of the refused operations dropped as lost, want one", lost)
	}
}

// The removal queue's store calls, a retried phase 1 among them, carry the
// retrying-owner mark; the call's own first try does not.
func TestARemovalRunsStoreCallsCarryTheRetryingOwnerMark(t *testing.T) {
	var on atomic.Bool // each Remove conflicts while on
	var mu sync.Mutex
	var marked []bool // for each Remove, whether its context carries the mark
	u := newUnit(t, onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
		mu.Lock()
		marked = append(marked, engine.RetryingOwner(ctx))
		mu.Unlock()
		if on.Load() {
			return metadata.ErrConflict
		}
		return next.Remove(ctx, s, file, epoch, op, pending, nil)
	}))
	f := u.create(t, "a")
	u.write(t, f, 0, fill(16, 'a'))
	on.Store(true)
	_ = u.e.Truncate(t.Context(), u.share.ID, f, 4)
	on.Store(false)
	u.until(t, "the queue committing phase 1", func() bool { return !u.e.GuardHeld(f) })
	mu.Lock()
	defer mu.Unlock()
	if len(marked) < 2 {
		t.Fatalf("%d Remove calls, want the call's try and the queue's", len(marked))
	}
	if marked[0] {
		t.Error("the call's own phase 1 is marked as a retrying owner's")
	}
	for i, m := range marked[1:] {
		if !m {
			t.Errorf("the queue's Remove %d is not marked as a retrying owner's", i+1)
		}
	}
}

// A release of a file already gone succeeds, whether it had writes pending
// or not: the file is released already.
func TestAReleaseOfAGoneFileSucceeds(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprint("pending writes ", pending), func(t *testing.T) {
			u := newUnit(t, onRemove(func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error {
				return entity.ErrStale // every Remove finds the file gone
			}))
			f := u.create(t, "a")
			if pending {
				u.write(t, f, 0, fill(8, 'a'))
			}
			if retry, err := u.e.Delete(t.Context(), u.share.ID, f); err != nil || retry != nil {
				t.Errorf("a release of a gone file: %v, %v; want nil", retry, err)
			}
		})
	}
}

// A deallocate of no byte on a share not bound is refused like any other,
// not answered done before the binding is looked up.
func TestAnEmptyDeallocateOnAnUnboundShareIsRefused(t *testing.T) {
	u := newUnit(t)
	if err := u.e.Deallocate(t.Context(), entity.NewShareID(), u.create(t, "a"), 0, 0); err == nil {
		t.Error("an empty deallocate on a share not bound succeeded")
	}
}
