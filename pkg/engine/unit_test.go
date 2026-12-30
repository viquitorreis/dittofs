package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/openstate"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// unit is enginetest's unit composition as the engine's tests read it, its
// journal seen through recJournal, which records each Share and Close.
type unit struct {
	e     *engine.Engine
	j     *enginetest.FakeJournal
	rec   *recJournal // the engine's view of j, which records each Share and Close
	ev    *events     // the order the journal and its handles were closed in
	fs    *metadatatest.FS
	clock *sim.TestClock
	limit uint64 // the fake journal's version limit once the unit was built
	share engine.Share
	h     engine.Handle    // the share's handle on the fake journal, as its Share returned it
	tb    *openstate.Table // the open-state table, the engine's CloneHold, if openState asked for it
	sink  *enginetest.Sink // tb's sink
	x     *enginetest.Unit // the composition the fields above are read from
	puts  *enginetest.Puts // the put ports passOver fills, composed at its first call
}

// unitLimit is a version above every one the fake journal issues in a unit
// test, whose versions follow the clock in nanoseconds.
const unitLimit = 1 << 62

// unitConfig is what a test asks of newUnitWith.
type unitConfig struct {
	deps       []func(*engine.Deps)              // each changes the engine's Deps before New
	unbound    bool                              // leaves the share unbound: the test binds what it needs
	unstarted  bool                              // leaves the engine unstarted, and so the share unbound
	wrap       func(engine.Handle) engine.Handle // hands the engine every handle the fake journal opens through it
	kv         func(kv.KV) kv.KV                 // wraps the store's kv.KV
	openState  bool                              // holds clones in the real open-state table; otherwise noHolds
	storeClock func() time.Time                  // the store's clock; nil is time.Now
	heapSlack  uint64                            // the live heap growth the test may leave; 0 is the default
}

// newUnit is the unit with its share bound, each of deps changing the
// engine's Deps before New.
func newUnit(t *testing.T, deps ...func(*engine.Deps)) *unit {
	t.Helper()

	return newUnitWith(t, unitConfig{deps: deps})
}

// newUnitOver is newUnit with the store's kv.KV wrapped by wrap.
func newUnitOver(t *testing.T, wrap func(kv.KV) kv.KV, deps ...func(*engine.Deps)) *unit {
	t.Helper()

	return newUnitWith(t, unitConfig{deps: deps, kv: wrap})
}

// newUnitWith is the unit as c asks.
func newUnitWith(t *testing.T, c unitConfig) *unit {
	t.Helper()

	u := &unit{ev: &events{}}
	deps := c.deps
	if !c.openState {
		deps = append([]func(*engine.Deps){func(d *engine.Deps) { d.Holds = noHolds{} }}, deps...)
	}
	x := enginetest.NewUnit(t, enginetest.UnitOptions{
		Deps: deps,
		Journal: func(j *enginetest.FakeJournal) engine.Journal {
			u.rec = &recJournal{FakeJournal: j, wrap: c.wrap, ev: u.ev}
			return u.rec
		},
		KV:         c.kv,
		Unbound:    c.unbound,
		Unstarted:  c.unstarted,
		OpenState:  c.openState,
		StoreClock: c.storeClock,
		HeapSlack:  c.heapSlack,
		Stop:       (*engine.Engine).CloseGroupCommits,
	})
	u.x, u.e, u.j, u.fs, u.clock, u.share, u.tb, u.sink = x, x.E, x.J, x.FS, x.Clock, x.Share, x.Opens, x.Sink

	if c.unstarted {
		return u
	}

	if !c.unbound {
		u.h = u.rec.raw(0)
	}
	u.limit = u.j.Stats().VersionLimit.Counter

	return u
}

// create creates an empty file in the unit's share.
func (u *unit) create(t *testing.T, name string) entity.FileID {
	t.Helper()
	return u.x.Create(t, name)
}

// bindShare binds another share on the unit's journal, in namespace ns.
func (u *unit) bindShare(t *testing.T, name string, ns entity.NamespaceID) entity.ShareID {
	t.Helper()
	return u.x.BindShare(t, name, ns)
}

// memKV is a fresh in-memory kv.KV, closed when the test ends.
func memKV(tb testing.TB) kv.KV {
	db, err := badgerkv.Open(badgerkv.Options{})
	if err != nil {
		tb.Fatal(err)
	}

	tb.Cleanup(func() {
		_ = db.Close()
	})

	return db
}

// recJournal is the engine's view of a fake journal: it records the floor of
// every Share call and each handle it returned, closed or not, and hands the
// engine each handle through wrap when a test sets one.
type recJournal struct {
	*enginetest.FakeJournal
	wrap     func(engine.Handle) engine.Handle
	closeErr error // every handle's Close answers it, after closing the handle
	ev       *events

	failForgets int // the next Forget calls that fail, guarded by mu

	// noMarks reports no sync marks, as the real journal does, so a marks
	// write sets no key.
	noMarks atomic.Bool

	mu      sync.Mutex
	floors  []journal.Version
	limits  []int64 // the limit each Share call passed, beside its floor
	handles []*recHandle
}

func (j *recJournal) SyncMarks() []entity.SyncMark {
	if j.noMarks.Load() {
		return nil
	}
	return j.FakeJournal.SyncMarks()
}

func (j *recJournal) Share(
	tag journal.ShareTag,
	limit int64,
	floor journal.Version,
) (engine.Handle, error) {
	j.mu.Lock()
	j.floors = append(j.floors, floor)
	j.limits = append(j.limits, limit)
	j.mu.Unlock()

	h, err := j.FakeJournal.Share(tag, limit, floor)
	if err != nil {
		return nil, err
	}

	// A Share of a tag whose handle is open returns that handle, so it is
	// recorded once and returned as it was the first time.
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, had := range j.handles {
		if had.Handle == h {
			return had.out, nil
		}
	}
	rh := &recHandle{
		Handle:   h,
		closeErr: j.closeErr,
		tag:      tag,
		ev:       j.ev,
	}
	rh.out = rh
	if j.wrap != nil {
		rh.out = j.wrap(rh)
	}
	j.handles = append(j.handles, rh)

	return rh.out, nil
}

// Close records the journal's close in the event log.
func (j *recJournal) Close() error {
	j.ev.add("journal close")

	return j.FakeJournal.Close()
}

// Forget fails while failForgets is set, and is the fake journal's otherwise.
func (j *recJournal) Forget(ctx context.Context, tag journal.ShareTag) error {
	j.mu.Lock()
	fail := j.failForgets > 0

	if fail {
		j.failForgets--
	}

	j.mu.Unlock()

	if fail {
		return errInjected
	}

	return j.FakeJournal.Forget(ctx, tag)
}

// shares is the count of Share calls, refused ones included.
func (j *recJournal) shares() int {
	j.mu.Lock()

	defer j.mu.Unlock()

	return len(j.floors)
}

// floor is the floor the i-th Share call passed.
func (j *recJournal) floor(i int) journal.Version {
	j.mu.Lock()

	defer j.mu.Unlock()

	return j.floors[i]
}

// limit is the limit the i-th Share call passed.
func (j *recJournal) limit(i int) int64 {
	j.mu.Lock()

	defer j.mu.Unlock()

	return j.limits[i]
}

// open is the count of handles returned and not closed.
func (j *recJournal) open() int {
	j.mu.Lock()

	defer j.mu.Unlock()

	n := 0

	for _, h := range j.handles {
		if !h.closed.Load() {
			n++
		}
	}

	return n
}

// raw is the fake's own i-th handle.
func (j *recJournal) raw(i int) engine.Handle {
	j.mu.Lock()

	defer j.mu.Unlock()

	return j.handles[i].Handle
}

// handle is the engine's view of the i-th handle the journal opened.
func (j *recJournal) handle(i int) *recHandle {
	j.mu.Lock()

	defer j.mu.Unlock()

	return j.handles[i]
}

// recHandle records its Close.
type recHandle struct {
	engine.Handle
	closed   atomic.Bool
	closeErr error
	failNext atomic.Bool // the next Close fails without closing, as the journal's does
	tag      journal.ShareTag
	ev       *events
	out      engine.Handle // what Share returned for it, wrapped when the unit wraps
}

func (h *recHandle) Close() error {
	h.ev.add(fmt.Sprintf("handle close %d", h.tag))

	if h.failNext.CompareAndSwap(true, false) {
		return errInjected
	}

	h.closed.Store(true)

	err := h.Handle.Close()

	if h.closeErr != nil {
		return h.closeErr
	}

	return err
}

// noHolds stands for the open-state view no unit test reaches: a call to it
// is a test's bug.
type noHolds struct {
	engine.CloneHold
}

// A share with no binding is ErrDelay with DelayFrozen, its binding still to
// come, and the bound share is found.
func TestAnUnboundShareIsFrozen(t *testing.T) {
	u := newUnit(t)
	if err := u.e.BindingOf(u.share.ID); err != nil {
		t.Errorf("the bound share: %v", err)
	}
	var d *vfserr.Delay
	if err := u.e.BindingOf(entity.NewShareID()); !errors.As(err, &d) || d.Cause != vfserr.DelayFrozen {
		t.Errorf("a share with no binding: %v, want ErrDelay(DelayFrozen)", err)
	}
}

// A lookup of a file with no entry allocates nothing and creates nothing.
func TestALookupCreatesNoEntry(t *testing.T) {
	u := newUnit(t)
	f := entity.NewFileID()
	if n := testing.AllocsPerRun(100, func() { _ = u.e.HasEntry(f) }); n != 0 {
		t.Errorf("a lookup of an absent file allocates %v times", n)
	}
	if n := u.e.FileEntries(); n != 0 {
		t.Errorf("after lookups, %d entries; want none", n)
	}
}

// An entry lives only while it holds something: a pending operation keeps
// it, and dropping the last removes it.
func TestAnEntryLivesWhileItHoldsSomething(t *testing.T) {
	u := newUnit(t)
	f := entity.NewFileID()
	drop := u.e.AddPending(f, 0, 4)
	if !u.e.HasEntry(f) {
		t.Fatal("a file with a pending write has no entry")
	}
	drop()
	if u.e.HasEntry(f) || u.e.FileEntries() != 0 {
		t.Errorf("after its last operation dropped: entry %v, %d entries; want none", u.e.HasEntry(f), u.e.FileEntries())
	}
}

// One file's entry lock held, and a caller waiting for it, hold up no other
// file in the same shard: its lookup, insert and release complete meanwhile,
// and record no lock wait. A shard lock held across an entry wait, or a
// stripe two files share, fails it.
func TestAHeldEntryHoldsUpNoOtherFile(t *testing.T) {
	u := newUnit(t)
	a := entity.NewFileID()
	b := entity.NewFileID()
	for !u.e.SameShard(a, b) {
		b = entity.NewFileID()
	}
	dropA := u.e.AddPending(a, 0, 1) // a stays in its shard, so releasing it takes no shard lock
	release := u.e.HoldEntry(a)
	waited := make(chan struct{})
	go func() { defer close(waited); u.e.HoldEntry(a)() }()
	deadline := time.Now().Add(time.Second)
	for u.e.FileStateWaiting() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the second caller of the held file never waited")
		}
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		u.e.AddPending(b, 0, 1)()
		_ = u.e.HasEntry(b)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Error("a second file in the held file's shard waited on it")
	}
	if n := u.e.Stats().FileStateLockWaits.Count; n != 0 {
		t.Errorf("the second file's operations recorded %d lock waits", n)
	}
	release()
	<-waited
	<-done
	dropA()
}

// A caller that waited on an entry which was emptied and removed meanwhile
// takes the file's new entry, never the removed one: its operation stays
// visible, in the shard's map. Taking the dead entry, or not marking it dead,
// puts the operation into an entry nothing finds again.
func TestAWaiterOnARemovedEntryTakesTheNewOne(t *testing.T) {
	u := newUnit(t)
	f := entity.NewFileID()
	release := u.e.HoldEntry(f) // empty: removed when released
	added := make(chan struct{})
	go func() { defer close(added); u.e.AddPending(f, 0, 1) }()
	deadline := time.Now().Add(time.Second)
	for u.e.FileStateWaiting() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the adder never waited")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	<-added
	if !u.e.HasEntry(f) || len(u.e.Pending(f)) != 1 {
		t.Errorf("after the wait: entry %v, %d pending; want the entry with the one operation", u.e.HasEntry(f), len(u.e.Pending(f)))
	}
}

// A wait for an entry's lock is recorded in the file_state series, timed by
// the clock; a lock taken without waiting records nothing.
func TestALockWaitIsRecorded(t *testing.T) {
	u := newUnit(t)
	f := entity.NewFileID()
	u.e.HoldEntry(f)() // uncontended
	if n := u.e.Stats().FileStateLockWaits.Count; n != 0 {
		t.Fatalf("an uncontended lock recorded %d waits", n)
	}
	release := u.e.HoldEntry(f)
	done := make(chan struct{})
	go func() { defer close(done); u.e.HoldEntry(f)() }()
	deadline := time.Now().Add(time.Second)
	for u.e.FileStateWaiting() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the second caller never waited")
		}
		time.Sleep(time.Millisecond)
	}
	u.clock.Advance(3 * time.Second)
	release()
	<-done
	if w := u.e.Stats().FileStateLockWaits; w.Count != 1 || w.Total < 3*time.Second {
		t.Errorf("file_state waits: %d totalling %v; want one of at least 3s", w.Count, w.Total)
	}
}

// Writers on 64 files at once, under the race detector, leave no entry.
func TestWritersOn64Files(t *testing.T) {
	u := newUnit(t)
	var wg sync.WaitGroup
	for range 64 {
		f := entity.NewFileID()
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 100 {
					u.e.AddPending(f, 0, 1)()
				}
			}()
		}
	}
	wg.Wait()
	if n := u.e.FileEntries(); n != 0 {
		t.Errorf("after every writer dropped its operations, %d entries remain", n)
	}
}

// A pending operation holds no bytes: no field is a slice or array of
// bytes, so the engine keeps no copy of what the journal holds.
func TestAPendingOperationHoldsNoBytes(t *testing.T) {
	typ := reflect.TypeFor[engine.PendingOpType]()
	for i := range typ.NumField() {
		f := typ.Field(i)
		k := f.Type.Kind()
		if (k == reflect.Slice || k == reflect.Array) && f.Type.Elem().Kind() == reflect.Uint8 {
			t.Errorf("pending operation field %s is %s: a copy of the payload", f.Name, f.Type)
		}
	}
}

// commitFn answers an existence commit in place of the store, next.
type commitFn func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error)

// commitHook is the store with its existence commits answered by f.
type commitHook struct {
	engine.Existence
	f commitFn
}

func (x commitHook) Commit(ctx context.Context, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	return x.f(ctx, x.Existence, p, marks)
}

// onCommit has f answer the unit's existence commits.
func onCommit(f commitFn) func(*engine.Deps) {
	return func(d *engine.Deps) { d.Existence = commitHook{d.Existence, f} }
}

// removeFn answers a phase 1's Remove in place of the store, next.
type removeFn func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp) error

// removeHook is the store with its removals answered by f.
type removeHook struct {
	engine.Existence
	f removeFn
}

func (x removeHook) Remove(ctx context.Context, s entity.ShareID, file entity.FileID, epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp, marks *metadata.MarksWrite) error {
	return x.f(ctx, x.Existence, s, file, epoch, op, pending)
}

// onRemove has f answer the unit's removals.
func onRemove(f removeFn) func(*engine.Deps) {
	return func(d *engine.Deps) { d.Existence = removeHook{d.Existence, f} }
}

// resumeFn answers a phase 2's Resume in place of the store, next.
type resumeFn func(ctx context.Context, next heldResume, s entity.ShareID, file entity.FileID) (bool, error)

// heldResume is the store's Resume for a caller that holds the clone at held.
type heldResume struct {
	content engine.Content
	held    entity.JournalVersion
}

func (x heldResume) Resume(
	ctx context.Context,
	s entity.ShareID,
	file entity.FileID,
) (bool, error) {
	return x.content.Resume(ctx, s, file, x.held)
}

// resumeHook is the store with its Resumes answered by f.
type resumeHook struct {
	engine.Content
	f resumeFn
}

func (x resumeHook) Resume(
	ctx context.Context,
	s entity.ShareID,
	file entity.FileID,
	held entity.JournalVersion,
) (bool, error) {
	return x.f(ctx, heldResume{x.Content, held}, s, file)
}

// onResume has f answer the unit's Resumes.
func onResume(f resumeFn) func(*engine.Deps) {
	return func(d *engine.Deps) { d.Content = resumeHook{d.Content, f} }
}

// allocationFn answers an Allocation in place of the store, next.
type allocationFn func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, off, limit int64) (entity.Extent, bool, error)

// allocationHook is the store with its Allocations answered by f.
type allocationHook struct {
	engine.Existence
	f allocationFn
}

func (x allocationHook) Allocation(ctx context.Context, s entity.ShareID, file entity.FileID, off, limit int64) (entity.Extent, bool, error) {
	return x.f(ctx, x.Existence, s, file, off, limit)
}

// onAllocation has f answer the unit's Allocations.
func onAllocation(f allocationFn) func(*engine.Deps) {
	return func(d *engine.Deps) { d.Existence = allocationHook{d.Existence, f} }
}

// overwritesFn answers an Overwrites read in place of the store, next.
type overwritesFn func(ctx context.Context, next engine.Existence, s entity.ShareID, file entity.FileID, xs []entity.Extent) (bool, error)

// overwritesHook is the store with its Overwrites reads answered by f.
type overwritesHook struct {
	engine.Existence
	f overwritesFn
}

func (x overwritesHook) Overwrites(ctx context.Context, s entity.ShareID, file entity.FileID, xs []entity.Extent) (bool, error) {
	return x.f(ctx, x.Existence, s, file, xs)
}

// onOverwrites has f answer the unit's Overwrites reads.
func onOverwrites(f overwritesFn) func(*engine.Deps) {
	return func(d *engine.Deps) { d.Existence = overwritesHook{d.Existence, f} }
}

// events is the order things happened in, appended by the parts of a test.
// A nil log records nothing.
type events struct {
	mu  sync.Mutex
	log []string

	// onAdd, when set before the first event, is called with each event
	// after it is recorded.
	onAdd func(what string)
}

// add appends one event.
func (l *events) add(what string) {
	if l == nil {
		return
	}

	l.mu.Lock()
	l.log = append(l.log, what)
	l.mu.Unlock()

	if l.onAdd != nil {
		l.onAdd(what)
	}
}

// list is the events so far.
func (l *events) list() []string {
	l.mu.Lock()

	defer l.mu.Unlock()

	return slices.Clone(l.log)
}
