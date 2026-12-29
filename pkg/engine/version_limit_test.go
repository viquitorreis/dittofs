package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// testBlock is the version block of the raise tests: half of it, 2048, is
// above the rate term of every rate they hold steady.
const testBlock = 4096

// drawFile is the file the raise tests draw versions for: Draw takes no
// lock and creates no entry, so any file does.
var drawFile = entity.FileID{0xd7}

// newRaiser is the started engine of a raise test: the starter's, with a
// block of testBlock, its raises tracked for WaitRaises, and an existence age
// of age, or no settings at all when age is zero.
func newRaiser(t *testing.T, age time.Duration, opts ...starterOption) *starter {
	t.Helper()

	if age == 0 {
		opts = append(opts, noApply())
	}

	s := newStarter(t, append(opts, withBlock(testBlock))...)
	s.e.TrackRaisesForTest()

	// Registered after the store's own cleanup, so it runs before the store
	// closes: a raise still retrying on the test clock is cancelled and
	// joined, not left to fail against a closed store.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

		defer cancel()

		// A journal the test closed itself is reported by the engine's Close
		// as unavailable: that is the answer, not a failure.
		err := s.e.Close(ctx)
		if s.journalClosed && errors.Is(err, vfserr.ErrUnavailable) {
			return
		}

		if err != nil {
			t.Errorf("close the engine: %v", err)
		}
	})

	if age != 0 {
		applyAge(t, s, age)
	}

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	return s
}

// withBlock gives the engine a version block of n.
func withBlock(n uint64) starterOption {
	return withStartDeps(func(d *engine.Deps) { d.VersionBlock = n })
}

// applyAge applies settings with an existence age of age.
func applyAge(t *testing.T, s *starter, age time.Duration) {
	t.Helper()

	settings := enginetest.Settings
	settings.ExistenceAge = age
	err := s.e.Apply(settings)
	if err != nil {
		t.Fatal(err)
	}
}

// drawN draws n versions through the first share, failing on a refusal.
func drawN(t *testing.T, s *starter, n int) {
	t.Helper()

	for range n {
		if _, err := s.e.Draw(t.Context(), s.one.ID, drawFile); err != nil {
			t.Fatalf("draw: %v", err)
		}
	}
}

// waitBound bounds a wait that correct code never reaches: the raise it
// waits for reaches the store at once, and a draw never waits.
const waitBound = 5 * time.Second

// waitForRaise waits for a raise to reach the store gate g, and fails the
// test when none does within waitBound.
func waitForRaise(t *testing.T, g *gate) {
	t.Helper()

	select {
	case <-g.entered:
	case <-time.After(waitBound):
		t.Fatal("no raise reached the store")
	}
}

// drawWhileHeld draws n versions through the first share on a goroutine of
// its own while a raise may be held, at g or waiting on the clock to retry.
// A draw that is still waiting after waitBound fails the test, and g is
// released so a raise held there can end.
func drawWhileHeld(t *testing.T, s *starter, n int, g *gate) {
	t.Helper()

	done := make(chan error, 1)

	go drawAll(s, n, done)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("draw: %v", err)
		}
	case <-time.After(waitBound):
		t.Errorf("a draw waits while a raise is held")
		g.open()
		t.FailNow()
	}
}

// drawAll is the goroutine drawWhileHeld runs: it draws n versions and sends
// the first error, or nil.
func drawAll(s *starter, n int, done chan<- error) {
	for range n {
		if _, err := s.e.Draw(context.Background(), s.one.ID, drawFile); err != nil {
			done <- err

			return
		}
	}

	done <- nil
}

// drawAtRate draws n versions at rate a second: the clock moves a second
// after every rate draws.
func drawAtRate(t *testing.T, s *starter, rate, n int) {
	t.Helper()

	for i := range n {
		drawN(t, s, 1)

		if i%rate == rate-1 {
			s.clock.Advance(time.Second)
		}
	}
}

// left is the versions the fake journal can still issue below its limit.
func left(s *starter) uint64 {
	st := s.j.Stats()

	if st.NextVersion.Counter >= st.VersionLimit.Counter {
		return 0
	}

	return st.VersionLimit.Counter - st.NextVersion.Counter
}

// limit is the version limit the fake journal holds.
func limit(s *starter) uint64 {
	return s.j.Stats().VersionLimit.Counter
}

// limitOf is share id's version limit in the store.
func limitOf(t *testing.T, s *starter, id entity.ShareID) uint64 {
	t.Helper()

	got, err := s.fs.Store.Lifecycle().VersionLimits(t.Context(), []entity.ShareID{id})
	if err != nil {
		t.Fatal(err)
	}

	return got[id].Counter()
}

// setLimit writes share id's version limit in the store at counter.
func setLimit(t *testing.T, s *starter, id entity.ShareID, counter uint64) {
	t.Helper()

	to := map[entity.ShareID]entity.JournalVersion{
		id: entity.VersionOf(counter),
	}

	if err := s.fs.Store.Lifecycle().RaiseVersionLimits(t.Context(), to); err != nil {
		t.Fatal(err)
	}
}

// logsAt is every record logged at level.
func logsAt(s *starter, level slog.Level) []slog.Record {
	s.logs.mu.Lock()

	defer s.logs.mu.Unlock()

	var out []slog.Record

	for _, r := range *s.logs.recs {
		if r.Level == level {
			out = append(out, r)
		}
	}

	return out
}

// bindInBackground binds sh on a goroutine of its own, whose stack names
// bindThird, and returns the channel its error comes on. The test waits for
// that goroutine to end before it does.
func bindInBackground(t *testing.T, s *starter, sh engine.Share) <-chan error {
	done := make(chan error, 1)
	finished := make(chan struct{})

	go bindThird(s, sh, done, finished)

	t.Cleanup(func() {
		<-finished
	})

	return done
}

// bindThird is the goroutine bindInBackground runs.
func bindThird(s *starter, sh engine.Share, done chan<- error, finished chan<- struct{}) {
	defer close(finished)

	done <- s.e.Bind(context.Background(), sh)
}

// waitingInLock reports, once it knows, whether a goroutine waits to take a
// journal's raise lock that caller, a function named as the stack names it,
// takes.
// It reports false as soon as stop holds. It spins on the scheduler, never
// on the clock, so it ends either way.
func waitingInLock(caller string, stop func() bool) bool {
	buf := make([]byte, 1<<20)

	for {
		if stop() {
			return false
		}

		n := runtime.Stack(buf, true)

		for g := range strings.SplitSeq(string(buf[:n]), "\n\n") {
			if lockedBy(g, caller) {
				return true
			}
		}

		runtime.Gosched()
	}
}

// lockedBy reports whether goroutine stack g waits in the raise lock's
// acquire called straight from caller.
func lockedBy(g, caller string) bool {
	var funcs []string

	for line := range strings.SplitSeq(g, "\n") {
		if line != "" && !strings.HasPrefix(line, "\t") && !strings.HasPrefix(line, "goroutine ") {
			funcs = append(funcs, line)
		}
	}

	for i, f := range funcs {
		if strings.Contains(f, "engine.(*versionLimit).acquire(") && i+1 < len(funcs) {
			return strings.Contains(funcs[i+1], caller)
		}
	}

	return false
}

// waiting reports whether goroutine stack g is in a wait state: anything in
// its header but running or runnable.
func waiting(g string) bool {
	header, _, _ := strings.Cut(g, "\n")
	open := strings.Index(header, "[")
	shut := strings.Index(header, "]")

	if open < 0 || shut < open {
		return false
	}

	state, _, _ := strings.Cut(header[open+1:shut], ",")

	return state != "running" && state != "runnable"
}

// raiseWaits are the frames a call parks in to wait on a raise: the raise
// lock, the wait for the raise to change the limit, and the store gate a
// held raise blocks at.
var raiseWaits = []string{
	"engine.(*versionLimit).acquire(",
	"engine.(*Engine).awaitRaise(",
	"engine_test.(*startLifecycle).RaiseVersionLimits(",
}

// waitsOnRaise reports whether goroutine stack g is parked waiting on a
// raise. Any other parked state, a mutex, a syscall or a GC assist, is not.
func waitsOnRaise(g string) bool {
	if !waiting(g) {
		return false
	}

	for _, f := range raiseWaits {
		if strings.Contains(g, f) {
			return true
		}
	}

	return false
}

// The raise is held in the store; the journal is given no new limit until
// the store has committed it, and every served share holds it after.
func TestRaiseCommitsBeforeTheJournalGetsTheLimit(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)
	g := newGate(t)
	s.lc.hold.Store(&heldRaise{
		g: g,
	})

	drawWhileHeld(t, s, 125, g)
	waitForRaise(t, g)

	if got := limit(s); got != l0 {
		t.Errorf("the journal's limit is %d while the raise waits on the store, want the start's %d", got, l0)
	}

	if got := limitOf(t, s, s.one.ID); got != l0 {
		t.Errorf("the store holds %d before the raise commits, want %d", got, l0)
	}

	g.open()
	s.e.WaitRaises(t)

	raised := limit(s)

	if raised != l0+testBlock {
		t.Fatalf("the journal's limit is %d, want one raise above %d, %d", raised, l0, l0+testBlock)
	}

	for _, id := range []entity.ShareID{s.one.ID, s.two.ID} {
		if got := limitOf(t, s, id); got < raised {
			t.Errorf("share %v holds %d below the limit the journal got, %d", id, got, raised)
		}
	}
}

// A raise has committed and waits to give the journal its limit; a share
// bound meanwhile waits for it, and holds at least the journal's final
// limit.
func TestBindWaitsForARaiseInFlight(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	third := s.spare
	g := newGate(t)
	s.j.limitGate.Store(g)

	drawWhileHeld(t, s, 125, g)
	waitForRaise(t, g)

	done := bindInBackground(t, s, third)
	// Registered after the Bind's wait, so it runs first and frees the Bind
	// should the test end early.
	t.Cleanup(g.open)
	bound := false

	// A Bind reaches the lock or ends at once; the deadline is met only by
	// a Bind stuck elsewhere.
	deadline := time.Now().Add(waitBound)
	stop := func() bool {
		select {
		case err := <-done:
			bound = true

			if err != nil {
				t.Errorf("Bind = %v", err)
			}

			return true
		default:
			return time.Now().After(deadline)
		}
	}

	if !waitingInLock("engine.(*Engine).limitAndPublish", stop) {
		if !bound {
			g.open()
			t.Fatal("the Bind neither waits on the raise lock nor ends")
		}

		t.Errorf("Bind ended, %v bound, while a raise held the journal's raise lock", bound)
	}

	g.open()
	s.e.WaitRaises(t)

	if !bound {
		if err := <-done; err != nil {
			t.Fatalf("Bind = %v", err)
		}
	}

	if got, want := limitOf(t, s, third.ID), s.j.Stats().VersionLimit.Counter; got < want {
		t.Errorf("the bound share holds %d, below the journal's limit %d", got, want)
	}
}

// A Bind that fails after its Share moved the journal's counter to the
// limit hands the raise to the journal's raise, which commits it: another
// share's draw is served again, and no share waits for a later Bind.
func TestFailedBindHandsTheRaiseToTheJournal(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	l0 := limit(s)
	setLimit(t, s, s.spare.ID, l0+3*testBlock)
	s.lc.failRaises(errors.New("store down"))

	if err := s.e.Bind(t.Context(), s.spare); err == nil {
		t.Fatal("Bind passed a failing limit raise")
	}

	s.e.WaitRaises(t)

	if got := s.j.Stats().VersionLimit.Counter; got <= l0+3*testBlock {
		t.Errorf("the journal's limit is %d, want one above the share's %d", got, l0+3*testBlock)
	}

	if _, err := s.e.Draw(t.Context(), s.one.ID, drawFile); err != nil {
		t.Errorf("a draw after the failed Bind = %v, want it served", err)
	}
}

// A Bind waiting for the raise lock ends at its context while a raise holds
// the lock across a store call (RFC 0 §10.3).
func TestBindWaitEndsAtItsContext(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	g := newGate(t)
	s.lc.hold.Store(&heldRaise{g: g})

	drawWhileHeld(t, s, 125, g)
	waitForRaise(t, g)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	finished := make(chan struct{})

	// The raise released here must end while the store is still open: one
	// that met the closed store would wait on the test clock to retry and
	// outlive the test.
	t.Cleanup(func() {
		g.open()
		<-finished
		s.e.WaitRaises(t)
	})

	go func() {
		defer close(finished)

		done <- s.e.Bind(ctx, s.spare)
	}()

	deadline := time.Now().Add(waitBound)

	if !waitingInLock("engine.(*Engine).limitAndPublish", func() bool { return time.Now().After(deadline) }) {
		t.Fatal("the Bind does not wait on the raise lock")
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Bind = %v, want its context's error", err)
		}
	case <-time.After(waitBound):
		t.Error("Bind still waits for the raise lock after its context ended")
	}
}

// A Bind waits in its own limit write; a raise woken meanwhile waits for
// the publish and gives the journal no limit above the new share's.
func TestRaiseWaitsForBindToPublish(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	third := s.spare
	g := newGate(t)
	s.lc.hold.Store(&heldRaise{
		g:     g,
		share: third.ID,
	})

	l0 := limit(s)
	done := bindInBackground(t, s, third)
	// Registered after the Bind's wait, so it runs first and frees the Bind
	// should the test end early.
	t.Cleanup(g.open)
	waitForRaise(t, g)

	drawWhileHeld(t, s, 125, g)

	moved := func() bool {
		return limit(s) != l0
	}

	// The raise woken by the draws reaches the lock at once; the deadline
	// is met only when no raise was woken at all.
	deadline := time.Now().Add(waitBound)
	stop := func() bool {
		return moved() || time.Now().After(deadline)
	}

	if !waitingInLock("engine.(*Engine).raiseOnce", stop) {
		g.open()

		if !moved() {
			t.Fatal("no raise reached the store")
		}

		t.Errorf("a raise gave the journal a limit while a Bind held the raise lock")
	}

	g.open()

	if err := <-done; err != nil {
		t.Fatalf("Bind = %v", err)
	}

	s.e.WaitRaises(t)

	if got, want := limitOf(t, s, third.ID), s.j.Stats().VersionLimit.Counter; got < want {
		t.Errorf("the bound share holds %d, below the journal's limit %d", got, want)
	}
}

// A share bound above the journal's limit moves the counter past it; the
// Bind's own raise counts from the counter, so the other shares write again
// after it.
func TestRaiseCountsFromTheCounter(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	l0 := limit(s)
	third := s.spare
	setLimit(t, s, third.ID, l0+3*testBlock)

	if err := s.e.Bind(t.Context(), third); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	if st := s.j.Stats(); st.VersionLimit.Counter <= st.NextVersion.Counter {
		t.Errorf("the Bind's raise left the journal's limit at %d, not above the counter %d", st.VersionLimit.Counter, st.NextVersion.Counter)
	}

	if _, err := s.e.Draw(t.Context(), s.one.ID, drawFile); err != nil {
		t.Errorf("another share's draw after the Bind's raise = %v", err)
	}
}

// A share created after Start, with a file committed several blocks above
// the limit Start passed, has its floor there; its Bind moves the counter
// past that limit and runs the raise itself, the new share among the shares
// raised, so its first write is served.
func TestLateShareBindRaisesItself(t *testing.T) {
	s := newRaiser(t, time.Second)
	ctx := t.Context()
	l0 := limit(s)
	late := enginetest.AddShare(t, s.fs.Store, "late", 1<<30)

	grant := entity.ShareGrant{
		Share:     late.ID,
		Principal: s.fs.Admin.Principal,
		Access:    entity.AccessAdmin,
	}

	if _, err := s.fs.Store.ControlPlane().SetGrant(ctx, grant, 0); err != nil {
		t.Fatal(err)
	}

	root, _, err := s.fs.Store.Files().Root(ctx, s.fs.Admin, late.ID)
	if err != nil {
		t.Fatal(err)
	}

	_, file := s.fs.Create(t, s.fs.Admin, root, "f", metadata.Regular(0o644))
	high := entity.VersionOf(l0 + 3*testBlock)
	pending := []metadata.PendingExistence{
		{
			Share: late.ID,
			File:  file.ID,
			Ops: []metadata.PendingOp{
				{
					Version: high,
					Kind:    metadata.OpWrite,
					Extent:  entity.Extent{Length: 4096},
					Mtime:   s.clock.Now(),
					Ctime:   s.clock.Now(),
				},
			},
		},
	}

	failed, err := s.fs.Store.Existence().Commit(ctx, pending, nil)
	if err != nil || failed[file.ID] != nil {
		t.Fatalf("commit the late share's file at %d: %v, %v", high.Counter(), err, failed[file.ID])
	}

	if err := s.e.Bind(ctx, late); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	raised := limit(s)

	if raised <= high.Counter() {
		t.Fatalf("the journal's limit is %d, want one raised above the floor %d", raised, high.Counter())
	}

	for _, id := range []entity.ShareID{s.one.ID, s.two.ID, late.ID} {
		if got := limitOf(t, s, id); got < raised {
			t.Errorf("share %v holds %d below the raised limit %d", id, got, raised)
		}
	}

	_, err = s.e.Write(
		ctx,
		late.ID,
		file.ID,
		0,
		[]byte("x"),
		engine.WriteOpts{
			Done: func() {
			},
		},
	)
	if err != nil {
		t.Errorf("the late share's first write = %v", err)
	}
}

// The raise falls due on the version that crosses the trigger, a write's
// here, with the clock standing still: the trigger is evaluated on every version, never on a
// timer.
func TestRaiseDueOnNextDraw(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)

	drawAtRate(t, s, 10, 50)
	drawN(t, s, 122)
	s.e.WaitRaises(t)

	if got := limit(s); got != l0 {
		t.Fatalf("raised to %d with %d versions left at a peak of 122 a second", got, left(s))
	}

	_, made := s.fs.Create(t, s.fs.Admin, s.fs.Root, "w", metadata.Regular(0o644))
	opts := engine.WriteOpts{
		Done: func() {
		},
	}

	if _, err := s.e.Write(t.Context(), s.one.ID, made.ID, 0, []byte("x"), opts); err != nil {
		t.Fatalf("the write that crosses the trigger: %v", err)
	}

	s.e.WaitRaises(t)

	if got, want := s.j.Stats().VersionLimit.Counter, l0+testBlock; got != want {
		t.Errorf(
			"the journal's limit is %d after the write that crossed the trigger, want %d",
			got,
			want,
		)
	}
}

// The margin counts the existence age: at a steady 60 versions a second and
// an existence age of 10 s, the raise falls due below 2460 versions left,
// above the 2048 of a margin without it: on the 1637th version, not before,
// and only once.
func TestMarginCountsExistenceAge(t *testing.T) {
	s := newRaiser(t, 10*time.Second)
	l0 := limit(s)

	drawAtRate(t, s, 60, 1636)
	s.e.WaitRaises(t)

	if got := limit(s); got != l0 {
		t.Fatalf("raised to %d with %d versions left", got, left(s))
	}

	drawN(t, s, 1)
	s.e.WaitRaises(t)

	if got := limit(s); got != l0+testBlock {
		t.Errorf("the journal's limit is %d after the version that left 2459 at 60 a second, want one raise to %d", got, l0+testBlock)
	}
}

// With a rate term of two blocks, each raise lifts the limit by one block
// from the limit last passed, never from the counter alone.
func TestRaiseFromLimitWhenRateTermAboveBlock(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)

	drawN(t, s, 125)
	s.e.WaitRaises(t)
	first := limit(s)
	drawN(t, s, 124)
	s.e.WaitRaises(t)

	if second := limit(s); first != l0+testBlock || second != first+testBlock {
		t.Errorf("raised to %d then %d from %d, want one block each", first, second, l0)
	}
}

// The trigger with no version drawn is half a block, 2048 here: a Bind whose
// Share leaves 2048 versions below the limit last passed raises nothing,
// and one that leaves 2047 raises the journal's limit by one block. The
// share's stored limit is the floor its Share raises the counter above.
func TestBindRaisesExactlyWhenDue(t *testing.T) {
	for _, c := range []struct {
		left uint64 // the versions the Bind's Share leaves below the limit
		due  bool
	}{
		{2049, false},
		{2048, false},
		{2047, true},
	} {
		t.Run(fmt.Sprint(c.left), func(t *testing.T) {
			s := newRaiser(t, time.Second, withSpare())
			l0 := limit(s)
			// The Share issues next above the floor: l0-1-floor are left.
			setLimit(t, s, s.spare.ID, l0-1-c.left)

			if err := s.e.Bind(t.Context(), s.spare); err != nil {
				t.Fatalf("Bind = %v", err)
			}

			s.e.WaitRaises(t)

			want := l0
			if c.due {
				want = l0 + testBlock
			}

			if got := limit(s); got != want {
				t.Errorf("with %d versions left the journal's limit is %d after the Bind, want %d", c.left, got, want)
			}

			if got := left(s); got != want-l0+c.left {
				t.Errorf("after the Bind %d versions are left, want %d", got, want-l0+c.left)
			}
		})
	}
}

// A Bind whose Share leaves the counter within the trigger raises every
// served share's limit and its own before it gives the journal the limit
// and before it publishes.
func TestBindRaisesEveryShareWithinTrigger(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	l0 := limit(s)
	third := s.spare
	setLimit(t, s, third.ID, l0-100)
	g := newGate(t)
	s.j.limitGate.Store(g)

	done := bindInBackground(t, s, third)
	// Registered after the Bind's wait, so it runs first and frees the Bind
	// should the test end early.
	t.Cleanup(g.open)

	select {
	case err := <-done:
		t.Fatalf("Bind ended (%v) without giving the journal a raised limit", err)
	case <-g.entered:
	}

	if err := s.e.BindingOf(third.ID); !isDelay(err, vfserr.DelayFrozen) {
		t.Errorf("the share is published before the journal has its limit: %v", err)
	}

	held := map[entity.ShareID]uint64{}

	for _, id := range []entity.ShareID{s.one.ID, s.two.ID, third.ID} {
		held[id] = limitOf(t, s, id)
	}

	g.open()

	if err := <-done; err != nil {
		t.Fatalf("Bind = %v", err)
	}

	mark := limit(s)

	if mark <= l0 {
		t.Fatalf("the journal's limit is %d after the Bind, want one raised above %d", mark, l0)
	}

	for id, got := range held {
		if got < mark {
			t.Errorf("share %v held %d before the journal was given its limit, below that limit %d", id, got, mark)
		}
	}
}

// A removed binding in the table does not stop the raise of the others.
func TestRaiseSkipsRemovedBinding(t *testing.T) {
	s := newStarter(t, withBlock(testBlock))
	removed := s.removing(t, "removed", entity.TagOffloaded).ID
	s.e.TrackRaisesForTest()
	applyAge(t, s, time.Second)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	l0 := limit(s)

	drawN(t, s, 125)
	s.e.WaitRaises(t)

	raised := limit(s)

	if raised != l0+testBlock {
		t.Fatalf("the journal's limit is %d, want one raise above %d, %d", raised, l0, l0+testBlock)
	}

	if calls := s.lc.raiseCalls(); slices.Contains(calls[len(calls)-1].shares, removed) {
		t.Errorf("the raise names the removed share %v", removed)
	}

	for _, id := range []entity.ShareID{s.one.ID, s.two.ID} {
		if got := limitOf(t, s, id); got < raised {
			t.Errorf("share %v holds %d below the raised limit %d", id, got, raised)
		}
	}
}

// A raise that fails is retried, waiting 10 ms, doubling to at most 1 s, and
// from 10 ms again once one commits; each failure is logged at Warn.
func TestRaiseRetriesWithBackoff(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)
	fail := errors.New("store down")
	plan := make([]error, 0, 12)

	for range 9 {
		plan = append(plan, fail)
	}

	plan = append(plan, nil, fail, nil)
	s.lc.failRaises(plan...)
	base := len(s.lc.raiseCalls())

	calls := func() int {
		return len(s.lc.raiseCalls()) - base
	}

	// The raise fails and waits on the clock to retry; a draw must not wait
	// with it.
	g := newGate(t)
	drawWhileHeld(t, s, 125, g)

	waits := []time.Duration{10, 20, 40, 80, 160, 320, 640, 1000, 1000}

	for i, w := range waits {
		s.e.WaitRaises(t)

		if calls() != i+1 || s.e.RaisesWaiting() != 1 {
			t.Fatalf(
				"after attempt %d: %d attempts, %d waits, want %d and 1",
				i+1,
				calls(),
				s.e.RaisesWaiting(),
				i+1,
			)
		}

		s.clock.Advance((w - 1) * time.Millisecond)
		s.e.WaitRaises(t)

		if calls() != i+1 {
			t.Fatalf("attempt %d retried before its %d ms wait", i+1, w)
		}

		if i == len(waits)-1 {
			s.lc.hold.Store(&heldRaise{
				g: g,
			})
		}

		s.clock.Advance(time.Millisecond)
	}

	// Enough versions during the committing raise that the journal is still
	// within the trigger after it, so the raise runs once more.
	waitForRaise(t, g)
	drawWhileHeld(t, s, 250, g)
	g.open()
	s.e.WaitRaises(t)

	if calls() != 11 || s.e.RaisesWaiting() != 1 {
		t.Fatalf(
			"after the raise committed and ran again: %d attempts, %d waits, want 11 and 1",
			calls(),
			s.e.RaisesWaiting(),
		)
	}

	s.clock.Advance(9 * time.Millisecond)
	s.e.WaitRaises(t)

	if calls() != 11 {
		t.Fatal("the retry after a committed raise did not wait 10 ms")
	}

	s.clock.Advance(time.Millisecond)
	s.e.WaitRaises(t)

	if calls() != 12 {
		t.Errorf("%d attempts, want 12: the wait did not start again from 10 ms", calls())
	}

	if got := limit(s); got != l0+2*testBlock {
		t.Errorf("the journal's limit is %d, want two raises above %d, %d", got, l0, l0+2*testBlock)
	}

	if n := len(logsAt(s, slog.LevelWarn)); n != 10 {
		t.Errorf("%d failed raises logged at Warn, want 10", n)
	}
}

// A limit the journal refuses is not retried and is logged once at Error;
// the versions issued past the trigger after it wake no raise, and a draw
// at the limit is answered retry-later, never as a full device.
func TestRefusedLimitIsNotRetried(t *testing.T) {
	s := newRaiser(t, time.Second)
	base := len(s.lc.raiseCalls())
	s.j.mu.Lock()
	s.j.fail = map[string]error{
		"limit": journal.ErrUnknownFormat,
	}
	s.j.mu.Unlock()

	drawN(t, s, 125)
	s.e.WaitRaises(t)

	if s.e.RaisesWaiting() != 0 {
		t.Errorf("a refused limit waits to be retried: %d waits", s.e.RaisesWaiting())
	}

	// A draw at the refused limit must not wait for a raise that will not
	// come: if it did, the test fails and the wait ends.
	ctx, cancel := context.WithCancel(t.Context())

	defer cancel()

	failIfWaits(t, s.e, cancel)

	var err error

	for err == nil {
		_, err = s.e.Draw(ctx, s.one.ID, drawFile)
	}

	s.e.WaitRaises(t)

	if n := len(s.lc.raiseCalls()) - base; n != 1 {
		t.Errorf("%d raises reached the store after the refusal and the draws after it, want 1", n)
	}

	if n := len(logsAt(s, slog.LevelError)); n != 1 {
		t.Errorf("%d records at Error for the refused limit, want 1", n)
	}

	var full *journal.NoSpaceError

	if !isDelay(err, vfserr.DelayCommit) || errors.As(err, &full) {
		t.Errorf("a draw at the limit = %v, want ErrDelay with DelayCommit", err)
	}
}

// Once the journal has refused a limit, a Bind that attaches a share to it
// fails with the journal's error, writing no limit for the share and passing
// the journal none, whether the counter is within the trigger or, after the
// peak rate has aged out, outside it (RFC 8 §2.7). The share is not bound.
func TestBindToARefusedJournalFails(t *testing.T) {
	for _, c := range []struct {
		name string
		wait time.Duration
	}{
		{name: "within the trigger"},
		{name: "outside the trigger", wait: 61 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRaiser(t, time.Second, withSpare())
			s.j.mu.Lock()
			s.j.fail = map[string]error{
				"limit": journal.ErrUnknownFormat,
			}
			s.j.mu.Unlock()

			drawN(t, s, 125)
			s.e.WaitRaises(t)
			s.clock.Advance(c.wait)

			// The journal takes limits again, so one the Bind passed would
			// show in its limit.
			s.j.mu.Lock()
			s.j.fail = nil
			s.j.mu.Unlock()

			spare, l0 := limitOf(t, s, s.spare.ID), limit(s)

			err := s.e.Bind(t.Context(), s.spare)
			if !errors.Is(err, vfserr.ErrUnavailable) {
				t.Fatalf("Bind to a journal that refused a limit = %v, want the journal's error", err)
			}

			s.e.WaitRaises(t)

			if got := limitOf(t, s, s.spare.ID); got != spare {
				t.Errorf("the refused Bind moved its share's stored limit from %d to %d", spare, got)
			}

			if got := limit(s); got != l0 {
				t.Errorf("the refused Bind moved the journal's limit from %d to %d", l0, got)
			}

			if err := s.e.BindingOf(s.spare.ID); err == nil {
				t.Error("the share is bound to a journal that refused a limit")
			}
		})
	}
}

// A raise waiting to retry when a Bind's raise has the journal refuse a
// limit ends without another store call or log: the refusal persists.
func TestRefusalEndsARaiseWaitingToRetry(t *testing.T) {
	s := newRaiser(t, time.Second, withSpare())
	l0 := limit(s)
	s.lc.failRaises(errors.New("store down"))

	// The raise fails and waits on the clock to retry; a draw must not wait
	// with it.
	drawWhileHeld(t, s, 125, newGate(t))
	s.e.WaitRaises(t)

	if s.e.RaisesWaiting() != 1 {
		t.Fatalf("the failed raise is not waiting to retry: %d waits", s.e.RaisesWaiting())
	}

	s.j.mu.Lock()
	s.j.fail = map[string]error{
		"limit": journal.ErrUnknownFormat,
	}
	s.j.mu.Unlock()
	setLimit(t, s, s.spare.ID, l0+3*testBlock)

	if err := s.e.Bind(t.Context(), s.spare); err == nil {
		t.Fatal("Bind passed a limit the journal refuses")
	}

	if n := len(logsAt(s, slog.LevelError)); n != 1 {
		t.Errorf("%d records at Error for the Bind's refused limit, want 1", n)
	}

	base := len(s.lc.raiseCalls())
	s.clock.Advance(10 * time.Millisecond)
	s.e.WaitRaises(t)

	if n := len(s.lc.raiseCalls()) - base; n != 0 || s.e.RaisesWaiting() != 0 {
		t.Errorf("the raise ran on after the refusal: %d calls, %d waits", n, s.e.RaisesWaiting())
	}

	for _, r := range logsAt(s, slog.LevelError) {
		if strings.Contains(r.Message, "version limit raise refused") {
			t.Errorf("the waiting raise logged the refusal: %q", r.Message)
		}
	}
}

// A wake during a raise, after the raise read the counter, runs the raise
// once more when the versions drawn meanwhile leave the journal within the
// trigger after it.
func TestWakeDuringRaiseRunsOnceMore(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)
	g := newGate(t)
	s.lc.hold.Store(&heldRaise{
		g: g,
	})

	drawWhileHeld(t, s, 125, g)
	waitForRaise(t, g)
	drawWhileHeld(t, s, 135, g)
	g.open()
	s.e.WaitRaises(t)

	if got := limit(s); got != l0+2*testBlock {
		t.Errorf("the journal's limit is %d, want two raises above %d, %d", got, l0, l0+2*testBlock)
	}
}

// A wake during a raise runs no second raise when the first leaves the
// journal above the trigger.
func TestWakeDuringRaiseNoSecondWhenCovered(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)
	g := newGate(t)
	s.lc.hold.Store(&heldRaise{
		g: g,
	})

	drawWhileHeld(t, s, 125, g)
	waitForRaise(t, g)
	drawWhileHeld(t, s, 10, g)
	g.open()
	s.e.WaitRaises(t)

	if got := limit(s); got != l0+testBlock {
		t.Errorf("the journal's limit is %d, want one raise above %d, %d", got, l0, l0+testBlock)
	}
}

// The margin is read from the settings at each check: an existence age
// applied while serving makes the raise due on the next draw.
func TestMarginReadOnEveryCheck(t *testing.T) {
	s := newRaiser(t, time.Second)
	l0 := limit(s)

	drawAtRate(t, s, 60, 1896)
	s.e.WaitRaises(t)

	if limit(s) != l0 {
		t.Fatalf("raised with %d versions left at 60 a second and a 1 s existence age", left(s))
	}

	applyAge(t, s, 20*time.Second)
	drawN(t, s, 1)
	s.e.WaitRaises(t)

	if got := limit(s); got != l0+testBlock {
		t.Errorf("the 20 s existence age applied did not make the raise due: limit %d, want %d", got, l0+testBlock)
	}
}

// With no settings applied the margin counts RFC 13's proposed existence age
// of 1 s: at 70 versions a second the raise falls due below 2240 left, on
// the 1857th version, and only once.
func TestMarginDefaultWithoutSettings(t *testing.T) {
	s := newRaiser(t, 0)
	l0 := limit(s)

	drawAtRate(t, s, 70, 1856)
	s.e.WaitRaises(t)

	if got := limit(s); got != l0 {
		t.Fatalf("raised to %d with %d versions left", got, left(s))
	}

	drawN(t, s, 1)
	s.e.WaitRaises(t)

	if got := limit(s); got != l0+testBlock {
		t.Errorf("the journal's limit is %d after the version that left 2239 at 70 a second, want one raise to %d", got, l0+testBlock)
	}
}

// The request that issues a version past the trigger returns without
// waiting for the raise: the raise never runs on its stack, and a request
// made while a raise waits on the store does not wait.
func TestRequestNeverWaitsForRaise(t *testing.T) {
	s := newRaiser(t, time.Second)
	g := newGate(t)
	s.lc.hold.Store(&heldRaise{
		g: g,
	})
	drew := make(chan struct{})

	go drawPastTrigger(t, s, drew)

	waitForRaise(t, g)

	calls := s.lc.raiseCalls()

	if strings.Contains(calls[len(calls)-1].stack, "drawPastTrigger") {
		t.Errorf("the raise runs on the request's stack")
	}

	done := make(chan struct{})
	_, made := s.fs.Create(t, s.fs.Admin, s.fs.Root, "r", metadata.Regular(0o644))

	go requestDuringRaise(t, s, made.ID, done)

	waits := requestWaits(done)

	if waits {
		t.Errorf("a request waits while a raise waits on the store")
	}

	g.open()
	<-drew

	// A request that waited may never return; the test does not wait for
	// it then, and the profiler reports the goroutine left behind.
	if !waits {
		<-done
	}

	s.e.WaitRaises(t)
}

// drawPastTrigger draws versions until the raise is due.
func drawPastTrigger(t *testing.T, s *starter, done chan<- struct{}) {
	defer close(done)

	for range 125 {
		if _, err := s.e.Draw(context.Background(), s.one.ID, drawFile); err != nil {
			t.Errorf("draw: %v", err)

			return
		}
	}
}

// requestDuringRaise draws a version and writes a byte past the trigger.
func requestDuringRaise(t *testing.T, s *starter, file entity.FileID, done chan<- struct{}) {
	defer close(done)

	if _, err := s.e.Draw(context.Background(), s.one.ID, drawFile); err != nil {
		t.Errorf("draw: %v", err)
	}

	_, err := s.e.Write(
		context.Background(),
		s.one.ID,
		file,
		0,
		[]byte("x"),
		engine.WriteOpts{
			Done: func() {
			},
		},
	)
	if err != nil {
		t.Errorf("write: %v", err)
	}
}

// requestWaits reports whether the requestDuringRaise goroutine is seen
// parked on a raise before done closes.
func requestWaits(done <-chan struct{}) bool {
	buf := make([]byte, 1<<20)

	for {
		select {
		case <-done:
			return false
		default:
		}

		n := runtime.Stack(buf, true)

		for g := range strings.SplitSeq(string(buf[:n]), "\n\n") {
			if strings.Contains(g, "engine_test.requestDuringRaise") && waitsOnRaise(g) {
				return true
			}
		}

		runtime.Gosched()
	}
}

// Start writes the limit a block above the next version with the block the
// engine has, the one the raise uses too.
func TestStartUsesBlockField(t *testing.T) {
	s := newStarter(t, withBlock(64))

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	if got, want := limitOf(t, s, s.one.ID), s.j.Stats().NextVersion.Counter+64; got != want {
		t.Errorf("start wrote %d, want %d", got, want)
	}
}

// The limit Start and Bind set at the journal is the limit the engine last
// passed, so a write far below it wakes no raise.
func TestAWriteFarBelowTheLimitWakesNoRaise(t *testing.T) {
	u := newUnit(t)
	u.e.TrackRaisesForTest()

	if _, err := u.e.Write(t.Context(), u.share.ID, entity.FileID{0xd9}, 0, []byte("x"), engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatal(err)
	}

	u.e.WaitRaises(t)

	if got := u.j.Stats().VersionLimit.Counter; got != u.limit {
		t.Errorf("the fake's limit is %d after one write, want %d", got, u.limit)
	}
}

// With many shares served, one raise makes one store call that
// names every one, a share being removed included, and the others get the
// limit.
func TestOneRaiseCarriesEveryShare(t *testing.T) {
	s := newRaiser(t, time.Second, withShares(19))
	all := append([]engine.Share{s.one, s.two}, s.more...)
	removing := s.more[0].ID

	err := s.fs.Store.ControlPlane().DeleteShare(t.Context(), removing, entity.SnapshotsRefuse, 1)
	if err != nil {
		t.Fatal(err)
	}

	base := len(s.lc.raiseCalls())

	drawN(t, s, 125)
	s.e.WaitRaises(t)

	calls := s.lc.raiseCalls()[base:]

	if len(calls) != 1 {
		t.Fatalf("one raise made %d store calls, want 1", len(calls))
	}

	for _, sh := range all {
		if !slices.Contains(calls[0].shares, sh.ID) {
			t.Errorf("the raise's store call does not name share %v", sh.ID)
		}
	}

	mark := limit(s)

	for _, sh := range all {
		if sh.ID == removing {
			continue
		}

		if got := limitOf(t, s, sh.ID); got < mark {
			t.Errorf("share %v holds %d below the raised limit %d", sh.ID, got, mark)
		}
	}
}
