package engine_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// callLog records the order of the journal syncs and existence commits a
// group commit makes, and the files of each commit.
type callLog struct {
	mu      sync.Mutex
	calls   []string
	commits [][]entity.FileID
	marks   []*metadata.MarksWrite // each commit's marks, nil for none
}

func (l *callLog) add(c string) {
	l.mu.Lock()
	l.calls = append(l.calls, c)
	l.mu.Unlock()
}

type loggedHandle struct {
	engine.Handle
	log *callLog
}

func (h loggedHandle) Sync(ctx context.Context, ids ...journal.FileID) ([]entity.SyncMark, error) {
	h.log.add("sync")
	return h.Handle.Sync(ctx, ids...)
}

// logCommits logs each existence commit to log, with its files and marks.
func logCommits(log *callLog) commitFn {
	return func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		var fs []entity.FileID
		for _, pe := range p {
			fs = append(fs, pe.File)
		}
		log.mu.Lock()
		log.calls = append(log.calls, "commit")
		log.commits = append(log.commits, fs)
		log.marks = append(log.marks, marks)
		log.mu.Unlock()
		return next.Commit(ctx, p, marks)
	}
}

// newLoggedUnit is a unit whose share's handle and store log their calls,
// with existence_age age and group_commit.max_files maxFiles.
func newLoggedUnit(t *testing.T, age time.Duration, maxFiles int) (*unit, *callLog) {
	t.Helper()
	log := &callLog{}
	u := newUnitWith(t, unitConfig{
		deps: []func(*engine.Deps){onCommit(logCommits(log))},
		wrap: func(h engine.Handle) engine.Handle { return loggedHandle{h, log} },
	})
	settings := enginetest.Settings
	settings.ExistenceAge = age
	settings.GroupCommitMaxFiles = maxFiles
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	u.h = loggedHandle{u.h, log}
	return u, log
}

// eventually fails the test unless ok holds within thirty seconds, which only a
// failure waits out.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); {
		if time.Now().After(deadline) {
			t.Fatalf("after 30 s: %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// A file with pending writes and no stability point is committed once its
// oldest write is existence_age old by the clock, synced before it commits.
func TestALoneWriteIsCommittedAtItsAge(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 64)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	eventually(t, "the group commit's timer is set", func() bool {
		return u.e.GroupCommitWaits(u.rec)
	})
	if u.e.Stats().PendingExistenceOps != 0 {
		t.Fatal("committed before its age")
	}
	u.clock.Advance(time.Second)
	eventually(t, "the write is committed", func() bool { return !u.e.HasEntry(f) })
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.calls) != 2 || log.calls[0] != "sync" || log.calls[1] != "commit" {
		t.Errorf("calls %v, want one sync then one commit", log.calls)
	}
	if u.e.Stats().PendingExistenceOps != 1 {
		t.Errorf("engine_pending_existence_ops %d, want 1", u.e.Stats().PendingExistenceOps)
	}
}

// 64 files due together commit in ⌈64/G⌉ calls of at most G files, each
// after a sync of its files.
func TestDueFilesCommitInBoundedBatches(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 16)
	for i := range 64 {
		f := u.create(t, string(rune('a'+i/26))+string(rune('a'+i%26)))
		u.write(t, f, 0, []byte("x"))
	}
	u.clock.Advance(time.Second)
	eventually(t, "every file is committed", func() bool { return u.e.FileEntries() == 0 })
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.commits) != 4 {
		t.Fatalf("%d existence commits, want 4 of 16 files", len(log.commits))
	}
	for i, c := range log.commits {
		if len(c) != 16 {
			t.Errorf("commit %d holds %d files, want 16", i, len(c))
		}
	}
	for i := 0; i < len(log.calls); i += 2 {
		if log.calls[i] != "sync" || log.calls[i+1] != "commit" {
			t.Fatalf("calls %v: each commit must follow its batch's sync", log.calls)
		}
	}
	// One group commit: its last call alone carries the journal's marks,
	// read after every batch's sync, and the journal is handed what it
	// recorded.
	var with []int
	for i, m := range log.marks {
		if m != nil {
			with = append(with, i)
		}
	}
	if len(with) != 1 || with[0] != 3 {
		t.Fatalf("calls %v carry the marks, want the last of the four alone", with)
	}
	if got, want := log.marks[3].Marks, u.j.SyncMarks(); !slices.Equal(got, want) {
		t.Errorf("the marks carried are %v, want %v, read after the last sync", got, want)
	}
	if got := u.j.RecordedMarks(); !slices.Equal(got, log.marks[3].Marks) {
		t.Errorf("the journal holds %v as recorded, want the one write's %v", got, log.marks[3].Marks)
	}
}

// closedWhile answers every existence commit with the store closed while on.
func closedWhile(on *atomic.Bool) commitFn {
	return func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		if on.Load() {
			return nil, metadata.ErrClosed
		}
		return next.Commit(ctx, p, marks)
	}
}

// Marks whose call failed are not handed to the journal as recorded.
func TestMarksOfAFailedCallAreNotRecorded(t *testing.T) {
	on := new(atomic.Bool)
	u := newUnit(t, onCommit(closedWhile(on)))
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("a"))
	on.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := u.e.CommitExistence(ctx, u.share.ID, f); err == nil {
		t.Fatal("a commit under a conflict succeeded")
	}
	if got := u.j.RecordedMarks(); got != nil {
		t.Errorf("the journal holds %v as recorded by a call that failed", got)
	}
}

// A write whose open suspended the modification time commits its own change
// time and leaves the modification time an earlier write set.
func TestASuspendedWriteCommitsItsChangeTimeAlone(t *testing.T) {
	u := newUnit(t)
	h, made := u.fs.Create(t, u.fs.Admin, u.fs.Root, "a", metadata.Regular(0o644))
	f := made.ID
	u.clock.Advance(time.Since(u.clock.Now()) + time.Hour) // past the store's own time of the create
	first := u.clock.Now()
	u.write(t, f, 0, []byte("one"))
	u.clock.Advance(time.Minute)
	second := u.clock.Now()
	if _, err := u.e.Write(t.Context(), u.share.ID, f, 3, []byte("two"), engine.WriteOpts{Suspend: entity.TimeModify, Done: func() {}}); err != nil {
		t.Fatal(err)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	got, err := u.fs.Store.Files().Get(t.Context(), u.fs.Admin, h)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Modify.Equal(first) || !got.Change.Equal(second) {
		t.Errorf("modify %v, change %v; want modify %v, change %v", got.Modify, got.Change, first, second)
	}
}

// heldBatch holds the group commit's next batch in its sync, after its
// capture, until release is called.
func heldBatch(h *hookedHandle) (captured <-chan struct{}, release func()) {
	c, r := make(chan struct{}), make(chan struct{})
	var once atomic.Bool // not a sync.Once, whose Do would hold every other sync too
	h.sync.set(func([]journal.FileID) {
		if once.CompareAndSwap(false, true) {
			close(c)
			<-r
		}
	})
	return c, sync.OnceFunc(func() { close(r) })
}

// While a batch is held between its capture and its commit, the captured
// writes are still answered by Overlay, a waitBatch on the file waits it out,
// and a commitNow for a write staged after the capture waits for the next
// batch, not the held one.
func TestABatchInFlight(t *testing.T) {
	u, h := newHookedUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	captured, release := heldBatch(h)
	defer release()
	first := make(chan error, 1)
	go func() { first <- u.e.CommitExistence(context.Background(), u.share.ID, f) }()
	<-captured

	if o, pending, err := u.e.Overlay(t.Context(), u.share.ID, f); err != nil || !pending || o.Size != 3 {
		t.Errorf("Overlay during the batch: %+v, pending %v, %v; want size 3 pending", o, pending, err)
	}

	u.write(t, f, 3, []byte("def")) // after the capture
	waited := make(chan error, 1)
	go func() { waited <- u.e.WaitBatch(context.Background(), f) }()
	second := make(chan error, 1)
	var leftAfterSecond atomic.Int32
	go func() {
		err := u.e.CommitExistence(context.Background(), u.share.ID, f)
		leftAfterSecond.Store(int32(len(u.e.Pending(f))))
		second <- err
	}()
	select {
	case err := <-waited:
		t.Fatalf("waitBatch returned (%v) while the batch is held", err)
	case err := <-second:
		t.Fatalf("commitNow of a later write returned (%v) while only the held batch ran", err)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	if err := <-waited; err != nil {
		t.Fatal(err)
	}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if n := leftAfterSecond.Load(); n != 0 {
		t.Errorf("commitNow of the later write returned with %d operations still pending", n)
	}
	if u.e.HasEntry(f) {
		t.Errorf("after both batches f holds %+v", u.e.Pending(f))
	}
}

// A write that finds the entry just before a commit drops it lands in a live
// entry: Overlay answers it, the next batch commits it and its Done runs once.
func TestAWriteRacingTheEntrysDropIsNotOrphaned(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	var dones atomic.Int32
	var hook sync.Once
	lookedUp, dropped := make(chan struct{}), make(chan struct{})
	u.e.OnLookup(func() {
		hook.Do(func() {
			close(lookedUp)
			<-dropped
		})
	})
	wrote := make(chan error, 1)
	go func() {
		_, err := u.e.Write(context.Background(), u.share.ID, f, 3, []byte("def"), engine.WriteOpts{Done: func() { dones.Add(1) }})
		wrote <- err
	}()
	<-lookedUp
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if u.e.HasEntry(f) {
		t.Fatal("the commit left the entry")
	}
	close(dropped)
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	if o, pending, _ := u.e.Overlay(t.Context(), u.share.ID, f); !pending || o.Size != 6 {
		t.Fatalf("Overlay after the racing write: %+v, pending %v; want size 6", o, pending)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if n := dones.Load(); n != 1 || u.e.HasEntry(f) {
		t.Errorf("the racing write's Done ran %d times, entry %v; want once, none", n, u.e.HasEntry(f))
	}
}

// A share dropped between a batch's take and its capture leaves the batch
// with the files it took: they commit, and the drop returns once the batch
// does.
func TestADropBetweenTakeAndCapture(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	dropped := make(chan error, 1)
	var once sync.Once
	u.e.OnTake(func() {
		once.Do(func() {
			go func() { dropped <- u.e.DropShare(context.Background(), u.rec, u.share.ID) }()
			time.Sleep(20 * time.Millisecond) // the drop runs while the batch holds its files
		})
	})
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if err := <-dropped; err != nil {
		t.Fatal(err)
	}
	if u.e.HasEntry(f) {
		t.Errorf("the taken file was not committed: %+v", u.e.Pending(f))
	}
}

// A file due sooner than the loop's timer wakes the loop: with existence_age
// shortened after a first write set a long timer, a second file is committed
// at the new age.
func TestASoonerFileWakesTheLoop(t *testing.T) {
	u := newUnit(t)
	apply := func(age time.Duration) {
		settings := enginetest.Settings
		settings.ExistenceAge = age
		if err := u.e.Apply(settings); err != nil {
			t.Fatal(err)
		}
	}
	apply(time.Hour)
	a, b := u.create(t, "a"), u.create(t, "b")
	// The clock stands still, so each wait the loop arms is exactly the age.
	// The test waits for the loop to park, having seen every poke, and then
	// asks whether that wait was armed: a count of the clock's timers is
	// raised by every re-park of the loop, so it is not waited on.
	parkedArmed := func(what string, d time.Duration, write func()) {
		armed := u.clock.Armed(d)
		write()
		if err := u.e.Idle(t.Context(), u.share.ID); err != nil {
			t.Fatal(err)
		}
		select {
		case <-armed:
		default:
			t.Fatalf("the loop parked without %s", what)
		}
	}
	parkedArmed("the hour's timer", time.Hour, func() { u.write(t, a, 0, []byte("a")) })
	apply(time.Second)
	parkedArmed("a timer for the second's due time", time.Second, func() { u.write(t, b, 0, []byte("b")) })
	u.clock.Advance(time.Second)
	if err := u.e.Idle(t.Context(), u.share.ID); err != nil {
		t.Fatal(err)
	}
	if u.e.HasEntry(b) {
		t.Error("the second file was not committed at the new age")
	}
}

// A store that never answers does not hold Close: the batch's context is
// cancelled and the loop joins.
func TestCloseCancelsAStalledBatch(t *testing.T) {
	entered := make(chan struct{}, 1)
	u := newUnit(t, onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	go func() { _ = u.e.CommitExistence(context.Background(), u.share.ID, f) }()
	<-entered
	closed := make(chan struct{})
	go func() { u.e.CloseGroupCommits(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited on a store that never answers")
	}
}

// After Close no group commit starts again: a share bound after it answers
// its writes unavailable, and the leak check finds no goroutine.
func TestNoGroupCommitStartsAfterClose(t *testing.T) {
	u := newUnit(t)
	u.e.CloseGroupCommits()
	s := enginetest.AddShare(t, u.fs.Store, "late", 1<<20)
	if err := u.e.Bind(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if _, err := u.e.Write(t.Context(), s.ID, entity.NewFileID(), 0, []byte("x"), engine.WriteOpts{Done: func() {}}); !errors.Is(err, vfserr.ErrUnavailable) {
		t.Errorf("a write after Close: %v, want ErrUnavailable", err)
	}
}

// commitAll waits for a batch already in flight, though the due set is
// empty while it runs.
func TestCommitAllWaitsForTheBatchInFlight(t *testing.T) {
	u, h := newHookedUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	captured, release := heldBatch(h)
	defer release()
	go func() { _ = u.e.CommitExistence(context.Background(), u.share.ID, f) }()
	<-captured
	all := make(chan error, 1)
	go func() { all <- u.e.CommitAll(context.Background(), u.rec) }()
	select {
	case err := <-all:
		t.Fatalf("commitAll returned (%v) while a batch is in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	if err := <-all; err != nil {
		t.Fatal(err)
	}
	if u.e.HasEntry(f) {
		t.Errorf("commitAll returned with f still pending: %+v", u.e.Pending(f))
	}
}

// A file whose operations start with one no batch captures stays on the due
// set, so its writes are taken once that operation is gone.
func TestAFileHeldByAnUncapturedOperationStaysDue(t *testing.T) {
	u := newUnit(t)
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	u.e.AddOp(f, 1, true, 0, 0) // below the write: the entry starts with it
	taken := make(chan struct{})
	var once sync.Once
	u.e.OnTake(func() { once.Do(func() { close(taken) }) })
	eventually(t, "the group commit's timer is set", func() bool {
		return u.e.GroupCommitWaits(u.rec)
	})
	u.clock.Advance(time.Second)
	<-taken
	eventually(t, "f is back on the due set", func() bool { return u.e.Due(u.rec, f) })
}

// A committed file is settled in the journal through the newest version its
// batch committed, and one staged after the capture is not.
func TestACommitSettlesTheJournal(t *testing.T) {
	u, jh := newHookedUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("one"))
	u.write(t, f, 3, []byte("two"))
	newest := u.e.Pending(f)[1].Version
	var once sync.Once
	jh.sync.set(func([]journal.FileID) { once.Do(func() { u.write(t, f, 6, []byte("late")) }) })
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if p := u.e.Pending(f); len(p) != 1 {
		t.Fatalf("pending %+v after the commit, want the late write alone", p)
	}
	if got := u.j.Settled(journal.NewFileID(f)); got != newest {
		t.Errorf("settled through %v, want the batch's newest %v", got, newest)
	}
}

// A file the store fails on its own never fails another: the others'
// overwrite Commits succeed beside it, its own answers ErrDelay, and
// existence_commit_failing names it once it fails alone.
func TestAFailingFileFailsNoOther(t *testing.T) {
	u := newUnit(t)
	a := committedFile(t, u, "a", 4)
	b := committedFile(t, u, "b", 4)
	_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))
	d := dir.ID
	u.write(t, a, 0, []byte("over"))
	u.write(t, b, 0, []byte("over"))
	u.write(t, d, 0, []byte("not content"))
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i, f := range []entity.FileID{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _, errs[i] = u.e.Commit(ctx, u.share.ID, f, 0, 4)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		errs[2] = u.e.CommitExistence(ctx, u.share.ID, d)
	}()
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Errorf("the other files' Commits: %v, %v; want both answered", errs[0], errs[1])
	}
	if !errors.Is(errs[2], vfserr.ErrDelay) {
		t.Errorf("the failing file's commit: %v, want ErrDelay at its deadline", errs[2])
	}
	if !u.e.Failing(u.rec, d) || u.e.Failing(u.rec, a) {
		t.Errorf("existence_commit_failing names d %v and a %v; want d alone", u.e.Failing(u.rec, d), u.e.Failing(u.rec, a))
	}
}

// conflicting is a store whose existence commits of files, once set, answer
// a conflict.
type conflicting struct {
	on    atomic.Bool
	calls atomic.Int32 // the commits answered a conflict
}

func (x *conflicting) commit(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	if x.on.Load() && len(p) > 0 {
		x.calls.Add(1)
		return nil, metadata.ErrConflict
	}
	return next.Commit(ctx, p, marks)
}

// A conflict unresolved at a Commit's deadline is ErrDelay with
// DelayConflict, never an I/O error.
func TestAConflictAtTheDeadlineIsDelayConflict(t *testing.T) {
	c := &conflicting{}
	u := newUnit(t, onCommit(c.commit))
	f := committedFile(t, u, "a", 4)
	c.on.Store(true)
	u.write(t, f, 0, []byte("over"))
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	_, _, err := u.e.Commit(ctx, u.share.ID, f, 0, 4)
	var d *vfserr.Delay
	if !errors.As(err, &d) || d.Cause != vfserr.DelayConflict {
		t.Errorf("Commit under a conflict: %v, want ErrDelay(DelayConflict)", err)
	}
	// The file failed alone, so it backs off by itself: the clock has not
	// moved past its backoff, so it was not tried again.
	if n := c.calls.Load(); n != 1 {
		t.Errorf("the failing file was tried %d times within its backoff, want once", n)
	}
	if !u.e.Failing(u.rec, f) {
		t.Error("existence_commit_failing does not name the failing file")
	}
	c.on.Store(false)
	u.clock.Advance(time.Second) // past the backoff
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if u.e.Failing(u.rec, f) {
		t.Error("existence_commit_failing still names the file after its commit succeeded")
	}
}

// A file the store names in its map is retried alone in the next batch, even
// with another file due beside it.
func TestAFailedFileIsRetriedAlone(t *testing.T) {
	log := &callLog{}
	u, jh := newHookedUnitWith(t, unitConfig{
		deps: []func(*engine.Deps){onCommit(logCommits(log))},
		wrap: func(h engine.Handle) engine.Handle { return loggedHandle{h, log} },
	})
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))
	d, a, c := dir.ID, u.create(t, "a"), u.create(t, "c")
	u.write(t, d, 0, []byte("not content"))
	u.write(t, a, 0, []byte("a"))
	var once sync.Once
	jh.sync.set(func([]journal.FileID) {
		once.Do(func() {
			u.write(t, c, 0, []byte("c"))
			u.clock.Advance(time.Second) // c comes due by its age, beside d's retry
		})
	})
	// d and a come due at one instant by their age, so the first batch takes
	// both: asked for one by one, as CommitAll asks, a batch could take d
	// before a was asked for, and d would fail alone and back off instead.
	// The clock moves until the batches show: a timer armed from a reading
	// taken before a move waits for the next one.
	u.until(t, "the batch and the retry", func() bool {
		log.mu.Lock()
		defer log.mu.Unlock()
		return len(log.commits) >= 2
	})
	u.until(t, "c's commit", func() bool {
		log.mu.Lock()
		defer log.mu.Unlock()
		return slices.ContainsFunc(log.commits, func(b []entity.FileID) bool { return slices.Contains(b, c) })
	})
	log.mu.Lock()
	defer log.mu.Unlock()
	if b := log.commits[0]; len(b) != 2 || !slices.Contains(b, d) || !slices.Contains(b, a) {
		t.Fatalf("the first batch holds %v, want d and a", b)
	}
	if r := log.commits[1]; len(r) != 1 || r[0] != d {
		t.Errorf("the retry's batch holds %d files, want d alone", len(r))
	}
}

// conflictingKV is a kv.KV whose writes, once on, conflict until their
// context ends, as a file another writer keeps changing does.
type conflictingKV struct {
	kv.KV
	on *atomic.Bool
}

func (c conflictingKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	if !c.on.Load() {
		return c.KV.Update(ctx, fn)
	}
	return kv.Retry(ctx, func() error { return kv.ErrConflict })
}

// A conflict the store keeps retrying ends at the commit's own bound: the
// overwrite's Commit answers DelayConflict at its deadline, and once the
// conflict clears the journal's group commit commits again.
func TestAConflictTheStoreKeepsRetryingHoldsNoBatch(t *testing.T) {
	on := new(atomic.Bool)
	u := newUnitOver(t, func(k kv.KV) kv.KV { return conflictingKV{k, on} })
	u.e.SetConflictBound(50 * time.Millisecond)
	f := committedFile(t, u, "a", 4)
	on.Store(true)
	u.write(t, f, 0, []byte("over"))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, _, err := u.e.Commit(ctx, u.share.ID, f, 0, 4)
	var d *vfserr.Delay
	if !errors.As(err, &d) || d.Cause != vfserr.DelayConflict {
		t.Errorf("Commit under a conflict the store keeps retrying: %v, want ErrDelay(DelayConflict)", err)
	}
	on.Store(false)
	u.clock.Advance(time.Minute) // past the backoff
	ctx, cancel = context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.e.CommitExistence(ctx, u.share.ID, f); err != nil {
		t.Errorf("after the conflict cleared: %v; the group commit is still held", err)
	}
}

// A batch the store keeps retrying on one file's conflict splits at the batch
// bound, not the conflict bound: the file beside the conflicting one commits
// while the conflict bound is an hour off.
func TestABatchConflictSplitsBeforeTheConflictBound(t *testing.T) {
	var x entity.FileID
	// A commit holding x meets a conflict that never clears: the store
	// retries it until the call's context ends, as it does under a steady
	// stream of chmods on x.
	u := newUnit(t, onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		if slices.ContainsFunc(p, func(pe metadata.PendingExistence) bool { return pe.File == x }) {
			<-ctx.Done()
			return nil, errors.Join(metadata.ErrConflict, ctx.Err())
		}
		return next.Commit(ctx, p, marks)
	}))
	u.e.SetConflictBound(time.Hour)
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	a := u.create(t, "a")
	x = u.create(t, "x")
	// x is staged first, so the batch sorts it first and its split tries x
	// alone before a: a leaf held to the conflict bound would hold a too.
	u.write(t, x, 0, []byte("x"))
	u.clock.Advance(time.Millisecond)
	u.write(t, a, 0, []byte("a"))
	eventually(t, "the group commit's timer is set", func() bool {
		return u.e.GroupCommitWaits(u.rec)
	})
	u.clock.Advance(time.Second) // a and x are both due now, so one batch takes both
	// The bound is a wall-clock context deadline the injected clock does not
	// drive, so eventually's bounded wait is the assertion. Nothing asks for a
	// now, which would sort it ahead of x.
	eventually(t, "the file beside a conflicting one commits before the conflict bound", func() bool { return !u.e.HasEntry(a) })
	if n := u.e.Stats().GroupCommitSplits; n == 0 {
		t.Errorf("engine_group_commit_splits_total %d, want the batch split", n)
	}
}

// A file a split left failing alone has already failed alone: it backs off
// at once, with no further solo try, and existence_commit_failing names it.
func TestASplitLeafBacksOffAtOnce(t *testing.T) {
	var x entity.FileID // every existence commit holding x conflicts, counted
	var calls atomic.Int32
	u := newUnit(t, onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		if slices.ContainsFunc(p, func(pe metadata.PendingExistence) bool { return pe.File == x }) {
			calls.Add(1)
			return nil, errors.Join(metadata.ErrConflict, context.DeadlineExceeded)
		}
		return next.Commit(ctx, p, marks)
	}))
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	a := u.create(t, "a")
	x = u.create(t, "x")
	u.write(t, a, 0, []byte("a"))
	u.write(t, x, 0, []byte("x"))
	// a and x come due at one instant by their age, so the first batch takes
	// both: asked for one by one, as CommitAll asks, a batch could take x
	// alone, and x would back off without a split. The clock moves in steps
	// shorter than the shortest backoff until the store is called, so a step
	// taken after the split cannot let x's backoff run out and send it again.
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("never: the first batch")
		}
		u.clock.Advance(10 * time.Millisecond)
		time.Sleep(time.Millisecond)
	}
	// The split commits a and fails x in either order: wait for both.
	eventually(t, "a committed and x named failing", func() bool { return !u.e.HasEntry(a) && u.e.Failing(u.rec, x) })
	if n := calls.Load(); n != 2 {
		t.Errorf("x was sent %d times, want twice: with a, then alone by the split", n)
	}
	if !u.e.Failing(u.rec, x) {
		t.Error("existence_commit_failing does not name the split's failing leaf")
	}
	if u.e.HasEntry(a) {
		t.Error("the file beside it did not commit")
	}
}

// A failing file whose writes leave another way is no longer named failing:
// its journal's device lost, or its share dropped.
func TestAFailingFileLeftAnotherWayIsCleared(t *testing.T) {
	for _, how := range []string{"lost whole", "share dropped"} {
		t.Run(how, func(t *testing.T) {
			u := newUnit(t)
			_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))
			u.write(t, dir.ID, 0, []byte("not content"))
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			_ = u.e.CommitExistence(ctx, u.share.ID, dir.ID)
			if !u.e.Failing(u.rec, dir.ID) {
				t.Fatal("the directory's commit is not named failing")
			}
			if how == "lost whole" {
				u.e.LostWhole(u.rec)
			} else if err := u.e.DropShare(t.Context(), u.rec, u.share.ID); err != nil {
				t.Fatal(err)
			}
			if u.e.Failing(u.rec, dir.ID) {
				t.Errorf("after the %s, existence_commit_failing still names it", how)
			}
		})
	}
}

// conflictOnKV is a kv.KV whose writes of any key naming file f, once f is
// set, conflict, as a file another writer keeps changing does: the store's
// own retry runs the attempt again until the call's context ends.
type conflictOnKV struct {
	kv.KV
	f *atomic.Pointer[entity.FileID]
}

func (c conflictOnKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	return c.KV.Update(ctx, func(tx kv.Txn) error {
		return fn(conflictOnTxn{tx, c.f})
	})
}

type conflictOnTxn struct {
	kv.Txn
	f *atomic.Pointer[entity.FileID]
}

func (t conflictOnTxn) Set(key, value []byte) error {
	if f := t.f.Load(); f != nil && bytes.Contains(key, f[:]) {
		return kv.ErrConflict
	}

	return t.Txn.Set(key, value)
}

// 64 files due at once, one of which the store keeps conflicting on, commit
// in the few extra calls the split makes: it halves the batch, tries the
// failing file's half beside it, leaves the marks with one half, and sends
// them alone once the file fails by itself.
func TestTheSplitIsBoundedOverAConflictingStore(t *testing.T) {
	tests := []struct {
		name    string
		xFirst  bool
		calls   int   // existence commits made, the marks' own included
		xCalls  []int // the calls holding x
		marks   []int // the calls carrying the marks
		noFiles []int // the calls holding no file
	}{
		// 1 + 2 per halving over 6 halvings; the marks ride the batch and its
		// first half, which commits.
		{"x last", false, 13, []int{0, 2, 4, 6, 8, 10, 12}, []int{0, 1}, nil},
		// The marks ride x's half down to its leaf, then go alone.
		{"x first", true, 14, []int{0, 1, 2, 3, 4, 5, 6}, []int{0, 1, 2, 3, 4, 5, 6, 7}, []int{7}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := &callLog{}
			bad := new(atomic.Pointer[entity.FileID])

			u := newUnitWith(t, unitConfig{
				deps: []func(*engine.Deps){onCommit(logCommits(log))},
				kv: func(k kv.KV) kv.KV {
					return conflictOnKV{k, bad}
				},
			})
			settings := enginetest.Settings
			settings.ExistenceAge = time.Second
			if err := u.e.Apply(settings); err != nil {
				t.Fatal(err)
			}

			var others []entity.FileID
			for i := range 63 {
				others = append(others, u.create(t, string(rune('a'+i/26))+string(rune('a'+i%26))))
			}

			x := u.create(t, "x")
			// x is staged at an instant of its own, first or last, so the
			// batch sorts it there whatever the order of ties.
			if tc.xFirst {
				u.write(t, x, 0, []byte("x"))
				u.clock.Advance(time.Millisecond)
			}

			for _, f := range others {
				u.write(t, f, 0, []byte("o"))
			}

			if !tc.xFirst {
				u.clock.Advance(time.Millisecond)
				u.write(t, x, 0, []byte("x"))
			}

			bad.Store(&x)
			eventually(t, "the group commit's timer is set", func() bool {
				return u.e.GroupCommitWaits(u.rec)
			})
			u.clock.Advance(time.Second) // all 64 are due now, so one batch takes them
			// Each failing call is cut at the batch's 50 ms, a wall-clock
			// context deadline no injected clock drives, so eventually's bounded
			// wait is the assertion that the other files commit within the
			// split's few calls. About 7 of them wait on x, so the correct split
			// is done in about 350 ms, well inside the wait.
			eventually(t, "the 63 other files commit and x is named failing", func() bool {
				return u.e.Failing(u.rec, x) && !slices.ContainsFunc(others, u.e.HasEntry)
			})
			log.mu.Lock()
			defer log.mu.Unlock()

			var xCalls, marks, noFiles []int

			commits := 0

			for i, c := range log.commits {
				switch {
				case len(c) == 0:
					noFiles = append(noFiles, i)
				case slices.Contains(c, x):
					xCalls = append(xCalls, i)
				default:
					commits++
				}

				if log.marks[i] != nil {
					marks = append(marks, i)
				}
			}

			if len(log.commits) != tc.calls {
				t.Errorf("%d existence commits, want %d", len(log.commits), tc.calls)
			}

			if commits != 6 {
				t.Errorf("%d calls without x commit, want 6 (the halves beside it)", commits)
			}

			if n := u.e.Stats().GroupCommitSplits; n != 6 {
				t.Errorf("engine_group_commit_splits_total %d, want 6 (one per halving)", n)
			}

			if !slices.Equal(xCalls, tc.xCalls) {
				t.Errorf("calls holding x %v, want %v", xCalls, tc.xCalls)
			}

			if !slices.Equal(noFiles, tc.noFiles) {
				t.Errorf("calls holding no file %v, want %v", noFiles, tc.noFiles)
			}

			if !slices.Equal(marks, tc.marks) {
				t.Errorf("calls carrying the marks %v, want %v", marks, tc.marks)
			}

			last := tc.marks[len(tc.marks)-1]
			if last >= len(log.marks) || log.marks[last] == nil {
				t.Fatalf("call %d carries no marks, so none can be recorded", last)
			}

			want := log.marks[last].Marks
			if got := u.j.RecordedMarks(); len(got) == 0 || !slices.Equal(got, want) {
				t.Errorf("the journal holds %v as recorded, want call %d's %v", got, last, want)
			}
		})
	}
}

// corruptKV is a kv.KV whose reads of any key naming file f fail, as a
// record of f the store cannot decode does: a whole-call error of the
// existence commit that names no file.
type corruptKV struct {
	kv.KV
	f *entity.FileID
}

func (c corruptKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	return c.KV.Update(ctx, func(tx kv.Txn) error { return fn(corruptTxn{tx, c.f}) })
}

type corruptTxn struct {
	kv.Txn
	f *entity.FileID
}

func (t corruptTxn) bad(key []byte) bool {
	return *t.f != (entity.FileID{}) && bytes.Contains(key, t.f[:])
}

func (t corruptTxn) Get(key []byte) ([]byte, error) {
	if t.bad(key) {
		return nil, errors.New("a record that does not decode")
	}
	return t.Txn.Get(key)
}

func (t corruptTxn) GetMany(keys [][]byte) ([][]byte, error) {
	for _, k := range keys {
		if t.bad(k) {
			return nil, errors.New("a record that does not decode")
		}
	}
	return t.Txn.GetMany(keys)
}

// A file whose records the store cannot decode fails its batch's whole call,
// and the split leaves it alone: every other file of the batch commits.
func TestACorruptFileFailsNoOther(t *testing.T) {
	bad := new(entity.FileID)
	u := newUnitOver(t, func(k kv.KV) kv.KV { return corruptKV{k, bad} })
	a, b, x := u.create(t, "a"), u.create(t, "b"), u.create(t, "x")
	for _, f := range []entity.FileID{a, b, x} {
		u.write(t, f, 0, []byte("abc"))
	}
	*bad = x
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_ = u.e.CommitAll(ctx, u.rec)
	if u.e.HasEntry(a) || u.e.HasEntry(b) {
		t.Errorf("the other files did not commit: a %v, b %v", u.e.HasEntry(a), u.e.HasEntry(b))
	}
	if !u.e.Failing(u.rec, x) {
		t.Error("existence_commit_failing does not name the corrupt file")
	}
}

// refusingMarks is a store that, while on, refuses every call carrying marks
// with err, counting those calls.
type refusingMarks struct {
	err   error
	on    atomic.Bool
	calls atomic.Int32
}

func (x *refusingMarks) commit(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	if marks != nil && x.on.Load() {
		x.calls.Add(1)
		return nil, x.err
	}
	return next.Commit(ctx, p, marks)
}

// A batch whose marks the store refuses because another open moved the open
// generation commits its files at once without them, and marks stop: no
// later call carries them, and a Commit waiting on them answers ErrDelay.
func TestAMovedOpenGenerationStopsTheMarks(t *testing.T) {
	x := &refusingMarks{err: metadata.ErrOpenGenMoved}
	x.on.Store(true)
	u := newUnit(t, onCommit(x.commit))
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.e.CommitExistence(ctx, u.share.ID, a); err != nil {
		t.Fatalf("the batch beside the refused marks: %v", err)
	}
	u.write(t, b, 0, []byte("b"))
	if err := u.e.CommitExistence(ctx, u.share.ID, b); err != nil {
		t.Fatal(err)
	}
	u.write(t, a, 1, []byte("tail"))
	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, _, err := u.e.Commit(short, u.share.ID, a, 0, 0)
	var d *vfserr.Delay
	if !errors.As(err, &d) {
		t.Errorf("a Commit waiting on stopped marks: %v, want ErrDelay", err)
	}
	if n := x.calls.Load(); n != 1 {
		t.Errorf("%d calls carried marks, want only the one refused", n)
	}
	if got := u.j.RecordedMarks(); got != nil {
		t.Errorf("the journal holds %v as recorded", got)
	}
}

// A batch whose marks are still conflicting at the deadline commits its
// files at once without them, and the marks are retried alone once their
// backoff has passed.
func TestMarksNotWrittenAreRetriedAlone(t *testing.T) {
	x := &refusingMarks{err: metadata.ErrSyncMarks}
	x.on.Store(true)
	u := newUnit(t, onCommit(x.commit))
	a := u.create(t, "a")
	u.write(t, a, 0, []byte("a"))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.e.CommitExistence(ctx, u.share.ID, a); err != nil {
		t.Fatalf("the batch beside the refused marks: %v", err)
	}
	if n := x.calls.Load(); n != 1 {
		t.Fatalf("%d calls carried marks within their backoff, want 1", n)
	}
	x.on.Store(false)
	// The clock moves until the marks show: a poke left in the wake channel
	// can have the loop read the backoff before a move and arm its timer
	// after it, and that timer waits for the next move.
	u.until(t, "the marks are recorded alone", func() bool { return u.j.RecordedMarks() != nil })
}

// syncFailing is a handle whose syncs, once on, fail, logging how many files
// each names.
type syncFailing struct {
	engine.Handle
	on  *atomic.Bool
	log *callLog
}

func (h syncFailing) Sync(ctx context.Context, ids ...journal.FileID) ([]entity.SyncMark, error) {
	h.log.mu.Lock()
	h.log.commits = append(h.log.commits, make([]entity.FileID, len(ids)))
	h.log.mu.Unlock()
	if h.on.Load() {
		return nil, errors.New("the device failed")
	}
	return h.Handle.Sync(ctx, ids...)
}

// RFC 8 §5.2: a store-wide failure, or a failed sync, blames no file. The
// batch is retried whole after one shared backoff, never split into a call
// per file, and no file is named by existence_commit_failing.
func TestAFailureThatBlamesNoFileRetriesTheBatchWhole(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  func(log *callLog) (unitConfig, *atomic.Bool)
	}{
		{"the store closed", func(log *callLog) (unitConfig, *atomic.Bool) {
			on := new(atomic.Bool)
			return unitConfig{deps: []func(*engine.Deps){onCommit(closedWhile(on)), onCommit(logCommits(log))}}, on
		}},
		{"a failed sync", func(log *callLog) (unitConfig, *atomic.Bool) {
			on := &atomic.Bool{}
			return unitConfig{wrap: func(h engine.Handle) engine.Handle { return syncFailing{h, on, log} }}, on
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &callLog{}
			cfg, on := tc.cfg(log)
			u := newUnitWith(t, cfg)
			settings := enginetest.Settings
			settings.ExistenceAge = time.Second
			settings.GroupCommitMaxFiles = 16
			if err := u.e.Apply(settings); err != nil {
				t.Fatal(err)
			}
			var fs []entity.FileID
			for i := range 8 {
				f := u.create(t, string(rune('a'+i)))
				u.write(t, f, 0, []byte("x"))
				fs = append(fs, f)
			}
			on.Store(true)
			calls := func() int { log.mu.Lock(); defer log.mu.Unlock(); return len(log.commits) }
			u.clock.Advance(time.Second)
			for want := 1; want <= 3; want++ {
				eventually(t, "the batch is tried again", func() bool {
					u.clock.Advance(time.Minute) // past any backoff, read after the call
					return calls() >= want
				})
			}
			log.mu.Lock()
			for i, c := range log.commits[:3] {
				if len(c) != 8 && len(c) != 0 { // a call of no file carries the marks alone
					t.Errorf("call %d named %d files, want the batch's 8", i, len(c))
				}
			}
			log.mu.Unlock()
			for _, f := range fs {
				if u.e.Failing(u.rec, f) {
					t.Errorf("existence_commit_failing names %v, which the failure did not blame", f)
				}
			}
			on.Store(false)
			// The backoff reads the clock after the call is logged, so the
			// clock moves inside the wait, not once before it.
			eventually(t, "every file is committed once the failure ends", func() bool {
				u.clock.Advance(time.Minute)
				return u.e.FileEntries() == 0
			})
		})
	}
}

// RFC 8 §5.2, R43: a stability point waiting for the sync marks gets them
// on the next batch even while more files stay ready than one batch takes,
// so a group commit that never ends does not hold them back.
func TestMarksRideOnABatchWhileFilesStayReady(t *testing.T) {
	u, _ := newLoggedUnit(t, time.Millisecond, 1)
	a := u.create(t, "a")
	u.write(t, a, 0, []byte("committed"))
	// The clock keeps moving: an advance before the group commit arms its timer
	// would leave the write waiting for a tick that never comes.
	eventually(t, "a's write is committed", func() bool {
		u.clock.Advance(time.Millisecond)
		return u.e.FileEntries() == 0
	})
	var pool []entity.FileID
	for i := range 8 {
		pool = append(pool, u.create(t, string(rune('p'+i))))
	}
	var takes atomic.Int64
	var stop atomic.Bool
	const most = 500
	u.e.OnTake(func() {
		// Two writes per batch of one keep more files ready than it takes.
		if n := takes.Add(1); n < most && !stop.Load() {
			for k := range 2 {
				_, _ = u.e.Write(context.Background(), u.share.ID, pool[(2*int(n)+k)%len(pool)], 0, []byte("x"), engine.WriteOpts{Done: func() {}})
			}
			u.clock.Advance(time.Millisecond)
		}
	})
	u.write(t, pool[0], 0, []byte("x"))
	u.write(t, pool[1], 0, []byte("x"))
	u.write(t, a, 9, []byte(" and appended"))
	u.clock.Advance(time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, err := u.e.Commit(ctx, u.share.ID, a, 0, 0)
	stop.Store(true)
	if err != nil {
		t.Fatalf("a Commit over committed content: %v", err)
	}
	if n := takes.Load(); n >= most {
		t.Errorf("the Commit returned only after %d batches, once the writes stopped: the marks waited for the ready set to empty", n)
	}
}

// After the group commit closes, a write to a file that still has pending
// writes is refused too, not accepted with nothing left to commit it or run
// its Done.
func TestAWriteToAFileWithPendingWritesIsRefusedAfterClose(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("x"))
	u.e.CloseGroupCommits()
	if _, err := u.e.Write(t.Context(), u.share.ID, f, 1, []byte("y"), engine.WriteOpts{Done: func() {}}); !errors.Is(err, vfserr.ErrUnavailable) {
		t.Errorf("a write after Close to a file with pending writes: %v, want ErrUnavailable", err)
	}
}

// RFC 8 §5.2: on a whole-call failure that is no conflict, the marks leave the
// batch and go alone, once, at once, and the files go on without them; no
// half of a split keeps them.
func TestMarksGoAloneAfterAFailureThatIsNoConflict(t *testing.T) {
	var failed atomic.Bool // the first call carrying marks beside files fails, with no conflict
	log := &callLog{}
	u := newUnitWith(t, unitConfig{deps: []func(*engine.Deps){onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		if marks != nil && len(p) > 0 && failed.CompareAndSwap(false, true) {
			return nil, errors.New("the store failed the call")
		}
		return next.Commit(ctx, p, marks)
	}), onCommit(logCommits(log))}})
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	settings.GroupCommitMaxFiles = 16
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		u.write(t, u.create(t, string(rune('a'+i))), 0, []byte("x"))
	}
	u.clock.Advance(time.Second)
	eventually(t, "every file is committed", func() bool { return u.e.FileEntries() == 0 })
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.commits) < 3 {
		t.Fatalf("%d calls, want the failed one, the marks alone and the files", len(log.commits))
	}
	if len(log.commits[1]) != 0 || log.marks[1] == nil {
		t.Errorf("the call after the failure named %d files with marks %v, want the marks alone", len(log.commits[1]), log.marks[1] != nil)
	}
	for i := 2; i < len(log.commits); i++ {
		if log.marks[i] != nil {
			t.Errorf("call %d, of %d files, carried the marks again", i, len(log.commits[i]))
		}
	}
}

// markedStore records, for each store call, whether its context carries the
// retrying-owner mark.
type markedStore struct {
	mu      sync.Mutex
	commits []bool
	reads   []bool
}

func (x *markedStore) commit(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
	x.mu.Lock()
	x.commits = append(x.commits, engine.RetryingOwner(ctx))
	x.mu.Unlock()
	return next.Commit(ctx, p, marks)
}

func (x *markedStore) overwrites(ctx context.Context, next engine.Existence, s entity.ShareID, f entity.FileID, xs []entity.Extent) (bool, error) {
	x.mu.Lock()
	x.reads = append(x.reads, engine.RetryingOwner(ctx))
	x.mu.Unlock()
	return next.Overwrites(ctx, s, f, xs)
}

// Every store call the group commit makes, and retries itself, carries the
// retrying-owner mark; a stability point's own read of the store does not.
func TestTheGroupCommitsStoreCallsCarryTheRetryingOwnerMark(t *testing.T) {
	x := &markedStore{}
	u := newUnit(t, onCommit(x.commit), onOverwrites(x.overwrites))
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("committed"))
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	u.write(t, f, 0, []byte("over"))
	if _, _, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0); err != nil {
		t.Fatal(err)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.commits) == 0 || len(x.reads) == 0 {
		t.Fatalf("%d commits and %d reads, want both", len(x.commits), len(x.reads))
	}
	for i, marked := range x.commits {
		if !marked {
			t.Errorf("the group commit's call %d is not marked as a retrying owner's", i)
		}
	}
	for i, marked := range x.reads {
		if marked {
			t.Errorf("the stability point's read %d is marked as a retrying owner's", i)
		}
	}
}

// RFC 8 §5.1, R48: writes committed in one batch pass, each, the runs where
// it overlaps an earlier of them, merged, so the store writes an overwrite
// record over what each supersedes.
func TestABatchPassesEachWritesSupersededRuns(t *testing.T) {
	var mu sync.Mutex
	var ops []metadata.PendingOp // the operations of every existence commit
	u := newUnit(t, onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		mu.Lock()
		for _, pe := range p {
			ops = append(ops, pe.Ops...)
		}
		mu.Unlock()
		return next.Commit(ctx, p, marks)
	}))
	f := u.create(t, "a")
	u.write(t, f, 0, make([]byte, 8)) // [0, 8)
	u.write(t, f, 2, make([]byte, 4)) // [2, 6): supersedes [2, 6)
	u.write(t, f, 5, make([]byte, 5)) // [5, 10): supersedes [5, 8) of the first and [5, 6) of the second
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := [][]entity.Extent{nil, {entity.ExtentOf(2, 6)}, {entity.ExtentOf(5, 8)}}
	if len(ops) != len(want) {
		t.Fatalf("%d operations committed, want %d", len(ops), len(want))
	}
	for i, op := range ops {
		if !slices.Equal(op.Over, want[i]) {
			t.Errorf("write %d passed Over %v, want %v", i, op.Over, want[i])
		}
	}
}

// A healthy store slower than the commit's bound for a whole batch still
// commits it: a batch that timed out is halved until one fits the bound,
// where retrying it whole would time out for good.
func TestABatchSlowerThanTheBoundIsHalvedUntilItCommits(t *testing.T) {
	u := newUnit(t, onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		select { // 40 ms for each file, or until the call's context ends
		case <-time.After(time.Duration(len(p)) * 40 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return next.Commit(ctx, p, marks)
	}))
	u.e.SetConflictBound(100 * time.Millisecond)
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	settings.GroupCommitMaxFiles = 16
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		u.write(t, u.create(t, string(rune('a'+i))), 0, []byte("x"))
	}
	u.clock.Advance(time.Second)
	eventually(t, "every file is committed by a store slower than the bound", func() bool {
		u.clock.Advance(time.Minute) // past any backoff
		return u.e.FileEntries() == 0
	})
}

// A caller whose version a batch covered leaves a later caller's ask for the
// same file in place: the next batch takes the file for the later caller's
// higher version, with the clock nowhere near the existence age.
func TestACoveredCallerKeepsALaterAskForTheSameFile(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("one"))
	first := u.e.Pending(f)[0].Version

	// The loop's pass after the first batch waits before its take, so no batch
	// runs between the later caller's ask and the covered caller's answer.
	var hold atomic.Bool
	var once sync.Once
	held, release := make(chan struct{}), make(chan struct{})
	u.e.OnTake(func() { hold.Store(true) })
	u.e.OnLoop(func() {
		if hold.Load() {
			once.Do(func() { close(held); <-release })
		}
	})
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("after 5 s the loop never passed again after the first batch")
	}

	u.write(t, f, 3, []byte("two"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	later := make(chan error, 1)
	go func() { later <- u.e.CommitExistence(ctx, u.share.ID, f) }()
	eventually(t, "the later caller asked for f now", func() bool { return u.e.DueNow(u.rec, f) })
	if err := u.e.CommitThrough(t.Context(), u.share.ID, f, first); err != nil {
		t.Fatalf("the covered caller: %v", err)
	}
	if !u.e.DueNow(u.rec, f) {
		t.Errorf("the covered caller cleared the later caller's ask for f")
	}
	close(release)

	select {
	case err := <-later:
		if err != nil {
			t.Errorf("the later caller: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("after 5 s the later caller still waits: the covered caller dropped its ask, so f waits for its existence age")
		cancel()
		if err := <-later; err != nil {
			t.Logf("the later caller, ended by its context: %v", err)
		}
	}
}

// lateArmClock is the unit's clock moving by step between the group commit
// reading it and arming its timer: its first After of wait advances the clock
// before it arms, as a test's Advance racing the group commit can.
type lateArmClock struct {
	*sim.TestClock
	wait, step time.Duration
	once       sync.Once
}

func (c *lateArmClock) After(d time.Duration) <-chan struct{} {
	if d == c.wait {
		c.once.Do(func() { c.Advance(c.step) })
	}
	return c.TestClock.After(d)
}

// A clock that reaches a file's age while the group commit arms its timer
// commits the file, rather than waiting a whole existence_age more.
func TestAClockPastTheAgeWhileTheTimerIsArmedCommits(t *testing.T) {
	u := newUnit(t, func(d *engine.Deps) {
		d.Clock = &lateArmClock{TestClock: d.Clock.(*sim.TestClock), wait: time.Second, step: 2 * time.Second}
	})
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("abc"))
	// The clock never moves again, so the bound is the assertion.
	eventually(t, "the write is committed without another advance", func() bool { return !u.e.HasEntry(f) })
}

// idle waits for the share's loops to park with nothing due at the clock's
// time, on the loops' parks, never on real time. The tests call it before
// each Advance: the loop arms its timer from the clock it finds then, so an
// Advance before it parks leaves the timer late by that step.
func (u *unit) idle(t *testing.T) {
	t.Helper()

	if err := u.e.Idle(t.Context(), u.share.ID); err != nil {
		t.Fatal(err)
	}
}

// commitsAre fails the test unless log holds exactly want's existence
// commits, in order, each with its files in order.
func commitsAre(t *testing.T, log *callLog, want ...[]entity.FileID) {
	t.Helper()
	log.mu.Lock()
	defer log.mu.Unlock()

	if !slices.EqualFunc(log.commits, want, slices.Equal[[]entity.FileID]) {
		t.Errorf("existence commits %v, want %v", log.commits, want)
	}
}

// The files synced since the last group commit commit together when the
// oldest comes due, not each at its own existence_age (RFC 8 §5.2).
func TestARoundCommitsInOneGroupCommit(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 64)
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(989 * time.Millisecond)
	u.idle(t)
	commitsAre(t, log)

	u.idle(t)
	u.clock.Advance(time.Millisecond) // a's existence_age
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a, b})
}

// A round larger than group_commit.max_files commits over several batches,
// every file of it in this group commit, and only its last batch carries the
// journal's marks.
func TestARoundLargerThanABatchIsOneGroupCommit(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 2)
	a, b, c := u.create(t, "a"), u.create(t, "b"), u.create(t, "c")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, c, 0, []byte("c"))
	u.idle(t)
	u.clock.Advance(980 * time.Millisecond) // a's existence_age
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a, b}, []entity.FileID{c})

	log.mu.Lock()
	defer log.mu.Unlock()

	if len(log.marks) != 2 || log.marks[0] != nil || log.marks[1] == nil {
		t.Errorf("marks %v, want none on the first batch, the journal's on the second", log.marks)
	}
}

// A file staged after a round ended, at the same clock reading, is not swept
// into it: it waits for the next round.
func TestAFileStagedAfterTheRoundWaitsItsAge(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 64)
	a, b, c := u.create(t, "a"), u.create(t, "b"), u.create(t, "c")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(time.Second)
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a})

	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, c, 0, []byte("c"))
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a})

	u.idle(t)
	u.clock.Advance(990 * time.Millisecond) // b's existence_age
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a}, []entity.FileID{b, c})
}

// A file backed off after failing alone is not swept into another file's
// round before its backoff ends.
func TestARoundLeavesABackedOffFileWaiting(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 64)
	_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))
	d := dir.ID
	u.write(t, d, 0, []byte("not content"))
	u.idle(t)
	u.clock.Advance(time.Second)
	u.idle(t)

	if !u.e.Failing(u.rec, d) {
		t.Fatal("the directory's existence commit did not fail")
	}

	log.mu.Lock()
	before := len(log.commits)
	log.mu.Unlock()

	y, z := u.create(t, "y"), u.create(t, "z")
	u.write(t, y, 0, []byte("y"))
	u.write(t, z, 0, []byte("z"))

	if err := u.e.CommitExistence(t.Context(), u.share.ID, z); err != nil {
		t.Fatal(err)
	}

	u.idle(t)
	log.mu.Lock()
	defer log.mu.Unlock()

	got, want := log.commits[before:], [][]entity.FileID{{z, y}}
	if !slices.EqualFunc(got, want, slices.Equal[[]entity.FileID]) {
		t.Errorf("existence commits %v during the backoff, want %v", got, want)
	}
}

// A stability point's file starts a round: the files synced before it commit
// with it, not at their own existence_age.
func TestAStabilityPointTakesThePendingRound(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 64)
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, b, 0, []byte("b"))

	if err := u.e.CommitExistence(t.Context(), u.share.ID, a); err != nil {
		t.Fatal(err)
	}

	u.idle(t)
	commitsAre(t, log, []entity.FileID{a, b})
}

// A file asked for now goes in its round's first batch, ahead of older files
// the round sweeps.
func TestAnAskedFileIsInTheRoundsFirstBatch(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 2)
	a, b, c := u.create(t, "a"), u.create(t, "b"), u.create(t, "c")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, c, 0, []byte("c"))
	u.idle(t)
	u.clock.Advance(970 * time.Millisecond)

	if err := u.e.CommitExistence(t.Context(), u.share.ID, c); err != nil {
		t.Fatal(err)
	}

	u.idle(t)
	commitsAre(t, log, []entity.FileID{c, a}, []entity.FileID{b})
}

// A file staged between a round's batches, after its cut-off, is left to the
// next round.
func TestARoundLeavesAFileStagedAfterTheCutOff(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 1)
	a, b, c := u.create(t, "a"), u.create(t, "b"), u.create(t, "c")

	// The loop's pass after the first batch waits before its take.
	var (
		hold atomic.Bool
		once sync.Once
	)

	held, release := make(chan struct{}), make(chan struct{})

	u.e.OnTake(func() { hold.Store(true) })
	u.e.OnLoop(func() {
		if hold.Load() {
			once.Do(func() { close(held); <-release })
		}
	})

	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(990 * time.Millisecond) // a's existence_age, the round's cut-off

	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("after 5 s the loop never passed again after the first batch")
	}

	// The loop is held before its take, so it cannot park: no idle here.
	u.clock.Advance(5 * time.Millisecond) // short of b's existence_age
	u.write(t, c, 0, []byte("c"))
	close(release)
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a}, []entity.FileID{b})
}

// A failure that blames no file ends the group commit: the files it has not
// taken yet do not go to the failed store one batch after another, and the
// next group commit, after the shared backoff, takes the whole round again
// (RFC 8 §5.2).
func TestAFailureThatBlamesNoFileEndsTheRound(t *testing.T) {
	log, on := &callLog{}, new(atomic.Bool)
	u := newUnitWith(t, unitConfig{deps: []func(*engine.Deps){
		onCommit(closedWhile(on)), onCommit(logCommits(log)),
	}})
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	settings.GroupCommitMaxFiles = 1

	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}

	f := []entity.FileID{u.create(t, "a"), u.create(t, "b"), u.create(t, "c"), u.create(t, "d")}
	for i, id := range f {
		if i > 0 {
			u.idle(t)
			u.clock.Advance(10 * time.Millisecond)
		}

		u.write(t, id, 0, []byte("x"))
	}

	on.Store(true)
	u.idle(t)
	u.clock.Advance(970 * time.Millisecond) // the first file's existence_age
	u.idle(t)
	commitsAre(t, log, f[:1])

	on.Store(false)
	u.idle(t)
	u.clock.Advance(100 * time.Millisecond) // the shared backoff, backoffMin
	u.idle(t)
	commitsAre(t, log, f[:1], f[:1], f[1:2], f[2:3], f[3:])
}

// A file a round took is swept again by a later round: what a round took is
// forgotten when it ends.
func TestALaterRoundSweepsAFileAnEarlierRoundTook(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 64)
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(time.Second) // a's existence_age
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a})

	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(10 * time.Millisecond)
	u.write(t, a, 1, []byte("a"))
	u.idle(t)
	u.clock.Advance(990 * time.Millisecond) // b's existence_age
	u.idle(t)
	commitsAre(t, log, []entity.FileID{a}, []entity.FileID{b, a})
}

// A round takes each of its files once: a file its batch could not capture
// goes back on the due set at the round's own clock reading, and waits for a
// later group commit rather than being swept into this one again.
func TestARoundTakesAHeldFileOnce(t *testing.T) {
	u, log := newLoggedUnit(t, time.Second, 1)
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	u.write(t, b, 0, []byte("b"))
	u.e.HoldGuard(a)
	u.e.HoldGuard(b)

	// A loop that keeps taking never parks: the bound ends the wait.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var takes atomic.Int64

	u.e.OnTake(func() {
		if takes.Add(1) > 100 {
			cancel()
		}
	})

	u.idle(t)
	u.clock.Advance(time.Second) // a's and b's existence_age; the clock stops here
	_ = u.e.Idle(ctx, u.share.ID)

	if n := takes.Load(); n != 2 {
		t.Errorf("the group commit took %d batches, want 2: a and b, once each", n)
	}

	commitsAre(t, log)
}

// reported is what one existence commit's span said of its group commit:
// how long after the cut-off the span opened, and whether it is due by age.
type reported struct {
	since time.Duration
	byAge bool
}

// spanLog keeps, in order, what each engine.existence_commit span reported.
type spanLog struct {
	mu    sync.Mutex
	spans []reported
}

// tracer is next, keeping each existence commit span in l. An attribute the
// span does not carry is kept as -1 or false.
func (l *spanLog) tracer(next engine.Tracer) engine.Tracer {
	return func(ctx context.Context, op string, attrs ...slog.Attr) (context.Context, func(error)) {
		if op == "engine.existence_commit" {
			r := reported{since: -1}

			for _, a := range attrs {
				switch a.Key {
				case "since_cut_off":
					r.since = a.Value.Duration()
				case "due_by_age":
					r.byAge = a.Value.Bool()
				}
			}

			l.mu.Lock()
			l.spans = append(l.spans, r)
			l.mu.Unlock()
		}

		return next(ctx, op, attrs...)
	}
}

// spansAre fails t unless l holds exactly want.
func spansAre(t *testing.T, l *spanLog, want ...reported) {
	t.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	if !slices.Equal(l.spans, want) {
		t.Errorf("existence commit spans %v, want %v", l.spans, want)
	}
}

// slowSyncHandle is a handle whose Sync takes took by the clock.
type slowSyncHandle struct {
	engine.Handle

	took func()
}

func (h slowSyncHandle) Sync(
	ctx context.Context,
	ids ...journal.FileID,
) ([]entity.SyncMark, error) {
	h.took()

	return h.Handle.Sync(ctx, ids...)
}

// syncTook is how long each journal sync of newReportedUnit takes.
const syncTook = 30 * time.Millisecond

// newReportedUnit is a unit that keeps what its existence commit spans
// report, with existence_age one second, group_commit.max_files maxFiles, and
// every journal sync taking syncTook by the clock.
func newReportedUnit(t *testing.T, maxFiles int, deps ...func(*engine.Deps)) (*unit, *spanLog) {
	t.Helper()

	var u *unit

	log := &spanLog{}
	u = newUnitWith(t, unitConfig{
		deps: append(deps, func(d *engine.Deps) { d.Tracer = log.tracer(d.Tracer) }),
		wrap: func(h engine.Handle) engine.Handle {
			return slowSyncHandle{h, func() { u.clock.Advance(syncTook) }}
		},
	})
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	settings.GroupCommitMaxFiles = maxFiles

	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}

	return u, log
}

// Every existence commit of a group commit due by age reports the group
// commit's one cut-off, its first clock reading, the last batch included: not
// its own take's, and not when the store transaction begins.
func TestAGroupCommitDueByAgeReportsItsCutOff(t *testing.T) {
	u, log := newReportedUnit(t, 1)
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(500 * time.Millisecond)
	u.write(t, b, 0, []byte("b"))
	u.idle(t)
	u.clock.Advance(500 * time.Millisecond) // a's existence_age, the cut-off
	u.idle(t)
	spansAre(t, log, reported{syncTook, true}, reported{2 * syncTook, true})
}

// A group commit only a file asked for now started is not due by age, even
// once a file it swept reaches its existence_age between its batches.
func TestAGroupCommitAskedForReportsNoAge(t *testing.T) {
	u, log := newReportedUnit(t, 1)
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("a"))
	u.idle(t)
	u.clock.Advance(time.Second - syncTook)
	u.write(t, b, 0, []byte("b"))

	if err := u.e.CommitExistence(t.Context(), u.share.ID, b); err != nil {
		t.Fatal(err)
	}

	u.idle(t)
	spansAre(t, log, reported{syncTook, false}, reported{2 * syncTook, false})
}

// The retry of a failed file is not due by age, also once a caller its
// writes do not concern cleared the ask that marked it due now.
func TestARetryIsNotReportedDueByAge(t *testing.T) {
	t.Run("a file that failed alone", func(t *testing.T) {
		u, log := newReportedUnit(t, 64)
		_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))
		u.write(t, dir.ID, 0, []byte("not content"))
		u.idle(t)
		u.clock.Advance(time.Second)
		u.idle(t)
		spansAre(t, log, reported{syncTook, true})

		clearAsk(t, u, dir.ID)
		u.clock.Advance(100 * time.Millisecond) // its backoff, backoffMin
		u.idle(t)
		spansAre(t, log, reported{syncTook, true}, reported{syncTook, false})
	})

	t.Run("a batch that failed whole", func(t *testing.T) {
		on := new(atomic.Bool)
		on.Store(true)

		u, log := newReportedUnit(t, 64, onCommit(closedWhile(on)))
		f := u.create(t, "a")
		u.write(t, f, 0, []byte("a"))
		u.idle(t)
		u.clock.Advance(time.Second)
		u.idle(t)
		spansAre(t, log, reported{syncTook, true})

		on.Store(false)
		clearAsk(t, u, f)
		u.clock.Advance(100 * time.Millisecond) // the shared backoff, backoffMin
		u.idle(t)
		spansAre(t, log, reported{syncTook, true}, reported{syncTook, false})
	})

	t.Run("a file that failed beside another", func(t *testing.T) {
		u, log := newReportedUnit(t, 64)
		_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))

		// It is retried at once, so the loop waits before the retry's take.
		var (
			hold atomic.Bool
			once sync.Once
		)

		held, release := make(chan struct{}), make(chan struct{})

		u.e.OnTake(func() { hold.Store(true) })
		u.e.OnLoop(func() {
			if hold.Load() {
				once.Do(func() { close(held); <-release })
			}
		})

		u.write(t, dir.ID, 0, []byte("not content"))
		u.write(t, u.create(t, "a"), 0, []byte("a"))
		u.idle(t)
		u.clock.Advance(time.Second)

		select {
		case <-held:
		case <-time.After(5 * time.Second):
			t.Fatal("after 5 s the loop never passed again after the first batch")
		}

		clearAsk(t, u, dir.ID)
		close(release)
		u.idle(t)
		spansAre(t, log, reported{syncTook, true}, reported{syncTook, false})
	})
}

// clearAsk has a caller whose operations are all committed answered for f,
// which clears that f is due now.
func clearAsk(t *testing.T, u *unit, f entity.FileID) {
	t.Helper()

	if !u.e.DueNow(u.rec, f) {
		t.Fatal("the failed file is not due now")
	}

	if err := u.e.CommitThrough(t.Context(), u.share.ID, f, journal.Version{}); err != nil {
		t.Fatal(err)
	}

	if u.e.DueNow(u.rec, f) {
		t.Fatal("the covered caller left the file due now")
	}
}
