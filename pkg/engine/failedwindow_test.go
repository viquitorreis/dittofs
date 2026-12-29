package engine_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// failWindow fails the sync window of f's [off, off+n).
func (u *unit) failWindow(f entity.FileID, off, n int64) {
	u.j.FailSync(journal.NewFileID(f), journal.Extent{Off: off, Len: n})
}

// A window the group commit's sync fails, with no Commit waiting, is reported
// to the file's next Commit: a verifier other than its write's and a raised
// loss sequence. The window's write is dropped, not committed. The Commit
// after a new write answers that write's verifier.
func TestAFailedWindowReachesTheNextCommit(t *testing.T) {
	u := newUnit(t)
	settings := enginetest.Settings
	settings.ExistenceAge = time.Second
	if err := u.e.Apply(settings); err != nil {
		t.Fatal(err)
	}
	h, made := u.fs.Create(t, u.fs.Admin, u.fs.Root, "a", metadata.Regular(0o644))
	f := made.ID
	v, err := u.e.Write(t.Context(), u.share.ID, f, 0, []byte("lost"), engine.WriteOpts{Done: func() {}})
	if err != nil {
		t.Fatal(err)
	}
	u.failWindow(f, 0, 4)
	eventually(t, "the group commit's timer is set", func() bool {
		return u.e.GroupCommitWaits(u.rec)
	})
	u.clock.Advance(time.Second)
	eventually(t, "the group commit runs", func() bool { return !u.e.HasEntry(f) })
	if got, err := u.fs.Store.Files().Get(t.Context(), u.fs.Admin, h); err != nil || got.Size != 0 {
		t.Errorf("committed size %d, %v; want the dropped write uncommitted", got.Size, err)
	}

	cv, seq, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if cv == v || seq != 1 {
		t.Errorf("the next Commit answered verifier %x, sequence %d; want other than the write's %x and 1", cv, seq, v)
	}
	w, err := u.e.Write(t.Context(), u.share.ID, f, 0, []byte("anew"), engine.WriteOpts{Done: func() {}})
	if err != nil {
		t.Fatal(err)
	}
	if cw, _, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0); err != nil || cw != w {
		t.Errorf("the Commit after a new write answered %x, %v; want the write's %x", cw, err, w)
	}
}

// A window Commit's own sync fails is answered as a success, with the new
// verifier and the raised sequence, never an I/O error.
func TestAFailedWindowOnCommitsSyncIsNoError(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	v, err := u.e.Write(t.Context(), u.share.ID, f, 0, []byte("lost"), engine.WriteOpts{Done: func() {}})
	if err != nil {
		t.Fatal(err)
	}
	u.failWindow(f, 0, 4)
	cv, seq, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0)
	if err != nil {
		t.Fatalf("Commit over a failed window: %v, want success", err)
	}
	if cv == v || seq != 1 {
		t.Errorf("verifier %x, sequence %d; want other than %x, and 1", cv, seq, v)
	}
}

// A SyncError naming a file no failed-window event covers still raises that
// file's sequence, once.
func TestASyncErrorWithNoEventRaisesItsFile(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("held"))
	u.failWindow(f, 100, 4) // past what f holds: no event, only the SyncError
	if _, seq, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0); err != nil || seq != 1 {
		t.Errorf("Commit: sequence %d, %v; want 1", seq, err)
	}
}

// A failed window promises nothing durable, the other files' writes
// included: the group commit syncs again before it commits any of them.
func TestAFailedWindowIsSyncedAgain(t *testing.T) {
	var mu sync.Mutex
	var u *unit
	var early []entity.FileID // the files committed that the journal does not hold durable
	u = newUnit(t, onCommit(func(ctx context.Context, next engine.Existence, p []metadata.PendingExistence, marks *metadata.MarksWrite) (map[entity.FileID]error, error) {
		mu.Lock()
		for _, pe := range p {
			if !u.j.Durable(journal.NewFileID(pe.File)) {
				early = append(early, pe.File)
			}
		}
		mu.Unlock()
		return next.Commit(ctx, p, marks)
	}))
	a, b := u.create(t, "a"), u.create(t, "b")
	u.write(t, a, 0, []byte("lost"))
	u.write(t, b, 0, []byte("kept"))
	u.j.FailSync(journal.NewFileID(a), journal.Extent{Len: 4}, journal.NewFileID(b))
	if err := u.e.CommitAll(t.Context(), u.rec); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(early) > 0 {
		t.Errorf("%d files committed before their writes were durable", len(early))
	}
	if u.e.HasEntry(b) {
		t.Error("b was not committed")
	}
}

// One failed window raises its file's sequence once, though LossSeq's drain
// read its event before Commit's sync met its SyncError.
func TestAFailedWindowRaisesOnce(t *testing.T) {
	u := newUnit(t)
	f := u.create(t, "a")
	u.write(t, f, 0, []byte("lost"))
	u.failWindow(f, 0, 4)
	if s := u.e.LossSeq(u.share.ID, f); s != 1 {
		t.Fatalf("LossSeq after the window failed: %d, want 1", s)
	}
	if _, seq, err := u.e.Commit(t.Context(), u.share.ID, f, 0, 0); err != nil || seq != 1 {
		t.Errorf("Commit after LossSeq: sequence %d, %v; want still 1", seq, err)
	}
}

// A failing file whose writes a failed window dropped is no longer named
// failing once its next batch finds nothing to commit.
func TestAFailingFileWhoseWritesWereDroppedIsCleared(t *testing.T) {
	u := newUnit(t)
	_, dir := u.fs.Create(t, u.fs.Admin, u.fs.Root, "d", metadata.Dir(0o755))
	d := dir.ID
	u.write(t, d, 0, []byte("not content"))
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_ = u.e.CommitExistence(ctx, u.share.ID, d)
	if !u.e.Failing(u.rec, d) {
		t.Fatal("the directory's commit is not named failing")
	}
	u.failWindow(d, 0, 11)
	_ = u.e.LossSeq(u.share.ID, d) // drains: the window's write leaves the entry
	u.clock.Advance(time.Minute)   // past the backoff
	eventually(t, "the failure is cleared", func() bool { return !u.e.Failing(u.rec, d) })
}

// A failed window's loss drained between a write's WriteAt and its insert
// finds no pending write to drop, so the insert drops it: the committed size
// excludes it, nothing is charged, and Done runs once.
func TestAFailedWindowBeforeTheWritesInsertDropsIt(t *testing.T) {
	u, jh := newHookedUnit(t)
	h, made := u.fs.Create(t, u.fs.Admin, u.fs.Root, "a", metadata.Regular(0o644))
	f := made.ID
	var once sync.Once
	jh.written.set(func() {
		once.Do(func() {
			u.failWindow(f, 0, 4)
			u.e.LossSeq(u.share.ID, f) // drains the loss
		})
	})
	var dones atomic.Int32
	if _, err := u.e.Write(t.Context(), u.share.ID, f, 0, []byte("lost"), engine.WriteOpts{Done: func() { dones.Add(1) }}); err != nil {
		t.Fatal(err)
	}
	if err := u.e.CommitExistence(t.Context(), u.share.ID, f); err != nil {
		t.Fatal(err)
	}
	if got, err := u.fs.Store.Files().Get(t.Context(), u.fs.Admin, h); err != nil || got.Size != 0 || got.Charged != 0 {
		t.Errorf("size %d, charged %d, %v; want the dropped write uncommitted, charging nothing", got.Size, got.Charged, err)
	}
	if n := dones.Load(); n != 1 {
		t.Errorf("Done ran %d times, want once", n)
	}
}

// A commit asked for now leaves out a file a failed window left undurable,
// though none of its writes was lost: what of it is durable is not known until
// a sync of it, so the round commits none of it, and the file's own next
// Commit reports no loss.
func TestANowCommitLeavesOutAFileOwedAFailedWindow(t *testing.T) {
	u := newUnit(t)
	ha, a := u.fs.Create(t, u.fs.Admin, u.fs.Root, "a", metadata.Regular(0o644))
	hb, b := u.fs.Create(t, u.fs.Admin, u.fs.Root, "b", metadata.Regular(0o644))
	write := func(f entity.FileID) {
		opts := engine.WriteOpts{Done: func() {}}
		if _, err := u.e.Write(t.Context(), u.share.ID, f, 0, []byte("data"), opts); err != nil {
			t.Fatal(err)
		}
	}
	write(a.ID)

	if err := u.e.CommitExistence(t.Context(), u.share.ID, a.ID); err != nil {
		t.Fatal(err)
	}

	_, c := u.fs.Create(t, u.fs.Admin, u.fs.Root, "c", metadata.Regular(0o644))

	write(b.ID)
	write(c.ID)
	u.j.FailSync(journal.NewFileID(c.ID), journal.Extent{Off: 0, Len: 4}, journal.NewFileID(b.ID))
	write(a.ID)

	if _, _, err := u.e.Commit(t.Context(), u.share.ID, a.ID, 0, 0); err != nil {
		t.Fatalf("commit a: %v", err)
	}

	files := u.fs.Store.Files()
	if got, err := files.Get(t.Context(), u.fs.Admin, ha); err != nil || got.Size != 4 {
		t.Fatalf("a's committed size %d, %v; want 4", got.Size, err)
	}

	if got, err := files.Get(t.Context(), u.fs.Admin, hb); err != nil || got.Size != 0 {
		t.Errorf("b's committed size after a's commit %d, %v; want 0: b owes a sync", got.Size, err)
	}

	if _, seq, err := u.e.Commit(t.Context(), u.share.ID, b.ID, 0, 0); err != nil || seq != 0 {
		t.Errorf("b's next Commit answered loss %d, %v; want 0: none of b was lost", seq, err)
	}
}
