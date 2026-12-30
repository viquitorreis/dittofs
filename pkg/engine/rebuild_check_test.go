//go:build engine_offload

package engine_test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

const (
	checkLen     = 24576 // bytes of a file whose removal takes several batches
	checkCut     = 2048  // size every truncated file is cut to
	checkPending = 500   // dirty files the crash catches before their existence commits
)

// checkFiles is how many dirty files the crash leaves. The nightly run gives
// RFC 8 §15's count, 100,000.
var checkFiles = flag.Int("rebuild.files", 1000, "dirty files the crash leaves")

// offered counts, for each file, the times the offload source was handed it
// since the last start.
type offered struct {
	mu    sync.Mutex
	files map[entity.FileID]int
}

func (o *offered) watch(e *engine.Engine) {
	o.mu.Lock()
	o.files = map[entity.FileID]int{}
	o.mu.Unlock()

	e.OnWorkRun(func(_ context.Context, source string, items []workqueue.Item) {
		if source != offloadSource {
			return
		}

		o.mu.Lock()
		defer o.mu.Unlock()

		for _, it := range items {
			o.files[it.Key.ID]++
		}
	})
}

func (o *offered) seen() map[entity.FileID]int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return maps.Clone(o.files)
}

// crashedWork is a fixture and the files its test leaves work on.
type crashedWork struct {
	*enginetest.Fixture
	dirty map[entity.FileID]int // the files with bytes to upload, each once
}

// file is a new file holding p.
func (w *crashedWork) file(t *testing.T, name string, p []byte) entity.FileID {
	t.Helper()

	_, id := w.File(name)

	_, err := w.E.Write(t.Context(), w.Share.ID, id, 0, p, engine.WriteOpts{Done: func() {}})
	if err != nil {
		t.Fatalf("write %s: %v", name, err)
	}

	w.dirty[id] = 1

	return id
}

// holed is a new file of n bytes with three holes in its first checkLen, so
// that a removal over them takes several batches of the small store.
func (w *crashedWork) holed(t *testing.T, name string, n int) entity.FileID {
	t.Helper()

	id := w.file(t, name, bytes.Repeat([]byte("d"), n))

	if _, _, err := w.E.Commit(t.Context(), w.Share.ID, id, 0, 0); err != nil {
		t.Fatal(err)
	}

	for _, off := range []int64{4096, 12288, 20480} {
		if err := w.E.Deallocate(t.Context(), w.Share.ID, id, off, 4096); err != nil {
			t.Fatal(err)
		}
	}

	return id
}

// unlink takes name's last entry away and releases its file.
func (w *crashedWork) unlink(t *testing.T, name string, id entity.FileID) {
	t.Helper()

	ns := w.FS.Store.Namespace()
	if _, err := ns.Unlink(t.Context(), w.FS.Admin, w.FS.Root, []byte(name), nil); err != nil {
		t.Fatal(err)
	}

	if _, err := w.E.Delete(t.Context(), w.Share.ID, id); err != nil {
		t.Fatal(err)
	}

	delete(w.dirty, id)
}

// offloaded marks the n bytes of file id safe in the remote store.
func (w *crashedWork) offloaded(t *testing.T, id entity.FileID, n int64) {
	t.Helper()

	f := journal.NewFileID(id)
	through := []journal.Capture{{ID: f, Through: journal.Version{Counter: unitLimit}}}

	err := w.Handle().OffloadMany(t.Context(), through, 0, 0, func(
		_ context.Context,
		_ []journal.Offer,
		report func(journal.FileID, []journal.Extent) error,
	) error {
		return report(f, []journal.Extent{{Len: n}})
	})
	if err != nil {
		t.Fatal(err)
	}

	delete(w.dirty, id)
}

// unfinished is the removals of the share not yet pruned, by file.
func (w *crashedWork) unfinished(t *testing.T) map[entity.FileID]entity.Removal {
	t.Helper()

	left := map[entity.FileID]entity.Removal{}

	for u, err := range w.FS.Store.Content().UnfinishedRemovals(
		t.Context(),
		w.Share.ID,
		uint64(w.Share.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatal(err)
		}

		left[u.File] = u.Removal
	}

	return left
}

// failRemovals lets the store set each file's removal record as many times as
// sets says, the first being the removal's own commit and each later one a
// batch, and fails every transaction that sets it once more.
func (w *crashedWork) failRemovals(sets map[entity.FileID]int) {
	var mu sync.Mutex

	w.FailUpdatesSetting(func(key []byte) bool {
		mu.Lock()
		defer mu.Unlock()

		for id, n := range sets {
			if !w.SetsRemoval(key, id) {
				continue
			}

			sets[id] = n - 1

			return n <= 0
		}

		return false
	})
}

// wantOffered fails unless the offload source was handed exactly the dirty
// files, each once.
func (w *crashedWork) wantOffered(t *testing.T, o *offered) {
	t.Helper()

	// The minute is for one more file, not for all of them, so a slow machine
	// with many files does not run out of it.
	last, since := 0, time.Now()
	for last < len(w.dirty) && time.Since(since) < time.Minute {
		time.Sleep(50 * time.Millisecond)

		if n := len(o.seen()); n > last {
			last, since = n, time.Now()
		}
	}

	eventually(t, "the offload source is idle", func() bool {
		st := w.E.Stats().Journals[w.Dir].Work[offloadSource][w.Share.Shard]

		return st.Pending == 0 && st.Running == 0
	})

	got := o.seen()
	lost, extra := 0, 0

	for id := range w.dirty {
		if got[id] == 0 {
			lost++
		}
	}

	for id, n := range got {
		if n != w.dirty[id] {
			extra++
		}
	}

	if lost > 0 || extra > 0 {
		t.Errorf("of %d dirty files %d never reached the upload, and %d files reached it "+
			"more than once or with nothing to upload", len(w.dirty), lost, extra)
	}
}

// A node that dies with many files to upload and with removals at every
// stage finds all of that work again from its disk alone: each dirty file is
// handed to the upload once, each removal ends, and the client whose clone the
// crash cut has it answered when it asks again.
//
// Only removals are in backoff here, since no upload can fail yet: the epic
// that puts to the remote store adds the uploads in backoff.
func TestRebuildAfterACrashFindsAllWork(t *testing.T) {
	if *checkFiles < 1 {
		t.Fatalf("-rebuild.files is %d, want 1 or more", *checkFiles)
	}

	var o offered

	w := &crashedWork{
		Fixture: enginetest.NewWithSmallBatches(
			t,
			enginetest.FloorEntries,
			enginetest.WithBuilt(o.watch),
			// The disk of the test copies a segment for each record it reads back.
			enginetest.WithSegmentCap(1<<20),
			enginetest.WithHeapSlack(1<<30),
		),
		dirty: map[entity.FileID]int{},
	}
	ctx, share := t.Context(), w.Share.ID
	source := bytes.Repeat([]byte("s"), checkLen)

	clean := w.file(t, "clean", []byte("uploaded"))
	w.offloaded(t, clean, 8)

	released := w.file(t, "released", []byte("deleted"))
	w.unlink(t, "released", released)

	src := w.file(t, "src", source)
	dst := w.holed(t, "dst", 2*checkLen)
	cut := w.holed(t, "cut", checkLen)

	eventually(t, "the setup's own removals end", func() bool { return len(w.unfinished(t)) == 0 })

	truncated := []entity.FileID{cut}
	sets := map[entity.FileID]int{cut: 2, dst: 2}

	for i := range 3 {
		id := w.file(t, fmt.Sprintf("truncated%d", i), source)
		truncated = append(truncated, id)
		sets[id] = 1
	}

	w.failRemovals(sets)

	for _, id := range truncated {
		if err := w.E.Truncate(ctx, share, id, checkCut); err != nil {
			t.Fatal(err)
		}
	}

	clone := func(ctx context.Context) error {
		return w.E.Clone(ctx, share, src, share, dst, vfserr.Extent{Len: checkLen})
	}

	w.AwaitSpares(2)

	dying, die := context.WithCancel(ctx)
	defer die()

	first := make(chan error, 1)

	go func() { first <- clone(dying) }()

	eventually(t, "every failing removal is in backoff", func() bool {
		return removalWorkOf(t, w.E, w.Share).Backoff == len(truncated)+1
	})
	die()

	if err := <-first; err == nil {
		t.Fatal("the clone answered before its copy was committed")
	}

	for i := range *checkFiles {
		id := w.file(t, fmt.Sprintf("f%d", i), []byte("dirty"))

		// The crashed engine's close walks every pending file once per batch
		// of them: with all 100,000 pending it nears the fixture's deadline.
		if i < *checkFiles-checkPending {
			if err := w.E.CommitExistence(ctx, share, id); err != nil {
				t.Fatal(err)
			}
		}
	}

	// A crash keeps only the writes a sync covered.
	var ids []journal.FileID
	for id := range w.dirty {
		ids = append(ids, journal.NewFileID(id))
	}

	// In groups: one Sync compares every record not yet synced with every ID.
	for some := range slices.Chunk(ids, 1000) {
		if _, err := w.Handle().Sync(ctx, some...); err != nil {
			t.Fatal(err)
		}
	}

	// The last batch of a release commits and the node dies before its prune.
	done := w.file(t, "done", []byte("deleted"))
	w.HoldBatches()
	w.unlink(t, "done", done)

	_, err := w.FS.Store.Content().Resume(ctx, share, done, entity.JournalVersion{})
	if err != nil {
		t.Fatal(err)
	}

	w.Crash()

	left := w.unfinished(t)
	if len(left) != len(truncated)+2 || !left[done].Done ||
		left[cut].Cursor == 0 || left[dst].Cursor == 0 {
		t.Fatalf("the crash left %+v, want %d truncates, a clone and a done release, "+
			"the first truncate and the clone past their first batch", left, len(truncated))
	}

	w.wantOffered(t, &o)

	events := w.E.Stats().Journals[w.Dir].QueueEvents
	if events["dirty"]+events["age_tick"]+events["pressure"] != 0 {
		t.Errorf("events %+v posted work after the start, want the rebuild alone", events)
	}

	if got := removalWorkOf(t, w.E, w.Share).Dropped; got != 0 {
		t.Errorf("the queue refused %d removals, want none", got)
	}

	// Asked while the rebuilt clone is held, so it can only join that clone: one
	// that did not would answer a delay at once, or copy the bytes itself later.
	late, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()

	again := make(chan error, 1)

	go func() { again <- clone(late) }()

	select {
	case err := <-again:
		t.Fatalf("the clone asked again answers %v before the rebuilt one's batches have run", err)
	case <-time.After(100 * time.Millisecond):
	}

	w.ReleaseBatches()
	eventually(t, "every removal the crash left ends", func() bool {
		return len(w.unfinished(t)) == 0
	})

	for _, id := range truncated {
		n, err := w.E.Read(ctx, share, id, 0, make([]byte, checkLen))
		if n != checkCut || err != nil {
			t.Errorf("a truncated file reads %d bytes, %v, want %d", n, err, checkCut)
		}
	}

	if got := w.KeysOf(done); len(got) != 0 {
		t.Errorf("the released file still holds the keys %q", got)
	}

	if err := <-again; err != nil {
		t.Errorf("the clone asked again, once the rebuilt one ended: %v", err)
	}

	got := make([]byte, checkLen)
	if _, err := w.E.Read(ctx, share, dst, 0, got); err != nil || !bytes.Equal(got, source) {
		t.Errorf("the clone's destination does not read its source's bytes: %v", err)
	}
}
