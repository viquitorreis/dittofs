package enginetest

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// Each restart that hands Start every bound share hands it the second share
// exactly when the stopped process had it bound, the first share always, and
// the plain restart after it hands only the first again.
func TestRestartsHandStartEveryBoundShare(t *testing.T) {
	controls := []struct {
		name    string
		restart func(t *testing.T, f *Fixture)
	}{
		{"CrashAll", func(t *testing.T, f *Fixture) { f.CrashAll() }},
		{"CrashAllAfter", func(t *testing.T, f *Fixture) { f.CrashAllAfter(func() {}) }},
		{"RestartAllAnsweringStart", func(t *testing.T, f *Fixture) {
			if err := f.RestartAllAnsweringStart(func() {}); err != nil {
				t.Fatalf("RestartAllAnsweringStart: %v", err)
			}
		}},
	}
	for _, c := range controls {
		for _, bound := range []bool{true, false} {
			name := c.name + "/only the first bound"
			if bound {
				name = c.name + "/both bound"
			}
			t.Run(name, func(t *testing.T) {
				f := New(t)
				if bound {
					if err := f.E.Bind(t.Context(), f.Second); err != nil {
						t.Fatalf("Bind the second share: %v", err)
					}
				}
				first, second := f.ShareOpens(f.Share.Tag), f.ShareOpens(f.Second.Tag)
				c.restart(t, f)
				if got := f.ShareOpens(f.Share.Tag) - first; got != 1 {
					t.Errorf("opens of the first share's tag in the restart = %d, want 1", got)
				}
				want := int64(0)
				if bound {
					want = 1
				}
				if got := f.ShareOpens(f.Second.Tag) - second; got != want {
					t.Errorf("opens of the second share's tag in the restart, bound %v = %d, want %d", bound, got, want)
				}
				second = f.ShareOpens(f.Second.Tag)
				f.Restart()
				if got := f.ShareOpens(f.Second.Tag) - second; got != 0 {
					t.Errorf("opens of the second share's tag in the plain restart after %s = %d, want 0", c.name, got)
				}
			})
		}
	}
}

// RestartAllAnsweringStart answers a Start whose start transaction fails on
// the second share, the write of its version limit, as its error: the write
// is made only for a share Start was handed.
func TestRestartAllAnsweringStartAnswersStartsError(t *testing.T) {
	f := New(t)
	if err := f.E.Bind(t.Context(), f.Second); err != nil {
		t.Fatalf("Bind the second share: %v", err)
	}
	err := f.RestartAllAnsweringStart(func() {
		limit := append(keys.ID([]byte{keys.KindS}, f.Second.ID[:]), keys.SVl)
		f.FailUpdatesSetting(func(key []byte) bool { return bytes.Equal(key, limit) })
	})
	if !errors.Is(err, ErrMatchedUpdate) {
		t.Fatalf("RestartAllAnsweringStart with the second share's version-limit write failing = %v, want the injected %v", err, ErrMatchedUpdate)
	}
	if f.E != nil {
		t.Errorf("f.E after the failed Start = %v, want nil", f.E)
	}
}

// resumeBackstop bounds the wait for a resumed clone to finish; resumePoll is
// the pause between polls of its destination, each advancing the clock a
// second so a retry the resumption waits on comes due.
const (
	resumeBackstop = 10 * time.Second
	resumePoll     = 10 * time.Millisecond
)

// A clone inside the second share, crashed before its phase 1, finishes after
// CrashAll: its phase 2 holds the source open, which needs the second share's
// shard served, as a node serves the shard of every share it starts.
func TestCrashAllFinishesACloneOfTheSecondShare(t *testing.T) {
	f := New(t)
	ctx := t.Context()
	if err := f.E.Bind(ctx, f.Second); err != nil {
		t.Fatalf("Bind the second share: %v", err)
	}
	_, src := f.FS.Create(t, f.FS.Admin, f.SecondRoot, "src", metadata.Regular(0o644))
	_, dst := f.FS.Create(t, f.FS.Admin, f.SecondRoot, "dst", metadata.Regular(0o644))
	const size = 4096
	p := bytes.Repeat([]byte{'s'}, size)
	if _, err := f.E.Write(ctx, f.Second.ID, src.ID, 0, p, engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatalf("write the source: %v", err)
	}
	if _, err := f.HandleOf(f.Second.Tag).Sync(ctx, journal.NewFileID(src.ID)); err != nil {
		t.Fatalf("Sync the source: %v", err)
	}
	f.AwaitSpares(1)
	entered, release := f.HoldNextClone()
	e, cloned := f.E, make(chan error, 1)
	go func() {
		cloned <- e.Clone(ctx, f.Second.ID, src.ID, f.Second.ID, dst.ID, vfserr.Extent{Len: size})
	}()
	select {
	case <-entered:
	case err := <-cloned:
		t.Fatalf("Clone answered %v before its phase 1, want it held there", err)
	}
	f.CrashAll()
	release()
	if err := <-cloned; err != nil {
		t.Logf("the crashed process's clone answered %v, the crash's answer, of no matter", err)
	}

	// The resumption runs on the engine's own goroutine, so the wait polls
	// the destination's read, the real condition.
	got := make([]byte, size)
	var err error
	for end := time.Now().Add(resumeBackstop); time.Now().Before(end); time.Sleep(resumePoll) {
		if _, err = f.E.Read(ctx, f.Second.ID, dst.ID, 0, got); err == nil {
			break
		}
		f.Clock.Advance(time.Second)
	}
	if err != nil {
		t.Fatalf("the resumed clone's destination read = %v, want nil within %v", err, resumeBackstop)
	}
	if !bytes.Equal(got, p) {
		t.Errorf("the resumed clone's destination = %q..., want the source's %d bytes of %q", got[:1], size, p[:1])
	}
}

// offloadedInOneBlock is one file per name, each with one chunk committed and
// all the chunks in one block, written to the store behind the engine.
func offloadedInOneBlock(t *testing.T, f *Fixture, names ...string) []entity.FileID {
	t.Helper()

	const n = 1 << 20

	ctx, v := t.Context(), entity.VersionOf(10)
	block := metadata.BlockCommit{
		Namespace: f.Share.Namespace,
		Name:      entity.BlockName{0: 0xB1},
		Size:      int64(len(names)) * n,
	}

	var ids []entity.FileID

	for i, name := range names {
		_, id := f.File(name)
		ids = append(ids, id)

		failed, err := f.FS.Store.Existence().Commit(ctx, []metadata.PendingExistence{{
			Share: f.Share.ID,
			File:  id,
			Ops: []metadata.PendingOp{{
				Kind:    metadata.OpWrite,
				Version: v,
				Extent:  entity.ExtentOf(0, n),
			}},
		}}, nil)
		if err != nil || failed[id] != nil {
			t.Fatalf("commit the write of %s: %v, %v", name, err, failed[id])
		}

		chunk := entity.ChunkHash{0: 0xC0, 31: byte(i)}
		block.Chunks = append(block.Chunks, metadata.ChunkAt{
			Hash:     chunk,
			Position: int64(i) * n,
			Length:   n,
		})
		block.Files = append(block.Files, metadata.FileCommit{
			Share: f.Share.ID,
			File:  id,
			Refs: []entity.ChunkRef{{
				Length: n,
				Chunk:  chunk,
				Oldest: v,
				Newest: v,
			}},
		})
	}

	content := f.FS.Store.Content()

	err := content.Intend(ctx, block.Namespace, block.Name, metadata.Intent{
		Domain: metadata.DomainShard,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := content.Commit(ctx, block); err != nil {
		t.Fatal(err)
	}

	return ids
}

// storedRefs is the refs the store holds for a file of f's first share.
func storedRefs(t *testing.T, f *Fixture, id entity.FileID) []entity.ChunkRef {
	t.Helper()

	var out []entity.ChunkRef

	for c, err := range f.FS.Store.Inspect().Refs(t.Context(), f.Share.ID, id, 0) {
		if err != nil {
			t.Fatal(err)
		}

		out = append(out, c)
	}

	return out
}

// DropRefs leaves the file named with no ref, and the other file of its block
// with the ref it had.
func TestDropRefsDropsOneFilesRefs(t *testing.T) {
	f := New(t, WithRefs())
	ids := offloadedInOneBlock(t, f, "a", "b")

	a, b := storedRefs(t, f, ids[0]), storedRefs(t, f, ids[1])
	if len(a) != 1 || len(b) != 1 {
		t.Fatalf("a has %d refs and b %d before the drop, want 1 each", len(a), len(b))
	}

	f.DropRefs(ids[0])

	if got := storedRefs(t, f, ids[0]); len(got) != 0 {
		t.Errorf("a's refs after the drop = %+v, want none", got)
	}

	if got := storedRefs(t, f, ids[1]); !slices.Equal(got, b) {
		t.Errorf("b's refs after the drop of a's = %+v, want %+v", got, b)
	}
}

// Without WithRefs the drop fails by name and drops nothing, so a row that
// left the option out cannot pass for the wrong reason.
func TestDropRefsNeedsWithRefs(t *testing.T) {
	f := New(t)
	id := offloadedInOneBlock(t, f, "a")[0]

	const want = "fixture: DropRefs needs WithRefs"
	if err := f.dropRefs(id); err == nil || err.Error() != want {
		t.Errorf("DropRefs without the option: %v, want %q", err, want)
	}

	if got := storedRefs(t, f, id); len(got) != 1 {
		t.Errorf("%d refs after the refused drop, want 1", len(got))
	}
}

// A drop of a file with no ref fails by name: a row that named a file not yet
// offloaded, or one of the second share, would restart with nothing dropped.
func TestDropRefsFailsOnAFileWithNoRef(t *testing.T) {
	f := New(t, WithRefs())
	_, id := f.File("a")

	const want = "has no ref to drop"
	if err := f.dropRefs(id); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("DropRefs = %v, want an error saying %q", err, want)
	}
}

// A drop that fails says so, with the cause: the row's restart would find the
// refs left and mark the file's bytes offloaded again.
func TestDropRefsFailsWhenTheDropFails(t *testing.T) {
	f := New(t, WithRefs())
	id := offloadedInOneBlock(t, f, "a")[0]
	f.FailWrites()

	const want = "fixture: drop the refs of file"
	if err := f.dropRefs(id); !errors.Is(err, errFaulted) || !strings.Contains(err.Error(), want) {
		t.Errorf("DropRefs = %v, want %q with the cause %v", err, want, errFaulted)
	}
}
