//go:build engine_offload

package conformance

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/remote"
	"github.com/cubbit/dittofs/pkg/remote/memory"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// The read, clone and fill rows, RFC 8 §15.1. Each composes the carver, the
// chain and the syncer over RFC 4's in-memory store under its fault wrapper:
// a fetch is held with a Hold rule on Remote, a chunk corrupted with a Flip.
// A file evicted after its offload is read from the remote store alone.

// smallBatchEntries is the store transaction's entry limit the clone rows
// force, a limit that leaves K at the key budget's floor once it sets aside
// a batch's fixed records. A phase-2 batch then takes one item of each
// kind, as it does for any K below 54, since a batch
// reserves four keys and splits the rest over five kinds of ten keys each.
// So the batches a clone takes follow its carved chunks, at least one each,
// which the rows assert before they clone.
const smallBatchEntries = enginetest.FloorEntries

// carvedAtLeast fails the row unless the first n bytes of file id carve into
// at least want chunks, so a clone of them takes at least want batches. The
// rows count on the fixture carver's Target, RFC 13 Appendix B's 256 KiB,
// whose chunks are at most four times it, and assert the count rather than
// derive it.
func carvedAtLeast(t *testing.T, f *enginetest.Fixture, id entity.FileID, n int64, want int) {
	t.Helper()
	if got := len(chunksOf(t, f, id, n)); got < want {
		t.Fatalf("the source's first %d bytes carve into %d chunks, want at least %d, so the clone takes several batches: is the carver's Target larger than the fixture's?", n, got, want)
	}
}

// bounded is a context that ends at the backstop, so a call that deadlocks
// against a hold fails the row naming its deadline rather than hanging it.
func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), backstop)
	t.Cleanup(cancel)
	return ctx
}

// delayed reports whether err is ErrDelay for cause.
func delayed(err error, cause vfserr.DelayCause) bool {
	var d *vfserr.Delay
	return errors.As(err, &d) && d.Cause == cause
}

// cold writes p at 0 of a new file named name, offloads it whole and evicts
// it, so a read of it reaches the remote store.
func cold(t *testing.T, f *enginetest.Fixture, name string, p []byte) entity.FileID {
	t.Helper()
	_, id := f.File(name)
	offWrite(t, f, id, 0, p)
	ageOut(f)
	offPass(t, f)
	evictMarked(t, f, id, int64(len(p)))
	return id
}

// readInto reads into dst from off of file id under the backstop and answers
// the bytes read and the error, failing nothing, so a row may call it from a
// goroutine.
func readInto(t *testing.T, f *enginetest.Fixture, id entity.FileID, off int64, dst []byte) (int, error) {
	return f.E.Read(bounded(t), f.Share.ID, id, off, dst)
}

// goRead reads into dst from off of file id on its own goroutine, answering
// the read's error on the channel.
func goRead(t *testing.T, f *enginetest.Fixture, id entity.FileID, off int64, dst []byte) <-chan error {
	read := make(chan error, 1)
	go func() {
		_, err := readInto(t, f, id, off, dst)
		read <- err
	}()
	return read
}

// goPass runs one pass over f's share on its own goroutine, answering its
// error on the channel.
func goPass(t *testing.T, f *enginetest.Fixture) <-chan error {
	passed := make(chan error, 1)
	go func() { passed <- f.RunPass(bounded(t), f.Share.ID) }()
	return passed
}

// refuseGets fails every get of the remote store from now on, announcing
// each name on the channel, until stop is called.
func refuseGets(t *testing.T, r *memory.Wrapper) (gets <-chan remote.Name, stop func()) {
	t.Helper()
	ch := make(chan remote.Name, 16)
	stop = r.Inject(memory.Rule{Op: "get", When: func(m memory.Match) bool {
		announce(ch, m.Name)
		return true
	}}, memory.Fail(remote.ErrTransient))
	t.Cleanup(stop)
	return ch, stop
}

// noGet fails the row when a get was announced on gets.
func noGet(t *testing.T, gets <-chan remote.Name, what string) {
	t.Helper()
	select {
	case name := <-gets:
		t.Errorf("%s issued a get of %v, want none", what, name)
	default:
	}
}

// cloneCursor is how far the running clone onto file id has got through its
// phase 2: the cursor of the file's unfinished removal of kind clone, read
// from the store, below which every batch has committed.
func cloneCursor(t *testing.T, f *enginetest.Fixture, id entity.FileID) int64 {
	t.Helper()
	for u, err := range f.FS.Store.Content().UnfinishedRemovals(
		t.Context(),
		f.Share.ID,
		uint64(f.Share.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatalf("read the unfinished removals: %v", err)
		}
		if u.File == id && u.Removal.Kind == entity.RemoveClone && !u.Removal.Done {
			return u.Removal.Cursor
		}
	}
	t.Fatalf("the store holds no unfinished clone onto file %v", id)
	return 0
}

// orphaned reports whether open state's table reported file id an orphan.
func orphaned(f *enginetest.Fixture, id entity.FileID) bool {
	return slices.ContainsFunc(f.ClosedReports(), func(c enginetest.Closed) bool { return c.File == id && c.Result.Orphan })
}

// Offload [0, 4 MiB), overwrite [1, 2 MiB) and Commit, then drop the
// journal's record of the overwrite before it is offloaded: the overwrite
// reads Lost with no get issued, since its ref is stale, and the rest reads
// the first write.
func TestRFC8A_StaleRef(t *testing.T) {
	f := offloadFixture(t)
	const n = 4 * mebi
	first := pattern(n, 50)
	id := cold(t, f, "a", first)
	over := pattern(mebi, 51)
	offWrite(t, f, id, mebi, over)
	if _, _, err := f.E.Commit(t.Context(), f.Share.ID, id, mebi, mebi); err != nil {
		t.Fatalf("Commit of the overwrite: %v", err)
	}
	dropAsCorrupt(t, f, over)
	f.Crash()

	gets, stop := refuseGets(t, f.Remote())
	if _, err := readInto(t, f, id, mebi, make([]byte, mebi)); !errors.Is(err, vfserr.ErrLost) {
		t.Errorf("the read of the overwrite the journal lost = %v, want ErrLost, never the stale ref's bytes", err)
	}
	noGet(t, gets, "the read of the lost overwrite")
	stop()
	if got := offRead(t, f, id, 0, mebi); !bytes.Equal(got, first[:mebi]) {
		t.Error("[0, 1 MiB) reads other than the first write")
	}
	if got := offRead(t, f, id, 2*mebi, n-2*mebi); !bytes.Equal(got, first[2*mebi:]) {
		t.Error("[2, 4 MiB) reads other than the first write")
	}
}

// Between a read's journal step and its metadata step the extent is
// committed, reported and released: the read returns the bytes, not Lost.
// Swapping the two steps in a test build, which makes this row fail, is the
// row's own check, made when it turns green.
func TestRFC8A_TheOrderOfAReadsSteps(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	p := pattern(mebi, 52)
	offWrite(t, f, id, 0, p)
	ageOut(f)

	entered, release := f.HoldBetweenReadSteps()
	got := make([]byte, len(p))
	read := goRead(t, f, id, 0, got)
	recv(t, entered, "the read between its journal step and its metadata step")
	if err := f.RunPass(bounded(t), f.Share.ID); err != nil {
		t.Fatalf("the pass while a read is between its steps: %v", err)
	}
	evictMarked(t, f, id, int64(len(p)))
	release()
	if err := recv(t, read, "the held read"); err != nil {
		t.Fatalf("the read across a commit, report and release = %v, want the bytes, not Lost", err)
	}
	if !bytes.Equal(got, p) {
		t.Error("the read across a commit, report and release returned other than the file's bytes")
	}
}

// With the fifth chunk of a cold read corrupt in the remote store, the first
// four chunks' bytes reach the reader's buffer, no byte of the fifth does,
// and the read fails as corrupt.
func TestRFC8A_StreamingVerified(t *testing.T) {
	f := offloadFixture(t)
	const n = 8 * mebi
	p := pattern(n, 53)
	id := cold(t, f, "a", p)
	chunks := chunksOf(t, f, id, n)
	if len(chunks) < 5 {
		t.Fatalf("the file carved into %d chunks, want at least five", len(chunks))
	}
	fifth := chunks[4]
	block, at := f.ChunkAt(id, fifth.Offset)
	f.Remote().Inject(memory.Rule{Op: "get", Name: block}, memory.Flip(at))

	const unread = 0xA5 // what the buffer holds where the read wrote nothing
	dst := bytes.Repeat([]byte{unread}, n)
	got, err := readInto(t, f, id, 0, dst)
	if !errors.Is(err, vfserr.ErrCorrupt) {
		t.Errorf("the read over a corrupt fifth chunk = %v, want ErrCorrupt", err)
	}
	if int64(got) != fifth.Offset {
		t.Errorf("the read answered %d bytes, want the first four chunks' %d", got, fifth.Offset)
	}
	if !bytes.Equal(dst[:fifth.Offset], p[:fifth.Offset]) {
		t.Error("the first four chunks' bytes did not reach the reader's buffer")
	}
	if !bytes.Equal(dst[fifth.Offset:fifth.End()], bytes.Repeat([]byte{unread}, int(fifth.Length))) {
		t.Error("a byte of the corrupt fifth chunk reached the reader's buffer")
	}
}

// A Fill that fails leaves the cold read returning the fetched bytes.
func TestRFC8A_FillCannotFailARead(t *testing.T) {
	f := offloadFixture(t)
	p := pattern(mebi, 54)
	id := cold(t, f, "a", p)
	fired := f.FailNextFill(errors.New("fixture: the fill failed"))
	if got := offRead(t, f, id, 0, mebi); !bytes.Equal(got, p) {
		t.Error("the read whose fill failed returned other than the fetched bytes")
	}
	recv(t, fired, "the failing fill") // else the read was served with no fill to fail
}

// A write landing while a cold read's fetch is stalled survives the fill
// that follows the fetch.
func TestRFC8A_FillLosesToAWrite(t *testing.T) {
	f := offloadFixture(t)
	p := pattern(mebi, 55)
	id := cold(t, f, "a", p)

	entered, release := holdCalls(t, f.Remote(), "get", 0)
	read := goRead(t, f, id, 0, make([]byte, mebi))
	recv(t, entered, "the cold read's fetch")
	w := pattern(pageSize, 56)
	if err := boundedWrite(t, f, f.Share.ID, id, 0, w); err != nil {
		t.Fatalf("the write while a fetch is stalled: %v", err)
	}
	release()
	if err := recv(t, read, "the read whose fetch was stalled"); err != nil {
		t.Fatalf("the read whose fetch was stalled: %v", err)
	}
	if got := offRead(t, f, id, 0, pageSize); !bytes.Equal(got, w) {
		t.Error("after the fill the written extent reads other than the write: the fill installed over it")
	}
	if got := offRead(t, f, id, pageSize, mebi-pageSize); !bytes.Equal(got, p[pageSize:]) {
		t.Error("after the fill the rest of the file reads other than the offloaded bytes")
	}
}

// A chunk relocated twice between a reader's resolution and its get, each
// old block swept, reads; a truncate between resolution and get, the block
// then gone from the store, reads past end of file, not Lost; a ranged read
// failing verification is corrupt and not re-resolved. The read is held
// after its resolution and before its get reaches the store, so the get
// meets the block the relocations or the truncate left absent.
func TestRFC8A_Reresolution(t *testing.T) {
	f := offloadFixture(t)
	r := f.Remote()

	p := pattern(mebi, 57)
	a := cold(t, f, "a", p)
	entered, next, release := f.HoldAfterResolution()
	got := make([]byte, mebi)
	read := goRead(t, f, a, 0, got)
	// Each relocation lands between one resolution and its get, so the read
	// re-resolves twice, each answer naming a new location; the third
	// resolution finds the chunk where the second relocation left it.
	for i := range 3 {
		select {
		case <-entered:
		case err := <-read:
			t.Fatalf("the read answered %v before resolution %d, want it re-resolved", err, i+1)
		case <-time.After(backstop):
			t.Fatalf("resolution %d of the read, before its get: never happened within %v", i+1, backstop)
		}
		if i == 2 {
			break
		}
		if err := f.Relocate(bounded(t), a, 0); err != nil {
			t.Fatalf("relocate the read's chunk: %v", err)
		}
		next()
	}
	release()
	if err := recv(t, read, "the read across two relocations"); err != nil || !bytes.Equal(got, p) {
		t.Errorf("the read across two relocations = %v, or other bytes; want the file's bytes", err)
	}

	b := cold(t, f, "b", pattern(mebi, 58))
	block, _ := f.ChunkAt(b, mebi/2)
	entered, _, release = f.HoldAfterResolution()
	type answer struct {
		n   int
		err error
	}
	answered := make(chan answer, 1)
	go func() {
		n, err := readInto(t, f, b, mebi/2, make([]byte, pageSize))
		answered <- answer{n, err}
	}()
	recv(t, entered, "the read between its resolution and its get")
	if err := f.E.Truncate(bounded(t), f.Share.ID, b, 0); err != nil {
		t.Fatalf("Truncate between resolution and get: %v", err)
	}
	if errs := r.Delete(bounded(t), []remote.Name{block}); errors.Join(errs...) != nil {
		t.Fatalf("delete the truncated file's block %v: %v", block, errors.Join(errs...))
	}
	release()
	if a := recv(t, answered, "the read across a truncate"); a.n != 0 || a.err != nil {
		t.Errorf("the read across a truncate = %d bytes, %v; want 0 bytes and no error: past end of file, not Lost", a.n, a.err)
	}

	c := cold(t, f, "c", pattern(mebi, 59))
	block, at := f.ChunkAt(c, 0)
	// One get flipped: a re-resolution would get the chunk again and read it
	// clean, so a corrupt answer proves none was made.
	r.Inject(memory.Rule{Op: "get", Name: block, Count: 1}, memory.Flip(at))
	if _, err := readInto(t, f, c, 0, make([]byte, pageSize)); !errors.Is(err, vfserr.ErrCorrupt) {
		t.Errorf("a ranged read failing verification = %v, want ErrCorrupt with no re-resolution", err)
	}
}

// An offloaded extent of zeros written over with data and committed, never
// offloaded again, answers data to SEEK_HOLE and to an allocated-range query
// from its start.
func TestRFC8A_ZeroRefUnderAnOverwrite(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	offWrite(t, f, id, 0, make([]byte, mebi))
	ageOut(f)
	offPass(t, f)
	over := pattern(pageSize, 60)
	offWrite(t, f, id, 0, over)
	if _, _, err := f.E.Commit(t.Context(), f.Share.ID, id, 0, pageSize); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	for _, q := range []struct {
		what  string
		limit int64
	}{{"SEEK_HOLE", 0}, {"the allocated-range query", mebi}} {
		s, err := f.E.Allocation(t.Context(), f.Share.ID, id, 0, q.limit)
		if err != nil || s.Class == entity.Hole || s.Offset != 0 || s.Length < pageSize {
			t.Errorf("%s from 0 = %v %+v, %v; want data covering the overwrite's %d bytes", q.what, s.Class, s.Extent, err, pageSize)
		}
	}
}

// A clone of a source of at least two carved chunks onto a cold F while F
// is written outside the cloned extent, at a stall before its phase 1, one
// between its phases and one between two of its phase-2 batches: every
// acknowledged write outside the extent reads back from the journal, and
// again after F is offloaded and evicted. F is cold before the clone, so it
// holds refs outside the extent, which a clone that
// drops refs by file rather than by extent loses.
func TestRFC8A_CloneKeepsWritesOutsideItsExtentOffloaded(t *testing.T) {
	f := enginetest.NewWithSmallBatches(t, smallBatchEntries, enginetest.WithCarver(), enginetest.WithChain(), enginetest.WithSyncer())
	const n = 4 * mebi // at least two carved chunks, so phase 2 takes two batches or more
	s := pattern(n, 61)
	src := cold(t, f, "src", s)
	carvedAtLeast(t, f, src, n, 2)
	want := pattern(3*n, 62)
	dst := cold(t, f, "dst", want)
	copy(want[n:2*n], s)

	outside := func(off int64, seed uint64) {
		t.Helper()
		p := pattern(pageSize, seed)
		if err := boundedWrite(t, f, f.Share.ID, dst, off, p); err != nil {
			t.Fatalf("the write at %d outside the cloned extent: %v", off, err)
		}
		copy(want[off:], p)
	}
	entered, release := f.HoldNextClone()
	f.HoldBatches()
	between, next := f.HoldBetweenBatches()
	cloned := make(chan error, 1)
	go func() {
		cloned <- f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{DstOff: n, Len: n})
	}()
	recv(t, entered, "the clone's phase 1")
	outside(0, 63)
	release()
	f.WaitHeldBatch()
	outside(2*n, 64)
	f.ReleaseBatches()
	recv(t, between, "the clone between two batches")
	outside(3*n-pageSize, 99)
	next()
	if err := recv(t, cloned, "the clone"); err != nil {
		t.Fatalf("Clone: %v", err)
	}

	if got := offRead(t, f, dst, 0, 3*n); !bytes.Equal(got, want) {
		t.Error("after the clone the destination reads other than the clone over its acknowledged writes")
	}
	ageOut(f)
	offPass(t, f)
	evictMarked(t, f, dst, 3*n)
	if got := offRead(t, f, dst, 0, 3*n); !bytes.Equal(got, want) {
		t.Error("offloaded and evicted, the destination reads other than the clone over its acknowledged writes")
	}
}

// A demand read of an evicted F stalls at its fetch; a clone onto F lands;
// the fetch is released: its fill installs nothing, and the extent reads the
// source's bytes.
func TestRFC8A_NoPreCloneFill(t *testing.T) {
	f := offloadFixture(t)
	_, src := f.File("src")
	s := pattern(mebi, 65)
	offWrite(t, f, src, 0, s)
	dst := cold(t, f, "dst", pattern(mebi, 66))

	entered, release := holdCalls(t, f.Remote(), "get", 0)
	read := goRead(t, f, dst, 0, make([]byte, mebi))
	recv(t, entered, "the demand read's fetch")
	if err := f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{Len: mebi}); err != nil {
		t.Fatalf("the clone over a stalled fetch: %v", err)
	}
	release()
	recv(t, read, "the demand read") // it may answer either content: the clone raced it
	if got := offRead(t, f, dst, 0, mebi); !bytes.Equal(got, s) {
		t.Error("after the stalled fetch the destination reads other than the source: its fill installed")
	}
}

// Offload [0, 4 MiB) of a source, overwrite [1, 2 MiB) and Commit, drop the
// journal's record of the overwrite, and clone [0, 4 MiB) onto a destination
// holding other data: the clone completes, the destination's [1, 2 MiB)
// reads Lost, never zeros or the stale ref, and the rest reads the source.
func TestRFC8A_LostSourceRunCarried(t *testing.T) {
	f := offloadFixture(t)
	const n = 4 * mebi
	first := pattern(n, 67)
	src := cold(t, f, "src", first)
	over := pattern(mebi, 68)
	offWrite(t, f, src, mebi, over)
	if _, _, err := f.E.Commit(t.Context(), f.Share.ID, src, mebi, mebi); err != nil {
		t.Fatalf("Commit of the overwrite: %v", err)
	}
	dropAsCorrupt(t, f, over)
	f.Crash()

	_, dst := f.File("dst")
	offWrite(t, f, dst, 0, pattern(n, 69))
	if err := f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{Len: n}); err != nil {
		t.Fatalf("the clone of a source with a Lost run: %v, want it to complete", err)
	}
	if _, err := readInto(t, f, dst, mebi, make([]byte, mebi)); !errors.Is(err, vfserr.ErrLost) {
		t.Errorf("the destination's [1, 2 MiB) = %v, want ErrLost, never zeros or the stale ref", err)
	}
	if got := offRead(t, f, dst, 0, mebi); !bytes.Equal(got, first[:mebi]) {
		t.Error("the destination's [0, 1 MiB) reads other than the source")
	}
	if got := offRead(t, f, dst, 2*mebi, n-2*mebi); !bytes.Equal(got, first[2*mebi:]) {
		t.Error("the destination's [2, 4 MiB) reads other than the source")
	}
}

// §9.1 one source state, with K forced small. The legs are subtests, each
// over a fixture of its own.
func TestRFC8A_OneSourceState(t *testing.T) {
	newF := func(t *testing.T, opts ...enginetest.Option) *enginetest.Fixture {
		opts = append(opts, enginetest.WithCarver(), enginetest.WithChain(), enginetest.WithSyncer())
		return enginetest.NewWithSmallBatches(t, smallBatchEntries, opts...)
	}

	// Source writes between batch 1 and batch 2 answer ErrDelay, the far one
	// in a batch not yet run, and the destination equals the source at the
	// clone's start, while an offload of the source's dirty tail commits
	// during the clone.
	//
	// ponytail: the RFC row clones 1 GiB; the fixture's journal holds 64 MiB,
	// so the clone is 16 MiB with the far write at 90 % of it, as the row's
	// [900, 901 MiB) is of 1 GiB. Only [0, 15 MiB) is carved before the clone,
	// and its chunks set the batches, one each at least, asserted at four.
	// Clone 1 GiB once the fixture's journal can hold it.
	t.Run("batches", func(t *testing.T) {
		f := newF(t)
		const n = 16 * mebi
		const far, tail = n / 10 * 9, n - mebi
		s := pattern(n, 70)
		_, src := f.File("src")
		offWrite(t, f, src, 0, s[:tail])
		ageOut(f)
		offPass(t, f)
		offWrite(t, f, src, tail, s[tail:]) // dirty, for the pass during the clone
		carvedAtLeast(t, f, src, tail, 4)
		_, dst := f.File("dst")

		between, next := f.HoldBetweenBatches()
		cloned := make(chan error, 1)
		go func() {
			cloned <- f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{Len: n})
		}()
		recv(t, between, "the clone between batch 1 and batch 2")
		if at := cloneCursor(t, f, dst); at <= 0 || at > far {
			t.Errorf("between batch 1 and batch 2 the clone has run up to %d, want past 0 and not past the far write at %d", at, far)
		}
		for _, off := range []int64{0, far} {
			if err := boundedWrite(t, f, f.Share.ID, src, off, pattern(mebi, 71)); !errors.Is(err, vfserr.ErrDelay) {
				t.Errorf("a write of the source at %d between batches = %v, want ErrDelay", off, err)
			}
		}
		ageOut(f)
		if err := recv(t, goPass(t, f), "the source's offload during the clone"); err != nil {
			t.Errorf("the source's offload during the clone: %v, want it to commit", err)
		}
		if got, x := f.Offloaded(src), (entity.Extent{Offset: tail, Length: n - tail}); !covered(got, x) {
			t.Errorf("after the pass during the clone the journal marks %v of the source, want %v covered", got, x)
		}
		next()
		if err := recv(t, cloned, "the clone"); err != nil {
			t.Fatalf("Clone: %v", err)
		}
		if got := offRead(t, f, dst, 0, n); !bytes.Equal(got, s) {
			t.Error("the destination differs from the source as it was at the clone's start")
		}
	})

	// A clone of f[0, 4 MiB) onto f[8, 12 MiB) completes.
	t.Run("self-clone", func(t *testing.T) {
		f := newF(t)
		p := pattern(12*mebi, 72)
		_, id := f.File("f")
		offWrite(t, f, id, 0, p)
		ageOut(f)
		offPass(t, f)
		if err := f.E.Clone(bounded(t), f.Share.ID, id, f.Share.ID, id, vfserr.Extent{DstOff: 8 * mebi, Len: 4 * mebi}); err != nil {
			t.Fatalf("the self-clone: %v", err)
		}
		if got := offRead(t, f, id, 8*mebi, 4*mebi); !bytes.Equal(got, p[:4*mebi]) {
			t.Error("f[8, 12 MiB) reads other than f[0, 4 MiB) after the self-clone")
		}
	})

	// The source unlinked and its last handle closed mid-clone: the clone
	// completes, the release stays pending while it runs, and the source is
	// released after it.
	t.Run("unlink-and-close", func(t *testing.T) {
		f := newF(t)
		s := pattern(4*mebi, 73)
		src := cold(t, f, "src", s)
		_, dst := f.File("dst")
		f.HoldBatches()
		cloned := make(chan error, 1)
		go func() {
			cloned <- f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{Len: 4 * mebi})
		}()
		f.WaitHeldBatch()
		if _, err := f.FS.Store.Namespace().Unlink(t.Context(), f.FS.Admin, f.FS.Root, []byte("src"), nil); err != nil {
			t.Fatalf("unlink the source: %v", err)
		}
		retry, err := f.E.Delete(bounded(t), f.Share.ID, src) // its last handle closed
		if err != nil || retry == nil {
			t.Fatalf("the release of the cloning source = %v, %v; want it answered pending", retry, err)
		}
		// Best effort: a release that answered late would slip past it.
		select {
		case got := <-retry:
			t.Fatalf("the pending release yielded %v just before the clone's batches were released, want nothing", got)
		default:
		}
		f.ReleaseBatches()
		if err := recv(t, cloned, "the clone"); err != nil {
			t.Fatalf("Clone: %v", err)
		}
		if got := offRead(t, f, dst, 0, 4*mebi); !bytes.Equal(got, s) {
			t.Error("the destination reads other than the unlinked source")
		}
		got := recv(t, retry, "the source's release after the clone")
		if delayed(got, vfserr.DelayClone) {
			again, err := f.E.Delete(bounded(t), f.Share.ID, src)
			if err == nil && again != nil {
				err = recv(t, again, "the source's release run again")
			}
			got = err
		}
		if got != nil {
			t.Errorf("the source's release after the clone = %v, want it released", got)
		}
	})

	// The source unlinked with no open while the clone is stalled before
	// phase 1, its Release of the source stalled once called: the release is
	// pending, its channel silent until the clone is answered, then
	// ErrDelay(DelayClone); run once while Release is stalled it is refused
	// and the source still held; once Release returns open state reports
	// the source an orphan, and a release run then releases it, with no
	// restart.
	t.Run("stalled-release", func(t *testing.T) {
		f := newF(t, enginetest.WithCloseReports())
		s := pattern(4*mebi, 74)
		src := cold(t, f, "src", s)
		_, dst := f.File("dst")
		entered, releaseClone := f.HoldNextClone()
		cloned := make(chan error, 1)
		go func() {
			cloned <- f.E.Clone(bounded(t), f.Share.ID, src, f.Share.ID, dst, vfserr.Extent{Len: 4 * mebi})
		}()
		recv(t, entered, "the clone's phase 1")
		if err := f.UnlinkThroughOpens(bounded(t), "src", src); err != nil {
			t.Fatalf("unlink the source through open state: %v", err)
		}
		stalled, releaseRelease := f.HoldNextRelease()
		retry, err := f.E.Delete(bounded(t), f.Share.ID, src)
		if err != nil || retry == nil {
			t.Fatalf("the release of the cloning source = %v, %v; want it answered pending", retry, err)
		}
		// Best effort: this sees only what had answered by the time it looks,
		// just before the clone is let go.
		select {
		case got := <-retry:
			t.Fatalf("the pending release yielded %v before the clone was answered, want nothing", got)
		default:
		}
		releaseClone()
		if err := recv(t, cloned, "the clone"); err != nil {
			t.Fatalf("Clone: %v", err)
		}
		if got := recv(t, retry, "the pending release"); !delayed(got, vfserr.DelayClone) {
			t.Errorf("the pending release yielded %v, want ErrDelay(DelayClone)", got)
		}

		// The one release run during the stall is refused, and the content held.
		recv(t, stalled, "the clone's Release of its source")
		if _, err := f.E.Delete(bounded(t), f.Share.ID, src); err == nil {
			t.Error("the release run while Release is stalled was not refused")
		}
		if got := offRead(t, f, src, 0, 4*mebi); !bytes.Equal(got, s) {
			t.Error("the source's content is not held while its Release is stalled")
		}
		if orphaned(f, src) {
			t.Error("open state reported the source an orphan while the clone's Release of it is stalled, want its hold still open")
		}
		releaseRelease()
		// Open state, not the engine, reports the orphan: the source was
		// unlinked before the clone's hold was taken.
		settled(t, "open state reporting the source an orphan once Release returned", func() bool { return orphaned(f, src) })
		retry, err = f.E.Delete(bounded(t), f.Share.ID, src)
		if err == nil && retry != nil {
			err = recv(t, retry, "the release run once the orphan is reported")
		}
		if err != nil {
			t.Errorf("the release run once the orphan is reported = %v, want the source released with no restart", err)
		}
		if got := offRead(t, f, dst, 0, 4*mebi); !bytes.Equal(got, s) {
			t.Error("the destination reads other than the released source")
		}
	})
}
