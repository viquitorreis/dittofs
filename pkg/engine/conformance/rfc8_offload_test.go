//go:build engine_offload

package conformance

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/remote"
	"github.com/cubbit/dittofs/pkg/remote/memory"
	"github.com/cubbit/dittofs/pkg/sim"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// The offload path's rows, RFC 8 §15.1. Each composes the carver, the chain
// and the syncer, whose remote store is RFC 4's in-memory store under its
// fault wrapper: the rows read what it stores from the store itself.
//
// A row that expects a file offloaded to its end first advances the clock by
// the offload maximum age, so the file's end is settled and so real (RFC 2
// §2.4).

const (
	mebi = 1 << 20
	// blockTarget is the bytes the syncer option packs into one block; take it
	// from enginetest once the option declares it.
	blockTarget = 4 * mebi
	// carverMax is the carver's Max at the default Target of 256 KiB: four
	// times it (RFC 2 §3.2). On an artificial end the carver emits nothing
	// until it has Max bytes in view; take it from enginetest once the fixture
	// exposes the namespace's carver settings.
	carverMax = 4 * (256 << 10)
	// pageSize is a small extent inside one chunk: a page.
	pageSize = 4096
	// removalBackoff is the removal queue's shortest wait before it runs a
	// failed removal again; the wait doubles at each failure.
	removalBackoff = time.Second
	// listPage is the names one list of the remote store asks for.
	listPage = 1000
)

// Of three block commits of one pass, the middle block's fails: the journal
// marks exactly the first and third blocks' extents. The middle block is
// picked by the refs its commit writes, not by the order commits reach the
// store. The key budget K and the block's chunk-count cap both exceed one
// block of fresh chunks, so the first block closes at or after T; it passes T
// by at most one chunk (RFC 2 §5.2's P2), and the carver's chunks are at most
// a quarter of T, so it ends before 5T/4 and the second runs past 3T/2: a
// chunk starting in [5T/4, 3T/2) is carried by the second block alone.
func TestRFC8A_PerBlockReporting(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	n := int64(3 * blockTarget)
	offWrite(t, f, id, 0, pattern(n, 1))
	ageOut(f)

	middle := entity.Extent{Offset: blockTarget + blockTarget/4, Length: blockTarget / 4}
	f.FailUpdatesSetting(func(key []byte) bool {
		off, ok := refOffset(f.Share.ID, id, key)
		return ok && off >= middle.Offset && off < middle.End()
	})
	if err := f.RunPass(t.Context(), f.Share.ID); err == nil {
		t.Error("the pass whose middle block's commit failed returned nil, want that failure")
	}
	f.FailUpdatesSetting(nil)

	if objs := stored(t, f.Remote()); len(objs) != 3 {
		t.Fatalf("the pass stored %d blocks, want three", len(objs))
	}
	carved := carvedOf(t, f, id, 0, n)
	if len(carved) != 2 || carved[0].Offset != 0 || carved[1].End() != n || carved[0].Overlaps(middle) || carved[1].Overlaps(middle) {
		t.Fatalf("committed refs cover %v, want the first block's run from 0 and the third's to %d, and nothing of %v", carved, n, middle)
	}
	if got := f.Offloaded(id); !slices.Equal(got, carved) {
		t.Errorf("the journal marks %v, want exactly the first and third blocks' extents %v", got, carved)
	}
}

// An offer waits for a truncate stalled between its journal step and its
// transaction, and once both finish no ref lies past the file's size.
func TestRFC8A_GuardAcrossARemoval(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	// A file of a few chunks, so a pass that ignores the guard reaches its
	// first put well inside the window.
	const size, cut = mebi, pageSize
	offWrite(t, f, id, 0, pattern(size, 2))
	// The writes' existence commits first. The pass's capture commits
	// existence through the newest content write's version, never a pending
	// removal's, so it finds them covered and never waits on the stalled
	// removal: the offload guard alone holds the offer back, and the row fails
	// if the pass skips it.
	if err := f.E.CommitExistence(t.Context(), f.Share.ID, id); err != nil {
		t.Fatalf("CommitExistence: %v", err)
	}
	ageOut(f)
	offPass(t, f)
	// refsGone reads refs from the store's keys: they must decode.
	if len(refsFrom(t, f, id, 0)) == 0 {
		t.Fatal("no ref of the offloaded file reads from the store's keys, so no check of refs gone checks anything")
	}
	offWrite(t, f, id, 0, pattern(size, 12))
	if err := f.E.CommitExistence(t.Context(), f.Share.ID, id); err != nil {
		t.Fatalf("CommitExistence: %v", err)
	}
	ageOut(f)
	before := stored(t, f.Remote()) // the first pass's block

	stall := newHold(t, "set", "F‖*‖rm‖*", nil)
	f.FaultStore(stall)
	truncated := make(chan error, 1)
	go func() { truncated <- f.E.Truncate(t.Context(), f.Share.ID, id, cut) }()
	recv(t, stall.entered, "the truncate's removal transaction")

	passed := make(chan error, 1)
	go func() { passed <- f.RunPass(t.Context(), f.Share.ID) }()
	// No clock reaches the guard's wait, so a bounded wait is the assertion.
	select {
	case err := <-passed:
		t.Fatalf("the pass returned %v while the truncate was between its journal step and its transaction; want the offer to wait", err)
	case <-time.After(time.Second):
	}
	if objs := stored(t, f.Remote()); !slices.Equal(objs, before) {
		t.Fatalf("the pass stored %v while the truncate was stalled, the store held %v before it; want the offer to wait", objs, before)
	}

	f.Heal()
	stall.open()
	if err := recv(t, truncated, "the stalled truncate"); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if err := recv(t, passed, "the pass after the truncate"); err != nil {
		t.Fatalf("the pass after the truncate: %v", err)
	}
	if err := f.E.Truncate(t.Context(), f.Share.ID, id, size); err != nil {
		t.Fatalf("Truncate up: %v", err)
	}
	refsGone(t, f, id, cut)
	if got := offRead(t, f, id, cut, size-cut); !bytes.Equal(got, make([]byte, size-cut)) {
		t.Error("the extent past the truncated size reads other than zeros after a truncate up")
	}
}

// Two engines each believe they are primary for one file, each with its own
// guard: the store refuses the stale primary's offload commit and its
// existence commit, so neither its refs nor its size reach the store, and the
// file reads what the current primary wrote. The stale primary's bytes have
// their existence committed before the pair starts, so its pass, which
// commits pending existence before it offers, reaches its offload commit.
func TestRFC8A_GuardIsNotAFence(t *testing.T) {
	f := offloadFixture(t)
	h, id := f.File("a")
	offWrite(t, f, id, 0, pattern(mebi, 3))
	if err := f.E.CommitExistence(t.Context(), f.Share.ID, id); err != nil {
		t.Fatalf("the first primary's existence commit: %v", err)
	}
	ageOut(f)

	g := f.PrimaryPair()
	current := pattern(mebi, 4)
	offWrite(t, g, id, 0, current)
	ageOut(g)
	if err := g.RunPass(t.Context(), g.Share.ID); err != nil {
		t.Fatalf("the current primary's pass: %v", err)
	}
	refs, applied, objs := chunksOf(t, g, id, mebi), g.Committed(h).Applied, stored(t, g.Remote())

	staleOffload := f.RunPass(t.Context(), f.Share.ID)
	if got := f.Offloaded(id); len(got) != 0 {
		t.Errorf("after the stale primary's refused pass its journal marks %v, want none: no ref holds those bytes", got)
	}
	offWrite(t, f, id, 0, pattern(mebi, 5))
	staleExistence := f.E.CommitExistence(t.Context(), f.Share.ID, id)
	if got := chunksOf(t, g, id, mebi); !slices.Equal(got, refs) {
		t.Errorf("after the stale primary's pass the refs are %v, want the current primary's %v: its offload commit landed", got, refs)
	}
	if got := g.Committed(h).Applied; got != applied {
		t.Errorf("after the stale primary's existence commit applied is %v, want %v: its existence commit landed", got, applied)
	}
	if staleOffload == nil || staleExistence == nil {
		t.Errorf("the stale primary's offload pass answered %v and its existence commit %v, want both refused", staleOffload, staleExistence)
	}
	if got := stored(t, g.Remote()); !isSubset(objs, got) {
		t.Errorf("after the stale primary's pass the store holds %v, want the current primary's %v kept", got, objs)
	}
	evictMarked(t, g, id, int64(len(current)))
	if got := offRead(t, g, id, 0, int64(len(current))); !bytes.Equal(got, current) {
		t.Error("the file reads other than what the current primary wrote")
	}
}

// A put whose reply is lost after it stored is retried with the same name
// and bytes; the same content offered by a new pass is stored under a new
// name; a commit whose intent was removed fails and its content is offered
// again under a new name; and a delete landing late, after the object's
// record and intent are gone, touches no committed block.
func TestRFC8A_MintedNamesAndIntents(t *testing.T) {
	f := offloadFixture(t)
	r := f.Remote()
	p := pattern(mebi, 6)

	_, a := f.File("a")
	offWrite(t, f, a, 0, p)
	ageOut(f)
	lost := make(chan remote.Name, 16)
	dropLose := r.Inject(memory.Rule{Op: "put", Count: 1, When: func(m memory.Match) bool {
		announce(lost, m.Name)
		return true
	}}, memory.Lose())
	retried, held := make(chan remote.Name, 16), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release) // a row failing first leaves no put held
	dropHold := r.Inject(memory.Rule{Op: "put", When: func(m memory.Match) bool {
		if m.Attempt < 2 {
			return false
		}
		announce(retried, m.Name)
		return true
	}}, memory.Hold(0, held))
	passed := make(chan error, 1)
	go func() { passed <- f.RunPass(t.Context(), f.Share.ID) }()
	// The clock moves only once the first put has stored and its reply is
	// lost, so no step of the pass before it meets a deadline.
	firstPut := recv(t, lost, "the put whose reply is lost")
	for deadline := time.Now().Add(backstop); !slices.Contains(stored(t, r), firstPut); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the put of %v whose reply is lost never stored within %v", firstPut, backstop)
		}
	}
	name := awaitRetry(t, f, retried)
	if objs := stored(t, r); !slices.Equal(objs, []remote.Name{name}) {
		t.Fatalf("before the retry the store holds %v, want the lost reply's copy of %v alone", objs, name)
	}
	first := object(t, r, name)
	release()
	if err := recv(t, passed, "the pass whose put was retried"); err != nil {
		t.Fatalf("the pass whose put was retried: %v", err)
	}
	dropLose()
	dropHold()
	if objs := stored(t, r); !slices.Equal(objs, []remote.Name{name}) {
		t.Fatalf("after the retry the store holds %v, want %v alone: a retried put keeps its name", objs, name)
	}
	if !bytes.Equal(object(t, r, name), first) {
		t.Error("the retry stored other bytes under the same name")
	}

	_, b := f.File("b")
	offWrite(t, f, b, 0, p)
	ageOut(f)
	offPass(t, f)
	if objs := stored(t, r); len(objs) != 2 {
		t.Errorf("after a new pass over the same content the store holds %v, want it under a second name", objs)
	}

	_, c := f.File("c")
	q := pattern(mebi, 7)
	offWrite(t, f, c, 0, q)
	ageOut(f)
	before := stored(t, r)
	entered, releasePuts := holdPuts(t, r)
	go func() { passed <- f.RunPass(t.Context(), f.Share.ID) }()
	abandoned := recv(t, entered, "the put of c's block")
	if err := f.FS.Store.Blocks(f.Share.Namespace).Abandon(t.Context(), []entity.BlockName{entity.BlockName(abandoned)}); err != nil {
		t.Fatalf("remove the intent of %v: %v", abandoned, err)
	}
	releasePuts()
	if err := recv(t, passed, "the pass whose intent was removed"); !errors.Is(err, metadata.ErrNoIntent) {
		t.Errorf("the pass whose intent was removed returned %v, want %v: its commit fails", err, metadata.ErrNoIntent)
	}
	offPass(t, f)
	after := stored(t, r)
	reoffered := slices.DeleteFunc(slices.Clone(after), func(n remote.Name) bool { return slices.Contains(before, n) || n == abandoned })
	if !slices.Contains(after, abandoned) || len(reoffered) != 1 {
		t.Errorf("the store holds %v after c's passes, want %v and one new name: its commit fails and the content is offered again", after, abandoned)
	}
	if got, want := f.Offloaded(c), []entity.Extent{{Length: int64(len(q))}}; !slices.Equal(got, want) {
		t.Errorf("after the re-offer the journal marks %v, want %v", got, want)
	}

	// The object goes once record and intent are gone, and a delayed delete
	// of the same name lands after it.
	for range 2 {
		if errs := r.Delete(t.Context(), []remote.Name{abandoned}); errors.Join(errs...) != nil {
			t.Fatalf("delete %v: %v", abandoned, errors.Join(errs...))
		}
	}
	for _, x := range []struct {
		id entity.FileID
		p  []byte
	}{{a, p}, {b, p}, {c, q}} {
		evictMarked(t, f, x.id, int64(len(x.p)))
		if got := offRead(t, f, x.id, 0, int64(len(x.p))); !bytes.Equal(got, x.p) {
			t.Error("a committed block reads other than its bytes after the delayed delete landed")
		}
	}
}

// A run widened over an offloaded neighbour reads it frozen: the neighbour's
// release succeeds mid-pass, the pass reads the neighbour's old bytes, and
// the re-tiled refs read correctly (RFC 8 §6.7, RFC 1 §3.3).
//
// ponytail: the hold is at the put, after the carver read the neighbour, so
// the release lands after that read; a hold inside the offer's read would
// show the frozen read itself once the fixture can hold there.
func TestRFC8A_Widening(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	const n = 4 * mebi
	want := pattern(n, 8)
	offWrite(t, f, id, 0, want)
	ageOut(f)
	offPass(t, f)

	// An overwrite inside one ref, so the next run re-tiles it, widened over
	// its offloaded neighbours.
	over := pattern(64<<10, 9)
	offWrite(t, f, id, n/2, over)
	copy(want[n/2:], over)
	ageOut(f)

	entered, release := holdPuts(t, f.Remote())
	passed := make(chan error, 1)
	go func() { passed <- f.RunPass(t.Context(), f.Share.ID) }()
	recv(t, entered, "the widened pass's upload")
	// The neighbours are offloaded, so their release succeeds at once.
	if got := f.Offloaded(id); len(got) == 0 {
		t.Fatal("the journal marks no neighbour offloaded mid-pass, so the release releases nothing")
	}
	if err := f.Evict(id); err != nil {
		t.Fatalf("the release of the offloaded neighbours while the pass widened over them uploaded: %v, want it to succeed", err)
	}

	release()
	if err := recv(t, passed, "the widened pass"); err != nil {
		t.Fatalf("the widened pass: %v", err)
	}
	// Re-tiled: the file chunks as one pass over its current bytes does,
	// which a run carving only the dirty bytes would not.
	_, whole := f.File("whole")
	offWrite(t, f, whole, 0, want)
	ageOut(f)
	offPass(t, f)
	if got, w := extentsOf(t, f, id, n), extentsOf(t, f, whole, n); !slices.Equal(got, w) {
		t.Errorf("after the widened pass the chunking is %v, want one pass's over the same bytes %v: the run re-tiled over its neighbours", got, w)
	}
	// The neighbours were released mid-pass, so the journal holds only the
	// overwrite, which the pass marked; evicting it leaves every byte to the
	// new refs' blocks, the neighbours' bytes among them as the pass read them.
	if got, want := f.Offloaded(id), []entity.Extent{{Offset: n / 2, Length: int64(len(over))}}; !slices.Equal(got, want) {
		t.Fatalf("after the widened pass the journal marks %v, want the overwrite %v: the neighbours were released mid-pass", got, want)
	}
	if err := f.Evict(id); err != nil {
		t.Fatalf("Evict the overwrite after the widened pass: %v", err)
	}
	if got := offRead(t, f, id, 0, n); !bytes.Equal(got, want) {
		t.Error("the re-tiled refs read other than the file's bytes")
	}
}

// A file offloaded across passes cut by the offer's limit: no pass reports a
// byte past the limits offered so far, each next pass starts at a content
// boundary, so the file chunks as one pass over it does, and once its held
// tail reaches the maximum age the tail is cut and offloaded.
func TestRFC8A_StretchEnds(t *testing.T) {
	// The limit is past the carver's Max, so a cut pass carves at least one
	// chunk.
	const n, limit = 4 * mebi, carverMax + carverMax/2
	want := pattern(n, 10)
	f := offloadFixture(t)

	// One pass over a whole file of the same bytes, its end real by age.
	_, whole := f.File("whole")
	offWrite(t, f, whole, 0, want)
	ageOut(f)
	offPass(t, f)
	if got := f.Offloaded(whole); !slices.Equal(got, []entity.Extent{{Length: n}}) {
		t.Fatalf("one pass over the whole file marks %v, want all %d bytes", got, n)
	}

	_, id := f.File("a")
	offWrite(t, f, id, 0, want)
	for i := int64(1); i*limit < n; i++ {
		if err := f.RunPassUpTo(t.Context(), f.Share.ID, limit); err != nil {
			t.Fatalf("pass %d cut at %d bytes: %v", i, limit, err)
		}
		carved := carvedOf(t, f, id, 0, n)
		if k := len(carved); k > 0 && carved[k-1].End() > i*limit {
			t.Fatalf("after %d passes of %d bytes refs reach %d: a pass reported bytes past what it was offered", i, limit, carved[k-1].End())
		}
		for _, x := range f.Offloaded(id) {
			if !covered(carved, x) {
				t.Fatalf("after pass %d the journal marks %v, which no committed ref covers", i, x)
			}
		}
	}
	if got := carvedOf(t, f, id, 0, n); len(got) == 0 {
		t.Fatal("the cut passes committed no ref: they offered nothing")
	}

	ageOut(f)
	offPass(t, f)
	if got := f.Offloaded(id); !slices.Equal(got, []entity.Extent{{Length: n}}) {
		t.Errorf("once the held tail reached the maximum age a pass marks %v, want all %d bytes: the tail cut and offloaded", got, n)
	}
	if got, w := extentsOf(t, f, id, n), extentsOf(t, f, whole, n); !slices.Equal(got, w) {
		t.Errorf("the chunking across passes is %v, want one pass's over the whole file %v", got, w)
	}
}

// A pass's upload survives a removal under it, two passes in flight at once,
// one per file: a's removal records before its commit, so the commit drops
// the refs inside it, drops a straddler whole and offers its outside part
// again; b's commit runs first and its refs are masked by the removal that
// follows. For a truncate, a deallocate, a release and a clone onto the file.
func TestRFC8A_TransferSurvivesARemoval(t *testing.T) {
	const n = 4 * mebi
	const cut = n/2 + pageSize // inside a chunk, so a ref straddles it

	removals := []struct {
		name string
		// remove removes from file id, whose name is name.
		remove func(t *testing.T, f *enginetest.Fixture, source, id entity.FileID, name string) error
		// past checks what the removed extent [cut, n) holds once both
		// finish; nil for a release, which leaves the file nothing.
		past func(t *testing.T, f *enginetest.Fixture, src []byte, id entity.FileID)
	}{
		{"truncate", func(t *testing.T, f *enginetest.Fixture, _, id entity.FileID, _ string) error {
			return f.E.Truncate(t.Context(), f.Share.ID, id, cut)
		}, func(t *testing.T, f *enginetest.Fixture, _ []byte, id entity.FileID) {
			if got, err := f.E.Read(t.Context(), f.Share.ID, id, cut, make([]byte, n-cut)); got != 0 || err != nil {
				t.Errorf("a read of the truncated extent = %d, %v; want 0 bytes, past end of file", got, err)
			}
			if err := f.E.Truncate(t.Context(), f.Share.ID, id, n); err != nil {
				t.Fatalf("Truncate up: %v", err)
			}
			refsGone(t, f, id, cut)
			// A ref straddling cut starts below it, so only the read sees it.
			if got := offRead(t, f, id, cut, n-cut); !bytes.Equal(got, make([]byte, n-cut)) {
				t.Errorf("file %v's truncated extent [%d, %d) reads other than zeros after a truncate up", id, cut, n)
			}
		}},
		{"deallocate", func(t *testing.T, f *enginetest.Fixture, _, id entity.FileID, _ string) error {
			return f.E.Deallocate(t.Context(), f.Share.ID, id, cut, n-cut)
		}, func(t *testing.T, f *enginetest.Fixture, _ []byte, id entity.FileID) {
			refsGone(t, f, id, cut)
			if got := offRead(t, f, id, cut, n-cut); !bytes.Equal(got, make([]byte, n-cut)) {
				t.Error("the deallocated extent reads other than zeros")
			}
		}},
		{"release", func(t *testing.T, f *enginetest.Fixture, _, id entity.FileID, name string) error {
			// The store refuses to release a file that keeps a name.
			if _, err := f.FS.Store.Namespace().Unlink(t.Context(), f.FS.Admin, f.FS.Root, []byte(name), nil); err != nil {
				return fmt.Errorf("unlink: %w", err)
			}
			retry, err := f.E.Delete(t.Context(), f.Share.ID, id)
			if err == nil && retry != nil {
				return errors.New("the release is pending on the removal queue, want it finished in the call")
			}
			return err
		}, nil},
		{"clone", func(t *testing.T, f *enginetest.Fixture, source, id entity.FileID, _ string) error {
			return f.E.Clone(t.Context(), f.Share.ID, source, f.Share.ID, id, vfserr.Extent{SrcOff: cut, DstOff: cut, Len: n - cut})
		}, func(t *testing.T, f *enginetest.Fixture, src []byte, id entity.FileID) {
			if got := offRead(t, f, id, cut, n-cut); !bytes.Equal(got, src[cut:]) {
				t.Error("the cloned extent reads other than the source's bytes")
			}
		}},
	}

	for i, rm := range removals {
		t.Run(rm.name, func(t *testing.T) {
			f := offloadFixture(t)
			_, source := f.File("source")
			src := pattern(n, 11)
			offWrite(t, f, source, 0, src)
			ageOut(f)
			offPass(t, f)
			// refsGone reads refs from the store's keys: they must parse.
			if len(refsFrom(t, f, source, 0)) == 0 {
				t.Fatal("no ref of the offloaded source reads from the store's keys, so no check of refs gone checks anything")
			}

			_, a := f.File("a")
			_, b := f.File("b")
			pa, pb := pattern(n, uint64(20+2*i)), pattern(n, uint64(21+2*i))
			offWrite(t, f, a, 0, pa)
			offWrite(t, f, b, 0, pb)
			// Aged once, before any put is held, so no clock move lands on a
			// held upload; a limit cut at a file's end is then real by age.
			ageOut(f)

			// A pass's limit bounds its offer across files, and a pass skips
			// a file a running pass holds (RunPassUpTo's promises): the
			// first pass offers one file whole, the second the other. A pass
			// that offered nothing returns before any upload is released,
			// so each records whether it returned after the release.
			entered, releasePuts := holdPuts(t, f.Remote())
			var released atomic.Bool
			passed := make(chan error, 2)
			late := make(chan bool, 2)
			var held []remote.Name
			for range 2 {
				go func() {
					err := f.RunPassUpTo(t.Context(), f.Share.ID, n)
					late <- released.Load()
					passed <- err
				}()
				held = append(held, recv(t, entered, "a pass's upload"))
			}
			if held[0] == held[1] {
				t.Fatalf("held puts %v, want two blocks", held)
			}

			// a: the removal records before the commit, and never waits for
			// the pass.
			removedA := make(chan error, 1)
			go func() { removedA <- rm.remove(t, f, source, a, "a") }()
			if err := recv(t, removedA, "a's removal under its pass"); err != nil {
				t.Fatalf("%s a under its pass: %v", rm.name, err)
			}
			// b: its commit is in the store, holding its guard, before the
			// removal's journal step can run.
			commitB := newHold(t, "set", "F‖*‖file="+hex.EncodeToString(b[:4])+"‖ref‖*", nil)
			f.FaultStore(commitB)
			released.Store(true)
			releasePuts()
			recv(t, commitB.entered, "b's block commit")
			removed := make(chan error, 1)
			go func() { removed <- rm.remove(t, f, source, b, "b") }()
			f.Heal()
			commitB.open()

			for range 2 {
				if !recv(t, late, "a pass under a removal") {
					t.Error("a pass returned before any upload was released: it offered nothing, so one pass held both files")
				}
				if err := recv(t, passed, "a pass under a removal"); err != nil {
					t.Fatalf("a pass under a removal: %v, want both uploads to complete", err)
				}
			}
			if err := recv(t, removed, "b's removal after its commit"); err != nil {
				t.Fatalf("%s b after its commit: %v", rm.name, err)
			}

			if rm.past == nil {
				for _, id := range []entity.FileID{a, b} {
					// From the store's keys: a released file's lookup answers stale.
					refsGone(t, f, id, 0)
					if got := f.Offloaded(id); len(got) != 0 {
						t.Errorf("the journal marks %v of a released file", got)
					}
				}
				return
			}

			below := carvedOf(t, f, a, 0, cut)
			if len(below) == 0 || below[0].Offset != 0 {
				t.Errorf("a's committed refs below the removal %v, want the pass's refs from 0 applied", below)
			} else if end := below[len(below)-1].End(); end >= cut {
				t.Errorf("a's committed refs reach %d, at or past the removal at %d: want the straddling ref dropped whole", end, cut)
			}
			rm.past(t, f, src, a)
			rm.past(t, f, src, b)
			ageOut(f)
			offPass(t, f)
			if got, want := carvedOf(t, f, a, 0, cut), []entity.Extent{{Length: cut}}; !slices.Equal(got, want) {
				t.Errorf("after the re-offer a's refs cover %v below the removal, want %v: the straddler's outside part offered again", got, want)
			}
			// b's commit landed before its removal, so its refs below the cut
			// are applied and its marks there covered.
			if got, want := carvedOf(t, f, b, 0, cut), []entity.Extent{{Length: cut}}; !slices.Equal(got, want) {
				t.Errorf("b's committed refs cover %v below the removal, want %v: its commit before the removal applied", got, want)
			}
			for _, x := range []struct {
				name string
				id   entity.FileID
				p    []byte
			}{{"a", a, pa}, {"b", b, pb}} {
				marked := f.Offloaded(x.id)
				if len(marked) == 0 || marked[0].Offset != 0 || marked[0].End() < cut {
					t.Fatalf("%s's journal marks %v, want [0, %d) offloaded", x.name, marked, cut)
				}
				for _, m := range marked {
					if m.Offset < cut && !covered(carvedOf(t, f, x.id, 0, cut), entity.Extent{Offset: m.Offset, Length: min(m.End(), cut) - m.Offset}) {
						t.Errorf("%s's journal marks %v below the removal, which no committed ref covers", x.name, m)
					}
				}
				// Evicted, so the read below reaches the remote store.
				if err := f.Evict(x.id); err != nil {
					t.Fatalf("Evict %s: %v", x.name, err)
				}
				if got := offRead(t, f, x.id, 0, cut); !bytes.Equal(got, x.p[:cut]) {
					t.Errorf("%s's extent [0, %d) below the removal reads other than its bytes after an evict", x.name, cut)
				}
			}
		})
	}
}

// An overwrite inside an offloaded extent answers Commit only once an
// existence commit wrote its overwrite record; with the journal's record of
// it then dropped as corrupt, the range reads Lost, never the offloaded bytes.
func TestRFC8A_OverwriteOfAnOffloadedExtentWaitsForExistence(t *testing.T) {
	f := offloadFixture(t)
	h, id := f.File("a")
	const n, at = 4 * mebi, mebi
	offWrite(t, f, id, 0, pattern(n, 30))
	ageOut(f)
	offPass(t, f)
	if got, want := f.Offloaded(id), []entity.Extent{{Length: n}}; !slices.Equal(got, want) {
		t.Fatalf("the journal marks %v, want %v offloaded", got, want)
	}

	applied := f.Committed(h).Applied
	over := pattern(64<<10, 31)
	offWrite(t, f, id, at, over)
	if _, _, err := f.E.Commit(t.Context(), f.Share.ID, id, at, int64(len(over))); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := f.Committed(h).Applied; got.Compare(applied) <= 0 {
		t.Errorf("Commit answered with applied still %v: the overwrite's existence had not committed", got)
	}
	spans := spansOf(t, f, id, at, int64(len(over)))
	if len(spans) == 0 {
		t.Error("the overwritten extent yields no span, so no overwrite record is checked")
	}
	for _, s := range spans {
		if s.Class != entity.Uncarved || s.Overwrite == (entity.JournalVersion{}) {
			t.Errorf("the overwritten span %+v is %v with no overwrite record; want the existence commit to record the overwrite", s.Extent, s.Class)
		}
	}

	dropAsCorrupt(t, f, over)
	f.Crash()
	if _, err := f.E.Read(t.Context(), f.Share.ID, id, at, make([]byte, len(over))); !errors.Is(err, vfserr.ErrLost) {
		t.Errorf("a read of the overwrite whose record was dropped = %v, want ErrLost, never the offloaded bytes", err)
	}
}

// A crash of the metadata store's host right after an offload commit was
// reported and marked: after the restart, every extent the journal marks is
// covered by a committed ref.
func TestRFC8A_DurableCommits(t *testing.T) {
	f := offloadFixture(t)
	_, id := f.File("a")
	const n = 4 * mebi
	offWrite(t, f, id, 0, pattern(n, 40))
	ageOut(f)
	offPass(t, f)
	// The file's next sync makes the report's record durable.
	if _, _, err := f.E.Commit(t.Context(), f.Share.ID, id, 0, n); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	f.CrashStore()
	want := pattern(n, 40)
	marked := f.Offloaded(id)
	if len(marked) == 0 {
		t.Fatal("the journal marks nothing after the crash, so no mark is checked")
	}
	for _, x := range marked {
		if !covered(carvedOf(t, f, id, x.Offset, x.Length), x) {
			t.Errorf("after the crash the journal marks %v, which no committed ref covers", x)
		}
	}
	// A covering ref proves no block: the read after the evict does.
	evictMarked(t, f, id, n)
	if got := offRead(t, f, id, 0, n); !bytes.Equal(got, want) {
		t.Errorf("after the crash and an evict file %v reads other than its %d bytes", id, n)
	}
}

// A crash after a put and before its commit: the object is stored unrecorded
// with its intent; on a single node the restart abandons the intent and
// retires the name, offers the extents again under a new name, and reads are
// correct. A crash after a commit and before
// its report: the re-offer carries every chunk, its commit writes no ref, its
// block is born dead, and the extents become evictable.
func TestRFC8A_RestartReoffer(t *testing.T) {
	f := offloadFixture(t)
	r := f.Remote()
	const n = 4 * mebi

	_, a := f.File("a")
	pa := pattern(n, 50)
	offWrite(t, f, a, 0, pa)
	ageOut(f)
	// Only the dead pass's commit writes a's refs; the restart's own cleanup
	// writes block keys, so a hold on those would hold it too.
	commit := newHold(t, "set", "F‖*‖file="+hex.EncodeToString(a[:4])+"‖ref‖*", errors.New("the process died"))
	f.FaultStore(commit)
	deadPass := make(chan error, 1)
	go func() { deadPass <- f.RunPass(t.Context(), f.Share.ID) }() // the dead process's pass
	recv(t, commit.entered, "a's block commit")
	objs := stored(t, r)
	if len(objs) != 1 {
		t.Fatalf("the store holds %v before the commit, want one object", objs)
	}
	first := objs[0]
	if intent, block := f.BlockRecords(entity.BlockName(first)); !intent || block {
		t.Errorf("before the crash object %v has an intent %v and a block record %v, want its intent and no record", first, intent, block)
	}
	// The dead process's commit fails, so it never lands, and the stop does
	// not wait on a hold; its retries fail at once until Heal, which is
	// harmless, as the crash follows.
	commit.open()
	f.Crash()
	f.Heal()
	recv(t, deadPass, "the dead process's pass") // its error is the crash's, of no matter

	offPass(t, f)
	// On a single node the start abandons the intent and retires the name
	// before its first offload (RFC 6 §7.6).
	if intent, block := f.BlockRecords(entity.BlockName(first)); intent || !block || !retired(t, f, first) {
		t.Errorf("after the restart object %v has an intent %v and a block record %v, retired %v; want its intent abandoned and its record retired", first, intent, block, retired(t, f, first))
	}
	objs = stored(t, r)
	if len(objs) != 2 || !slices.Contains(objs, first) {
		t.Errorf("after the restart's re-offer the store holds %v, want %v kept and one new name", objs, first)
	}
	evictMarked(t, f, a, n)
	if got := offRead(t, f, a, 0, n); !bytes.Equal(got, pa) {
		t.Error("the file reads other than its bytes after the re-offer")
	}

	_, b := f.File("b")
	pb := pattern(n, 51)
	offWrite(t, f, b, 0, pb)
	ageOut(f)
	offPass(t, f)
	before, names := extentsOf(t, f, b, n), stored(t, r)
	f.Crash() // the report's record was never synced, so the crash loses it
	if got := f.Offloaded(b); len(got) != 0 {
		t.Fatalf("the journal marks %v after the crash; the leg needs the report lost", got)
	}

	offPass(t, f)
	fresh := slices.DeleteFunc(stored(t, r), func(n remote.Name) bool { return slices.Contains(names, n) })
	if len(fresh) != 1 {
		t.Fatalf("the re-offer stored %v, want one block carrying every chunk", fresh)
	}
	if got := extentsOf(t, f, b, n); !slices.Equal(got, before) {
		t.Errorf("refs after the re-offer %v, want %v: its commit finds every ref committed and writes none", got, before)
	}
	if !retired(t, f, fresh[0]) {
		t.Errorf("the re-offer's block %v is not a sweep candidate; want it born dead", fresh[0])
	}
	if got, want := f.Offloaded(b), []entity.Extent{{Length: n}}; !slices.Equal(got, want) {
		t.Errorf("after the re-offer the journal marks %v, want %v evictable", got, want)
	}
	if err := f.Evict(b); err != nil {
		t.Errorf("Evict b after the re-offer: %v, want its extents evictable", err)
	}
	// Born dead, so b's reads must not need it: a ref names its chunk, not
	// its block, so only a read with the block gone tells which block it uses.
	if errs := r.Delete(t.Context(), []remote.Name{fresh[0]}); errors.Join(errs...) != nil {
		t.Fatalf("delete the re-offer's block %v: %v", fresh[0], errors.Join(errs...))
	}
	if got := offRead(t, f, b, 0, n); !bytes.Equal(got, pb) {
		t.Error("the file reads other than its bytes after the re-offer")
	}
}

// offloadFixture is a fixture composing the carver, the chain and the syncer,
// with opts after them.
func offloadFixture(t *testing.T, opts ...enginetest.Option) *enginetest.Fixture {
	t.Helper()
	return enginetest.New(t, append([]enginetest.Option{enginetest.WithCarver(), enginetest.WithChain(), enginetest.WithSyncer()}, opts...)...)
}

// ageOut advances the clock by the offload maximum age, past which a held
// tail's end is real.
func ageOut(f *enginetest.Fixture) { f.Clock.Advance(enginetest.ShareSettings.MaxAge) }

// recv waits for one value from ch, failing the row, naming what it waited
// for, once the backstop passes.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(backstop):
		t.Fatalf("%s: never happened within %v", what, backstop)
		panic("unreachable")
	}
}

// announce sends v on ch unless it is full: a rule's When runs under the
// wrapper's lock, and a held store call must not wait on a reader, so
// neither may block.
func announce[T any](ch chan T, v T) {
	select {
	case ch <- v:
	default:
	}
}

// awaitRetry waits for the retry of a put whose reply was lost, advancing the
// fixture's clock by the offload retry's minimum backoff whenever a timer is
// pending, so the syncer's backoff, measured on that clock and at most the
// retry's maximum, ends. Other pending timers, the removal queue's, group
// commit's and the age tick's, move with it, which these rows do not mind.
func awaitRetry(t *testing.T, f *enginetest.Fixture, retried <-chan remote.Name) remote.Name {
	t.Helper()
	for deadline := time.Now().Add(backstop); time.Now().Before(deadline); {
		select {
		case name := <-retried:
			return name
		case <-time.After(10 * time.Millisecond):
			if f.Clock.Pending() > 0 {
				f.Clock.Advance(enginetest.Settings.OffloadRetryMin)
			}
		}
	}
	t.Fatalf("the retry of the put whose reply was lost: never happened within %v", backstop)
	return remote.Name{}
}

// holdPuts holds every put of the remote store at its end, announcing each
// name on entered, until release is called, which also removes the rule. The
// test's cleanup releases it, so a row that fails first leaves no put held.
func holdPuts(t *testing.T, r *memory.Wrapper) (entered <-chan remote.Name, release func()) {
	return holdCalls(t, r, "put", memory.End)
}

// holdCalls is holdPuts for every call of op, held at body byte at.
func holdCalls(t *testing.T, r *memory.Wrapper, op string, at int64) (entered <-chan remote.Name, release func()) {
	ch, open := make(chan remote.Name, 16), make(chan struct{})
	remove := r.Inject(memory.Rule{Op: op, When: func(m memory.Match) bool {
		announce(ch, m.Name)
		return true
	}}, memory.Hold(at, open))
	release = sync.OnceFunc(func() {
		close(open)
		remove()
	})
	t.Cleanup(release)
	return ch, release
}

// hold is a fault for the metadata store that holds every call of op on a key
// matching key until open is called, announcing each on entered, and then
// fails it with err; every other call passes.
type hold struct {
	op, key string
	err     error
	entered chan string
	release chan struct{}
	open    func()
}

// newHold is a hold the test's cleanup opens, so a row that fails first
// leaves no store call held.
func newHold(t *testing.T, op, key string, err error) *hold {
	h := &hold{op: op, key: key, err: err, entered: make(chan string, 16), release: make(chan struct{})}
	h.open = sync.OnceFunc(func() { close(h.release) })
	t.Cleanup(h.open)
	return h
}

func (h *hold) At(op string, key []byte) (time.Duration, int, error) {
	if op != h.op || !sim.Match(h.key, string(key)) {
		return 0, 0, nil
	}
	announce(h.entered, string(key))
	<-h.release
	return 0, 0, h.err
}

// refPrefix is the key prefix of every ref of file id in share: F‖share‖file‖ref.
func refPrefix(share entity.ShareID, id entity.FileID) []byte {
	return append(keys.ID(keys.ID([]byte{keys.KindF}, share[:]), id[:]), keys.FRef)
}

// refOffset is the file offset of the ref key when it is a ref of file id in
// share: F‖share‖file‖ref‖offset, decoded from the key's bytes.
func refOffset(share entity.ShareID, id entity.FileID, key []byte) (int64, bool) {
	rest, ok := bytes.CutPrefix(key, refPrefix(share, id))
	if !ok {
		return 0, false
	}
	v, tail, err := keys.ReadUint64(rest)
	return int64(v), err == nil && len(tail) == 0
}

// stored is every object the remote store holds, in name order.
func stored(t *testing.T, r *memory.Wrapper) []remote.Name {
	t.Helper()
	var out []remote.Name
	for after := remote.Cursor(""); ; {
		page, next, done, err := r.List(t.Context(), after, listPage)
		if err != nil {
			t.Fatalf("list the remote store: %v", err)
		}
		for _, info := range page {
			out = append(out, info.Name)
		}
		if done {
			return out
		}
		if next == after {
			t.Fatalf("list the remote store: the cursor did not advance past %q", after)
		}
		after = next
	}
}

// object is the stored bytes of the remote store's object name.
func object(t *testing.T, r *memory.Wrapper, name remote.Name) []byte {
	t.Helper()
	body, _, err := r.Get(t.Context(), name, remote.Range{})
	if err != nil {
		t.Fatalf("get %v: %v", name, err)
	}
	defer body.Close()
	p, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("read %v: %v", name, err)
	}
	return p
}

// pattern is n bytes drawn from seed, so no two runs chunk alike by accident.
func pattern(n int64, seed uint64) []byte {
	p := make([]byte, n)
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	_, _ = rand.NewChaCha8(key).Read(p) // never fails
	return p
}

// offWrite, offRead and dropAsCorrupt are write, read and corrupt of the
// engine_conformance rows: this file builds under its own tag, which sees
// none of theirs.
func offWrite(t *testing.T, f *enginetest.Fixture, id entity.FileID, off int64, p []byte) {
	t.Helper()
	if _, err := f.E.Write(t.Context(), f.Share.ID, id, off, p, engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatalf("write %d bytes at %d: %v", len(p), off, err)
	}
}

func offRead(t *testing.T, f *enginetest.Fixture, id entity.FileID, off, n int64) []byte {
	t.Helper()
	p := make([]byte, n)
	if got, err := f.E.Read(t.Context(), f.Share.ID, id, off, p); err != nil || got != len(p) {
		t.Fatalf("read %d bytes at %d: %d, %v", n, off, got, err)
	}
	return p
}

// offPass runs one pass over the fixture's share, failing the row on its error.
func offPass(t *testing.T, f *enginetest.Fixture) {
	t.Helper()
	if err := f.RunPass(t.Context(), f.Share.ID); err != nil {
		t.Fatalf("offload pass: %v", err)
	}
}

// spansOf is the store's covering lookup of [off, off+n) of file id.
func spansOf(t *testing.T, f *enginetest.Fixture, id entity.FileID, off, n int64) []entity.Span {
	t.Helper()
	var out []entity.Span
	for s, err := range f.FS.Store.Content().Covering(t.Context(), f.Share.ID, id, off, n) {
		if err != nil {
			t.Fatalf("covering lookup of [%d, %d): %v", off, off+n, err)
		}
		out = append(out, s)
	}
	return out
}

// carvedOf is the extents of [off, off+n) a committed ref covers, adjacent
// ones joined.
func carvedOf(t *testing.T, f *enginetest.Fixture, id entity.FileID, off, n int64) []entity.Extent {
	t.Helper()
	var out []entity.Extent
	for _, s := range spansOf(t, f, id, off, n) {
		if s.Class != entity.Carved {
			continue
		}
		if k := len(out) - 1; k >= 0 && out[k].End() == s.Offset {
			out[k].Length += s.Length
			continue
		}
		out = append(out, s.Extent)
	}
	return out
}

// chunk is one carved span and the chunk its ref names, compared only within
// one fixture, since a chunk's hash is keyed per namespace.
type chunk struct {
	entity.Extent
	Chunk entity.ChunkHash
}

// chunksOf is the chunks of the first n bytes of file id, as its refs record them.
func chunksOf(t *testing.T, f *enginetest.Fixture, id entity.FileID, n int64) []chunk {
	t.Helper()
	var out []chunk
	for _, s := range spansOf(t, f, id, 0, n) {
		if s.Class == entity.Carved {
			out = append(out, chunk{s.Extent, s.Ref.Chunk})
		}
	}
	return out
}

// extentsOf is the chunking of the first n bytes of file id: each carved
// span's extent, unjoined.
func extentsOf(t *testing.T, f *enginetest.Fixture, id entity.FileID, n int64) []entity.Extent {
	t.Helper()
	var out []entity.Extent
	for _, c := range chunksOf(t, f, id, n) {
		out = append(out, c.Extent)
	}
	return out
}

// covered reports whether one of xs covers x whole.
func covered(xs []entity.Extent, x entity.Extent) bool {
	for _, c := range xs {
		if c.Offset <= x.Offset && x.End() <= c.End() {
			return true
		}
	}
	return false
}

// dropAsCorrupt flips a byte of p in the durable image of the journal file
// holding it, so the next open drops that record as corrupt.
func dropAsCorrupt(t *testing.T, f *enginetest.Fixture, p []byte) {
	t.Helper()
	names, err := f.Seam.List()
	if err != nil {
		t.Fatalf("list the journal's files: %v", err)
	}
	var errs []error
	for _, name := range names {
		image, err := f.Seam.Durable(name)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
			continue
		}
		at := bytes.Index(image, p)
		if at < 0 {
			continue
		}
		file, err := f.Seam.Open(name)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		if _, err := file.WriteAt([]byte{^image[at]}, int64(at)); err != nil {
			t.Fatalf("corrupt %s: %v", name, err)
		}
		if err := file.Sync(); err != nil {
			t.Fatalf("sync %s: %v", name, err)
		}
		if err := file.Close(); err != nil {
			t.Fatalf("close %s: %v", name, err)
		}
		return
	}
	t.Fatalf("no durable journal file holds the bytes to corrupt; unread files: %v", errors.Join(errs...))
}

// refsFrom is the offsets of file id's ref records that start at or past off,
// read from the store's keys, so no hole and no released file's stale lookup
// hides them.
func refsFrom(t *testing.T, f *enginetest.Fixture, id entity.FileID, off int64) []int64 {
	t.Helper()
	var out []int64
	for _, k := range f.KeysOf(id) {
		key, err := hex.DecodeString(k)
		if err != nil {
			t.Fatalf("decode key %s: %v", k, err)
		}
		if at, ok := refOffset(f.Share.ID, id, key); ok && at >= off {
			out = append(out, at)
		}
	}
	return out
}

// refsGone waits until no ref record of file id starts at or past off: a
// removal masks the refs at once and its second phase drops their keys on the
// removal queue after the call returns, advancing the clock so an item retried
// after the queue's backoff runs. Polling the store's keys is waiting on
// that condition; the row fails naming the refs left once the backstop
// passes.
func refsGone(t *testing.T, f *enginetest.Fixture, id entity.FileID, off int64) {
	t.Helper()
	for deadline := time.Now().Add(backstop); ; time.Sleep(50 * time.Millisecond) {
		got := refsFrom(t, f, id, off)
		if len(got) == 0 {
			return
		}
		// A phase-2 item that did not finish waits out the queue's backoff on
		// the fixture's clock.
		f.Clock.Advance(removalBackoff)
		if time.Now().After(deadline) {
			t.Fatalf("refs of file %v at %v, at or past %d, remain %v after the removal", id, got, off, backstop)
		}
	}
}

// retired reports whether the store holds name's block record retired: the
// retired blocks due by a year from now hold every retired record, whatever
// its trash time. The store stamps a record's trash time from real time, not
// the fixture's clock, so the horizon is real time too.
func retired(t *testing.T, f *enginetest.Fixture, name remote.Name) bool {
	t.Helper()
	for due, err := range f.FS.Store.Blocks(f.Share.Namespace).Due(t.Context(), time.Now().Add(365*24*time.Hour)) {
		if err != nil {
			t.Fatalf("read the retired blocks: %v", err)
		}
		if due == entity.BlockName(name) {
			return true
		}
	}
	return false
}

// isSubset reports whether every name of want is in got.
func isSubset(want, got []remote.Name) bool {
	for _, n := range want {
		if !slices.Contains(got, n) {
			return false
		}
	}
	return true
}

// evictMarked evicts file id once the journal marks its first n bytes
// offloaded, so a read after it reaches the remote store, not the journal.
func evictMarked(t *testing.T, f *enginetest.Fixture, id entity.FileID, n int64) {
	t.Helper()
	if got, want := f.Offloaded(id), []entity.Extent{{Length: n}}; !slices.Equal(got, want) {
		t.Fatalf("before the evict the journal marks %v, want %v", got, want)
	}
	if err := f.Evict(id); err != nil {
		t.Fatalf("Evict: %v", err)
	}
}
