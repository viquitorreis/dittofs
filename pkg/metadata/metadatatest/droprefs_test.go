package metadatatest_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/codec"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
)

const chunkLen = 1 << 20

// dropFix is a share whose files' chunks a test commits and drops. The
// store's Check runs when the test ends, so a count DropRefs leaves wrong
// fails every test here.
type dropFix struct {
	*metadatatest.FS
	t      *testing.T
	db     kv.KV
	ns     entity.NamespaceID
	blocks byte   // the blocks offloaded, which name the next one
	at     uint64 // the journal version counter the refs offloaded carry
}

func newDropFix(t *testing.T) *dropFix {
	f := &dropFix{t: t, at: 10}
	f.FS = metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		f.db = memory(tb)

		return f.db
	})
	sh, _, err := f.Store.ControlPlane().Share(t.Context(), f.Share.ID)
	f.must(err)
	f.ns = sh.Namespaces[len(sh.Namespaces)-1].Namespace

	return f
}

func (f *dropFix) must(err error) {
	f.t.Helper()

	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *dropFix) drop(file entity.FileID) error {
	return metadatatest.DropRefs(f.t.Context(), f.db, f.Store, f.Share.ID, f.ns, file)
}

// dropRaced drops file's refs with race run before their keys are deleted.
func (f *dropFix) dropRaced(file entity.FileID, race func() error) error {
	raced := racedKV{
		KV:   f.db,
		race: race,
	}

	return metadatatest.DropRefs(f.t.Context(), raced, f.Store, f.Share.ID, f.ns, file)
}

// written is a file whose first size bytes a write at version 10 committed.
func (f *dropFix) written(name string, size int64) entity.FileID {
	f.t.Helper()
	_, file := f.Create(f.t, f.Admin, f.Root, name, metadata.Regular(0o644))
	failed, err := f.Store.Existence().Commit(f.t.Context(), []metadata.PendingExistence{{
		Share: f.Share.ID,
		File:  file.ID,
		Ops: []metadata.PendingOp{{
			Kind:    metadata.OpWrite,
			Version: entity.VersionOf(10),
			Extent:  entity.ExtentOf(0, size),
		}},
	}}, nil)
	f.must(err)
	f.must(failed[file.ID])

	return file.ID
}

// chunkOf is one chunk of a file, at off, and the last byte of its hash. The
// others are zero, so a hash read in part passes for a zero ref's.
type chunkOf struct {
	file entity.FileID
	off  int64
	hash byte
}

// offload commits chunks in one new block, and fails unless each file's are
// all applied.
func (f *dropFix) offload(chunks ...chunkOf) entity.BlockName {
	f.t.Helper()
	f.blocks++
	block := entity.BlockName{0: 0xB1, 31: f.blocks}
	content := f.Store.Content()
	f.must(content.Intend(f.t.Context(), f.ns, block, metadata.Intent{
		Domain: metadata.DomainShard,
	}))

	c := metadata.BlockCommit{
		Namespace: f.ns,
		Name:      block,
		Size:      int64(len(chunks)) * chunkLen,
	}
	want := map[entity.FileID]int64{}

	for i, x := range chunks {
		hash := entity.ChunkHash{31: x.hash}

		c.Chunks = append(c.Chunks, metadata.ChunkAt{
			Hash:     hash,
			Position: int64(i) * chunkLen,
			Length:   chunkLen,
		})
		if n := len(c.Files); n == 0 || c.Files[n-1].File != x.file {
			c.Files = append(c.Files, metadata.FileCommit{
				Share: f.Share.ID,
				File:  x.file,
			})
		}

		last := &c.Files[len(c.Files)-1]
		last.Refs = append(last.Refs, entity.ChunkRef{
			Offset: x.off,
			Length: chunkLen,
			Chunk:  hash,
			Oldest: entity.VersionOf(f.at),
			Newest: entity.VersionOf(f.at),
		})
		want[x.file] += chunkLen
	}

	done, err := content.Commit(f.t.Context(), c)
	f.must(err)

	for file, n := range want {
		var got int64
		for _, x := range done[file] {
			got += x.Length
		}

		if got != n {
			f.t.Fatalf("block %x applied %v of file %v, want %d bytes", block[31], done, file, n)
		}
	}

	return block
}

func (f *dropFix) refs(file entity.FileID) []entity.ChunkRef {
	f.t.Helper()

	var out []entity.ChunkRef

	for c, err := range f.Store.Inspect().Refs(f.t.Context(), f.Share.ID, file, 0) {
		f.must(err)

		out = append(out, c)
	}

	return out
}

func (f *dropFix) spans(file entity.FileID) []entity.Span {
	f.t.Helper()

	var out []entity.Span

	for s, err := range f.Store.Content().Covering(
		f.t.Context(), f.Share.ID, file, 0, 2*chunkLen,
	) {
		f.must(err)

		out = append(out, s)
	}

	return out
}

// Dropping one file's refs leaves the other file of its block as it was, and
// the same chunks can be offloaded again.
func TestDropRefsLeavesTheOtherFile(t *testing.T) {
	f := newDropFix(t)
	a, b := f.written("a", 2*chunkLen), f.written("b", chunkLen)
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2}, chunkOf{b, 0, 3})
	refs, spans := f.refs(b), f.spans(b)

	f.must(f.drop(a))

	if got := f.refs(a); len(got) != 0 {
		t.Errorf("a keeps %d refs after the drop: %+v", len(got), got)
	}

	if got := f.refs(b); len(refs) != 1 || !slices.Equal(got, refs) {
		t.Errorf("b's refs are %+v after the drop of a's, want %+v", got, refs)
	}

	if got := f.spans(b); !reflect.DeepEqual(got, spans) {
		t.Errorf("b is covered by %+v after the drop of a's refs, want %+v", got, spans)
	}

	f.must(f.Store.Check(t.Context()))
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2})

	if got := f.refs(a); len(got) != 2 {
		t.Errorf("a has %d refs after its second offload, want 2", len(got))
	}
}

// A chunk only the dropped file held is found in the block that carries it
// next, not in the one it was dropped from.
func TestDropRefsAloneInItsBlock(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", chunkLen)
	first := f.offload(chunkOf{a, 0, 1})

	f.must(f.drop(a))
	f.must(f.Store.Check(t.Context()))

	second := f.offload(chunkOf{a, 0, 1})

	spans := f.spans(a)
	if len(spans) == 0 || spans[0].Loc.Block != second {
		t.Errorf("the chunk is located by %+v, want block %x, not %x", spans, second, first)
	}
}

// refKey is the key of a live ref of file at off, and with died set the one
// of its history.
func (f *dropFix) refKey(file entity.FileID, off int64, died entity.SnapshotCut) []byte {
	k := keys.ID(keys.ID([]byte{keys.KindF}, f.Share.ID[:]), file[:])
	if died == 0 {
		return keys.Uint64(append(k, keys.FRef), uint64(off))
	}

	return keys.Uint64(keys.Uint64(append(k, keys.FHis, keys.FRef), uint64(off)), uint64(died))
}

// A snapshot's ref makes the drop fail before it changes anything: the live
// refs, those before it in the file included, stay as they were.
func TestDropRefsRefusesHistory(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", 2*chunkLen)
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2})
	history := f.refKey(a, chunkLen, 4)
	f.must(f.db.Update(t.Context(), func(tx kv.Txn) error {
		b, err := tx.Get(f.refKey(a, chunkLen, 0))
		if err != nil {
			return err
		}

		return tx.Set(history, b)
	}))
	before := f.refs(a)

	if err := f.drop(a); err == nil || !strings.Contains(err.Error(), "is history") {
		t.Errorf("drop of a file with a history ref: %v, want it refused by name", err)
	}

	if got := f.refs(a); len(before) != 3 || !slices.Equal(got, before) {
		t.Errorf("refs after the refused drop %+v, want %+v", got, before)
	}

	// The planted key is no snapshot's, so it goes before the store's Check.
	f.must(f.db.Update(t.Context(), func(tx kv.Txn) error {
		return tx.Delete(history)
	}))
}

// A ref a truncate still pending hides is not replaced by the store, so the
// drop fails and deletes no key: a key deleted would leave its chunk counted
// with no ref.
func TestDropRefsRefusesAHiddenRef(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", chunkLen)
	f.offload(chunkOf{a, 0, 1})
	f.must(f.Store.Existence().Remove(t.Context(), f.Share.ID, a, 0, metadata.RemoveOp{
		Version: entity.VersionOf(20),
		Kind:    entity.RemoveTruncate,
	}, nil, nil))

	if err := f.drop(a); err == nil || !strings.Contains(err.Error(), "not replaced whole") {
		t.Errorf("drop of a hidden ref: %v, want it refused by name", err)
	}

	if got := f.refs(a); len(got) != 1 {
		t.Errorf("%d refs after the refused drop, want the one hidden", len(got))
	}
}

// racedKV runs race before each Update, as a commit in between would, and
// answers the Update with race's error when it has one.
type racedKV struct {
	kv.KV
	race func() error
}

func (r racedKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	if err := r.race(); err != nil {
		return err
	}

	return r.KV.Update(ctx, fn)
}

// A ref that is a zero ref before the drop, as an all-zero chunk's is, goes
// with the others. The zero refs here are those of a drop that failed before
// it deleted a key.
func TestDropRefsDropsZeroRefs(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", 2*chunkLen)
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2})

	stuck := errors.New("the store is stuck")

	err := f.dropRaced(a, func() error {
		return stuck
	})
	if !errors.Is(err, stuck) {
		t.Fatalf("drop with the keys' deletion failing: %v, want %v", err, stuck)
	}

	refs := f.refs(a)
	if len(refs) != 2 || !refs[0].IsZeroRef() || !refs[1].IsZeroRef() {
		t.Fatalf("refs before the second drop %+v, want 2 zero refs", refs)
	}

	f.must(f.drop(a))

	if got := f.refs(a); len(got) != 0 {
		t.Errorf("%d refs left after the drop of zero refs: %+v", len(got), got)
	}
}

// A pending hole in a ref's middle lets the store replace only its two ends.
// The drop deletes the key at the ref's offset alone, so it fails rather than
// leave the second end listed.
func TestDropRefsRefusesAPartlyHiddenRef(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", chunkLen)
	f.offload(chunkOf{a, 0, 1})
	f.must(f.Store.Existence().Remove(t.Context(), f.Share.ID, a, 0, metadata.RemoveOp{
		Version: entity.VersionOf(20),
		Kind:    entity.RemoveDeallocate,
		Extent:  entity.ExtentOf(chunkLen/4, chunkLen/2),
	}, nil, nil))

	if err := f.drop(a); err == nil || !strings.Contains(err.Error(), "not replaced whole") {
		t.Errorf("drop of a partly hidden ref: %v, want it refused by name", err)
	}

	if got := f.refs(a); len(got) != 2 {
		t.Errorf("%d refs after the refused drop, want the two ends", len(got))
	}
}

// A pending hole over a ref's start makes the drop fail with the ref already
// replaced: its key is gone, and a zero ref covers what the hole left in sight.
func TestDropRefsRefusesARefHiddenAtItsStart(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", chunkLen)
	f.offload(chunkOf{a, 0, 1})
	f.must(f.Store.Existence().Remove(t.Context(), f.Share.ID, a, 0, metadata.RemoveOp{
		Version: entity.VersionOf(20),
		Kind:    entity.RemoveDeallocate,
		Extent:  entity.ExtentOf(0, chunkLen/4),
	}, nil, nil))

	if err := f.drop(a); err == nil || !strings.Contains(err.Error(), "not replaced whole") {
		t.Errorf("drop of a ref hidden at its start: %v, want it refused by name", err)
	}

	left := entity.ExtentOf(chunkLen/4, chunkLen)
	if got := f.refs(a); len(got) != 1 || !got[0].IsZeroRef() || got[0].Extent() != left {
		t.Errorf("refs after the refused drop %+v, want one zero ref over %v", got, left)
	}
}

// A pending truncate one version newer than a ref hides no zero ref, which
// takes that version, so the ref is dropped with the others.
func TestDropRefsDropsARefHiddenOneVersionNewer(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", chunkLen)
	f.offload(chunkOf{a, 0, 1})
	f.must(f.Store.Existence().Remove(t.Context(), f.Share.ID, a, 0, metadata.RemoveOp{
		Version: entity.VersionOf(11),
		Kind:    entity.RemoveTruncate,
	}, nil, nil))

	f.must(f.drop(a))

	if got := f.refs(a); len(got) != 0 {
		t.Errorf("%d refs left after the drop: %+v", len(got), got)
	}
}

// A ref that does not decode makes the drop fail before it changes anything:
// listed up to it, the refs after it would be left in silence.
func TestDropRefsRefusesADamagedRef(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", 2*chunkLen)
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2})
	before := f.refs(a)

	key := f.refKey(a, chunkLen, 0)

	var whole []byte

	f.must(f.db.Update(t.Context(), func(tx kv.Txn) error {
		b, err := tx.Get(key)
		if err != nil {
			return err
		}

		whole = slices.Clone(b)

		return tx.Set(key, whole[:len(whole)-1])
	}))

	if err := f.drop(a); !errors.Is(err, codec.ErrTruncated) {
		t.Errorf("drop of a file with a damaged ref: %v, want %v", err, codec.ErrTruncated)
	}

	f.must(f.db.Update(t.Context(), func(tx kv.Txn) error {
		return tx.Set(key, whole)
	}))

	if got := f.refs(a); !slices.Equal(got, before) {
		t.Errorf("refs after the refused drop %+v, want %+v", got, before)
	}
}

// A ref's value cut short between the zero refs and the deletion of their
// keys makes the drop fail, and no key is deleted: read past its end, its
// chunk's hash would pass for a zero ref's.
func TestDropRefsRefusesATruncatedRef(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", 2*chunkLen)
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2})

	key := f.refKey(a, chunkLen, 0)

	var whole, left []byte

	err := f.dropRaced(a, func() error {
		return f.db.Update(t.Context(), func(tx kv.Txn) error {
			b, err := tx.Get(key)
			if err != nil {
				return err
			}

			whole = slices.Clone(b)

			return tx.Set(key, whole[:len(entity.ChunkHash{})]) // one byte short of the hash
		})
	})
	if err == nil || !strings.Contains(err.Error(), "is not a zero ref any more") {
		t.Errorf("drop with a value cut short in between: %v, want it refused by name", err)
	}

	f.must(f.db.View(t.Context(), func(r kv.Reader) (err error) {
		left, err = r.Get(key)

		return err
	}))

	if len(left) != len(entity.ChunkHash{}) {
		t.Errorf("the refused ref's value holds %d bytes, want it left as it was", len(left))
	}

	// The value cut short is no store's, so it is whole again for the
	// store's Check.
	f.must(f.db.Update(t.Context(), func(tx kv.Txn) error {
		return tx.Set(key, whole)
	}))
}

// A ref committed between the zero refs and the deletion of their keys makes
// the drop fail, and no key is deleted.
func TestDropRefsRefusesARefCommittedMeanwhile(t *testing.T) {
	f := newDropFix(t)
	a := f.written("a", 2*chunkLen)
	f.offload(chunkOf{a, 0, 1}, chunkOf{a, chunkLen, 2})

	err := f.dropRaced(a, func() error {
		f.at = 12
		f.offload(chunkOf{a, chunkLen, 2})

		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "is not a zero ref any more") {
		t.Errorf("drop with a commit in between: %v, want it refused by name", err)
	}

	if got := f.refs(a); len(got) != 2 {
		t.Errorf("%d refs after the refused drop, want 2", len(got))
	}
}

// lateKV runs race in the first Update, once its writes are made and before
// it commits.
type lateKV struct {
	kv.KV
	race func()
}

func (l lateKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	raced := false

	return l.KV.Update(ctx, func(tx kv.Txn) error {
		if err := fn(tx); err != nil {
			return err
		}

		if !raced {
			raced = true

			l.race()
		}

		return nil
	})
}

// A ref committed after the zero refs, at an offset the file had none at,
// makes the drop fail, and no key is deleted: whether it comes before the
// transaction that deletes the keys or while that one runs.
func TestDropRefsRefusesANewRefMeanwhile(t *testing.T) {
	for _, c := range []struct {
		name string
		wrap func(db kv.KV, race func()) kv.KV
	}{
		{
			name: "before the keys' deletion",
			wrap: func(db kv.KV, race func()) kv.KV {
				return racedKV{
					KV: db,
					race: func() error {
						race()

						return nil
					},
				}
			},
		},
		{
			name: "before the deletion commits",
			wrap: func(db kv.KV, race func()) kv.KV {
				return lateKV{
					KV:   db,
					race: race,
				}
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newDropFix(t)
			a := f.written("a", 2*chunkLen)
			f.offload(chunkOf{a, 0, 1})

			db := c.wrap(f.db, func() {
				f.offload(chunkOf{a, chunkLen, 2})
			})

			err := metadatatest.DropRefs(t.Context(), db, f.Store, f.Share.ID, f.ns, a)
			if err == nil || !strings.Contains(err.Error(), "got a ref during the drop") {
				t.Errorf("drop with a new ref in between: %v, want it refused by name", err)
			}

			if got := f.refs(a); len(got) != 2 {
				t.Errorf("%d refs after the refused drop, want 2", len(got))
			}
		})
	}
}
