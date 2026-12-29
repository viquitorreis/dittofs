package metadata

import (
	"context"
	"errors"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
)

// fc is a file's share of a commit: its refs, in this fixture's share.
func (f *cfix) fc(file entity.FileID, refs ...entity.ChunkRef) FileCommit {
	return FileCommit{Share: f.share, File: file, Refs: refs}
}

// zeroRef is a zero ref over [off, off+length) at version v.
func zeroRef(off, length int64, v uint64) entity.ChunkRef {
	return entity.ChunkRef{Offset: off, Length: length, Oldest: entity.VersionOf(v), Newest: entity.VersionOf(v)}
}

func TestZeroRefCommit(t *testing.T) { localBackends(t, runZeroRefCommit) }

// A zero-ref commit replaces a file's data ref with a zero ref: no intent,
// no block or chunk record of its own, the replaced chunk's count dropped
// and its block retired, the file's fence written.
func runZeroRefCommit(t *testing.T, open func(testing.TB) kv.KV) {
	counts := &kv.Counting{KV: open(t)}
	f := newContentFixOn(t, counts, nil)
	ctx := context.Background()
	file := f.file(mib)
	a := chunk(1)
	k1, _ := f.commit(file, carry(a), ref(0, mib, a, 1, 1))
	counts.TakeUpdates()
	res, err := f.s.Content().Commit(ctx, BlockCommit{Namespace: f.ns, Files: []FileCommit{f.fc(file, zeroRef(0, mib, 2))}})
	if err != nil {
		t.Fatalf("zero-ref commit: %v", err)
	}
	if got := res[file]; len(got) != 1 || got[0] != entity.ExtentOf(0, mib) {
		t.Errorf("zero-ref commit reported %v, want [0, 1 MiB)", got)
	}
	// The fence, the old ref and its reverse key deleted, the zero ref, A's
	// record, K1's record and its GC index key: no intent delete, no block or
	// chunk record of its own.
	if w := counts.TakeUpdates().MostWrites; w != 7 {
		t.Errorf("zero-ref commit wrote %d keys, want 7", w)
	}
	if sp := f.spans(file, 0, mib); len(sp) != 1 || sp[0].Class != entity.Carved || !sp[0].Ref.IsZeroRef() || sp[0].Extent != entity.ExtentOf(0, mib) {
		t.Errorf("Covering after the zero-ref commit = %+v, want one carved zero ref over [0, 1 MiB)", sp)
	}
	if rec, _ := f.chunkRec(a); rec.Refcount != 0 || rec.Block != k1 {
		t.Errorf("A after the zero-ref commit = %+v, want count 0, owned by K1", rec)
	}
	if blk, _ := f.block(k1); blk.State != entity.BlockRetired {
		t.Errorf("K1 after its last ref went = %+v, want retired", blk)
	}
	if _, ok := f.block(entity.BlockName{}); ok {
		t.Error("the zero-ref commit wrote a block record under the zero name")
	}
	f.checkCounts()

	for _, c := range []struct {
		what string
		bc   BlockCommit
	}{
		{"carrying a chunk", BlockCommit{Namespace: f.ns, Chunks: carry(chunk(2)), Files: []FileCommit{f.fc(file, zeroRef(0, mib, 3))}}},
		{"carrying a data ref", BlockCommit{Namespace: f.ns, Files: []FileCommit{f.fc(file, ref(0, mib, a, 3, 3))}}},
		{"naming a file twice", BlockCommit{Namespace: f.ns, Files: []FileCommit{f.fc(file, zeroRef(0, 1, 3)), f.fc(file, zeroRef(1, 1, 3))}}},
		{"carrying encodings", BlockCommit{Namespace: f.ns, Encodings: []entity.Encoding{{Transform: 1}}, Files: []FileCommit{f.fc(file, zeroRef(0, mib, 3))}}},
	} {
		if _, err := f.s.Content().Commit(ctx, c.bc); !errors.Is(err, ErrInconsistent) {
			t.Errorf("zero-ref commit %s: %v, want ErrInconsistent", c.what, err)
		}
	}

	// Abandon through the content view consumes the intent: its commit is
	// refused.
	name := f.name()
	if err := f.s.Content().Intend(ctx, f.ns, name, Intent{Domain: DomainShard}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Content().Abandon(ctx, f.ns, []entity.BlockName{name}); err != nil {
		t.Fatalf("Abandon: %v", err)
	}
	if _, err := f.s.Content().Commit(ctx, BlockCommit{Namespace: f.ns, Name: name, Chunks: carry(chunk(3)),
		Files: []FileCommit{f.fc(file, ref(0, mib, chunk(3), 4, 4))}}); !errors.Is(err, ErrNoIntent) {
		t.Errorf("commit after Abandon: %v, want ErrNoIntent", err)
	}
}

func TestCommitStopsAtK(t *testing.T) { localBackends(t, runCommitStopsAtK) }

// A commit planned within K against refs a later commit split applies only
// the leading files that still fit, names only those, and writes at most K
// keys; a zero-ref commit stops the same way.
func runCommitStopsAtK(t *testing.T, open func(testing.TB) kv.KV) {
	_, fixed, _ := worstCosts()
	ctx := context.Background()
	// at opens a store whose K is k, through a backend reporting a smaller
	// entry limit, and counts its transactions.
	at := func(k int) (*cfix, *kv.Counting) {
		t.Helper()
		db := open(t)
		lim := db.Limits()
		lim.TxnEntries = len(fixed) + k
		counts := &kv.Counting{KV: kvtest.NewLimited(db, lim)}
		f := newContentFixOn(t, counts, nil)
		if got := f.s.Content().Budget().K; got != k {
			t.Fatalf("Budget().K = %d, want %d", got, k)
		}
		return f, counts
	}
	// commit intends a block carrying chunks and commits it with files,
	// returning its result and the most keys its transaction wrote.
	commit := func(f *cfix, counts *kv.Counting, what string, chunks []ChunkAt, files ...FileCommit) (CommitResult, int, error) {
		t.Helper()
		name := f.name()
		if err := f.s.Content().Intend(ctx, f.ns, name, Intent{Domain: DomainShard}); err != nil {
			t.Fatal(err)
		}
		counts.TakeUpdates()
		res, err := f.s.Content().Commit(ctx, BlockCommit{Namespace: f.ns, Name: name, Size: mib, Chunks: chunks, Files: files})
		w := counts.TakeUpdates().MostWrites
		if k := f.s.Content().Budget().K; err == nil && w > k {
			t.Errorf("%s wrote %d keys, want at most K %d", what, w, k)
		}
		return res, w, err
	}
	// pads are files the commit writes only the fence of: each costs one key,
	// charged and written.
	pads := func(f *cfix, n int) []FileCommit {
		var out []FileCommit
		for range n {
			out = append(out, f.fc(f.file(mib)))
		}
		return out
	}
	// holes records pending removals of each extent, newer than every ref
	// written yet, each at a version of its own.
	holes := func(f *cfix, file entity.FileID, from uint64, es ...entity.Extent) {
		t.Helper()
		if err := f.s.kv.Update(ctx, func(tx kv.Txn) error {
			for i, e := range es {
				m := entity.Removal{Version: entity.VersionOf(from + uint64(i)), Extent: e, Kind: entity.RemoveDeallocate}
				if err := putRemoval(tx, f.share, file, m); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	const k = 19 // a block and three files of one new ref each: 4 + 3 × (1 + 4)
	f, counts := at(k)
	b := f.s.Content().Budget()
	if plan := b.Block + 3*(b.File+b.NewRef); plan != k {
		t.Fatalf("the three files' plan charges %d keys, want K %d", plan, k)
	}

	f1, f2, f3 := f.file(mib), f.file(mib), f.file(mib)
	// After the plan, a commit lands a ref under the second file, which the
	// planned ref now splits.
	x := chunk(9)
	f.commit(f2, carry(x), ref(0, mib, x, 1, 1))

	c1, c2, c3 := chunk(1), chunk(2), chunk(3)
	res, _, err := commit(f, counts, "a commit over K", carry(c1, c2, c3),
		f.fc(f1, ref(0, mib, c1, 2, 2)), f.fc(f2, ref(mib/4, mib/4, c2, 2, 2)), f.fc(f3, ref(0, mib, c3, 2, 2)))
	if err != nil {
		t.Fatalf("commit over K: %v", err)
	}
	if len(res) != 1 || len(res[f1]) != 1 || res[f1][0] != entity.ExtentOf(0, mib) {
		t.Errorf("commit over K reported %v, want the first file only", res)
	}
	if r := f.refs(f1); len(r) != 1 || r[0].Chunk != c1 {
		t.Errorf("first file's refs = %+v, want C1's", r)
	}
	if r := f.refs(f2); len(r) != 1 || r[0].Chunk != x {
		t.Errorf("second file's refs = %+v, want X's, untouched", r)
	}
	if r := f.refs(f3); len(r) != 0 {
		t.Errorf("third file's refs = %+v, want none: it follows a file that did not fit", r)
	}
	f.checkCounts()

	// Pending removals newer than a ref leave its cut more pieces than two:
	// three holes in the left side of M's ref make the split keep five, 13
	// keys for the cut, and the file passes K.
	fm, m := f.file(mib), chunk(30)
	f.commit(fm, carry(m), ref(0, mib, m, 1, 1))
	holes(f, fm, 5, entity.ExtentOf(100, 200), entity.ExtentOf(300, 400), entity.ExtentOf(500, 600))
	nc := chunk(31)
	res, _, err = commit(f, counts, "a cut of many pieces", carry(nc), f.fc(fm, ref(mib/2, 1, nc, 8, 8)))
	if err != nil {
		t.Fatalf("commit of a cut of many pieces: %v", err)
	}
	if len(res) != 0 {
		t.Errorf("commit of a cut of many pieces reported %v, want none: the file passes K", res)
	}
	if r := f.refs(fm); len(r) != 1 || r[0].Chunk != m {
		t.Errorf("refs of the file with removals = %+v, want M's, untouched", r)
	}

	// A new ref older than two removals inside it is written as three refs,
	// each charged: 12 keys, which after eight fences pass K.
	fs := f.file(mib)
	holes(f, fs, 5, entity.ExtentOf(100, 200), entity.ExtentOf(300, 400))
	ns := chunk(32)
	res, _, err = commit(f, counts, "a ref split by removals", carry(ns), append(pads(f, 8), f.fc(fs, ref(0, 1000, ns, 4, 4)))...)
	if err != nil {
		t.Fatalf("commit of a ref split by removals: %v", err)
	}
	if len(res) != 0 || len(f.refs(fs)) != 0 {
		t.Errorf("commit of a ref split by removals reported %v, refs %+v, want neither: the file passes K", res, f.refs(fs))
	}

	// A ref of a chunk the block does not carry, whose record names a
	// retired block, resurrects it: a key more than NewRef, which passes K
	// after the adopting file and five fences.
	w, c := chunk(60), chunk(61)
	f.commit(f.file(mib), carry(w, c), ref(0, mib, w, 1, 1)) // C's record names a live block, with no count
	fu, u := f.file(mib), chunk(62)
	ub, _ := f.commit(fu, carry(u), ref(0, mib, u, 1, 1))
	if _, err := f.s.Content().Commit(ctx, BlockCommit{Namespace: f.ns, Files: []FileCommit{f.fc(fu, zeroRef(0, mib, 2))}}); err != nil {
		t.Fatal(err)
	}
	if blk, _ := f.block(ub); blk.State != entity.BlockRetired {
		t.Fatalf("U after its last ref went = %+v, want retired", blk)
	}
	fa, fv := f.file(mib), f.file(mib)
	files := append(append([]FileCommit{f.fc(fa, ref(0, mib, c, 1, 1))}, pads(f, 5)...), f.fc(fv, ref(0, mib, u, 1, 1)))
	res, _, err = commit(f, counts, "a ref resurrecting a block", carry(c), files...)
	if err != nil {
		t.Fatalf("commit of a ref resurrecting a block: %v", err)
	}
	if len(res) != 1 || len(res[fa]) != 1 || res[fa][0] != entity.ExtentOf(0, mib) {
		t.Errorf("commit of a ref resurrecting a block reported %v, want the adopting file only", res)
	}
	if blk, _ := f.block(ub); blk.State != entity.BlockRetired {
		t.Errorf("U after a commit that left its ref out = %+v, want retired", blk)
	}
	f.checkCounts()

	// A block whose own keys pass K is refused before it writes anything.
	var many []entity.ChunkHash
	for i := range k - b.Block + 1 {
		many = append(many, chunk(byte(40+i)))
	}
	if _, w, err := commit(f, counts, "a block over K", carry(many...)); !errors.Is(err, ErrLimits) || w != 0 {
		t.Errorf("commit of a block of %d chunks: %v, %d keys written, want ErrLimits and none", len(many), err, w)
	}

	// Zero refs over three files with a data ref each: one file costs the
	// fence, NewRef and a cut retiring a block, 10 keys, so only the first
	// fits K.
	z := []entity.FileID{f.file(mib), f.file(mib), f.file(mib)}
	var zs []FileCommit
	for i, id := range z {
		h := chunk(byte(20 + i))
		f.commit(id, carry(h), ref(0, mib, h, 1, 1))
		zs = append(zs, f.fc(id, zeroRef(0, mib, 2)))
	}
	counts.TakeUpdates()
	res, err = f.s.Content().Commit(ctx, BlockCommit{Namespace: f.ns, Files: zs})
	if err != nil {
		t.Fatalf("zero-ref commit over K: %v", err)
	}
	if w := counts.TakeUpdates().MostWrites; w > k {
		t.Errorf("zero-ref commit over K wrote %d keys, want at most K %d", w, k)
	}
	if len(res) != 1 || len(res[z[0]]) != 1 || res[z[0]][0] != entity.ExtentOf(0, mib) {
		t.Errorf("zero-ref commit over K reported %v, want the first file's [0, 1 MiB) only", res)
	}
	for _, id := range z[1:] {
		if r := f.refs(id); len(r) != 1 || r[0].IsZeroRef() {
			t.Errorf("refs of file %v after the zero-ref commit = %+v, want its data ref", id, r)
		}
	}
	f.checkCounts()

	// Two refs of one file cut one existing ref E, whose rest two removals
	// split: the second ref meets three pieces the first cut left, each a
	// ref to delete. The commit writes 32 keys and is charged 35, so it
	// stops at K 34 and applies at K 35. The refs come out of offset order,
	// and are charged in the order the commit applies them.
	for _, tc := range []struct {
		k       int
		applied bool
	}{{34, false}, {35, true}} {
		g, gc := at(tc.k)
		fe, ce, ca, cb := g.file(mib), chunk(70), chunk(71), chunk(72)
		g.commit(fe, carry(ce), ref(0, 100, ce, 1, 1))
		holes(g, fe, 2, entity.ExtentOf(40, 45), entity.ExtentOf(60, 65))
		got, _, err := commit(g, gc, "two cuts of one ref", carry(ca, cb), g.fc(fe, ref(30, 60, cb, 5, 5), ref(10, 10, ca, 5, 5)))
		if err != nil {
			t.Fatalf("K %d: commit of two cuts of one ref: %v", tc.k, err)
		}
		if applied := len(got[fe]) > 0; applied != tc.applied {
			t.Errorf("K %d: commit of two cuts of one ref reported %v, want applied %v", tc.k, got, tc.applied)
		}
		g.checkCounts()
	}

	// The second ref's cut keeps nothing, since a removal hides E's rest
	// outside it, and drops E's chunk to zero: E's block retires, its
	// record and GC index key, which the first cut's charge left no room
	// for. Both carried chunks are adopted, so every other charge is
	// spent. The commit writes 29 keys and is charged 31, so it stops at
	// K 30 and applies at K 31.
	for _, tc := range []struct {
		k       int
		applied bool
	}{{30, false}, {31, true}} {
		g, gc := at(tc.k)
		ca, cb := chunk(81), chunk(83)
		g.commit(g.file(mib), carry(chunk(80), ca), ref(0, mib, chunk(80), 1, 1)) // A's record names a live block, with no count
		g.commit(g.file(mib), carry(chunk(82), cb), ref(0, mib, chunk(82), 1, 1)) // and B's another
		fe, ce := g.file(mib), chunk(84)
		ke, _ := g.commit(fe, carry(ce), ref(0, 100, ce, 1, 1))
		holes(g, fe, 2, entity.ExtentOf(40, 45), entity.ExtentOf(0, 10), entity.ExtentOf(60, 65))
		got, _, err := commit(g, gc, "a cut retiring a block", carry(ca, cb), g.fc(fe, ref(0, 10, ca, 5, 5), ref(10, 90, cb, 5, 5)))
		if err != nil {
			t.Fatalf("K %d: commit of a cut retiring a block: %v", tc.k, err)
		}
		if applied := len(got[fe]) > 0; applied != tc.applied {
			t.Errorf("K %d: commit of a cut retiring a block reported %v, want applied %v", tc.k, got, tc.applied)
		}
		if blk, ok := g.block(ke); !ok || (blk.State == entity.BlockRetired) != tc.applied {
			t.Errorf("K %d: E's block after the commit = %+v, want retired %v", tc.k, blk, tc.applied)
		}
		g.checkCounts()
	}

	// The overwrite row takes as many small refs as the backend's own K
	// holds, at most 31: a K this test forces is only ever lower.
	natural, err := keyBudget(open(t).Limits())
	if err != nil {
		t.Fatal(err)
	}
	const small, smallMax = 4 * 1024, 31
	cutKeys := chunkKeys + refKeys + retireKeys // a cut keeping nothing
	count := min(smallMax, (natural-b.Block-b.File-b.NewRef)/cutKeys)
	// Each row's commit is charged exactly k keys: it stops at k-1 and
	// applies at k.
	for _, tc := range []struct {
		what  string
		k     int
		ext   entity.Extent // the extent the commit reports for its file
		setup func(g *cfix) (entity.FileID, []ChunkAt, []FileCommit)
	}{
		// A cut is charged its own keys, not Replaced: count refs of 4 KiB,
		// which a plan made under one newer overwrite would see as one
		// uncarved span (the row records no overwrite, since the cuts are
		// the same without it), are count cuts keeping nothing, each
		// charged its ref, reverse key, chunk record and a retirement of
		// the one block they share. The
		// block 4, the fence 1, the new ref 4 and count cuts of 5 make k. At
		// Badger's K of 214 that is 31 refs and 164 keys, where Replaced, 7 a
		// cut, would charge 226 and leave the file out on every pass; at
		// FoundationDB's 72, 12 refs and 69 keys, against 93.
		{"small refs under one overwrite", b.Block + b.File + b.NewRef + count*cutKeys, entity.ExtentOf(0, int64(count)*small), func(g *cfix) (entity.FileID, []ChunkAt, []FileCommit) {
			fe, n := g.file(mib), chunk(130) // hashes past every other row's
			var hs []entity.ChunkHash
			var refs []entity.ChunkRef
			for i := range count {
				h := chunk(byte(131 + i))
				hs = append(hs, h)
				refs = append(refs, ref(int64(i)*small, small, h, 1, 1))
			}
			g.commit(fe, carry(hs...), refs...)
			return fe, carry(n), []FileCommit{g.fc(fe, ref(0, int64(count)*small, n, 5, 5))}
		}},
		// A ref already committed is not cut: it is charged the one more
		// piece the new ref may split into, 2 keys. The block 4, the fence 1,
		// and two new refs of 4, each with its 2, make 4 + 1 + 2×6 = 17; each
		// carried chunk's record is counted in its ref.
		{"a replayed commit", 17, entity.ExtentOf(0, mib), func(g *cfix) (entity.FileID, []ChunkAt, []FileCommit) {
			fe, a, b := g.file(mib), chunk(94), chunk(95)
			refs := []entity.ChunkRef{ref(0, mib/2, a, 1, 1), ref(mib/2, mib/2, b, 1, 1)}
			g.commit(fe, carry(a, b), refs...)
			return fe, carry(a, b), []FileCommit{g.fc(fe, refs...)}
		}},
		// The first cut of a ref deletes that one ref, whatever removals hide
		// inside it: its ref and reverse key, the chunk record and its block
		// retired, 5 keys, not one delete per visible run. The block 4, four
		// fences, the new ref 4 and the cut make 17.
		{"a cut of a ref with holes", 17, entity.ExtentOf(0, 100), func(g *cfix) (entity.FileID, []ChunkAt, []FileCommit) {
			fe, ce, n := g.file(mib), chunk(96), chunk(97)
			g.commit(fe, carry(ce), ref(0, 100, ce, 1, 1))
			holes(g, fe, 2, entity.ExtentOf(10, 15), entity.ExtentOf(20, 25), entity.ExtentOf(30, 35))
			return fe, carry(n), append(pads(g, 3), g.fc(fe, ref(0, 100, n, 5, 5)))
		}},
		// A released file is charged nothing and takes no refund, so the
		// chunk only it names is charged with the block, which is born dead.
		// The live file's ref resurrects a retired block, its GC index key
		// deleted. The block 4, that chunk's record 1, six fences, and the
		// live file's fence 1, new ref 4 and GC index key 1 make 17: a
		// released file taking the refund would apply at 16.
		{"a released file beside a resurrecting ref", 17, entity.ExtentOf(0, mib), func(g *cfix) (entity.FileID, []ChunkAt, []FileCommit) {
			fu, u := g.file(mib), chunk(98)
			ub, _ := g.commit(fu, carry(u), ref(0, mib, u, 1, 1))
			if _, err := g.s.Content().Commit(ctx, BlockCommit{Namespace: g.ns, Files: []FileCommit{g.fc(fu, zeroRef(0, mib, 2))}}); err != nil {
				t.Fatal(err)
			}
			if blk, _ := g.block(ub); blk.State != entity.BlockRetired {
				t.Fatalf("U after its last ref went = %+v, want retired", blk)
			}
			fv, r := g.file(mib), chunk(99)
			return fv, carry(r), append(pads(g, 6), g.fc(entity.NewFileID(), ref(0, mib, r, 1, 1)), g.fc(fv, ref(0, mib, u, 3, 3)))
		}},
	} {
		for _, k := range []int{tc.k - 1, tc.k} {
			g, gc := at(k)
			fe, chunks, files := tc.setup(g)
			got, _, err := commit(g, gc, tc.what, chunks, files...)
			if err != nil {
				t.Fatalf("K %d: commit of %s: %v", k, tc.what, err)
			}
			if applied, want := len(got[fe]) > 0, k == tc.k; applied != want {
				t.Errorf("K %d: commit of %s reported %v, want applied %v", k, tc.what, got, want)
			}
			if k == tc.k {
				if got := got[fe]; len(got) != 1 || got[0] != tc.ext {
					t.Errorf("K %d: commit of %s reported %v for its file, want [%v]", k, tc.what, got, tc.ext)
				}
			}
			g.checkCounts()
		}
	}

	// One new ref over many small ones stops reading them once their cuts
	// pass K: every existing ref charges refKeys at least, so the read takes
	// what K holds past the block, fence and new ref, over refKeys, plus
	// one, not the whole file. The carried chunk's key is charged and
	// refunded.
	const smallRefs = 600
	bc := &kv.Counting{KV: open(t)}
	g := newContentFixOn(t, bc, nil)
	fo := g.file(smallRefs * small)
	per := (natural - b.Block - b.File) / b.NewRef // refs one commit holds at the backend's K
	for from := 0; from < smallRefs; from += per {
		var hs []entity.ChunkHash
		var refs []entity.ChunkRef
		for i := from; i < min(smallRefs, from+per); i++ {
			h := entity.ChunkHash{0: 0xD0, 30: byte(i >> 8), 31: byte(i)}
			hs = append(hs, h)
			refs = append(refs, ref(int64(i)*small, small, h, 1, 1))
		}
		g.commit(fo, carry(hs...), refs...)
	}
	g.s.SetKeyBudget(k)
	name, over := g.name(), chunk(200)
	if err := g.s.Content().Intend(ctx, g.ns, name, Intent{Domain: DomainShard}); err != nil {
		t.Fatal(err)
	}
	bc.Take()
	got, err := g.s.Content().Commit(ctx, BlockCommit{Namespace: g.ns, Name: name, Size: mib, Chunks: carry(over),
		Files: []FileCommit{g.fc(fo, ref(0, smallRefs*small, over, 5, 5))}})
	if err != nil {
		t.Fatalf("commit of one ref over %d small ones: %v", smallRefs, err)
	}
	if len(got) != 0 {
		t.Errorf("commit of one ref over %d small ones at K %d reported %v, want none", smallRefs, k, got)
	}
	if read, want := bc.Take().Scanned, (k-b.Block-b.File-b.NewRef)/refKeys+1; read > want {
		t.Errorf("commit of one ref over %d small ones read %d records, want at most %d", smallRefs, read, want)
	}
}
