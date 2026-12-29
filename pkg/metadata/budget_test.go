package metadata

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
)

// costs is b, the worst cost of one key, and the bytes of a batch's fixed
// records, as keyBudget sums them; the reads F adds are floorReads'.
func costs() (b, fixedBytes, fixedEntries int) {
	perKey, fixed, _ := worstCosts()
	for _, c := range perKey {
		b = max(b, c.bytes())
	}
	for _, c := range fixed {
		fixedBytes += c.bytes()
	}
	return b, fixedBytes, len(fixed)
}

func TestKeyBudget(t *testing.T) {
	b, Fw, e := costs()
	F := Fw + floorReads()
	base := kv.TxnLimits{Key: 1 << 16, Value: 1 << 20, TxnBytes: 8 << 20, TxnEntries: 0}
	k, err := keyBudget(base)
	if err != nil || k != (base.TxnBytes-F)/b {
		t.Fatalf("bytes-bound K = %d, %v; want %d", k, err, (base.TxnBytes-F)/b)
	}
	// A batch of K worst-case keys fits; one more does not.
	if F+k*b > base.TxnBytes || F+(k+1)*b <= base.TxnBytes {
		t.Errorf("K %d is not the largest batch that fits", k)
	}
	entries := base
	entries.TxnEntries = 50
	if k, err := keyBudget(entries); err != nil || k != 50-e {
		t.Errorf("entry-bound K = %d, %v; want %d", k, err, 50-e)
	}
	// A read writes no entry: the entry floor is the fixed records and the
	// floor's keys.
	entries.TxnEntries = e + floorKeys - 1
	if _, err := keyBudget(entries); !errors.Is(err, ErrLimits) {
		t.Errorf("an entry limit one key below the floor: %v, want ErrLimits", err)
	}
	entries.TxnEntries++
	if k, err := keyBudget(entries); err != nil || k != floorKeys {
		t.Errorf("an entry limit at the floor: K = %d, %v; want %d", k, err, floorKeys)
	}
	small := base
	small.Value = 1 << 10 // a block record with its carried list does not fit
	if _, err := keyBudget(small); !errors.Is(err, ErrLimits) {
		t.Errorf("value limit below a record: %v, want ErrLimits", err)
	}
}

func TestOpenComputesKeyBudget(t *testing.T) {
	s := openStore(t)
	if got := s.Content().Budget().K; got != s.k || got < floorKeys {
		t.Fatalf("Budget().K = %d, want the store's K %d, at least the floor %d", got, s.k, floorKeys)
	}
	t.Logf("K on badger in memory: %d", s.k)
}

// The floor and the per-item counts over Badger in memory and on disk.
// TestKeyFloorFDB runs them on FoundationDB.
func TestKeyFloor(t *testing.T) { localBackends(t, runKeyFloor) }

// localBackends runs run over the memory KV and Badger under t.TempDir(),
// each store open closes at the end of its test.
func localBackends(t *testing.T, run func(*testing.T, func(testing.TB) kv.KV)) {
	for _, c := range []struct {
		name string
		opts func(t testing.TB) badgerkv.Options
	}{
		{"memory", func(testing.TB) badgerkv.Options { return badgerkv.Options{} }},
		{"badger", func(t testing.TB) badgerkv.Options { return badgerkv.Options{Dir: t.TempDir()} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			run(t, func(tb testing.TB) kv.KV {
				db, err := badgerkv.Open(c.opts(tb))
				if err != nil {
					tb.Fatal(err)
				}
				tb.Cleanup(func() {
					if err := db.Close(); err != nil {
						tb.Error(err)
					}
				})
				return db
			})
		})
	}
}

// floorReads is the bytes of an offload commit's tracked reads beside the
// fence, as RFC 6 §5.2 names them: its put intent, the primary's node
// record, and one key record per material at the longest ID the provider
// mints, every byte one the key encoding escapes. The list is assembled
// here rather than taken from worstCosts, and the key-record key is built
// from RFC 16's layout rather than by the store; how many materials and how
// long an ID are the store's own bounds, which this does not check. A
// read's cost is its key and its conflict range.
func floorReads() int {
	var ns entity.NamespaceID
	reads := [][]byte{intentKey(ns, entity.BlockName{}), nodeKey(entity.NodeID{})}
	for range maxBlockMaterials {
		reads = append(reads, keyRecordKeyOf(ns, bytes.Repeat([]byte{0}, maxKeyRecordID)))
	}
	n := 0
	for _, k := range reads {
		n += 2 * len(k)
	}
	return n
}

// keyRecordKeyOf is a data key's record key, NS‖ns‖key‖kind‖keyID, as
// RFC 16 §4.2 lays it out.
func keyRecordKeyOf(ns entity.NamespaceID, id []byte) []byte {
	return keys.String(append(keys.ID([]byte{keys.KindNS}, ns[:]), keys.NSKey, keys.KeyData), id)
}

// runKeyFloor is RFC 6 §11.2's "K floor" row over the backend open builds,
// with the limits lowered by kvtest.Limited: limits one byte below those
// that give K the floor are refused, naming K and the floor; at them the
// store opens with K at the floor. One byte is a stronger gap than the row's
// one key's cost, since K only grows with the limit, and it pins F, reads
// included, from both sides. Then each commit kv.Counting watches writes
// exactly the keys tallied beside it, within what Budget charges its items,
// and exactly that where every item is at its worst: one such commit, an
// adopted chunk splitting a ref, writes the floor.
//
// kvtest.Limited enforces the limits, so each commit is also shown within
// T. T charges each key the worst record's bytes, so that catches only a
// gross overrun; the key counts are the precise check.
//
// ponytail: the commit does not yet read the primary's node record or its
// materials' key records, so the floor's commit is shown within T without
// those reads. Once the commit makes them, this test holds them to T too.
func runKeyFloor(t *testing.T, open func(testing.TB) kv.KV) {
	ctx := context.Background()
	b, fixed, _ := costs()
	db := open(t)
	at := db.Limits()
	at.TxnEntries, at.TxnBytes = 0, fixed+floorReads()+floorKeys*b

	below := at
	below.TxnBytes--
	if err := Init(ctx, db, [16]byte{1}); err != nil {
		t.Fatal(err)
	}
	_, err := Open(ctx, kvtest.NewLimited(db, below))
	if !errors.Is(err, ErrLimits) {
		t.Fatalf("Open one byte below the floor's limits: %v, want ErrLimits", err)
	}
	for _, want := range []string{fmt.Sprintf("K is %d keys", floorKeys-1), fmt.Sprintf("floor of %d", floorKeys)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Open's refusal %q does not name %q", err, want)
		}
	}

	counts := &kv.Counting{KV: kvtest.NewLimited(open(t), at)}
	f := newContentFixOn(t, counts, nil)
	budget := f.s.Content().Budget()
	if budget.K != floorKeys {
		t.Fatalf("Budget().K at the floor's limits = %d, want %d", budget.K, floorKeys)
	}

	// commit intends and commits a block of chunks with files' refs, and
	// checks the keys its transaction wrote: exactly want, and within
	// charged, what Budget charges the commit's items, exactly when every item
	// is at its worst. The block carries encodings, so its census delta is
	// written too.
	commit := func(what string, chunks []ChunkAt, files []FileCommit, want, charged int, exact bool) {
		t.Helper()
		name := f.name()
		if err := f.s.Content().Intend(ctx, f.ns, name, Intent{Domain: DomainShard}); err != nil {
			t.Fatal(err)
		}
		counts.TakeUpdates()
		if _, err := f.s.Content().Commit(ctx, BlockCommit{Namespace: f.ns, Name: name, Size: 4 * mib, Chunks: chunks, Files: files, Encodings: census()}); err != nil {
			t.Fatalf("%s: commit within the floor's limits: %v", what, err)
		}
		u := counts.TakeUpdates()
		if u.Updates != 1 {
			t.Errorf("%s took %d transactions, want 1", what, u.Updates)
		}
		got := u.MostWrites
		if got != want {
			t.Errorf("%s wrote %d keys, want %d", what, got, want)
		}
		if got > charged {
			t.Errorf("%s wrote %d keys, over the Budget's %d", what, got, charged)
		}
		if exact && want != charged {
			t.Errorf("%s at its items' worst: the Budget charges %d keys, want %d", what, charged, want)
		}
	}

	// The intent's delete, E's record repointed and counted, three fences,
	// E's ref and its reverse key, the block record, its census delta.
	f1, f2, f3 := f.file(mib), f.file(mib), f.file(mib)
	e := chunk(5)
	commit("a block, a new chunk's ref and three files", carry(e), []FileCommit{f.fc(f1, ref(0, mib, e, 1, 1)), f.fc(f2), f.fc(f3)},
		10, budget.Block+3*budget.File+budget.NewRef, false)

	// X carries A, under a ref of file, and C, under none: C's record names
	// live X with no count.
	file := f.file(3 * mib)
	a, c := chunk(1), chunk(2)
	x, _ := f.commit(file, carry(a, c), ref(0, 3*mib, a, 1, 1))

	// A ref of C adopts it, beside a file committing no refs. The intent's delete,
	// two fences, the ref and its reverse key, C's record counted, X's
	// record, and the block, owning no record, born retired: its record, its
	// GC index key and its census delta. Every item at its worst.
	commit("one ref adopting a chunk", carry(c), []FileCommit{f.fc(f2, ref(0, mib, c, 2, 2)), f.fc(f1)},
		10, budget.Block+2*budget.File+budget.NewRef, true)
	// Beside two files committing no refs, a fence more: File pinned.
	c2, c3 := chunk(12), chunk(13)
	f.commit(f.file(mib), carry(c2, c3), ref(0, mib, c3, 1, 1)) // C2's record names a live block, with no count
	commit("one ref adopting a chunk beside two files", carry(c2), []FileCommit{f.fc(f.file(mib), ref(0, mib, c2, 1, 1)), f.fc(f1), f.fc(f3)},
		11, budget.Block+3*budget.File+budget.NewRef, true)

	// Two refs adopting chunks of two live blocks: the intent's delete, the
	// fence, per ref its ref, reverse key, chunk record and block record,
	// and the block born retired, with its census delta. NewRef pinned apart
	// from Block.
	p1, p2, q1, q2 := chunk(14), chunk(15), chunk(16), chunk(17)
	pf := f.file(2 * mib)
	f.commit(pf, carry(p1, p2), ref(0, mib, p1, 1, 1))
	f.commit(pf, carry(q1, q2), ref(mib, mib, q1, 1, 1))
	two := f.file(mib)
	commit("two refs adopting chunks of two blocks", carry(p2, q2), []FileCommit{f.fc(two, ref(0, mib/2, p2, 1, 1), ref(mib/2, mib/2, q2, 1, 1))},
		13, budget.Block+budget.File+2*budget.NewRef, true)

	if rec, _ := f.chunkRec(c); rec.Block != x || rec.Refcount != 1 {
		t.Errorf("C after its adoption = %+v, want owned by X, counted once", rec)
	}

	// One chunk's commit splitting a ref: D's ref inside A's. The
	// intent's delete, D's record repointed and counted, the fence, A's ref
	// and reverse key deleted, two pieces and their reverse keys, A's record,
	// D's ref and reverse key, the block record, its census delta.
	d := chunk(3)
	commit("one chunk's commit splitting a ref", carry(d), []FileCommit{f.fc(file, ref(mib, mib, d, 2, 2))},
		15, budget.Block+budget.File+budget.NewRef+budget.Replaced, false)
	if refs := f.refs(file); len(refs) != 3 || refs[1].Chunk != d {
		t.Errorf("file's refs after the split's commit = %+v, want A's split around D's", refs)
	}

	// Two chunks inside A's left piece, 22 keys with the block's 6, pass K
	// at the floor: the file is left out. The intent's delete, the two
	// carried chunks' records, the block born retired, its record, GC index
	// key and census delta.
	// runCommitStopsAtK's "two cuts of one ref" charges each cut on its own.
	g, h := chunk(6), chunk(7)
	commit("two refs cutting one ref twice", carry(g, h), []FileCommit{f.fc(file, ref(mib/4, 1, g, 3, 3), ref(mib/2, 1, h, 3, 3))},
		6, budget.Block+2, true)

	// The floor's commit: one ref adopting a chunk splits a ref. The
	// intent's delete, the fence, the ref and its reverse key, the adopted
	// record and its live block's, the cut's seven, the block born retired:
	// its record, its GC index key and its census delta. It writes the floor
	// exactly.
	w, z := chunk(10), chunk(11)
	f.commit(f3, carry(w, z), ref(0, mib, w, 1, 1)) // Z's record names a live block, with no count
	commit("one ref adopting a chunk and splitting a ref", carry(z), []FileCommit{f.fc(file, ref(2*mib+mib/2, 1, z, 4, 4))},
		floorKeys, budget.Block+budget.File+budget.NewRef+budget.Replaced, true)

	// A ref replacing the last ref of a chunk whose block then retires: the
	// intent's delete, N's record repointed and counted, the fence, the old
	// ref and its reverse key, the new ref and its reverse key, the old
	// chunk's record, its block's record and GC index key, the block record,
	// its census delta.
	last, old, n := f.file(mib), chunk(8), chunk(9)
	y, _ := f.commit(last, carry(old), ref(0, mib, old, 1, 1))
	commit("one ref retiring a block", carry(n), []FileCommit{f.fc(last, ref(0, mib, n, 2, 2))},
		13, budget.Block+budget.File+budget.NewRef+budget.Replaced, false)
	if blk, _ := f.block(y); blk.State != entity.BlockRetired {
		t.Errorf("the replaced chunk's block after its last ref = %+v, want retired", blk)
	}
}
