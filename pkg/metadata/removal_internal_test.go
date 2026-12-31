package metadata

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

func truncate(v uint64, size int64) RemoveOp {
	return RemoveOp{Version: entity.VersionOf(v), Kind: entity.RemoveTruncate, Extent: entity.Extent{Offset: size},
		Time: time.Unix(int64(1_900_000_000+v), 0)}
}

func dealloc(v uint64, off, n int64) RemoveOp {
	return RemoveOp{Version: entity.VersionOf(v), Kind: entity.RemoveDeallocate, Extent: entity.Extent{Offset: off, Length: n},
		Time: time.Unix(int64(1_900_000_000+v), 0)}
}

func (f *cfix) remove(file entity.FileID, op RemoveOp) {
	f.t.Helper()
	if err := f.s.Existence().Remove(context.Background(), f.share, file, 0, op, nil, nil); err != nil {
		f.t.Fatal(err)
	}
}

// resume runs the file's removals to their end, as the holder of the source of
// a clone among them.
func (f *cfix) resume(file entity.FileID) {
	f.t.Helper()

	held := f.cloneNotDone(file)
	if _, err := f.s.Content().Resume(context.Background(), f.share, file, held); err != nil {
		f.t.Fatal(err)
	}
}

// cloneNotDone is the version of the file's clone not done, zero with none.
func (f *cfix) cloneNotDone(file entity.FileID) (held entity.JournalVersion) {
	f.t.Helper()
	for _, m := range f.removals(file) {
		if m.Kind == entity.RemoveClone && !m.Done {
			held = m.Version
		}
	}

	return held
}

func (f *cfix) removals(file entity.FileID) []entity.Removal {
	f.t.Helper()
	var out []entity.Removal
	if err := f.s.kv.View(context.Background(), func(r kv.Reader) (err error) {
		out, err = removals(r, f.share, file)
		return err
	}); err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *cfix) want(file entity.FileID, step, layout string) {
	f.t.Helper()
	if got := f.layout(file); got != layout {
		f.t.Fatalf("%s: %s, want %s", step, got, layout)
	}
}

// RFC 6 §6.2: a truncate masks what it removes from phase 1 on, a truncate
// up after it reads as a hole however the masked records overlap it, and
// phase 2 drops only what is older than the removal.
func TestTruncate(t *testing.T) {
	f := newContentFix(t, nil)
	file := f.file(0)
	a, b := chunk(1), chunk(2)
	f.exist(file, write(1, 0, 4*mib), write(2, 10*mib, mib))
	f.commit(file, carry(a, b), ref(0, 4*mib, a, 1, 1), ref(10*mib, mib, b, 2, 2))

	f.remove(file, truncate(4, 3*mib))
	f.want(file, "phase 1", "carved[0,3)")
	if got := f.get(file); got.Size != 3*mib || got.Charged != 3*mib || got.Applied != entity.VersionOf(4) {
		t.Errorf("size %d charged %d applied %d", got.Size, got.Charged, got.Applied.Counter())
	}
	if got := f.get(file); got.RemovedThrough != entity.VersionOf(4) || got.RemovedFrom != 3*mib {
		t.Errorf("removedThrough %d removedFrom %d, want 4 and %d", got.RemovedThrough.Counter(), got.RemovedFrom, 3*mib)
	}
	f.exist(file, grow(5, 12*mib))
	f.want(file, "truncate up over masked records", "carved[0,3) hole[3,12)")
	// A lookup starting inside the masked hole, which sorts nearer than the
	// new one covering it, still finds the new one.
	if s := f.spans(file, 5*mib, mib); len(s) != 1 || s[0].Class != entity.Hole {
		t.Errorf("lookup inside the masked hole: %+v", s)
	}
	if rs := f.removals(file); len(rs) != 1 || rs[0].Done {
		t.Fatalf("removals %+v", rs)
	}
	// A write over the masked hole fills only the new one.
	f.exist(file, write(6, 5*mib, mib))
	f.want(file, "a write over the masked hole", "carved[0,3) hole[3,5) uncarved[5,6) hole[6,12)")
	if got := f.get(file).Charged; got != 4*mib {
		t.Errorf("charged %d after filling 1 MiB", got)
	}

	f.resume(file)
	f.want(file, "phase 2", "carved[0,3) hole[3,5) uncarved[5,6) hole[6,12)")
	if rs := f.removals(file); len(rs) != 1 || !rs[0].Done {
		t.Errorf("removals after phase 2 %+v", rs)
	}
	if refs := f.refs(file); len(refs) != 1 || refs[0].Length != 3*mib {
		t.Errorf("refs %+v", refs)
	}
	if c, ok := f.chunkRec(b); ok && c.Refcount != 0 {
		t.Errorf("B's refcount %d", c.Refcount)
	}
	f.exist(file, write(7, 3*mib, mib))
	f.want(file, "a write into the regrown extent", "carved[0,3) uncarved[3,4) hole[4,5) uncarved[5,6) hole[6,12)")

	// A replay changes nothing.
	f.remove(file, truncate(4, 3*mib))
	f.resume(file)
	f.want(file, "replay", "carved[0,3) uncarved[3,4) hole[4,5) uncarved[5,6) hole[6,12)")
	// A truncate above the size through Remove sets it whichever way, the
	// gap a hole joined with the one it touches, and records no removal.
	charged := f.get(file).Charged
	f.remove(file, truncate(8, 20*mib))
	f.want(file, "a truncate above the size", "carved[0,3) uncarved[3,4) hole[4,5) uncarved[5,6) hole[6,20)")
	if got := f.get(file); got.Size != 20*mib || got.Charged != charged {
		t.Errorf("after it: size %d charged %d, want %d and %d", got.Size, got.Charged, 20*mib, charged)
	}
	// A grow is not a truncate-down: the removal's bounds stand.
	if got := f.get(file); got.RemovedThrough != entity.VersionOf(4) || got.RemovedFrom != 3*mib {
		t.Errorf("after a grow: removedThrough %d removedFrom %d, want 4 and %d", got.RemovedThrough.Counter(), got.RemovedFrom, 3*mib)
	}
	f.checkCounts()
}

func isInvalid(err error) bool {
	var se *merrs.StoreError
	return errors.As(err, &se) && se.Code == merrs.ErrInvalidArgument
}

// RFC 6 §6.2: a deallocate reads as one hole at once; a write after it is
// kept by phase 2, which splits the ref spanning the extent in two.
func TestDeallocate(t *testing.T) {
	f := newContentFix(t, nil)
	f.s.SetKeyBudget(3*batchItemKeys + 4) // one record of each kind per batch
	file := f.file(0)
	c := chunk(3)
	f.exist(file, write(1, 0, 8*mib))
	f.commit(file, carry(c), ref(0, 8*mib, c, 1, 1))

	f.remove(file, dealloc(2, 2*mib, 2*mib))
	f.want(file, "phase 1", "carved[0,2) hole[2,4) carved[4,8)")
	if got := f.get(file); got.Charged != 6*mib {
		t.Errorf("charged %d", got.Charged)
	}
	if got := f.get(file); got.RemovedThrough != entity.VersionOf(2) || got.RemovedFrom != 2*mib {
		t.Errorf("removedThrough %d removedFrom %d, want 2 and %d", got.RemovedThrough.Counter(), got.RemovedFrom, 2*mib)
	}
	f.exist(file, write(3, 3*mib, mib/2))
	f.want(file, "a write after it", "carved[0,2) hole[2,3) uncarved[3,3.5) hole[3.5,4) carved[4,8)")

	f.resume(file)
	f.want(file, "phase 2", "carved[0,2) hole[2,3) uncarved[3,3.5) hole[3.5,4) carved[4,8)")
	if refs := f.refs(file); len(refs) != 2 {
		t.Errorf("refs %+v", refs)
	}
	if rec, _ := f.chunkRec(c); rec.Refcount != 2 {
		t.Errorf("C's refcount %d, want 2 after the split", rec.Refcount)
	}
	f.checkCounts()
}

// A deallocate past the end removes nothing, so it records no removal bounds.
func TestADeallocatePastTheEndRecordsNoRemoval(t *testing.T) {
	f := newContentFix(t, nil)
	file := f.file(0)
	f.exist(file, write(1, 0, 4*mib))
	f.remove(file, dealloc(2, 8*mib, mib))
	if got := f.get(file); !got.RemovedThrough.IsZero() || got.RemovedFrom != 0 {
		t.Errorf("removedThrough %d removedFrom %d, want neither", got.RemovedThrough.Counter(), got.RemovedFrom)
	}
}

// RFC 6 §6.2: a deallocate's phase 1 joins the holes touching its edges
// into its merged hole, one record, and leaves the hole inside it masked for
// phase 2, which has nothing left to join.
func TestDeallocateJoinsEdgeHoles(t *testing.T) {
	f := newContentFix(t, nil)
	file := f.file(0)
	f.exist(file, write(1, 0, mib), write(2, 2*mib, mib), write(3, 4*mib, mib), write(4, 6*mib, mib))
	f.want(file, "before", "uncarved[0,1) hole[1,2) uncarved[2,3) hole[3,4) uncarved[4,5) hole[5,6) uncarved[6,7)")

	f.remove(file, dealloc(5, 2*mib, 3*mib))
	if got := f.holeRecords(file); got != "[1,6)@5 [3,4)@3" {
		t.Errorf("phase 1 holes %s", got)
	}
	if got := f.get(file); got.MaxSpan != 5*mib || got.Charged != 2*mib {
		t.Errorf("max span %d, charged %d", got.MaxSpan, got.Charged)
	}
	f.exist(file, write(6, mib, mib/2))
	f.want(file, "a write after it", "uncarved[0,1.5) hole[1.5,6) uncarved[6,7)")

	f.resume(file)
	if got := f.holeRecords(file); got != "[1.5,6)@5" {
		t.Errorf("phase 2 holes %s", got)
	}
	f.want(file, "phase 2", "uncarved[0,1.5) hole[1.5,6) uncarved[6,7)")
}

// holeRecords is a file's hole records in MiB, each with its version.
func (f *cfix) holeRecords(file entity.FileID) string {
	f.t.Helper()
	var b strings.Builder
	if err := f.s.kv.View(context.Background(), func(r kv.Reader) error {
		pre := holesPrefix(f.share, file)
		for row, err := range r.Scan(pre, nil) {
			if err != nil {
				return err
			}
			start, err := startOf(pre, row.Key)
			if err != nil {
				return err
			}
			h, err := decodeHole(start, row.Value)
			if err != nil {
				return err
			}
			fmt.Fprintf(&b, "[%g,%g)@%d ", float64(h.Offset)/mib, float64(h.End())/mib, h.Version.Counter())
		}
		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
	return strings.TrimSpace(b.String())
}

// RFC 6 §6.2's transfer row: a pass offered before a truncate commits after
// it, and a truncate up must not turn its refs back into readable content.
func TestOffloadAfterTruncate(t *testing.T) {
	f := newContentFix(t, nil)
	file := f.file(0)
	d := chunk(4)
	f.exist(file, write(1, 0, 4*mib))
	f.remove(file, truncate(2, mib))
	_, res := f.commit(file, carry(d), ref(0, 4*mib, d, 1, 1))
	if got := res.Files[file]; len(got) != 1 || got[0] != entity.ExtentOf(0, mib) {
		t.Errorf("reported offloaded %v", got)
	}
	f.exist(file, grow(3, 4*mib))
	f.want(file, "regrown", "carved[0,1) hole[1,4)")
	f.resume(file)
	f.want(file, "phase 2", "carved[0,1) hole[1,4)")
	f.checkCounts()
}

// RFC 6 §11.1's batching row: with K forced low, every sub-transaction of a
// truncate of many refs leaves the extent reading as existence says, and a
// write into it survives phase 2.
func TestRemovalBatches(t *testing.T) {
	f := newContentFix(t, nil)
	f.s.SetKeyBudget(3*batchItemKeys + 4)
	file := f.file(0)
	const n = 20
	f.exist(file, write(1, 0, n*mib))
	for i := range int64(n) {
		h := chunk(byte(10 + i))
		f.commit(file, carry(h), ref(i*mib, mib, h, 1, 1))
	}
	f.remove(file, truncate(2, 0))
	f.exist(file, grow(3, n*mib), write(4, 5*mib, mib))
	const want = "hole[0,5) uncarved[5,6) hole[6,20)"
	f.want(file, "phase 1", want)
	batches := 0
	for {
		var more bool
		if err := f.s.kv.Update(context.Background(), func(tx kv.Txn) (err error) {
			more, err = f.s.resumeBatch(
				tx,
				f.share,
				file,
				entity.JournalVersion{},
				new([]entity.Extent),
			)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
		batches++
		f.want(file, "between batches", want)
		f.checkCounts()
	}
	if batches < n {
		t.Errorf("%d batches for %d refs at one ref a batch", batches, n)
	}
	if refs := f.refs(file); len(refs) != 0 {
		t.Errorf("refs left %+v", refs)
	}
}

// cutKV fails every update once ok of them have succeeded, ok negative
// passing all, as a Resume whose bound ends after so many batches.
type cutKV struct {
	kv.KV
	ok *int
}

func (c cutKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	if *c.ok == 0 {
		return context.DeadlineExceeded
	}
	if *c.ok > 0 {
		*c.ok--
	}
	return c.KV.Update(ctx, fn)
}

// A Resume cut short reports whether a batch committed before the cut: one
// cut after a batch advanced, one cut before any did not, and the next run
// finishes from the cursor.
func TestResumeReportsWhetherItAdvanced(t *testing.T) {
	ok := -1
	f := newContentFix(t, func(db kv.KV) kv.KV { return cutKV{db, &ok} })
	f.s.SetKeyBudget(3*batchItemKeys + 4)
	file := f.file(0)
	const n = 4
	f.exist(file, write(1, 0, n*mib))
	for i := range int64(n) {
		h := chunk(byte(10 + i))
		f.commit(file, carry(h), ref(i*mib, mib, h, 1, 1))
	}
	f.remove(file, truncate(2, 0))
	for _, c := range []struct {
		ok   int
		want bool
	}{{1, true}, {0, false}} {
		ok = c.ok
		advanced, err := f.s.Content().Resume(
			context.Background(),
			f.share,
			file,
			entity.JournalVersion{},
		)
		if err == nil || advanced != c.want {
			t.Errorf("a Resume cut after %d batches: advanced %v, %v; want %v and the cut", c.ok, advanced, err, c.want)
		}
	}
	ok = -1
	if _, err := f.s.Content().Resume(
		context.Background(),
		f.share,
		file,
		entity.JournalVersion{},
	); err != nil {
		t.Fatal(err)
	}
	if refs := f.refs(file); len(refs) != 0 {
		t.Errorf("refs left %+v", refs)
	}
}

// Done removals at or below the in-flight floor are pruned; others stay.
func TestPruneRemovals(t *testing.T) {
	f := newContentFix(t, nil)
	file := f.file(0)
	f.exist(file, write(1, 0, 4*mib))
	f.remove(file, truncate(2, 3*mib))
	f.remove(file, truncate(3, 2*mib))
	c := f.s.Content()
	ctx := context.Background()
	if err := c.PruneRemovals(ctx, f.share, file, entity.VersionOf(9)); err != nil {
		t.Fatal(err)
	}
	if rs := f.removals(file); len(rs) != 2 {
		t.Errorf("pruned a removal not done: %+v", rs)
	}
	f.resume(file)
	if err := c.PruneRemovals(ctx, f.share, file, entity.VersionOf(2)); err != nil {
		t.Fatal(err)
	}
	if rs := f.removals(file); len(rs) != 1 || rs[0].Version != entity.VersionOf(3) {
		t.Errorf("after pruning at 2: %+v", rs)
	}
}

// RFC 6 §6.2's phase 1 hole bound: with K forced to 4, a removal over 10
// holes reads no more than K of them, charges off its whole extent and sets
// holeCredit; Charged and usage read at or below their exact values while
// phase 2 gives the holes back, and exactly them once it is done. A
// deallocate's edge holes, joined into its merged hole in phase 1, are never
// charged off. A release of such a file ends with usage exact.
func TestHoleCredit(t *testing.T) {
	for _, c := range []struct {
		name  string
		op    RemoveOp
		exact int64 // Charged once the removal is done
	}{
		{"truncate", truncate(30, 0), 0},
		{"deallocate inside holes at both edges", dealloc(30, 3*mib/2, 18*mib), 2 * mib},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newContentFix(t, nil)
			file := f.file(0)
			var ops []PendingOp
			for i := range int64(11) {
				ops = append(ops, write(uint64(i+1), 2*i*mib, mib)) // 10 holes between 11 writes
			}
			f.exist(file, ops...)
			f.s.SetKeyBudget(4)
			f.remove(file, c.op)
			if rs := f.removals(file); len(rs) != 1 || !rs[0].HoleCredit {
				t.Fatalf("removal %+v, want holeCredit", rs)
			}
			for more := true; more; {
				if got := f.get(file).Charged; got > c.exact {
					t.Errorf("Charged %d above its exact %d during phase 2", got, c.exact)
				}
				f.checkUsage()
				if err := f.s.kv.Update(context.Background(), func(tx kv.Txn) (err error) {
					more, err = f.s.resumeBatch(
						tx,
						f.share,
						file,
						entity.JournalVersion{},
						new([]entity.Extent),
					)
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			if got := f.get(file).Charged; got != c.exact {
				t.Errorf("Charged %d once done, want %d", got, c.exact)
			}
			f.checkUsage()
		})
	}

	t.Run("release", func(t *testing.T) {
		f := newContentFix(t, nil)
		file := f.file(0)
		var ops []PendingOp
		for i := range int64(11) {
			ops = append(ops, write(uint64(i+1), 2*i*mib, mib))
		}
		f.exist(file, ops...)
		f.s.SetKeyBudget(4)
		f.remove(file, truncate(30, mib)) // phase 1 only: usage reads low
		f.unlinked(file)
		f.remove(file, release(31))
		f.resume(file)
		f.checkUsage()
		if u, err := f.s.Capacity().Usage(context.Background(), f.share); err != nil || u.Bytes != 0 {
			t.Errorf("share usage %+v after releasing the only file, %v", u, err)
		}
	})
}

// One page's records are read in one batch, so a store that costs a round
// trip per read pays one for the page's records, not one per removal.
func TestUnfinishedRemovalsReadsAPageInOneBatch(t *testing.T) {
	var c *kv.Counting
	f := newContentFix(t, countingWrap(&c))
	file := f.file(0)
	f.putRemovals(file)
	c.TakeReads()

	var got []UnfinishedRemoval
	for u, err := range f.s.Content().UnfinishedRemovals(
		context.Background(), f.share, 0, entity.FileID{}, entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, u)
	}
	if len(got) != 3 {
		t.Fatalf("listed %d removals, want 3", len(got))
	}
	// One Scan of the index and one GetMany of its records.
	if reads := c.TakeReads(); reads != 2 {
		t.Errorf("read calls for one page of 3 removals: %d, want 2", reads)
	}
}

// RFC 6 §6.4's recovery reads one shard's range of the unfinished-removal
// index. An entry is written with its removal and stays until the prune, not
// until done, so a removal done but not pruned is still found. A released
// file's prune drops the entries of every removal it had.
func TestUnfinishedRemovals(t *testing.T) {
	f := newContentFix(t, nil)
	ctx := context.Background()
	unfinished := func(shard uint64) []UnfinishedRemoval {
		t.Helper()
		var out []UnfinishedRemoval

		for u, err := range f.s.Content().UnfinishedRemovals(
			ctx,
			f.share,
			shard,
			entity.FileID{},
			entity.JournalVersion{},
		) {
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, u)
		}
		return out
	}
	file, other := f.file(0), f.file(0)
	if err := f.s.kv.Update(ctx, func(tx kv.Txn) error {
		x := f.get(file)
		x.Shard = 4
		return tx.Set(fileKey(f.share, file), encodeFile(x))
	}); err != nil {
		t.Fatal(err)
	}
	f.exist(file, write(1, 0, 4*mib))
	f.exist(other, write(1, 0, 4*mib))
	f.remove(file, truncate(2, mib))
	f.remove(other, truncate(2, mib))

	got := unfinished(4)
	if len(got) != 1 || got[0].File != file || got[0].Version != entity.VersionOf(2) {
		t.Fatalf("shard 4 after phase 1: %v", got)
	}
	if got := unfinished(0); len(got) != 1 || got[0].File != other {
		t.Fatalf("shard 0 after phase 1: %v", got)
	}
	f.resume(file)
	if m := f.removals(file); len(m) != 1 || !m[0].Done {
		t.Fatalf("removal after resume: %+v", m)
	}
	if got := unfinished(4); len(got) != 1 {
		t.Errorf("a removal done but not pruned left the index: %v", got)
	}
	if err := f.s.Content().PruneRemovals(ctx, f.share, file, entity.VersionOf(2)); err != nil {
		t.Fatal(err)
	}
	if got := unfinished(4); len(got) != 0 {
		t.Errorf("shard 4 after the prune: %v", got)
	}

	// A released file whose prune meets an older removal not done, which
	// the release's own prune deletes with the file's other keys.
	f.unlinked(other)
	f.remove(other, release(4))
	f.resume(other)
	if err := f.s.kv.Update(ctx, func(tx kv.Txn) error {
		return putRemoval(tx, f.share, other, entity.Removal{Version: entity.VersionOf(3), Kind: entity.RemoveTruncate,
			Extent: entity.ExtentOf(0, entity.EndOfFile)})
	}); err != nil {
		t.Fatal(err)
	}
	if got := unfinished(0); len(got) != 3 {
		t.Fatalf("shard 0 after the release: %v", got)
	}
	if err := f.s.Content().PruneRemovals(ctx, f.share, other, entity.VersionOf(4)); err != nil {
		t.Fatal(err)
	}
	if got := unfinished(0); len(got) != 0 {
		t.Errorf("shard 0 after the release's prune: %v", got)
	}
}

// A caller that stops at the first removal is asked for no other.
func TestUnfinishedRemovalsEndsWithItsCaller(t *testing.T) {
	f := newContentFix(t, nil)

	for range 2 {
		file := f.file(0)
		f.exist(file, write(1, 0, 4*mib))
		f.remove(file, truncate(2, mib))
	}

	asked := 0

	f.s.Content().UnfinishedRemovals(
		t.Context(),
		f.share,
		0,
		entity.FileID{},
		entity.JournalVersion{},
	)(func(UnfinishedRemoval, error) bool {
		asked++

		return false
	})

	if asked != 1 {
		t.Errorf("%d removals handed to a caller that stopped at the first, want 1", asked)
	}
}

// The listing carries each removal's record, so a restart can tell a clone
// from a plain removal, and a removal done from one not done, without a read
// of its own.
func TestUnfinishedRemovalsCarriesTheRecord(t *testing.T) {
	f := newContentFix(t, nil)
	ctx := context.Background()

	plain, released, cloned := f.file(0), f.file(0), f.file(0)

	want := map[entity.FileID]entity.Removal{
		plain: {
			Version: entity.VersionOf(2),
			Extent:  entity.ExtentOf(mib, entity.EndOfFile),
			Kind:    entity.RemoveTruncate,
			Cursor:  4096,
		},
		released: {
			Version:     entity.VersionOf(3),
			Extent:      entity.ExtentOf(0, entity.EndOfFile),
			Kind:        entity.RemoveRelease,
			Done:        true,
			FileVersion: entity.VersionOf(1),
		},
		cloned: {
			Version: entity.VersionOf(4),
			Extent:  entity.ExtentOf(0, 8*mib),
			Kind:    entity.RemoveClone,
			Clone: &entity.CloneSpec{
				SrcShare: f.share,
				Src:      plain,
				SrcOff:   mib,
				DstOff:   2 * mib,
				Len:      4 * mib,
				AsOf:     entity.VersionOf(1),
			},
		},
	}

	if err := f.s.kv.Update(ctx, func(tx kv.Txn) error {
		for file, m := range want {
			if err := putRemoval(tx, f.share, file, m); err != nil {
				return err
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	got := map[entity.FileID]entity.Removal{}

	for u, err := range f.s.Content().UnfinishedRemovals(
		ctx,
		f.share,
		0,
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			t.Fatal(err)
		}

		got[u.File] = u.Removal
	}

	if len(got) != len(want) {
		t.Fatalf("%d removals listed, want %d: %+v", len(got), len(want), got)
	}

	for file, m := range want {
		if !reflect.DeepEqual(got[file], m) {
			t.Errorf("removal of file %v listed as %+v, want %+v", file, got[file], m)
		}
	}
}

// removalAt is a truncate not done at version v, for a test that writes its
// record itself.
func removalAt(v uint64) entity.Removal {
	return entity.Removal{
		Version: entity.VersionOf(v),
		Extent:  entity.ExtentOf(mib, entity.EndOfFile),
		Kind:    entity.RemoveTruncate,
	}
}

// putRemovals writes three removals of file, at versions 2, 3 and 4.
func (f *cfix) putRemovals(file entity.FileID) {
	f.t.Helper()

	if err := f.s.kv.Update(context.Background(), func(tx kv.Txn) error {
		for v := uint64(2); v <= 4; v++ {
			if err := putRemoval(tx, f.share, file, removalAt(v)); err != nil {
				return err
			}
		}

		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
}

// An index entry whose removal record is gone, or does not decode, is listed
// with its error and names its file and version, and the entries after it are
// still listed: one file's bad record must not hide the removals of every
// file after it, nor pass for a removal that is not there.
func TestUnfinishedRemovalsListsPastABadEntry(t *testing.T) {
	ctx := context.Background()

	for _, c := range []struct {
		name  string
		spoil func(tx kv.Txn, key []byte) error
		is    func(error) bool
	}{
		{
			name: "record missing",
			spoil: func(tx kv.Txn, key []byte) error {
				return tx.Delete(key)
			},
			is: func(err error) bool {
				return errors.Is(err, kv.ErrNotFound)
			},
		},
		{
			name: "record undecodable",
			spoil: func(tx kv.Txn, key []byte) error {
				return tx.Set(key, []byte{0xff})
			},
			is: merrs.FileRecordUndecodable,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newContentFix(t, nil)
			file := f.file(0)
			f.putRemovals(file)

			if err := f.s.kv.Update(ctx, func(tx kv.Txn) error {
				return c.spoil(tx, removalKey(f.share, file, entity.VersionOf(3)))
			}); err != nil {
				t.Fatal(err)
			}

			var got []UnfinishedRemoval

			var bad []error

			for u, err := range f.s.Content().UnfinishedRemovals(
				ctx,
				f.share,
				0,
				entity.FileID{},
				entity.JournalVersion{},
			) {
				got = append(got, u)
				bad = append(bad, err)
			}

			want := []UnfinishedRemoval{
				{File: file, Version: entity.VersionOf(2), Removal: removalAt(2)},
				{File: file, Version: entity.VersionOf(3)},
				{File: file, Version: entity.VersionOf(4), Removal: removalAt(4)},
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("listed %+v, want %+v", got, want)
			}

			if bad[0] != nil || !c.is(bad[1]) || bad[2] != nil {
				t.Errorf("errors %v, want only the second entry's", bad)
			}
		})
	}
}

// errReadFailed is failReadKV's failure.
var errReadFailed = errors.New("an injected read failure")

// failReadKV fails every read of one key, as a store that cannot serve it.
type failReadKV struct {
	kv.KV
	key *[]byte
}

func (f failReadKV) View(ctx context.Context, fn func(kv.Reader) error) error {
	return f.KV.View(ctx, func(r kv.Reader) error {
		return fn(failReader{r, *f.key})
	})
}

type failReader struct {
	kv.Reader
	key []byte
}

func (r failReader) Get(key []byte) ([]byte, error) {
	if r.key != nil && bytes.Equal(key, r.key) {
		return nil, errReadFailed
	}

	return r.Reader.Get(key)
}

func (r failReader) GetMany(keys [][]byte) ([][]byte, error) {
	for _, key := range keys {
		if r.key != nil && bytes.Equal(key, r.key) {
			return nil, errReadFailed
		}
	}

	return r.Reader.GetMany(keys)
}

// A store that fails a read ends the listing with that error, and no entry is
// blamed for it: an outage taken for one file's bad record would stall a
// healthy file and hide every removal the store could not read.
func TestUnfinishedRemovalsEndsOnAStoreFailure(t *testing.T) {
	var key []byte

	f := newContentFix(t, func(db kv.KV) kv.KV {
		return failReadKV{db, &key}
	})
	file := f.file(0)
	f.putRemovals(file)

	key = removalKey(f.share, file, entity.VersionOf(3))

	var got []UnfinishedRemoval

	var last error

	for u, err := range f.s.Content().UnfinishedRemovals(
		context.Background(),
		f.share,
		0,
		entity.FileID{},
		entity.JournalVersion{},
	) {
		got = append(got, u)
		last = err
	}

	if !errors.Is(last, errReadFailed) || errors.Is(last, entity.ErrRemovalKeyUnread) {
		t.Fatalf("the listing ended with %v, want the store's failure", last)
	}

	if len(got) != 1 || got[0].File != (entity.FileID{}) {
		t.Errorf("listed %+v, want only the failure, naming no file", got)
	}
}

// exactCharged is what a file with no removal left to finish is charged:
// its size less its holes, read from its hole records.
func (f *cfix) exactCharged(file entity.FileID) int64 {
	f.t.Helper()
	n := f.get(file).Size
	if err := f.s.kv.View(context.Background(), func(r kv.Reader) error {
		pre := holesPrefix(f.share, file)
		for row, err := range r.Scan(pre, nil) {
			if err != nil {
				return err
			}
			start, err := startOf(pre, row.Key)
			if err != nil {
				return err
			}
			h, err := decodeHole(start, row.Value)
			if err != nil {
				return err
			}
			n -= h.Length
		}
		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// RFC 6 §6.2: a hole credit follows the hole, not the batch. With K forced
// to 4 and holeCredit set, a masked hole's bytes are given back by whichever
// transaction drops or replaces it, and the edge holes phase 1 cuts are
// counted by phase 1 itself, so Charged and usage are exact once every
// removal is done. No phase-2 batch but the last writes the File.
func TestHoleCreditOtherPaths(t *testing.T) {
	for _, c := range []struct {
		name  string
		after func(f *cfix, file entity.FileID) // between phase 1 and phase 2
		op    RemoveOp
		exact int64
	}{
		// The truncate cuts [3.5, 4) off a hole at the new size; a grow then
		// writes a hole at that key.
		{"truncate across a straddling hole, then a grow", func(f *cfix, file entity.FileID) {
			f.exist(file, grow(31, 5*mib))
		}, truncate(30, 7*mib/2), 2 * mib},
		// A write into the merged hole splits it, and the piece after the
		// write lands on the key of a masked hole.
		{"a write over a masked hole's key", func(f *cfix, file entity.FileID) {
			f.exist(file, write(31, 6*mib, mib))
		}, dealloc(30, 2*mib, 16*mib), 4 * mib},
		// A later truncate cuts the first removal's merged hole at its edge
		// while the first one's masked holes are still there.
		{"a later overlapping truncate", func(f *cfix, file entity.FileID) {
			f.remove(file, truncate(31, 9*mib))
		}, dealloc(30, 2*mib, 16*mib), mib},
		// The truncate leaves a masked hole starting at the new size; a
		// clone past the end of file writes its gap hole at that key.
		{"a clone's gap hole over a masked hole's key", func(f *cfix, file entity.FileID) {
			src := f.file(0)
			f.exist(src, write(1, 0, mib))
			f.clone(f.cloneOp(src, file, 0, 10*mib, mib, 31))
		}, truncate(30, 3*mib), 3 * mib},
		// A write leaves the masked hole at 5 MiB under data, with no
		// visible hole touching it; a later deallocate starting there writes
		// its merged hole at that key.
		{"a deallocate's merged hole over a masked hole's key", func(f *cfix, file entity.FileID) {
			f.exist(file, write(31, 4*mib, 2*mib))
			f.remove(file, dealloc(32, 5*mib, mib/2))
		}, dealloc(30, 2*mib, 16*mib), 9 * mib / 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newContentFix(t, nil)
			file := f.file(0)
			var ops []PendingOp
			for i := range int64(11) {
				ops = append(ops, write(uint64(i+1), 2*i*mib, mib)) // holes at [2i+1, 2i+2) MiB
			}
			f.exist(file, ops...)
			f.s.SetKeyBudget(4)
			f.remove(file, c.op)
			if rs := f.removals(file); len(rs) != 1 || !rs[0].HoleCredit {
				t.Fatalf("removal %+v, want holeCredit", rs)
			}
			c.after(f, file)
			doneCount := func() (n int) {
				for _, m := range f.removals(file) {
					if m.Done {
						n++
					}
				}
				return n
			}

			held := f.cloneNotDone(file)

			for more := true; more; {
				before, was := f.get(file), doneCount()
				if err := f.s.kv.Update(context.Background(), func(tx kv.Txn) (err error) {
					more, err = f.s.resumeBatch(
						tx,
						f.share,
						file,
						held,
						new([]entity.Extent),
					)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if got := f.get(file); doneCount() == was && got.Version != before.Version {
					t.Errorf("a batch that finished no removal wrote the File: Charged %d → %d", before.Charged, got.Charged)
				}
				f.checkUsage()
			}
			if got, want := f.get(file).Charged, f.exactCharged(file); got != want || got != c.exact {
				t.Errorf("Charged %d once done, holes give %d, want %d; holes %s", got, want, c.exact, f.holeRecords(file))
			}
			f.checkUsage()
		})
	}
}

// RFC 8 §8.1 step 3: a truncate's phase 1 commits the file's pending
// existence in its own transaction, one store sync, and, when that existence
// does not fit one transaction's key budget, commits it in transactions of
// its own first and still leaves the same file.
func TestTruncateCommitsPendingExistenceInPhase1(t *testing.T) {
	// Each write leaves a hole before it, so three of them overrun a budget
	// of two keys beyond the File and its fence.
	pending := []PendingOp{write(2, mib, mib), write(3, 3*mib, mib), write(4, 5*mib, mib)}
	for _, c := range []struct {
		name        string
		budget      int // zero keeps the store's
		wantUpdates int
	}{
		{"fits", 0, 1},
		// The phase 1 that found it does not fit, aborted, a commit per write
		// and phase 1.
		{"split", fileKeys + 1, 5},
	} {
		t.Run(c.name, func(t *testing.T) {
			var cnt *kv.Counting
			f := newContentFix(t, func(db kv.KV) kv.KV { cnt = &kv.Counting{KV: db}; return cnt })
			if c.budget > 0 {
				f.s.SetKeyBudget(c.budget)
			}
			file := f.file(0)
			cnt.TakeUpdates()
			if err := f.s.Existence().Remove(context.Background(), f.share, file, 0, truncate(5, 4*mib), pending, nil); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			if got := cnt.TakeUpdates().Updates; got != c.wantUpdates {
				t.Errorf("Remove's transactions = %d, want %d", got, c.wantUpdates)
			}
			if got := f.get(file); got.Size != 4*mib || got.Applied != entity.VersionOf(5) || got.Charged != 2*mib {
				t.Errorf("after the truncate: size %d, applied %d, charged %d; want size %d, applied 5, charged %d",
					got.Size, got.Applied.Counter(), got.Charged, 4*mib, 2*mib)
			}
		})
	}
}

// Below the store's floor and above its freeing floor, a truncate commits
// only when it writes nothing but phase 1's keys: one whose pending existence
// the store has committed already, as on a phase 1 retried after its split
// commit landed, is marked as freeing space and passes; one whose pending
// existence phase 1 still commits writes its keys, is not marked, and is
// refused with no space, leaving the file as it was.
func TestATruncateBelowTheFloorPassesOnlyOverCommittedExistence(t *testing.T) {
	for _, c := range []struct {
		name      string
		committed bool // the pending existence is committed before the truncate
		refused   bool
	}{
		{"existence committed", true, false},
		{"existence pending", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var free, seen atomic.Int64
			free.Store(1 << 50)
			var db *badgerkv.Store
			f := newContentFixWith(t, badgerkv.Options{Dir: t.TempDir(), FreeSpace: func(string) (int64, error) {
				n := free.Load()
				seen.Store(n)
				return n, nil
			}}, func(s kv.KV) kv.KV { db = s.(*badgerkv.Store); return s })
			file := f.file(0)
			pending := []PendingOp{write(2, 0, mib)}
			if c.committed {
				f.exist(file, pending...)
			}
			before := f.get(file)

			floor, freeing := db.Floors()
			room := (floor + freeing) / 2
			free.Store(room)
			// The store reads its free space only on a commit, at most once a
			// period; a removal passes every floor, so one is committed until it has.
			for deadline := time.Now().Add(10 * time.Second); seen.Load() != room; time.Sleep(10 * time.Millisecond) {
				if err := db.Update(context.Background(), func(tx kv.Txn) error { return tx.Delete([]byte("probe")) }); err != nil {
					t.Fatalf("a removal below the floor: %v", err)
				}
				if time.Now().After(deadline) {
					t.Fatalf("the store never read %d bytes free", room)
				}
			}
			err := f.s.Existence().Remove(context.Background(), f.share, file, 0, truncate(3, mib/2), pending, nil)
			if c.refused {
				if !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("a truncate committing pending existence, %d bytes free between the freeing floor %d and the floor %d: %v, want ENOSPC", room, freeing, floor, err)
				}
				if got := f.get(file); got.Size != before.Size || got.Applied != before.Applied {
					t.Errorf("after the refused truncate: size %d, applied %d; want size %d, applied %d", got.Size, got.Applied.Counter(), before.Size, before.Applied.Counter())
				}
				return
			}
			if err != nil {
				t.Fatalf("a truncate over committed existence, %d bytes free between the freeing floor %d and the floor %d: %v, want nil", room, freeing, floor, err)
			}
			if got := f.get(file); got.Size != mib/2 || got.Applied != entity.VersionOf(3) {
				t.Errorf("after the truncate: size %d, applied %d; want size %d, applied 3", got.Size, got.Applied.Counter(), mib/2)
			}
		})
	}
}

// dropKV, once drop is set, commits every update with its writes dropped and
// answers it committed, as a crashed process's store does, and closes landed
// on the first such update.
type dropKV struct {
	kv.KV
	drop   atomic.Bool
	landed chan struct{}
	once   sync.Once
}

func (d *dropKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	if !d.drop.Load() {
		return d.KV.Update(ctx, fn)
	}
	d.once.Do(func() { close(d.landed) })
	return d.KV.Update(ctx, func(tx kv.Txn) error { return fn(droppedTxn{tx}) })
}

type droppedTxn struct{ kv.Txn }

func (droppedTxn) Set([]byte, []byte) error { return nil }
func (droppedTxn) Delete([]byte) error      { return nil }

// A batched removal loop whose batches never land, as under a crashed
// process's store, still returns once its context is cancelled: phase 2's
// Resume and a released file's prune each report more work after every
// batch, so only the cancel can end them.
func TestBatchLoopsStopOnCancelWhenNothingLands(t *testing.T) {
	for _, c := range []struct {
		name string
		run  func(f *cfix, file entity.FileID) func(context.Context) error
	}{
		{"Resume", func(f *cfix, file entity.FileID) func(context.Context) error {
			f.exist(file, write(1, 0, 4*mib))
			for i := range int64(4) {
				h := chunk(byte(10 + i))
				f.commit(file, carry(h), ref(i*mib, mib, h, 1, 1))
			}
			f.remove(file, truncate(2, 0))
			f.s.SetKeyBudget(batchItemKeys + 4)
			return func(ctx context.Context) error {
				_, err := f.s.Content().Resume(ctx, f.share, file, entity.JournalVersion{})
				return err
			}
		}},
		{"PruneRemovals", func(f *cfix, file entity.FileID) func(context.Context) error {
			f.exist(file, write(1, 0, mib))
			var kvs [][]byte
			for i := range 20 {
				unique := [32]byte{0: byte(i + 1)}
				d := delta{Modify: f.clk.now(), Change: f.clk.now(), Version: entity.VersionOf(uint64(i + 2))}
				kvs = append(kvs, append(deltasPrefix(f.share, file), unique[:]...), encodeDelta(d),
					deltaFloorKey(f.share, file, d.Version, unique), encodeEmpty())
			}
			rows(t, f.s, kvs...)
			f.unlinked(file)
			f.remove(file, release(30))
			f.resume(file)
			f.s.SetKeyBudget(10)
			return func(ctx context.Context) error {
				return f.s.Content().PruneRemovals(ctx, f.share, file, entity.VersionOf(99))
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := &dropKV{landed: make(chan struct{})}
			f := newContentFix(t, func(db kv.KV) kv.KV { d.KV = db; return d })
			run := c.run(f, f.file(0))
			d.drop.Store(true)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- run(ctx) }()
			select {
			case <-d.landed:
			case <-time.After(10 * time.Second):
				t.Fatalf("%s: no update reached the store within 10s", c.name)
			}
			cancel()
			// No event marks a loop that never ends, so a bounded wait is the
			// assertion: a loop that ignores the cancel spins past it.
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("%s after the cancel: %v, want context.Canceled", c.name, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%s did not return within 10s of its context's cancel, with no batch landing", c.name)
			}
		})
	}
}

// indexed writes one truncate of each of n files and returns their entries as
// the listing hands them over, in key order.
func (f *cfix) indexed(n int) []UnfinishedRemoval {
	f.t.Helper()

	var all []UnfinishedRemoval

	if err := f.s.kv.Update(context.Background(), func(tx kv.Txn) error {
		for i := range n {
			var file entity.FileID
			binary.BigEndian.PutUint64(file[:], uint64(i+1))

			u := UnfinishedRemoval{File: file, Version: entity.VersionOf(2), Removal: removalAt(2)}
			u.Removal.Done = true // a prune deletes only a removal that is done

			if err := putRemoval(tx, f.share, file, u.Removal); err != nil {
				return err
			}

			all = append(all, u)
		}

		return nil
	}); err != nil {
		f.t.Fatal(err)
	}

	return all
}

// A listing given an entry starts right after it, in its first page or a
// later one, even once that entry is gone; a file at version zero is before
// that file's own entries. A caller that reads the index in parts would else
// read the same part for ever, or never see the entries it skipped.
func TestUnfinishedRemovalsStartsAfterAnEntry(t *testing.T) {
	f := newContentFix(t, nil)
	all := f.indexed(600)

	gone := all[300]
	if err := f.s.Content().PruneRemovals(
		t.Context(),
		f.share,
		gone.File,
		gone.Version,
	); err != nil {
		t.Fatal(err)
	}

	left := slices.Delete(slices.Clone(all), 300, 301)

	for _, c := range []struct {
		name  string
		file  entity.FileID
		after entity.JournalVersion
		want  []UnfinishedRemoval
	}{
		{name: "start", want: left},
		{name: "first page", file: all[9].File, after: all[9].Version, want: left[10:]},
		{name: "later page", file: all[500].File, after: all[500].Version, want: left[500:]},
		{name: "entry gone", file: gone.File, after: gone.Version, want: left[300:]},
		{name: "before a file", file: all[500].File, want: left[499:]},
		{name: "last entry", file: all[599].File, after: all[599].Version},
	} {
		t.Run(c.name, func(t *testing.T) {
			var got []UnfinishedRemoval

			for u, err := range f.s.Content().UnfinishedRemovals(
				t.Context(),
				f.share,
				0,
				c.file,
				c.after,
			) {
				if err != nil {
					t.Fatal(err)
				}

				got = append(got, u)
			}

			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("%d entries listed, want %d", len(got), len(c.want))
			}
		})
	}
}

// An index key that does not decode names no file. It is listed as such, and
// the entries around it, on its page and the next ones, are still listed: a
// listing that ended there would hide every removal after it.
func TestUnfinishedRemovalsListsPastABadKey(t *testing.T) {
	f := newContentFix(t, nil)
	all := f.indexed(300)

	// The first ten bytes of the hundredth file's ID, so the key sorts right
	// before that file's entry.
	key := removalIndexKey(f.share, 0, all[99].File, all[99].Version)
	key = key[:len(key)-keys.IDLen-6]

	if err := f.s.kv.Update(t.Context(), func(tx kv.Txn) error {
		return tx.Set(key, nil)
	}); err != nil {
		t.Fatal(err)
	}

	var good []UnfinishedRemoval

	bad := 0

	for u, err := range f.s.Content().UnfinishedRemovals(
		t.Context(),
		f.share,
		0,
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err == nil {
			good = append(good, u)

			continue
		}

		bad++

		if !errors.Is(err, entity.ErrRemovalKeyUnread) || !u.File.IsZero() || len(good) != 99 {
			t.Errorf(
				"after %d entries: file %v, %v; want ErrRemovalKeyUnread with no file after 99",
				len(good),
				u.File,
				err,
			)
		}
	}

	if bad != 1 || !reflect.DeepEqual(good, all) {
		t.Errorf("%d entries and %d bad keys listed, want %d and 1", len(good), bad, len(all))
	}
}
