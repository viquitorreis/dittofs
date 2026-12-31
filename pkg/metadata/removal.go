package metadata

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// destinationFree refuses, with ErrDelay, a truncate, deallocate or clone of
// a file a clone is still writing: a batch applies its refs with no check
// against a removal that began after the clone's, so a punch between two
// batches would read cloned bytes again. The fences the caller rewrites
// order it against the clone's phase 1, so the untracked scan of the
// removal records sees every clone that committed before it.
func destinationFree(r kv.Reader, share entity.ShareID, file entity.FileID) error {
	if cloning, err := cloneRunning(r, share, file); err != nil || !cloning {
		return err
	}
	return entity.ErrDelay
}

// cloneRunning reports whether a clone onto the file is not done.
func cloneRunning(r kv.Reader, share entity.ShareID, file entity.FileID) (bool, error) {
	ms, err := masksOf(r, share, file)
	return slices.ContainsFunc(ms, func(m entity.Removal) bool { return m.Kind == entity.RemoveClone }), err
}

// removals reads a file's removal records, in version order. A file has a
// handful at most, so the scan is not bounded.
func removals(r kv.Reader, share entity.ShareID, file entity.FileID) ([]entity.Removal, error) {
	pre := removalsPrefix(share, file)
	var out []entity.Removal
	for row, err := range r.Scan(pre, nil) {
		if err != nil {
			return nil, err
		}
		v, _, err := keys.ReadVersion(row.Key[len(pre):])
		if err != nil {
			return nil, fileRecord(fmt.Errorf("%w: removal key: %v", errMalformed, err))
		}
		m, err := decodeRemoval(v, row.Value)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// putRemoval writes a new removal record with its entry in the share's
// unfinished-removal index, under m.Shard.
func putRemoval(tx kv.Txn, share entity.ShareID, file entity.FileID, m entity.Removal) error {
	if err := tx.Set(removalKey(share, file, m.Version), encodeRemoval(m)); err != nil {
		return err
	}
	return tx.Set(removalIndexKey(share, m.Shard, file, m.Version), encodeEmpty())
}

// removalKeys are the two keys a removal's prune deletes: its record and
// its index entry. The entry goes with the prune, not with done, so a crash
// between the two still leaves recovery the prune to resume.
func removalKeys(share entity.ShareID, file entity.FileID, m entity.Removal) [][]byte {
	return [][]byte{removalKey(share, file, m.Version), removalIndexKey(share, m.Shard, file, m.Version)}
}

// UnfinishedRemovals lists the removals in one shard of a share that are not
// yet pruned, for a primary's recovery after a crash, from that shard's range
// of the unfinished-removal index: one key per removal, whatever the share's
// size, in pages, each with its record read in the page's own snapshot.
// Recovery resumes phase 2 of each not done and the prune of each done.
//
// The listing is in key order and starts after the entry of file at version
// after, whether or not that entry is still there: a zero version is before
// the file's first entry, and a zero file is the start of the shard.
//
// An entry whose record is missing or does not decode is listed with its
// error, its File and Version set, and the listing goes on, so one file's bad
// record hides no other file's removals (the prune deletes a record and its
// entry in one transaction, so none is expected). A key that does not decode
// is listed as entity.ErrRemovalKeyUnread, with no file, and the listing goes
// on past it too. Any other error names no file and ends the listing.
func (c Content) UnfinishedRemovals(
	ctx context.Context,
	share entity.ShareID,
	shard uint64,
	file entity.FileID,
	after entity.JournalVersion,
) iter.Seq2[UnfinishedRemoval, error] {
	prefix := keys.Uint64(shareKey(share, keys.SRr), shard)

	var start []byte
	if file != (entity.FileID{}) {
		start = removalIndexKey(share, shard, file, after)
	}

	listing := pagesBatch(
		ctx,
		c.s.kv,
		prefix,
		start,
		func(r kv.Reader, keys [][]byte, page []removalEntry) ([]removalEntry, error) {
			return readRemovalEntries(r, share, prefix, keys, page)
		},
	)

	return func(yield func(UnfinishedRemoval, error) bool) {
		for e, err := range listing {
			if err != nil {
				yield(UnfinishedRemoval{}, err)

				return
			}

			if !yield(e.removal, e.bad) {
				return
			}
		}
	}
}

// removalEntry is one entry of the unfinished-removal index with its record,
// or why the record cannot be read.
type removalEntry struct {
	removal UnfinishedRemoval
	bad     error
}

// readRemovalEntries is the entry of each index key of a page, its record read
// with the page's other records in one GetMany. An entry whose key does not
// decode carries ErrRemovalKeyUnread, and one whose record is missing or does
// not decode carries that error; the listing goes on past both. A store that
// fails the batch read ends the listing: it says nothing of any record.
func readRemovalEntries(r kv.Reader, share entity.ShareID, prefix []byte, keys [][]byte, page []removalEntry) ([]removalEntry, error) {
	records := make([][]byte, 0, len(keys))
	at := make([]int, 0, len(keys))

	for _, key := range keys {
		file, v, err := readRemovalIndexEntry(key[len(prefix):])
		if err != nil {
			page = append(page, removalEntry{bad: fmt.Errorf("%w: %w", entity.ErrRemovalKeyUnread, err)})

			continue
		}

		at = append(at, len(page))
		page = append(page, removalEntry{removal: UnfinishedRemoval{
			File:    file,
			Version: v,
		}})
		records = append(records, removalKey(share, file, v))
	}

	if len(records) == 0 {
		return page, nil
	}

	values, err := r.GetMany(records)
	if err != nil {
		return nil, err
	}

	for i, b := range values {
		e := &page[at[i]]
		if b == nil {
			e.bad = kv.ErrNotFound

			continue
		}

		m, err := decodeRemoval(e.removal.Version, b)
		if err != nil {
			e.bad = err

			continue
		}

		e.removal.Removal = m
	}

	return page, nil
}

// readRemovalIndexEntry is the file and version an unfinished-removal
// index key holds after its shard's prefix.
//
// decision: bytes past the version are left unread rather than refused:
// removalIndexKey is the index's one writer and puts none there. Refuse them
// if another key is ever written under a shard's prefix.
func readRemovalIndexEntry(b []byte) (entity.FileID, entity.JournalVersion, error) {
	id, rest, err := keys.ReadID(b, keys.IDLen)
	if err != nil {
		return entity.FileID{}, entity.JournalVersion{}, err
	}
	v, _, err := keys.ReadVersion(rest)
	return entity.FileID(id), v, err
}

// masks is a set of a file's removals, each hiding the refs, holes and
// overwrite records in its extent older than itself: those not yet done
// for a read or a write, every one not yet pruned for an offload commit.
type masks []entity.Removal

func masksOf(r kv.Reader, share entity.ShareID, file entity.FileID) (masks, error) {
	rs, err := removals(r, share, file)
	return slices.DeleteFunc(rs, func(m entity.Removal) bool { return m.Done }), err
}

// visible is the part of e that content at version v still holds: e less
// the extent of every removal not done that is newer than v.
func (ms masks) visible(v entity.JournalVersion, e entity.Extent) []entity.Extent {
	var cut []entity.Extent
	for _, m := range ms {
		if v.Less(m.Version) && m.Extent.Overlaps(e) {
			cut = append(cut, m.Extent)
		}
	}
	if len(cut) == 0 {
		return []entity.Extent{e}
	}
	return subtract(e, cut)
}

// masked reports a record wholly hidden: a hole or overwrite record of
// version v inside a newer removal's extent.
func (ms masks) masked(v entity.JournalVersion, e entity.Extent) bool {
	return len(ms.visible(v, e)) == 0
}

// owed reports whether h's bytes are owed back to Charged by whatever
// transaction drops or replaces it: the oldest removal not done that masks
// it is the one whose phase 1 saw it live, and that phase 1 charged it off
// with the rest of its extent when it had more holes than it reads. A newer
// removal's phase 1 saw it as absent, so it owes nothing for it.
func (ms masks) owed(h hole) bool {
	for _, m := range ms {
		if m.Masks(h.Version, h.Extent) {
			return m.HoleCredit
		}
	}
	return false
}

// holeSpan and ovSpan are how far below an offset a hole or an overwrite
// record over it may start: records of a kind overlap only while a removal
// masks some of them, and none is longer than the file's MaxSpan or
// MaxOverwrite.
func (ms masks) holeSpan(f entity.File) int64 { return ms.span(f.MaxSpan) }
func (ms masks) ovSpan(f entity.File) int64   { return ms.span(f.MaxOverwrite) }

// noHoles reports that f has no hole record: every byte below its size is
// charged, and no removal is pending, which may leave masked records behind.
// Its lookups then skip the hole records: filling a hole deletes its record,
// and a store may keep deleted keys a while and step over each, so a seek
// under a file written out of order reads up to every record it ever had.
//
// ponytail: a file that keeps one hole below the offset still pays for the
// deleted records between them. Have the store bound a seek over deleted
// keys if a sparse file written in small pieces shows in a profile.
func (ms masks) noHoles(f entity.File) bool { return len(ms) == 0 && f.Charged == f.Size }

func (ms masks) span(longest int64) int64 {
	if len(ms) == 0 {
		return 0
	}
	return max(1, longest)
}

// Remove applies phase 1 of a removal, after the file's pending existence
// below it; releasePhase1 says what a release's does. For a truncate or a
// deallocate, in one transaction it sets size for a truncate, cuts the at
// most two overwrite records crossing the extent's edges there, and the at
// most two holes for a truncate, makes a deallocated extent one hole at the
// removal's version joined with the holes at its edges, lowers Charged,
// advances applied, and writes the removal record, with the File's
// MaxOverwrite as its OvSpan, which masks the refs, holes and overwrite
// records inside the extent until Resume has dropped them. It writes no
// ref. A removal at or below applied is a no-op, so a replay is harmless.
// Both fences are read and written, so the removal conflicts with an
// offload commit and with an existence commit of the file.
//
// A truncate's or a deallocate's pending existence commits in phase 1's own
// transaction, so the removal waits on one store sync, not two (RFC 8 §8.1
// step 3). Existence that does not fit one batch's key budget commits in
// transactions of its own first, as a release's always does. A non-nil marks
// is written with the removal's phase 1, so a header-only removal record is
// proven synced before the removal it makes durable commits.
//
// decision: phase 1's few keys ride over the budget the existence commit
// fills, as Commit lets a single operation do: the budget bounds a batch, the
// backend's own limit is far above it. The engine holds the file's guard
// across a split commit, so nothing lands between it and phase 1, and a
// crash between them leaves the removal above applied for recovery to apply,
// as any uncommitted operation. A release keeps the split: its phase 1
// deletes under the file's streams and attributes, in proportion to them.
//
// decision: a deallocate's extent becomes a hole record at once, at the
// removal's version, rather than when phase 2 finishes: a write after the
// removal then splits that hole as it would any other, so the bytes it wrote
// are never covered by a merged hole phase 2 would leave.
//
// ponytail: lowering Charged reads every hole in the extent, untracked,
// which a truncate of a TRIM-fragmented file makes O(holes) reads though it
// still writes O(1) keys. Carry the bytes holes cover on the File when that
// read shows in the truncate profile.
func (e Existence) Remove(ctx context.Context, share entity.ShareID, file entity.FileID, epoch uint64, op RemoveOp, pending []PendingOp, marks *MarksWrite) error {
	if op.Kind != entity.RemoveTruncate && op.Kind != entity.RemoveDeallocate && op.Kind != entity.RemoveRelease {
		return merrs.NewInvalidArgumentError("Remove takes a truncate, a deallocate or a release")
	}
	if op.Kind == entity.RemoveRelease && len(pending) > 0 {
		// decision: a release asks its holders before it commits the file's
		// pending writes, so one a holder refuses leaves them uncommitted.
		// A holder arriving between this read and phase 1 still aborts the
		// release, after the writes committed; close that by committing them
		// inside phase 1's transaction if such aborts are seen.
		var refused bool
		if err := e.s.kv.View(ctx, func(r kv.Reader) (err error) {
			refused, err = held(r, share, file)
			return err
		}); err != nil {
			return err
		}
		if refused {
			return ErrHeld
		}
	}
	p := PendingExistence{Share: share, File: file, Epoch: epoch, Ops: pending}
	if op.Kind != entity.RemoveRelease {
		err := e.s.kv.Update(ctx, func(tx kv.Txn) error {
			budget := e.s.k
			if marks != nil {
				n, err := writeMarks(tx, *marks)
				if err != nil {
					return err
				}
				budget -= n
			}
			used := 0
			if len(pending) > 0 {
				var n int
				var err error
				n, used, err = commitExistence(tx, p, 0, budget, true)
				if ff, ok := err.(fileFailure); ok {
					return ff.err
				}
				if err != nil {
					return err
				}
				if n < len(pending) {
					return errSplit
				}
			}
			if used == 0 {
				tx.Freeing() // see below: client writes landing grow the store
			}
			return removePhase1(tx, share, file, epoch, op, e.s.k)
		})
		if !errors.Is(err, errSplit) {
			return err
		}
		// The split's first transaction aborted with the marks in it: the
		// pending commit writes them, and the last transaction carries none.
		if len(pending) > 0 {
			failed, err := e.Commit(ctx, []PendingExistence{p}, marks)
			if err != nil {
				return err
			}
			if err := failed[file]; err != nil {
				return err
			}
		}
		marks = nil
	} else if len(pending) > 0 {
		failed, err := e.Commit(ctx, []PendingExistence{p}, nil)
		if err != nil {
			return err
		}
		if err := failed[file]; err != nil {
			return err
		}
	}
	// decision: phase 1 is marked as freeing space, so a release, a truncate
	// and a deallocate still pass below a store's free-space floor and a
	// client deletes its way out of a full store. Each only frees: a release
	// drops the file's records, a truncate is taken for a removal only when it
	// cuts the file (one landing above the size sets it and writes a single
	// hole), and a deallocate turns data into one hole, so phase 1 writes the
	// fences, at most two cut overwrite records, at most two holes and the
	// removal record, a release a record per named stream. The pending
	// existence above is not marked: it lands client writes, which grow the
	// store. Overturn this if a removal's phase 1 comes to write in proportion
	// to the extent it removes.
	return e.s.kv.Update(ctx, func(tx kv.Txn) error {
		tx.Freeing()
		if marks != nil {
			if _, err := writeMarks(tx, *marks); err != nil {
				return err
			}
		}
		if op.Kind == entity.RemoveRelease {
			return releasePhase1(tx, share, file, epoch, op)
		}
		return removePhase1(tx, share, file, epoch, op, e.s.k)
	})
}

// errSplit aborts a phase 1 whose pending existence does not fit one
// transaction, for Remove to commit it in transactions of its own first.
var errSplit = errors.New("metadata: pending existence exceeds one transaction")

// noteRemoval records the newest removal's version and the lowest offset any
// removal of the file started at, for the unnamed-range sweep and metadata
// reconcile (RFC 28 §3.3, RFC 8 §2.5). A truncate-down, a deallocate below the
// old size and a clone's destination extent call it; a truncate up and a
// deallocate past the end do not.
func noteRemoval(f *entity.File, off int64, v entity.JournalVersion) {
	if f.RemovedThrough.IsZero() || off < f.RemovedFrom {
		f.RemovedFrom = off
	}
	f.RemovedThrough = entity.MaxVersion(f.RemovedThrough, v)
}

func removePhase1(tx kv.Txn, share entity.ShareID, file entity.FileID, epoch uint64, op RemoveOp, k int) error {
	if err := rewriteFences(tx, share, file, epoch); err != nil {
		return err
	}
	f, err := fileIn(tx, share, file)
	if err != nil {
		return err
	}
	if !f.Applied.Less(op.Version) {
		return nil // already applied
	}
	if err := destinationFree(tx, share, file); err != nil {
		return err
	}
	before := f
	ms, err := masksOf(tx, share, file)
	if err != nil {
		return err
	}
	ext := op.Extent
	wasSize := f.Size
	if op.Kind == entity.RemoveTruncate {
		if ext.Offset > f.Size {
			// A truncate the writer took for a removal can land above the
			// size, as when a failed sync window dropped a write it counted:
			// it sets the size whichever way, the gap a hole, removing nothing.
			h, back, err := mergedHole(tx, share, file, f, ms, entity.ExtentOf(f.Size, ext.Offset), op.Version, 0, entity.ExtentOf(0, entity.EndOfFile))
			if err != nil {
				return err
			}
			f.Charged += back
			f.MaxSpan = max(f.MaxSpan, h.Length)
		}
		ext = entity.ExtentOf(ext.Offset, entity.EndOfFile)
	}
	live := ext.Intersect(entity.Extent{Length: f.Size}) // the part below size
	credit := false
	if !live.IsEmpty() {
		var charged int64
		var err error
		if charged, credit, err = chargedIn(tx, share, file, f, ms, live, k, op.Kind == entity.RemoveDeallocate); err != nil {
			return err
		}
		f.Charged -= charged
		back, err := narrowStraddlers(tx, share, file, f, ms, live, op.Kind == entity.RemoveTruncate)
		if err != nil {
			return err
		}
		f.Charged += back
	}
	switch {
	case op.Kind == entity.RemoveTruncate:
		if ext.Offset < wasSize {
			noteRemoval(&f, ext.Offset, op.Version)
		}
		f.Size = ext.Offset
	case !live.IsEmpty():
		ext = live
		noteRemoval(&f, ext.Offset, op.Version)
		h, back, err := mergedHole(tx, share, file, f, ms, ext, op.Version, 0, entity.ExtentOf(0, entity.EndOfFile))
		if err != nil {
			return err
		}
		f.Charged += back
		f.MaxSpan = max(f.MaxSpan, h.Length)
	}
	was := f.Version
	f.Applied = op.Version
	if op.Suspend&entity.TimeModify == 0 {
		f.Modify = op.Time // its own time, as a write sets it (RFC 7 §9.5)
	}
	f.Change = later(f.Change, op.Time)
	f.Version = nextFileVersion(tx, entity.MaxVersion(f.Version, f.Applied))
	if err := putFile(tx, was, f); err != nil {
		return err
	}
	if err := chargeFile(tx, share, &before, &f); err != nil {
		return err
	}
	if live.IsEmpty() {
		return nil // a deallocate past the end of file removes nothing
	}
	m := entity.Removal{Version: op.Version, Extent: ext, Kind: op.Kind, Cursor: ext.Offset, OvSpan: f.MaxOverwrite, HoleCredit: credit, Shard: f.Shard}
	return putRemoval(tx, share, file, m)
}

// rewriteFences reads both of a file's fences, tracked, and writes them
// back, at epoch when the file has none: a removal conflicts with every
// commit of the file on either path.
func rewriteFences(tx kv.Txn, share entity.ShareID, file entity.FileID, epoch uint64) error {
	for _, key := range [][]byte{existenceFenceKey(share, file), offloadFenceKey(share, file)} {
		b, ok, err := get(tx, key)
		if err != nil {
			return err
		}
		if !ok {
			b = encodeFence(fence{Epoch: epoch})
		}
		if err := tx.Set(key, b); err != nil {
			return err
		}
	}
	return nil
}

// chargedIn is the bytes of e, below size, that the file is charged for:
// e less its visible holes. A masked hole lies past size, under a visible
// hole — the merged hole of the deallocate that masks it — or under data a
// later write put there, so none of it counts. A deallocate's extent is not
// free in itself: a write after its phase 1 may have filled part of it.
//
// It reads at most k holes. Past that it charges all of e less the inside
// parts of the holes at its edges, which phase 1 itself narrows or joins,
// and, for a deallocate (replaces), less the hole its merged hole's key
// replaces; none of those is left masked. It then reports credit: each
// masked hole's bytes are given back by whichever transaction drops or
// replaces it, so usage reads low, never high, until the removal is done.
//
// ponytail: up to k hole reads keep Charged exact for a file with fewer
// holes in the extent, and a TRIM-fragmented file reads low until its
// removal is done. Keep a hole-bytes total per fixed range of the file, which
// phase 1 could sum in O(1), when a quota decision is traced to usage reading
// low during a long removal.
func chargedIn(r kv.Reader, share entity.ShareID, file entity.FileID, f entity.File, ms masks, e entity.Extent, k int, replaces bool) (charged int64, credit bool, err error) {
	recs, more, err := recordsOver(r, holesPrefix(share, file), e.Offset, e.End(), ms.holeSpan(f), k, func(start int64, v []byte) (hole, int64, error) {
		h, err := decodeHole(start, v)
		return h, h.End(), err
	})
	if err != nil {
		return 0, false, err
	}
	if more {
		n := e.Length
		edges, err := edgeHoles(r, share, file, f, ms, e)
		if err != nil {
			return 0, false, err
		}
		atStart := false // the merged hole's key holds an edge hole it joins
		for _, h := range edges {
			n -= h.Intersect(e).Length
			atStart = atStart || !h.Lost && h.Offset <= e.Offset // no hole joins a lost run
		}
		if replaces && !atStart {
			if b, ok, err := get(r, holeKey(share, file, e.Offset)); err != nil {
				return 0, false, err
			} else if ok {
				h, err := decodeHole(e.Offset, b)
				if err != nil {
					return 0, false, err
				}
				if !ms.masked(h.Version, h.Extent) {
					n -= h.Intersect(e).Length
				}
			}
		}
		return n, true, nil
	}
	var free []entity.Extent
	for _, rec := range recs {
		if h := rec.value; !ms.masked(h.Version, h.Extent) {
			free = append(free, h.Extent)
		}
	}
	n := e.Length
	for _, x := range entity.MergeExtents(free) {
		n -= x.Intersect(e).Length
	}
	return n, false, nil
}

// narrowStraddlers cuts each visible overwrite record that crosses an edge
// of e in two at that edge, so every one is either inside e, and masked, or
// outside it: no later write or commit can then leave a piece of a masked
// record where phase 2 has already passed. When holes is set it narrows each
// visible hole crossing an edge to its parts outside e instead, leaving no
// masked piece inside: phase 1 counts that piece's bytes itself, so nothing
// owes them back later. That is at most two records of each kind, and back
// is the bytes owed for a masked hole a piece's key replaces. A deallocate
// joins its edge holes into its merged hole instead, all but a lost run,
// which no hole joins, so it narrows those whether or not holes is set.
func narrowStraddlers(tx kv.Txn, share entity.ShareID, file entity.FileID, f entity.File, ms masks, e entity.Extent, holes bool) (back int64, err error) {
	hs, err := edgeHoles(tx, share, file, f, ms, e)
	if err != nil {
		return 0, err
	}
	for _, h := range hs {
		if !holes && !h.Lost || !h.Overlaps(e) {
			continue // touches e, outside it already
		}
		if h.Offset >= e.Offset {
			if err := tx.Delete(holeKey(share, file, h.Offset)); err != nil {
				return 0, err
			}
		}
		for _, x := range []entity.Extent{entity.ExtentOf(h.Offset, min(h.End(), e.Offset)), entity.ExtentOf(max(h.Offset, e.End()), h.End())} {
			if x.Length <= 0 {
				continue
			}
			if x.Offset != h.Offset {
				b, err := replacedHole(tx, share, file, ms, x.Offset)
				if err != nil {
					return 0, err
				}
				back += b
			}
			piece := h
			piece.Extent = x
			if err := tx.Set(holeKey(share, file, x.Offset), encodeHole(piece)); err != nil {
				return 0, err
			}
		}
	}
	for _, edge := range []int64{e.Offset, e.End()} {
		if edge >= f.Size {
			continue
		}
		at := entity.Extent{Offset: edge, Length: 1}
		os, err := overwritesOver(tx, share, file, at, ms.ovSpan(f))
		if err != nil {
			return 0, err
		}
		for _, o := range os {
			if o.Offset >= edge || ms.masked(o.Version, o.Extent) {
				continue
			}
			for _, x := range []entity.Extent{entity.ExtentOf(o.Offset, edge), entity.ExtentOf(edge, o.End())} {
				piece := o
				piece.Extent = x
				if err := tx.Set(overwriteKey(share, file, x.Offset), encodeOverwrite(piece)); err != nil {
					return 0, err
				}
			}
		}
	}
	return back, nil
}

// mergedHole writes e as one hole at v — a deallocate's extent, or a
// source hole a clone's batch writes — joined with the visible holes that
// straddle or touch its edges, and deletes the keys of those it joined. They
// are at most two, read at the edges, so it costs O(1) however many holes
// lie inside e: those stay, masked, for phase 2 to drop. A hole another
// removal masks is never joined, and may touch the merged hole until that
// removal's phase 2 drops it. Only holes inside bound are joined: a clone's
// batches join none outside the clone's extent, which its last transaction
// joins. The merged hole's key replaces a masked hole starting there, and
// back is that hole's bytes when they are owed (see owed).
//
// ponytail: a deallocate's merged hole is born at cut 0, like every hole and
// overwrite record an existence commit writes, since no snapshot cut is
// recorded yet; a clone's batches pass the removal's cut. Pass the cut the
// transaction read when cuts land.
func mergedHole(tx kv.Txn, share entity.ShareID, file entity.FileID, f entity.File, ms masks, e entity.Extent, v entity.JournalVersion, born entity.SnapshotCut, bound entity.Extent) (m hole, back int64, err error) {
	m = hole{Extent: e, Version: v, Born: born}
	edges, err := edgeHoles(tx, share, file, f, ms, e)
	if err != nil {
		return hole{}, 0, err
	}
	joined := slices.DeleteFunc(edges, func(h hole) bool { return h.Lost || !bound.Contains(h.Extent) })
	for _, h := range joined {
		m.Extent = entity.ExtentOf(min(m.Offset, h.Offset), max(m.End(), h.End()))
	}
	own := false
	for _, h := range joined {
		if h.Offset == m.Offset {
			own = true
			continue // the merged hole's own key
		}
		if err := tx.Delete(holeKey(share, file, h.Offset)); err != nil {
			return hole{}, 0, err
		}
	}
	if !own {
		if back, err = replacedHole(tx, share, file, ms, m.Offset); err != nil {
			return hole{}, 0, err
		}
	}
	return m, back, tx.Set(holeKey(share, file, m.Offset), encodeHole(m))
}

// replacedHole is the bytes owed back for the masked hole a hole written at
// start replaces, if there is one: the transaction that replaces it gives
// them back.
func replacedHole(r kv.Reader, share entity.ShareID, file entity.FileID, ms masks, start int64) (int64, error) {
	b, ok, err := get(r, holeKey(share, file, start))
	if err != nil || !ok {
		return 0, err
	}
	h, err := decodeHole(start, b)
	if err != nil {
		return 0, err
	}
	if ms.masked(h.Version, h.Extent) && ms.owed(h) {
		return h.Length, nil
	}
	return 0, nil
}

// edgeHoles are the visible holes that straddle or touch e's edges, at most
// two, read at the edges: those a merged hole over e joins.
func edgeHoles(r kv.Reader, share entity.ShareID, file entity.FileID, f entity.File, ms masks, e entity.Extent) ([]hole, error) {
	var out []hole
	for _, at := range []entity.Extent{entity.ExtentOf(max(0, e.Offset-1), e.Offset+1), entity.ExtentOf(e.End()-1, e.End()+1)} {
		hs, err := holesOver(r, share, file, at, ms.holeSpan(f))
		if err != nil {
			return nil, err
		}
		for _, h := range hs {
			left := h.Offset < e.Offset && h.End() >= e.Offset
			right := h.End() > e.End() && h.Offset <= e.End()
			if !left && !right || ms.masked(h.Version, h.Extent) || slices.ContainsFunc(out, func(o hole) bool { return o.Offset == h.Offset }) {
				continue
			}
			out = append(out, h)
		}
	}
	return out, nil
}

// batchItemKeys is at most the keys one item a phase-2 batch reaches
// writes: a ref split in two is its drop, two puts and their reverse keys,
// its chunk record, and its block record with its trash entry when the
// chunk's count crosses zero; a hole or an overwrite record costs less.
const batchItemKeys = 10

// Resume runs phase 2 of every removal of the file not done, in version
// order, each in sub-transactions within the key budget from its cursor. A
// batch drops each ref inside the extent with newest below the removal's
// version and narrows one crossing an edge, splitting a ref that spans a
// deallocated extent; drops the holes and overwrite records inside the
// extent below that version; and advances the cursor. Phase 1 left no hole
// or overwrite record crossing an edge, so those it drops lie wholly inside.
// A clone's batches also adopt the source's carved refs over what they
// reached and write its holes there, each joined with a hole an earlier
// batch wrote, never past the extent; the source's records starting in a
// batch count toward its bound like the destination's. A clone's last batch
// deletes its open of the source. A deallocate's merged hole, written in
// phase 1, already holds every hole it touched. What a batch changes in
// Charged — the bytes of each hole it drops that are owed back, a clone's
// source holes — goes into the removal's charge, and no batch writes the
// File but the last (see finishRemoval). Content at or above the removal's
// version is never touched, so a re-run is harmless. advanced reports
// whether a batch committed before err: a run cut short that still moved a
// cursor.
//
// held names the clone whose source the caller holds, by the version of its
// removal, zero for none. A clone not done of any other version is refused with
// ErrCloneNotHeld before its first batch, those of the removals older than it
// kept: its source may have been released since, and a batch would copy
// whatever took its place.
//
// ponytail: nothing moves to history, because no snapshot cut is recorded
// yet, so a dropped ref is dated by nothing and an overwrite record is
// dropped whole with the batch that reaches its start, not narrowed for the
// next batch to date by. Date and move what a live cut sees here when cuts
// land.
func (c Content) Resume(
	ctx context.Context,
	share entity.ShareID,
	file entity.FileID,
	held entity.JournalVersion,
) (advanced bool, err error) {
	for {
		// A batch that never lands, as under a store that drops its writes,
		// leaves more set forever: the loop stops on cancel regardless.
		if err := ctx.Err(); err != nil {
			return advanced, err
		}
		frees, err := c.nextFrees(ctx, share, file)
		if err != nil {
			return advanced, err
		}
		var more bool
		var lost []entity.Extent
		err = c.s.kv.Update(ctx, func(tx kv.Txn) (err error) {
			if frees {
				tx.Freeing()
			}
			lost = lost[:0] // an attempt the store retries carries its refs again
			more, err = c.s.resumeBatch(tx, share, file, held, &lost)
			return err
		})
		if err != nil {
			return advanced, err
		}
		c.logLost(share, file, lost)
		if !more {
			return advanced, nil
		}
		advanced = true
	}
}

// logLost counts and logs at Error each extent of file a committed clone
// batch carried as Lost from a source ref whose chunk record is gone or names
// a deleted block, left uncarved: the destination reads a copy the journal
// holds there, else Lost. The fault is the source's, so a released
// destination's batch logs it too. It logs once per carried extent, however
// often the batch was retried: a ref two batches carry is two extents.
//
// decision: the count lives in the log line, a running count of the store's,
// as RFC 6 §10.2 names no series for this backstop, which a correct store
// never reaches. A batch whose commit landed though the store answered an
// error logs nothing for it. Withdraw it when RFC 6 names a series.
func (c Content) logLost(share entity.ShareID, file entity.FileID, lost []entity.Extent) {
	for _, x := range lost {
		n := c.s.lostCarried.Add(1)
		if c.log != nil {
			c.log.Error("a clone carried a source ref with no chunk as lost", "share", share, "file", file,
				"off", x.Offset, "len", x.Length, "lost", n)
		}
	}
}

// nextFrees reports whether the batch Resume runs next is of a removal that
// frees space, so its commit is marked as freeing it (Txn.Freeing).
//
// decision: a release's, a truncate's and a deallocate's batches are marked:
// each drops refs, holes and overwrite records and writes back the removal
// record and, in its last batch, the File, within the key budget. A clone's
// are not: they adopt the source's refs and write its holes, so they grow
// the store. The kind is read in a View before the batch, which a removal
// older than the one read cannot overtake, as a file's removals are made in
// version order. Overturn it if a batch's own transaction is made to carry
// the kind it will run, which drops the View.
func (c Content) nextFrees(ctx context.Context, share entity.ShareID, file entity.FileID) (bool, error) {
	var frees bool
	err := c.s.kv.View(ctx, func(r kv.Reader) error {
		ms, err := masksOf(r, share, file)
		frees = err == nil && len(ms) > 0 && ms[0].Kind != entity.RemoveClone
		return err
	})
	return frees, err
}

// resumeBatch runs one batch of the oldest removal not done, reporting
// whether any removal is left. A clone's batch appends to lost each
// destination extent it carries as Lost from a source ref with no chunk. A
// clone but the one at held is refused with ErrCloneNotHeld.
func (s *Store) resumeBatch(
	tx kv.Txn,
	share entity.ShareID,
	file entity.FileID,
	held entity.JournalVersion,
	lost *[]entity.Extent,
) (bool, error) {
	ms, err := masksOf(tx, share, file)
	if err != nil || len(ms) == 0 {
		return false, err
	}
	m := ms[0]
	if m.Kind == entity.RemoveClone && m.Version != held {
		return false, entity.ErrCloneNotHeld
	}
	if _, err := tx.Get(removalKey(share, file, m.Version)); err != nil {
		return false, err // tracked: two runners of one removal serialise
	}
	f, live, err := fileOrGone(tx, share, file)
	if err != nil {
		return false, err
	}
	kinds := 3 // refs, holes and overwrite records, up to n of each
	if m.Kind == entity.RemoveClone {
		kinds += 2 // and the source's refs a batch adopts and holes it writes
	}
	n := max(1, (s.k-4)/(kinds*batchItemKeys))
	from, end := m.Cursor, m.Extent.End()

	refs, refEnd, err := firstStarting(tx, refsPrefix(share, file), from, end, n, func(start int64, v []byte) (entity.ChunkRef, int64, error) {
		c, err := decodeRef(file, start, v)
		return c, c.End(), err
	})
	if err != nil {
		return false, err
	}
	holes, holeEnd, err := firstStarting(tx, holesPrefix(share, file), from, end, n, func(start int64, v []byte) (hole, int64, error) {
		h, err := decodeHole(start, v)
		return h, h.End(), err
	})
	if err != nil {
		return false, err
	}
	ovs, ovEnd, err := firstStarting(tx, overwritesPrefix(share, file), from, end, n, func(start int64, v []byte) (overwrite, int64, error) {
		o, err := decodeOverwrite(start, v)
		return o, o.End(), err
	})
	if err != nil {
		return false, err
	}
	batchEnd := min(refEnd, holeEnd, ovEnd)
	if sp := m.Clone; sp != nil {
		srcFrom := from - sp.DstOff + sp.SrcOff
		_, srcEnd, err := firstStarting(tx, refsPrefix(sp.SrcShare, sp.Src), srcFrom, sp.SrcOff+sp.Len, n, func(start int64, v []byte) (entity.ChunkRef, int64, error) {
			c, err := decodeRef(sp.Src, start, v)
			return c, c.End(), err
		})
		if err != nil {
			return false, err
		}
		_, srcHoleEnd, err := firstStarting(tx, holesPrefix(sp.SrcShare, sp.Src), srcFrom, sp.SrcOff+sp.Len, n, func(start int64, v []byte) (hole, int64, error) {
			h, err := decodeHole(start, v)
			return h, h.End(), err
		})
		if err != nil {
			return false, err
		}
		batchEnd = min(batchEnd, min(srcEnd, srcHoleEnd)-sp.SrcOff+sp.DstOff)
	}
	batch := entity.ExtentOf(from, batchEnd)
	reaches := func(start int64, e entity.Extent) bool {
		return e.Overlaps(m.Extent) && (start >= from && start < batchEnd || start < from && from == m.Extent.Offset)
	}

	nss, err := shareNamespacesOf(tx, share)
	if err != nil {
		return false, err
	}
	deltas := map[uint32]counts{}
	for _, rec := range refs {
		r := rec.value
		if !reaches(r.Offset, r.Extent()) || !r.Newest.Less(m.Version) {
			continue
		}
		ns, err := nss.namespace(r.NSGen)
		if err != nil {
			return false, err
		}
		if deltas[r.NSGen] == nil {
			deltas[r.NSGen] = counts{}
		}
		if err := cutRef(tx, ns, share, r, r.Extent().Intersect(m.Extent), deltas[r.NSGen], ms); err != nil {
			return false, err
		}
	}
	for _, rec := range holes {
		h := rec.value
		if reaches(h.Offset, h.Extent) && h.Version.Less(m.Version) && m.Extent.Contains(h.Extent) {
			if err := tx.Delete(holeKey(share, file, h.Offset)); err != nil {
				return false, err
			}
			if ms.owed(h) {
				m.Charge += h.Length // a phase 1 charged it off with the rest
			}
		}
	}
	for _, rec := range ovs {
		o := rec.value
		if reaches(o.Offset, o.Extent) && o.Version.Less(m.Version) && m.Extent.Contains(o.Extent) {
			if err := tx.Delete(overwriteKey(share, file, o.Offset)); err != nil {
				return false, err
			}
		}
	}
	if m.Kind == entity.RemoveClone {
		var dst *entity.File // a released destination takes no holes
		if live {
			dst = &f
		}
		if err := adopt(tx, share, file, dst, &m, batch, ms, nss, deltas, lost); err != nil {
			return false, err
		}
	}
	if err := applyDeltas(tx, nss, deltas); err != nil {
		return false, err
	}

	m.Cursor = batch.End()
	if m.Cursor >= end {
		m.Done = true
		if m.Kind == entity.RemoveClone {
			if err := dropCloneHold(tx, file, m); err != nil {
				return false, err
			}
		}
		if live {
			if err := finishRemoval(tx, share, f, ms[1:], m); err != nil {
				return false, err
			}
		}
	}
	if err := tx.Set(removalKey(share, file, m.Version), encodeRemoval(m)); err != nil {
		return false, err
	}
	return true, nil
}

// applyDeltas applies a batch's refcount changes, gathered per namespace
// generation, to each namespace's chunk and block records.
func applyDeltas(tx kv.Txn, nss shareNamespaces, deltas map[uint32]counts) error {
	for gen, d := range deltas {
		ns, err := nss.namespace(gen)
		if err != nil {
			return err
		}
		blocks := map[entity.BlockName]*entity.Block{}
		if err := applyCounts(tx, ns, d, blocks); err != nil {
			return err
		}
		if err := writeBlocks(tx, ns, blocks); err != nil {
			return err
		}
	}
	return nil
}

// finishRemoval is the one write of the File a removal's phase 2 makes, in
// the transaction that sets it done: it folds the charge the batches
// gathered into Charged and the usage, and for a clone joins the holes its
// batches wrote at the extent's edges with the destination's holes outside
// it, raising MaxSpan to the result. A writer busy elsewhere in the file
// then contends with one transaction per removal, not with every batch.
//
// decision: a removal whose file is released before it is done folds its
// charge nowhere, nor into the usage. The release took the file's Charged
// off the usage as it stood, low by every give-back still owed, and the
// usage was low by the same bytes, so the two cancel and the usage is exact
// without them. A release's own charge is always zero: no older removal is
// left not done when its batches run, and it sets no holeCredit itself.
// Revisit if a removal can run behind a newer one.
func finishRemoval(tx kv.Txn, share entity.ShareID, f entity.File, ms masks, m entity.Removal) error {
	before := f
	f.Charged += m.Charge
	if m.Kind == entity.RemoveClone {
		joined, err := joinCloneEdges(tx, share, &f, ms, m.Extent)
		if err != nil {
			return err
		}
		f.Charged += joined
	}
	if f.Charged == before.Charged && f.MaxSpan == before.MaxSpan {
		return nil
	}
	if err := putFile(tx, f.Version, f); err != nil {
		return err
	}
	return chargeFile(tx, share, &before, &f)
}

// joinCloneEdges joins a hole a clone's batches wrote at each edge of e
// with the visible destination hole outside it that it touches, raising
// f's MaxSpan to each joined hole, and reports the bytes owed back for a
// masked hole a joined hole's key replaced.
func joinCloneEdges(tx kv.Txn, share entity.ShareID, f *entity.File, ms masks, e entity.Extent) (int64, error) {
	var back int64
	done := map[int64]bool{}
	for _, at := range []entity.Extent{entity.ExtentOf(e.Offset, e.Offset+1), entity.ExtentOf(e.End()-1, e.End())} {
		hs, err := holesOver(tx, share, f.ID, at, max(1, f.MaxSpan))
		if err != nil {
			return 0, err
		}
		for _, h := range hs {
			if done[h.Offset] || h.Lost || !e.Contains(h.Extent) || ms.masked(h.Version, h.Extent) || h.Offset != e.Offset && h.End() != e.End() {
				continue
			}
			done[h.Offset] = true
			j, b, err := mergedHole(tx, share, f.ID, *f, ms, h.Extent, h.Version, h.Born, entity.ExtentOf(0, entity.EndOfFile))
			if err != nil {
				return 0, err
			}
			if j.Offset != h.Offset {
				if err := tx.Delete(holeKey(share, f.ID, h.Offset)); err != nil {
					return 0, err
				}
			}
			back += b
			f.MaxSpan = max(f.MaxSpan, j.Length)
		}
	}
	return back, nil
}

// fileOrGone reads a file's record, a released file reading as the zero
// File with ok false: its removal still runs to done.
func fileOrGone(r kv.Reader, share entity.ShareID, file entity.FileID) (entity.File, bool, error) {
	b, ok, err := get(r, fileKey(share, file))
	if err != nil || !ok {
		return entity.File{}, false, err
	}
	f, err := decodeFile(share, file, b)
	return f, err == nil, err
}

// firstStarting reads, in start order, the records under prefix that
// overlap [from, end) and start before the n+1th record starting at or
// after from, and reports where that one starts, end when there is none: a
// batch reaching up to there holds at most n records starting in it. The
// record crossing from is found with one seek. That is exact for phase 2:
// refs never overlap, and phase 1 cut every hole and overwrite record
// crossing the removal's edges, so none that a batch drops crosses its
// start, whatever masked records of other removals overlap.
func firstStarting[T any](r kv.Reader, prefix []byte, from, end int64, n int, decode func(start int64, v []byte) (T, int64, error)) ([]startedRecord[T], int64, error) {
	at := func(start int64) []byte { return keys.Uint64(slices.Clip(prefix), uint64(start)) }
	var out []startedRecord[T]
	if prev, ok, err := r.Before(prefix, at(from)); err != nil {
		return nil, 0, err
	} else if ok {
		start, err := startOf(prefix, prev.Key)
		if err != nil {
			return nil, 0, err
		}
		x, recEnd, err := decode(start, prev.Value)
		if err != nil {
			return nil, 0, err
		}
		if recEnd > from {
			out = append(out, startedRecord[T]{start, x})
		}
	}
	var after []byte // Scan resumes after its key
	if from > 0 {
		after = at(from - 1)
	}
	startingIn := 0
	for row, err := range r.Scan(prefix, after) {
		if err != nil {
			return nil, 0, err
		}
		start, err := startOf(prefix, row.Key)
		if err != nil {
			return nil, 0, err
		}
		if start >= end {
			break
		}
		if startingIn == n {
			return out, start, nil
		}
		startingIn++
		x, _, err := decode(start, row.Value)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, startedRecord[T]{start, x})
	}
	return out, end, nil
}

// shareNamespaces maps a share's namespace generations to namespaces.
func shareNamespacesOf(r kv.Reader, share entity.ShareID) (shareNamespaces, error) {
	b, ok, err := get(r, namespacesKey(share))
	if err != nil || !ok {
		return shareNamespaces{}, err
	}
	return decodeNamespaces(b)
}

func (n shareNamespaces) namespace(gen uint32) (entity.NamespaceID, error) {
	for _, g := range n.Namespaces {
		if g.Generation == gen {
			return g.Namespace, nil
		}
	}
	return entity.NamespaceID{}, fmt.Errorf("%w: no namespace at generation %d", ErrInconsistent, gen)
}

// PruneRemovals deletes the file's removals that are done and at or below
// atOrBelow, the lowest newest version of the file's offload passes in
// flight, or every done one when none is. It reads the offload fence,
// tracked, so a pass committing meanwhile orders against it. Pruning a
// released file's removal deletes the rest of its keys, its history apart,
// in batches of their own (pruneReleased).
func (c Content) PruneRemovals(ctx context.Context, share entity.ShareID, file entity.FileID, atOrBelow entity.JournalVersion) error {
	var released *entity.Removal
	err := c.s.kv.Update(ctx, func(tx kv.Txn) error {
		released = nil
		if _, _, err := get(tx, offloadFenceKey(share, file)); err != nil {
			return err
		}
		rs, err := removals(tx, share, file)
		if err != nil {
			return err
		}
		for _, m := range rs {
			if !m.Done || atOrBelow.Less(m.Version) {
				continue
			}
			if m.Kind == entity.RemoveRelease {
				released = &m
				return nil // the release is the file's last removal
			}
			for _, k := range removalKeys(share, file, m) {
				if err := tx.Delete(k); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil || released == nil {
		return err
	}
	return c.s.pruneReleased(ctx, share, file, *released)
}

// RemoveOp and UnfinishedRemoval are the metadata contract's.
type (
	RemoveOp          = entity.RemoveOp
	UnfinishedRemoval = entity.UnfinishedRemoval
)
