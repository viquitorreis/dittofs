package metadata

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
)

var (
	// ErrNoIntent is a commit of a block name with no put intent: it was
	// abandoned, or never recorded.
	ErrNoIntent = errors.New("metadata: put intent absent")
	// ErrInconsistent is a store that contradicts itself: a block record
	// already present for a freshly minted name, or a count about to go
	// negative.
	ErrInconsistent = errors.New("metadata: store inconsistent")
	// ErrNamespace is a commit for a file whose share does not count its
	// content in the block's namespace.
	ErrNamespace = errors.New("metadata: file not in the block's namespace")
)

// trashRetention is how long a retired block stays recoverable before the
// deleter may delete it.
//
// ponytail: fixed at the default; it is the setting gc.trash_retention once
// settings reach the content path.
const trashRetention = 48 * time.Hour

// ChunkAt is entity.ChunkAt, the metadata contract's.
type ChunkAt = entity.ChunkAt

// FileCommit is entity.FileCommit, the metadata contract's.
type FileCommit = entity.FileCommit

// BlockCommit is entity.BlockCommit, the metadata contract's.
type BlockCommit = entity.BlockCommit

// CommitResult is entity.CommitResult, the metadata contract's.
type CommitResult = entity.CommitResult

// Intend durably records a put intent for a freshly minted block name,
// before any put of it. Recording the same intent again succeeds, so a
// writer whose reply was lost can try again in place; a different intent,
// or any intent for a name with a block record, is refused, so a late
// duplicate cannot bring back an intent a commit or an abandon consumed.
func (c Content) Intend(ctx context.Context, ns entity.NamespaceID, name entity.BlockName, i Intent) error {
	rec := encodeIntent(i)
	return c.s.kv.Update(ctx, func(tx kv.Txn) error {
		// decision: the guard reads the block record, so it holds only while
		// one exists: Prune deletes a deleted block's record, and an abandon
		// that finds no intent yet writes none, so a late duplicate after
		// either records an intent again, which the shard's epoch then
		// supersedes. Neither leaves a live block's object deletable. Keep a
		// tombstone, or have an abandon always write its record, if an abandon
		// can run while a try of the same name is in flight.
		if _, ok, err := get(tx, blockKey(ns, name)); err != nil {
			return err
		} else if ok {
			return fmt.Errorf("%w: block %s already has a record", ErrInconsistent, name)
		}
		if have, ok, err := get(tx, intentKey(ns, name)); err != nil {
			return err
		} else if ok && bytes.Equal(have, rec) {
			return nil
		} else if ok {
			return fmt.Errorf("%w: a different intent for %s already recorded", ErrInconsistent, name)
		}
		return tx.Set(intentKey(ns, name), rec)
	})
}

// Commit records a stored block, in one transaction: it consumes the block
// name's put intent, creates the block record and a chunk record for every
// carried chunk that has none, and replaces each file's refs with the
// pass's, counting every chunk as its refs change. The first block to
// commit a chunk owns its record; a later carrier leaves it alone and its
// copy is dead weight here, unless the record names a retired or deleted
// block, which it then repoints to itself.
//
// A file's new ref replaces an existing one only with newer content: one
// whose newest version falls inside the existing ref's range is already
// committed and reported offloaded, and one older than the existing ref is
// refused. Each file's offload fence is read and written, so two commits of
// one file serialise whatever process runs them. A file that no longer has
// a record has been released, and its refs are dropped. The commit never
// touches size, times or an overwrite record: those are the write path's.
// A removal not yet pruned drops each part of a ref older than it, so a
// pass offered before a truncate cannot bring back what it removed.
//
// A commit with no Name is a zero-ref commit, of zero refs no block carries:
// it consumes no intent and writes no block or chunk record of its own,
// only those of the chunks its refs replace, and runs every per-file check
// and count change above. It carries no chunks, no
// encodings and no data ref.
//
// The commit writes at most K keys. It applies only the leading files whose
// keys fit K, with the block's own, counted from the refs each replaces now;
// the result names only those, and the journal offers the rest again. The
// block still records every chunk it carries, so a chunk only a file left out
// names keeps a record here, with no count, until a later carrier finds the
// block retired and takes it over.
//
// decision: a file left out at K, a file whose refs a removal hides and a
// released file are all absent from the result alike. The caller must keep
// an absent file dirty, so a file left out at K is offered again; a hidden
// or released one has nothing left to offer, and costs the caller one
// counted retry. Report the files left out at K apart when that retry
// starts to matter to the pipeline's backoff.
func (c Content) Commit(ctx context.Context, bc BlockCommit) (CommitResult, error) {
	var out CommitResult
	err := c.s.kv.Update(ctx, func(tx kv.Txn) (err error) {
		out, err = commitBlock(tx, bc, c.Budget())
		return err
	})
	return out, err
}

// Abandon is RFC 6 §7.6's abandonment of put intents in namespace ns, as
// Blocks.Abandon, so the engine's one content view holds it.
func (c Content) Abandon(ctx context.Context, ns entity.NamespaceID, names []entity.BlockName) error {
	return c.s.Blocks(ns).Abandon(ctx, names)
}

// counts is the refcount change a transaction makes per chunk.
type counts map[entity.ChunkHash]int64

func commitBlock(tx kv.Txn, bc BlockCommit, b Budget) (CommitResult, error) {
	ns, now := bc.Namespace, tx.Now()
	// The floor counts maxBlockMaterials key-record reads per commit, so a
	// block naming more would pass the budget it was planned within.
	materials := 0
	for _, e := range bc.Encodings {
		materials += len(e.Material)
	}
	if materials > maxBlockMaterials {
		return nil, fmt.Errorf("%w: block %s names %d materials, more than %d", ErrInconsistent, bc.Name, materials, maxBlockMaterials)
	}
	named := bc.Name != (entity.BlockName{})
	if !named {
		if len(bc.Chunks) > 0 {
			return nil, fmt.Errorf("%w: a zero-ref commit carries chunks", ErrInconsistent)
		}
		if len(bc.Encodings) > 0 {
			return nil, fmt.Errorf("%w: a zero-ref commit carries encodings", ErrInconsistent)
		}
		for _, fc := range bc.Files {
			for _, r := range fc.Refs {
				if !r.IsZeroRef() {
					return nil, fmt.Errorf("%w: a zero-ref commit carries a ref of chunk %s", ErrInconsistent, r.Chunk)
				}
			}
		}
	}
	// A block carries each chunk once: the engine never packs one twice, and
	// a repeat would count the chunk twice against the block's live count.
	seen := make(map[entity.ChunkHash]bool, len(bc.Chunks))
	for _, ch := range bc.Chunks {
		if seen[ch.Hash] {
			return nil, fmt.Errorf("%w: block %s carries chunk %s twice", ErrInconsistent, bc.Name, ch.Hash)
		}
		seen[ch.Hash] = true
	}
	if named {
		if _, ok, err := get(tx, intentKey(ns, bc.Name)); err != nil {
			return nil, err
		} else if !ok {
			return nil, ErrNoIntent
		}
		if _, ok, err := get(tx, blockKey(ns, bc.Name)); err != nil {
			return nil, err
		} else if ok {
			return nil, fmt.Errorf("%w: block %s already recorded", ErrInconsistent, bc.Name)
		}
	}
	n, err := fitting(tx, bc, b, named, seen)
	if err != nil {
		return nil, err
	}
	if named {
		if err := tx.Delete(intentKey(ns, bc.Name)); err != nil {
			return nil, err
		}
	}

	// Chunk records: create the missing, repoint those naming a block that
	// is gone or going.
	recs, state, err := chunksOf(tx, ns, bc.Chunks)
	if err != nil {
		return nil, err
	}
	owned := map[entity.ChunkHash]bool{}
	var preLive int64
	for i, ch := range bc.Chunks {
		rec, ok := recs[i].rec, recs[i].ok
		repoint := !ok
		if ok {
			st, err := state(rec.Block)
			if err != nil {
				return nil, err
			}
			repoint = st != entity.BlockLive
		}
		if repoint {
			// A repointed record keeps its count: refs naming the chunk read
			// this block's copy from now on, so they count toward its live.
			rec.Hash, rec.Block, rec.Position, rec.Length = ch.Hash, bc.Name, ch.Position, ch.Length
			rec.Stamp = newStamp()
			if err := tx.Set(chunkKey(ns, ch.Hash), encodeChunk(rec)); err != nil {
				return nil, err
			}
			owned[ch.Hash] = true
			if rec.Refcount > 0 {
				preLive++
			}
		}
	}

	delta := counts{}
	out := CommitResult{}
	for _, fc := range bc.Files[:n] {
		done, err := commitFile(tx, ns, fc, delta)
		if err != nil {
			return nil, err
		}
		if len(done) > 0 {
			out[fc.File] = done
		}
	}

	// The block record, with live counting the chunk records it owns that
	// any ref names.
	blocks := map[entity.BlockName]*entity.Block{}
	block := entity.Block{Name: bc.Name, Size: bc.Size, Live: preLive, Carried: make([]entity.Carried, len(bc.Chunks)), Encodings: bc.Encodings}
	for i, ch := range bc.Chunks {
		block.Carried[i] = entity.Carried{Hash: ch.Hash, Length: ch.Length}
	}
	if named {
		blocks[bc.Name] = &block
	}
	if err := applyCounts(tx, ns, delta, blocks); err != nil {
		return nil, err
	}
	if named && block.Live == 0 {
		// Born dead: every chunk adopted or every ref dropped. No later
		// count can reach it, so it is retired now; at once when no chunk
		// record names it, after the trash otherwise.
		block.State, block.NotBefore = entity.BlockRetired, now
		if len(owned) > 0 {
			block.NotBefore = now.Add(trashRetention)
		}
	}
	return out, writeBlocks(tx, ns, blocks)
}

// fitting is how many leading files of bc its commit applies: the most whose
// keys, with the block's own, fit K. It charges the block, each file's fence
// and new refs by the Budget's counts, and each cut what it writes, over the
// refs the file's refs replace now. While no removal is pending a cut
// charges no more than Replaced, so a plan made within K over every ref the
// commit meets still fits; a commit landed since the plan that split those
// refs leaves the files past K to a later pass. It only reads, since a
// kv.Txn cannot take back a write: the commit runs it before writing
// anything. A block whose own keys pass K is ErrLimits, and a file named
// twice ErrInconsistent.
//
// Every carried chunk's record may be written whichever files apply. A
// live file's ref charges its chunk's record in NewRef; one no applied ref
// names is charged a key of its own. A ref of a chunk the block does not
// carry is charged a key more: the block its record names may be
// resurrected, its GC index key deleted.
func fitting(tx kv.Txn, bc BlockCommit, b Budget, named bool, carried map[entity.ChunkHash]bool) (int, error) {
	unnamed := maps.Clone(carried)
	keys := len(unnamed) * chunkKeys
	if named {
		keys += b.Block
	}
	if keys > b.K {
		return 0, fmt.Errorf("%w: block %s's own %d keys pass K, %d", ErrLimits, bc.Name, keys, b.K)
	}
	files := make(map[entity.FileID]bool, len(bc.Files))
	for _, fc := range bc.Files {
		if files[fc.File] {
			return 0, fmt.Errorf("%w: a commit names file %s twice", ErrInconsistent, fc.File)
		}
		files[fc.File] = true
	}
	for i, fc := range bc.Files {
		// The carried chunks fc's refs adopt take back at most one key each.
		n, err := fileCost(tx, fc, b, b.K-keys+len(unnamed)*chunkKeys)
		if err != nil {
			return 0, err
		}
		if n > 0 {
			for _, r := range fc.Refs {
				switch {
				case unnamed[r.Chunk]:
					delete(unnamed, r.Chunk)
					n -= chunkKeys // already charged by its ref's NewRef
				case !r.IsZeroRef() && !carried[r.Chunk]:
					n += gcIndexKeys
				}
			}
		}
		if keys+n > b.K {
			return i, nil
		}
		keys += n
	}
	return len(bc.Files), nil
}

// fileCost bounds the keys commitFile writes for fc: the fence, NewRef per
// part of each ref a removal leaves visible, at least one, and per existing
// ref a part overlaps what replaceRefs does to it. A cut writes the chunk record,
// deletes the ref, keeps each visible piece outside the part, and retires
// the chunk's block when it keeps none; a ref left in place splits the new
// ref, one ref more at most. Existing refs are read as the commit starts and
// fc's refs walked in commitFile's order, so a later cut of a ref meets one
// piece per visible run inside the part. It returns once the charge passes
// limit; a released file writes none.
//
// ponytail: each cut keeping nothing is charged a retirement even when
// their chunks share one block, which the plan's Replaced also counts per
// ref, so a commit over many refs of one block is charged a retirement per
// ref. Charge one retirement per block when such files are seen held back.
func fileCost(tx kv.Txn, fc FileCommit, b Budget, limit int) (int, error) {
	if _, live, err := get(tx, fileKey(fc.Share, fc.File)); err != nil || !live {
		return 0, err
	}
	rms, err := removals(tx, fc.Share, fc.File)
	if err != nil {
		return 0, err
	}
	all := masks(rms)
	n := b.File
	cut := map[int64]bool{} // the existing refs, by offset, an earlier part cut
	refs := slices.SortedFunc(slices.Values(fc.Refs), byOffset)
	for _, nr := range refs {
		parts := all.visible(nr.Newest, nr.Extent())
		n += b.NewRef * max(1, len(parts))
		for _, part := range parts {
			if n > limit {
				return n, nil
			}
			// Every existing ref charges refKeys at least, so
			// (limit-n)/refKeys+1 of them already pass limit.
			existing, err := refsOverAtMost(tx, fc.Share, fc.File, part, (limit-n)/refKeys+1)
			if err != nil {
				return 0, err
			}
			for _, e := range existing {
				if !e.Newest.Less(nr.Newest) {
					n += refKeys
					continue
				}
				over := e.Extent().Intersect(part)
				deleted := 1
				if cut[e.Offset] {
					deleted = max(1, len(all.visible(e.Newest, over)))
				}
				cut[e.Offset] = true
				kept := 0
				for _, side := range subtract(e.Extent(), []entity.Extent{over}) {
					kept += len(all.visible(e.Newest, side))
				}
				n += chunkKeys + refKeys*(deleted+kept)
				// decision: a later cut is charged the retirement only when
				// the ref keeps nothing outside the part. If it retires the
				// block otherwise, it kept none of the pieces it was charged
				// for, refKeys each, and those keys pay for it, with the chunk
				// record the first cut already wrote. Redo this when a cut
				// writes more.
				if kept == 0 {
					n += retireKeys
				}
			}
		}
	}
	return n, nil
}

// storedChunk is a chunk record as the snapshot holds it, ok false when
// there is none.
type storedChunk struct {
	rec chunkRecord
	ok  bool
}

// chunksOf reads the records of chunks in one batch, and the blocks those
// name in a second: on a remote store each read is a round trip. state
// answers a block's state from that batch, reading one it doesn't hold.
func chunksOf(tx kv.Txn, ns entity.NamespaceID, chunks []ChunkAt) ([]storedChunk, func(entity.BlockName) (entity.BlockState, error), error) {
	ks := make([][]byte, len(chunks))
	for i, ch := range chunks {
		ks[i] = chunkKey(ns, ch.Hash)
	}
	stored, err := tx.GetMany(ks)
	if err != nil {
		return nil, nil, err
	}
	recs := make([]storedChunk, len(chunks))
	at := map[entity.BlockName]int{}
	var bks [][]byte
	for i, b := range stored {
		if b == nil {
			continue
		}
		if recs[i].rec, err = decodeChunk(chunks[i].Hash, b); err != nil {
			return nil, nil, err
		}
		recs[i].ok = true
		if _, seen := at[recs[i].rec.Block]; !seen {
			at[recs[i].rec.Block] = len(bks)
			bks = append(bks, blockKey(ns, recs[i].rec.Block))
		}
	}
	blocks, err := tx.GetMany(bks)
	if err != nil {
		return nil, nil, err
	}
	state := func(name entity.BlockName) (entity.BlockState, error) {
		i, held := at[name]
		if !held {
			return blockState(tx, ns, name)
		}
		if blocks[i] == nil {
			return entity.BlockDeleted, nil // pruned: gone
		}
		blk, err := decodeBlock(name, blocks[i])
		return blk.State, err
	}
	return recs, state, nil
}

func blockState(r kv.Reader, ns entity.NamespaceID, name entity.BlockName) (entity.BlockState, error) {
	b, ok, err := get(r, blockKey(ns, name))
	if err != nil {
		return 0, err
	}
	if !ok {
		return entity.BlockDeleted, nil // pruned: gone
	}
	blk, err := decodeBlock(name, b)
	return blk.State, err
}

// commitFile applies one file's refs and returns the extents now offloaded.
func commitFile(tx kv.Txn, ns entity.NamespaceID, fc FileCommit, delta counts) ([]entity.Extent, error) {
	share, file := fc.Share, fc.File
	gen, err := generationOf(tx, share, ns)
	if err != nil {
		return nil, err
	}
	// The offload fence: read and rewritten, so commits of one file
	// serialise on it. On a single node its epoch is not compared. A file
	// with no record has been released: its refs are dropped, and nothing
	// is written for it, the fence included, so no key outlives it. The
	// fence read still conflicts with the release that deletes it.
	fkey := offloadFenceKey(share, file)
	fb, ok, err := get(tx, fkey)
	if err != nil {
		return nil, err
	}
	if _, live, err := get(tx, fileKey(share, file)); err != nil || !live {
		return nil, err
	}
	fv := encodeFence(fence{Epoch: fc.Epoch})
	if ok {
		fv = fb
	}
	// Written even unchanged: the engine's self-fence counts a commit that
	// reports an extent as one that wrote.
	if err := tx.Set(fkey, fv); err != nil {
		return nil, err
	}

	// Every removal not yet pruned drops the parts of a ref older than it:
	// its scan is untracked, since every removal writes the fence read above.
	rms, err := removals(tx, share, file)
	if err != nil {
		return nil, err
	}
	all := masks(rms)
	refs := slices.Clone(fc.Refs)
	slices.SortFunc(refs, byOffset)
	var done []entity.Extent
	for i, nr := range refs {
		if nr.Length <= 0 || (i > 0 && refs[i-1].End() > nr.Offset) {
			return nil, fmt.Errorf("%w: a commit's refs overlap or are empty", ErrInconsistent)
		}
		nr.File, nr.NSGen, nr.Died = file, gen, 0
		for _, part := range all.visible(nr.Newest, nr.Extent()) {
			applied, err := replaceRefs(tx, ns, share, nr.Clip(part), delta, all)
			if err != nil {
				return nil, err
			}
			done = append(done, applied...)
		}
	}
	return entity.MergeExtents(done), nil
}

func byOffset(a, b entity.ChunkRef) int { return cmp.Compare(a.Offset, b.Offset) }

// generationOf is the generation the share counts its content in ns under.
func generationOf(r kv.Reader, share entity.ShareID, ns entity.NamespaceID) (uint32, error) {
	b, ok, err := get(r, namespacesKey(share))
	if err != nil {
		return 0, err
	}
	if ok {
		nss, err := decodeNamespaces(b)
		if err != nil {
			return 0, err
		}
		for _, g := range nss.Namespaces {
			if g.Namespace == ns {
				return g.Generation, nil
			}
		}
	}
	return 0, ErrNamespace
}

// replaceRefs writes nr over the file's refs by the version table: over an
// existing ref with older content it replaces the overlapped part; where the
// existing ref's versions include nr's newest, that part is already
// committed; where the existing ref is newer, that part of nr is refused.
// It returns the extents of nr now offloaded.
//
// ponytail: each ref the commit writes looks up the refs it overlaps with
// its own seek and scan, so a 64-chunk block opens 128 iterators, about 8 ms
// a commit on Badger in memory against the 5 ms p99 target, and fileCost
// has already looked up the same refs once to charge the file. Read the refs
// over the whole commit's extent once per file, charge and replace them
// from that one view, when the offload benchmark is gated, or when writes
// to a block's files are seen to wait on the guards the commit holds
// meanwhile (about 130 ms at the 1024-chunk cap).
func replaceRefs(tx kv.Txn, ns entity.NamespaceID, share entity.ShareID, nr entity.ChunkRef, delta counts, ms masks) ([]entity.Extent, error) {
	existing, err := refsOver(tx, share, nr.File, nr.Extent())
	if err != nil {
		return nil, err
	}
	var write, committed []entity.Extent // parts of nr
	cursor := nr.Offset
	for _, e := range existing {
		over := e.Extent().Intersect(nr.Extent())
		if over.Offset > cursor {
			write = append(write, entity.ExtentOf(cursor, over.Offset))
		}
		switch {
		case e.Newest.Less(nr.Newest):
			write = append(write, over)
			if err := cutRef(tx, ns, share, e, over, delta, ms); err != nil {
				return nil, err
			}
		case !nr.Newest.Less(e.Oldest):
			committed = append(committed, over)
		default:
			// Older than what is there: refused as live.
		}
		cursor = over.End()
	}
	if cursor < nr.End() {
		write = append(write, entity.ExtentOf(cursor, nr.End()))
	}
	for _, w := range entity.MergeExtents(write) {
		if err := putRef(tx, ns, share, nr.Clip(w), delta); err != nil {
			return nil, err
		}
	}
	return entity.MergeExtents(append(write, committed...)), nil
}

// cutRef removes the part over of an existing ref, keeping what lies on
// either side as refs of their own, less what a removal of ms hides: a
// masked piece kept behind a removal's cursor would never be dropped.
//
// fileCost charges what this writes: change both together.
func cutRef(tx kv.Txn, ns entity.NamespaceID, share entity.ShareID, e entity.ChunkRef, over entity.Extent, delta counts, ms masks) error {
	if err := dropRef(tx, ns, share, e, delta); err != nil {
		return err
	}
	for _, side := range subtract(e.Extent(), []entity.Extent{over}) {
		for _, keep := range ms.visible(e.Newest, side) {
			if err := putRef(tx, ns, share, e.Clip(keep), delta); err != nil {
				return err
			}
		}
	}
	return nil
}

// putRef writes a ref with its reverse key and counts its chunk. A zero ref
// names no chunk, so it has neither.
func putRef(tx kv.Txn, ns entity.NamespaceID, share entity.ShareID, c entity.ChunkRef, delta counts) error {
	if err := tx.Set(refKey(share, c.File, c.Offset), encodeRef(c)); err != nil {
		return err
	}
	if c.IsZeroRef() {
		return nil
	}
	delta[c.Chunk]++
	return tx.Set(reverseKey(ns, c.Chunk, share, c.File, c.Offset, 0), encodeEmpty())
}

func dropRef(tx kv.Txn, ns entity.NamespaceID, share entity.ShareID, c entity.ChunkRef, delta counts) error {
	if err := tx.Delete(refKey(share, c.File, c.Offset)); err != nil {
		return err
	}
	if c.IsZeroRef() {
		return nil
	}
	delta[c.Chunk]--
	return tx.Delete(reverseKey(ns, c.Chunk, share, c.File, c.Offset, 0))
}

// applyCounts applies refcount changes to their chunk records, stamping
// each, and moves the live count of the block a chunk names whenever its
// count crosses zero. blocks holds the block records already loaded, the
// committing one included; it gains any other it touches.
func applyCounts(tx kv.Txn, ns entity.NamespaceID, delta counts, blocks map[entity.BlockName]*entity.Block) error {
	hashes := make([]entity.ChunkHash, 0, len(delta))
	ks := make([][]byte, 0, len(delta))
	for h := range delta {
		hashes = append(hashes, h)
		ks = append(ks, chunkKey(ns, h))
	}
	stored, err := tx.GetMany(ks)
	if err != nil {
		return err
	}
	for i, h := range hashes {
		d, b, ok := delta[h], stored[i], stored[i] != nil
		if !ok {
			if d > 0 {
				return fmt.Errorf("%w: a ref names chunk %s, which has no record", ErrInconsistent, h)
			}
			continue // dropping a ref whose chunk is gone: the content was already lost
		}
		rec, err := decodeChunk(h, b)
		if err != nil {
			return err
		}
		before := rec.Refcount
		rec.Refcount += d
		if rec.Refcount < 0 {
			return fmt.Errorf("%w: refcount of %s below zero", ErrInconsistent, h)
		}
		rec.Stamp = newStamp()
		if err := tx.Set(chunkKey(ns, h), encodeChunk(rec)); err != nil {
			return err
		}
		if (before == 0) == (rec.Refcount == 0) {
			continue
		}
		blk, err := loadBlock(tx, ns, rec.Block, blocks)
		if err != nil {
			return err
		}
		if rec.Refcount == 0 {
			blk.Live--
		} else {
			blk.Live++
		}
		if blk.Live < 0 {
			return fmt.Errorf("%w: live of block %s below zero", ErrInconsistent, rec.Block)
		}
	}
	return nil
}

func loadBlock(r kv.Reader, ns entity.NamespaceID, name entity.BlockName, blocks map[entity.BlockName]*entity.Block) (*entity.Block, error) {
	if b, ok := blocks[name]; ok {
		return b, nil
	}
	v, err := r.Get(blockKey(ns, name))
	if err != nil {
		return nil, fmt.Errorf("%w: chunk names block %s: %v", ErrInconsistent, name, err)
	}
	b, err := decodeBlock(name, v)
	if err != nil {
		return nil, err
	}
	blocks[name] = &b
	return &b, nil
}

// writeBlocks writes the block records a transaction changed. A block whose
// live count reached zero is retired, with its trash entry; one that left
// zero while retired is resurrected.
func writeBlocks(tx kv.Txn, ns entity.NamespaceID, blocks map[entity.BlockName]*entity.Block) error {
	now := tx.Now()
	names := make([]entity.BlockName, 0, len(blocks))
	ks := make([][]byte, 0, len(blocks))
	for name := range blocks {
		names = append(names, name)
		ks = append(ks, blockKey(ns, name))
	}
	stored, err := tx.GetMany(ks)
	if err != nil {
		return err
	}
	for i, name := range names {
		b, v, existed := blocks[name], stored[i], stored[i] != nil
		var was entity.Block
		if existed {
			if was, err = decodeBlock(name, v); err != nil {
				return err
			}
		}
		switch {
		case b.Live == 0 && b.State == entity.BlockLive && existed:
			b.State, b.NotBefore = entity.BlockRetired, now.Add(trashRetention)
		case b.Live > 0 && b.State == entity.BlockRetired:
			b.State, b.NotBefore = entity.BlockLive, time.Time{}
		}
		if was.State == entity.BlockRetired && existed {
			if err := tx.Delete(retiredKey(ns, was.NotBefore, name)); err != nil {
				return err
			}
		}
		if b.State == entity.BlockRetired {
			if err := tx.Set(retiredKey(ns, b.NotBefore, name), encodeEmpty()); err != nil {
				return err
			}
		}

		if !existed {
			if err := newBlockRecord(tx, ns, *b); err != nil {
				return err
			}

			continue
		}
		if err := tx.Set(blockKey(ns, name), encodeBlock(*b)); err != nil {
			return err
		}
	}
	return nil
}

func newStamp() uint64 {
	var b [8]byte
	rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}
