package metadata

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// Check verifies, in one read transaction, the invariants the store keeps
// between records rather than within one, and returns every one that does
// not hold, joined:
//
//   - every chunk's refcount equals its reverse keys and the refs naming it,
//     and a block is live exactly while a referenced chunk record names it;
//   - the version index holds one entry per file at its stored Version, one
//     per directory time delta and one per released file not yet pruned,
//     and nothing else;
//   - each share's usage, folded totals and unfolded deltas, equals what its
//     files' Charged and count say, for the share, every principal and
//     every project;
//   - a file whose Charged is its Size, with no removal pending, has no hole
//     record, since its lookups then read none;
//   - every durable open has exactly one entry in its share's durable-open
//     index, in whichever shard, and every entry names an open;
//   - each namespace's census, totals and unfolded deltas, equals what its
//     block records' encodings name, entry by entry;
//   - every entry names a file, every file's Nlink is the entries naming it,
//     a directory's one entry is in its Parent, and a file with no entry is
//     a share's root, a named stream its file links, or held by a pending
//     release.
//
// Tests end with it, and so can a crash-recovery check.
//
// ponytail: one transaction over the whole store, its maps in memory. Page
// it per share and namespace when a store outgrows a test or a repair tool's
// patience.
func (s *Store) Check(ctx context.Context) error {
	var errs []error
	report := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	err := s.kv.View(ctx, func(r kv.Reader) error {
		errs = nil
		type chunkAt struct {
			ns entity.NamespaceID
			h  entity.ChunkHash
		}
		refs := map[chunkAt]int64{}
		nss := map[entity.ShareID]shareNamespaces{}
		floor := map[entity.ShareID]map[string]bool{}
		files := map[entity.ShareID]*usageDelta{}
		type openAt struct {
			file entity.FileID
			id   uint64
		}
		opens := map[entity.ShareID]map[openAt]bool{}
		type fileAt struct {
			share entity.ShareID
			id    entity.FileID
		}
		nodes := map[fileAt]entity.File{}
		named := map[fileAt][]entity.FileID{} // each file to the directories whose entries name it
		linked := map[fileAt]entity.FileID{}  // each named stream to the file linking it
		pending := map[fileAt]bool{}          // pending releases
		holed := map[fileAt]bool{}            // files with a hole record
		for row, err := range r.Scan([]byte{keys.KindF}, nil) {
			if err != nil {
				return err
			}
			k := row.Key[1:]
			if len(k) < 2*keys.IDLen {
				return fmt.Errorf("%w: file key %x", errMalformed, row.Key)
			}
			share, id, sub := entity.ShareID(k[:keys.IDLen]), entity.FileID(k[keys.IDLen:2*keys.IDLen]), k[2*keys.IDLen:]
			if floor[share] == nil {
				floor[share], files[share], opens[share] = map[string]bool{}, &usageDelta{}, map[openAt]bool{}
			}
			switch {
			case len(sub) == 0:
				f, err := decodeFile(share, id, row.Value)
				if err != nil {
					return err
				}
				floor[share][string(floorKey(share, id, f.Version))] = true
				files[share].charge(f, f.Charged, 1)
				nodes[fileAt{share, id}] = f
			case sub[0] == keys.FH:
				holed[fileAt{share, id}] = true
			case sub[0] == keys.FE:
				e, err := decodeEntry(id, row.Value)
				if err != nil {
					return err
				}
				at := fileAt{share, e.Child}
				named[at] = append(named[at], id)
			case len(sub) == 1+keys.IDLen && sub[0] == keys.FS:
				linked[fileAt{share, entity.FileID(sub[1:])}] = id
			case len(sub) == 1 && sub[0] == keys.FRel:
				pending[fileAt{share, id}] = true
			case sub[0] == keys.FT:
				d, err := decodeDelta(row.Value)
				if err != nil {
					return err
				}
				floor[share][string(deltaFloorKey(share, id, d.Version, [32]byte(sub[1:])))] = true
			case sub[0] == keys.FRm:
				v, _, err := keys.ReadVersion(sub[1:])
				if err != nil {
					return err
				}
				if m, err := decodeRemoval(v, row.Value); err == nil && m.Kind == entity.RemoveRelease {
					floor[share][string(floorKey(share, id, m.FileVersion))] = true
				}
			case len(sub) == 9 && sub[0] == keys.FOp: // an open, not a lock beneath it
				opens[share][openAt{id, binary.BigEndian.Uint64(sub[1:])}] = true
			case len(sub) == 9 && sub[0] == keys.FRef:
				c, err := decodeRef(id, 0, row.Value)
				if err != nil {
					return err
				}
				if c.IsZeroRef() {
					continue
				}
				n, ok := nss[share]
				if !ok {
					if n, err = shareNamespacesOf(r, share); err != nil {
						return err
					}
					nss[share] = n
				}
				ns, err := n.namespace(c.NSGen)
				if err != nil {
					return err
				}
				refs[chunkAt{ns, c.Chunk}]++
			}
		}

		live := map[entity.NamespaceID]map[entity.BlockName]int64{}
		for row, err := range r.Scan([]byte{keys.KindC}, nil) {
			if err != nil {
				return err
			}
			k := row.Key[1:]
			ns, h := entity.NamespaceID(k[:keys.IDLen]), entity.ChunkHash(k[keys.IDLen:])
			rec, err := decodeChunk(h, row.Value)
			if err != nil {
				return err
			}
			n, err := countReverse(r, ns, h)
			if err != nil {
				return err
			}
			if want := refs[chunkAt{ns, h}]; rec.Refcount != n || rec.Refcount != want {
				report("chunk %x in %x: refcount %d, reverse keys %d, refs %d", h, ns, rec.Refcount, n, want)
			}
			if rec.Refcount > 0 {
				if live[ns] == nil {
					live[ns] = map[entity.BlockName]int64{}
				}
				live[ns][rec.Block]++
			}
		}

		encodings := map[entity.NamespaceID]map[censusEntry]int64{}

		for row, err := range r.Scan([]byte{keys.KindB}, nil) {
			if err != nil {
				return err
			}
			k := row.Key[1:]
			ns, name := entity.NamespaceID(k[:keys.IDLen]), entity.BlockName(k[keys.IDLen:])
			blk, err := decodeBlock(name, row.Value)
			if err != nil {
				return err
			}
			if blk.Live != live[ns][name] {
				report("block %x in %x: live %d, referenced chunk records %d", name, ns, blk.Live, live[ns][name])
			}
			if (blk.Live == 0) != (blk.State != entity.BlockLive) {
				report("block %x in %x: live %d in state %v", name, ns, blk.Live, blk.State)
			}

			if encodings[ns] == nil {
				encodings[ns] = map[censusEntry]int64{}
			}

			for _, e := range censusEntries(blk.Encodings) {
				encodings[ns][e]++
			}
		}

		if err := checkCensus(r, encodings, report); err != nil {
			return err
		}

		for at := range holed {
			ms, err := masksOf(r, at.share, at.id)
			if err != nil {
				return err
			}
			if f, ok := nodes[at]; ok && ms.noHoles(f) {
				report("share %s: file %s has a hole record, but is charged all its %d bytes", at.share, at.id, f.Size)
			}
		}
		for at, dirs := range named {
			if _, ok := nodes[at]; !ok {
				report("share %s: entries in %v name file %s, which does not exist", at.share, dirs, at.id)
			}
		}
		for at, f := range nodes {
			dirs := named[at]
			if int(f.Nlink) != len(dirs) {
				report("share %s: file %s has Nlink %d, %d entries name it", at.share, at.id, f.Nlink, len(dirs))
			}
			if f.IsDir() && len(dirs) == 1 && dirs[0] != f.Parent {
				report("share %s: directory %s has Parent %s, its entry is in %s", at.share, at.id, f.Parent, dirs[0])
			}
			// decision: an open alone does not excuse a file with no entry.
			// The unlink that takes the last entry writes the pending release
			// in the same transaction, and a release refuses a file without
			// one, so such a file is never released, open or not. Overturned if
			// a path ever drops the pending release while an open still holds it.
			if f.Nlink == 0 && len(dirs) == 0 && !f.IsRoot() && (!f.IsStream() || linked[at] != f.StreamOf) && !pending[at] {
				report("share %s: file %s has no entry and no pending release", at.share, at.id)
			}
		}

		for share, want := range floor {
			got := 0
			for row, err := range r.Scan(shareKey(share, keys.SVf), nil) {
				if err != nil {
					return err
				}
				got++
				if !want[string(row.Key)] {
					report("share %s: stray version-index entry %x", share, row.Key)
				}
			}
			if got != len(want) {
				report("share %s: %d version-index entries, want %d", share, got, len(want))
			}
		}

		for share, want := range opens {
			pre := shareKey(share, keys.SDo)
			seen := map[openAt]int{}
			for row, err := range r.Scan(pre, nil) {
				if err != nil {
					return err
				}
				k := row.Key[len(pre):]
				if len(k) != 8+keys.IDLen+8 {
					return fmt.Errorf("%w: durable-open index key %x", errMalformed, row.Key)
				}
				at := openAt{entity.FileID(k[8 : 8+keys.IDLen]), binary.BigEndian.Uint64(k[8+keys.IDLen:])}
				seen[at]++
				if !want[at] {
					report("share %s: durable-open index names open %d of %s, which has no record", share, at.id, at.file)
				}
			}
			for at := range want {
				if n := seen[at]; n != 1 {
					report("share %s: open %d of %s has %d durable-open index entries, want 1", share, at.id, at.file, n)
				}
			}
		}

		for share, want := range files {
			got, err := usageIn(r, share)
			if err != nil {
				return err
			}
			if got.Share != want.Share {
				report("share %s: usage %+v, files say %+v", share, got.Share, want.Share)
			}
			if g, w := nonzero(got.Principals), nonzero(want.Principals); !maps.Equal(g, w) {
				report("share %s: principal usage %v, files say %v", share, g, w)
			}
			if g, w := nonzero(got.Projects), nonzero(want.Projects); !maps.Equal(g, w) {
				report("share %s: project usage %v, files say %v", share, g, w)
			}
		}
		return nil
	})
	return errors.Join(append(errs, err)...)
}

// nonzero is m without its zero entries, which a fold may leave.
func nonzero[K comparable](m map[K]entity.Usage) map[K]entity.Usage {
	out := maps.Clone(m)
	maps.DeleteFunc(out, func(_ K, u entity.Usage) bool { return u == entity.Usage{} })
	return out
}
