package metadatatest

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/codec"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// refRecordV1 is the version of the ref record DropRefs reads: the store's
// ref codec, whose first field is the chunk's hash.
const refRecordV1 = 1

// DropRefs deletes every ref of file, whose chunks are counted in ns, behind
// s, and leaves the counts of their chunks right: file reads as not yet
// offloaded, and its File record, holes and overwrite records stay. db is
// the kv.KV under s.
//
// It refuses a file with no ref or with a history ref, before it changes
// anything, a ref committed to the file meanwhile, and a ref the store does
// not replace whole, such as one a removal two or more versions newer, still
// pending, hides. A zero ref committed meanwhile at a dropped ref's offset
// goes with the others.
// After an error some refs may already be zero refs, which name no chunk, one
// hidden in part only over what is left in sight, and after a failed last
// transaction their keys may be gone. The counts are right in each case.
//
// decision: no store call deletes a ref and keeps the file's content, so
// each ref is first replaced by a zero ref through a commit, which gives its
// chunk's count back, and the zero refs' keys are then deleted raw. That
// spells the store's layout here: refKey's key, and encodeRef's record as
// far as the chunk's hash. A change to either changes this file too.
// Deleting the keys alone would leave counts the store's Check refuses.
func DropRefs(
	ctx context.Context,
	db kv.KV,
	s *metadata.Store,
	share entity.ShareID,
	ns entity.NamespaceID,
	file entity.FileID,
) error {
	var refs []entity.ChunkRef

	for c, err := range s.Inspect().Refs(ctx, share, file, 0) {
		if err != nil {
			return err
		}

		if !c.IsLive() {
			return fmt.Errorf(
				"metadatatest: the ref of file %v at %d is history, held by a snapshot",
				file, c.Offset,
			)
		}

		refs = append(refs, c)
	}

	if len(refs) == 0 {
		return fmt.Errorf("metadatatest: file %v has no ref to drop in share %v", file, share)
	}

	for _, c := range refs {
		if c.IsZeroRef() {
			continue
		}

		if err := zeroRef(ctx, s, share, ns, c); err != nil {
			return err
		}
	}

	prefix := append(keys.ID(keys.ID([]byte{keys.KindF}, share[:]), file[:]), keys.FRef)

	return db.Update(ctx, func(tx kv.Txn) error {
		for _, c := range refs {
			if err := deleteZeroRef(tx, prefix, c); err != nil {
				return err
			}
		}

		return noKeyLeft(tx, prefix, file)
	})
}

// zeroRef replaces c by a zero ref one version newer, and fails unless the
// store reports it replaced the whole of it.
func zeroRef(
	ctx context.Context,
	s *metadata.Store,
	share entity.ShareID,
	ns entity.NamespaceID,
	c entity.ChunkRef,
) error {
	newer := entity.VersionOf(c.Newest.Counter() + 1)

	done, err := s.Content().Commit(ctx, metadata.BlockCommit{
		Namespace: ns,
		Files: []metadata.FileCommit{{
			Share: share,
			File:  c.File,
			Refs: []entity.ChunkRef{{
				Offset: c.Offset,
				Length: c.Length,
				Oldest: newer,
				Newest: newer,
			}},
		}},
	})
	if err != nil {
		return err
	}

	whole := []entity.Extent{c.Extent()}
	if !slices.Equal(done[c.File], whole) {
		return fmt.Errorf(
			"metadatatest: the ref of file %v at %d was not replaced whole: %v, want %v",
			c.File, c.Offset, done[c.File], whole,
		)
	}

	return nil
}

// deleteZeroRef deletes the key of the live ref at c's offset, under prefix,
// and refuses one that is not a zero ref, which a commit in between wrote.
func deleteZeroRef(tx kv.Txn, prefix []byte, c entity.ChunkRef) error {
	//nolint:gosec // a ref's offset is never negative
	k := keys.Uint64(slices.Clone(prefix), uint64(c.Offset))

	b, err := tx.Get(k)
	if err != nil {
		return err
	}

	r, _, err := codec.NewReader(b, refRecordV1)
	if err != nil {
		return err
	}

	var zero entity.ChunkHash

	// A value that ends inside the hash reads as nil, which is not zero's.
	if !bytes.Equal(r.Fixed(len(zero)), zero[:]) {
		return fmt.Errorf(
			"metadatatest: the ref of file %v at %d is not a zero ref any more",
			c.File, c.Offset,
		)
	}

	return tx.Delete(k)
}

// noKeyLeft fails when a live ref of file is left under prefix, which a commit
// in between wrote, and makes tx fail if one is written before it commits.
func noKeyLeft(tx kv.Txn, prefix []byte, file entity.FileID) error {
	if err := tx.GuardRange(prefix); err != nil {
		return err
	}

	for _, err := range tx.Scan(prefix, nil) {
		if err != nil {
			return err
		}

		return fmt.Errorf("metadatatest: file %v got a ref during the drop", file)
	}

	return nil
}
