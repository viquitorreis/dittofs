package metadata

import (
	"context"
	"iter"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// Inspect reads records by ID, as they are stored, for trusted internal
// callers (RFC 16 §3.1). It authorises nothing, so it is never handed to an
// adapter.
type Inspect struct {
	s *Store
}

// Inspect is the store's view of its records as stored.
func (s *Store) Inspect() Inspect {
	return Inspect{s}
}

// Refs lists the refs stored for a file, live and history, that start at or
// after from, in offset order; from zero or below lists them all. At one
// offset the history refs come first, by rising Died, then the live ref.
//
// A ref that starts before from and runs past it is not listed, so a caller
// that needs every ref over an offset reads from zero. To resume a listing,
// pass the last Offset plus one, once every ref at that offset was taken.
//
// The refs are read a page at a time, each page in a transaction of its own,
// so the listing is not one snapshot. A live ref that moves to history at
// its own offset between two pages is listed once; a run cut into other refs
// between two pages can be listed as both cuts, or as neither.
//
// The refs are as stored: a removal still pending masks none of them, and a
// file with no record lists what is stored under it. An error ends the
// listing.
func (i Inspect) Refs(
	ctx context.Context,
	share entity.ShareID,
	file entity.FileID,
	from int64,
) iter.Seq2[entity.ChunkRef, error] {
	return func(yield func(entity.ChunkRef, error) bool) {
		at := refsFrom(share, file, from)

		for {
			var page []entity.ChunkRef

			err := i.s.kv.View(ctx, func(r kv.Reader) (err error) {
				page, err = refsPage(r, share, file, at)

				return err
			})
			if err != nil {
				yield(entity.ChunkRef{}, err)

				return
			}

			for _, c := range page {
				if !yield(c, nil) {
					return
				}
			}

			if len(page) < pageSize {
				return
			}

			at = refsAfter(share, file, page[len(page)-1])
		}
	}
}

// refsCursor is a place in a file's refs: the keys the scans of the live
// refs and of the history refs resume after, nil for the first of each.
type refsCursor struct {
	live, history []byte
}

// refsFrom is the place before every ref that starts at from or later. A
// history key without its cut sorts before every key of its offset and after
// every key of a lower one.
func refsFrom(share entity.ShareID, file entity.FileID, from int64) refsCursor {
	if from <= 0 {
		return refsCursor{}
	}

	return refsCursor{
		live:    refKey(share, file, from-1),
		history: keys.Uint64(historyRefsPrefix(share, file), uint64(from)),
	}
}

// refsAfter is the place right after c. After a history ref, its offset's
// later cuts and live ref are still to come, a live ref that has moved to
// history since among them. After a live ref nothing of its offset is, so
// one that has moved since is not listed again.
func refsAfter(share entity.ShareID, file entity.FileID, c entity.ChunkRef) refsCursor {
	if c.IsLive() {
		return refsFrom(share, file, c.Offset+1)
	}

	at := refsFrom(share, file, c.Offset)
	at.history = historyRefKey(share, file, c.Offset, c.Died)

	return at
}

// refsPage reads the refs after at, up to a page of them, merging the live
// and the history refs. Each scan reads only as far as the page needs.
func refsPage(
	r kv.Reader,
	share entity.ShareID,
	file entity.FileID,
	at refsCursor,
) ([]entity.ChunkRef, error) {
	nextLive, stopLive := iter.Pull2(
		scanRefs(r, file, refsPrefix(share, file), at.live, parseRefKey),
	)
	defer stopLive()

	nextHistory, stopHistory := iter.Pull2(
		scanRefs(r, file, historyRefsPrefix(share, file), at.history, parseHistoryRefKey),
	)
	defer stopHistory()

	var page []entity.ChunkRef

	live, liveErr, moreLive := nextLive()

	history, historyErr, moreHistory := nextHistory()
	for len(page) < pageSize && (moreLive || moreHistory) {
		if liveErr != nil {
			return nil, liveErr
		}

		if historyErr != nil {
			return nil, historyErr
		}

		if moreHistory && (!moreLive || history.Offset <= live.Offset) {
			page = append(page, history)
			history, historyErr, moreHistory = nextHistory()
		} else {
			page = append(page, live)
			live, liveErr, moreLive = nextLive()
		}
	}

	return page, nil
}

// scanRefs decodes the refs under prefix after the key after. parse reads the
// offset and the cut of each from the rest of its key.
func scanRefs(
	r kv.Reader,
	file entity.FileID,
	prefix, after []byte,
	parse func(rest []byte) (int64, entity.SnapshotCut, error),
) iter.Seq2[entity.ChunkRef, error] {
	return func(yield func(entity.ChunkRef, error) bool) {
		for row, err := range r.Scan(prefix, after) {
			if err != nil {
				yield(entity.ChunkRef{}, err)

				return
			}

			offset, died, err := parse(row.Key[len(prefix):])
			if err != nil {
				yield(entity.ChunkRef{}, err)

				return
			}

			c, err := decodeRef(file, offset, row.Value)

			c.Died = died
			if !yield(c, err) || err != nil {
				return
			}
		}
	}
}
