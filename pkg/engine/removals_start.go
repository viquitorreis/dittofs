package engine

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// cloneRemovalFunc is called with the share, the file and the record of a
// clone removal not done that start step 4 lists.
type cloneRemovalFunc func(share entity.ShareID, file entity.FileID, r entity.Removal)

// queuedRemoval is what steps 3 and 4 found of one file, for the lists of the
// journal of b: its unfinished removals or, when they are set, a rebuilt clone
// and its work.
type queuedRemoval struct {
	b        *binding
	f        entity.FileID
	removals []listedRemoval
	c        *cloneRun
	o        *obligation
}

// post lists what was found and posts its file.
func (r queuedRemoval) post() {
	if r.o != nil {
		r.c.free = r.b.gc.queue.reserveRebuilt()
		r.b.gc.queue.addObligation(r.o)

		return
	}

	if q := r.b.gc.queue; q != nil {
		q.removals.add(r.b, r.f, r.removals...)
	}
}

// collectRemovals is start step 4 (RFC 8 §2.5): for each served share it lists
// the shard's unfinished-removal index, never the files, and keeps the
// removals of each file that has any. Nothing runs here: Start posts the
// files once the table is published, so start time does not grow with the
// removals pending.
//
// decision: the removals of a file are one item, as RFC 8 §6.1 makes them one
// entry. A file with a clone not done gets no item: the store's Resume takes
// the oldest removal not done of the file, a clone's included, so the clone's
// own rebuild runs the file's removals in version order once it holds the
// source. Overturned if the rebuild is found to leave a plain removal of such
// a file unfinished.
func (e *Engine) collectRemovals(ctx context.Context, o *opened) error {
	if o.journal == nil {
		return nil
	}

	for _, b := range o.table {
		if b.removed {
			continue
		}

		if err := e.collectShard(ctx, o, b); err != nil {
			return err
		}
	}

	return nil
}

// collectShard lists one share's shard. The entries of one file are adjacent
// in the index, so a file's are held while it is read and no more.
//
// decision: an entry whose record cannot be read fails Start. A clone's
// source is protected from its destination's removal record, so serving past
// a record that does not decode would free bytes the clone still copies, and
// a missing one would pass for no removal at all. Overturned if a clone's
// protection is ever rebuilt from another record.
func (e *Engine) collectShard(ctx context.Context, o *opened, b *binding) error {
	var file []entity.UnfinishedRemoval

	for u, err := range e.d.Content.UnfinishedRemovals(
		ctx,
		b.share.ID,
		uint64(b.share.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil {
			return listingError(b.share.ID, u, err)
		}

		if len(file) > 0 && file[0].File != u.File {
			if err := e.collectFile(o, b, file); err != nil {
				return err
			}

			file = file[:0]
		}

		file = append(file, u)
	}

	if len(file) == 0 {
		return nil
	}

	return e.collectFile(o, b, file)
}

// listingError is an error of the listing of share's unfinished removals at
// start, naming the removal when it is of one entry's record.
func listingError(share entity.ShareID, u entity.UnfinishedRemoval, err error) error {
	if u.File.IsZero() {
		return fmt.Errorf("engine: start: list the unfinished removals of share %v: %w", share, err)
	}

	return fmt.Errorf(
		"engine: start: share %v: read the unfinished removal of file %v at version %x: %w",
		share,
		u.File,
		u.Version,
		err,
	)
}

// collectFile hands the clones among one file's removals to the rebuild, or
// keeps the file's removals for its list.
func (e *Engine) collectFile(o *opened, b *binding, entries []entity.UnfinishedRemoval) error {
	f := entries[0].File

	cloning := false
	removals := make([]listedRemoval, 0, len(entries))

	for _, u := range entries {
		if u.Removal.Kind == entity.RemoveClone && !u.Removal.Done {
			cloning = true
		}

		removals = append(removals, listedOf(u, nil))
	}

	if cloning {
		for _, u := range entries {
			if u.Removal.Kind != entity.RemoveClone || u.Removal.Done {
				continue
			}

			if e.cloneRemoval != nil {
				e.cloneRemoval(b.share.ID, f, u.Removal)
				continue
			}

			if err := e.rebuildRemoval(o, b, f, u); err != nil {
				return err
			}
		}

		return nil
	}

	o.removals = append(o.removals, queuedRemoval{
		b:        b,
		f:        f,
		removals: removals,
	})

	return nil
}

// strandUnclaimed is start step 5 (RFC 8 §2.5, RFC 1 §3): every tag the
// journal names that no share record of the installation names, and no
// attached share holds, is stranded and reported with its held and dirty
// bytes, before any file of the journal is served. It runs after every
// served share is attached, so a tag a share attaches later is not taken for
// unclaimed: the store's records decide, never the attached set alone.
//
// decision: a Strand that fails fails Start, as any step does, since RFC 1 §3
// has the caller strand each unclaimed tag before it serves. Overturned if the
// journal can refuse a tag for a cause that leaves it safe to serve.
func (e *Engine) strandUnclaimed(o *opened) error {
	if o.journal == nil {
		return nil
	}

	claimed := map[journal.ShareTag]bool{}

	for _, r := range o.tags {
		claimed[journal.ShareTag(r.Tag)] = true
	}

	for _, b := range o.table {
		if !b.removed {
			claimed[b.share.Tag] = true
		}
	}

	shares := o.journal.j.Stats().Shares

	for _, tag := range slices.Sorted(maps.Keys(shares)) {
		if claimed[tag] {
			continue
		}

		if err := o.journal.j.Strand(tag); err != nil {
			return fmt.Errorf("engine: start: strand tag %d: %w", tag, err)
		}

		o.stranded = append(o.stranded, tag)

		e.d.Logger.Warn(
			"unclaimed tag stranded",
			"tag", tag,
			"held", shares[tag].HeldBytes,
			"dirty", shares[tag].DirtyBytes,
		)
	}

	return nil
}
