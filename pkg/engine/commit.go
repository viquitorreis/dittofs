package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"slices"

	"github.com/cubbit/dittofs/internal/labsync"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// Commit makes [off, off+n) of file f of share s stable, n 0 the whole file,
// and answers the verifier and the file's loss sequence, both sampled after
// its sync and its waits. It syncs the file in the journal; when a pending
// write in the extent at or below the version the sync covers overwrites
// committed content, it also waits for the group commit to commit that
// write's existence; and when the extent covers committed content, it waits
// for recorded sync marks to cover the marks its sync returned. Under a store
// that commits nothing either wait answers ErrDelay at the caller's deadline,
// never success. While the self-fence holds it answers ErrDelay with
// DelayCommit at once, or a read-only journal's refusal ahead of it.
func (e *Engine) Commit(ctx context.Context, s entity.ShareID, f entity.FileID, off, n int64) (vfserr.Verifier, uint64, error) {
	if off < 0 || n < 0 || n > math.MaxInt64-off {
		return vfserr.Verifier{}, 0, vfserr.ErrInvalid
	}

	b, err := e.enter(s)
	if err != nil {
		return vfserr.Verifier{}, 0, err
	}
	defer b.gate.leave()
	if err := e.fenceGate(b); err != nil {
		return vfserr.Verifier{}, 0, err
	}
	e.stabilityPoints.Add(1)
	var lt [6]int64
	lab := labsync.On.Load()
	if lab {
		lt[0] = labsync.Now()
	}
	labOver := int64(0)
	defer func() {
		if lab {
			labsync.Add("ecommit", "", lt[0], lt[1], lt[2], lt[3], lt[4], labsync.Now(), labOver)
		}
	}()
	// decision: the journal's Sync returns no version, so the version a sync
	// covers is the highest pending in f's entry just before it: every
	// operation at or below it was staged before the sync, and one staged
	// during the sync is the next stability point's. Withdraw this once the
	// journal's Sync returns the version it reached.
	through, runs := e.pendingIn(f, off, n)
	var over bool // a pending write in the extent overwrites committed content
	if lab {
		lt[1] = labsync.Now()
	}
	sctx, end := e.d.Tracer(ctx, "engine.sync")
	marks, err := e.syncMarks(sctx, b, fileID(f))
	end(err)
	if lab {
		lt[2], lt[3], lt[4] = labsync.Now(), labsync.Now(), labsync.Now()
	}
	if err != nil {
		return vfserr.Verifier{}, 0, e.journalErr(err)
	}
	if len(runs) > 0 {
		// decision: appends and hole fills are never waited for: a crash
		// before their existence commits leaves them to recovery, which
		// commits them from the journal before the file is served. Only an
		// overwrite of committed content, which recovery cannot tell from
		// the content under it, waits for its commit.
		//
		// ponytail: a stable write's Commit reads the store to learn
		// whether it overwrites committed content: one read, and a second
		// for the marks wait when its pending writes overwrite nothing but
		// the extent may still cover committed content. Keep the committed
		// size and holes in the entry if those reads show in a profile.
		over, err = e.overwrites(ctx, b, s, f, runs)
		if err != nil {
			return vfserr.Verifier{}, 0, err
		}
		if lab {
			lt[3], lt[4] = labsync.Now(), labsync.Now()
		}
		if over {
			labOver = 1
			if err := e.commitThrough(ctx, b, f, through); err != nil {
				return vfserr.Verifier{}, 0, e.waitErr(b, f, err)
			}
			if lab {
				lt[4] = labsync.Now()
			}
		}
	}
	if err := e.marksWait(ctx, b, s, f, off, n, marks, over, false); err != nil {
		return vfserr.Verifier{}, 0, err
	}
	return e.verifier(b), e.LossSeq(s, f), nil
}

// CommitExistence commits file f's pending existence now, its size, times and
// charge included, joining the group commit, which calls each committed
// write's Done: what an owner or group change runs first, so an append staged
// before the change charges the old owner. A deadline ends it with ErrDelay
// and the file's cause, never the context's error; a share with no binding
// answers a Delay with DelayFrozen. While the self-fence holds it answers as
// Commit does, at once, rather than wait out its deadline on a store that
// commits nothing; so does a read-only journal when f holds pending
// operations: ErrReadOnly for EROFS, else ErrDelay with DelayJournal.
func (e *Engine) CommitExistence(ctx context.Context, s entity.ShareID, f entity.FileID) error {
	b, err := e.bindingOf(s)
	if err != nil {
		return err
	}
	if err := e.fenceGate(b); err != nil {
		return err
	}
	if err := e.commitNow(ctx, b, f); err != nil {
		return e.waitErr(b, f, err)
	}
	return nil
}

// overwrites reports whether xs, extents of file f of share s, cover
// committed content. A read the caller's deadline ends answers ErrDelay, as
// the waits it guards do, never the context's error.
func (e *Engine) overwrites(ctx context.Context, b *binding, s entity.ShareID, f entity.FileID, xs []entity.Extent) (bool, error) {
	over, err := e.d.Existence.Overwrites(ctx, s, f, xs)
	switch {
	case err == nil:
		return over, nil
	case errors.Is(err, context.DeadlineExceeded):
		return false, e.waitErr(b, f, err)
	}
	return false, e.storeErr(err)
}

// marksWait returns once recorded sync marks cover marks, those f's sync
// returned, or at once when [off, off+n), n 0 the whole file, covers no
// committed content, which over, a pending write in it overwriting committed
// content, already shows it does: the journal's proof of a synced record is in-process,
// and only a recorded mark carries it to disk. A write the lazy commit
// already committed, or whose group commit's marks failed, is covered by
// nothing else. It asks the group commit for marks read after the sync; when
// those still cover none, the record's segment ended meanwhile and its copy
// lies in another, so it syncs f again for the copy's mark.
func (e *Engine) marksWait(ctx context.Context, b *binding, s entity.ShareID, f entity.FileID, off, n int64, marks []entity.SyncMark, over, failFast bool) error {
	g := b.gc
	checked := over
	for {
		g.mu.Lock()
		read, ok := g.marks.reads, covered(marks, g.marks.recorded)
		g.mu.Unlock()
		if ok {
			return nil
		}
		if !checked {
			x := entity.Extent{Offset: off, Length: n}
			if n == 0 {
				x.Length = entity.EndOfFile - off
			}
			over, err := e.overwrites(ctx, b, s, f, []entity.Extent{x})
			if err != nil {
				return err
			}
			if !over {
				return nil
			}
			checked = true
		}
		labA := labsync.Now()
		if err := g.awaitMarks(ctx, read, failFast); err != nil {
			return e.waitErr(b, f, err)
		}
		labsync.Add("mwait", "", labA, labsync.Now(), int64(read))
		g.mu.Lock()
		ok = covered(marks, g.marks.recorded)
		g.mu.Unlock()
		if !ok {
			var err error
			labsync.Add("mresync", "", labsync.Now())
			if marks, err = e.syncMarks(ctx, b, fileID(f)); err != nil {
				return e.journalErr(err)
			}
		}
	}
}

// covered reports that each returned mark has a recorded one covering it.
func covered(returned, recorded []entity.SyncMark) bool {
	for _, r := range returned {
		if !slices.ContainsFunc(recorded, func(m entity.SyncMark) bool { return m.Covers(r) }) {
			return false
		}
	}
	return true
}

// pendingIn is the highest version pending in f's entry, and the extents of
// its pending writes in [off, off+n), n 0 the whole file, at or below it.
func (e *Engine) pendingIn(f entity.FileID, off, n int64) (journal.Version, []entity.Extent) {
	fe := e.files.lockOf(f)
	if fe == nil {
		return journal.Version{}, nil
	}
	defer e.files.unlock(f, fe)
	if len(fe.ops) == 0 { // alive for an admitted write or a registration only
		return journal.Version{}, nil
	}
	through := fe.ops[len(fe.ops)-1].version
	var runs []entity.Extent
	for _, op := range fe.ops {
		if op.kind != opWrite || op.dropped {
			continue
		}
		x := entity.Extent{Offset: op.extent.Off, Length: op.extent.Len}
		if n > 0 {
			if x = x.Intersect(entity.Extent{Offset: off, Length: n}); x.IsEmpty() {
				continue
			}
		}
		runs = append(runs, x)
	}
	return through, runs
}

// waitErr is the answer for a wait on the group commit that the caller's
// context ended: its deadline is what f's failing commit answers, no space
// for a store refused for a full device, else ErrDelay with DelayConflict
// for a conflict or DelayCommit; a cancel is the context's own error.
//
// ponytail: a store refused for space is answered no space only at the
// wait's deadline, as the wait does not watch the file's failure. End the
// wait at the refusal when a client is seen to time out before its
// deadline's answer.
func (e *Engine) waitErr(b *binding, f entity.FileID, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return e.failAnswer(b, f)
	}
	return err
}

// instanceID is the process instance, drawn at random when the engine is
// built, so an engine built again in the same process answers other
// verifiers.
func instanceID() [16]byte {
	var id [16]byte
	_, _ = rand.Read(id[:]) // crypto/rand.Read never returns an error
	return id
}

// primary is what a binding knows of the node serving its share's shard: the
// node and its epoch. The shard's incarnation, raised each time this node or a
// journal begins serving the shard, is the binding's own, as its attach wrote
// it.
type primary struct {
	node      entity.NodeID
	nodeEpoch uint64
}

// verifier is the write verifier of a file of share b, sampled now.
//
// decision: the verifier is the first 8 bytes of a SHA-256 over the node, the
// node epoch, the process instance, the shard's incarnation and the loss
// generation of the share's journal, in that order, each at a fixed width, so
// no two inputs cancel and no input is left out: it changes exactly when one of
// them does, never with the clock. Revisit if the verifier must be decoded back
// into its inputs.
func (e *Engine) verifier(b *binding) vfserr.Verifier {
	var in [16 + 8 + 16 + 8 + 8]byte
	copy(in[0:16], b.primary.node[:])
	binary.BigEndian.PutUint64(in[16:24], b.primary.nodeEpoch)
	copy(in[24:40], e.instance[:])
	binary.BigEndian.PutUint64(in[40:48], b.incarnation)
	binary.BigEndian.PutUint64(in[48:56], b.j.LossGeneration())
	sum := sha256.Sum256(in[:])
	var v vfserr.Verifier
	copy(v[:], sum[:])
	return v
}
