package engine

import (
	"context"
	"iter"
	"log/slog"
	"time"

	"github.com/cubbit/dittofs/pkg/engine/offload"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// Deps is what the composition root hands New. Each interface holds exactly
// the methods the engine calls on that component, and the root passes the
// component's own type as it. Every member but VersionBlock, FreeSpace,
// Salvage and SalvageCheck is required: New refuses a missing one by name, so
// a fixture supplies stubs of the whole interface, never nil.
//
// decision: Deps holds no carver, chain, puts or material yet, and New
// refuses none, though the pipeline cuts through its Carver port: offload is
// off by default, so a refusal at New would make every default node compose
// keys for a path it never runs. Each joins Deps with the binding's offload
// source, its first caller in the engine, refused nil by name at New only
// where offload is on.
type Deps struct {
	// Node is this node's identity, from its bootstrap; JournalID looks up its
	// devices under it.
	Node    entity.NodeID
	Devices []string // one journal directory per device; Start opens each
	// SalvagePath is the bootstrap's salvage.path, where stranded tags are
	// exported (RFC 1 §3), empty when unset. Start checks it against every
	// device; an unset or refused path does not stop the node.
	SalvagePath string
	// Salvage seals the exports of stranded tags. Nil runs no salvage: the
	// stranded tags stay held and unexported, and no stranded_export_failed
	// is raised.
	//
	// decision: the root passes none until the offload flag turns offload on,
	// so a default node keeps its stranded tags held exactly as before the
	// salvage rounds. Pass it on every node once offload is on by default.
	Salvage Salvage
	// SalvageCheck refuses a set salvage.path that shares storage with one of
	// devices. Nil runs the real check; only a test sets it, to keep its
	// journal and its salvage path on one disk.
	SalvageCheck func(path string, devices []string) error
	// JournalPerDevice serves a journal on each of Devices, each share on the
	// journal its shards name. Off, the default, Start refuses more than one
	// device and reads no share's journals, as before per-device journals.
	JournalPerDevice bool
	// Open opens the journal in dir with the floor, the identity and the
	// sync marks the store recorded for it, each naming its stream.
	Open      func(ctx context.Context, dir string, floor journal.Version, expect journal.JournalID, marks []entity.SyncMark) (Journal, error)
	Existence Existence
	Content   Content
	Lifecycle Lifecycle
	Holds     CloneHold // a clone's hold on its source; the root adapts open state to it
	Clock     Clock
	// Watch is the node's watchdog: it returns the watched loop named loop,
	// which each journal's work scheduler reports to (RFC 25 §3.5).
	Watch  func(loop string) Loop
	Logger *slog.Logger
	Tracer Tracer

	// VersionBlock is the versions one raise of a share's version limit
	// covers, and how far above the journal's next version start writes it;
	// the raise falls due below half of it (RFC 8 §2.7). Zero is the RFC's
	// 2²⁴. It is fixed, not an operator setting (RFC 13 Appendix B), so the
	// root leaves it zero and only a check of the raise sets it.
	VersionBlock uint64

	// FreeSpace is the free space, in bytes, of the filesystem holding the
	// journal directory dir, which journal_full's clear after a full device
	// reads (RFC 8 §11.1). Nil asks the filesystem; only a check sets it, to
	// give a device it filled room again.
	FreeSpace func(dir string) (int64, error)
}

// Loop is one loop the node's watchdog watches: what a work scheduler
// reports to, and Close, which says the loop is gone, so liveness no longer
// counts it.
type Loop interface {
	workqueue.Loop
	Close()
}

// Journal is one device's journal, as the engine calls it.
type Journal interface {
	Share(tag journal.ShareTag, limit int64, floor journal.Version) (Handle, error)
	Forget(ctx context.Context, tag journal.ShareTag) error
	Strand(tag journal.ShareTag) error
	Stats() journal.Stats
	// Segments is the journal's per-segment accounting (RFC 1 §4.4), whose
	// suspect rows name the unread ranges journal_range_unreadable reports.
	Segments() []journal.SegmentInfo
	// LossGeneration is the journal's loss generation without the rest of
	// Stats: the write verifier samples it on every write and commit.
	LossGeneration() uint64
	// SparesReady reports whether the journal's spare pool has reached every
	// target at least once since it started.
	SparesReady() bool
	// Reconciled runs the journal's metadata-reconcile steps: the loss
	// records of its unrecorded pieces, the per-range reconciled records
	// and the settling record (RFC 1 §3.3). The engine calls it at start
	// when the open proved every lost record's identity.
	Reconciled(ctx context.Context) error
	// Losses returns the journal's published losses, oldest first, and is
	// the read that takes them away: the engine's drain is the journal's
	// genuine reader, whose read marks the events served, so an
	// in-process reopen re-places found at open what no drain reached,
	// except that a read after a gap of overwritten events can leave an
	// earlier read's events to be reported again. Stats reports the same
	// events to everyone else and marks nothing served, so the engine's
	// own polls may use it freely.
	Losses() []journal.LossEvent
	// SyncMarks is the mark of each append stream's last sync, the journal's
	// Stats.SyncMarks, each naming its stream.
	SyncMarks() []entity.SyncMark
	// MarksRecorded hands the journal the marks a committed metadata
	// transaction recorded.
	MarksRecorded(marks []entity.SyncMark)
	NextVersion() journal.Version
	// WriteCharge is the record bytes a write of n payload bytes can append,
	// whatever room its stream finds: the split at the journal's segment cap
	// and the record a split straddling a partly filled segment adds.
	WriteCharge(n int64) int64
	Draw() (journal.Version, error)
	SetVersionLimit(mark journal.Version) error
	Repack(ctx context.Context, budget int64, scope journal.RepackScope) (freed int64, err error)
	Close() error
}

// Handle is one share's handle on a journal, as the engine calls it, and as
// the offload pipeline calls it.
type Handle interface {
	offload.Offers
	WriteAt(ctx context.Context, id journal.FileID, off int64, p []byte, mtime int64) (journal.Version, error)
	ReadAt(ctx context.Context, id journal.FileID, off int64, p []byte) (n int, missing []journal.Extent, held []journal.Held, asOf journal.Version, err error)
	// Fill places p, bytes fetched from the remote at content version v, in
	// the parts of (off, len(p)) of id the journal does not hold, refused with
	// journal.ErrStaleFill when the file changed after asOf, ReadAt's answer.
	Fill(ctx context.Context, id journal.FileID, off int64, p []byte, asOf, v journal.Version) error
	// Sync returns, per append stream holding a named record outside a
	// sealed segment, the mark covering the newest of them.
	Sync(ctx context.Context, ids ...journal.FileID) ([]entity.SyncMark, error)
	// Unsynced returns, from memory, the lowest version of id's records no
	// completed sync covers yet, and whether a Sync of id owes it a failure.
	Unsynced(id journal.FileID) journal.Unsynced
	Truncate(ctx context.Context, id journal.FileID, size int64) (journal.Version, error)
	Deallocate(ctx context.Context, id journal.FileID, e journal.Extent) (journal.Version, error)
	Delete(ctx context.Context, id journal.FileID) (journal.Version, error)
	CloneTarget(ctx context.Context, id journal.FileID, spec journal.CloneSpec) (journal.Version, error)
	Reserve(n int64, writes int) (Reservation, error)
	Since(ctx context.Context, id journal.FileID, from journal.Version) iter.Seq2[journal.Change, error]
	Settle(id journal.FileID, v journal.Version)
	Files() iter.Seq[journal.FileID]
	// DirtyFiles yields each of the share's files with a byte whose offloaded
	// bit is unset, and when its oldest one was written, up to a second early,
	// or the zero time when that is not known, as after a rebuild. It reads a
	// list in memory, copied at the call.
	DirtyFiles() iter.Seq2[journal.FileID, time.Time]
	// Extents returns the extents of file id the journal holds, in offset
	// order.
	Extents(id journal.FileID) ([]journal.Extent, error)
	Close() error
}

// Salvage seals one salvage export (RFC 1 §3): a fresh salvage key per export,
// wrapped under the installation's current master key and bound to export
// (RFC 5 Appendix B.2). The engine never holds the key: the composition root
// draws and wraps it, and hands back only what seals.
type Salvage interface {
	NewSeal(ctx context.Context, journal journal.JournalID, tag journal.ShareTag, export []byte) (Seal, error)
}

// Seal is one export's: Wrap is the wrapped key written beside it, and Seal
// appends to dst one record's plain bytes sealed under aad, as AES-256-GCM's
// ciphertext ‖ tag ‖ the record's 12-byte nonce, at most 64 bytes past plain,
// so dst may be plain[:0] with that room. A Seal is used by one export at a
// time.
type Seal interface {
	Wrap() []byte
	Seal(dst, aad, plain []byte) []byte
}

// Reservation is what Reserve took for a clone's copies.
type Reservation interface {
	WriteAt(ctx context.Context, id journal.FileID, off int64, p []byte, mtime int64) (journal.Version, error)
	Close() error
}

// Existence is block metadata's existence view, as the engine calls it.
type Existence interface {
	// Probe writes the journal's open generation back unchanged, so a caller
	// can learn whether the store takes writes without changing anything.
	Probe(ctx context.Context, journal [16]byte) error
	Commit(ctx context.Context, pending []entity.PendingExistence, marks *entity.MarksWrite) (map[entity.FileID]error, error)
	Overwrites(ctx context.Context, share entity.ShareID, file entity.FileID, runs []entity.Extent) (bool, error)
	Applied(ctx context.Context, share entity.ShareID, file entity.FileID) (entity.JournalVersion, error)
	Size(ctx context.Context, share entity.ShareID, file entity.FileID) (int64, error)
	Allocation(ctx context.Context, share entity.ShareID, file entity.FileID, off, limit int64) (run entity.Extent, hole bool, err error)
	Remove(ctx context.Context, share entity.ShareID, file entity.FileID, epoch uint64, op entity.RemoveOp, pending []entity.PendingOp, marks *entity.MarksWrite) error
	Clone(ctx context.Context, op entity.CloneOp, pending []entity.PendingOp) error
	CloneFree(ctx context.Context, op entity.CloneOp) error
}

// Content is block metadata's content view, as the engine calls it, and as
// the offload pipeline calls it.
type Content interface {
	Covering(ctx context.Context, share entity.ShareID, file entity.FileID, off, n int64) iter.Seq2[entity.Span, error]
	offload.Store
	// Resume runs the file's removal from its cursor. advanced reports that a
	// batch committed and the cursor moved, whether or not err is set. held is
	// the version of the clone whose source the caller holds, zero for none:
	// any other clone not done is refused with entity.ErrCloneNotHeld.
	Resume(
		ctx context.Context,
		share entity.ShareID,
		file entity.FileID,
		held entity.JournalVersion,
	) (advanced bool, err error)
	PruneRemovals(ctx context.Context, share entity.ShareID, file entity.FileID, atOrBelow entity.JournalVersion) error
	// UnfinishedRemovals lists the shard's removals not yet pruned, after the
	// entry of file at version after; a zero file is the start. An error with
	// a file is that entry's own, and entity.ErrRemovalKeyUnread an entry
	// whose file is unknown: the listing goes on past both. Any other error
	// ends it.
	UnfinishedRemovals(
		ctx context.Context,
		share entity.ShareID,
		shard uint64,
		file entity.FileID,
		after entity.JournalVersion,
	) iter.Seq2[entity.UnfinishedRemoval, error]
	VersionFloor(ctx context.Context, shares []entity.ShareID) (entity.JournalVersion, error)
}

// Lifecycle is the store's access outside block metadata's views: this
// node's devices' journal identities and sync marks, the installation's tags,
// the shares' version limits and the shards' incarnations.
//
// decision: a device is named by its journal directory as the bootstrap
// writes it, one of Deps.Devices, looked up under Deps.Node, and the identity
// is the journal's sixteen bytes unnamed, so the store implements this
// without importing the journal. Revisit if the store gains a device
// identifier of its own.
type Lifecycle interface {
	JournalID(ctx context.Context, node entity.NodeID, device entity.JournalDir) ([16]byte, error)
	SyncMarks(ctx context.Context, j [16]byte) ([]entity.SyncMark, entity.OpenGen, error)
	Tags(ctx context.Context) (map[entity.ShareID]entity.TagRecord, error) // each record's Journals nil
	TagsWithJournals(ctx context.Context) (map[entity.ShareID]entity.TagRecord, error)
	ShareJournals(ctx context.Context, share entity.ShareID) ([][16]byte, error)
	VersionLimits(ctx context.Context, shares []entity.ShareID) (map[entity.ShareID]entity.JournalVersion, error)
	RaiseVersionLimits(ctx context.Context, to map[entity.ShareID]entity.JournalVersion) error
	RaiseAtStart(ctx context.Context, shards []entity.ShardID) (map[entity.ShardID]uint64, error)
	RaiseAtAttach(ctx context.Context, shard entity.ShardID) (uint64, error)
}

// CloneHold is the part of open state a clone calls, in the engine's own
// types, so the engine imports no open state; the root adapts the open-state
// table to it, its errors included: a shard not yet served here or a table
// not running answers ErrDelay with DelayFrozen, which holds the clone for a
// retry, uncounted; Hold of a source holding no open of the clone's answers
// entity.ErrStale, the one refusal the clone gives the hold up on; any other
// error, its context's end included, is retried as a failed run; and Release
// of a hold already gone answers nil.
type CloneHold interface {
	// Hold takes over the source open the clone's first phase wrote, before
	// its second phase runs: open state's CloneOpen.
	Hold(ctx context.Context, src CloneSrc) (entity.OpenID, error)
	// Release ends the hold once the clone is done: open state's CloneClose.
	// An orphan it leaves reaches the filesystem through open state's own
	// Sink.Closed, not through the engine.
	Release(ctx context.Context, o entity.OpenID) error
	// Served returns once open state serves shard s, or at ctx's end: a
	// clone rebuilt at start waits on it before its batches run.
	Served(ctx context.Context, s entity.ShardID) error
}

// CloneSrc names a clone's source open.
type CloneSrc struct {
	Share entity.ShareID
	Shard entity.ShardID
	File  entity.FileID
	Dst   entity.FileID         // the destination, whose removal record holds the clone spec
	AsOf  entity.JournalVersion // the version the source was read at
}

// Clock is the node's one source of time, as the engine reads it.
type Clock interface {
	Now() time.Time
	Elapsed() time.Duration
	After(d time.Duration) <-chan struct{}
}

// Tracer starts a span named op, with attrs, as a child of the span ctx
// carries, and returns the context carrying it with the function that ends it
// with the operation's error.
type Tracer func(ctx context.Context, op string, attrs ...slog.Attr) (context.Context, func(err error))
