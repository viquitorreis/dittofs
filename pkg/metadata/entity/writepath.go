package entity

import (
	"errors"
	"time"
)

// OpKind is a journal operation an existence commit applies.
type OpKind uint8

const (
	// OpWrite is a write of Extent.
	OpWrite OpKind = iota + 1
	// OpGrow is a truncate up to Size. A truncate down is a removal.
	OpGrow
)

// PendingOp is one journal operation of a file whose existence is not yet
// committed, at the version the journal assigned it.
type PendingOp struct {
	Version JournalVersion
	Kind    OpKind
	Extent  Extent    // OpWrite
	Size    int64     // OpGrow
	Mtime   time.Time // the modification time it sets; zero when its open suspended it
	Ctime   time.Time // the change time it sets
	// Over is, for an OpWrite, the runs where it overlaps an earlier
	// write of the file pending in the same commit, which an overwrite record
	// at its version covers: content committed before the commit is found by
	// the store itself (RFC 8 §5.1). A replay after a crash takes them from the
	// journal's Since, as Change.Over, since the earlier write may have left
	// the journal's index by then (RFC 1 §3.10).
	Over []Extent
	// Lost is, for an OpWrite, the runs of Extent the journal dropped after
	// they were synced, in offset order and disjoint: they exist and
	// supersede as the rest of the write does, and charge nothing, so only
	// they read as lost. The write stays one operation at its version, so
	// no key budget can commit part of it. A write the journal lost whole
	// has the one run Extent. Offload needs no check of its own: a lost run
	// is not held by the journal, so an offload that uploads what the
	// journal holds skips it.
	Lost []Extent
}

// PendingExistence is one file's operations to commit, in version order.
type PendingExistence struct {
	Share ShareID
	File  FileID
	Epoch uint64 // the primary's epoch the journal holds them under
	Ops   []PendingOp
}

// OpenGen is a journal's open generation, J‖journal‖og: every open of the
// journal raises it, and a marks write commits only while it still holds the
// value the open whose marks it carries wrote.
type OpenGen uint64

// MarksWrite is one group commit's sync marks for journal Journal, as the
// open whose generation is Gen read them, each keyed J‖journal‖sm‖stream by
// the stream it names. Each mark replaces its stream's stored one
// unconditionally, and the write deletes nothing: a stream it does not carry,
// one dropped at a restart among them, keeps its stored mark, the only proof
// of its last segment's tail. It commits only while J‖journal‖og, read
// tracked, still equals Gen; an og never raised reads as 0.
type MarksWrite struct {
	Journal [16]byte
	Gen     OpenGen
	Marks   []SyncMark
}

var (
	// ErrOpenGenMoved is a marks write whose generation is no longer the
	// journal's: another open replaced the one that read the marks.
	ErrOpenGenMoved = errors.New("metadata: open generation moved")
	// ErrSyncMarks is a marks write still conflicting at its deadline, when
	// the store knows the conflict was on the marks keys. A store that cannot
	// name a conflict's keys answers it only for a call of marks alone, never
	// for a conflict on a call that also commits files' existence.
	ErrSyncMarks = errors.New("metadata: sync marks not written")
)

// RemoveOp is a removal the write path makes: a truncate down to Extent's
// offset, a deallocate of Extent, or a release of the whole file.
type RemoveOp struct {
	Version JournalVersion
	Kind    RemovalKind // RemoveTruncate, RemoveDeallocate or RemoveRelease
	Extent  Extent      // a truncate's runs to the end of file
	Time    time.Time
	Suspend TimeMask // the times it leaves alone: Time moves the modification time unless this names it
}

// CloneOp is one clone of [SrcOff, SrcOff+Len) of the spec's source onto
// the destination at DstOff, at the destination journal's version Version.
// Copied is the newest version of the source's journal-held runs the engine
// staged and synced into the destination above Version, zero if none.
type CloneOp struct {
	Share   ShareID // the destination's
	File    FileID
	Epoch   uint64
	Spec    CloneSpec
	Version JournalVersion
	Copied  JournalVersion
	Time    time.Time
	Suspend TimeMask // the times it leaves alone: Time moves the modification time unless this names it
}

// UnfinishedRemoval names a removal record not yet pruned, and carries the
// record, so a recovery can tell a clone from a plain removal and one done
// from one not done.
type UnfinishedRemoval struct {
	File    FileID
	Version JournalVersion
	Removal Removal
}

// ErrFileHeld is a release of a file something still holds: an entry, a
// durable open of it or of one of its streams, or no pending release
// recorded. The release changes nothing.
var ErrFileHeld = errors.New("metadata: file still held")

// ErrCloneNotHeld is a Resume that met a clone not done whose source its
// caller does not hold. The clone's removal is as it was.
var ErrCloneNotHeld = errors.New("metadata: the file's unfinished clone is not the caller's")

// ErrRemovalKeyUnread is an entry of the unfinished-removal index whose key
// does not decode: a removal nobody can name the file of. The listing that
// meets one goes on past it.
var ErrRemovalKeyUnread = errors.New("metadata: an unfinished removal's index key does not decode")
