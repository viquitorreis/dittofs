package entity

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"math"
	"slices"
	"time"
)

// Content identities.
type (
	// ChunkHash is a keyed hash of a chunk's plaintext under its namespace's
	// chunk-ID key. The zero hash names no chunk: a zero ref's bytes are all
	// zeros.
	ChunkHash [32]byte
	// BlockName names one remote object, minted once per put attempt.
	BlockName [32]byte
	// SnapshotCut numbers a share's snapshots in order; 0 is before the first.
	SnapshotCut uint64
	// NamespaceID names a remote key namespace: the partition every content
	// record is counted in.
	NamespaceID [16]byte
)

func (h ChunkHash) IsZero() bool     { return h == ChunkHash{} }
func (h ChunkHash) String() string   { return hex.EncodeToString(h[:]) }
func (n BlockName) String() string   { return hex.EncodeToString(n[:]) }
func (n NamespaceID) IsZero() bool   { return n == NamespaceID{} }
func NewNamespaceID() NamespaceID    { return newID() }
func (n NamespaceID) String() string { return FileID(n).String() }

// JournalVersion orders a file's content writes: 128 bits, an epoch and then
// a counter, compared as one unsigned number. The epoch is zero in this
// format.
type JournalVersion [16]byte

// VersionOf is the version with counter n and a zero epoch.
func VersionOf(n uint64) JournalVersion {
	var v JournalVersion
	binary.BigEndian.PutUint64(v[8:], n)
	return v
}

func (v JournalVersion) Epoch() uint64   { return binary.BigEndian.Uint64(v[:8]) }
func (v JournalVersion) Counter() uint64 { return binary.BigEndian.Uint64(v[8:]) }
func (v JournalVersion) IsZero() bool    { return v == JournalVersion{} }

// Compare orders two versions as unsigned 128-bit numbers.
func (v JournalVersion) Compare(o JournalVersion) int { return bytes.Compare(v[:], o[:]) }

func (v JournalVersion) Less(o JournalVersion) bool { return v.Compare(o) < 0 }

// SyncMark is where a journal's append stream had proven its records synced
// at one of its syncs: the stream, as its segments' headers number it, the
// segment, the stream's synced-through offset there, and the end and
// sequence number of the newest record that sync covered. The journal
// returns them from its syncs, and the group commit records them in
// metadata, keyed by stream.
type SyncMark struct {
	Stream   uint32
	Segment  uint64
	Through  int64
	Offset   int64
	Sequence uint64
}

// Covers reports that m, a recorded mark, proves the records r, a mark a sync
// returned, names: both lie in one segment, and m is synced through r's
// newest record. A mark proves nothing in another segment.
func (m SyncMark) Covers(r SyncMark) bool { return m.Segment == r.Segment && m.Through >= r.Offset }

func MaxVersion(a, b JournalVersion) JournalVersion {
	if a.Less(b) {
		return b
	}
	return a
}

// NamespaceGen is one namespace a share's refs are counted in, and its
// generation: a share has one outside a re-home and two during one.
type NamespaceGen struct {
	Generation uint32
	Namespace  NamespaceID
}

// Extent is a run of bytes [Offset, Offset+Length).
type Extent struct {
	Offset, Length int64
}

// VersionRun is one run of Existence.Versions: the highest version metadata
// records over it.
type VersionRun struct {
	Offset, Length int64
	Version        JournalVersion
}

// EndOfFile is the end of an extent that runs to the end of the file: a
// truncate's or a release's removal.
const EndOfFile int64 = math.MaxInt64

func (e Extent) End() int64 {
	if e.Length > EndOfFile-e.Offset {
		return EndOfFile
	}
	return e.Offset + e.Length
}

func (e Extent) IsEmpty() bool { return e.Length <= 0 }

func (e Extent) Overlaps(o Extent) bool {
	return !e.IsEmpty() && !o.IsEmpty() && e.Offset < o.End() && o.Offset < e.End()
}

func (e Extent) Contains(o Extent) bool {
	return !o.IsEmpty() && e.Offset <= o.Offset && o.End() <= e.End()
}

// Intersect is the part of e that o covers; empty when they do not overlap.
func (e Extent) Intersect(o Extent) Extent {
	start, end := max(e.Offset, o.Offset), min(e.End(), o.End())
	if end <= start {
		return Extent{Offset: start}
	}
	return Extent{Offset: start, Length: end - start}
}

// ExtentOf is the extent [start, end).
func ExtentOf(start, end int64) Extent { return Extent{Offset: start, Length: end - start} }

// MergeExtents is es without its empty extents, sorted by offset, with every
// overlapping or touching pair merged into one.
func MergeExtents(es []Extent) []Extent {
	es = slices.DeleteFunc(slices.Clone(es), func(e Extent) bool { return e.IsEmpty() })
	slices.SortFunc(es, func(a, b Extent) int { return cmp.Compare(a.Offset, b.Offset) })
	var out []Extent
	for _, e := range es {
		if n := len(out); n > 0 && out[n-1].End() >= e.Offset {
			out[n-1] = ExtentOf(out[n-1].Offset, max(out[n-1].End(), e.End()))
			continue
		}
		out = append(out, e)
	}
	return out
}

// ChunkRef says these bytes of this file are that run of that chunk's bytes:
// [Skip, Skip+Length) of Chunk, at Offset in the file. A zero Chunk is a zero
// ref, all zeros, never counted. Died is zero for a live ref; a ref a snapshot
// still sees after it was superseded has Died set to its successor's Born.
type ChunkRef struct {
	File           FileID
	Offset, Length int64
	Chunk          ChunkHash
	Skip           int64
	Oldest, Newest JournalVersion // the journal versions the bytes came from
	Born, Died     SnapshotCut
	NSGen          uint32 // the namespace generation the chunk is counted in
}

func (c ChunkRef) End() int64      { return c.Offset + c.Length }
func (c ChunkRef) Extent() Extent  { return Extent{Offset: c.Offset, Length: c.Length} }
func (c ChunkRef) IsLive() bool    { return c.Died == 0 }
func (c ChunkRef) IsZeroRef() bool { return c.Chunk.IsZero() }

// VisibleAt reports whether the snapshot at cut k sees this ref: born before
// k, and still live at k.
func (c ChunkRef) VisibleAt(k SnapshotCut) bool {
	return c.Born < k && (c.IsLive() || k <= c.Died)
}

// Clip is the part of the ref over e, its chunk run adjusted to match; a ref
// with zero Length when they do not overlap.
func (c ChunkRef) Clip(e Extent) ChunkRef {
	part := c.Extent().Intersect(e)
	c.Skip += part.Offset - c.Offset
	c.Offset, c.Length = part.Offset, part.Length
	return c
}

// Chunk is one content-addressed chunk and where its bytes are: the block
// that carries it, and its body's position and length there.
type Chunk struct {
	Hash     ChunkHash
	Block    BlockName
	Position int64
	Length   int64
	Refcount int64 // live refs plus history refs
}

// Block is one remote object.
type Block struct {
	Name       BlockName
	State      BlockState
	NotBefore  time.Time  // store time: the earliest the deleter may delete it, set at retirement
	MarkedAt   time.Time  // store time of its move to deleted, which the delete compares with the next recheck; zero in any other state
	Live       int64      // chunk records naming it with a nonzero refcount
	Dead       int64      // bytes of carried chunks dead here
	DeadAt     time.Time  // store time Dead last grew
	Size       int64      // the block's encoded bytes
	Carried    []Carried  // every chunk it carries, in order; written once
	Encodings  []Encoding // the transforms its bodies use, as the put's census reported them; written once
	Generation uint8      // 0 from offload; one above its highest source from compaction
}

// Retired reports a block no referenced chunk record names: retired, or on
// its way past it.
func (b Block) Retired() bool { return b.Live == 0 && b.State != BlockLive }

type BlockState uint8

const (
	BlockLive BlockState = iota
	BlockRetired
	BlockDeleted
)

var blockStates = []string{BlockLive: "live", BlockRetired: "retired", BlockDeleted: "deleted"}

func (s BlockState) String() string                { return enumString(blockStates, s) }
func (s BlockState) MarshalText() ([]byte, error)  { return enumMarshal(blockStates, s) }
func (s *BlockState) UnmarshalText(b []byte) error { return enumUnmarshal(blockStates, s, b) }

// Carried is one chunk a block carries and its body's encoded length there.
type Carried struct {
	Hash   ChunkHash
	Length int64
}

// Encoding is one transform a block's bodies use: its ID and version,
// whether it changed the bytes, and each material it used.
type Encoding struct {
	Transform uint16
	Version   uint8
	Applied   bool
	Material  []MaterialRef
}

// MaterialRef is one material a transform used, in the block's namespace.
type MaterialRef struct {
	Kind, ID    string
	Fingerprint [32]byte
}

// EncodingCount is one census entry: the block records of a namespace whose
// encodings name this transform, version and material, retired and deleted
// ones included until pruned (RFC 5 §5.3).
type EncodingCount struct {
	Transform uint16
	Version   uint8
	Material  MaterialRef // zero for a transform that takes none
	Blocks    int64
}

// Class is what metadata says of an offset below a file's size.
type Class uint8

const (
	// Hole: never written, or deallocated. Reads as zeros.
	Hole Class = iota + 1
	// Uncarved: written, with no current chunk. Only the journal can serve
	// it; without it the offset is Lost.
	Uncarved
	// Carved: a current ref covers it.
	Carved
)

var classes = []string{Hole: "hole", Uncarved: "uncarved", Carved: "carved"}

func (c Class) String() string                { return enumString(classes, c) }
func (c Class) MarshalText() ([]byte, error)  { return enumMarshal(classes, c) }
func (c *Class) UnmarshalText(b []byte) error { return enumUnmarshal(classes, c, b) }

// Span is one run of a covering lookup or an allocation answer.
type Span struct {
	Extent
	Class     Class
	Ref       ChunkRef       // the covering ref, clipped to the span, when Carved
	Overwrite JournalVersion // when an overwrite record made it Uncarved, that record's version
	// Hidden and Continues are set only by Content.CoveringRecords, the
	// lookup an offload plan asks, where a carved span is one stored
	// record's. Hidden is, when an overwrite record made the span Uncarved,
	// each ref the record hides, clipped to the span, in offset order, one
	// entry per stored record: an offload commit over the span cuts each.
	// Continues reports that the span's first ref is a further piece of the
	// stored record the span before it ended in.
	Hidden    []ChunkRef
	Continues bool
	Applied   JournalVersion // the file's applied when the lookup read it
	// Loc is where Ref's chunk is, when Carved and not a zero ref; zero when
	// its chunk record is gone, names a deleted block or names a block with
	// no record. Only the covering lookups set it: a clone's batches and
	// Allocation read the same runs without it.
	Loc Location
}

// Location is where a chunk's body is: its block, its position and length
// there, the block's encoded size, and the encodings its block record lists,
// which a fetch decodes the body under. It carries no refcount. Two locations
// name the same place when their block, position, length and size agree;
// Encodings is shared by every location of one block, and read only.
type Location struct {
	Block                       BlockName
	Position, Length, BlockSize int64
	Encodings                   []Encoding
}

// Budget is K and the keys an offload commit writes per item at their worst
// case, so a caller packing a commit keeps it within K. A zero ref takes
// NewRef as its bound. A ref naming a chunk the block does not carry is
// not counted: no commit makes one.
type Budget struct {
	K int // the most keys one transaction may write
	// NewRef is a ref the commit writes: the ref, its reverse key, and its
	// chunk record written twice, repointed to the block and then counted,
	// or once with the record of the live block it is adopted from. A ref
	// that refs committed since its plan cut into several written parts
	// takes a ref and a reverse key more for each further part, which its
	// plan could not count.
	NewRef int
	// Replaced is each cut a new ref makes in an existing ref, a piece this
	// commit wrote included: the ref's delete and its reverse key's, at
	// worst the two pieces left and their reverse keys, and its chunk
	// record. A cut that leaves no piece may drop the chunk's count to zero,
	// and writes the block record and its GC index key in their place. A
	// pending removal that hides part of a piece adds a ref and a reverse
	// key for each further piece it leaves.
	Replaced int
	// Block is a block commit's own: the intent's delete, the block record,
	// its GC index key when it is born retired, and the census delta of its
	// encodings when it has any.
	Block int
	File  int // each file in the commit: its offload fence
}

// ChunkAt is one chunk a block carries: its hash, and its body's position
// and encoded length in the block.
type ChunkAt struct {
	Hash             ChunkHash
	Position, Length int64
}

// FileCommit is one file's share of a block commit: the refs the pass
// carved for it, with the content versions it was offered at.
type FileCommit struct {
	Share ShareID
	File  FileID
	Epoch uint64 // the primary's epoch the pass ran under
	Refs  []ChunkRef
}

// BlockCommit is everything one stored block's commit records.
type BlockCommit struct {
	Namespace NamespaceID
	Name      BlockName // zero for a zero-ref commit, which carries no chunks
	Size      int64     // the block's encoded bytes
	Chunks    []ChunkAt
	Files     []FileCommit
	Encodings []Encoding // the put's census, recorded on the block
}

// CommitResult is, per file, the extents now offloaded: refs applied, and
// refs found already committed. Refs dropped or refused are absent, and the
// journal offers them again.
type CommitResult map[FileID][]Extent

// IntentDomain is what a put intent's epoch is the epoch of.
type IntentDomain uint8

const (
	DomainShard IntentDomain = iota + 1
	DomainGC
)

// Intent is a put intent: the name may still be put and committed, under
// the epoch of its domain; for a shard, by the primary named.
type Intent struct {
	Domain    IntentDomain
	ID        uint64
	Epoch     uint64
	Node      [16]byte
	NodeEpoch uint64
}

// RemovalKind is the operation a removal record recorded.
type RemovalKind uint8

const (
	RemoveTruncate RemovalKind = iota + 1
	RemoveDeallocate
	RemoveRelease
	RemoveClone
)

var removalKinds = []string{RemoveTruncate: "truncate", RemoveDeallocate: "deallocate", RemoveRelease: "release", RemoveClone: "clone"}

func (k RemovalKind) String() string                { return enumString(removalKinds, k) }
func (k RemovalKind) MarshalText() ([]byte, error)  { return enumMarshal(removalKinds, k) }
func (k *RemovalKind) UnmarshalText(b []byte) error { return enumUnmarshal(removalKinds, k, b) }

// Removal is an extent a truncate, deallocate, release or clone removed, at
// the journal version of that operation, and how far dropping its refs has
// got. While it is not done it masks what it has not yet dropped.
type Removal struct {
	Version JournalVersion
	Extent  Extent
	Kind    RemovalKind
	Cut     SnapshotCut // the cut its phase 1 read
	Cursor  int64       // refs below this offset are dropped
	Done    bool
	// OvSpan is the File's MaxOverwrite at phase 1, the bound phase 2's
	// history scan needs once a release has deleted the File.
	OvSpan int64
	// HoleCredit says phase 1 found more holes in the extent than it reads,
	// charged off all its bytes, and left each masked hole's bytes to be
	// given back by whichever transaction drops or replaces it.
	HoleCredit bool
	// Charge is the change to the File's Charged the phase-2 batches have
	// gathered — hole bytes given back, a clone's source holes taken off —
	// which the transaction that sets Done folds in once.
	Charge int64
	// FileVersion is the deleted File's Version, Kind RemoveRelease only: it
	// names the File's version-floor entry, which the prune deletes.
	FileVersion JournalVersion
	// Shard is the shard the removal's index entry was written under: the
	// File's at phase 1.
	//
	// decision: the record carries the shard because the prune must delete
	// the index entry under it, and a release's prune runs after the File
	// that holds the shard is gone. A move of the file to another shard must
	// therefore rewrite this field with the entry it re-keys. Drop it if the
	// prune ever learns the shard another way.
	Shard uint64
	Clone *CloneSpec // Kind RemoveClone only
}

// Masks reports whether the removal hides content at version v over e: it is
// not done, overlaps e, and is newer than v.
func (r Removal) Masks(v JournalVersion, e Extent) bool {
	return !r.Done && r.Extent.Overlaps(e) && v.Less(r.Version)
}

// CloneSpec is what a clone adopts from, carried on its destination's
// removal so the clone resumes from that record alone.
type CloneSpec struct {
	SrcShare       ShareID
	Src            FileID
	SrcOff, DstOff int64
	Len            int64
	AsOf           JournalVersion // the source's change version it was read at
}
