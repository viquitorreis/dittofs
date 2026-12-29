package metadata

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// ErrLimits is a backend whose limits cannot hold a record this store
// writes at its worst case, or one chunk's offload commit; or, at a commit,
// a block whose own keys pass K.
var ErrLimits = errors.New("metadata: backend limits too small")

// maxCarried is the most chunks one block may carry, the block format's cap.
const maxCarried = 1024

// decision: the floor counts maxBlockMaterials key-record reads, the most
// materials one block's encodings may name, since the store cannot ask the
// chain how many it pins. A chain pins one data key per encrypting stage and
// none for compression, so 4 covers every chain the transforms define with
// room. Raise it, and the floor with it, when a transform pins more.
const maxBlockMaterials = 4

// maxKeyRecordID is the longest key-record ID the floor counts: an export
// key's, a big-endian uint64 generation and a minted ID.
//
// decision: the key-record view stores an ID of any length, so a longer one
// read by a commit would pass the bytes the floor counts. The key provider
// mints a UUID, which an export key's ID prefixes with its generation; raise
// this when an ID is longer.
const maxKeyRecordID = generationLen + len(uuid.UUID{})

const generationLen = 8 // an export key's uint64 generation

// Budget is entity.Budget, the metadata contract's.
type Budget = entity.Budget

// The per-item keys of Budget, as commitBlock writes them at their worst.
const (
	refKeys        = 2                               // a ref and its reverse key, written or deleted
	gcIndexKeys    = 1                               // a retired block's GC index key
	retireKeys     = 1 + gcIndexKeys                 // a block retired: its record and its GC index key
	chunkKeys      = 1                               // a chunk record
	intentKeys     = 1                               // the put intent's delete
	censusKeys     = 1                               // the census delta of a new block's encodings
	budgetNewRef   = refKeys + 2*chunkKeys           // the ref, its reverse key, its chunk record written twice
	budgetReplaced = refKeys + chunkKeys + 2*refKeys // the ref and reverse key deleted, the chunk record, two pieces and theirs
	budgetFile     = 1                               // the offload fence
	// The intent's delete, the block record, its GC index key and its census
	// delta.
	budgetBlock = intentKeys + retireKeys + censusKeys
	// A cut keeping no piece retires its chunk's block instead: it must stay
	// within Replaced, which the engine plans each replaced ref at.
	_ = uint(budgetReplaced - (chunkKeys + refKeys + retireKeys))
	// floorKeys bounds the keys the commit of one 1-byte chunk in a block of
	// its own writes, RFC 6's floor: one new ref, which lands inside one
	// existing ref and splits it, one block and one file. A larger chunk, or
	// one many refs name, may need more, and the engine ends the stretch
	// before it, down to one byte past the stretch's start.
	//
	// decision: the floor holds refs no pending removal masks. A removal not
	// yet pruned that hides parts of the split's sides, or of the new ref,
	// leaves one more piece, a ref and its reverse key, for each hidden part,
	// and a hidden part of the new ref costs one more cut, so such a commit
	// may charge more than K at the floor, and the commit leaves its file
	// out until the removal's phase 2 prunes it. Count those pieces in the
	// floor if a file is ever seen held back by them.
	//
	// ponytail: the floor counts the offload commit alone. A removal's
	// phase-2 batch takes one item of each kind until K reaches 4 + kinds ×
	// batchItemKeys, today 34 keys for a removal and 54 for a clone, so below that
	// it can write more than K. Raise the floor to 54, or size phase-2
	// batches by their items' keys, when a backend reports limits giving a
	// K below 54.
	//
	// ponytail: no history move is counted, since no snapshot cut is
	// recorded yet and a replaced ref moves nowhere. When cuts land, count
	// the moves a replaced ref under a live cut makes in Replaced, the
	// floor and the commit's own charge, fileCost.
	floorKeys = budgetNewRef + budgetReplaced + budgetBlock + budgetFile
)

// Budget is the store's key budget and the per-item counts its offload
// commit writes, from the limits the backend reported at Open.
func (c Content) Budget() Budget {
	return Budget{K: c.s.k, NewRef: budgetNewRef, Replaced: budgetReplaced, Block: budgetBlock, File: budgetFile}
}

// cost is one key's worst case: its encoded key, its value, and the
// conflict range the backend charges for reading or guarding the key, which
// is the key again.
type cost struct{ key, value int }

func (c cost) bytes() int { return 2*c.key + c.value }

func keyCost(key, value []byte) cost { return cost{len(key), len(value)} }

// worstCosts are the worst cases of every key kind a batch writes, each from
// the real encoders at their largest values, and of the keys an offload
// commit reads with conflict tracking and does not write, as their bytes:
// each read's key and its conflict range, since it stores no value. RFC 6
// §5.2's tracked read of the offload fence is also a write, so fixed
// already counts it.
//
// decision: an offload commit's per-item reads (the file record, the
// share's namespaces, a chunk record and the block it names, the key
// records of a kept ref's block) are not counted. Each is far smaller than
// b, the worst record's cost, which every key an item writes is charged,
// and that slack covers them.
func worstCosts() (perKey, fixed []cost, reads int) {
	var (
		share = entity.ShareID{}
		file  = entity.FileID{}
		ns    = entity.NamespaceID{}
		h     = entity.ChunkHash{}
		name  = entity.BlockName{}
		big   = int64(math.MaxInt64)
		v     = entity.VersionOf(math.MaxUint64)
	)
	// decision: the worst block record carries no encodings. A new block
	// names at most maxCensusEntries transforms and keys, each a kind and a
	// key ID of bounded length, under 2 KiB for maxBlockMaterials keys beside
	// maxCarried carried chunks, and the slack of every cheaper key charged
	// this cost holds them. Count the worst encodings here when a backend's
	// value limit comes within a few KiB of this record.
	carried := make([]entity.Carried, maxCarried)
	block := entity.Block{State: entity.BlockRetired, NotBefore: time.Unix(1<<40, 0), DeadAt: time.Unix(1<<40, 0),
		Live: big, Dead: big, Size: big, Carried: carried}
	ref := entity.ChunkRef{Length: big, Skip: big, Oldest: v, Newest: v, Born: math.MaxUint64, NSGen: math.MaxUint32}
	// IDs of 0x00 bytes, each escaped to two in a key, make the longest total.
	entry := censusEntry{
		material: entity.MaterialRef{
			Kind: string(make([]byte, maxMaterialKind)),
			ID:   string(make([]byte, maxMaterialID)),
		},
	}
	delta := censusDelta{
		entries: slices.Repeat([]censusEntry{entry}, maxCensusEntries),
	}
	perKey = []cost{
		keyCost(censusDeltaKey(ns, [32]byte{}), encodeCensusDelta(delta)),
		keyCost(censusTotalKey(ns, entry), encodeCensusTotal(big)),
		keyCost(refKey(share, file, big), encodeRef(ref)),
		keyCost(reverseKey(ns, h, share, file, big, math.MaxUint64), encodeEmpty()),
		keyCost(chunkKey(ns, h), encodeChunk(chunkRecord{Chunk: entity.Chunk{Position: big, Length: big, Refcount: big}, Stamp: math.MaxUint64})),
		keyCost(blockKey(ns, name), encodeBlock(block)),
		keyCost(retiredKey(ns, time.Unix(1<<40, 0), name), encodeEmpty()),
		keyCost(deletedKey(ns, name), encodeDeletedAt(time.Unix(1<<40, 0))),
		keyCost(overwriteKey(share, file, big), encodeOverwrite(overwrite{Extent: entity.Extent{Offset: big}, Version: v, Born: math.MaxUint64})),
		keyCost(holeKey(share, file, big), encodeHole(hole{Extent: entity.Extent{Offset: big}, Version: v, Born: math.MaxUint64})),
	}
	removal := entity.Removal{Version: v, Extent: entity.Extent{Offset: big, Length: 0}, Kind: entity.RemoveClone, Cut: math.MaxUint64,
		Cursor: big, Clone: &entity.CloneSpec{SrcOff: big, DstOff: big, Len: big, AsOf: v}}
	fixed = []cost{
		keyCost(removalKey(share, file, v), encodeRemoval(removal)),
		keyCost(removalIndexKey(share, math.MaxUint64, file, v), encodeEmpty()),
		keyCost(existenceFenceKey(share, file), encodeFence(fence{math.MaxUint64, math.MaxUint64})),
		keyCost(offloadFenceKey(share, file), encodeFence(fence{math.MaxUint64, math.MaxUint64})),
		{key: len(fileKey(share, file)), value: 1 << 10}, // the File record a batch may rewrite
	}
	// A key record's ID of 0x00 bytes, each escaped to two, is its longest key.
	material := keyRecordKey(ns, keys.KeyData, make([]byte, maxKeyRecordID))
	reads = cost{key: len(intentKey(ns, name))}.bytes() + cost{key: len(nodeKey(entity.NodeID{}))}.bytes() +
		maxBlockMaterials*cost{key: len(material)}.bytes()
	return perKey, fixed, reads
}

// keyBudget is K: the most keys one batch may write or delete, from the
// limits the backend reports, never configured.
//
//	K = min(⌊(T − F) / b⌋, E − e)
//
// with T and E the transaction's byte and entry limits, b the worst cost of
// one key, F the bytes of a batch's fixed records and of an offload commit's
// tracked reads, and e the entries of the fixed records. It refuses a
// backend whose key or value limit is below a record's worst case, and one
// whose K is below the floor, the keys one chunk's offload commit writes.
func keyBudget(l kv.TxnLimits) (int, error) {
	perKey, fixed, reads := worstCosts()
	b, F := 0, 0
	for _, c := range perKey {
		if c.key > l.Key || c.value > l.Value {
			return 0, fmt.Errorf("%w: a record of %d+%d bytes past the key or value limit", ErrLimits, c.key, c.value)
		}
		b = max(b, c.bytes())
	}
	for _, c := range fixed {
		if c.key > l.Key || c.value > l.Value {
			return 0, fmt.Errorf("%w: a record of %d+%d bytes past the key or value limit", ErrLimits, c.key, c.value)
		}
		F += c.bytes()
	}
	F += reads
	k := (l.TxnBytes - F) / b
	if l.TxnEntries > 0 {
		k = min(k, l.TxnEntries-len(fixed))
	}
	// One chunk's offload commit must fit, or the engine cannot end a
	// stretch before a chunk that would pass K.
	if k < floorKeys {
		return 0, fmt.Errorf("%w: K is %d keys, below the floor of %d one chunk's offload commit writes", ErrLimits, k, floorKeys)
	}
	return k, nil
}
