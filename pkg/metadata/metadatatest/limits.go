package metadatatest

// The smallest batches a store opens with, for a test forcing small ones.
const (
	// FixedEntries is the records every batch may write beside its keys.
	FixedEntries = 5
	// FloorKeys is the key budget's floor, the keys one chunk's offload
	// commit may write: a store refuses a smaller K.
	FloorKeys = 16
	// FloorEntries is the smallest transaction entry limit a store opens
	// over, which leaves K at FloorKeys.
	FloorEntries = FixedEntries + FloorKeys
)
