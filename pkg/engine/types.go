package engine

import (
	"context"
	"sort"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/syncer"
)

// Settings are the engine's node-level settings, handed to Apply. Every one
// is required: a duration or a size must be positive, a fraction inside
// (0, 1), and the retry floor and caps ordered as Apply checks.
type Settings struct {
	ExistenceAge        time.Duration // existence_age: how long a write's existence may stay uncommitted
	GroupCommitMaxFiles int           // group_commit.max_files: the most files one group commit batch holds
	CloneMaxLen         int64         // clone_max_len: the longest extent one Clone takes, in bytes

	OffloadRetryMin         time.Duration // offload.retry_min: the offload and removal retry backoff's floor
	OffloadRetryMax         time.Duration // offload.retry_max: its cap
	OffloadRetryMaxPressure time.Duration // offload.retry_max_pressure: its cap under capacity pressure
	RemovalRescan           time.Duration // removal.rescan: how often each served shard's unfinished removals are read again
	// decision: RepackThreshold and EvictionTarget are validated but read by
	// nothing yet: their reader is the eviction loop, which comes with
	// offload, and until then a journal repacks only when a write is refused
	// (relieve). A loop of its own for repack alone would need settling what
	// capacity means for an unbounded journal and when to stop repacking
	// bytes a repack cannot free. Wire it ahead of offload if refusals are
	// seen spending repack time on the write path.
	RepackThreshold float64 // eviction.repack_threshold: the unreclaimed fraction of a journal's capacity that requests a repack
	EvictionTarget  float64 // the eviction occupancy target: the fraction of a journal's maximum footprint eviction frees down to
	FillLowWater    float64 // the fill low-water mark: the free fraction of a journal's maximum footprint below which a demanded extent is not filled
}

// Share is one share's storage binding, as Start and Bind take it.
type Share struct {
	ID        entity.ShareID
	Tag       journal.ShareTag   // the share's tag in every journal
	Shard     entity.ShardID     // the share's own shard, which keys a clone's source open
	Namespace entity.NamespaceID // the share's write namespace: a clone's two shares must share it
	Limit     int64              // the share's journal limit, in bytes
	State     ShareState
	// Store is the share's remote block store, as the syncer registered it
	// (RFC 8 §12.1); zero while no flow is opened, and not validated, since
	// nothing reads it yet. A served share's Bind logs a change and keeps
	// the Store it was bound with.
	Store    syncer.StoreID
	Settings ShareSettings // validated by Start and Bind (RFC 8 §2.4)
}

// ShareSettings are one share's settings, carried on its Share. Every one is
// required and must be positive.
type ShareSettings struct {
	MaxAge            time.Duration // offload.max_age: the longest a file's dirty bytes wait below the dirty-byte threshold before it is offered
	ReadaheadBlocks   int           // readahead.max_blocks: the read-ahead cap, in blocks ahead of one reader
	ReadaheadBytes    int64         // readahead.max_bytes: the read-ahead cap, in bytes ahead of one reader
	SpeculationBudget int64         // the speculation budget: the bytes of speculative fetches in flight for the share
}

// ShareState is what a bound share admits.
type ShareState uint8

const (
	Serving  ShareState = iota + 1 // reads and writes
	Quiesced                       // nothing new admitted: every content call but LossSeq answers ErrDelay (DelayFrozen)
)

// Stats is the engine's counters and conditions, per journal and per share.
// Every map belongs to the caller.
type Stats struct {
	Journals map[string]JournalStats // per device, as Deps.Devices names it
	Shares   map[entity.ShareID]ShareStats
	Node     NodeStats
	// SelfFences is engine_self_fences_total{reason="store"}: each time the
	// node fenced for a store that committed no write transaction.
	SelfFences int64
	// StabilityPoints is engine_stability_points_total.
	StabilityPoints int64
	// WriteRefusals is engine_write_refusals_total.
	WriteRefusals int64
	// PendingExistenceOps is engine_pending_existence_ops' sum: the
	// operations the existence commits committed.
	PendingExistenceOps int64
	// GroupCommitSplits is engine_group_commit_splits_total.
	GroupCommitSplits int64
	// Reads is engine_reads_total by its class label, the remote class absent
	// until the first read served from the remote, and ReadSeconds engine_read_seconds.
	Reads       map[string]int64
	ReadSeconds Series
	// FileStateLockWaits is engine_lock_wait_seconds{area="file_state"}: the
	// contended takes of a file's state lock.
	FileStateLockWaits Series
	// RemovalRuns is engine_removal_runs_total by its result label, over
	// every journal.
	RemovalRuns map[string]int64

	// The offload figures, every one zero or nil until offload records it.
	// DirtyBytes is engine_dirty_bytes and DrainBytesPerSecond
	// engine_drain_bytes_per_second, each summed over the shares; DrainTime
	// is engine_drain_seconds, the node's dirty bytes at its drain rate, not
	// a sum of the shares' times, as they drain at once. DrainTime is zero
	// only with no dirty bytes; dirty bytes at a zero rate, an idle drain or
	// a remote that takes nothing, are the largest time.Duration, so a
	// stalled offload never reads as drained. OldestUnoffloaded is
	// engine_unoffloaded_oldest_seconds, the largest of the shares'.
	DirtyBytes          int64
	DrainBytesPerSecond float64
	DrainTime           time.Duration
	OldestUnoffloaded   time.Duration
	// RemovalsPending is engine_removals_pending summed over the shares, and
	// OldestRemoval engine_removals_oldest_seconds, the largest of the
	// shares'.
	RemovalsPending int64
	OldestRemoval   time.Duration
	// OffloadPasses is engine_offload_passes_total by its result label.
	OffloadPasses map[string]int64
	// PipelineStateSeconds is engine_pipeline_state_seconds, and
	// PipelineRetries engine_pipeline_retries_total, by their state label.
	PipelineStateSeconds map[string]Series
	PipelineRetries      map[string]int64
	// AttemptsAbandoned is engine_attempts_abandoned_total, and
	// IntentsAbandoned engine_intents_abandoned_total.
	AttemptsAbandoned int64
	IntentsAbandoned  int64
	// FailingFiles is engine_failing_files: the files backed off as failing.
	FailingFiles int64
	// PassesAborted is engine_passes_aborted_total, and IntentMissing
	// engine_intent_missing_total.
	PassesAborted int64
	IntentMissing int64
	// StageBusy is engine_stage_busy_ratio by its stage: carve, assemble,
	// put or commit.
	StageBusy map[string]float64
	// Fetches is engine_fetches_total by its shape label, and FetchBytes
	// engine_fetch_bytes_total, both unset until the first fetch.
	Fetches    map[string]int64
	FetchBytes int64
	// Fills is engine_fills_total by its result label, and FillDeclines its
	// declined fills by their reason label, both unset until the first fill
	// is counted.
	Fills        map[string]int64
	FillDeclines map[string]int64
	// SpeculationBytes is engine_speculation_bytes_total, and
	// SpeculationUsedBytes engine_speculation_used_bytes_total.
	SpeculationBytes     int64
	SpeculationUsedBytes int64
	// Reresolves is engine_reresolves_total.
	Reresolves int64
	// EvictedBytes is engine_evicted_bytes_total, and PacingSeconds
	// engine_pacing_seconds.
	EvictedBytes  int64
	PacingSeconds Series
	// LedgerMismatches is engine_ledger_mismatches_total.
	LedgerMismatches int64
	// ShareTableLockWaits is engine_lock_wait_seconds{area="share_table"}, and
	// WorkQueueLockWaits engine_lock_wait_seconds{area="work_queue"}, beside
	// FileStateLockWaits; the work queue's counts every post, waited or not,
	// and the waits for the lock of a journal's removal lists.
	ShareTableLockWaits Series
	WorkQueueLockWaits  Series
}

// Series is a duration series as a count and a sum.
type Series struct {
	Count int64
	Total time.Duration
}

// WriteOpts is what a write carries besides its bytes.
type WriteOpts struct {
	Suspend entity.TimeMask // the times this write leaves alone
	// Done is called exactly once for every write Write accepted: by the
	// existence commit that records its usage or the commit recording its
	// loss, or by the engine, charging nothing, when it drops the write
	// uncommitted. It is never called if Write fails. Close does not call
	// it for a write it leaves to the next start's recovery: the quota
	// reservation it releases went with the filesystem service, which stops
	// before Close.
	Done func()
}

// WithSuspended returns ctx carrying m, the times a Truncate, Deallocate,
// Delete, Clone or Copy called with it leaves alone, as WriteOpts.Suspend is
// a write's: those the open the call came through suspended. Of them only
// the modification time is one these calls move; the change time moves
// whatever m names. The journal records the mask on the call's removal or
// clone record, so a replayed or rebuilt operation leaves them alone too.
//
// decision: the mask rides the context, as the admitted hook does, rather
// than a parameter of each call, which every caller of them would pass as
// none. Make it a parameter if a second option joins it.
func WithSuspended(ctx context.Context, m entity.TimeMask) context.Context {
	return journal.WithSuspended(ctx, journal.TimeMask(m))
}

// Suspended is the times ctx carries for its call to leave alone
// (WithSuspended), none when it carries none: what the engine reads, and
// what another Content reads at the same calls.
func Suspended(ctx context.Context) entity.TimeMask {
	return entity.TimeMask(journal.Suspended(ctx))
}

// Overlay is a file's size, times and version as its uncommitted operations
// leave them, replayed in version order: a truncate sets Size and SizeSet, and
// each later write raises Size to its end. Written is the runs the pending
// writes hold data in: each write adds its extent, and a truncate, a
// deallocate or a clone's journal step, which its copies then write over,
// cuts what it removes. Versions is every pending operation's version, in
// order, dropped ones too.
type Overlay struct {
	Size         int64 // SizeSet: the size; else the end of the pending writes
	SizeSet      bool  // a truncate is pending, so Size is exact
	Mtime, Ctime time.Time
	Version      entity.JournalVersion
	Versions     []entity.JournalVersion
	// Written[:merged] is sorted and holds no two runs that overlap or touch;
	// the runs after it are as their writes came.
	Written []entity.Extent
	merged  int
}

// overlayTail is how many runs an overlay kept across writes holds past its
// merged ones before compact merges them: a write appends, so it copies the
// runs once in overlayTail writes, and WrittenPast sorts at most as many.
const overlayTail = 64

// Write adds x to the runs o's pending writes hold data in.
func (o *Overlay) Write(x entity.Extent) {
	if !x.IsEmpty() {
		o.Written = append(o.Written, x)
	}
}

// compact merges the runs once overlayTail of them are not, into a new slice,
// since a reader may hold the old one.
func (o *Overlay) compact() {
	if len(o.Written)-o.merged >= overlayTail {
		o.merge()
	}
}

func (o *Overlay) merge() {
	if o.merged < len(o.Written) {
		o.Written = entity.MergeExtents(o.Written)
		o.merged = len(o.Written)
	}
}

// Cut takes x out of the runs o's pending writes hold data in.
func (o *Overlay) Cut(x entity.Extent) {
	o.merge()
	kept := o.Written[:0:0]
	for _, w := range o.Written {
		if !w.Overlaps(x) {
			kept = append(kept, w)
			continue
		}
		kept = appendNonEmpty(kept, w.Intersect(entity.ExtentOf(w.Offset, x.Offset)))
		kept = appendNonEmpty(kept, w.Intersect(entity.ExtentOf(x.End(), entity.EndOfFile)))
	}
	o.Written, o.merged = kept, len(kept)
}

// Above is how many of o's operations have a version above v: those a
// record that applied up to v has not folded.
func (o Overlay) Above(v entity.JournalVersion) int {
	return len(o.Versions) - sort.Search(len(o.Versions), func(i int) bool { return v.Less(o.Versions[i]) })
}

// WrittenPast is how many bytes the pending writes hold data in at or past
// off, each counted once. Every attribute read of a file being written asks
// it, so it sorts only the runs not merged yet, and none for overwrites below
// the file's size.
func (o Overlay) WrittenPast(off int64) int64 {
	past := entity.ExtentOf(off, entity.EndOfFile)
	merged := o.Written[:o.merged]
	reaching := func(at int64) int {
		return sort.Search(len(merged), func(i int) bool { return merged[i].End() > at })
	}
	var n int64
	for _, w := range merged[reaching(off):] {
		n += w.Intersect(past).Length
	}
	var tail []entity.Extent
	for _, w := range o.Written[o.merged:] {
		if w.End() > off {
			tail = append(tail, w.Intersect(past))
		}
	}
	for _, w := range entity.MergeExtents(tail) {
		n += w.Length
		for i := reaching(w.Offset); i < len(merged) && merged[i].Offset < w.End(); i++ {
			n -= w.Intersect(merged[i]).Length // counted above
		}
	}
	return n
}

func appendNonEmpty(es []entity.Extent, e entity.Extent) []entity.Extent {
	if e.IsEmpty() {
		return es
	}
	return append(es, e)
}
