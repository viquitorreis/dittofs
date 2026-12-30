package engine

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// opKind is what a pending operation does to its file.
type opKind uint8

const (
	opWrite opKind = iota + 1
	opTruncate
	opDeallocate
	opClone // a clone's journal step: its extent, the size raised to the extent's end
)

// pendingOp is one operation the journal holds and block metadata has not
// recorded: its version, its kind, the extent it covers and the clock's time
// when it was staged. It never holds the operation's bytes, which the journal
// alone keeps.
type pendingOp struct {
	version   journal.Version
	kind      opKind
	extent    journal.Extent  // a truncate's Off is the size it sets, its Len zero
	at        time.Time       // the clock's time when staged: the file's change time
	setsMtime bool            // the operation moves the file's modification time
	grow      bool            // a truncate at or above the replayed size: committed by the group commit, no phase 1
	over      []entity.Extent // the runs the journal named as superseded by the write, merged: a replay's, nil on the live path
	lost      []entity.Extent // the runs of a write the journal dropped after its sync, merged: they commit lost, charging nothing
	unsynced  []entity.Extent // the runs of lost that corrupt losses of records never synced named: see dropCovered
	claimed   bool            // a batch claimed it: that batch's settle releases the claim
	held      bool            // a removal's phase 1 holds it: no batch's settle releases it
	dropped   bool            // a failed window dropped it while claimed or held: it no longer exists, its Done has run
	copy      bool            // a clone's copy of a source run: its clone's phase 1 records it, through Copied
	done      func()          // the write's WriteOpts.Done, called once its existence commits or it is dropped
}

// fileEntry is one file's state: its pending operations in version order,
// the writes admitted and not yet inserted, and the clones registered on it.
// It exists only while it holds something.
type fileEntry struct {
	mu     sync.Mutex
	staged sync.Cond // signalled, under mu, as an admitted write leaves writing
	dead   bool      // removed from its shard: a caller that finds it so looks again
	ops    []pendingOp
	// drops counts the operations marked dropped in place, which leaves
	// len(ops) and its last version unchanged; overlayView reads it to know
	// the cached overlay is stale.
	drops uint64
	// overlay is the cached answer of replay over ops. Every op enters through
	// insert, which folds the newest into it and invalidates it for any other,
	// and markLost invalidates it for a run a write lost; every other change
	// either removes ops, so the length moves, or marks one dropped, which
	// drops counts. Guarded by mu.
	overlayValid   bool
	overlay        Overlay
	overlayPending bool
	overlayLen     int
	overlayDrops   uint64
	inBatch        bool            // a group commit batch claimed its leading operations
	staging        bool            // a removal waits out the writes admitted before it: no other is admitted meanwhile
	batchDone      chan struct{}   // closed when that batch returns
	writing        []entity.Extent // admitted writes not yet inserted, one per write
	regs           []*reg          // the clones registered on the file
	done           []*doneClone    // the done clones remembered with the file as source or destination
	guarded        atomic.Bool     // a removal holds the file's guard: read without mu by a capture
	guardDone      chan struct{}   // non-nil while a removal or an offload pass holds the guard, closed when it is released
	removing       *entity.Extent  // the extent of the removal in flight, until its phase 1 ends
	resuming       chan struct{}   // non-nil while the file's removals run, closed as the run ends
	// stagedBytes is the bytes Write staged since the file's last offloaded
	// pass, which offloadDue reads as the file's dirty bytes.
	//
	// ponytail: the count goes with the entry, dropped once the file holds
	// nothing: when its writes' existence commits, about existence_age after its
	// oldest uncommitted write, or at once on an fsync or another file's group
	// commit; a retried commit or a done clone keeps it longer. So a file
	// staging less than a block target between commits is never due by size,
	// only by max_age or pressure. And since existence_age is far shorter than
	// max_age, a file due by age has almost always lost its count, and
	// offloadDue packs it as a whole block target: small files due by age go at
	// most Workers to a pass, so 100k files of 4 KiB take 782 passes where, by
	// bytes, one pass of 128 targets of 4 MiB holds them all. A pass cut at its
	// limit, if it ends in the file's Done, zeroes the count, so the rest of a
	// large file due by size waits, short of pressure or a full block target of
	// new writes, until its oldest dirty write reaches max_age. The count is an
	// estimate too: an overwrite counts twice, a truncate or deallocation does
	// not lower it, and a clone's copies or a write replayed after a restart are
	// not counted. It undercounts twice more: the Done of a pass zeroes the
	// writes staged while the pass ran, not only after a cut, and once the
	// entry drops, one small write starts a new entry at a small count, so a
	// file with many dirty bytes packs at that count rather than as a whole
	// block target. Replace it with a per-file dirty-bytes figure from the
	// journal before offload is on by default.
	stagedBytes int64
}

// empty reports the entry holds nothing. The caller holds mu.
func (fe *fileEntry) empty() bool {
	return fe.idle() && len(fe.done) == 0 && fe.resuming == nil
}

// idle reports the entry holds nothing but done clones, which are a memory
// and no work: nothing of the file is pending or running. The caller holds mu.
func (fe *fileEntry) idle() bool {
	return len(fe.ops) == 0 && !fe.inBatch && len(fe.writing) == 0 && len(fe.regs) == 0 && fe.guardDone == nil
}

// awaitWrites waits until busy, a test of the writes admitted to the file,
// answers false, the entry's lock released while it waits, or until ctx
// ends, answering its error. The caller holds the entry's lock.
func (fe *fileEntry) awaitWrites(ctx context.Context, busy func() bool) error {
	if !busy() {
		return nil
	}
	stop := context.AfterFunc(ctx, func() {
		fe.mu.Lock()
		fe.staged.Broadcast()
		fe.mu.Unlock()
	})
	defer stop()
	for busy() && ctx.Err() == nil {
		fe.staged.Wait()
	}
	return ctx.Err()
}

// stageAfterWrites waits out every write admitted to the file, as
// awaitWrites does, admitting no other meanwhile, so an operation staged
// next goes in after them and a stream of writes cannot hold it off. The
// caller defers endStaging.
func (fe *fileEntry) stageAfterWrites(ctx context.Context) error {
	if len(fe.writing) > 0 {
		fe.staging = true
	}
	return fe.awaitWrites(ctx, func() bool { return len(fe.writing) > 0 })
}

// endStaging admits writes again after stageAfterWrites, waking those held.
// The caller holds the entry's lock.
func (fe *fileEntry) endStaging() {
	if fe.staging {
		fe.staging = false
		fe.staged.Broadcast()
	}
}

// newer is the newer of two versions.
func newer(a, b journal.Version) journal.Version {
	if a.Compare(b) < 0 {
		return b
	}
	return a
}

// runAll runs each of fs, in order: the Dones of operations that left an
// entry, called once its lock is released.
func runAll(fs []func()) {
	for _, f := range fs {
		f()
	}
}

// fileShards is the count of shards the entry map is split into, each with
// its own lock held only to look up, insert or remove.
const fileShards = 64

type fileShard struct {
	mu sync.Mutex
	m  map[entity.FileID]*fileEntry
}

// files is the per-file state of every file with something pending, keyed by
// file: one entry per file, never a stripe two files share. A shard's lock is
// held to look up, insert or remove an entry only, never while an entry's lock
// is waited on or across a call out of the package.
//
// ponytail: per-file state lives while the file has something pending and is
// dropped after; its count is bounded by the files active in the last
// existence age plus those open. This bound is a proposal, not a measurement.
// Bound it explicitly, with eviction of idle entries, if a count of per-file
// states grows with the namespace rather than the working set.
type files struct {
	shards      [fileShards]fileShard
	clock       Clock
	waits       lockWaits // area file_state
	afterLookup func()    // a test's seam: between lockFor's lookup and its lock
	// removals is bumped under an entry's lock whenever committed operations
	// leave it, so a reader that read block metadata and an entry apart can
	// tell a commit landed between them.
	//
	// ponytail: one counter for every file, so a commit to any file makes an
	// Allocation pass of another read again, and steady commits elsewhere can
	// hold a pass to its deadline. Keep one per file, beside the entry and
	// outliving it, once those retries show in a profile or a call times out.
	removals atomic.Uint64
}

func newFiles(c Clock) *files {
	fs := &files{clock: c}
	for i := range fs.shards {
		fs.shards[i].m = map[entity.FileID]*fileEntry{}
	}
	return fs
}

// shardOf is f's shard. A FileID is random, so its first bytes spread files
// evenly.
func (fs *files) shardOf(f entity.FileID) *fileShard {
	return &fs.shards[binary.LittleEndian.Uint64(f[:8])%fileShards]
}

// entryOf is f's entry, or nil when f has none. It never inserts one, so a
// lookup of a file with nothing pending allocates nothing.
func (fs *files) entryOf(f entity.FileID) *fileEntry {
	sh := fs.shardOf(f)
	sh.mu.Lock()
	fe := sh.m[f]
	sh.mu.Unlock()
	return fe
}

// entryFor is f's entry, inserted when f has none.
func (fs *files) entryFor(f entity.FileID) *fileEntry {
	sh := fs.shardOf(f)
	sh.mu.Lock()
	fe := sh.m[f]
	if fe == nil {
		fe = &fileEntry{}
		fe.staged.L = &fe.mu
		sh.m[f] = fe
	}
	sh.mu.Unlock()
	return fe
}

// lockOf is f's entry, locked, or nil when f has nothing pending: for a call
// that only reads. An entry a lockFor inserted and has not locked yet holds
// nothing, so it answers nil too, and removes it: that lockFor then finds it
// dead and inserts another.
func (fs *files) lockOf(f entity.FileID) *fileEntry {
	for {
		fe := fs.entryOf(f)
		if fe == nil {
			return nil
		}
		fs.lock(fe)
		if fe.dead {
			fe.mu.Unlock()
			continue
		}
		if fe.empty() {
			fs.unlock(f, fe)
			return nil
		}
		return fe
	}
}

// lockFor is f's entry, locked, inserted when f has none: for a call that
// adds to it.
func (fs *files) lockFor(f entity.FileID) *fileEntry {
	for {
		fe := fs.entryFor(f)
		if fs.afterLookup != nil {
			fs.afterLookup()
		}
		fs.lock(fe)
		if !fe.dead {
			return fe
		}
		fe.mu.Unlock()
	}
}

// unlock releases fe, f's entry, removing it from its shard once it holds
// nothing. The shard's lock is taken while fe's is held, never the other way.
func (fs *files) unlock(f entity.FileID, fe *fileEntry) {
	if fe.empty() {
		sh := fs.shardOf(f)
		sh.mu.Lock()
		if sh.m[f] == fe {
			delete(sh.m, f)
		}
		sh.mu.Unlock()
		fe.dead = true
	}
	fe.mu.Unlock()
}

// lock takes fe's lock, recording any wait for it in the file_state series.
func (fs *files) lock(fe *fileEntry) {
	fs.waits.lock(&fe.mu, fs.clock)
}

// lockWaits is one area's engine_lock_wait_seconds series: the waits for its
// locks, counted and summed. A file's lock taken without waiting records
// nothing, so that area counts contended takes; the work queue's lock is the
// scheduler's own, so that area counts every post, waited or not, beside the
// contended takes of the removal lists' lock.
//
// ponytail: a count and a sum, not RFC 8 §14's histogram, so a scrape gives
// the mean contended wait but no tail. Add the buckets when the engine's
// metrics are exported, which is where an exporter first reads this.
type lockWaits struct {
	count   atomic.Int64
	total   atomic.Int64 // nanoseconds
	waiting atomic.Int64 // callers waiting now
}

// lock takes mu, recording any wait for it by clock.
func (w *lockWaits) lock(mu *sync.Mutex, clock Clock) {
	if mu.TryLock() {
		return
	}
	start := clock.Elapsed()

	w.waiting.Add(1)
	mu.Lock()
	w.waiting.Add(-1)
	w.record(clock.Elapsed() - start)
}

// record counts one wait of d.
func (w *lockWaits) record(d time.Duration) {
	w.count.Add(1)
	w.total.Add(int64(d))
}

// series is the waits so far, as Stats answers them.
func (w *lockWaits) series() Series {
	return Series{Count: w.count.Load(), Total: time.Duration(w.total.Load())}
}

// timedMutex is a mutex whose waits are recorded in its area's series.
type timedMutex struct {
	sync.Mutex
	clock Clock
	waits *lockWaits
}

// Lock takes m, recording any wait for it.
func (m *timedMutex) Lock() {
	m.waits.lock(&m.Mutex, m.clock)
}

// oldestWrite is the time of the oldest pending write that was not dropped, or
// now when none is pending. The caller holds the entry's lock.
func (fe *fileEntry) oldestWrite(now time.Time) time.Time {
	for _, op := range fe.ops {
		if op.kind == opWrite && !op.dropped {
			return op.at
		}
	}

	return now
}

// stagedBytes is f's staged bytes, read under its entry's lock; zero when f
// has no entry.
func (fs *files) stagedBytes(f entity.FileID) int64 {
	fe := fs.lockOf(f)
	if fe == nil {
		return 0
	}
	n := fe.stagedBytes
	fs.unlock(f, fe)
	return n
}

// offloaded zeroes f's staged bytes, as a pass that offloaded f does at its
// Done.
//
// decision: reached only from a test until the offload pass, which calls it
// at each file's Done, lands; it is here so Write's count has its reset
// beside it.
func (fs *files) offloaded(f entity.FileID) {
	if fe := fs.lockOf(f); fe != nil {
		fe.stagedBytes = 0
		fs.unlock(f, fe)
	}
}
