package segment

import (
	"context"
	"errors"
	"fmt"
	"github.com/cubbit/dittofs/internal/labsync"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cubbit/dittofs/pkg/journal/internal/core"
	"github.com/cubbit/dittofs/pkg/journal/internal/format"
	"github.com/cubbit/dittofs/pkg/journal/internal/lockorder"
)

// ErrSegmentFull is returned by Append when the record does not fit even an
// empty segment: nothing was reserved and nothing was written. It is the one
// refusal the roll cannot answer, for a segment that cannot hold the record
// cannot be rolled out of either; every other record that does not fit rolls.
var ErrSegmentFull = errors.New("segment: no room for the record before the seal's reserve")

// ErrStreamClosed is returned by Append after Close: the stream publishes no
// further location, so every caller stops writing.
var ErrStreamClosed = fmt.Errorf("segment: stream closed: %w", core.ErrClosed)

// ErrBadRecord is returned by Append for a record the format could not have
// encoded: an unknown kind, or a write or fill whose payload length differs
// from the extent the header names. The refusal happens before the stream
// takes its lock, so one such call leaves nothing behind — no reserved
// position, no slot, no bytes on the way to storage. Encode errors that
// survive it still panic, as the format's own panics do: they name caller
// bugs the checks here cannot spell.
var ErrBadRecord = errors.New("segment: the record cannot be encoded")

// sealRoom is the bytes a segment's tail must keep for the seal that may
// close it once it holds n records: the marker, one footer entry per record,
// and the trailer.
//
// "A stream seals a segment while what remains still holds the seal marker,
// a footer entry for every record in it, and the trailer." — RFC 28 §2.5
func sealRoom(n int64) int64 {
	return format.SealMarkerSize + n*format.CatalogEntrySize + format.TrailerSize
}

// Location is where Append placed one record: its segment, its own offset
// and its padded size.
type Location struct {
	Segment core.SegmentID
	// Off is the record's own offset, a multiple of 8, at or above the
	// segment header's size.
	Off int64
	// Len is format.RecordHeader.Size(): the header, the body and the padding.
	Len int64
}

// Placed is what one Append wrote.
type Placed struct {
	Loc Location
	// N is the payload bytes placed, for a write and a fill. Below
	// len(body.Payload) means the record was split, and the caller continues
	// with the rest in the next segment. Kinds with no payload place 0.
	N int64
	// Rolled reports that this call rolled the stream onto another segment
	// before its record landed, so the record went into a segment the stream
	// did not hold when the call began. A caller reads it to know a roll
	// happened, not why: the stream cannot tell a roll its own record's width
	// forced from one the segment's fill, a seal or another writer left it.
	Rolled bool
}

// tslot is one in-flight record slot of the tracker: the range the record was
// reserved at, and whether its write has landed, and well.
type tslot struct {
	off  int64
	end  int64
	done bool
	ok   bool
}

// tracker holds the ordered-completion prefix a record's synced-through
// value is drawn from. A slot is reserved when a record's position is
// reserved and completed when its write has landed; the prefix is the end of
// the longest run of slots, from the oldest, whose writes landed well.
// syncStart names it, syncDone records what a Sync that returned therefore
// covered.
//
// decision: a plain "last synced offset" is wrong here, because a later slot
// can complete and be synced while an earlier one is still in flight, and a
// synced-through value that outran an in-flight slot would claim durability
// for bytes no fsync had reached. "The synced-through offset a record carries
// is the offset in this segment up to which a sync had completed when the
// record was written." — RFC 28 §2.3. "A stream's synced-through offset never
// advances past a slot whose write failed or has not completed." — §2.2. So
// the prefix stops at the first slot that has not completed, and a slot whose
// write failed freezes it: nothing after the failure moves it. A sync that
// failed freezes the recorded value, for no later sync of the segment may
// claim what the failure left (RFC 1 §5.3).
//
// The value is read at the reservation, not when the record's write lands —
// the safe side of RFC 28 §2.3's "when the record was written": a sync can
// only have covered more by the time the write runs, so the value recorded
// at the reservation is at or below the one at the write, never above.
//
// decision: every field is guarded by the owning stream's append mutex, the
// segment append domain. Nothing else may touch the tracker.
//
// The in-flight slots sit in a ring whose length is a power of two, the
// oldest at index head: a pop moves head and nothing else, so a completion
// costs O(1) per slot it pops however deep the slots behind it are — a writer
// descheduled while holding the head no longer makes its completion copy every
// slot reserved meanwhile. The ring grows by doubling only when full,
// unrolled so the oldest lands at index 0, so reserves allocate nothing in
// steady state.
type tracker struct {
	ring []tslot // the in-flight slots, the oldest at index head
	head int     // the oldest live slot's index in ring
	live int     // slots held

	next uint64 // the next slot number to hand out

	// headSlot is the slot number that sits at the slice's start: a slot's
	// place is its distance from headSlot, since reservations are numbered
	// in order and pops advance the head.
	headSlot uint64

	completed  int64 // the end of the well-completed prefix
	synced     int64 // the highest completed value a returned Sync covered
	freeze     bool  // a slot's write failed: the prefix never moves again
	syncFailed bool  // a sync of the segment failed: no later sync may claim anything
}

// The failed slot's own offset needs no field of its own: slots are
// contiguous, so when the head fails, completed — the end of the prefix
// before it — is exactly the failed slot's offset, and it never moves again.

// reset starts the tracker for a segment whose first record slot is first:
// the header write is not a tracker slot — it completes before any record is
// reserved — so the prefix begins at it while no sync has covered anything.
func (t *tracker) reset(first int64) {
	clear(t.ring)
	t.head, t.live, t.next, t.headSlot = 0, 0, 0, 0
	t.completed = first
	t.synced = 0
	t.freeze = false
	t.syncFailed = false
}

// reserve takes the slot for the record at [off, end) and returns its
// number. It allocates only when the slice is full, growing it by doubling,
// so after a warm-up nothing on this path touches the allocator.
//
// Past a freeze a slot is handed out but not held: no completion after a
// failed write can be counted, because the prefix is frozen below it, so the
// slot's bytes are tracked by the position alone.
func (t *tracker) reserve(off, end int64) uint64 {
	slot := t.next
	t.next++
	if t.freeze {
		return slot
	}
	if t.live == len(t.ring) {
		if len(t.ring) == 0 {
			t.ring = make([]tslot, 8)
		} else {
			grown := make([]tslot, 2*len(t.ring))
			n := copy(grown, t.ring[t.head:])
			copy(grown[n:], t.ring[:t.head])
			t.ring = grown
		}
		t.head = 0
	}
	t.ring[(t.head+t.live)&(len(t.ring)-1)] = tslot{off: off, end: end}
	t.live++
	return slot
}

// complete marks the slot's write done, well when ok. The oldest in-flight
// slot is then popped while it is done and well, advancing the prefix to its
// end; the head landing badly freezes the prefix instead — for good, since
// no sync after a failed write can cover the bytes it left.
//
// A slot reserve handed out past a freeze is not held; its completion is
// ignored.
func (t *tracker) complete(slot uint64, ok bool) {
	if t.freeze {
		return
	}
	// The slot's distance from the head: reservations are numbered in order,
	// so the live slots are exactly [headSlot, headSlot+live).
	idx := int64(slot) - int64(t.headSlot)
	if idx < 0 || idx >= int64(t.live) {
		return
	}
	mask := len(t.ring) - 1
	sl := &t.ring[(t.head+int(idx))&mask]
	sl.done = true
	sl.ok = ok
	for t.live > 0 && t.ring[t.head].done && t.ring[t.head].ok {
		t.completed = t.ring[t.head].end
		t.ring[t.head] = tslot{}
		t.head = (t.head + 1) & mask
		t.live--
		t.headSlot++
	}
	if t.live > 0 && t.ring[t.head].done && !t.ring[t.head].ok {
		// The head slot failed: the prefix is complete up to the failed
		// slot's own offset and never moves again, which is the whole
		// freeze — completed already sits exactly there, so no sync
		// recorded from syncStart can name more, and the reservations
		// after the failure are handed out but not held.
		t.freeze = true
	}
}

// syncStart returns the offset a Sync that starts now will cover once it
// returns: the well-completed prefix it found.
func (t *tracker) syncStart() int64 {
	return t.completed
}

// syncDone records that a returned Sync covered up to through. The freeze needs
// no clamp of its own: through is what syncStart named, and a frozen prefix
// never names an offset past the failed slot.
//
// decision: a sync that failed owns its window from here on, so a later
// successful sync of the same segment may not claim what the failure left: RFC
// 1 §5.3's failed window is exactly the case where "a second sync can succeed
// without having written them", and a value that moved past the failure would
// name bytes durable that no fsync made so. The window's records are the
// durability layer's to reissue; the segment they sit in belongs to the
// failure handling that ends it.
//
// It reports whether the sync counts: false when an earlier sync failed, for
// then the sync covers nothing the tracker may claim and nothing is reported
// to the durability sink.
func (t *tracker) syncDone(through int64) bool {
	if t.syncFailed {
		return false
	}
	if through > t.synced {
		t.synced = through
	}
	return true
}

// syncFail freezes the value a failed sync left behind: no later sync of the
// segment claims anything. The value that stood when the failure returned is
// the last truth this segment's records carry.
func (t *tracker) syncFail() {
	t.syncFailed = true
}

// clockBox holds the clock the idle sealer installs on a stream. idleClock
// below is an atomic pointer, so the interface value it stores needs a box
// to point at: the box is the unit the pointer's loads and stores trade in,
// published whole by one Store.
type clockBox struct{ c core.Clock }

// Stream is one append stream of a journal: it takes segments from the spare
// pool, appends records to one active segment at a time, seals the segment
// once a record does not fit or a seal is asked for, and rolls — takes its
// next segment from the pool with no I/O, naming the segment it sealed as
// the new one's predecessor — so the caller's next append lands there. It
// reads back positioned records through the descriptor cache.
type Stream struct {
	no       uint32
	identity core.JournalID
	set      *Set
	pool     *Pool
	cache    *Descriptors
	// sink is the durability sink the stream reports to. It is written only
	// by NewStream and never changes, so it needs no lock domain.
	sink Sink
	// fsyncHook, when set, is called with the active segment's id, true and
	// whether the sync was for a waiter just before SyncSegment issues the
	// segment's fsync, and with false once it returns. The durability layer
	// installs it to tell which segment's fsync it is issuing.
	fsyncHook func(core.SegmentID, bool, bool)

	// rollTakeHook and rollWaitHook are the instance's test pause hooks,
	// set per stream through the package's test exports and never in
	// production: rollTakeHook pauses the roll after its spare take,
	// before the append lock it reads the old segment under — the staging
	// a racing seal needs; rollWaitHook fires where the roll has just
	// read a sealing state and is about to park on the drain — the row
	// that holds a finishing seal open releases its sync only once it
	// sees the hook, so the roll is on the drain when the seal's sealed
	// tail runs. Neither may block: both run holding appendMu.
	rollTakeHook func()
	rollWaitHook func()
	// sealDrainHook runs in sealDrainLocked once the seal has taken the
	// segment, before it waits for the drain. The roll path reads the same
	// state, and a drain with nothing to wait for fires it too. It is set per
	// stream through the package's test exports before any goroutine uses
	// the stream and never in production; it must not block or call back.
	sealDrainHook func()
	// sealResumedHook runs in sealDrainLocked once the drain has let the
	// seal through, before any seal I/O; the roll path fires it too. It is
	// set per stream through the package's test exports before any goroutine
	// uses the stream and never in production; it must not block or call back.
	sealResumedHook func()
	// pinnedHook runs as AppendRoll returns, after its drain count has gone
	// and with its record pinned, holding no lock: the point a seal can first
	// drain the segment.
	pinnedHook func()
	// rolledHook runs in AppendRoll once a roll has installed its segment,
	// holding no lock, before the append relocks for its reservation: the
	// one point the new segment's room is read with no record reserved.
	rolledHook func()
	// rollerFirstHook runs, with no lock held, when an append parks behind a
	// roller whose segment awaits its record. Nil outside the check that sets it.
	rollerFirstHook func()
	// afterSealBroadcast runs in sealBehind right after the broadcast that
	// releases the successor's syncs. Nil outside the check that sets it.
	afterSealBroadcast func()
	// rollStartHook runs as a roll begins, before its spare take, holding no
	// lock; leaveParkHook runs, with no lock held, when LeaveEnded parks on
	// another caller's roll. Nil outside the check that sets them.
	rollStartHook func()
	leaveParkHook func()

	// decision: every field below is guarded by appendMu, the segment append
	// domain of RFC 1 §8.2 — next, count, entries, the tracker, the active
	// segment and its ref, the roll's single-flight gate, the closed flag,
	// the last append's idle stamp, the seal state with its pending-drain,
	// the in-flight reservations the end's event waits on, the failed
	// write's own offset, and the end the stream holds for its consumer
	// with the consumer that reads it. The lock is held for a record's
	// reservation and its completion only — never across I/O, and nothing
	// else is acquired under it, so no set call and no storage call sit
	// inside it.
	appendMu lockorder.Mutex
	next     int64 // the first free record slot of the active segment
	count    int64 // records reserved in the active segment
	// entries are the catalog entries of the segment's records, kept in
	// completion order for the seal, which sorts them by offset.
	entries []format.CatalogEntry
	tracker tracker
	id      core.SegmentID // 0 until a roll installs its segment
	ref     Ref
	rolling chan struct{} // armed while one caller runs a roll for all
	// rollerFirst says the segment a roll installed waits for its roller's
	// record: set at the install, cleared when the roll's gate is lifted.
	rollerFirst bool
	closed      bool
	inflight    sync.WaitGroup // the appends, syncs and seals Close waits for, added to under the lock

	// readClosed is set by Close and read by ReadAt without a lock, so a read
	// never takes appendMu: the flag lives outside the append domain on
	// purpose, and a read that loaded it clear just before Close set it
	// finishes on the reference it holds.
	readClosed atomic.Bool

	// openSeg is the id of the segment the stream appends to while it takes
	// appends, zero otherwise. It is stored under appendMu at the only edges
	// that move it, a segment taking over (set), a seal's start, an end and
	// the close (cleared), so OpenSegment reads it without the lock a write
	// holds across its append.
	openSeg atomic.Uint64

	// room is Room's answer, published for a read without appendMu: the
	// payload bytes one more write record takes in the active segment, zero
	// while no segment takes appends. It is stored under appendMu in the
	// very section that moves any of its inputs (a reservation, a segment
	// taking over, a seal's start, an end), so at every release of the lock
	// it equals what the lock-held formula gives — except between a roll's
	// install and the roller's own reservation (rollerFirst), where it is
	// zero: that room is the roller's record's before anyone else's.
	room  atomic.Int64
	fresh atomic.Bool

	// idleClock is the clock the idle sealer installed, boxed so the
	// pointer's loads and stores are lock-free reads before a sealer exists.
	// It is read before appendMu is taken — the decision comment there says
	// nothing else is acquired under that lock, while Clock.Elapsed takes
	// the clock's own mutex — so it cannot sit among the fields the lock
	// guards. Nil until a sealer installs one; a stream with no sealer
	// stamps nothing and is never idle-sealed.
	idleClock atomic.Pointer[clockBox]
	// lastAppend is the Elapsed of the clock above at the stream's last
	// append that reserved — the stamp the idle sealer ages. Guarded by
	// appendMu, like every field of its block.
	lastAppend time.Duration

	// hinter is the read-ahead worker NewHinter installed, nil before one is;
	// hintStep is half its window, the distance from the hinted front at which
	// a reservation asks for the next window. hinted is the active segment's
	// hinted front: the end of the last window asked for, the cap once
	// nothing is left to ask or no worker is installed. [hintFrom, hintTo) is
	// the part of it the worker has not taken yet, empty when they are equal.
	// All guarded by appendMu, like every field of its block.
	hinter   *Hinter
	hintStep int64
	hinted   int64
	hintFrom int64
	hintTo   int64

	// sealState names where the stream's seal stands. The zero value is
	// sealOpen: the stream is appending.
	sealState sealState
	// behind is the segment the stream rolled away from whose seal still
	// runs off the writer (sealBehind), nil once none does. The slot is one:
	// a roll that would leave a second segment sealing waits it out first.
	// While it is set no sync of the active segment starts — Sync, a seal
	// and a roll's own seal all wait for it — so a sync of the successor
	// proves its predecessor's seal durable.
	behind *sealJob
	// endedLeft holds the segments the stream rolled away from while a
	// failure had ended them: none of their records is known durable.
	//
	// ponytail: one entry per ended segment, never pruned, and a failed seal
	// is rare. Upgrade to a bounded set when the ledger can name a retired
	// segment, which makes the entry unreachable.
	endedLeft map[core.SegmentID]struct{}
	// pending is the appends and the stream syncs of the active segment
	// between their reservation and their final exit, so a seal can wait
	// for every one that started before it or alongside it (R85, RFC 1
	// §5.3): an append, so the marker lands past every record and every
	// entry is charged, and a sync, so a failure of its window reaches the
	// seal's ended-check before the seal writes anything.
	pending int
	// drained wakes the seal when pending reaches zero, and wakes the
	// stream syncs that parked while the seal ran when it settles, and
	// wakes the end's notifier when the last in-flight reservation lands
	// and the roll it parked on the end's record.
	drained *sync.Cond

	// ending holds the record of the segment the stream ended while no
	// successor is installed over it, from the end itself until its notifier
	// cleared it: the roll the next append makes waits out that record, so a
	// late completion of the ended segment never touches the successor's
	// tracker or catalog, and the end's own word reaches its consumer before
	// the segment it names is left behind (R48, R49).
	ending *endRec
	// apending is the appends reserved in the active segment whose
	// completion section has not run. It rises at the reservation and falls
	// in the completion, so the end's notifier waits out every slot the
	// segment holds before its event hands the segment over.
	apending int
	// failedAt is the lowest offset a failed write took in the active
	// segment, -1 when none has failed. The completion sets it with a min,
	// and a roll resets it at install; the end's event reads it while it
	// waits, where a roll cannot move it.
	failedAt int64
	// failErr is the failure the active segment's writes and syncs left, kept
	// for the seal that finds the segment already failed and must name it in
	// its end: the tracker records that a failure happened, not which. The
	// first failure stands, except that an EROFS replaces any other, for it
	// alone decides the stream's stop. Reset by a roll.
	failErr error
	// onEnd is the consumer of the stream's end events; started says the
	// stream has made a reservation, a roll or an end, so the consumer
	// cannot be registered anymore.
	onEnd   func(EndEvent)
	started bool
	// onStop is the consumer of the stream's stop, fired once with the
	// stop's wrapped cause.
	onStop func(error)
	// onRollSeal is the consumer of a roll's predecessor seal, called with
	// the sealed segment once its seal is durable. It is registered before
	// the first append, as onEnd and onStop are.
	onRollSeal func(core.SegmentID)
	// opened says the stream has installed its first content segment, so its
	// rolls no longer ask the pool for the opening spare.
	opened bool

	// leftFailed says the active segment was taken to leave an ended one:
	// a failure in it before any sync of it has succeeded is the second
	// segment in a row (RFC 1 §5.4). The roll sets it at install.
	leftFailed bool
	// syncedOnce says a Sync of the active segment has succeeded: the
	// second-refusal rule reads it beside leftFailed, for a stream that
	// synced its new segment once no longer appends into a segment nothing
	// proved durable. Set in Sync's success branch, reset at roll install.
	syncedOnce bool
	// stopped is non-nil once the stream stopped: a second segment in a
	// row failed, or a failure carried EROFS. Every later append fails at
	// the top of its loop with it, so no spare is taken and nothing is reserved; the
	// failure it wraps is the one that stopped the stream.
	stopped error
}

// sealJob is a seal the drain has readied: the segment, the write reference
// the seal drives, the marker and the sorted catalog, and what the segment's
// end would need if the seal fails once the stream has moved past it.
type sealJob struct {
	id      core.SegmentID
	ref     Ref
	marker  int64
	entries []format.CatalogEntry
	early   bool
	// synced is the segment's synced-through at the drain, the value its end
	// event carries.
	synced int64
	// leftFailed and syncedOnce are the segment's second-refusal pair at the
	// drain (RFC 1 §5.4), which the successor's install resets on the
	// stream.
	leftFailed, syncedOnce bool
	// header is the successor's header naming this segment, written into
	// succRef, the successor the roll installed, only once this seal is
	// durable: a header naming a segment never reaches the disk before that
	// segment's seal does.
	header  []byte
	succRef Ref
	// notify is the roll's accounting of this seal, called by WriteSeal
	// once the marker, footer and trailer are durable. Nil for every seal
	// but a roll's predecessor.
	notify func(core.SegmentID)
}

// sealState is where a stream's seal stands: open, closing, closed for good,
// or ended instead of sealed.
type sealState uint8

const (
	// sealOpen is a stream whose segment takes appends: the zero value, so
	// a fresh stream needs no seal initialisation of its own.
	sealOpen sealState = iota
	// sealSealing is a seal that has taken the segment but not yet
	// finished: its appends are refused, its syncs pass.
	sealSealing
	// sealSealed is a stream whose segment is sealed: the roll takes the
	// next segment at the next Append.
	sealSealed
	// sealEnded is a stream whose segment was ended rather than sealed: a
	// write or a sync of it failed. No seal and no append runs on it.
	sealEnded
)

// NewStream returns the append stream no of the journal identity over set,
// taking its segments from the spare pool and reading and writing them through
// cache. The cache must name segments as format.SegmentName does; the segment
// cap is the set's own, so the stream and the ledger can never disagree about
// it. It panics on a nil dependency, on a pool that keeps another ledger's
// spares — its rolls would draw on storage the stream's set does not own — and
// on a set whose cap is above MaxUint32, because a record's own offset is a
// 32-bit column, and on a sink missing either of its two functions.
func NewStream(no uint32, identity core.JournalID, set *Set, pool *Pool, cache *Descriptors, sink Sink) *Stream {
	if set == nil {
		panic("segment: a stream needs its ledger")
	}
	if pool == nil {
		panic("segment: a stream needs its spare pool")
	}
	if pool.m.set != set {
		panic("segment: the stream's pool keeps another ledger's spares")
	}
	if cache == nil {
		panic("segment: a stream needs its descriptor cache")
	}
	if set.cap > math.MaxUint32 {
		panic("segment: the segment cap is above MaxUint32, so an offset cannot be carried in a record header")
	}
	if sink.Track == nil || sink.Synced == nil {
		panic("segment: a stream needs its durability sink")
	}
	s := &Stream{no: no, identity: identity, set: set, pool: pool, cache: cache, sink: sink, failedAt: -1}
	s.drained = sync.NewCond(&s.appendMu)
	// The stream is fresh: it has taken no segment yet, so Room answers
	// zero — no active segment holds room — while the placement answers the
	// whole room a first roll opens (RoomForPick).
	s.fresh.Store(true)
	// The pool keeps an opening spare beside its target until its first
	// stream takes a first segment, so that stream's first roll still finds
	// the target in stock.
	pool.addOpening()
	return s
}

// SetRecorder installs the lock-order recorder the stream's append lock
// reports to, with its segment append rank: the drain condition hangs off the
// same lock and needs nothing of its own. It runs before the stream is shared
// — before the lock is used concurrently — and a nil recorder leaves the
// lock a plain one. The stream's cache and pool are the caller's to record.
func (s *Stream) SetRecorder(rec *lockorder.Recorder) {
	s.appendMu.Init(lockorder.SegmentAppend, rec)
}

// Roll says which spares the roll an append may need can take.
type Roll struct {
	// Hold is the reservation the write runs under: its roll takes one of
	// the hold's spares ahead of every unreserved write (R80). Nil for an
	// unreserved write.
	Hold *Hold
	// Repack marks a repack copy: its roll takes a repack-reserve spare,
	// never a content one (R23).
	Repack bool
	// Whole marks a record that must land in one piece: when what remains
	// of the active segment cannot hold it, the roll comes first and the
	// record is placed whole in the next segment, never split. A payload
	// larger than an empty segment's room is refused with ErrSegmentFull.
	Whole bool
	// Pin, when set, is told of the segment each record of the append lands
	// in before the append leaves it, under the stream's append lock: the
	// seal drains every appender before it completes, so the pin is raised
	// before the segment can be sealed, and with it retired. Nil for an
	// append whose record the index counts at once.
	Pin Pinner
}

// Pinner keeps a segment held for a record the index does not count yet. Pin
// runs under the stream's append lock.
//
// decision: Pin may take the tracker's table lock, a plain mutex under the
// stream's append lock that the lock-order recorder never sees, so nothing
// checks that it stays a leaf: it takes no other lock while held. The first
// pin on a new segment also copies the tracker's segment table, O(segments)
// once per segment, under the append lock. Overturned by a table lock that
// ever waits on a stream, or by a segment count at which that copy shows in
// an append's latency.
type Pinner interface {
	Pin(seg core.SegmentID)
	Unpin(seg core.SegmentID)
}

// ErrBadRoll is returned by AppendRoll for roll options that do not fit the
// record it was handed: a reservation and a repack copy at once, or a
// reservation on a kind with no payload, which is not a content write a hold
// covers. The refusal happens before the stream takes its lock, so nothing
// is reserved and nothing written.
var ErrBadRoll = errors.New("segment: the roll options do not fit the record")

// ErrNoSegmentForTheRoll names the roll's answer when no segment can be had
// for it at all: the spare pool holds none and making one fails for the
// journal's own maximum or for lack of device space, with no full-size
// retired segment queued to recycle into the take. Such a shortage clears
// only by the caller's own reclamation — or an operator's, at a full device —
// never on the pool's own, so anything that waited for it would wait
// on its caller, which the journal must not: a failed window
// takes its resolution at once instead, the failed one the journal owes it. The
// answer carries the NoSpaceError the maximum owes, or syscall.ENOSPC for a
// full device.
var ErrNoSegmentForTheRoll = errors.New("segment: no segment can be had for the roll")

// takeSpare takes the spare the roll needs and, when no class can serve it,
// classifies the refusal the roll answers with — the one place the roll
// knows its answer is final.
//
// When the pool reports making a spare failed with ENOSPC and no full-size
// retired segment is queued to be recycled, a refusal naming `spare` is
// answered with the platform's own ENOSPC, wrapped so errors.Is holds for
// syscall.ENOSPC and not for core.ErrNoSpace: the journal's limits are the
// caller's to drain and a full device is the operator's, and the two must not
// be answered alike (R21). It is not counted. When such a segment is queued
// the recycle is what clears the shortage, so the refusal is the counted
// `spare` one below. Otherwise the refusal naming `spare` is counted once and
// returned unchanged (R20, R22). Every other answer passes through unchanged
// and uncounted: a stopped pool's core.ErrClosed, when it carries no
// NoSpaceError, and a header-only roll's headroom-named refusal.
//
// It runs with no lock held and makes no I/O: the takes go to the pool and
// the hold, which reach the ledger alone, so a roll costs only the take
// (R15, R17). The class it returns is the one drawSpare took from.
func (s *Stream) takeSpare(hasPayload bool, r Roll) (core.SegmentID, Class, error) {
	id, c, err := s.drawSpare(hasPayload, r)
	if err == nil {
		return id, c, nil
	}

	// The full device, answered as itself rather than as a limit, unless a
	// full-size retired segment is to hand: that recycle is the spare.
	var spare *core.NoSpaceError
	if errors.As(err, &spare) && spare.Limit == core.LimitSpare {
		if full := s.pool.fullDeviceAnswer(); full != nil {
			return 0, 0, full
		}
	}
	// The journal's own maximum, answered as itself for a roll that carries
	// a payload and runs under no hold and no repack class of its own: the
	// pool's `spare` names a shortage the pool clears on its own, and at the
	// maximum the maker cannot afford a single spare — the same reservation
	// call AddSpare makes, read in AddSpare's own critical section, so two
	// callers near the maximum cannot both pass it either — nothing clears
	// it but the caller's own reclamation, and a header-only record
	// still falls back to the headroom inside drawSpare, never refused by
	// the journal's limit. A full-size retired segment to hand is the
	// recycle that clears it, so its answer stays the pool's. Neither this
	// answer nor a hold's miss is counted: `spare_refusals` counts only the
	// roll the pool itself can refill.
	if errors.As(err, &spare) && spare.Limit == core.LimitSpare && hasPayload && (r.Hold == nil || r.Hold.IsEmpty()) && !r.Repack && !s.pool.retiredToHand() {
		if ns := s.pool.journalRefuses(); ns != nil {
			return 0, 0, fmt.Errorf("%w: %w", ErrNoSegmentForTheRoll, ns)
		}
	}

	// The spare refusal, counted once here.
	if errors.As(err, &spare) && spare.Limit == core.LimitSpare {
		s.pool.countSpareRefusal()
	}
	return 0, 0, err
}

// drawSpare draws the spare the roll options name: a repack copy from the
// reserve, a reserved roll from its hold, and everything else from the
// content class, where a header-only record falls back to the headroom once
// the content miss names `spare`. It returns the class the spare came from, a
// hold's being Content.
//
// A header-only roll that takes a headroom spare makes it an ordinary
// segment: the stream finishes it with whatever records follow, content
// included, and the worker refills the headroom class to its size, so the
// headroom's ready bytes dip until the refill lands.
//
// ponytail: content that follows lands in that segment, spending headroom
// space until the refill. The upgrade is keeping the rest of that segment
// for header-only records, once the headroom's draws show the cost.
//
// decision: the class names the spare a roll takes and nothing past it. A
// repack copy rolled onto a reserve spare hands the stream an ordinary
// segment, so the content records that follow land in it and spend repack-
// reserve space, and a repack copy that follows a content roll lands in the
// segment that content made. The classes keep the takes apart, not the
// records after them. The exemption holds while streams serve files of every
// kind; withdraw it when repack copies run on a stream of their own, or when
// the stream remembers the class of its active segment and rolls a record
// of the other kind out of it.
func (s *Stream) drawSpare(hasPayload bool, r Roll) (core.SegmentID, Class, error) {
	switch {
	case r.Repack:
		id, err := s.pool.Take(Reserve)
		return id, Reserve, err
	case r.Hold != nil:
		id, err := r.Hold.Take()
		return id, Content, err
	case hasPayload:
		id, err := s.pool.Take(Content)
		return id, Content, err
	}
	// The header-only record, the only kind the switch above passes by: a
	// content spare by the unreserved take, so holds keep theirs, and only
	// when no content spare is ready a headroom one (D12). Both refusing —
	// the content miss naming `spare`, the headroom miss the same — the
	// roll is answered naming the headroom rather than the spare: the
	// record goes on drawing on the allocated headroom, and the spare pool
	// never held what it asked for, so the refusal is neither a spare's
	// nor counted (R23). Only the pool's own `spare` miss names the
	// headroom: a headroom take answered something else — a stopped pool's
	// ErrClosed, a ledger that refused the spare it popped — carries its own
	// word to the caller, never a capacity label that reads as drainable.
	id, err := s.pool.Take(Content)
	if err == nil {
		return id, Content, nil
	}
	var ns *core.NoSpaceError
	if !errors.As(err, &ns) || ns.Limit != core.LimitSpare {
		return 0, 0, err
	}
	hid, herr := s.pool.Take(Headroom)
	if herr == nil {
		return hid, Headroom, nil
	}
	if errors.As(herr, &ns) && ns.Limit == core.LimitSpare {
		return 0, 0, &core.NoSpaceError{Limit: core.LimitHeadroom, Missing: 1, Unit: core.UnitSegments}
	}
	return 0, 0, herr
}

// endTaken unwinds a take that failed past Take: the member segment is ended
// in the ledger — held at its cap until a retirement unlinks it — and the
// ref, when one was taken, is released. The failing error comes back first in
// the join, so its class still reads.
//
// decision: the segment ends with no event, for no record was ever reserved
// in it — a spare's failure carries no window, and the stream never handed
// its consumer a segment it had not taken. Withdrawn if a take ever unwinds
// a segment the stream had already appended to. The appends' own ends, the
// seal's and the requested End are the ends that send one.
func (s *Stream) endTaken(id core.SegmentID, ref Ref, err error) error {
	if unerr := s.set.End(id); unerr != nil {
		err = errors.Join(err, unerr)
	}
	if ref != (Ref{}) {
		ref.Release()
	}
	return err
}

// Append writes one record and returns where it landed and how many payload
// bytes it placed, with the roll options of the plain, unreserved roll. It is
// AppendRoll for every caller that has no reservation to run under and no
// class of its own.
func (s *Stream) Append(h format.RecordHeader, body format.RecordBody) (Placed, error) {
	return s.AppendRoll(h, body, Roll{})
}

// AppendRoll writes one record and returns where it landed and how many
// payload bytes it placed, taking the spare its roll may need as r names. The
// reservation — filling the header's segment and synced-through, sizing the
// record against the seal's reserve, advancing the byte position and taking
// the tracker's slot — happens under the append lock with no I/O; the
// encoding and the write run outside it; the completion — the tracker's slot
// and the record's catalog entry — runs back under it. The location is
// returned only once the bytes have been written, so a caller may publish it
// as its last step (R5).
//
// When the record does not fit what remains of the active segment — or the
// segment is sealed, or the stream has none — the append arms the roll's gate
// and one caller runs the roll for all; the others park on the gate with no
// lock. The roll takes the spare r names, seals the full segment, and writes
// the new segment's header naming the sealed one as predecessor; the record
// is then reserved in the new segment. A write or fill whose whole record
// still does not fit is split at the cap, unless r.Whole asks for it to land
// in one piece, in which case the roll comes first and it is placed whole: this call returns the largest piece
// that fits and N below the payload's length, and the caller's next call
// rolls. A record that fits nowhere at all — one whose payload it cannot
// place a single byte of, or whose own size exceeds an empty segment's room,
// the largest a stream hands out — answers ErrSegmentFull with nothing
// reserved and nothing written.
func (s *Stream) AppendRoll(h format.RecordHeader, body format.RecordBody, r Roll) (Placed, error) {
	// The caller bugs the format would panic on mid-append are answered
	// here, before the lock: a panic with appendMu held would strand every
	// later appender on a lock nobody releases, and a panic after the
	// reservation would strand a slot no bytes will ever complete. Only a
	// write and a fill carry a payload, and for them the length must name
	// exactly the bytes given.
	if h.Kind < format.KindWrite || h.Kind > format.KindReconciled {
		return Placed{}, fmt.Errorf("%w: kind %d is not one this format encodes", ErrBadRecord, uint8(h.Kind))
	}
	if h.Kind == format.KindWrite || h.Kind == format.KindFill {
		if int64(len(body.Payload)) != h.Extent.Len {
			return Placed{}, fmt.Errorf("%w: %s carries %d payload bytes against a length of %d", ErrBadRecord, h.Kind, len(body.Payload), h.Extent.Len)
		}
	} else if len(body.Payload) != 0 {
		return Placed{}, fmt.Errorf("%w: kind %d carries a payload, want none", ErrBadRecord, uint8(h.Kind))
	}
	if h.Extent.Off < 0 {
		// The format panics on this one too, so it lands here for the same
		// reason the unknown kind does.
		return Placed{}, fmt.Errorf("%w: file offset %d is below 0", ErrBadRecord, h.Extent.Off)
	}

	// The roll options that do not fit the record are refused here too,
	// before the lock, the same way the record's own bugs are: a hold
	// covers content writes only, so it never rides a header-only record,
	// and a repack copy runs under no hold.
	hasPayload := h.Kind == format.KindWrite || h.Kind == format.KindFill
	if r.Hold != nil && r.Repack {
		return Placed{}, fmt.Errorf("%w: a roll cannot be a reserved repack copy", ErrBadRoll)
	}
	if r.Hold != nil && !hasPayload {
		return Placed{}, fmt.Errorf("%w: a hold covers content writes, not a kind with no payload", ErrBadRoll)
	}

	// The idle stamp's time is read here, before the lock, so appendMu is
	// never held across Clock.Elapsed — the decision comment at appendMu
	// holds for the clock's own mutex too. The stamp taken below therefore
	// names the call's arrival, not its reservation: the lock's wait, a
	// drain park while a seal runs, and the roll's own segment-sealing I/O
	// can each sit between the reading here and the reservation below, and
	// only shorten the measured idle time by the span, never lengthen it —
	// harmless, for it errs toward sealing sooner, never toward stranding a
	// segment past its age. A seal's pass that reads the stream while this
	// append is in flight can therefore see a stamp below its own now by
	// that same span; the pass's own wait bound comment covers that side.
	var now time.Duration
	stamp := false
	if b := s.idleClock.Load(); b != nil {
		now, stamp = b.c.Elapsed(), true
	}

	s.appendMu.Lock()
	if s.closed {
		s.appendMu.Unlock()
		return Placed{}, ErrStreamClosed
	}
	// Counted before anything is reserved and under the same lock Close sets
	// closed under, so every Add happens before Close's Wait: the group is
	// never reused while a Wait runs. The roll a rejected append runs below
	// is inside the count too, so Close waits a roll out before it releases
	// the active segment's ref — the roll may be sealing that very segment.
	s.inflight.Add(1)
	defer s.inflight.Done()
	// rolled records that this call rolled the stream onto another segment
	// before its record landed there, across the loop turns a roll takes: the
	// roll arms its gate and the next turn reserves, so the flag is hoisted
	// out of the loop rather than read where the reservation is made.
	rolled := false
	if s.pinnedHook != nil {
		// Deferred ahead of the drain's own leave, so it runs once that has.
		defer s.pinnedHook()
	}
	// The drain's leave is deferred here, outside the loop, and armed by the
	// reservation below: a defer inside a loop is heap-allocated on every
	// call. Deferred after the pinned hook and the in-flight count, it still
	// runs before both.
	draining := false
	defer func() {
		if draining {
			s.leaveDrain()
		}
	}()
	for {
		// appendParkHook is a test hook at the loop's top, past the head
		// checks and with the lock dropped: the one place an append that
		// has already entered the loop can be held while another
		// goroutine takes the lock — the state a take-gate park leaves
		// the append in, staged without the scheduler the real gate
		// hands the wake to. It lives in this file rather than a test's
		// because it sits in the window the reservations run in, which
		// no test file can reach. nil outside the one check that parks
		// there; the lock is never held across it.
		if appendParkHook != nil {
			s.appendMu.Unlock()
			appendParkHook()
			s.appendMu.Lock()
			continue
		}
		if s.closed {
			s.appendMu.Unlock()
			return Placed{}, ErrStreamClosed
		}
		// decision: the stop is checked inside the loop, re-read under the
		// lock every turn holds at this top, and not only once before it,
		// because the appends that entered concurrent with a stream-ending
		// failure roll past a check the loop never re-makes: a roll-gate
		// wake, a drain cond wake and a lock hand-off all resume at this
		// top, and an append parked on the roll gate while another's failure
		// stopped the stream would otherwise arm a roll of its own and take
		// a third spare, which RFC 1 §5.4's stopped stream must not — the
		// pool's spares stand exactly where the second refusal left them.
		// Withdrawn only by a stopped stream that is ever allowed to serve
		// again, which the journal-wide read-only state of the durability
		// code owns instead.
		if s.stopped != nil {
			s.appendMu.Unlock()
			return Placed{}, s.stopped
		}
		// decision: no reservation is placed here without re-reading the
		// seal state under this same hold (R1, R85: once a seal has taken
		// the segment, a marker chosen over bytes its footer does not name
		// is corruption, so the reservation must never land past a seal).
		// What is deliberately NOT here is the past-seal refusal the take
		// gate's resume once ran: the roll replaced the take, and every
		// park this loop makes — the roll gate's, the drain cond's, this
		// hook's — resumes at this top, where the state read below is the
		// one the next turn re-reads too. A seal that settled while this
		// append parked leaves sealSealed or sealEnded, which arm the roll
		// below rather than reserving under the marker; a seal still
		// running parks the append on the drain's cond, whose wake lands
		// here again. So a reservation runs only with sealState == sealOpen
		// read under appendMu, whatever parks came before it. What would
		// still need the refusal is a park that resumes without this top —
		// a gate bypassed or an inline reserve — which the loop's shape
		// alone forbids; a reservation found running under a settled seal
		// that this top did not gate is the bug to withdraw this over.

		// A seal someone else runs — the idle seal, or one the caller asked
		// for — parks this append on the drain's cond until the seal
		// settles, for a reservation racing the seal could land under the
		// marker it places. This appender holds nothing in-flight yet, so
		// the seal never waits for it; the append rolls on past a settled
		// seal and refuses nothing for an ended segment either.
		if s.sealState == sealSealing {
			s.drained.Wait()
			continue
		}
		// A segment a roll just installed takes its roller's record first:
		// the roller's admission sized its pieces for it, and an append
		// landing ahead of it would leave that record a roll its hold never
		// counted. The roller lifts the gate and reserves under one hold of
		// the lock, so this park ends with the roller's record in place.
		// The one window the gate leaves: a seal can take the lock between
		// the roll's install returning and the roller relocking — it seals
		// the fresh empty segment, rollSettle lifts the gate, and the roller
		// re-rolls onto another spare (its open empty segment published zero,
		// below). That costs one roll past the install, covered by the same
		// hold the roller's writes run under, and fails closed.
		if s.rollerFirst {
			gate := s.rolling
			s.appendMu.Unlock()
			if s.rollerFirstHook != nil {
				s.rollerFirstHook()
			}
			<-gate
			s.appendMu.Lock()
			continue
		}

		// The one refusal the roll cannot answer, checked before anything
		// is taken: a record that cannot place even one payload byte —
		// of the ones it carries: a no-payload kind, or a write or fill of
		// no payload bytes, has no piece to size but its whole record,
		// which fits exactly when its size equals the room — anywhere in
		// an empty segment, the largest room a stream hands out. A write or
		// fill whose payload alone exceeds a segment is not refused but
		// split, piece by piece, segment after segment (RFC 28 §2.2), except
		// that a record that must land whole (r.Whole) and is larger than an
		// empty segment's room is refused with ErrSegmentFull; the
		// refusal is for the record whose own overhead leaves the room no
		// piece at all, and reserve-side discovery, after a take, would
		// consume one spare after another for a record that fits nowhere.
		// The refusal reserves nothing, so it leaves the stream exactly
		// where it was.
		emptyRoom := ((s.set.cap - format.SegmentHeaderSize - sealRoom(1)) &^ 7) -
			(int64(format.RecordHeaderSize) + format.RecordHeader{Kind: h.Kind}.BodySize())
		if emptyRoom < 0 || len(body.Payload) > 0 && emptyRoom < 1 || r.Whole && int64(len(body.Payload)) > emptyRoom {
			s.appendMu.Unlock()
			return Placed{}, ErrSegmentFull
		}

		// The roll an append may need, drawn before anything of the record
		// is reserved: the stream holds no segment, or the one it holds is
		// sealed or ended, or the record has no piece that fits what
		// remains. One caller runs it for all — the gate below — and the
		// others park on it, holding no lock. A refused roll costs its
		// runner alone — the active segment stays exactly as it was, open
		// and full, or sealed — and each parked caller retries on its own
		// turn: with a spare nothing is served by eight refusals where one
		// would carry the same answer.
		roll := s.id == 0 || s.sealState == sealSealed || s.sealState == sealEnded
		size, placed := h.Size(), int64(len(body.Payload))
		if roll {
			// The record cannot land where the stream left it, so the call
			// rolls at least once whatever the record's own width.
			rolled = true
		}
		if !roll {
			// The seal's reserve bounds the room (R11): a record fits when
			// what remains after it still holds the marker, a footer entry
			// for every record in the segment — this one included — and
			// the trailer.
			//
			// "A write that does not fit in what remains of the current
			// segment is split at the cap into records, one per segment,
			// each carrying its own file offset and the write's version."
			// — RFC 28 §2.2. The whole record is one piece when it fits:
			// no empty piece, no early split. A piece that does not fit
			// whole is sized by the closed form of Size — the header, the
			// kind's own body bytes and the payload that fits, padded to
			// the slot's grid — never by a search, so a refusal costs the
			// same as a fit.
			if size+sealRoom(s.count+1) > s.set.cap-s.next {
				// The bytes of body a piece takes besides its payload,
				// named by the format's own body-size table: a write its
				// modification time, and nothing for a fill.
				overhead := int64(format.RecordHeaderSize) + format.RecordHeader{Kind: h.Kind}.BodySize()
				fit := ((s.set.cap - s.next - sealRoom(s.count+1)) &^ 7) - overhead
				if hasPayload && fit >= 1 && !r.Whole {
					// The whole record does not fit, so the payload
					// cannot either: the record's own padded size is a
					// multiple of 8 no smaller than the room the fit was
					// drawn from, so a fit that reached the payload would
					// mean the record fitted and the check above
					// misjudged it.
					if fit >= placed {
						panic("segment: the split found the whole record fitting after the reserve check refused it")
					}
					h.Extent.Len = fit
					size, placed = h.Size(), fit
				} else {
					// Not even one payload byte places, or the kind carries
					// no payload and does not fit, or the record must land
					// whole (r.Whole): the record has no piece
					// here, and the roll takes the next segment for it. A
					// record no segment could hold at all was refused by
					// the empty-room guard above, before anything rolled,
					// so the roll never loops on the record.
					roll = true
					rolled = true
				}
			}
		}

		if roll {
			if s.rolling != nil {
				// Another caller's roll runs: park on its gate with no
				// lock and retry when it settles, so a failed roll costs
				// its runner alone, and every parked caller finds either
				// the new segment or the same refusal under the same lock.
				gate := s.rolling
				s.appendMu.Unlock()
				<-gate
				s.appendMu.Lock()
				continue
			}
			s.rolling = make(chan struct{})
			// The first roll starts the stream no less than the first
			// reservation does, for OnEnd's gate reads its history
			// through the one flag: a consumer registered while a roll
			// is in flight would miss the segment the roll's seal ends.
			s.started = true
			opening := !s.opened
			s.appendMu.Unlock()
			rerr := s.roll(hasPayload, r, opening)
			if rerr == nil && s.rolledHook != nil {
				s.rolledHook()
			}
			s.appendMu.Lock()
			s.rollSettle()
			if rerr != nil {
				// A failed roll left the stream exactly where it was — no
				// segment, or the full open one, or the sealed one — so the
				// refusal names its own cause and the next append rolls
				// again.
				s.appendMu.Unlock()
				return Placed{}, rerr
			}
			continue
		}

		// The reservation. The header carries the segment, its own offset
		// and the synced-through the tracker holds (R10).
		h.Segment = s.id
		h.SyncedThrough = s.tracker.synced
		h.Offset = s.next

		slot := s.tracker.reserve(h.Offset, h.Offset+size)
		s.next += size
		if s.next+s.hintStep > s.hinted && s.hinted < s.set.cap {
			s.hintAheadLocked()
		}
		// The arrival time read before the lock becomes the stream's last
		// append. Only a reservation stamps: a refused append — a closed
		// stream, a segment with no room, a failed roll — wrote nothing, so
		// it does not count as one.
		if stamp && now > s.lastAppend {
			s.lastAppend = now
		}
		s.count++
		s.room.Store(WriteRoom(s.set.cap, s.next, s.count))
		s.fresh.Store(false)
		// The reservation names its segment to the end's notifier: the
		// completion below is the one that clears the name, and the event
		// waits for it. The stream is already started by this point — the
		// reservation runs only past the roll that armed the gate, and the
		// gate's arming is where the first append marked it — so the
		// reservation needs no flag of its own.
		s.apending++
		// pending names this append to a seal that may start while it is
		// in flight, and leaves at the append's final exit — after its
		// record is charged, or after its failed write returned — so a
		// drained segment holds every entry and every share-charge its
		// appends made (R85). The one short lock section past the
		// completion's costs nothing the completion did not already pay.
		// Every exit from here on is this append's final one: the loop
		// never re-enters once a reservation is made, so the deferred
		// leave runs exactly once per reservation.
		s.enterDrain()
		draining = true
		id, ref, off := s.id, s.ref, h.Offset
		s.appendMu.Unlock()

		// The encode and the write, outside the lock. A split piece keeps
		// the write's file offset and names the bytes it stages in its
		// length.
		if placed < int64(len(body.Payload)) {
			body.Payload = body.Payload[:placed]
		}
		// A content record is written as one vectored write of three
		// buffers (Ref.WritevAt): its header, with a write's modification
		// time, encoded into a pooled prefix; the caller's payload where it
		// lies, never copied; and its padding. The prefix goes back to its
		// pool below, once the write and the payload CRC have read it. A
		// header-only record's buffer goes to the sink, which keeps it, so
		// it is allocated per call.
		var (
			buf    []byte
			prefix *recordPrefix
			n      int
			werr   error
		)
		if hasPayload {
			prefix = getRecordPrefix()
			var pad []byte
			buf, pad = format.AppendRecordPrefix(prefix.b[:0], s.identity, h, body)
			prefix.b = buf
			prefix.bufs = [...][]byte{buf, body.Payload, pad}
			n, werr = ref.WritevAt(prefix.bufs[:], off)
		} else {
			buf = format.AppendRecord(make([]byte, 0, size), s.identity, h, body)
			n, werr = ref.WriteAt(buf, off)
		}
		if werr == nil && int64(n) != size {
			werr = io.ErrShortWrite
		}

		var written Written
		if werr == nil {
			written = Written{
				Loc:        Location{Segment: id, Off: off, Len: size},
				Seq:        h.Seq,
				Version:    h.Version,
				File:       h.File,
				Kind:       h.Kind,
				Extent:     h.Extent,
				Tag:        h.Tag,
				PayloadCRC: format.RecordPayloadCRC(buf),
			}
			if !hasPayload {
				// decision: the sink keeps buf without a copy, because a
				// header-only record's buffer is allocated per call and never
				// reused; only content records draw a pooled prefix, and it
				// never reaches the sink. Withdraw this and copy here if
				// header-only records are ever pooled.
				written.Bytes = buf
			}
		}
		// The one return of a pooled prefix, on every path past the write —
		// success, a short write and a failed one — and nothing above keeps
		// a slice of it.
		if prefix != nil {
			putRecordPrefix(prefix)
		}

		s.appendMu.Lock()
		if werr == nil {
			// The record is registered before its slot completes: the bytes
			// are written, and no sync's start can cover the slot until
			// complete runs under this same lock, so every Synced that
			// covers the record is reported after its Track.
			//
			// decision: the record is registered even if the ledger
			// refuses it below, for it was written all the same, and a
			// record the sink lacks could be reissued by a failed window
			// while its bytes sit in the segment. The ledger's refusal is
			// unreachable today, because the drain holds the segment Active
			// until the append leaves; overturned by any path that can end
			// or retire the segment between the write and the ledger's
			// add, which would leave a registered record with no location
			// returned to its caller.
			s.sink.Track(written)
			if r.Pin != nil {
				r.Pin.Pin(id)
			}
		}
		s.tracker.complete(slot, werr == nil)
		// The completion ends a reservation the end's event waits on, on the
		// failed path included — the early return below leaves through the
		// notifier's branch, whose unlock the count's fall must precede.
		s.apending--
		if s.apending == 0 {
			s.drained.Broadcast()
		}
		if werr == nil {
			s.entries = append(s.entries, format.CatalogEntry{
				File:         h.File,
				Extent:       h.Extent,
				RecordOffset: off,
				Seq:          h.Seq,
				Version:      h.Version,
				Kind:         h.Kind,
				Tag:          h.Tag,
			})
		} else {
			// A failed write ends its segment (R48, RFC 28 §2.2): its slot
			// may hold bytes the zero-slot rule cannot step over, or zeros
			// no later synced-through offset may pass, so nothing could
			// prove a record appended after it synced. Only the active
			// segment takes the end here: a seal already running owns the
			// segment it drained — it sees the tracker's freeze and ends
			// the segment itself on the paths the seal failure took — and
			// a segment the end already covered keeps the first end's
			// word. The id check is a guard, for a roll cannot install a
			// successor while the segment holds any reservation in flight:
			// the roll waits out the ended segment first.
			if s.failedAt < 0 || off < s.failedAt {
				s.failedAt = off
			}
			s.noteFailure(werr)
			// An EROFS stops the stream wherever it lands, a segment already
			// ended included: the device is read-only whichever write met
			// it first, and endLocked below reads only the failure that
			// ends the segment. A straggler's other failure is no stop of
			// its own — the segment is the one the first failure ended,
			// not a second refusal.
			if errors.Is(werr, syscall.EROFS) {
				s.stopLocked(werr)
			}
			if s.id == id && s.sealState == sealOpen {
				if endID, notify := s.endLocked(EndAppend, werr); notify {
					s.appendMu.Unlock()
					if unerr := s.set.End(endID); unerr != nil {
						// The end of a segment the ledger may not know is
						// the stream's own and the write's refusal above
						// names it; a ledger that cannot end it carries its
						// failure here, after the write's own, so the
						// platform's error still reads first.
						werr = errors.Join(werr, unerr)
					}
					go s.notifyEnd()
					return Placed{}, werr
				}
			}
		}
		s.appendMu.Unlock()

		if werr != nil {
			// The failed slot stays as it is — never rewritten, never
			// zeroed (R87) — and the tracker's frozen prefix keeps the
			// records around it at or below its offset (R10).
			return Placed{}, werr
		}

		// The bytes are the share's once written (R55). The lock order puts
		// capacity before segment append (RFC 1 §8.3), so this runs with no
		// lock of the stream's held — never under appendMu. Overhead is the
		// record's whole size less its payload, the length the index counts held
		// or retained for it; a kind with no payload placed 0.
		if err := s.set.AddRecord(id, h.Tag, size, size-placed); err != nil {
			if r.Pin != nil {
				r.Pin.Unpin(id) // the caller never learns the record, so it releases nothing
			}
			// The bytes are written and the record is in the ledger, so the
			// caller may still need the place to abandon a re-append handoff
			// for a record it will not register.
			return Placed{Loc: Location{Segment: id, Off: off, Len: size}, N: placed, Rolled: rolled}, err
		}
		return Placed{Loc: Location{Segment: id, Off: off, Len: size}, N: placed, Rolled: rolled}, nil
	}
}

// roll moves the stream onto its next segment: it takes the spare the roll
// options name, seals the full segment the stream leaves — a full seal, for
// the segment is closed because the next record did not fit — and writes the
// new segment's 48-byte header naming the sealed segment as its predecessor,
// none after a segment a failure ended (R8, R24, R33). The first segment is
// a roll from nothing: nothing is sealed, and the header names none. A roll
// the pool cannot serve is refused at once, before any seam call, so the
// active segment is untouched and the refusal costs no I/O (R15, R20).
//
// It is run by the one caller that armed the roll's gate, with no lock held,
// for its steps take the ledger's seal and storage's write and sync. A
// failure at any step past the take unwinds it through endTaken — the taken
// segment is ended in the ledger at its cap, for a retirement to unlink, and
// the ref released when one was held — and the stream stays on its old
// segment, so the next append rolls again. The first segment is a roll from
// nothing, with predecessor 0.
func (s *Stream) roll(hasPayload bool, r Roll, opening bool) (err error) {
	// The take, before any seam call: a refusal names the spare pool and
	// nothing moved. The stream's first take drops the pool's opening spare
	// from its goal before the take, so the take leaves no gap the refill
	// would fill with one spare too many. Only a content segment the roll
	// installs spends it, and the pool then keeps none for any stream again;
	// a refused take, a take from another class, or a roll that unwinds the
	// taken segment gives it back.
	if s.rollStartHook != nil {
		s.rollStartHook()
	}
	dropped := opening && s.pool.opened()
	id, class, err := s.takeSpare(hasPayload, r)
	if opening {
		defer func() {
			switch {
			case err == nil && class == Content:
				s.pool.firstTaken()
			case dropped:
				s.pool.openingRefused()
			}
		}()
	}
	if err != nil {
		return err
	}
	if s.rollTakeHook != nil {
		s.rollTakeHook()
	}

	// The predecessor: the segment the stream leaves, sealed here when it
	// was open, for the successor may be taken only once the seal's marker,
	// footer and trailer are durable (R24). A seal someone else already
	// finished, or one whose truncation failed (R34), leaves the segment
	// Sealed and names it; a segment a failed seal's syncs ended names none
	// (R33), and a stream that held no segment names none.
	//
	// A seal that is still running — one the caller asked for, the idle
	// sealer's, or a race's — is waited out here on the drain's cond before
	// any word of the predecessor is read: a successor named under a
	// sealing segment would name a segment whose footer the seal was still
	// writing, and one installed beside it would be overwritten by the
	// seal's settled state the moment the seal returned.
	//
	// decision: this wait is defense in depth over the loop's own park on
	// a sealing state, and it is load-bearing rather than decorative: the
	// write reference read below the wait is correct only because the
	// wait covers the window between the roll's caller releasing appendMu
	// and this read, in which a racing seal can start and reach its own
	// sealed tail — the tail that releases the segment's write reference
	// — before the roll reads it. The row that forces it stages the
	// crossing with the instance's rollTakeHook and confirms the park with
	// rollWaitHook, so the seal's tail runs only once the roll is on the
	// drain; a seal this read still finds is a seal still mid-flight, and
	// this wait keeps the predecessor off a footer still being written.
	// The roll also waits out a seal still running behind the stream: at
	// most one segment seals off the writer, so a roll that would leave a
	// second one waits for the first, and every header naming the segment
	// it leaves is written past that wait. A seal that failed behind ends
	// the segment this roll leaves, which the state read after it shows.
	s.appendMu.Lock()
	old := s.id
	state := s.sealState
	for state == sealSealing || s.behind != nil {
		if state == sealSealing && s.rollWaitHook != nil {
			s.rollWaitHook()
		}
		s.drained.Wait()
		state = s.sealState
	}
	// The ref is read after the wait, never before it: a seal that finished
	// under the wait released the segment's write reference itself
	// (sealLocked), and the snapshot that read the still-held handle would
	// release a second one below. What the stream still holds after the
	// wait — the sealed segment's nothing, an open or ended one's own — is
	// the exactly-one the tail may take.
	oldRef := s.ref
	s.appendMu.Unlock()

	var pred core.SegmentID
	// job is the seal of the segment the roll leaves when the roll drained
	// it itself: the seal then runs behind the stream once the successor is
	// installed, or in place on every path that unwinds the successor.
	var job *sealJob
	// leftEnded says the roll is leaving a segment the stream ended (or its
	// own seal just did), the one fact both the successor-header stop below
	// and the install's leftFailed need: every ordinary roll leaves a sealed
	// one behind, and a refused header write back onto the ended one would
	// be the second refusal in a row.
	leftEnded := old != 0 && state == sealEnded

	switch {
	case old == 0:
		// A stream that held no segment names none: the first segment of a
		// stream has nothing before it, and there is nothing to seal.
	case state == sealSealed:
		// A seal someone else finished — explicit, idle, or one whose
		// truncation failed and left the segment sealed at its cap (R34) —
		// has already made the segment durable; the successor names it.
		pred = old
	case state == sealOpen:
		// decision: the roll drains the segment it leaves and takes and
		// installs the successor before the seal writes anything; the
		// seal's two syncs, and then the successor's header naming the
		// segment, run behind the stream (sealBehind), and no sync of the
		// successor starts before them. RFC 28 §2.2's "MUST be durable
		// before a successor naming the segment is taken" and RFC 1 §5.2's
		// "the stream makes a segment durable when it rolls" are read as:
		// no sync of the successor starts before the seal is durable, and
		// a failed seal ends the successor with it.
		s.appendMu.Lock()
		j, drained, _, serr := s.sealDrainLocked(false)
		if drained {
			job, pred = &j, old
			job.notify = s.onRollSeal
			oldRef = Ref{} // the job's own, released by whichever seal finishes it
			break
		}
		// The drain may have refused for a seal someone else
		// was already running — the racing state, which settles on the
		// drain's cond — so the predecessor is read only once no seal is in
		// flight, never under one: a successor taken while a seal still
		// parks the segment would name a segment whose footer the seal was
		// still writing.
		s.appendMu.Lock()
		for s.sealState == sealSealing {
			s.drained.Wait()
		}
		// The seal's own word decides the predecessor: a seal that sealed
		// the segment names it, and one that ended it — a failed sync of
		// its records, of its marker, or a write that failed — names none
		// (R33), and so does one that found the stream closed under it,
		// where the successor is unwanted and unwound below.
		pred = 0
		if s.sealState == sealSealed {
			pred = old
		}
		// The seal this roll ran released the sealed segment's write
		// reference — the snapshot's handle below must not release a
		// second one — while an ended segment keeps it, released with
		// the roll's install as before: the ref is re-read under the
		// lock, so the tail releases exactly what the stream still
		// holds.
		oldRef = s.ref
		closed := s.closed
		ended := s.sealState == sealEnded
		leftEnded = ended
		s.appendMu.Unlock()
		if closed {
			return s.endTaken(id, Ref{}, ErrStreamClosed)
		}
		if ended {
			// The seal ended the segment: a failed sync of its records,
			// of its marker, or a write that failed. That failure is the
			// only word the durability layer ever gets that the segment's
			// acknowledged records were not made durable, so the roll
			// hands it to its caller and stays on the ended segment —
			// moving on would answer the next Sync with a nil over a
			// window no fsync reached. The taken spare is unwound, and the
			// next append rolls again, naming none (R33). The seal's
			// refusal already names the sentinel on every ended path,
			// so it is carried as itself — wrapping it would name the
			// end twice.
			if errors.Is(serr, ErrSegmentEnded) {
				return s.endTaken(id, Ref{}, serr)
			}
			return s.endTaken(id, Ref{}, fmt.Errorf("%w: %w", ErrSegmentEnded, serr))
		}
	}
	// state == sealEnded names none: a segment a failure ended leaves no
	// successor of its own.
	if old != 0 && state == sealEnded {
		s.appendMu.Lock()
		if s.endedLeft == nil {
			s.endedLeft = make(map[core.SegmentID]struct{})
		}
		s.endedLeft[old] = struct{}{}
		s.appendMu.Unlock()
	}

	// unwind ends the taken spare on a path that leaves the stream on the
	// segment it stood on: a seal the roll drained is finished there in
	// place first, so that segment is sealed — or ended by its own seal's
	// failure, which its own event reports — exactly as if no roll had come.
	unwind := func(ref Ref, err error) error {
		if job != nil {
			_, _ = s.sealWrite(*job)
		}
		return s.endTaken(id, ref, err)
	}
	// The new segment, opened and named: the header is written once, at
	// offset 0, and a failure past the take ends the taken segment in the
	// ledger and releases the ref, leaving the stream on its old segment.
	ref, err := s.cache.AcquireWrite(id)
	if err != nil {
		return unwind(Ref{}, err)
	}
	// The set learns whose segment this is outside the append lock: its own
	// lock ranks above that one's, so it is never taken under it.
	s.set.SetStream(id, s.no)
	buf := format.AppendSegmentHeader(nil, format.SegmentHeader{
		Identity:    s.identity,
		ID:          id,
		Predecessor: pred,
		Stream:      s.no,
	})
	// A seal the roll drained writes the header itself once it is durable
	// (sealBehind); the successor takes its records before that.
	if job != nil {
		job.header, job.succRef = buf, ref
	} else if _, err := ref.WriteAt(buf, 0); err != nil {
		// decision: a failed successor header write stops the stream when
		// the segment the stream stays on is ended — the refusal it just
		// met leaving it is the second in a row, and the next append would
		// only take a further spare to meet a third — or when the failure
		// itself carries EROFS, wherever the stream stands. The taken spare
		// ends below with no event, for no record was ever reserved in it.
		// The old segment's own event may not have gone yet — the header
		// write runs before the roll waits out the end's record, so an
		// append still writing there holds it back — which says nothing
		// of the stop either way: the stop reaches the consumer through
		// the stream's stop notification, whenever it was handed over and
		// whenever the event goes. The stream keeps its stopped error for
		// the append loop's top to answer every later append with.
		// Withdrawn together with the endTaken exemption the day a take
		// unwinds a segment the stream had already appended to.
		s.appendMu.Lock()
		if errors.Is(err, syscall.EROFS) || leftEnded {
			s.stopLocked(err)
		}
		s.appendMu.Unlock()
		return unwind(ref, err)
	}

	// Install under the lock. A close that raced the roll unwinds the taken
	// spare itself, for the stream publishes no further location. The
	// successor takes records before its predecessor's seal is durable; the
	// seal writes the header naming the predecessor once it is durable, and
	// no sync of the successor starts before that header (R24).
	s.appendMu.Lock()
	if s.closed {
		s.appendMu.Unlock()
		return unwind(ref, ErrStreamClosed)
	}
	// decision: the wait below runs only when leaving a segment the stream
	// ended, for a seal to a sealed segment has already drained every
	// appender before the roll runs, while an append failure ends its
	// segment with writes still in flight. Waiting for the end's record to
	// clear keeps a late completion of the ended segment from touching the
	// successor's tracker or catalog — the completion would complete and
	// charge a record the successor never reserved — and the wait costs the
	// in-flight writes of the ended segment alone, on the failure path
	// only. The record is all the roll waits on: the notifier that clears it
	// first waits out every reservation and every sync in flight, and an
	// ended segment takes no new one, so a cleared record means the segment
	// holds none. Withdrawn the day completions
	// stop touching the stream's shared tracker and catalog — per-segment
	// trackers, for instance — for a late completion of an ended segment
	// would then be harmless to a successor installed at once.
	for s.ending != nil && !s.closed {
		s.drained.Wait()
	}
	// A close that landed during the wait itself unwinds the taken spare: a
	// successor installed now would stay Active in the ledger, never ended
	// and never unlinked, and its ref would never be released while the
	// close released the old segment's own — the same wait that carries the
	// ended segment's late completions also carries a close racing them.
	if s.closed {
		s.appendMu.Unlock()
		return unwind(ref, ErrStreamClosed)
	}
	s.id, s.ref = id, ref
	s.behind = job
	s.opened = s.opened || class == Content
	s.next = format.SegmentHeaderSize
	s.count = 0
	s.failedAt = -1
	s.failErr = nil
	// decision: the entries keep their capacity across the roll, so the
	// completions of the new segment append under appendMu without regrowing
	// the slice from nothing — a regrowth copies every entry so far under the
	// lock, once per doubling, each segment. The seal may run behind the
	// stream, so sealDrainLocked clones the ordered entries before the
	// successor's appends refill this array; the clone is what the footer
	// reads while the stream moves on. The array is kept only when the ended segment held no more records than a segment of
	// the smallest pooled record class can, cap >> minRecordClass: every
	// record of a 4 KiB or larger write is bigger than 1<<minRecordClass, so a
	// stream of such writes always reuses it, holding at most append's
	// growth past that count, about 1.25 times its 4.7 MB at the 256 MiB cap
	// and 72 bytes an entry. A segment of smaller records drops the array, so a stream of
	// header-only records, some 186 MB of entries a segment, regrows it each
	// segment as before rather than holding it for good. Raise the bound if a
	// workload of sub-4 KiB writes shows the regrowth under appendMu.
	if int64(len(s.entries)) > s.set.cap>>minRecordClass {
		s.entries = nil
	} else {
		s.entries = s.entries[:0]
	}
	s.tracker.reset(format.SegmentHeaderSize)
	s.sealState = sealOpen
	s.openSeg.Store(uint64(id))
	// Zero until the roller's own reservation stores the room it leaves:
	// rollerFirst parks every other append until then, and an admission
	// reading the empty segment's room would claim what the roller's piece
	// is about to fill and size its own write one spare short. A take that
	// reads zero here holds a spare it may not need, which fails closed.
	// The zero also outlives a roller that never reserves — closed, stopped
	// on its way back — leaving the open empty segment publishing zero
	// until the next append's own reservation, exactly as a sealed or ended
	// segment does: the figure errs low, never high, and the spare the
	// segment holds unborrowed returns by its recycle.
	s.rollerFirst = true
	s.room.Store(0)
	// The new segment's own second-refusal state: the roll left a segment
	// the stream ended — the one this segment replaces, whatever ended it,
	// its own failure or its own seal's — so a failure in the new one
	// before any sync of it succeeds is the second segment in a row (RFC 1
	// §5.4), which endLocked reads through this pair.
	s.leftFailed = leftEnded
	s.syncedOnce = false
	// The new segment's first window is asked of the read-ahead worker
	// before its first record is reserved, so the fill starts at the
	// header the records follow.
	//
	// decision: the reset drops the old segment's range the worker has not
	// taken yet. That segment takes no record after the roll, whose wait
	// above drained every write to it: the range's bytes were written, so
	// their pages are resident, or lie past its last record, which nothing
	// reads, so a late hint buys nothing.
	// Carrying it would hold a descriptor slot through a synchronous hint on
	// a segment the retirer wants to close, and keep a list that grows past a
	// stopped worker. Carry the range again if a roll ever stops waiting out
	// the old segment's writes, so some could land after it.
	s.hintFrom, s.hintTo = 0, 0
	s.hinted = format.SegmentHeaderSize
	s.hintAheadLocked()
	s.appendMu.Unlock()
	if job != nil {
		go s.sealBehind(job)
	}

	// The old ref is released only outside the lock, and never before a
	// sync covered its writes: a sealed segment's were covered by its
	// seal, which released the stream's reference already (sealLocked), so
	// the handle released here reads zero — from the snapshot for one
	// sealed before it, from the re-read above for one this roll sealed —
	// while an ended segment's coverage came with its window, and its
	// handle stays the stream's until this install.
	if oldRef != (Ref{}) {
		oldRef.Release()
	}
	return nil
}

// noteFailure keeps the failure a write or a sync of the active segment met
// for the seal that may find it later. The caller holds appendMu.
func (s *Stream) noteFailure(err error) {
	if s.failErr == nil || errors.Is(err, syscall.EROFS) {
		s.failErr = err
	}
}

// enterDrain names the calling operation — an append between its
// reservation and its final exit, a stream sync between its window's read
// and its recording — to the seal's drain. The caller holds appendMu.
func (s *Stream) enterDrain() {
	s.pending++
}

// leaveDrain ends what enterDrain named: the drain count drops, and the
// seal waiting on it is woken when it reaches zero. It runs under the
// caller's deferred return, taking the lock itself because the exits it
// leaves from run with none held.
func (s *Stream) leaveDrain() {
	s.appendMu.Lock()
	s.pending--
	if s.pending == 0 {
		s.drained.Broadcast()
	}
	s.appendMu.Unlock()
}

// appendParkHook is the test hook at Append's loop top; see the comment at
// its call site. A check that parks there must nil it before it returns,
// or every later append of the process parks with it.
//
// decision: the hook is a plain package var with no lock of its own: no test
// in this package runs in parallel, so one setter at a time is its only
// writer. It moves onto the stream as a per-instance field the first check
// that needs two streams parked at once — for its clear-on-Close cleanup
// order moves with it.
var appendParkHook func()

// LeaveEnded rolls the stream onto a fresh segment when the one it appends to
// is ended, and does nothing otherwise: the stream's handle on an ended
// segment stays until a roll installs a successor, so a retirement of the
// ended segment parks on the descriptor drain until one does. It is the roll
// an append would make, taken for a caller whose records all settled with no
// append of their own. A roll another caller already runs is waited out and
// the stream read again, and a refusal of the roll — no spare — is returned,
// leaving the stream as it was.
func (s *Stream) LeaveEnded() error {
	return s.leaveEnded(0)
}

// LeaveEndedFor is LeaveEnded for one segment: it rolls the stream only when
// seg is still its current segment. A window of a segment the stream already
// left needs no roll, and must not wait on a newer ended one.
func (s *Stream) LeaveEndedFor(seg core.SegmentID) error {
	return s.leaveEnded(seg)
}

// leaveEnded rolls the stream off its ended segment; when only is non-zero
// it does so only if that segment is still the stream's current one. A roll
// another caller already runs is waited out and the stream read again: a roll
// refused for want of a spare leaves it on the ended segment, and this caller
// then makes its own roll, whose refusal it returns.
func (s *Stream) leaveEnded(only core.SegmentID) error {
	s.appendMu.Lock()
	for s.rolling != nil && !s.closed && s.stopped == nil && s.sealState == sealEnded &&
		(only == 0 || s.id == only) {
		gate := s.rolling
		s.appendMu.Unlock()
		if s.leaveParkHook != nil {
			s.leaveParkHook()
		}
		<-gate
		s.appendMu.Lock()
	}
	// decision: a stopped stream takes no new segment, so it keeps the
	// ended one. Its stop makes the journal read-only, which refuses the
	// retirement the roll would have let through, so the resolution can
	// proceed without it.
	if s.closed || s.stopped != nil || s.sealState != sealEnded || (only != 0 && s.id != only) {
		s.appendMu.Unlock()
		return nil
	}
	s.inflight.Add(1)
	defer s.inflight.Done()
	s.rolling = make(chan struct{})
	s.started = true
	opening := !s.opened
	s.appendMu.Unlock()
	rerr := s.roll(true, Roll{}, opening)
	if rerr == nil && s.rolledHook != nil {
		s.rolledHook()
	}
	s.appendMu.Lock()
	s.rollSettle()
	s.appendMu.Unlock()
	return rerr
}

// Room returns the payload bytes the active segment can still take, the same
// figure the stream's own fit test draws for one more record: the cap less the
// bytes the records took and the header before them, less the seal's reserve
// over all the records the segment holds — this one included, were it appended
// — rounded down to the 8-byte record grid, less a record's own header and body
// bytes. Zero when the stream holds no active segment or nothing more fits,
// and while a roll's new segment waits for its roller's record; never negative.
//
// The read takes no lock and makes no I/O: it loads the figure each section
// of appendMu that moves it stored before releasing the lock (see room), so
// the journal's admission reads it inside its own capacity section without
// nesting the stream's append lock there. The load returns the figure as of
// the last such section to store it, which is the snapshot a read under the
// lock would have taken at that instant and which an append may move on from
// right after, exactly as it could once a locked read returned. Within one
// segment the figure only falls once its roller's record is in, so a load
// that races a reservation returns the larger, earlier figure: the room an
// append measured from it either fills or rolls past, never exceeds, the
// ceiling the appends keep under the lock. Before that record it reads zero,
// the smaller figure, which only makes an admission hold a spare more. A
// seal or an end stores zero before its section releases the lock, so no
// load after it returns the sealed segment's room.
func (s *Stream) Room() int64 {
	return s.room.Load()
}

// RoomForPick answers the placement's own question, which Room's figure must
// not answer: the room a file's first record would find on this stream. A
// stream that has taken no segment holds no active segment whose room to
// read — Room answers zero, and the capacity admission credits none of what
// is not there — while the placement reads the whole room the stream's first
// roll opens from the pool's spare, for a stream never written is room,
// never full. Once the first append publishes the active segment's own room,
// the two answers are the same figure for the rest of the stream's life.
func (s *Stream) RoomForPick() int64 {
	if s.fresh.Load() {
		return EmptyRoom(s.set.Cap())
	}
	return s.room.Load()
}

// WriteRoom is the payload bytes one more write record takes in a segment of
// cap bytes whose next record starts at next with count records already in
// it: the seal's reserve counts the record's footer entry, the remainder is
// floored to the record's 8-byte grid, and the record costs its header and
// the write kind's own body bytes. Stream.Room and the capacity admission
// both draw their figures from it, so they cannot disagree.
func WriteRoom(cap, next, count int64) int64 {
	room := ((cap - next - sealRoom(count+1)) &^ 7) -
		(int64(format.RecordHeaderSize) + format.RecordHeader{Kind: format.KindWrite}.BodySize())
	return max(room, 0)
}

// EmptyRoom is WriteRoom of an empty segment of cap bytes: the most payload
// one write record takes anywhere.
func EmptyRoom(cap int64) int64 { return WriteRoom(cap, format.SegmentHeaderSize, 0) }

// RecordBytes is what one write record of n payload bytes costs: the
// header, the write kind's fixed body bytes, the payload and the padding to
// the record's 8-byte grid.
func RecordBytes(n int64) int64 {
	return format.RecordHeader{Kind: format.KindWrite, Extent: core.Extent{Len: n}}.Size()
}

// rollSettle settles the roll whose gate the caller armed: the gate is
// lifted and the parked appends woken. The caller holds appendMu; the
// waiters hold no lock while they park, so the channel's close under it is
// what wakes them.
func (s *Stream) rollSettle() {
	if s.rolling != nil {
		close(s.rolling)
		s.rolling = nil
	}
	s.rollerFirst = false
}

// SetFsyncHook installs fn, called with the active segment's id, true and
// whether the sync was for a waiter just before SyncSegment issues the
// segment's fsync, and with false once it returns. It must be called before
// the stream's first append; nil removes the hook.
func (s *Stream) SetFsyncHook(fn func(core.SegmentID, bool, bool)) { s.fsyncHook = fn }

// Sync makes the writes of the active segment durable and advances the
// synced-through value the next records carry: the completed prefix is read
// under the lock, the descriptor fsynced outside it, and what the fsync
// therefore covered is recorded on the way back. The first Sync covers the
// segment header (R8), which completes before any reservation exists.
//
// It is the primitive the durability layer's Sync drives. Sync is an
// in-flight operation of the stream's own, counted as an append is, so Close
// waits it out before releasing the active segment's ref — an fsync running
// on a descriptor nobody holds would race the cache's reclaim for the very
// error the sync exists to surface.
//
// decision: Sync answers ErrStreamClosed after Close rather than a soothing
// nil, because Close fsyncs nothing of the appends that landed before it, so
// a nil here would read as "everything acknowledged is durable" to a caller
// that synced after closing. Withdraw it if the durability layer ever needs a
// benign sync past the close; until then the refusal is the true answer.
func (s *Stream) Sync() error {
	_, _, err := s.SyncSegment()
	return err
}

// SyncSegment is Sync that also names the segment the call was of, read under
// the same append domain as the sync's own state, so the durability layer
// attributes a failure to the segment that failed and not to whichever one is
// active by the time it looks. The id is zero when no segment was active or
// the stream was closed. issued is true only when the call reached an fsync of
// the segment's file: a closed stream, no active segment, a sealed segment and
// an ended one all answer without one, so a caller that counts syncs issued
// and failed counts only the calls that report issued.
func (s *Stream) SyncSegment() (id core.SegmentID, issued bool, err error) {
	return s.syncSegment(false)
}

// SyncSegmentForWaiter is SyncSegment for a sync a waiter led; the fsync hook
// sees it as the waiter's.
func (s *Stream) SyncSegmentForWaiter() (id core.SegmentID, issued bool, err error) {
	return s.syncSegment(true)
}

func (s *Stream) syncSegment(waiter bool) (id core.SegmentID, issued bool, err error) {
	var labT0, labT1, labT2, labT3, labThrough, labPrev int64
	if labsync.On.Load() {
		labT0 = labsync.Now()
		defer func() {
			w := int64(0)
			if waiter {
				w = 1
			}
			labsync.Add("segsync", "", int64(id), labT0, labT1, labT2, labT3, labsync.Now(), labThrough, labPrev, w)
		}()
	}
	s.appendMu.Lock()
	if s.closed {
		s.appendMu.Unlock()
		return 0, false, ErrStreamClosed
	}
	if s.id == 0 {
		s.appendMu.Unlock()
		return 0, false, nil // no segment is active: nothing to make durable
	}
	// A sealing segment is parked on the drain's cond until the seal
	// settles, for the platform reports a writeback error once per file and
	// an fsync racing the seal's own could consume the error the seal's
	// steps or their checks needed. A sealed segment's every record is
	// durable by the seal's first step, so the Sync then answers nil
	// without an fsync of its own; an ended segment takes no sync that
	// could claim its bytes durable. sealOpen alone keeps the ordinary
	// path, and a state past the wait is always one of the three the
	// switch answers — the seal never returns the stream to sealOpen.
	// A seal running behind the stream is waited out too: no sync of the
	// successor starts before its predecessor's seal is durable and the
	// header naming it written (behind), so a synced successor always
	// carries that header. The close is read again past the wait.
	for s.sealState == sealSealing || s.behind != nil {
		s.drained.Wait()
	}
	if s.closed {
		s.appendMu.Unlock()
		return 0, false, ErrStreamClosed
	}
	switch s.sealState {
	case sealSealed:
		id := s.id
		s.appendMu.Unlock()
		return id, false, nil
	case sealEnded:
		id := s.id
		s.appendMu.Unlock()
		return id, false, ErrSegmentEnded
	}
	// Counted under the lock Close sets closed under, like Append's, and
	// counted in the seal's drain: a sync in flight when the seal starts,
	// or one arriving before the drain has emptied, is part of what the
	// seal waits out, so its failure reaches the seal's ended-check before
	// it writes (RFC 1 §5.3).
	s.inflight.Add(1)
	defer s.inflight.Done()
	s.enterDrain()
	defer s.leaveDrain()

	through := s.tracker.syncStart()
	labThrough, labPrev = through, s.tracker.synced
	if labT0 != 0 {
		labT1 = labsync.Now()
	}
	// The stream cannot move while the fsync runs: the sync is counted in the
	// drain, a seal waits for it before it seals, and the end's notifier —
	// which the roll over an ended segment waits out — waits for it too, so
	// the tracker and the second-refusal word below are still the segment's
	// own when the fsync returns (R10).
	ref, id := s.ref, s.id
	s.appendMu.Unlock()

	if s.fsyncHook != nil {
		s.fsyncHook(id, true, waiter)
	}
	if labT0 != 0 {
		labT2 = labsync.Now()
	}
	err = ref.Sync()
	if labT0 != 0 {
		labT3 = labsync.Now()
	}
	if s.fsyncHook != nil {
		s.fsyncHook(id, false, waiter)
	}
	if err != nil {
		// The failure belongs to the durability layer's failed window: the
		// caller owns the records the window holds, and no later sync of
		// this segment claims what the failure left — the value stands where
		// the failure found it.
		s.appendMu.Lock()
		s.tracker.syncFail()
		s.noteFailure(err)
		s.appendMu.Unlock()
		return id, true, err
	}
	s.appendMu.Lock()
	// decision: a sync that completes after an earlier sync of the segment
	// failed is not reported, because it covers nothing the tracker may claim
	// (RFC 1 §5.3's failed window: "a second sync can succeed without having
	// written them"); reporting it would let the ledger drop the failed
	// window's entries. Overturned if the durability layer ever needs to see
	// such syncs, which would then need a flag of their own in the event.
	//
	// The report is made under the append domain, after the Track of every
	// record the through offset covers: a slot is complete, and so covered,
	// only after its Track ran under this same lock.
	if s.tracker.syncDone(through) {
		s.sink.Synced(id, through)
	}
	// A sync of the active segment has succeeded: the second-refusal rule
	// reads this beside leftFailed, for a stream that proved this segment
	// durable once is past the window where a failure in it counts as the
	// second in a row (RFC 1 §5.4).
	s.syncedOnce = true
	s.appendMu.Unlock()
	return id, true, nil
}

// syncAtGapHook is the test hook in SyncAt between its checks and its sync,
// where a seal and a roll can still end and leave the segment. A check that
// sets it must nil it before it returns.
var syncAtGapHook func()

// SyncAt makes the record at loc durable, not merely the active segment's: a
// segment the stream has left was either sealed, which made its every record
// durable, or ended by a failure, which made none of them known durable, and
// the answer is ErrSegmentEnded. The segment still active takes Sync.
func (s *Stream) SyncAt(loc Location) error {
	s.appendMu.Lock()
	if s.closed {
		s.appendMu.Unlock()
		return ErrStreamClosed
	}
	// A segment whose seal still runs behind the stream is durable only once
	// that seal is: the wait ends with it sealed, or ended and named below.
	for s.behind != nil && s.behind.id == loc.Segment && !s.closed {
		s.drained.Wait()
	}
	if s.closed {
		s.appendMu.Unlock()
		return ErrStreamClosed
	}
	if _, ended := s.endedLeft[loc.Segment]; ended {
		s.appendMu.Unlock()
		return ErrSegmentEnded
	}
	if s.id != loc.Segment {
		s.appendMu.Unlock()
		return nil
	}
	s.appendMu.Unlock()
	if syncAtGapHook != nil {
		syncAtGapHook()
	}
	if err := s.Sync(); err != nil {
		return err
	}
	// The stream may have rolled away between the checks and the sync; an
	// ended segment it left says the sync covered a successor.
	s.appendMu.Lock()
	_, ended := s.endedLeft[loc.Segment]
	s.appendMu.Unlock()
	if ended {
		return ErrSegmentEnded
	}
	return nil
}

// Seal seals the stream's active segment: early truncates the free tail and
// returns it, full keeps the cap and writes the trailer at its last 32 bytes.
// A seal closes the segment to new reservations, waits for every one
// reserved before it — so the marker lands just past the last completed
// record, never over an in-flight slot (R85) — makes the records durable,
// writes the marker, the footer and the trailer, makes them durable, and, for
// an early seal, truncates and makes that durable (R26).
//
// After a seal the stream stays on its segment — its id alone, for the seal
// made the segment's every bit durable and released the write reference
// (see sealLocked) — and the next append rolls: the seal closed the segment,
// so the roll takes the pool's next spare and names the sealed one as the new
// segment's predecessor.
//
// A second seal is refused with ErrWrongState or ErrSegmentEnded and writes
// nothing: a sealed segment keeps the footer it already carries, and an ended
// one takes no seal (R32, R33).
func (s *Stream) Seal(early bool) (SealResult, error) {
	s.appendMu.Lock()
	s.awaitBehindLocked() // a seal's first step is a sync of the segment
	return s.sealLocked(early, nil)
}

// ErrNotOpenSegment is the refusal of SealOpen when the segment named is not
// the one the stream appends to: the stream rolled, sealed or ended since the
// caller looked. Nothing was written.
var ErrNotOpenSegment = errors.New("segment: the segment is not the stream's open one")

// SealOpen is Seal for a caller that decided on one segment: the check that id
// is the stream's open segment and the seal's own move to sealing happen under
// one hold of the append lock, so a roll between the caller's look and this
// call can never turn the seal onto the successor. Any other segment is
// refused with ErrNotOpenSegment.
func (s *Stream) SealOpen(id core.SegmentID, early bool) (SealResult, error) {
	return s.SealOpenNotify(id, early, nil)
}

// SealOpenNotify is SealOpen with a callback invoked once the seal's marker,
// footer and trailer are durable, for the caller that accounts the seal.
func (s *Stream) SealOpenNotify(id core.SegmentID, early bool, notify func(core.SegmentID)) (SealResult, error) {
	s.appendMu.Lock()
	s.awaitBehindLocked() // a seal's first step is a sync; the check reads the stream past it
	if s.closed || s.id != id || s.sealState != sealOpen {
		s.appendMu.Unlock()
		return SealResult{}, ErrNotOpenSegment
	}
	return s.sealLocked(early, notify)
}

// sealLocked is Seal under the append lock: the caller enters holding
// appendMu and this body releases it on every path, exactly as Seal does,
// so a caller that has the lock — the idle seal's check-and-take below —
// can run the whole seal without releasing it between deciding and acting.
// Behaviour, error values and comments are Seal's own.
func (s *Stream) sealLocked(early bool, notify func(core.SegmentID)) (SealResult, error) {
	job, ok, res, err := s.sealDrainLocked(early)
	if !ok {
		return res, err
	}
	job.notify = notify
	return s.sealWrite(job)
}

// sealDrainLocked is the seal's first half: it closes the active segment to
// reservations, drains it and reads the seal's facts, entering with appendMu
// held and releasing it on every path. ok is false when it answered without a
// seal to write — res and err are then the seal's whole answer — and true
// when job is ready for sealWrite or sealBehind, which owe the in-flight
// count it took.
func (s *Stream) sealDrainLocked(early bool) (job sealJob, ok bool, res SealResult, err error) {
	if s.closed {
		s.appendMu.Unlock()
		return sealJob{}, false, SealResult{}, ErrStreamClosed
	}
	if s.id == 0 {
		s.appendMu.Unlock()
		return sealJob{}, false, SealResult{}, ErrNoSegment
	}
	switch s.sealState {
	case sealSealing, sealSealed:
		s.appendMu.Unlock()
		return sealJob{}, false, SealResult{}, fmt.Errorf("%w: the stream's seal already ran", ErrWrongState)
	case sealEnded:
		s.appendMu.Unlock()
		return sealJob{}, false, SealResult{}, ErrSegmentEnded
	case sealOpen:
		// The one state a seal closes; the count below takes it.
	}
	// Counted with the appends and the syncs, so Close waits a seal out
	// before it releases the segment's ref. The ref and the id are read
	// under this same hold, before the drain's park: the park drops the
	// lock — the drain it waits must run — and a Close racing the park
	// clears the stream's ref and id in that window, so a woken seal that
	// read them after the park would drive the zero ref the close left.
	// The pair read here is the pair the seal owns and drives; whatever a
	// close does after it, the seal is Close's in-flight operation and the
	// pair's release is Close's own wait.
	s.inflight.Add(1)
	sealedID, sealedRef := s.id, s.ref
	s.sealState = sealSealing
	s.openSeg.Store(0)
	s.room.Store(0)

	// The drain: every append reserved below the seal has left, and every
	// sync that started before it or alongside it too, so every record the
	// segment holds is complete and charged and every failure its writes
	// and syncs left is already recorded in the tracker. The wait holds no
	// lock, so the appends and syncs it waits for can finish. A Sync that
	// arrives while the seal is sealing parks here on the same cond rather
	// than racing its fsync against the seal's.
	if s.sealDrainHook != nil {
		s.sealDrainHook()
	}
	for s.pending > 0 {
		s.drained.Wait()
	}
	if s.sealResumedHook != nil {
		s.sealResumedHook()
	}

	// A write or a sync of this segment already failed — its own, or one
	// of the syncs the drain waited out: the segment is ended, not sealed,
	// and the seal writes nothing. The reason names which failure ended
	// it, the way WriteSeal's own ended paths do, and the seal owns the
	// end's event, for the appends whose failures it found have already
	// returned: no completion of the segment holds the event back.
	if s.tracker.freeze || s.tracker.syncFailed {
		reason := fmt.Errorf("%w: a sync of the segment failed", ErrSegmentEnded)
		if s.tracker.freeze {
			reason = fmt.Errorf("%w: a write of the segment failed", ErrSegmentEnded)
		}
		if s.failErr != nil {
			reason = fmt.Errorf("%w: %w", reason, s.failErr)
		}
		endID, notify := s.endLocked(EndSeal, reason)
		s.appendMu.Unlock()
		s.drained.Broadcast() // the Syncs parked on the seal leave with the end
		// The notifier starts whatever the ledger said, for the end already
		// named it to the in-flight group Close waits on: a refusal here is
		// a ledger and a stream that disagree, and it must not turn into a
		// hang of Close and of every later roll on the end's record, which
		// nothing else would ever clear.
		if err := s.set.End(endID); err != nil {
			// The end of a segment the ledger may not know is the
			// stream's own and the seal's refusal above names it; a
			// ledger that cannot end it carries the failure here.
			if notify {
				go s.notifyEnd()
			}
			s.inflight.Done()
			return sealJob{}, false, SealResult{}, errors.Join(ErrSegmentEnded, err)
		}
		if notify {
			go s.notifyEnd()
		}
		s.inflight.Done()
		return sealJob{}, false, SealResult{}, reason
	}

	// A Close may have run while the seal parked on the drain's cond: it
	// cleared the active segment's ref — this seal among the in-flight
	// operations it waits, for it counted itself before the park — so the
	// ref below must never be re-read from the stream. The seal drives the
	// pair it read while it owned the segment, and a close that beat the
	// drain refuses the seal whole: the stream already left the segment
	// (its id is 0 under the close), publishes no further location, and
	// the segment is ended so nothing lands in it again.
	//
	// decision: this end sends no event, for it is the close's own doing —
	// the stream is shutting down and its consumer's contract ends with the
	// stream, not with a farewell the close owes it. The segment still ends
	// in the ledger, held at its cap for a retirement to unlink. Withdrawn
	// when a close needs to hand its segment over, which must then carry
	// its own event and its own cause.
	if s.closed {
		s.sealState = sealEnded
		s.appendMu.Unlock()
		s.drained.Broadcast() // the Syncs parked on the seal leave with the end
		s.inflight.Done()
		if err := s.set.End(sealedID); err != nil {
			return sealJob{}, false, SealResult{}, errors.Join(ErrStreamClosed, err)
		}
		return sealJob{}, false, SealResult{}, ErrStreamClosed
	}

	// The marker sits at the stream's next free slot: every record below it
	// has completed. The entries are ordered for the footer's reader — it
	// takes them ascending by offset while the stream kept them in
	// completion order — by sealSortedEntries. The seal may run behind the
	// stream, so the slice is cloned when the sort hands back the stream's
	// own: the successor's appends refill that one while the seal reads.
	// The id and the ref are the pair the seal read before the drain's
	// park — the same segment it took, whose ref the close racing the
	// park may already have cleared from the stream.
	entries := sealSortedEntries(s.entries)
	if len(entries) > 0 && &entries[0] == &s.entries[0] {
		entries = slices.Clone(entries)
	}
	job = sealJob{
		id: sealedID, ref: sealedRef, marker: s.next, entries: entries, early: early,
		synced: s.tracker.synced, leftFailed: s.leftFailed, syncedOnce: s.syncedOnce,
	}
	s.appendMu.Unlock()
	return job, true, SealResult{}, nil
}

// sealWrite is the seal's second half, run in place: the stream still stands
// on the segment the job drained, so the seal's word settles the stream's own
// seal state, its write reference and, on a failure, the segment's end. It
// releases the in-flight count sealDrainLocked took.
func (s *Stream) sealWrite(job sealJob) (SealResult, error) {
	defer s.inflight.Done()
	sealedID, sealedRef := job.id, job.ref
	res, err := WriteSeal(s.set, sealedRef, s.identity, sealedID, job.marker, job.entries, job.early, s.sink.Synced, job.notify)

	s.appendMu.Lock()
	if err != nil {
		if errors.Is(err, ErrLedgerDisagrees) {
			// The marker, footer and trailer are durable and the file is
			// cut where the seal named it; only a ledger call refused.
			// The disk and the caller's contract say sealed, so the
			// stream reports exactly that — the durable facts in res
			// reach the caller beside the refusal — never "ended",
			// which the durable bytes contradict.
			s.sealState = sealSealed
			ours := s.ref == sealedRef
			if ours {
				s.ref = Ref{}
			}
			s.drained.Broadcast()
			s.appendMu.Unlock()
			if ours {
				// The ref went with the sealed state exactly as the
				// success tail below, ref-for-ref the one it carries in.
				sealedRef.Release()
			}
			return res, err
		}
		// The seal failed: the segment takes no further append and no
		// second seal. WriteSeal has ended it in the ledger for the
		// failures it owns — a failed record sync, a failed write, a
		// failed step-2 sync — so nothing lands in it again, and its
		// successor names none (R33). A refusal the writer does not own,
		// ErrBadCatalog or a ledger's, is a bug in this stream's own
		// catalog: the segment is ended here too, so nothing appends
		// past a refused seal either. Both paths call the seal's own
		// event to their consumer: the drain has emptied, so no slot the
		// segment holds still writes.
		// A failure past the seal's first step came after its record sync
		// succeeded: that is a successful sync of the segment, so the
		// second-refusal rule (RFC 1 §5.4) must not count the failure as one
		// before any sync of the spare.
		var durable recordsDurable
		if errors.As(err, &durable) {
			s.syncedOnce = true
		}
		endID, notify := s.endLocked(EndSeal, err)
		s.drained.Broadcast() // the Syncs parked on the seal leave with the end
		if !errors.Is(err, ErrSegmentEnded) {
			s.appendMu.Unlock()
			if unerr := s.set.End(endID); unerr != nil {
				err = errors.Join(err, unerr)
			}
			if notify {
				go s.notifyEnd()
			}
			return SealResult{}, fmt.Errorf("%w: %w", ErrSegmentEnded, err)
		}
		s.appendMu.Unlock()
		if notify {
			go s.notifyEnd()
		}
		return SealResult{}, err
	}
	s.sealState = sealSealed
	// The write reference goes with the sealed state only when the stream
	// still holds the pair this seal read: a close that took it while the
	// seal's storage steps ran without the lock owns it — the seal is one
	// of Close's in-flight operations, and the pair's release is Close's
	// own wait.
	ours := s.ref == sealedRef
	if ours {
		s.ref = Ref{}
	}
	s.drained.Broadcast() // the Syncs parked on the seal leave with the seal
	s.appendMu.Unlock()
	// Here, at the seal that made the segment durable whole — records,
	// marker, footer and trailer alike — rather than at the roll that may
	// never come: a stream that never appends again stays on a sealed
	// segment for the journal's life, and a retirement of it would
	// otherwise park on the descriptor drain for a file nothing will
	// write again. Appends and syncs of the sealed segment take no
	// reference of it: they roll, or answer already durable, and a reader
	// reaches it through the cache, never through the stream.
	if ours {
		sealedRef.Release()
	}
	return res, nil
}

// sealBehind runs the seal of the segment a roll drained and left, off the
// writer: the stream already appends to the successor, whose syncs wait for
// this seal (behind). A seal that completes — or one whose only refusal is
// the ledger's past its durable steps (ErrLedgerDisagrees) — writes the
// successor's header, clears the slot and releases the segment's write
// reference.
//
// decision: a seal that fails ends the successor too, before the slot clears
// and so before any sync of the successor starts: a later sync of it would
// otherwise prove, to recovery, a seal that never became durable. Both
// segments hand their windows to the consumer, the predecessor's from the
// event below and the successor's from its own notifier, and the stream's
// next append rolls past the ended successor naming none (R33). The
// predecessor's own second-refusal rule (RFC 1 §5.4) is read from the job,
// for the install reset the stream's pair for the successor; the successor's
// end is a consequence, not a refusal of its own, so it is no second segment
// in a row. Withdrawn with the detached seal.
func (s *Stream) sealBehind(job *sealJob) {
	defer s.inflight.Done()
	_, err := WriteSeal(s.set, job.ref, s.identity, job.id, job.marker, job.entries, job.early, s.sink.Synced, job.notify)
	if err == nil || errors.Is(err, ErrLedgerDisagrees) {
		// The seal is durable: the successor's header, naming this segment,
		// is written now, before any sync of the successor can start. A
		// header that fails ends the successor, as a failed write of its
		// records would; the end carries the error, so an EROFS stops the
		// stream at its next append.
		_, herr := job.succRef.WriteAt(job.header, 0)
		s.appendMu.Lock()
		s.behind = nil
		var succ core.SegmentID
		var notify bool
		if herr != nil && !s.closed && s.sealState == sealOpen {
			succ, notify = s.endLocked(EndSeal, fmt.Errorf("%w: its header: %w", ErrSegmentEnded, herr))
		}
		// The ledger's end precedes the broadcast: a Sync the broadcast
		// releases must find the successor already ended, not still sealed.
		// Set.mu is a leaf: endLocked already takes it under appendMu.
		if notify {
			_ = s.set.End(succ)
		}
		s.appendMu.Unlock()
		s.drained.Broadcast() // the successor's syncs, seals and the next roll may pass
		if s.afterSealBroadcast != nil {
			s.afterSealBroadcast()
		}
		if notify {
			go s.notifyEnd()
		}
		job.ref.Release()
		return
	}
	var durable recordsDurable
	syncedOnce := job.syncedOnce || errors.As(err, &durable)
	if !errors.Is(err, ErrSegmentEnded) {
		// A refusal WriteSeal does not own — ErrBadCatalog, a ledger's —
		// ends the segment here, as sealWrite does in place.
		s.set.OweEnd(job.id)
		if unerr := s.set.End(job.id); unerr != nil {
			err = errors.Join(err, unerr)
		}
		err = fmt.Errorf("%w: %w", ErrSegmentEnded, err)
	}

	s.appendMu.Lock()
	s.behind = nil
	if s.endedLeft == nil {
		s.endedLeft = make(map[core.SegmentID]struct{})
	}
	s.endedLeft[job.id] = struct{}{}
	if errors.Is(err, syscall.EROFS) || (job.leftFailed && !syncedOnce) {
		s.stopLocked(err)
	}
	ev := EndEvent{
		Stream: s.no, Segment: job.id, Cause: EndSeal, Err: err,
		Failed: job.marker, SyncedThrough: job.synced,
	}
	fn := s.onEnd
	// The successor is ended unless the close owns the stream, or a failure
	// of its own already ended it with its own word; nothing else moves it
	// while this seal runs, for its seals and its roll wait for the slot.
	var succ core.SegmentID
	var notify bool
	if !s.closed && s.sealState == sealOpen {
		succ, notify = s.endLocked(EndSeal, fmt.Errorf("%w: its predecessor %d's seal failed: %w", ErrSegmentEnded, job.id, err))
	}
	// The ledger's end precedes the broadcast: a Sync the broadcast
	// releases must find the successor already ended, not still sealed.
	// Set.mu is a leaf: endLocked already takes it under appendMu.
	if notify {
		_ = s.set.End(succ)
	}
	s.appendMu.Unlock()
	s.drained.Broadcast()
	if s.afterSealBroadcast != nil {
		s.afterSealBroadcast()
	}

	if fn != nil {
		fn(ev)
	}
	if notify {
		// The notifier starts whatever the ledger said, as the seal's own
		// ended path does: the end is already named to the in-flight group
		// Close waits on, and the ledger's refusal has no caller to reach.
		go s.notifyEnd()
	}
	job.ref.Release()
}

// awaitBehindLocked waits out the seal running behind the stream, if any, or
// until the stream closes, whose refusal the caller then answers at once. The
// caller holds appendMu, which the wait drops while it parks.
func (s *Stream) awaitBehindLocked() {
	for s.behind != nil && !s.closed {
		s.drained.Wait()
	}
}

// WaitSeals waits until every seal a roll left running behind its stream has
// settled, or ctx ends. It issues no sync of its own: a caller that needs the
// sealed segments' storage to be reusable — a repack pass at the journal's
// capacity — waits here rather than meeting a spare the seal has not freed
// yet.
func (ss *Streams) WaitSeals(ctx context.Context) error {
	for i := 0; i < ss.Len(); i++ {
		if err := ss.Stream(i).waitSeals(ctx); err != nil {
			return err
		}
	}
	return nil
}

// waitSeals is WaitSeals for one stream.
func (s *Stream) waitSeals(ctx context.Context) error {
	s.appendMu.Lock()
	defer s.appendMu.Unlock()
	for s.behind != nil || s.sealState == sealSealing {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A cond wait has no context: wake it when ctx ends so the loop can
		// read the error. The callback runs with appendMu held, which the
		// wait drops.
		stop := context.AfterFunc(ctx, func() {
			s.appendMu.Lock()
			s.drained.Broadcast()
			s.appendMu.Unlock()
		})
		s.drained.Wait()
		stop()
	}
	return nil
}

// watchIdle installs the clock the stream's idle time is read from: the
// stream counts as just active from the reading the sealer makes here, so a
// segment that idled before the sealer existed is never sealed the moment
// the sealer appears. The clock is stored before the stamp is taken, so an
// append that lands between the two stamps the clock's own now; the store is
// published by the lock below for any reader that loads the pointer first.
func (s *Stream) watchIdle(c core.Clock) {
	now := c.Elapsed()
	s.idleClock.Store(&clockBox{c: c})
	s.appendMu.Lock()
	if now > s.lastAppend {
		s.lastAppend = now
	}
	s.appendMu.Unlock()
}

// idleDueLocked reports, under the append lock the caller holds, whether the
// stream's active segment is a candidate the idle seal may close at now, and
// the wait until it becomes due. The bytes beyond the segment's last
// catalogued point are next past the segment header: an active segment
// carries no catalog of its own — RFC 28 writes a catalog only in a seal's
// footer — so its last catalogued point is the end of its 48-byte header, and
// every reserved record slot lies beyond it.
//
// The bounds follow the rule's own words: "more than" the threshold is a
// strict comparison — a segment holding exactly the threshold stays open —
// and "has taken no append for 30 s" means an idle time at least the age.
// A stream that is not a candidate answers (false, -1), the wait that tells
// the sealer to ignore it rather than arm one.
func (s *Stream) idleDueLocked(now time.Duration, threshold int64) (due bool, wait time.Duration) {
	// The candidate: a live stream with an open segment holding more than
	// the threshold beyond its last catalogued point.
	//
	// decision: a segment at or under the threshold never seals idle, even
	// one holding only header-only records. At the defaults the whole
	// headroom is below the 16 MiB threshold, so a headroom segment a
	// bounded journal rolls stays active until a repack pass's zero-scope
	// seal reaches it, and that seal skips a header-only segment whose
	// records are still live. Overturned by a bounded journal at its limit
	// under removals whose headroom segments stay active with no pass asked;
	// an idle seal that may close a header-only segment under the threshold
	// replaces the rule.
	if s.closed || s.id == 0 || s.sealState != sealOpen ||
		s.next-format.SegmentHeaderSize <= threshold {
		return false, -1
	}
	idle := now - s.lastAppend
	if idle >= core.IdleSealAge {
		return true, 0
	}
	return false, core.IdleSealAge - idle
}

// idleDue is idleDueLocked under the append lock, taken and released here,
// with no I/O: the peek the idle sealer makes on each of its passes. It is
// a peek alone — the state it reads can change the moment it returns — and
// every caller that acts on a due verdict runs sealIdle, which re-checks
// under the same hold the seal takes.
func (s *Stream) idleDue(now time.Duration, threshold int64) (due bool, wait time.Duration) {
	s.appendMu.Lock()
	defer s.appendMu.Unlock()
	return s.idleDueLocked(now, threshold)
}

// sealIdle seals the stream's active segment early when it is still due at
// now, re-checked under the same hold the seal takes: an append that
// reserved since the sealer's peek wins here and the segment stays open, for
// the reservation and the seal's move to sealSealing happen under one hold
// of appendMu, so no check ever acts on a state a later append moved. An
// append arriving after that move parks on the seal's drain cond and then
// rolls, exactly as for an explicit seal (R85). Not due any more — an append
// landed, another seal ran, the stream closed — the stream is left exactly
// as the peek's caller found it and nothing is written. notify accounts the
// seal once its marker, footer and trailer are durable.
func (s *Stream) sealIdle(now time.Duration, threshold int64, notify func(core.SegmentID)) (sealed bool, res SealResult, err error) {
	s.appendMu.Lock()
	s.awaitBehindLocked() // a seal's first step is a sync of the segment
	if due, _ := s.idleDueLocked(now, threshold); !due {
		s.appendMu.Unlock()
		return false, SealResult{}, nil
	}
	res, err = s.sealLocked(true, notify)
	return true, res, err
}

// ReadAt reads len(p) bytes at offset off of segment seg through the
// descriptor cache: the reference is taken, the read made and the reference
// dropped, with nothing else held across the read.
//
// decision: ReadAt makes one attempt and passes ErrSegmentGone and I/O
// errors through unchanged, because the bounded retry of an I/O error, and
// the unread and suspect states around it, belong to the caller — which
// knows whether the record is already unread, in which case each access
// makes one attempt, never three. Withdraw this if a second caller ever
// needs the same retry loop the consumer runs.
//
// decision: an in-flight read is not counted in inflight, because it holds a
// cache reference and Descriptors.Shutdown waits for every reference, so the
// storage a reader holds is never freed under it. A read that passed the flag
// check but acquires after Shutdown began fails cleanly with ErrCacheClosed.
func (s *Stream) ReadAt(seg core.SegmentID, p []byte, off int64) (int, error) {
	if s.readClosed.Load() {
		return 0, ErrStreamClosed
	}
	ref, err := s.cache.Acquire(seg)
	if err != nil {
		return 0, err
	}
	n, rerr := ref.ReadAt(p, off)
	ref.Release()
	return n, rerr
}

// AcquireRead takes a reference to segment seg for a reader that reads one
// record in more than one read: every read through the reference sees the
// same open descriptor, and a retirement's drain of seg waits until the
// caller releases it. The caller releases it with Ref.Release, holding no lock
// across the reads, and before it takes any lock that ranks above the
// storage guard. A closed stream refuses it with ErrStreamClosed; a segment
// whose Close has begun or whose file is gone answers ErrSegmentGone, as
// ReadAt does.
func (s *Stream) AcquireRead(seg core.SegmentID) (Ref, error) {
	if s.readClosed.Load() {
		return Ref{}, ErrStreamClosed
	}
	return s.cache.Acquire(seg)
}

// OpenSegment returns the segment the stream appends to, when it takes
// appends: false for a stream that has not taken a segment, a closed one, or
// one whose segment is sealing, sealed or ended.
//
// It is one atomic load and takes no lock, so it never waits on an append in
// flight; the answer is a snapshot, as it was once the lock was released.
func (s *Stream) OpenSegment() (core.SegmentID, bool) {
	id := core.SegmentID(s.openSeg.Load())
	return id, id != 0
}

// Identity returns the journal identity the stream seeds its records'
// checksums with, so a reader of a positioned record can verify it.
func (s *Stream) Identity() core.JournalID { return s.identity }

// Set returns the ledger of segments the stream takes its segments from, so a
// caller can claim, release or look up a segment the stream wrote.
func (s *Stream) Set() *Set { return s.set }

// Close closes the stream: further appends answer ErrStreamClosed, and the
// in-flight ones — a roll counted with them, for it runs inside an append and
// its seal is a Close of the segment in its own right, and an in-flight Sync,
// whose fsync holds the descriptor the released ref must not drop — are
// waited for, so on return no append is still writing, no roll is still
// sealing and no sync is still running. The active segment's ref is released,
// so the cache's Shutdown is never blocked by a ref the stream forgot. A
// second Close is a no-op.
func (s *Stream) Close() error {
	ref, began := s.beginClose()
	if !began {
		return nil
	}
	s.finishClose(ref)
	return nil
}

// beginClose marks the stream closed and takes its active ref, so no new
// append or read is admitted from here on; began is false when it was
// already closed. The caller owes one finishClose with the ref.
func (s *Stream) beginClose() (ref Ref, began bool) {
	s.appendMu.Lock()
	defer s.appendMu.Unlock()
	if s.closed {
		return Ref{}, false
	}
	s.closed = true
	s.openSeg.Store(0)
	s.readClosed.Store(true)
	ref = s.ref
	s.ref = Ref{}
	// A seal or a SyncAt parked on the seal behind the stream answers the
	// close at once rather than waiting the seal out.
	s.drained.Broadcast()
	return ref, true
}

// finishClose waits for the appends in flight and releases the ref beginClose
// took. The wait runs outside the lock: an append completing right now takes
// it, and the take's runner settles its gate under it.
func (s *Stream) finishClose(ref Ref) {
	s.inflight.Wait()
	if ref != (Ref{}) {
		ref.Release()
	}
}
