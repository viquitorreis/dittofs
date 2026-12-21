package segment

import (
	"context"
	"github.com/cubbit/dittofs/internal/labsync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/journal/internal/core"
	"github.com/cubbit/dittofs/pkg/journal/internal/format"
	"github.com/cubbit/dittofs/pkg/journal/internal/storage"
)

// Grade is how far a ready spare's making went. Both grades are whole spares
// in RFC 28 §2.2's sense — allocated at the cap, synced, renamed, the
// directory synced, every byte reading as zeros — and a take may be handed
// either; they differ only in what a Sync into the segment later costs.
type Grade uint8

const (
	// Allocated is a spare the platform allocated without writing its
	// blocks: on Linux its extents are unwritten, so the first write into
	// each converts it and a Sync after new appends also commits filesystem
	// metadata.
	Allocated Grade = iota + 1
	// Conditioned is a spare whose every block was then written with zeros
	// and synced, so an append overwrites written blocks and a data-only
	// sync commits no metadata (RFC 1 §5.2).
	Conditioned
)

// condChunk is the most one conditioning write covers, and so bounds the wait
// a take that claims the spare being conditioned pays for that write: a piece's
// sync may follow it (awaitRelease).
const condChunk = 1 << 20

// condPiece is how many bytes of a conditioned spare are written between two
// syncs, the piece a conditioned make fills in (fillPiece). A sync cannot be
// cut short, and one over a whole cap of dirty zeros holds the device, and
// every commit on it, for as long as the device takes to write that cap. A
// piece bounds what a store or a stream syncing on the same device waits
// behind to one piece's write, at the cost of one sync per piece where one
// sync a cap would do.
const condPiece = fillPiece

// condZeros is the one buffer every conditioning write reads from. Nothing
// writes to it.
var condZeros [condChunk]byte

// WriteZeros writes zeros over the first size bytes of f, condChunk at a
// time, and does not sync: the conditioning of a spare whose making or
// re-adoption pays it at once rather than through the conditioner. It checks
// ctx before each chunk and returns its error once it is done, so a cancelled
// open stops within one chunk's write.
func WriteZeros(ctx context.Context, f storage.File, size int64) error {
	return writeZerosAt(ctx, f, 0, size)
}

// writeZerosAt is WriteZeros over the n bytes of f from off.
func writeZerosAt(ctx context.Context, f storage.File, off, n int64) error {
	for end := off + n; off < end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		w, err := f.WriteAt(condZeros[:min(end-off, condChunk)], off)
		if err != nil {
			return err
		}
		off += int64(w)
	}
	return nil
}

// conditioning is the pool's conditioner state. Every field but the two take
// counters is guarded by the pool's mu.
type conditioning struct {
	// clock is the pool's clock for the pay-off rule; nil means the pool
	// conditions nothing and keeps one grade, its takes oldest first.
	clock core.Clock
	// graded holds the ready spares of the conditioned grade; a ready spare
	// absent from it is of the allocated grade.
	graded map[core.SegmentID]bool
	// kick wakes the conditioner: a spare landed, or a take moved the
	// pay-off rule's figures.
	kick chan struct{}
	// stocked is set once the pool first holds every class at its goal: the
	// refill makes the spares before it conditioned (see refill), and the
	// ones after it of the allocated grade.
	stocked bool

	// id is the spare being written, 0 when none; claimed says a take was
	// handed it, and released is closed once the conditioner writes no more
	// into it.
	id       core.SegmentID
	claimed  bool
	released chan struct{}
	began    time.Duration // the clock's reading when id's conditioning began

	// The pay-off rule's figures, measured on clock: when the last take was
	// handed its spare, how long the last whole conditioning took (0 before
	// one finishes), and whether the rule has paused the conditioner.
	lastTake time.Duration
	took     bool
	last     time.Duration
	paused   bool

	// readyN mirrors len(graded) for Counters; takesConditioned and
	// takesAllocated count the takes by the grade they were handed.
	readyN, takesConditioned, takesAllocated atomic.Int64
}

// SetConditioner makes the pool condition its spares, measuring the pay-off
// rule on clock: spares it makes or adopts of the allocated grade are
// upgraded one at a time off the write path, and a take prefers a
// conditioned one. Without it the pool keeps one grade and hands spares out
// oldest first, as on a platform whose allocation is already the whole make.
// It runs between construction and Start.
func (p *Pool) SetConditioner(clock core.Clock) {
	p.cond.clock = clock
	p.cond.kick = make(chan struct{}, 1)
}

// pickLocked returns the index of the ready spare of class c a take is
// handed: in a pool that conditions, the oldest conditioned one, else the
// oldest allocated one not being conditioned, else the one being
// conditioned, which the take then claims; in one that does not, the oldest.
// The caller holds mu and has checked the list is not empty.
func (p *Pool) pickLocked(c Class) int {
	if p.cond.clock == nil {
		return 0
	}
	other := -1
	for i, id := range p.ready[c] {
		if p.cond.graded[id] {
			return i
		}
		if other < 0 && id != p.cond.id {
			other = i
		}
	}
	return max(other, 0)
}

// takeAtLocked removes the i-th ready spare of class c for a take and
// returns it, counting its grade and the take's arrival for the pay-off rule.
// A take handed the spare being conditioned claims it: the conditioner stops
// before its next write, and the channel returned is the caller's to wait on
// once it has left mu. The caller holds mu.
func (p *Pool) takeAtLocked(c Class, i int) (core.SegmentID, <-chan struct{}) {
	id := p.removeAtLocked(c, i)
	if p.cond.clock == nil {
		return id, nil
	}
	now := p.cond.clock.Elapsed()
	var claimed <-chan struct{}
	if id == p.cond.id {
		p.cond.claimed = true
		claimed = p.cond.released
		// The conditioning has run at least this long and is not done: a
		// lower bound of what a whole one costs, which the rule below
		// compares this take's arrival with.
		p.cond.last = max(p.cond.last, now-p.cond.began)
	}
	labG := int64(1)
	if p.cond.graded[id] {
		labG = 2
	}
	labsync.Add("take", "", labsync.Now(), int64(id), labG, int64(c))
	if p.cond.graded[id] {
		delete(p.cond.graded, id)
		p.cond.readyN.Add(-1)
		p.cond.takesConditioned.Add(1)
	} else {
		p.cond.takesAllocated.Add(1)
	}
	p.tookLocked(now)
	return id, claimed
}

// awaitRelease waits until the conditioner writes no more into the spare a
// take claimed from it; a nil channel is a take that claimed nothing.
//
// decision: a take handed the spare being conditioned waits for the one
// conditioning write in flight, at most condChunk bytes into the page cache,
// and for the piece's sync it may be running, at most condPiece: the write
// and the stream's own would otherwise race over the same bytes, and a zero
// landing after a record would erase it, where a sync adds no byte and only
// cannot be cut short. Only a take that finds no other spare of its class
// ready meets it, for pickLocked hands out every other one first and the
// conditioner works on the newest, and the pay-off rule pauses the
// conditioner under frequent takes. Overturned by a trace showing takes
// parked here, which would ask for writes into the spare's tail first, so
// that the write in flight never overlaps the stream's head.
func awaitRelease(claimed <-chan struct{}) {
	if claimed != nil {
		<-claimed
	}
}

// tookLocked feeds the pay-off rule a take that arrived at now. The caller
// holds mu.
//
// decision: the conditioner runs only while it pays — while takes arrive
// slower than one conditioning completes — and both figures are the pool's
// own, read on its clock: a take arriving within the last whole
// conditioning's duration of the one before it pauses the conditioner, which
// resumes only once no take has arrived for twice that duration. The factor
// two is the hysteresis band, a ratio of the pool's own measurements and of
// no rate or device: takes spaced between one and two conditionings apart
// leave the conditioner as it was, so it does not flap at the boundary.
// Under a sustained load the device then carries payload only and the
// streams roll into allocated spares, each paying a metadata commit per Sync
// in that segment; an idle or slow journal has all its spares conditioned.
// Overturned by J1's mixed-durability row showing a syncing stream losing
// more to allocated segments than the bulk stream gains, which would ask for
// the syncing stream's own takes to be served conditioned first.
func (p *Pool) tookLocked(now time.Duration) {
	if p.cond.took && p.cond.last > 0 && now-p.cond.lastTake < p.cond.last {
		p.cond.paused = true
	}
	p.cond.lastTake, p.cond.took = now, true
	p.wakeConditionerLocked()
}

// wakeConditionerLocked wakes the conditioner, coalescing; a pool that
// conditions nothing has no channel and wakes nothing. The caller holds mu.
func (p *Pool) wakeConditionerLocked() {
	if p.cond.kick == nil {
		return
	}
	select {
	case p.cond.kick <- struct{}{}:
	default:
	}
}

// nextToConditionLocked returns the ready spare the conditioner upgrades
// next, or 0 when every ready spare is conditioned: the newest allocated
// spare of the content class, else of the headroom, else of the reserve.
// The newest is the one a take reaches last, so the take that claims it is
// the rarest one. The caller holds mu.
func (p *Pool) nextToConditionLocked() core.SegmentID {
	for _, c := range [...]Class{Content, Headroom, Reserve} {
		for i := len(p.ready[c]) - 1; i >= 0; i-- {
			if id := p.ready[c][i]; !p.cond.graded[id] {
				return id
			}
		}
	}
	return 0
}

// conditioner is the pool's second worker: it upgrades ready spares of the
// allocated grade one at a time while the pay-off rule lets it, and parks
// on its kick, the rule's resume time or Stop otherwise.
func (p *Pool) conditioner() {
	defer p.wg.Done()

	for {
		p.mu.Lock()
		if p.stopped {
			p.mu.Unlock()
			return
		}
		id := p.nextToConditionLocked()
		var resume <-chan struct{}
		if id != 0 && p.cond.paused {
			idle := p.cond.clock.Elapsed() - p.cond.lastTake
			if wait := 2*p.cond.last - idle; wait > 0 {
				resume, id = p.cond.clock.After(wait), 0
			} else {
				p.cond.paused = false
			}
		}
		if id != 0 {
			p.cond.id, p.cond.claimed = id, false
			p.cond.released = make(chan struct{})
			p.cond.began = p.cond.clock.Elapsed()
		}
		p.mu.Unlock()

		if id == 0 {
			select {
			case <-p.done:
				return
			case <-p.cond.kick:
			case <-resume:
			}
			continue
		}
		// A read-only journal writes nothing it need not (RFC 1 §5.4), and a
		// conditioning that failed would fail again at once: either way the
		// spare stays allocated, and the conditioner waits for the next kick
		// rather than ask again, as the refill retries a failed make.
		failed := p.readOnly != nil && p.readOnly() != nil
		if failed {
			p.endConditioning(id, false)
		} else {
			failed = !p.condition(id)
		}
		if failed {
			select {
			case <-p.done:
				return
			case <-p.cond.kick:
			}
		}
	}
}

// condition writes zeros over every byte of spare id, condChunk at a time,
// syncing each condPiece as a conditioned make does, and marks it conditioned
// once the last write is synced. Before each write, and before each piece's
// sync, it stops if a take claimed the spare, the pay-off rule paused, or the
// pool stopped: the spare is then of the allocated grade still, whatever
// share of its blocks the writes reached, for a block written with zeros and
// one unwritten both read as zeros. The final sync has no such check before
// it: a claim or a stop skips it, a pause does not, for the pause can land
// with the last byte written already. A write or sync that fails leaves the
// spare allocated too, logged: the conditioning is an optimisation, never a
// spare's validity. It reports false only for such a failure.
//
// ponytail: a conditioning cut short keeps no progress: the spare's next
// conditioning writes it again from its first byte, and one the pay-off
// rule paused under load costs the bytes it had written. Keep the offset
// reached per spare, and resume there, once a trace shows paused
// conditionings rewriting a large share of the device's bytes.
func (p *Pool) condition(id core.SegmentID) bool {
	f, err := p.m.fs.Open(format.SegmentName(id))
	if err != nil {
		p.endConditioning(id, false)
		p.log.Warn("segment: the pool did not condition a spare", "id", uint64(id), "err", err)
		return false
	}

	size := p.m.set.cap
	off := int64(0)
	for piece := int64(0); off < size; {
		p.mu.Lock()
		stop := p.cond.claimed || p.cond.paused || p.stopped
		p.mu.Unlock()
		if stop {
			break
		}
		var n int
		n, err = f.WriteAt(condZeros[:min(size-off, condChunk)], off)
		off += int64(n)
		if err != nil {
			break
		}
		// Sync each piece as it fills, as a conditioned make does, so no
		// sync holds the device for a whole cap. The last piece is covered by
		// the sync below. A claim, a pause or a stop that lands during the
		// piece's last write is re-read here, as fillZeros checks its halt
		// before each sync: the spare is not graded once any of them holds,
		// so the sync buys nothing while a take waits through it.
		if off-piece >= condPiece && off < size {
			p.mu.Lock()
			stop = p.cond.claimed || p.cond.paused || p.stopped
			p.mu.Unlock()
			if stop {
				break
			}
			if err = f.Sync(); err != nil {
				break
			}
			piece = off
		}
	}

	// No write follows this point: a take that claims the spare from here
	// on, or claimed it already, waits for nothing more.
	// A stopping pool skips the last sync: the spare stays of the allocated
	// grade, and Stop does not wait for that last piece's flush.
	//
	// decision: a pause does not skip the last sync, where a claim and a stop
	// do. A pause can land during the last piece's writes, every byte written
	// already, and a spare abandoned there pays a whole cap at its next
	// conditioning where the sync pays one piece. Overturned by a trace
	// showing pauses landing in a spare's last piece often enough that the
	// cap's rewrite is the load's cost.
	p.mu.Lock()
	whole := off == size && err == nil && !p.cond.claimed && !p.stopped
	p.releaseLocked()
	p.mu.Unlock()

	// The pieces before the last synced as they filled, so this covers at
	// most one piece: a Stop that lands while it runs waits for that piece,
	// never for a cap. A take never waits here: releaseLocked ran above.
	if whole {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	p.endConditioning(id, whole && err == nil)
	if err != nil {
		p.log.Warn("segment: the pool did not condition a spare", "id", uint64(id), "err", err)
	}
	return err == nil
}

// gradeLocked marks ready spare id of the conditioned grade, in a pool that
// keeps grades; one that conditions nothing keeps one grade and marks none.
// The caller holds mu.
func (p *Pool) gradeLocked(id core.SegmentID) {
	if p.cond.clock == nil || p.cond.graded[id] {
		return
	}
	p.cond.graded[id] = true
	p.cond.readyN.Add(1)
}

// releaseLocked closes the released channel of the conditioning under way,
// once: the conditioner writes no more into its spare. The caller holds mu.
func (p *Pool) releaseLocked() {
	if p.cond.released != nil {
		close(p.cond.released)
		p.cond.released = nil
	}
}

// endConditioning ends the conditioning of spare id: when done, a spare still
// ready and unclaimed is marked conditioned and the duration feeds the
// pay-off rule.
func (p *Pool) endConditioning(id core.SegmentID, done bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.releaseLocked()
	if done && !p.cond.claimed {
		// Measured before the grade is counted: a reader of Counters that
		// sees the spare conditioned sees the clock no later than its end.
		p.cond.last = p.cond.clock.Elapsed() - p.cond.began
		p.gradeLocked(id)
	}
	p.cond.id, p.cond.claimed = 0, false
	p.settled.Broadcast() // WaitIdle reads the conditioning's end
}
