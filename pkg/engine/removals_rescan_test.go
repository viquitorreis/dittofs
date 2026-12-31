package engine_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// rescanPeriod is removal.rescan in the tests of this file.
const rescanPeriod = time.Minute

// indexRead is where one read of the unfinished-removal index began.
type indexRead struct {
	share entity.ShareID
	file  entity.FileID
	after entity.JournalVersion
}

// readGate parks one read of the index once the store has answered it.
type readGate struct {
	*gate

	deaf bool // it waits for the release alone, whatever its ctx does
}

// indexReads is the store with its reads of the unfinished-removal index
// recorded, failed or parked by a test.
type indexReads struct {
	engine.Content

	mu    sync.Mutex
	reads []indexRead
	fails map[entity.ShareID]bool // the share's next read answers errInjected
	gates []*readGate             // of the next reads, nil for one not parked
}

func (x *indexReads) UnfinishedRemovals(
	ctx context.Context,
	share entity.ShareID,
	shard uint64,
	file entity.FileID,
	after entity.JournalVersion,
) iter.Seq2[metadata.UnfinishedRemoval, error] {
	return func(yield func(metadata.UnfinishedRemoval, error) bool) {
		x.mu.Lock()
		x.reads = append(x.reads, indexRead{
			share: share,
			file:  file,
			after: after,
		})
		fail := x.fails[share]
		delete(x.fails, share)

		var g *readGate
		if len(x.gates) > 0 {
			g, x.gates = x.gates[0], x.gates[1:]
		}
		x.mu.Unlock()

		if fail {
			yield(metadata.UnfinishedRemoval{}, errInjected)

			return
		}

		var (
			found []metadata.UnfinishedRemoval
			errs  []error
		)

		for u, err := range x.Content.UnfinishedRemovals(ctx, share, shard, file, after) {
			found, errs = append(found, u), append(errs, err)
		}

		if g != nil {
			close(g.entered)

			if g.deaf {
				<-g.release
			} else {
				select {
				case <-g.release:
				case <-ctx.Done():
					yield(metadata.UnfinishedRemoval{}, ctx.Err())

					return
				}
			}
		}

		for i, u := range found {
			if !yield(u, errs[i]) {
				return
			}
		}
	}
}

// fail makes the next read of share s's index fail.
func (x *indexReads) fail(s engine.Share) {
	x.mu.Lock()
	defer x.mu.Unlock()

	x.fails = map[entity.ShareID]bool{s.ID: true}
}

// park holds the read of the index after the next skip ones.
func (x *indexReads) park(t *testing.T, skip int) *readGate {
	t.Helper()

	g := &readGate{gate: newGate(t)}

	x.mu.Lock()
	defer x.mu.Unlock()

	x.gates = append(make([]*readGate, skip), g)

	return g
}

// taken is every read since the last call of it.
func (x *indexReads) taken() []indexRead {
	x.mu.Lock()
	defer x.mu.Unlock()

	reads := x.reads
	x.reads = nil

	return reads
}

// rescanRig is a bubble whose removals a test has refused for a share's
// full room and found again by the rescan.
type rescanRig struct {
	*workRig

	runs  *resumeLog
	index *indexReads
	sizes map[entity.FileID]int64
}

// rescanBubble runs f over a store of n shares, each with room for room files
// in the removal source, the engine not started. A failing file and a rescan
// both wait a whole period, so no test's outcome rests on a rescan after a
// loss coming sooner.
func rescanBubble(
	t *testing.T,
	n, room int,
	f func(t *testing.T, r *rescanRig),
	deps ...func(*engine.Deps),
) {
	t.Helper()

	r := &rescanRig{
		runs:  newResumeLog(),
		index: &indexReads{},
		sizes: map[entity.FileID]int64{},
	}

	workBubble(t, n, func(t *testing.T, w *workRig) {
		r.workRig = w
		r.e.SetWorkTotals(0, n*room)
		r.period(t, rescanPeriod)
		f(t, r)
	}, append(deps, onResume(r.runs.resume), func(d *engine.Deps) {
		r.index.Content = d.Content
		d.Content = r.index
	})...)
}

// period applies d as removal.rescan and as every retry's wait.
func (r *rescanRig) period(t *testing.T, d time.Duration) {
	t.Helper()

	r.periods(t, d, d)
}

// periods applies rescan as removal.rescan and retry as a retry's wait.
func (r *rescanRig) periods(t *testing.T, rescan, retry time.Duration) {
	t.Helper()

	s := enginetest.Settings
	s.RemovalRescan = rescan
	s.OffloadRetryMin, s.OffloadRetryMax, s.OffloadRetryMaxPressure = retry, retry, retry

	if err := r.e.Apply(s); err != nil {
		t.Fatal(err)
	}

	synctest.Wait()
}

// wait moves the clock d on, and has what that starts run. The first Wait lets
// every goroutine set the timer it waits on: one set after the clock moved
// would be due d too late.
func (r *rescanRig) wait(d time.Duration) {
	synctest.Wait()
	r.clock.Advance(d)
	synctest.Wait()
}

// files is n files of share s with 16 bytes committed, in the order the index
// lists them.
func (r *rescanRig) files(t *testing.T, s engine.Share, n int) []entity.FileID {
	t.Helper()

	ctx := context.Background()
	out := make([]entity.FileID, n)

	for i := range out {
		f := r.create(t, s)

		if _, err := r.e.Write(ctx, s.ID, f, 0, fill(16, 'a'), engine.WriteOpts{}); err != nil {
			t.Fatal(err)
		}

		if err := r.e.CommitExistence(ctx, s.ID, f); err != nil {
			t.Fatal(err)
		}

		out[i], r.sizes[f] = f, 16
	}

	slices.SortFunc(out, func(a, b entity.FileID) int { return bytes.Compare(a[:], b[:]) })

	return out
}

// cut truncates each of files, of share s, by one byte: one removal more.
func (r *rescanRig) cut(t *testing.T, s engine.Share, files ...entity.FileID) {
	t.Helper()

	for _, f := range files {
		r.sizes[f]--

		if err := r.e.Truncate(context.Background(), s.ID, f, r.sizes[f]); err != nil {
			t.Fatal(err)
		}
	}

	synctest.Wait()
}

// full takes n places of share s's room with files whose runs wait until
// release.
func (r *rescanRig) full(t *testing.T, s engine.Share, n int) (release func()) {
	t.Helper()

	held := r.files(t, s, n)
	gates := make([]*resumeGate, n)

	for i, f := range held {
		gates[i] = r.runs.hold(t, f)
	}

	r.cut(t, s, held...)

	return func() {
		for _, g := range gates {
			g.release()
		}

		synctest.Wait()
		r.wantLeft(t, "the room given back", s, 0, held...)
	}
}

// lose has the full room of share s, which is n, refuse a removal of each of
// files, and then gives the room back.
func (r *rescanRig) lose(t *testing.T, s engine.Share, n int, files ...entity.FileID) {
	t.Helper()

	before := r.e.Stats().RemovalsPending
	release := r.full(t, s, n)
	r.cut(t, s, files...)
	release()

	if got, want := r.e.Stats().RemovalsPending-before, int64(len(files)); got != want {
		t.Fatalf("%d more removals pending after %d refused ones", got, want)
	}
}

// removals is the versions of the unfinished removals of file f the store
// lists, one whose record does not read included.
func (r *rescanRig) removals(
	t *testing.T,
	s engine.Share,
	f entity.FileID,
) []entity.JournalVersion {
	t.Helper()

	var versions []entity.JournalVersion

	for u, err := range r.fs.Store.Content().UnfinishedRemovals(
		context.Background(),
		s.ID,
		uint64(s.Shard),
		entity.FileID{},
		entity.JournalVersion{},
	) {
		if err != nil && u.File.IsZero() {
			t.Fatal(err)
		}

		if u.File == f {
			versions = append(versions, u.Version)
		}
	}

	return versions
}

// wantLeft fails unless each of files has n unfinished removals.
func (r *rescanRig) wantLeft(
	t *testing.T,
	when string,
	s engine.Share,
	n int,
	files ...entity.FileID,
) {
	t.Helper()

	for i, f := range files {
		if got := len(r.removals(t, s, f)); got != n {
			t.Errorf("%s: file %d of %d has %d unfinished removals, want %d",
				when, i, len(files), got, n)
		}
	}
}

// The files at the front of a share's index, truncated again before every
// rescan and refused each time, do not keep the files behind them waiting:
// each rescan goes on from where the last one stopped, so with room for one
// file every one of six is done within six rescans.
func TestARescanGoesOnFromWhereTheLastStopped(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 6)
		front, back := files[:2], files[2:]
		r.lose(t, s, 1, back...)

		for range files {
			r.lose(t, s, 1, front...)
			r.wait(rescanPeriod)
		}

		r.wantLeft(t, "after six rescans", s, 0, back...)
	})
}

// A file whose removal is refused once the rescan has passed it is reached by
// the rescan that comes to the end of the index, which goes back to its start.
func TestARescanGoesBackToTheStartOfTheIndex(t *testing.T) {
	rescanBubble(t, 1, 2, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 3)
		r.lose(t, s, 2, files...)

		r.wait(rescanPeriod)
		r.wantLeft(t, "after the first rescan", s, 0, files[:2]...)
		r.wantLeft(t, "after the first rescan", s, 1, files[2])

		r.lose(t, s, 2, files[0])

		r.wait(rescanPeriod)
		r.wantLeft(t, "after the second rescan", s, 0, files...)
	})
}

// A share whose room is held by a file that keeps failing costs its own refused
// removals a wait, and not those of the next share of the journal.
func TestAFullShareStopsNoOtherSharesRescan(t *testing.T) {
	rescanBubble(t, 2, 1, func(t *testing.T, r *rescanRig) {
		r.start(t, r.shares...)

		shares := slices.Clone(r.shares)
		slices.SortFunc(shares, func(a, b engine.Share) int { return int(a.Shard) - int(b.Shard) })
		stuck, other := shares[0], shares[1]

		behind := r.files(t, stuck, 1)
		lost := r.files(t, other, 1)
		r.lose(t, stuck, 1, behind...)
		r.lose(t, other, 1, lost...)

		failing := r.files(t, stuck, 1)
		r.runs.fail(true, failing...)
		r.cut(t, stuck, failing...)

		r.wait(rescanPeriod)
		r.wantLeft(t, "the full share", stuck, 1, behind...)
		r.wantLeft(t, "the other share", other, 0, lost...)
	})
}

// A read of a share's index that fails says nothing of the share: what is
// pending stays counted, the other share's removals are done, and the next
// rescan goes on from where the share's last one stopped.
func TestAFailedReadLeavesTheRescanWhereItWas(t *testing.T) {
	rescanBubble(t, 2, 1, func(t *testing.T, r *rescanRig) {
		s, other := r.shares[0], r.shares[1]
		r.start(t, r.shares...)

		files := r.files(t, s, 3)
		r.lose(t, s, 1, files...)
		r.wait(rescanPeriod)
		r.wantLeft(t, "after the first rescan", s, 0, files[0])

		r.lose(t, s, 1, files[0])

		lost := r.files(t, other, 1)
		r.lose(t, other, 1, lost...)

		before := r.e.Stats().Shares[s.ID].RemovalsPending
		r.index.fail(s)
		r.wait(rescanPeriod)

		if got := r.e.Stats().Shares[s.ID].RemovalsPending; got != before {
			t.Errorf("%d removals pending after a read that failed, want the %d before it",
				got, before)
		}

		r.wantLeft(t, "a failed read", s, 1, files...)
		r.wantLeft(t, "a failed read of the other share", other, 0, lost...)

		r.wait(rescanPeriod)
		r.wantLeft(t, "the rescan after it", s, 0, files[1])
		r.wantLeft(t, "the rescan after it", s, 1, files[0], files[2])
	})
}

// An index key that does not decode while the share is served, which names no
// file, keeps none behind it waiting.
func TestARescanPassesAKeyThatDoesNotDecode(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 2)
		r.lose(t, s, 1, files...)

		// Cut within the file's id, all zeros, so it is in front of every file.
		key := removalEntry(s, entity.FileID{}, entity.JournalVersion{})
		repair := damage(t, r.db, key[:len(key)-keys.IDLen-6], []byte{})

		for range files {
			r.wait(rescanPeriod)
		}

		repair()
		r.wantLeft(t, "after two rescans past the key", s, 0, files...)
	})
}

// The next rescan is counted from the end of the last, so one that reads for
// long is not followed by another at once.
func TestTheNextRescanCountsFromTheEndOfTheLast(t *testing.T) {
	const slow = rescanPeriod / 2

	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 2)
		r.lose(t, s, 1, files...)

		read := r.index.park(t, 0)
		r.wait(rescanPeriod)
		reachedGate(t, "the rescan's read", read.gate)
		r.clock.Advance(slow)
		read.open()
		synctest.Wait()
		r.wantLeft(t, "after the slow rescan", s, 0, files[0])

		r.wait(rescanPeriod - 1)
		r.wantLeft(t, "just before a period from its end", s, 1, files[1])

		r.wait(1)
		r.wantLeft(t, "a period from its end", s, 0, files[1])
	})
}

// A rescan that went back to the start of the index stops where it began, and
// does not read what it already read.
func TestARescanReadsTheIndexOnce(t *testing.T) {
	const read = 256 // the entries one read takes

	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		// The first rescan stops at the second file, refused.
		long := r.stored(t, s, 1, read+1)[1]
		r.wait(rescanPeriod)

		running := r.runs.hold(t, long)
		r.index.taken()
		r.wait(rescanPeriod)

		var from []entity.FileID
		for _, x := range r.index.taken() {
			from = append(from, x.file)
		}

		// Two reads to the end of the index, and one from its start.
		if want := []entity.FileID{long, long, {}}; !slices.Equal(from, want) {
			t.Errorf("the rescan read the index from files %v, want %v", from, want)
		}

		running.release()
		synctest.Wait()
	})
}

// The next rescan is one period after the last, in the settings now in force:
// a shorter period brings it forward, at once when its time has passed, and
// settings applied over and over never put it off.
func TestNewSettingsMoveTheNextRescan(t *testing.T) {
	lost := func(t *testing.T, r *rescanRig) (engine.Share, entity.FileID) {
		t.Helper()

		s := r.shares[0]
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)

		return s, f
	}

	t.Run("halved", func(t *testing.T) {
		rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
			s, f := lost(t, r)

			r.wait(20 * time.Second)
			r.period(t, rescanPeriod/2)
			r.wait(10*time.Second - 1)
			r.wantLeft(t, "just before the new period", s, 1, f)

			r.wait(1)
			r.wantLeft(t, "at the new period", s, 0, f)
		})
	})

	t.Run("past", func(t *testing.T) {
		rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
			s, f := lost(t, r)

			r.wait(40 * time.Second)
			r.wantLeft(t, "before the settings", s, 1, f)

			r.period(t, rescanPeriod/2)
			r.wantLeft(t, "as they are applied", s, 0, f)
		})
	})

	t.Run("applied ten times", func(t *testing.T) {
		rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
			s, f := lost(t, r)

			for range 10 {
				r.wait(rescanPeriod / 10)
				r.period(t, rescanPeriod)
			}

			r.wantLeft(t, "a period after the start", s, 0, f)
		})
	})
}

// rescanGap is offload.retry_min in the tests of a rescan brought forward.
const rescanGap = 10 * time.Second

// early has a refused removal bring the next rescan forward to rescanGap after
// the last one.
func (r *rescanRig) early(t *testing.T) {
	t.Helper()

	s := enginetest.Settings
	s.RemovalRescan = rescanPeriod
	s.OffloadRetryMin, s.OffloadRetryMax = rescanGap, rescanPeriod
	s.OffloadRetryMaxPressure = rescanPeriod

	if err := r.e.Apply(s); err != nil {
		t.Fatal(err)
	}

	synctest.Wait()
}

// A retry_min longer than removal.rescan does not put off the rescan after a
// refusal.
func TestARefusalNeverPutsTheNextRescanOff(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.periods(t, rescanPeriod, 3*rescanPeriod)
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)

		r.wait(rescanPeriod)
		r.wantLeft(t, "a period after the refusal", s, 0, f)
	})
}

// A key that does not decode in the place of a file's unread entry may be that
// entry, so the file stays stalled on it.
func TestAnUnreadEntryIsKeptWhileItsKeyDoesNotDecode(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)

		v := r.removals(t, s, f)[0]
		damage(t, r.db, removalRecord(s.ID, f, v), []byte{0xff})

		for range 7 {
			r.wait(rescanPeriod)
		}

		entry := removalEntry(s, f, v)
		damage(t, r.db, entry, nil)
		damage(t, r.db, entry[:len(entry)-1], []byte{})
		r.wait(rescanPeriod)

		if r.stalled(s, f) == "" {
			t.Error("the file is no longer stalled, though the key that does not decode may be its entry")
		}
	})
}

// A removal refused for a full room is not left for a whole period: the next
// rescan comes offload.retry_min after the last one, or after the journal was
// first served, and no sooner.
func TestARefusedRemovalBringsTheNextRescanForward(t *testing.T) {
	for _, tc := range []struct {
		name  string
		after time.Duration
	}{
		{name: "in the first period"},
		{name: "after a rescan", after: rescanPeriod},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
				s := r.shares[0]
				r.early(t)
				r.start(t, s)
				r.wait(tc.after)

				f := r.files(t, s, 1)[0]
				r.lose(t, s, 1, f)

				r.wait(rescanGap - 1)
				r.wantLeft(t, "just before the gap", s, 1, f)

				r.wait(1)
				r.wantLeft(t, "at the gap", s, 0, f)
			})
		})
	}
}

// A rescan a full room stops does not bring the next one forward itself, so a
// room that stays full is read for once a period.
func TestARescanTheQueueStopsWaitsForThePeriod(t *testing.T) {
	rescanBubble(t, 2, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.early(t)
		r.start(t, r.shares...)

		failing := r.files(t, s, 1)[0]
		r.runs.fail(true, failing)
		r.cut(t, s, failing)

		f := r.files(t, s, 1)[0]
		r.cut(t, s, f)

		r.wait(rescanGap)
		r.wantLeft(t, "the rescan the queue stopped", s, 1, failing, f)

		if got := r.e.Stats().RemovalsPending; got != 2 {
			t.Errorf("RemovalsPending = %d after that rescan, want 2", got)
		}

		// The room is free well before the period ends.
		r.runs.fail(false, failing)

		for range rescanPeriod/rescanGap - 1 {
			r.wait(rescanGap)
		}

		r.wait(rescanGap - 1)
		r.wantLeft(t, "the room given back", s, 0, failing)
		r.wantLeft(t, "just before the period", s, 1, f)

		r.wait(1)
		r.wantLeft(t, "at the period", s, 0, f)
	})
}

// A file listed while a rescan reads the index, its notice lost, is refused by
// that rescan's own post: it is no more reason to bring the next one forward
// than any other file the rescan stops at.
func TestARescanRefusingAListedFileWaitsForThePeriod(t *testing.T) {
	// Room for one file a share and two in all, so the second is listed.
	rescanBubble(t, 2, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.early(t)
		r.start(t, r.shares...)

		f := r.stored(t, s, 1)[0]
		read := r.index.park(t, 0)
		r.wait(rescanPeriod)
		reachedGate(t, "the rescan's read", read.gate)

		release := r.full(t, s, 1)
		r.e.OnQueueEvent(func(event string) bool { return event == "removal_pending" })
		r.cut(t, s, f)
		r.e.OnQueueEvent(func(string) bool { return false })
		read.open()
		synctest.Wait()
		release()

		if got := r.e.Stats().RemovalsPending; got != 2 {
			t.Errorf("RemovalsPending = %d after that rescan, want the file's 2", got)
		}

		r.wait(rescanPeriod - 1)
		r.wantLeft(t, "just before the period", s, 2, f)

		r.wait(1)
		r.wantLeft(t, "at the period", s, 0, f)
	})
}

// A removal refused while a rescan reads the index, too late for that read,
// brings the next one forward.
func TestARemovalRefusedDuringARescanIsNotMissed(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.early(t)
		r.start(t, s)

		read := r.index.park(t, 0)
		r.wait(rescanPeriod)
		reachedGate(t, "the rescan's read", read.gate)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)
		read.open()
		synctest.Wait()

		r.wait(rescanGap - 1)
		r.wantLeft(t, "just before the gap", s, 1, f)

		r.wait(1)
		r.wantLeft(t, "at the gap", s, 0, f)
	})
}

// A refused removal stays in the count of those pending when a later run of
// its file finishes it, until the rescan has read the index from its start to
// its end. Only the removals refused since that start are then still counted.
func TestAWholeRescanCountsTheRefusedRemovalsAnew(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		pending := func(when string, want int64) {
			t.Helper()

			if got := r.e.Stats().RemovalsPending; got != want {
				t.Errorf("%s: RemovalsPending = %d, want %d", when, got, want)
			}
		}

		finished := r.files(t, s, 1)[0]
		r.lose(t, s, 1, finished)
		r.cut(t, s, finished)
		r.wantLeft(t, "its file run again", s, 0, finished)

		files := r.files(t, s, 2)
		r.lose(t, s, 1, files...)
		pending("before the first rescan", 3)

		r.wait(rescanPeriod)
		r.wantLeft(t, "the first rescan", s, 0, files[0])
		r.wantLeft(t, "the first rescan", s, 1, files[1])
		pending("a rescan stopped half way", 3)

		// The second rescan ends the index and stops at the file refused since.
		r.lose(t, s, 1, files[0])
		r.runs.fail(true, files[1])
		r.wait(rescanPeriod)
		pending("the index read to its end", 2)

		r.runs.fail(false, files[1])

		for range 3 {
			r.wait(rescanPeriod)
		}

		r.wantLeft(t, "every removal done", s, 0, files...)
		pending("every removal done", 0)
	})
}

// stalled is the detail of file f's removal_stalled, empty when it has none.
func (r *rescanRig) stalled(s engine.Share, f entity.FileID) string {
	c, _ := shareCondition(r.e.Stats(), s.ID, "removal_stalled", f)

	return c.Detail
}

// unreadAt is the detail of the stall of file f on its removal at version v,
// whose record does not decode.
func unreadAt(f entity.FileID, v entity.JournalVersion) string {
	return fmt.Sprintf("file %v: engine: the unfinished removal at version %x: "+
		"codec: unknown version 255", f, v)
}

// An entry whose record does not decode while the share is served stalls its
// own file and keeps none behind it waiting. Once the record reads again, the
// next rescan clears the stall and the file's removal is done.
func TestARescanPassesAnUnreadEntryAndReadsItAgain(t *testing.T) {
	rescanBubble(t, 1, 2, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 4)
		bad, rest := files[0], files[1:]
		r.lose(t, s, 2, files...)

		v := r.removals(t, s, bad)[0]
		repair := damage(t, r.db, removalRecord(s.ID, bad, v), []byte{0xff})

		// The file unread holds one of the two places.
		for range rest {
			r.wait(rescanPeriod)
		}

		r.wantLeft(t, "after three rescans", s, 0, rest...)

		for range 4 {
			r.wait(rescanPeriod)
		}

		if got, want := r.stalled(s, bad), unreadAt(bad, v); got != want {
			t.Errorf("the file unread is stalled on %q, want %q", got, want)
		}

		for i, f := range rest {
			if got := r.stalled(s, f); got != "" {
				t.Errorf("file %d behind it is stalled on %q", i, got)
			}
		}

		// The file's next run is far off, so only the rescan can clear the stall.
		r.periods(t, rescanPeriod, time.Hour)
		r.wait(rescanPeriod)
		repair()
		r.wait(rescanPeriod)

		if got := r.stalled(s, bad); got != "" {
			t.Errorf("the file is stalled on %q once a rescan read it", got)
		}

		// Reading it again made it no younger: the first rescan listed it, and
		// eight have come since.
		if got, want := r.e.Stats().OldestRemoval, 8*rescanPeriod; got != want {
			t.Errorf("OldestRemoval = %v once the entry was read again, want %v", got, want)
		}

		r.wantLeft(t, "before the file's next run", s, 1, bad)
		r.wait(time.Hour)
		r.wantLeft(t, "the record read again", s, 0, bad)

		if got := r.e.Stats().RemovalsPending; got != 0 {
			t.Errorf("RemovalsPending = %d with every removal done, want 0", got)
		}
	})
}

// A file with two entries unread stays stalled when one of them reads again,
// and is freed once the other is gone from the index.
func TestAFileStaysStalledWhileAnEntryIsUnread(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)
		r.lose(t, s, 1, f)

		versions := r.removals(t, s, f)
		if len(versions) != 2 {
			t.Fatalf("%d removals listed, want 2", len(versions))
		}

		first := removalRecord(s.ID, f, versions[0])
		second := removalRecord(s.ID, f, versions[1])
		repair := damage(t, r.db, first, []byte{0xff})
		damage(t, r.db, second, []byte{0xff})

		for range 7 {
			r.wait(rescanPeriod)
		}

		if got, want := r.stalled(s, f), unreadAt(f, versions[0]); got != want {
			t.Errorf("the file is stalled on %q, want %q", got, want)
		}

		repair()
		r.wait(rescanPeriod)
		r.wait(rescanPeriod)

		// The kind is of the one read again, which the other keeps waiting.
		want := strings.Replace(unreadAt(f, versions[1]), ":", ", kind truncate:", 1)
		if got := r.stalled(s, f); got != want {
			t.Errorf("one entry read again: the file is stalled on %q, want %q", got, want)
		}

		damage(t, r.db, second, nil)
		damage(t, r.db, removalEntry(s, f, versions[1]), nil)
		r.wait(rescanPeriod)

		if got := r.stalled(s, f); got != "" {
			t.Errorf("the other entry gone: the file is stalled on %q", got)
		}

		r.wait(rescanPeriod)
		r.wantLeft(t, "no entry unread", s, 0, f)

		if got := r.e.Stats().RemovalsPending; got != 0 {
			t.Errorf("RemovalsPending = %d with every removal done, want 0", got)
		}
	})
}

// A file truncated while a rescan reads its unread entry again keeps the new
// removal, which that read is too early to find.
func TestARemovalListedDuringARereadIsKept(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)
		damage(t, r.db, removalRecord(s.ID, f, r.removals(t, s, f)[0]), nil)
		r.wait(rescanPeriod)

		reread := r.index.park(t, 0)
		r.wait(rescanPeriod)
		reachedGate(t, "the read of the file's entries", reread.gate)
		r.cut(t, s, f)

		// The rescan goes no further, so it does not list the removal again.
		index := r.index.park(t, 0)

		reread.open()
		reachedGate(t, "the read of the index", index.gate)

		pending := r.e.Stats().RemovalsPending

		index.open()
		synctest.Wait()

		// The one refused at first is counted twice until the index was read whole.
		if pending != 2 {
			t.Errorf("RemovalsPending = %d, want 2: the entry unread and the new one", pending)
		}

		r.wantLeft(t, "before its retry", s, 2, f)
		r.wait(rescanPeriod)
		r.wantLeft(t, "a period later", s, 1, f)
	})
}

// A truncate acknowledged while its share's room is full keeps nothing in
// memory but one more removal in the count, and the next rescan finishes it.
func TestATruncateRefusedByTheQueueIsFinishedByTheRescan(t *testing.T) {
	rescanBubble(t, 2, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, r.shares...)

		release := r.full(t, s, 1)
		f := r.files(t, s, 1)[0]
		r.cut(t, s, f)

		if got := r.e.RemovalsPending(); got != 1 {
			t.Errorf("%d files listed, want the one that holds the room", got)
		}

		if got := r.e.Stats().RemovalsPending; got != 2 {
			t.Errorf("RemovalsPending = %d, want 2: the refused one counts", got)
		}

		release()
		r.wantLeft(t, "before the rescan", s, 1, f)

		r.wait(rescanPeriod)
		r.wantLeft(t, "after the rescan", s, 0, f)
	})
}

// A file whose entries are on two reads of the index and which the queue
// refuses at the second is read again from its first entry.
func TestAFileRefusedAtItsSecondReadIsReadAgainWhole(t *testing.T) {
	const read = 256 // the entries one read takes

	// The engine learns the first of the file's three removals from the first
	// read and runs it. The second read and the truncate bring the other two.
	rescanBubble(t, 1, 2, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		split := r.stored(t, s, read-1, 2)[1]

		second := r.index.park(t, 1)
		r.wait(rescanPeriod)
		reachedGate(t, "the second read of the index", second.gate)

		release := r.full(t, s, 2)
		r.cut(t, s, split)
		r.index.taken()
		second.open()
		synctest.Wait()
		release()
		r.wantLeft(t, "refused at the second read", s, 2, split)

		r.wait(rescanPeriod)
		r.wantLeft(t, "after the next rescan", s, 0, split)

		want := indexRead{
			share: s.ID,
			file:  split,
		}
		if got := r.index.taken(); len(got) == 0 || got[0] != want {
			t.Errorf("the next rescan read the index from %+v, want first %+v", got, want)
		}
	})
}

// stored is n files of share s in the order the index lists them, the i-th with
// counts[i] truncates of a byte each. All of it is written through the store
// alone, so the engine knows of none.
func (r *rescanRig) stored(t *testing.T, s engine.Share, counts ...int) []entity.FileID {
	t.Helper()

	const size = 512

	ctx, x := context.Background(), r.fs.Store.Existence()
	out := make([]entity.FileID, len(counts))

	for i := range out {
		out[i] = r.create(t, s)
	}

	slices.SortFunc(out, func(a, b entity.FileID) int { return bytes.Compare(a[:], b[:]) })

	for i, f := range out {
		failed, err := x.Commit(ctx, []metadata.PendingExistence{{
			Share: s.ID,
			File:  f,
			Ops: []metadata.PendingOp{{
				Version: entity.VersionOf(1),
				Kind:    metadata.OpWrite,
				Extent:  entity.Extent{Length: size},
				Mtime:   committed,
				Ctime:   committed,
			}},
		}}, nil)
		if err != nil || len(failed) > 0 {
			t.Fatal(err, failed)
		}

		r.sizes[f] = size

		for n := range counts[i] {
			r.sizes[f]--

			op := metadata.RemoveOp{
				Version: entity.VersionOf(uint64(n + 2)),
				Kind:    entity.RemoveTruncate,
				Extent:  entity.Extent{Offset: r.sizes[f], Length: 1},
				Time:    committed,
			}
			if err := x.Remove(ctx, s.ID, f, 0, op, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
	}

	return out
}

// A rescan runs nothing of a share that is not bound, which another node may
// serve. The journal's other share is not held up.
func TestARescanLeavesAnUnboundShareAlone(t *testing.T) {
	rescanBubble(t, 2, 1, func(t *testing.T, r *rescanRig) {
		gone, stays := r.shares[0], r.shares[1]
		r.start(t, r.shares...)

		left, done := r.files(t, gone, 1)[0], r.files(t, stays, 1)[0]
		r.lose(t, gone, 1, left)
		r.lose(t, stays, 1, done)

		if err := r.e.Unbind(context.Background(), gone.ID, false); err != nil {
			t.Fatal(err)
		}

		r.wait(rescanPeriod)
		r.wantLeft(t, "unbound", gone, 1, left)
		r.wantLeft(t, "the share still bound", stays, 0, done)

		if got := r.runs.of(left); got != 0 {
			t.Errorf("%d runs of the unbound share's file, want 0", got)
		}

		if got := r.e.RemovalsPending(); got != 0 {
			t.Errorf("%d files listed with no share to run them for, want 0", got)
		}
	})
}

// The rescan runs on a journal first served by a Bind, and by the retried open
// of one refused at the start, as on one served from the start.
func TestARescanRunsHoweverTheJournalIsFirstServed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		serve func(*testing.T, *rescanRig, engine.Share)
	}{
		{
			name: "by the first Bind",
			serve: func(t *testing.T, r *rescanRig, s engine.Share) {
				r.start(t)

				if err := r.e.Bind(context.Background(), s); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "by a late open",
			serve: func(t *testing.T, r *rescanRig, s engine.Share) {
				r.startRefused(t, s)
				r.attachLate()
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
				s := r.shares[0]
				tc.serve(t, r, s)

				f := r.files(t, s, 1)[0]
				r.lose(t, s, 1, f)

				r.wait(rescanPeriod)
				r.wantLeft(t, "a period after the journal is served", s, 0, f)
			})
		})
	}
}

// A Close with a rescan reading the index cancels the read and returns.
func TestACloseEndsARescanInTheStore(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		r.start(t, r.shares...)

		read := r.index.park(t, 0)
		r.wait(rescanPeriod)
		reachedGate(t, "the rescan's read", read.gate)

		began := time.Now()

		if err := returned(t, "Close", closing(r.e, context.Background())); err != nil {
			t.Errorf("Close = %v", err)
		}

		if d := time.Since(began); d != 0 {
			t.Errorf("Close waited %v for the read, want it canceled at once", d)
		}
	})
}

// A Close with a rescan in a read that never ends gives up at its bound, names
// what it waits for, and leaves the journal open. What the read answers once it
// does end is not posted.
func TestACloseReportsARescanTheStoreHolds(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.lose(t, s, 1, f)

		read := r.index.park(t, 0)
		read.deaf = true

		r.wait(rescanPeriod)
		reachedGate(t, "the rescan's read", read.gate)

		closed := closing(r.e, context.Background())

		synctest.Wait()
		r.wait(engine.StopBoundDefault)

		const what = "a retried open, the salvage loop or the removal rescan"
		if err := returned(t, "Close", closed); !unavailable(err) ||
			!strings.Contains(err.Error(), what) {
			t.Errorf("Close = %v, want ErrUnavailable naming %q", err, what)
		}

		if got := r.ev.list(); len(got) != 0 {
			t.Errorf("closes %v with the rescan still running, want none", got)
		}

		read.open()
		synctest.Wait()

		if got := r.runs.of(f); got != 0 {
			t.Errorf("%d runs of the file listed once the engine closed, want 0", got)
		}

		if got := r.e.RemovalsPending(); got != 0 {
			t.Errorf("%d files listed once the engine closed, want 0", got)
		}
	})
}

// untilHeld is until while a test holds a removal's run: it moves the clock all
// the same.
func (u *unit) untilHeld(t *testing.T, what string, cond func() bool) {
	t.Helper()

	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}

		u.clock.Advance(time.Second)
	}
}

// rescans has n rescans of the unit's share read the index and end, each waited
// for with wait: untilHeld while a run is held, until otherwise.
func (u *unit) rescans(
	t *testing.T,
	index *indexReads,
	n int,
	wait func(*testing.T, string, func() bool),
) {
	t.Helper()

	index.taken()

	// The read after the last one is the proof that the last rescan ended.
	for range n + 1 {
		wait(t, "a rescan of the index", func() bool {
			return len(index.taken()) > 0
		})
	}
}

// watchIndex has x record the unit's reads of the index.
func watchIndex(x *indexReads) func(*engine.Deps) {
	return func(d *engine.Deps) {
		x.Content = d.Content
		d.Content = x
	}
}

// A clone whose batch runs through ten rescans, each of which finds it in the
// index, is counted once, never stalls, copies once and answers its client. So
// does one that ends between a rescan's read and its post.
func TestARescanFindsAClonesOwnRemoval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		during func(*testing.T, *unit, *indexReads) (after func())
	}{
		{
			name: "running",
			during: func(t *testing.T, u *unit, index *indexReads) func() {
				u.rescans(t, index, 10, u.untilHeld)

				return func() {}
			},
		},
		{
			name: "ended before the post",
			during: func(t *testing.T, u *unit, index *indexReads) func() {
				read := index.park(t, 0)
				u.untilHeld(t, "a rescan that found the clone", func() bool {
					select {
					case <-read.entered:
						return true
					default:
						return false
					}
				})

				return func() {
					read.open()
					u.rescans(t, index, 1, u.until)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x, index := newResumeLog(), &indexReads{}

			var copied atomic.Int64

			u := clonedUnit(t, onResume(func(
				ctx context.Context,
				next heldResume,
				s entity.ShareID,
				f entity.FileID,
			) (bool, error) {
				advanced, err := x.resume(ctx, next, s, f)
				if advanced {
					copied.Add(1)
				}

				return advanced, err
			}), watchIndex(index))
			src := u.committedFile(t, "src", fill(mib, 's'))
			dst := u.committedFile(t, "dst", fill(mib, 'd'))
			batch := x.hold(t, dst)
			answer := u.startClone(context.Background(), src, dst, vfserr.Extent{Len: mib})

			<-batch.entered

			after := tc.during(t, u, index)

			if got := u.e.Stats().RemovalsPending; got != 1 {
				t.Errorf("%d removals pending while the clone runs, want 1", got)
			}

			batch.release()

			if err := u.answered(t, "the clone", answer); err != nil {
				t.Fatal(err)
			}

			after()
			u.idle(t)

			if u.e.RemovalStalled(dst) {
				t.Error("the clone's destination is removal_stalled")
			}

			if got := copied.Load(); got != 1 {
				t.Errorf("%d batches copied, want the clone's one", got)
			}

			if got := u.e.Stats().RemovalsPending; got != 0 {
				t.Errorf("%d removals pending once the clone ended, want 0", got)
			}

			if got := u.read(t, dst, 0, mib); !bytes.Equal(got, fill(mib, 's')) {
				t.Error("the destination does not read the source")
			}
		})
	}
}

// A clone of an earlier start, found by a rescan while a client's new clone
// onto the same file is on its way, runs no batch once that one is refused:
// nothing holds its source. The file stalls behind it, and says so after ten
// rescans more as well.
func TestARescanRunsNoBatchOfAnAbandonedClone(t *testing.T) {
	x, index := newResumeLog(), &indexReads{}
	u := clonedUnit(t, onResume(x.resume), watchIndex(index))
	src := u.committedFile(t, "src", fill(mib, 's'))
	dst := u.create(t, "dst")

	// Version 2 is newer than anything applied to the destination, so phase 1
	// is written.
	if err := u.fs.Store.Existence().Clone(t.Context(), metadata.CloneOp{
		Share:   u.share.ID,
		File:    dst,
		Version: entity.VersionOf(2),
		Time:    committed,
		Spec: entity.CloneSpec{
			SrcShare: u.share.ID,
			Src:      src,
			Len:      4096,
			AsOf:     entity.VersionOf(1),
		},
	}, nil); err != nil {
		t.Fatal(err)
	}

	if n := u.unpruned(t, dst); n != 1 {
		t.Fatalf("%d unfinished removals before the rescans, want the clone", n)
	}

	entered, refuse := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(refuse) })
	t.Cleanup(release)

	answer := u.startClone(engine.WithAdmitted(context.Background(), func() error {
		close(entered)
		<-refuse

		return errInjected
	}), src, dst, vfserr.Extent{Len: mib})

	<-entered
	u.rescans(t, index, 1, u.until)
	release()

	if err := u.answered(t, "the client's clone", answer); !errors.Is(err, errInjected) {
		t.Fatalf("the client's clone = %v, want its refusal", err)
	}

	const why = "engine: waiting behind an unfinished clone"

	stalled := func() bool {
		c, ok := shareCondition(u.e.Stats(), u.share.ID, "removal_stalled", dst)

		return ok && strings.Contains(c.Detail, why)
	}

	u.until(t, "removal_stalled of the file, "+why, stalled)
	u.rescans(t, index, 10, u.until)
	u.idle(t)

	if !stalled() {
		t.Errorf("the conditions are %+v after ten rescans more, want removal_stalled, %s",
			u.e.Stats().Shares[u.share.ID].Conditions, why)
	}

	if n := u.unpruned(t, dst); n != 1 {
		t.Errorf("%d unfinished removals of the file after ten rescans more, want the clone", n)
	}
}

// Whatever notices of a removal are lost, for a share's full room or before
// the queue, every removal is done within the rescans its share's room asks
// for, with no restart.
func TestALostRemovalNoticeDelaysARemovalAndNeverLosesIt(t *testing.T) {
	const (
		room  = 2
		files = 8
	)

	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed %d", seed+1), func(t *testing.T) {
			rescanBubble(t, 1, room, func(t *testing.T, r *rescanRig) {
				rng := rand.New(rand.NewPCG(seed+1, 0))
				s := r.shares[0]
				r.start(t, s)

				cut := r.files(t, s, files)
				rng.Shuffle(files, func(i, j int) { cut[i], cut[j] = cut[j], cut[i] })

				release := r.full(t, s, room)

				var asked, lost atomic.Int64

				r.e.OnQueueEvent(func(event string) bool {
					if event != "removal_pending" {
						return false
					}

					asked.Add(1)

					if rng.IntN(2) == 0 {
						return false
					}

					lost.Add(1)

					return true
				})

				r.cut(t, s, cut[:files/2]...)
				release()
				r.wantLeft(t, "refused or lost", s, 1, cut[:files/2]...)
				r.cut(t, s, cut[files/2:]...)

				if got := asked.Load(); got != files {
					t.Errorf("%d notices, want one for each of the %d removals", got, files)
				}

				if lost.Load() == 0 {
					t.Error("no notice was lost, want some")
				}

				for range files / room {
					r.wait(rescanPeriod)
				}

				r.wantLeft(t, "after the rescans", s, 0, cut...)

				if got := r.e.Stats().RemovalsPending; got != 0 {
					t.Errorf("%d removals pending after the rescans, want 0", got)
				}
			})
		})
	}
}

// A file whose notice was lost is offered from its list by the next rescan, not
// before, and even when that rescan cannot read the index.
func TestARescanOffersAFileWhoseNoticeWasLost(t *testing.T) {
	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		s := r.shares[0]
		r.start(t, s)

		f := r.files(t, s, 1)[0]
		r.e.OnQueueEvent(func(event string) bool { return event == "removal_pending" })
		r.cut(t, s, f)
		r.index.fail(s)

		r.wait(rescanPeriod - 1)
		r.wantLeft(t, "before the rescan", s, 1, f)

		r.wait(1)
		r.wantLeft(t, "after the rescan", s, 0, f)
	})
}

// refuse truncates file f of share s with x refusing its phase 1, which so
// waits for a retry with the file's guard held.
func (r *rescanRig) refuse(
	t *testing.T,
	x *refusedRemove,
	s engine.Share,
	f entity.FileID,
) {
	t.Helper()
	x.refuse(true)

	if err := r.e.Truncate(t.Context(), s.ID, f, 4); !isDelay(err, vfserr.DelayConflict) {
		t.Fatalf("Truncate = %v, want DelayConflict", err)
	}

	synctest.Wait()
}

// A phase 1 retry whose notice was lost is held by nothing but memory, and
// keeps its file guarded: the next rescan runs it. A notice not lost is counted.
func TestARescanRunsAPhase1RetryWhoseNoticeWasLost(t *testing.T) {
	x := &refusedRemove{}

	rescanBubble(t, 1, 8, func(t *testing.T, r *rescanRig) {
		x.clock = r.clock
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 2)

		r.e.OnQueueEvent(func(event string) bool { return event == "removal_pending" })
		r.refuse(t, x, s, files[0])
		r.e.OnQueueEvent(func(string) bool { return false })

		if got := len(x.times()); got != 1 {
			t.Errorf("%d tries of phase 1 with its notice lost, want the truncate's own", got)
		}

		x.refuse(false)
		r.wait(rescanPeriod - 1)

		if !r.e.GuardHeld(files[0]) {
			t.Error("the file's guard is free before the rescan, want it held")
		}

		r.wait(1)

		if r.e.GuardHeld(files[0]) {
			t.Error("the file is still guarded after the rescan, want its phase 1 run")
		}

		r.wantLeft(t, "after the rescan", s, 0, files[0])

		events := func() int64 {
			return r.e.Stats().Journals[bubbleDevice].QueueEvents["removal_pending"]
		}

		before := events()
		r.refuse(t, x, s, files[1])

		if got := events() - before; got != 1 {
			t.Errorf("%d removal_pending events of a phase 1 to retry, want 1", got)
		}

		x.refuse(false)
		r.wait(rescanPeriod)
	}, onRemove(x.remove))
}

// With room for one file, a rescan offers the one memory alone holds, whose
// guard is held, before one the store lists too.
func TestARescanOffersAGuardedFileFirst(t *testing.T) {
	x := &refusedRemove{}

	rescanBubble(t, 1, 1, func(t *testing.T, r *rescanRig) {
		x.clock = r.clock
		s := r.shares[0]
		r.start(t, s)

		files := r.files(t, s, 2)
		stored, guarded := files[0], files[1]
		held := r.runs.hold(t, stored)

		r.e.OnQueueEvent(func(event string) bool { return event == "removal_pending" })
		r.cut(t, s, stored)
		r.refuse(t, x, s, guarded)
		x.refuse(false)
		r.wait(rescanPeriod)

		if r.e.GuardHeld(guarded) {
			t.Error("the file is still guarded after the rescan, want its phase 1 run")
		}

		held.release()
	}, onRemove(x.remove))
}

// removal_pending counts one event for each file a start, a Bind or a rescan
// finds with removals, and one for each removal journaled.
func TestTheRemovalNoticesAreCounted(t *testing.T) {
	rescanBubble(t, 2, 8, func(t *testing.T, r *rescanRig) {
		s, late := r.shares[0], r.shares[1]
		events := func(when string, want int64) {
			t.Helper()

			got := r.e.Stats().Journals[bubbleDevice].QueueEvents["removal_pending"]
			if got != want {
				t.Errorf("%s: %d removal_pending events, want %d", when, got, want)
			}
		}

		r.stored(t, s, 1, 2)
		r.start(t, s)
		synctest.Wait()
		events("a start that found two files", 2)

		r.wait(rescanPeriod)
		events("a rescan that found none", 2)

		f := r.files(t, s, 1)[0]
		running := r.runs.hold(t, f)
		r.cut(t, s, f)
		events("a truncate", 3)

		r.wait(rescanPeriod)
		events("a rescan that found its file", 4)
		running.release()
		synctest.Wait()

		r.stored(t, late, 2, 1, 1)
		r.bind(t, late)
		events("a Bind that found three files", 7)
	})
}
