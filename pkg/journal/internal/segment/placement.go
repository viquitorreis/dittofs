package segment

import (
	"github.com/cubbit/dittofs/internal/labsync"
	"sync"

	"github.com/cubbit/dittofs/pkg/journal/internal/core"
)

// placement is the owner of the one question every layer of the journal asks
// of the streams: which one does this file's records append on. The answer
// is chosen once per file, at the first interest the journal takes in it,
// and never changes afterward: not on a roll, a re-append after a failed
// window, or an open that recovers the file's records, for the order of a
// file's records and the merge order of its drop ranges ride on the one
// stream.
//
// A file's placement is derivable from its records alone: an open seeds this
// table from the streams the segments carrying a file's records name, so the
// choice never reads the clock, a caller's identity, or any state a torn
// recovery cannot rebuild. A file whose records the open found, in segments
// whose headers and recorded marks name no stream, is seeded to the hash
// stream the placement before the room's choice gave every file, which
// answers the same way in every process, so the open moves no recovered
// file. A file the journal has no record of is chosen by the room, once.
//
// decision: the choice for a file the journal has no record of reads each stream's room
// and nothing else — never who the caller is, what share the file belongs to,
// or any cohort membership — so no workload can steer a file beside writers
// it did not choose except by filling the room itself. Which stream that
// leaves fullest at the moment of the choice is decided by the appends in
// flight, and a file that syncs beside heavier writers of its room pays for
// their flush with its own latency; that price is bounded by the number of
// streams, which is configurable, and withdrawn only by a placement that
// weighs the sync beside the room.
type placement struct {
	// decision: mu is a leaf: every critical section is map and atomic
	// loads alone — each stream's room figures arrive through atomics that no
	// lock of the journal guards — so no other lock is taken with it held.
	mu    sync.RWMutex
	where map[core.FileID]int
}

// pick names the stream a file no record names appends on: the stream whose
// first record would find the most room — RoomForPick, the room a stream that
// never took a segment opens at its first roll beside the active segment's. Ties break to the lowest number, so
// files that arrive one after another spread across the streams as each
// append takes its room from the stream before it, and files whose first
// interest arrives together — the shape a burst of writers makes — read the
// same rooms before any of their own appends move them, and so meet on the
// one stream a flush covers at once. Where no stream holds room — every one
// mid-roll or drained — the hash answers, and answers the same way in every
// process.
func (ss *Streams) pick(file core.FileID) int {
	best, bestRoom, seen := 0, int64(0), false
	for i, s := range ss.s {
		if r := s.RoomForPick(); !seen || r > bestRoom {
			best, bestRoom, seen = i, r, true
		}
	}
	if !seen || bestRoom <= 0 {
		return StreamIndex(file, len(ss.s))
	}
	return best
}

// place chooses the file's stream once, on the first interest the journal
// takes in the file, and returns it; the choice outlives the call.
//
// ponytail: the table keeps an entry for every file the journal has ever
// placed, for the stickiness needs it as long as the file can append, and no
// event of the journal names the moment a file stops being able to. Its size
// is bounded by the files that ever held a record, beside an index that
// holds an entry for every extent of the same files (RFC 1 §4.2). Evict on
// the index's own liveness — the event the last record of a file leaves —
// when a count of files ever placed crosses the index's file count, which
// no measurement of the default has shown yet.
func (ss *Streams) place(file core.FileID) int {
	ss.placed.mu.RLock()
	i, ok := ss.placed.where[file]
	ss.placed.mu.RUnlock()
	if ok {
		return i
	}
	ss.placed.mu.Lock()
	defer ss.placed.mu.Unlock()
	if i, ok := ss.placed.where[file]; ok {
		return i
	}
	i = ss.pick(file)
	labsync.Add("place", "", labsync.Now(), int64(i))
	ss.placed.where[file] = i
	return i
}

// SeedStream records the stream the file's records already name, as an open
// that recovered them does. The first answer stands: a stream the build does
// not own, and a file already placed, are left as they are.
//
// The seed is the only path that answers for a file its records can name, so
// the file the recovery found never takes the pick, and its records keep
// their stream.
func (ss *Streams) SeedStream(file core.FileID, no uint32) {
	if no >= uint32(len(ss.s)) {
		return
	}
	ss.placed.mu.Lock()
	defer ss.placed.mu.Unlock()
	if _, ok := ss.placed.where[file]; !ok {
		ss.placed.where[file] = int(no)
	}
}

// StreamOf answers the stream a file's placement has already named: seeded
// by an open or chosen at its first interest. False when none has.
func (ss *Streams) StreamOf(file core.FileID) (int, bool) {
	ss.placed.mu.RLock()
	defer ss.placed.mu.RUnlock()
	no, ok := ss.placed.where[file]
	return no, ok
}
