package protocol

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/vfs"
)

// renewalInterval is how far apart a client's SEQUENCEs renew its lease, a
// ninth of that period: the limiter below claims at most one Renew per
// interval, so the status a SEQUENCE's flags read may be one interval behind
// (RFC 14 section 4.1: the 10 s is a proposal, not measured; shorten it if
// revoked-state flags are seen arriving late enough to matter).
const renewalInterval = 10 * time.Second

// limiter is one client's half of the renewal limiter: the monotonic reading
// of its lease's last renewal, the status that renewal answered, and the mark
// of its accepted RECLAIM_COMPLETE. The reading starts at the limiter's own
// never-renewed state, not a clock reading: a clock that has yet to move is a
// reading a first claim could not otherwise tell apart from none.
//
// The status, the mark and the completed instances change together under mu,
// which no service call is made under: a renewal settling and a completion
// being accepted take turns, whichever comes first. The completions of the
// client wait for each other on rc, which the completion's service call is made
// under, so two of them never both reach the service.
type limiter struct {
	last     atomic.Int64                     // the last renewal's Elapsed reading, -1: none yet
	kept     atomic.Pointer[vfs.ClientStatus] // the status the last renewal answered
	accepted atomic.Bool                      // the client's RECLAIM_COMPLETE was accepted

	rc sync.Mutex // one completion at a time, over its service call

	mu   sync.Mutex
	done []vfs.GraceRef // the instances the client's accepted completions ended
}

// Claim is the renewal limiter: it reports whether the client of sess owes a
// lease renewal now, and the status its last renewal kept, which a SEQUENCE
// serves as its reply's flags. A call within the interval reads the reading
// and the status with atomics alone; a claim, the client's first or one past
// the interval, takes the reading under the registry's lock after a recheck,
// so the slots of one session crossing the interval together make a single
// Renew, and before the call it claims for: a renewal in flight already counts
// on the reading.
func (s *Sessions) Claim(sess *Session) (owed bool, kept *vfs.ClientStatus) {
	now := s.clk.Elapsed()

	if last := sess.lim.last.Load(); last >= 0 && now-time.Duration(last) < renewalInterval {
		return false, sess.lim.kept.Load()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if last := sess.lim.last.Load(); last >= 0 && now-time.Duration(last) < renewalInterval {
		return false, sess.lim.kept.Load()
	}

	sess.lim.last.Store(int64(now))

	return true, nil
}

// Unclaim hands the claim back: a renewal that failed leaves the client's
// next SEQUENCE free to claim again, not waiting the interval out past the
// error. The reading goes back to none, which owes a renewal as the reading
// a claim took over did, one the claim found at least an interval old.
func (s *Sessions) Unclaim(sess *Session) {
	sess.lim.last.Store(-1)
}

// Settled keeps st, the status the renewal answered, as the client's kept
// status, which every SEQUENCE of the interval reads its flags from, and
// answers the status kept. An instance the client's accepted completions
// ended is dropped from it: a renewal that read the service before a
// completion and settles after it shows the instance still owed, and the
// client is not told to reclaim it again. A status that asks for a reclaim
// still clears the client's accepted mark: a new grace instance is completed
// with a fresh RECLAIM_COMPLETE.
func (s *Sessions) Settled(sess *Session, st *vfs.ClientStatus) *vfs.ClientStatus {
	lim := sess.lim

	lim.mu.Lock()
	defer lim.mu.Unlock()

	if st.ReclaimNeeded {
		if rest := without(st.Reclaim, lim.done); len(rest) != len(st.Reclaim) {
			cp := *st
			cp.Reclaim, cp.ReclaimNeeded = rest, len(rest) > 0
			st = &cp
		}
	}

	if st.ReclaimNeeded {
		lim.accepted.Store(false)
	}

	lim.kept.Store(st)

	return st
}

// without is refs less the instances in gone, refs itself where none is in it.
func without(refs, gone []vfs.GraceRef) []vfs.GraceRef {
	if !slices.ContainsFunc(refs, func(r vfs.GraceRef) bool { return slices.Contains(gone, r) }) {
		return refs
	}

	return slices.DeleteFunc(slices.Clone(refs), func(r vfs.GraceRef) bool { return slices.Contains(gone, r) })
}

// Shown accumulates the grace instances st shows into the session's own
// list, for the RECLAIM_COMPLETE its client sends over it: an instance
// another session of the client was shown is not this one's to complete. A
// status that asks for no reclaim shows none, and the one status names its
// instances once however many SEQUENCEs carry it.
func (sess *Session) Shown(st *vfs.ClientStatus) {
	if st == nil || !st.ReclaimNeeded {
		return
	}

	sess.graceMu.Lock()
	defer sess.graceMu.Unlock()

	if sess.merged == st {
		return
	}

	for _, ref := range st.Reclaim {
		if !slices.Contains(sess.grace, ref) {
			sess.grace = append(sess.grace, ref)
		}
	}

	sess.merged = st
}

// Complete runs a RECLAIM_COMPLETE over sess: do is the service's call, handed
// the grace instances the session's own replies showed, and it is run once
// the client's earlier completions are over, so two of them never both reach
// the service. It answers already where the client's completion was accepted
// and stands, until a renewal reports a reclaim anew, and then do is not run.
// A completion the service accepts ends the instances do was handed and no
// others: a renewal that showed the session another meanwhile leaves it owed.
func (s *Sessions) Complete(sess *Session, do func([]vfs.GraceRef) error) (already bool, err error) {
	lim := sess.lim

	lim.rc.Lock()
	defer lim.rc.Unlock()

	if lim.accepted.Load() {
		return true, nil
	}

	sess.graceMu.Lock()
	refs := slices.Clone(sess.grace)
	sess.graceMu.Unlock()

	if err := do(refs); err != nil {
		return false, err
	}

	lim.mu.Lock()
	defer lim.mu.Unlock()

	for _, r := range refs {
		if !slices.Contains(lim.done, r) {
			lim.done = append(lim.done, r)
		}
	}

	sess.graceMu.Lock()
	sess.grace = without(sess.grace, refs)

	owed := len(sess.grace) > 0
	if !owed {
		sess.merged = nil
	}

	sess.graceMu.Unlock()

	// the client's status keeps its other flags with the instances ended gone,
	// and the reclaim bit while an instance is left in it, whichever session
	// was shown it: a sibling's renewal that settled one between this
	// session's SEQUENCE and its completion is the sibling's to complete. The
	// mark is set only when none is left. A session owing nothing while the
	// client's list is not empty reaches the service with an empty list and
	// is answered OK (the race window only).
	left := false

	if st := lim.kept.Load(); st != nil && st.ReclaimNeeded {
		cp := *st
		cp.Reclaim = without(st.Reclaim, refs)
		cp.ReclaimNeeded = len(cp.Reclaim) > 0
		left = cp.ReclaimNeeded

		lim.kept.Store(&cp)
	}

	if !left {
		lim.accepted.Store(true)
	}

	return false, nil
}
