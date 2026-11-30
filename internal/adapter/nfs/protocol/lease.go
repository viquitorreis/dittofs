package protocol

import (
	"slices"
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
type limiter struct {
	last     atomic.Int64                     // the last renewal's Elapsed reading, -1: none yet
	kept     atomic.Pointer[vfs.ClientStatus] // the status the last renewal answered
	accepted atomic.Bool                      // the client's RECLAIM_COMPLETE was accepted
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
// status, which every SEQUENCE of the interval reads its flags from. A
// status that asks for a reclaim anew clears the client's accepted mark: a
// new grace instance is completed with a fresh RECLAIM_COMPLETE.
func (s *Sessions) Settled(sess *Session, st *vfs.ClientStatus) {
	if st.ReclaimNeeded {
		sess.lim.accepted.Store(false)
	}

	sess.lim.kept.Store(st)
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
