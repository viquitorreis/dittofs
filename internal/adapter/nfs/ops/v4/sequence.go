package v4

import (
	"context"
	"errors"

	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// sequenceArgs is SEQUENCE4args.
type sequenceArgs struct {
	SessionID   [16]byte
	SequenceID  uint32
	SlotID      uint32
	HighestSlot uint32
	CacheThis   bool
}

// sequenceRes is SEQUENCE4res past its status.
type sequenceRes struct {
	Ok *sequenceResOk `xdr:"arm"`
}

// sequenceResOk is SEQUENCE4resok.
type sequenceResOk struct {
	SessionID     [16]byte
	SequenceID    uint32
	SlotID        uint32
	HighestSlot   uint32
	TargetHighest uint32
	StatusFlags   uint32
}

// The SEQ4_STATUS bits of the reply's status flags (RFC 8881 section 18.46.3):
// the three this node reports, read from the status its client's last lease
// renewal answered. The callback channel's faults, whose bits they neighbour
// in the table, are not reported by this node yet.
const (
	seqStatusAdminRevoked      uint32 = 0x20
	seqStatusRecallableRevoked uint32 = 0x40
	seqStatusReclaimNeeded     uint32 = 0x100
)

// Sequence answers SEQUENCE (RFC 8881 section 18.46; RFC 21 section 3.1): it
// judges the slot the call named, which the connection's flow already marked in
// flight for this request, and raises the request to the session level. A
// refusal is its status alone and leaves the slot as it was: the refusals that
// come before the slot's verdict hold no mark, and the one after the mark was
// taken, a connection not bound to the session, frees it, so the cache stores
// nothing in the slot (RFC 8881 section 2.10.6.1.2). An admitted SEQUENCE also
// renews the client's lease, claiming a renewal at most once per renewal
// interval first, serves the status the claim kept as its reply's flags, and
// shows the status's grace instances to the session. The reply of a request
// that ran is stored, with the slot's sequence ID, by the cache once the whole
// reply is encoded. The retry of a request whose reply was not kept is the one
// exception: SEQUENCE is answered as it was and the members after it refuse.
//
// ponytail: both highest slot IDs the reply carries are the highest slot the
// session was granted, whatever sa_highest_slotid says: that field is the
// client's own highest slot in use, not a retirement, and a client retires a
// slot only after the server lowers sr_target_highest_slotid, which it never
// does. Revisit when slots shrink.
//
// decision: a renewal that answers the client stale ends its sessions and
// the renewing SEQUENCE is answered BADSESSION, not STALE_CLIENTID: the
// renewal told the registry the client is gone, its sessions are ended, so
// none holds the session the member names, which is what BADSESSION answers
// (RFC 8881 section 18.46.3). No courtesy window, the expired client is
// served none (RFC 21 section 3.1). Overturned if a client is seen to
// depend on an expired session being told so.
func (h *Handlers) Sequence(
	ctx context.Context,
	r *core.Request,
	a sequenceArgs,
) (sequenceRes, error) {
	st := r.State.(*protocol.State)

	if !st.SeqFirst || r.Level&^core.NeedsFH >= core.NeedsSession {
		return sequenceRes{}, errSequencePos
	}

	sess, ok := h.Sessions.Get(protocol.SessionID(a.SessionID))
	if !ok {
		return sequenceRes{}, errBadSession
	}

	if st.Bound != nil && !st.Bound.Has(sess.ID) {
		// decision: a connection not bound to the session is bound by its
		// SEQUENCE unless the client's record is SP4_MACH_CRED, which has it
		// bind with BIND_CONN_TO_SESSION first (RFC 8881 section 2.10.3.1 and
		// section 18.46.3). Overturned when the record's must-enforce list
		// names BIND_CONN_TO_SESSION and the rule reads it.
		if sess.Protect || !h.Sessions.Bind(sess, st.Bound) {
			// The flow marked the slot busy for this request when it was the
			// slot's next: free it, so the reply the cache then stores commits
			// nothing and the client's resend, once it binds, runs.
			sess.Release(a.SlotID, st.SeqOwner)

			return sequenceRes{}, errConnNotBound
		}
	}

	switch sess.Check(a.SlotID, a.SequenceID, st.SeqKey, st.SeqOwner) {
	case protocol.SlotNew:
		// A request the flow did not mark, because the slot was busy when it
		// came in, is not admitted for the slot even if the slot is free now:
		// it would commit nothing and leave the client's next sequence ID out
		// of order.
		if !sess.HoldsMark(a.SlotID, st.SeqOwner) {
			return sequenceRes{}, &vfs.Delay{Cause: vfs.DelayConflict}
		}
	case protocol.SlotBadSlot:
		return sequenceRes{}, errBadSlot
	case protocol.SlotMisordered:
		return sequenceRes{}, errMisordered
	case protocol.SlotFalseRetry:
		return sequenceRes{}, errFalseRetry
	case protocol.SlotUncached:
		// decision: the retry of a request whose reply was not kept is answered
		// SEQUENCE's own results, status NFS4_OK, and the member after it is
		// the one that answers NFS4ERR_RETRY_UNCACHED_REP, which protocol.New
		// has every other row do before it resolves anything (RFC 8881 section
		// 2.10.6.1.3). SEQUENCE must not return that status as the first
		// operation, and the slot's reply is left as it was: the request took no
		// mark, so the cache stores nothing for it. Overturned if a client is
		// seen needing the status on SEQUENCE.
		st.Uncached = true
	default:
		// A busy slot, or a retry whose reply the cache answers before the
		// member runs: seen here, the request was not admitted for its slot.
		return sequenceRes{}, &vfs.Delay{Cause: vfs.DelayConflict}
	}

	r.Level = r.Level&core.NeedsFH | core.NeedsSession

	// The lease: the limiter claims the renewal at most once per interval,
	// and the reply's flags read the status the claim kept, which may trail a
	// revoke by as much as that interval (RFC 14 section 4.1).
	//
	// decision: a revoke or a loss reaches the flags at most one renewal
	// interval late, because only a claim past the interval reads a fresh
	// status; a client is served the flags the last claim kept meanwhile.
	// Overturned by a client shown to break state its lease's owner revoked
	// within the interval.
	var flags uint32

	if owed, kept := h.Sessions.Claim(sess); owed {
		status, err := h.VFS.Renew(ctx, r.Call, sess.Client)
		if err != nil {
			h.Sessions.Unclaim(sess)

			var gone *vfs.StateError
			if errors.As(err, &gone) && gone.Kind == vfs.StateStaleClient {
				h.Sessions.EndClient(sess.Client)

				return sequenceRes{}, errBadSession
			}

			// The flow marked the slot busy for this request when it was the
			// slot's next: free it, so the reply cache stores nothing for the
			// error, which would otherwise answer the client's retry with the
			// delay that failed instead of running it afresh (RFC 8881 section
			// 2.10.6.1.2).
			sess.Release(a.SlotID, st.SeqOwner)

			return sequenceRes{}, err
		}

		settled := h.Sessions.Settled(sess, &status)

		flags = statusFlags(settled)
		sess.Shown(settled)
	} else if kept != nil {
		flags = statusFlags(kept)
		sess.Shown(kept)
	}

	highest := sess.Fore.Slots - 1

	return sequenceRes{Ok: &sequenceResOk{
		SessionID:     a.SessionID,
		SequenceID:    a.SequenceID,
		SlotID:        a.SlotID,
		HighestSlot:   highest,
		TargetHighest: highest,
		StatusFlags:   flags,
	}}, nil
}

// statusFlags is the reply's SEQ4_STATUS word of the status the client's last
// renewal answered (RFC 8881 section 18.46.3).
func statusFlags(st *vfs.ClientStatus) uint32 {
	var f uint32

	if st.AdminRevoked {
		f |= seqStatusAdminRevoked
	}

	if st.RecallableRevoked {
		f |= seqStatusRecallableRevoked
	}

	if st.ReclaimNeeded {
		f |= seqStatusReclaimNeeded
	}

	return f
}
