package protocol

import (
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// State is one COMPOUND's state, which its members read and set in turn: the
// router builds it empty with the COMPOUND's request, as Request.State, and
// core carries it from member to member without reading it (RFC 20 section
// 4.7). No other call carries one.
//
// decision: the state holds the current filehandle and stateid, SAVEFH's
// copy of them, and the session's reply budget a SEQUENCE copies in (RFC 21
// sections 2.3 and 5.2). It holds no minor version, which is the request's
// Version, chosen per COMPOUND (RFC 21 section 2.1), and no session: the
// router builds the call's session reference, and a member that needs the
// session itself reaches it through the adapter's registry by that
// reference, one lookup per such member. Overturned if that lookup shows in a
// profile, which would put the session here.
type State struct {
	Cur, Saved Current // the current filehandle and stateid, and SAVEFH's copy
	MaxReply   int     // the budget left after SEQUENCE, debited by each member; counts only while Budgeted, where 0 is a real budget
	MaxCached  int     // the same of ca_maxresponsesize_cached, where Cached is set

	// Budgeted is set by SEQUENCE once it has set MaxReply, so a budget of
	// exactly 0, which the floor grant leaves, is told from no SEQUENCE ran.
	// Cached is sa_cachethis: MaxCached is then a budget too. A row that clamps
	// its own reply clears Budgeted once its hook has run, so no later member is
	// refused for the bytes it left (RFC 20 section 4.3).
	Budgeted, Cached bool

	// SeqOps is the compound's operation count and ReplyHead the bytes its reply
	// carries before the first result, the accepted header and the compound's
	// status head, which SEQUENCE reads from Route's call. The accepted header is
	// the AUTH_NONE verifier's 24 bytes: a GSS verifier makes it longer and the
	// reply head is then underestimated.
	SeqOps    uint32
	ReplyHead int

	// Bound is the connection's list of bound sessions, shared by every
	// COMPOUND on it; nil where the state was built without a connection.
	Bound *Bound

	// What Route read of a call of minor version 1 or more whose first
	// operation is SEQUENCE, for that operation's member to judge: whether the
	// compound opens with it, the caller's key and the buffer holding the slot's
	// mark, the two the reply cache keeps the slot by (RFC 21 section 3.1).
	SeqFirst bool
	SeqKey   uint64
	SeqOwner *resources.Buf

	// Uncached is set by SEQUENCE when the compound is the retry of a request
	// whose reply the slot did not keep: every member after it is answered
	// NFS4ERR_RETRY_UNCACHED_REP, or refused as its row would, and runs nothing
	// (RFC 8881 section 2.10.6.1.3).
	Uncached bool
}

// Current is a current filehandle and the current stateid beside it (RFC 8881
// section 16.2.3.1.2). The filehandle may alias the request's record, which
// core retains for the request's life.
type Current struct {
	FH         vfs.Handle // nil: none
	Stateid    Stateid
	HasStateid bool // false: the all-zeros special stateid, Stateid zero
}

// Stateid is a stateid4 in its wire form, its sequence ID and its other
// field; an operation's own stateid4 converts to it.
type Stateid struct {
	Seqid uint32
	Other [12]byte
}

// SetFH makes fh r's current filehandle, as every member that puts a new
// filehandle does: the current stateid becomes the all-zeros special stateid,
// as an operation that changes the filehandle and returns no stateid sets it
// (RFC 8881 section 16.2.3.1.2), which a zero Stateid with HasStateid false
// stands for; NeedsFH is raised in r.Level, whose other bits stay, so a row
// needing a current filehandle runs after it. RESTOREFH does not use it: it
// copies Saved into Cur, stateid included, and raises NeedsFH itself. r is a
// COMPOUND's request, whose State the router set.
func SetFH(r *core.Request, fh vfs.Handle) {
	r.State.(*State).Cur = Current{FH: fh}
	r.Level |= core.NeedsFH
}
