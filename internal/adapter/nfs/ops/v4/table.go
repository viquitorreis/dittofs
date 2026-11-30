package v4

import (
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/resources"
)

// The operation codes that bound what some minor version defines: NFSv4.0's
// first, ACCESS (RFC 7530 section 16), through the last of NFSv4.2's,
// REMOVEXATTR (RFC 8276 section 8.4), with NFSv4.1's (RFC 8881 section 18) and
// NFSv4.2's (RFC 7862 section 15) between; and OP_ILLEGAL, whose row answers
// every other code.
const (
	opFirst   = 3     // OP_ACCESS
	opLast    = 75    // OP_REMOVEXATTR
	opIllegal = 10044 // OP_ILLEGAL

	opExchangeID    = 42 // OP_EXCHANGE_ID
	opCreateSession = 43 // OP_CREATE_SESSION
	opSequence      = 53 // OP_SEQUENCE
)

// lastMinor is the highest minor version the table serves: NFSv4.2.
const lastMinor = 2

// maxOps is the compound cap: a COMPOUND of more operations is refused whole,
// before any of them runs (RFC 20 section 4.3, RFC 21 section 11.5).
//
// decision: the cap is 128 operations, above every compound a supported
// client was seen to send; a session granted fewer is refused at its
// SEQUENCE, not here. The ceiling: a client that sends more is refused whole,
// NFS4ERR_TOO_MANY_OPS, or NFS4ERR_RESOURCE over NFSv4.0. Raise it when a
// client is seen sending more.
const maxOps = 128

// Table is NFS version 4's one table, labelled nfs4, for every minor version:
// its NULL, procedure 0, and its COMPOUND row, procedure 1, whose members'
// table holds each operation as a row naming the minor versions it serves,
// ILLEGAL among them (RFC 20 section 4.8, RFC 5531 section 9). A procedure
// the table lacks is PROC_UNAVAIL.
func Table(h *Handlers) *core.OpTable {
	nullRow := core.Row[void, void](0, "NULL", core.NeedsNothing, null)
	nullRow.Versions = core.Range{First: 0, Last: lastMinor}
	illegal := core.Row[illegalArgs, illegalRes](opIllegal, "ILLEGAL", core.NeedsNothing, h.illegal)
	illegal.Versions = core.Range{First: 0, Last: lastMinor}
	exchangeID := core.Row[exchangeIDArgs, exchangeIDRes](
		opExchangeID,
		"EXCHANGE_ID",
		core.NeedsNothing,
		h.ExchangeID,
	)
	exchangeID.Versions = core.Range{First: 1, Last: lastMinor}
	createSession := core.Row[createSessionArgs, createSessionRes](
		opCreateSession,
		"CREATE_SESSION",
		core.NeedsNothing,
		h.CreateSession,
	)
	createSession.Versions = core.Range{First: 1, Last: lastMinor}
	sequence := core.Row[sequenceArgs, sequenceRes](
		opSequence,
		"SEQUENCE",
		core.NeedsNothing,
		h.Sequence,
	)
	sequence.Versions = core.Range{First: 1, Last: lastMinor}
	sequence.Cacheable = true
	sequence.Role = core.RoleContext
	members := core.NewOpTable(
		memberErrors(),
		false,
		wrapBound(illegal, false),
		wrapBound(exchangeID, false),
		wrapBound(createSession, false),
		sequence,
	)
	members.ReadOp, members.EncodeResult = readOp, encodeResult
	t := core.NewOpTable(compoundErrors(), false, nullRow, &core.Op{
		Code:       wire.ProcCompound,
		Name:       "COMPOUND",
		Versions:   core.Range{First: 0, Last: lastMinor},
		Needs:      core.NeedsNothing,
		Decode:     decodeCompound,
		Members:    members,
		MaxMembers: maxOps,
	})
	t.Protocol = "nfs4"
	return t
}

// wrapBound is row with its Bound held to the session's reply budget: once
// SEQUENCE has set the budget, the bound a member's hook answers, and its
// result head, is compared with what is left of it and debited, and a member
// that does not fit is refused alone, before it runs. SEQUENCE keeps one result
// head in reserve for the refused member's own, so the reply stays within what
// the session granted (RFC 8881 section 2.10.6.4; RFC 20 section 4.3), but for
// a member after a clamping READ and a reply head longer than AUTH_NONE's. Core
// asks a member's hook twice before any member runs and a third time just
// before it does; the budget is set by the first member, so only the third
// ask finds one, and the wrapper holds no count of asks.
//
// A row that clamps its own reply, a READ, is held to the budget by its own
// hook, which reads State.MaxReply; once that hook has run the wrapper clears
// the marker, so no member after it is refused for the bytes it left, a
// truncated reply's rest being the client's next call (RFC 20 section 4.3).
//
// decision: the debit is the bound the hook answers, the unit of the record
// cap, not the bytes the reply then writes, which are never more.
//
// ponytail: a member refused under sa_cachethis because it does not fit the
// cached size answers NFS4ERR_REP_TOO_BIG, where RFC 8881 section 2.10.6.4
// requires NFS4ERR_REP_TOO_BIG_TO_CACHE: Bound reports only ok or not. The
// refused member's result head is the reserve SEQUENCE kept, so the reply
// stays within the cached size and a resend is answered from the slot, unless
// a READ that clamped its reply came before it (a member after a clamp is not
// held to the budget). Make
// Bound return an error in RFC 20's core and map the cached refusal to
// errRepTooBigToCache. The wrap also costs a closure per decoded member, like
// refuseAfterUncached's.
func wrapBound(row *core.Op, clamps bool) *core.Op {
	decode := row.Decode

	row.Decode = func(b []byte, v core.Version) (core.Invocation, int, error) {
		inv, n, err := decode(b, v)
		if err != nil || inv.Bound == nil {
			return inv, n, err
		}

		bound := inv.Bound

		inv.Bound = func(r *core.Request, room int) (int, bool) {
			size, ok := bound(r, room)

			st, isState := r.State.(*protocol.State)
			if !ok || !isState || !st.Budgeted {
				return size, ok
			}

			if clamps {
				st.Budgeted = false

				return size, ok
			}

			need := wire.ResultHeadLen + size
			if need > st.MaxReply || st.Cached && need > st.MaxCached {
				return 0, false
			}

			st.MaxReply -= need
			if st.Cached {
				st.MaxCached -= need
			}

			return size, true
		}

		return inv, n, err
	}

	return row
}

// argop is nfs_argop4's head: a member's operation code.
type argop struct {
	Op uint32
}

// resultHead is nfs_resop4's head: a member's operation code and its status.
type resultHead struct {
	Op     uint32
	Status uint32
}

// defined reports whether some minor version defines op.
func defined(op uint32) bool { return opFirst <= op && op <= opLast || op == opIllegal }

// readOp reads a member's operation code, nfs_argop4's argop: a code some
// minor version defines as itself, any other as OP_ILLEGAL, whose row takes
// the rest of the COMPOUND.
//
// decision: readOp reads no minor version, so a code some minor version
// defines reaches its row, whose Versions refuses it under another, ErrVersion,
// which the members' table answers NFS4ERR_OP_ILLEGAL, as it answers ILLEGAL.
// A defined code no row holds yet is ErrNotSupported, NFS4ERR_NOTSUPP, under
// every minor version, until its row lands with its Versions. Overturned if a
// client is seen relying on NFS4ERR_OP_ILLEGAL for such a code.
func readOp(b []byte) (uint32, int, error) {
	var a argop
	n, err := a.DecodeWire(b, 0)
	if err != nil {
		return 0, 0, err
	}
	if !defined(a.Op) {
		a.Op = opIllegal
	}
	return a.Op, n, nil
}

// encodeResult writes a member's result head, nfs_resop4's resop and its
// status: OP_ILLEGAL for an NFS4ERR_OP_ILLEGAL status, so the client reads
// ILLEGAL's result whether the code was undefined or refused under its minor
// version, and for a code no minor version defines, the 0 core passes for a
// code it could not read among them, so a result never names an operation
// that does not exist.
//
// decision: core writes the row's own reply after this head, so a member a
// row's Versions refuses is answered OP_ILLEGAL followed by that row's fail
// arm, which is ILLEGAL4res only while every NFSv4 reply's zero value, its
// fail arm, encodes nothing beside a status that does not select an arm. Every
// nfs_resop4 holds it today. Overturned by a row whose zero reply writes
// bytes, which its own failure vectors show; such a row would need core to
// skip the reply under NFS4ERR_OP_ILLEGAL.
func encodeResult(out *resources.Buf, op uint32, s core.Status, v core.Version) error {
	if s == core.Status(wire.NFS4ErrOpIllegal) || !defined(op) {
		op = opIllegal
	}
	return (&resultHead{Op: op, Status: uint32(s)}).EncodeWire(v, out)
}
