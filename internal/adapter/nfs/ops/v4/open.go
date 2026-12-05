package v4

import (
	"context"
	"errors"

	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// The share_access and share_deny bits, and from NFSv4.1 share_access's want
// part: a value in OPEN4_SHARE_ACCESS_WANT_DELEG_MASK, at most
// OPEN4_SHARE_ACCESS_WANT_CANCEL, and two flags (RFC 8881 section 18.16.1,
// RFC 7530 section 9.9).
const (
	shareRead     = 0x1     // OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_READ
	shareWrite    = 0x2     // OPEN4_SHARE_ACCESS_WRITE, OPEN4_SHARE_DENY_WRITE
	shareBoth     = 0x3     // OPEN4_SHARE_ACCESS_BOTH, OPEN4_SHARE_DENY_BOTH
	wantDelegMask = 0xff00  // OPEN4_SHARE_ACCESS_WANT_DELEG_MASK
	wantCancel    = 0x0500  // OPEN4_SHARE_ACCESS_WANT_CANCEL, the highest want value
	wantSignal    = 0x10000 // OPEN4_SHARE_ACCESS_WANT_SIGNAL_DELEG_WHEN_RESRC_AVAIL
	wantPush      = 0x20000 // OPEN4_SHARE_ACCESS_WANT_PUSH_DELEG_WHEN_UNCONTENDED
	wantBits      = wantDelegMask | wantSignal | wantPush
)

// The rights an OPEN asks for READ and for WRITE (RFC 21 section 11.4).
const (
	readRights  = vfs.ReadData | vfs.ReadAttributes
	writeRights = vfs.WriteData | vfs.WriteAttributes
)

// openNoCreate is opentype4's OPEN4_NOCREATE.
const openNoCreate = 0

// The createmode4 values (RFC 8881 section 18.16.1), EXCLUSIVE4_1 from
// NFSv4.1.
const (
	createUnchecked  = 0 // UNCHECKED4
	createGuarded    = 1 // GUARDED4
	createExclusive  = 2 // EXCLUSIVE4
	createExclusive1 = 3 // EXCLUSIVE4_1
)

// The result flags OPEN answers (RFC 8881 section 18.16.2).
const (
	resultConfirm   = 0x2 // OPEN4_RESULT_CONFIRM
	resultLockPOSIX = 0x4 // OPEN4_RESULT_LOCKTYPE_POSIX
)

// The claim types (RFC 8881 section 18.16.1), the last three from NFSv4.1.
const (
	claimNull         = 0 // CLAIM_NULL
	claimPrevious     = 1 // CLAIM_PREVIOUS
	claimDelegateCur  = 2 // CLAIM_DELEGATE_CUR
	claimDelegatePrev = 3 // CLAIM_DELEGATE_PREV
	claimFH           = 4 // CLAIM_FH
	claimDelegCurFH   = 5 // CLAIM_DELEG_CUR_FH
	claimDelegPrevFH  = 6 // CLAIM_DELEG_PREV_FH
)

// errShareMode is a share_access or share_deny OPEN refuses before any call:
// NFS4ERR_INVAL (RFC 21 section 11.4).
var errShareMode = errors.New("nfs4: a share_access or share_deny outside the protocol's set")

// errCreateHow is an OPEN4_CREATE OPEN refuses before any call, NFS4ERR_INVAL
// (RFC 8881 section 18.16.3): one whose claim names no file, where a create
// takes CLAIM_NULL, CLAIM_DELEGATE_CUR or CLAIM_DELEGATE_PREV alone;
// EXCLUSIVE4_1 under NFSv4.0, whose createhow4 has no such arm (RFC 7530
// section 16.16.2); and an EXCLUSIVE4_1 setting an attribute outside
// suppattr_exclcreat.
var errCreateHow = errors.New("nfs4: an OPEN4_CREATE outside the protocol's set")

// openArgs is OPEN4args (RFC 8881 section 18.16.1): the open owner's seqid,
// which NFSv4.1 ignores, the share reservation, the owner, whether and how
// to create, and the claim naming the file.
type openArgs struct {
	Seqid       uint32
	ShareAccess uint32
	ShareDeny   uint32
	Owner       stateOwner
	How         openFlag
	Claim       openClaim
}

// stateOwner is state_owner4, the open_owner4 and lock_owner4 (RFC 8881
// section 3.3.10): the client ID, which NFSv4.1 ignores, and the owner the
// client names, at most RFC 14's longest owner name, wire.MaxClientName.
type stateOwner struct {
	ClientID uint64
	Owner    []byte `xdr:"max=1024"`
}

// openFlag is openflag4: OPEN4_CREATE carries how to create, OPEN4_NOCREATE
// nothing; an opentype4 past them selects no arm and fails decoding,
// NFS4ERR_BADXDR, never a default.
type openFlag struct {
	Type   uint32    `xdr:"union"`
	_      struct{}  `xdr:"case=0"` // OPEN4_NOCREATE
	Create createHow `xdr:"case=1"` // OPEN4_CREATE
}

// createHow is createhow4: the attributes of an UNCHECKED4 or GUARDED4
// create, the verifier of an EXCLUSIVE4 one, and both for EXCLUSIVE4_1,
// NFSv4.1's, decoded at every minor version so that NFSv4.0's can be
// refused as an invalid argument rather than as bad XDR.
type createHow struct {
	Mode      uint32       `xdr:"union"`
	Unchecked fattr        `xdr:"case=0"` // UNCHECKED4
	Guarded   fattr        `xdr:"case=1"` // GUARDED4
	Verf      [8]byte      `xdr:"case=2"` // EXCLUSIVE4
	Both      creatVerfAtt `xdr:"case=3"` // EXCLUSIVE4_1
}

// creatVerfAtt is creatverfattr: EXCLUSIVE4_1's verifier and attributes.
type creatVerfAtt struct {
	Verf  [8]byte
	Attrs fattr
}

// createattrs is the createattrs f carries: an OPEN4_CREATE's UNCHECKED4,
// GUARDED4 or EXCLUSIVE4_1 attributes, and nil for EXCLUSIVE4, which carries
// none, and for OPEN4_NOCREATE.
func (f *openFlag) createattrs() *fattr {
	if f.Type == openNoCreate {
		return nil
	}
	switch c := &f.Create; c.Mode {
	case createUnchecked:
		return &c.Unchecked
	case createGuarded:
		return &c.Guarded
	case createExclusive1:
		return &c.Both.Attrs
	}
	return nil
}

// openClaim is open_claim4 (RFC 8881 section 18.16.1): an arm per claim, the
// last three on the wire from minor version 1, and no default, so a claim
// past CLAIM_DELEG_PREV_FH, or one of those three under NFSv4.0, fails
// decoding.
type openClaim struct {
	Claim        uint32         `xdr:"union"`
	File         component      `xdr:"case=0"`         // CLAIM_NULL
	DelegateType delegationType `xdr:"case=1"`         // CLAIM_PREVIOUS
	DelegateCur  delegateCur    `xdr:"case=2"`         // CLAIM_DELEGATE_CUR
	DelegatePrev component      `xdr:"case=3"`         // CLAIM_DELEGATE_PREV
	_            struct{}       `xdr:"case=4,since=1"` // CLAIM_FH
	DelegCurFH   stateid4       `xdr:"case=5,since=1"` // CLAIM_DELEG_CUR_FH
	_            struct{}       `xdr:"case=6,since=1"` // CLAIM_DELEG_PREV_FH
}

// delegationType is open_delegation_type4, an enum: a value past
// OPEN_DELEGATE_NONE_EXT, or that one under NFSv4.0, fails decoding.
type delegationType struct {
	Type uint32   `xdr:"union"`
	_    struct{} `xdr:"case=0"`         // OPEN_DELEGATE_NONE
	_    struct{} `xdr:"case=1"`         // OPEN_DELEGATE_READ
	_    struct{} `xdr:"case=2"`         // OPEN_DELEGATE_WRITE
	_    struct{} `xdr:"case=3,since=1"` // OPEN_DELEGATE_NONE_EXT
}

// delegateCur is open_claim_delegate_cur4.
type delegateCur struct {
	Stateid stateid4
	File    component
}

// openRes is OPEN4res past its status: OPEN4resok on a success, its fail arm
// void.
type openRes struct {
	Ok *openResOk `xdr:"arm"`
}

// openResOk is OPEN4resok: the open's stateid, the directory's change_info4,
// the result flags, the attributes a create set, and the delegation.
type openResOk struct {
	Stateid    stateid4
	Cinfo      changeInfo
	Rflags     uint32
	Attrset    [3]uint32 `xdr:"bitmap,max=8"`
	Delegation openDelegation
}

// shareMode translates share_access and share_deny at minor version v into
// the access asked and the deny held: READ is read data and WRITE write data,
// each with the attribute right RFC 7 section 7.7 implies, read or write
// attributes, so a time set through the open is the open's grant's (RFC 21
// section 11.4); a deny holds the data rights alone, the only ones a share
// reservation judges, and never delete, which NFSv4 cannot spell. The want
// part is checked here and read by want and delegation. It is
// errShareMode, never a truncation to the bits that fit, for an access
// of neither READ nor WRITE, a bit the protocol does not define at v, a want
// bit under NFSv4.0 among them, a want value past
// OPEN4_SHARE_ACCESS_WANT_CANCEL, which is a value and not a set of bits, and
// a deny past OPEN4_SHARE_DENY_BOTH (RFC 8881 section 18.16.3).
func shareMode(v core.Version, access, deny uint32) (vfs.Access, vfs.Access, error) {
	known := uint32(shareBoth)
	if v >= from41.First {
		known |= wantBits
	}
	if access&shareBoth == 0 || access&^known != 0 || access&wantDelegMask > wantCancel || deny&^shareBoth != 0 {
		return 0, 0, errShareMode
	}
	return rights(access, readRights, writeRights), rights(deny, vfs.ReadData, vfs.WriteData), nil
}

// rights is read where bits holds the READ bit, with write where it holds the
// WRITE bit.
func rights(bits uint32, read, write vfs.Access) vfs.Access {
	var a vfs.Access
	if bits&shareRead != 0 {
		a |= read
	}
	if bits&shareWrite != 0 {
		a |= write
	}
	return a
}

// openRole is OPEN's role while draining: an OPEN claiming a delegated open,
// CLAIM_DELEGATE_CUR or CLAIM_DELEG_CUR_FH, flushes, since a delegation's
// recall waits on it; every other is none (RFC 21 section 11.5).
func openRole(_ *core.Request, a *openArgs) core.Role {
	if a.Claim.Claim == claimDelegateCur || a.Claim.Claim == claimDelegCurFH {
		return core.RoleFlush
	}
	return core.RoleNone
}

// openResolve is OPEN's Resolve: over NFSv4.0, which has no session, the
// call's client is the open owner's client ID (RFC 20 section 4.7); from
// NFSv4.1 it is the session's, and the owner's client ID is ignored (RFC 8881
// section 18.16.3).
func openResolve(r *core.Request, a *openArgs) error {
	if r.Version < from41.First {
		r.Call.Client = vfs.ClientID(a.Owner.ClientID)
	}
	return nil
}

// open answers OPEN with one Open of the file its claim names, for its open
// owner, creating it as its createhow4 asks, its createattrs translated by
// createAttrs, then makes the file and the open's stateid current. Over
// NFSv4.0 it first refuses, as a stale client ID, a client NFSv4.0 did not
// confirm (confirmed40), and passes every other refusal it makes before the
// Open, a failed read of the client's record among them, to Refuse, so the
// owner's sequence advances as the service's own refusal would advance it
// (RFC 21 sections 4.2 and 5.2, RFC 7530 section 9.1.7): of the statuses RFC
// 7530 section 9.1.7 exempts, NFS4ERR_STALE_CLIENTID is the one those
// refusals can answer. A refusal leaves the current filehandle as it was. An
// OPEN that created the file answers the directory's change_info4 and the
// createattrs set (RFC 8881 section 18.16.3).
func (h *Handlers) open(ctx context.Context, r *core.Request, a openArgs) (openRes, error) {
	cur := r.State.(*protocol.State).Cur.FH
	owner := vfs.LockOwner{Client: r.Call.Client, Name: a.Owner.Owner}
	v40 := r.Version < from41.First
	var seqs vfs.Seqs
	if v40 {
		seqs.Owner = &a.Seqid
		if err := h.confirmed40(ctx, r.Call, r.Call.Client); err != nil {
			if errors.Is(err, &vfs.StateError{Kind: vfs.StateStaleClient}) {
				return openRes{}, err
			}
			return openRes{}, h.refuse40(ctx, r.Call, cur, owner, seqs, err)
		}
	}
	req, err := openRequest(r.Version, cur, a)
	set := a.How.createattrs() // the createattrs the reply answers as set
	if err == nil && set != nil {
		// decision: a size in createattrs is neither translated nor
		// answered as set by the create. A create makes an empty file, the
		// service sets a size at create only for NFSv3's unchecked create
		// (CreateArgs.Unchecked), which OPEN never asks, and attrset names
		// only the attributes set (RFC 8881 section 18.16.3), so leaving it
		// out answers a client truthfully where refusing it would fail a
		// create that can succeed. openRequest has read a size of zero as
		// UNCHECKED4's truncation of a file that exists, answered as set
		// below. Overturned if a client is seen relying on a nonzero size
		// set at create.
		size := maskOf(attrSize)
		for i := range set.Mask {
			set.Mask[i] &^= size[i]
		}
		err = h.createAttrs(ctx, r.Call, set, &req.Create)
	}
	if err != nil {
		if v40 {
			err = h.refuse40(ctx, r.Call, cur, owner, seqs, err)
		}
		return openRes{}, err
	}
	req.Owner, req.Seqs = owner, seqs
	res, err := h.VFS.Open(ctx, r.Call, req)
	if err != nil {
		return openRes{}, err
	}
	s, err := setStateid(r, res.Ref.Handle, res.Ref.State)
	if err != nil {
		return openRes{}, err
	}
	ok := &openResOk{Stateid: s, Rflags: resultLockPOSIX}
	if res.Confirm {
		ok.Rflags |= resultConfirm
	}
	// decision: change_info4 is zero, atomic false, where the OPEN created
	// nothing, the service answering no Dir: an OPEN of a file that exists
	// changes no directory, and RFC 8881 section 18.16.3 describes cinfo as
	// the change a create made. A client that reads it is told not to trust
	// it. Overturned if a client is seen invalidating a directory's cache on
	// an OPEN of an existing file.
	switch {
	case res.Dir != nil:
		ok.Cinfo = changeOf(*res.Dir)
		if set != nil {
			ok.Attrset = set.Mask
		}
	case req.Disposition == vfs.OverwriteOrCreate:
		// UNCHECKED4's truncation of the file that exists set its size alone.
		ok.Attrset = maskOf(attrSize)
	}

	if ok.Delegation, err = delegation(res.Grant, a.ShareAccess&wantDelegMask); err != nil {
		return openRes{}, err
	}
	return openRes{Ok: ok}, nil
}

// openRequest is the Open a's claim and share reservation ask at minor
// version v on the current filehandle cur, its owner left to the caller: by
// name in cur, a directory, for the claims carrying a name, which
// checkComponent judges, and by cur itself, the file, with Dir and so Via
// zero, for the others (RFC 21 section 11.4); Reclaim for the claims that
// reclaim; RegularOnly always, as OPEN opens a regular file alone, the
// service refusing any other type with the TypeError the rows map (RFC 8881
// section 18.16.4, RFC 7530 section 16.16.6); and for OPEN4_CREATE the
// disposition and CreateArgs createRequest gives, the createattrs left to the
// caller, and the caching grant want gives for its want part. It is
// errShareMode for a share reservation shareMode refuses,
// errCreateHow for a create createRequest refuses or whose claim names no
// file.
//
// decision: CLAIM_DELEGATE_PREV and CLAIM_DELEG_PREV_FH, which reclaim a
// delegation the client held before it restarted, are reclaims of the open
// as CLAIM_PREVIOUS is: grants are not durable (RFC 14 section 8), so the
// restarted client holds nothing more to reclaim, and the service answers
// them as any reclaim, NFS4ERR_NO_GRACE from a client that owes none.
// Overturned if a supported client sends one and loops on the answer.
//
// ponytail: CLAIM_DELEGATE_CUR and CLAIM_DELEG_CUR_FH open the file as
// CLAIM_NULL and CLAIM_FH do, their delegation stateid unread: no delegation
// is granted yet, so no client holds one to claim through. Read it when
// delegations are offered, the open then made under the delegation it
// names.
func openRequest(v core.Version, cur vfs.Handle, a openArgs) (vfs.OpenRequest, error) {
	access, deny, err := shareMode(v, a.ShareAccess, a.ShareDeny)
	if err != nil {
		return vfs.OpenRequest{}, err
	}

	req := vfs.OpenRequest{
		Disposition: vfs.OpenExisting, Access: access, Deny: deny, RegularOnly: true,
		Want: want(v, a.ShareAccess),
	}
	creates := a.How.Type != openNoCreate
	if creates {
		if req.Disposition, req.Create, err = createRequest(v, &a.How.Create); err != nil {
			return vfs.OpenRequest{}, err
		}
	}
	var name []byte
	switch c := a.Claim; c.Claim {
	case claimNull:
		name = c.File.Name
	case claimDelegateCur:
		name = c.DelegateCur.File.Name
	case claimDelegatePrev:
		name, req.Reclaim = c.DelegatePrev.Name, true
	case claimPrevious, claimDelegPrevFH:
		req.H, req.Reclaim = cur, true
	case claimFH, claimDelegCurFH:
		req.H = cur
	}
	switch {
	case req.H != nil && creates:
		return vfs.OpenRequest{}, errCreateHow
	case req.H == nil:
		if err := checkComponent(name); err != nil {
			return vfs.OpenRequest{}, err
		}
		req.Dir, req.Name = cur, name
	}
	return req, nil
}

// refuse40 answers err, a refusal an NFSv4.0 request of owner o, numbered q,
// makes on the current filehandle cur before any call that judges the
// owner's sequence, once Refuse has advanced that sequence for it, or
// Refuse's own refusal in its place: NFS4ERR_BAD_SEQID for a seqid out of
// sequence (RFC 21 section 4.2).
func (h *Handlers) refuse40(ctx context.Context, c vfs.Call, cur vfs.Handle, o vfs.LockOwner, q vfs.Seqs, err error) error {
	if rerr := h.VFS.Refuse(ctx, c, vfs.Anonymous(cur), o, q, vfs.RefusedInvalid); rerr != nil {
		return rerr
	}
	return err
}

// createRequest is the disposition and the CreateArgs of a regular file that
// how asks at minor version v, the attributes left to createAttrs: UNCHECKED4
// opens the file or creates it, and truncates a file that exists where
// createattrs sets size to zero; GUARDED4 creates it, ErrExist where it
// exists; EXCLUSIVE4 and EXCLUSIVE4_1 create it with their verifier, by which
// the service answers a retry (RFC 8881 section 18.16.3, RFC 21 section
// 11.3). It is errCreateHow for EXCLUSIVE4_1 under NFSv4.0, and for an
// EXCLUSIVE4_1 setting an attribute outside suppattr_exclcreat, one not
// served among them. The decode takes no other mode.
func createRequest(v core.Version, how *createHow) (vfs.Disposition, vfs.CreateArgs, error) {
	ca := vfs.CreateArgs{Kind: vfs.CreateRegular}
	switch how.Mode {
	case createUnchecked:
		if how.Unchecked.has(attrSize) && how.Unchecked.Size == 0 {
			return vfs.OverwriteOrCreate, ca, nil
		}
		return vfs.OpenOrCreate, ca, nil
	case createGuarded:
		return vfs.CreateNew, ca, nil
	case createExclusive:
		ca.Verifier = &how.Verf
	case createExclusive1:
		if v < from41.First || how.Both.Attrs.unserved || outside(how.Both.Attrs.Mask, exclCreat(v)) {
			return 0, vfs.CreateArgs{}, errCreateHow
		}
		ca.Verifier = &how.Both.Verf
	}
	return vfs.CreateNew, ca, nil
}

// confirmed40 refuses client cl, named by an NFSv4.0 request, as a stale
// client ID unless NFSv4.0 confirmed it: a client of another protocol, or
// one EXCHANGE_ID confirmed for NFSv4.1 or later, whose state no NFSv4.0
// request reaches. It reads the record, which changes nothing, before any
// other call (RFC 21 section 5.2 rule 5).
func (h *Handlers) confirmed40(ctx context.Context, c vfs.Call, cl vfs.ClientID) error {
	stored, err := h.VFS.Record(ctx, c, cl)
	if err != nil {
		return err
	}
	if stored.Protocol != vfs.ProtocolNFSv4 {
		return &vfs.StateError{Kind: vfs.StateStaleClient}
	}
	rec, err := protocol.ReadRecord(stored.ID, stored.Adapter)
	if err != nil {
		return err
	}
	if rec.NFS4.Minor != uint32(minor40.First) {
		return &vfs.StateError{Kind: vfs.StateStaleClient}
	}
	return nil
}
