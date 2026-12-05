package v4

import (
	"context"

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

	opAccess            = 3  // OP_ACCESS
	opClose             = 4  // OP_CLOSE
	opCommit            = 5  // OP_COMMIT
	opCreate            = 6  // OP_CREATE
	opDelegPurge        = 7  // OP_DELEGPURGE
	opDelegReturn       = 8  // OP_DELEGRETURN
	opGetAttr           = 9  // OP_GETATTR
	opGetFH             = 10 // OP_GETFH
	opLink              = 11 // OP_LINK
	opLock              = 12 // OP_LOCK
	opLockT             = 13 // OP_LOCKT
	opLockU             = 14 // OP_LOCKU
	opLookup            = 15 // OP_LOOKUP
	opLookupp           = 16 // OP_LOOKUPP
	opNVerify           = 17 // OP_NVERIFY
	opOpen              = 18 // OP_OPEN
	opOpenAttr          = 19 // OP_OPENATTR
	opOpenConfirm       = 20 // OP_OPEN_CONFIRM
	opOpenDowngrade     = 21 // OP_OPEN_DOWNGRADE
	opPutFH             = 22 // OP_PUTFH
	opPutPubFH          = 23 // OP_PUTPUBFH
	opPutRootFH         = 24 // OP_PUTROOTFH
	opRead              = 25 // OP_READ
	opReadDir           = 26 // OP_READDIR
	opReadLink          = 27 // OP_READLINK
	opRemove            = 28 // OP_REMOVE
	opRename            = 29 // OP_RENAME
	opRenew             = 30 // OP_RENEW
	opRestoreFH         = 31 // OP_RESTOREFH
	opSaveFH            = 32 // OP_SAVEFH
	opSecInfo           = 33 // OP_SECINFO
	opSetAttr           = 34 // OP_SETATTR
	opSetClientID       = 35 // OP_SETCLIENTID
	opSetClientIDConf   = 36 // OP_SETCLIENTID_CONFIRM
	opVerify            = 37 // OP_VERIFY
	opWrite             = 38 // OP_WRITE
	opReleaseLockOwner  = 39 // OP_RELEASE_LOCKOWNER
	opBackchannelCtl    = 40 // OP_BACKCHANNEL_CTL
	opBindConnToSession = 41 // OP_BIND_CONN_TO_SESSION
	opExchangeID        = 42 // OP_EXCHANGE_ID
	opCreateSession     = 43 // OP_CREATE_SESSION
	opDestroySession    = 44 // OP_DESTROY_SESSION
	opFreeStateid       = 45 // OP_FREE_STATEID
	opGetDeviceInfo     = 47 // OP_GETDEVICEINFO
	opGetDeviceList     = 48 // OP_GETDEVICELIST
	opLayoutCommit      = 49 // OP_LAYOUTCOMMIT
	opLayoutGet         = 50 // OP_LAYOUTGET
	opLayoutReturn      = 51 // OP_LAYOUTRETURN
	opSecInfoNoName     = 52 // OP_SECINFO_NO_NAME
	opSequence          = 53 // OP_SEQUENCE
	opSetSSV            = 54 // OP_SET_SSV
	opTestStateid       = 55 // OP_TEST_STATEID
	opDestroyClientID   = 57 // OP_DESTROY_CLIENTID
	opReclaimComplete   = 58 // OP_RECLAIM_COMPLETE
	opAllocate          = 59 // OP_ALLOCATE
	opCopy              = 60 // OP_COPY
	opCopyNotify        = 61 // OP_COPY_NOTIFY
	opDeallocate        = 62 // OP_DEALLOCATE
	opIOAdvise          = 63 // OP_IO_ADVISE
	opLayoutError       = 64 // OP_LAYOUTERROR
	opLayoutStats       = 65 // OP_LAYOUTSTATS
	opOffloadCancel     = 66 // OP_OFFLOAD_CANCEL
	opOffloadStatus     = 67 // OP_OFFLOAD_STATUS
	opReadPlus          = 68 // OP_READ_PLUS
	opSeek              = 69 // OP_SEEK
	opWriteSame         = 70 // OP_WRITE_SAME
	opClone             = 71 // OP_CLONE
	opGetXattr          = 72 // OP_GETXATTR
	opSetXattr          = 73 // OP_SETXATTR
	opListXattrs        = 74 // OP_LISTXATTRS
	opRemoveXattr       = 75 // OP_REMOVEXATTR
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
	nullRow := from(0, core.Row[void, void](0, "NULL", core.NeedsNothing, null))
	putFHRow := from(0, core.Row[putfhArgs, void](opPutFH, "PUTFH", core.NeedsNothing, putFH,
		core.Hooks[putfhArgs]{Handle: putFHHandle}))
	putFHRow.Role = core.RoleContext
	getattrRow := from(0, core.Row[getattrArgs, getattrRes](opGetAttr, "GETATTR", core.NeedsFH, h.getattr,
		core.Hooks[getattrArgs]{Bound: getattrBound}))
	getattrRow.Role = core.RoleContext
	sequenceRow := from(1, core.Row[sequenceArgs, sequenceRes](opSequence, "SEQUENCE", core.NeedsNothing, h.Sequence))
	sequenceRow.Cacheable = true
	sequenceRow.Role = core.RoleContext
	setAttrRow := from(0, core.Row[setattrArgs, setattrRes](opSetAttr, "SETATTR", core.NeedsFH, h.setattr,
		core.Hooks[setattrArgs]{Resolve: byHolder[setattrArgs]}))
	setAttrRow.Cacheable = true
	verifyRow := from(0, core.Row[verifyArgs, void](opVerify, "VERIFY", core.NeedsFH, h.verify))
	verifyRow.Role = core.RoleContext
	nverifyRow := from(0, core.Row[verifyArgs, void](opNVerify, "NVERIFY", core.NeedsFH, h.nverify))
	nverifyRow.Role = core.RoleContext
	writeRow := from(0, core.Row[writeArgs, writeRes](opWrite, "WRITE", core.NeedsFH, h.write,
		core.Hooks[writeArgs]{Resolve: byHolder[writeArgs], Role: writeRole}))
	writeRow.Cacheable = true
	commitRow := from(0, core.Row[commitArgs, commitRes](opCommit, "COMMIT", core.NeedsFH, h.commit))
	commitRow.Role = core.RoleFlush
	errs := memberErrors()
	openRow := from(0, core.Row[openArgs, openRes](opOpen, "OPEN", core.NeedsFH, sequenced(h, errs, opOpen, openKey, false, h.open),
		core.Hooks[openArgs]{Resolve: openResolve, Role: openRole}))
	closeRow := from(0, core.Row[closeArgs, stateidRes](opClose, "CLOSE", core.NeedsFH, sequenced(h, errs, opClose, closeKey, true, h.close),
		core.Hooks[closeArgs]{Resolve: byHolder[closeArgs]}))
	closeRow.Role = core.RoleRelease
	openConfirmRow := from(0, core.Row[openConfirmArgs, stateidRes](opOpenConfirm, "OPEN_CONFIRM", core.NeedsFH, sequenced(h, errs, opOpenConfirm, confirmKey, false, h.openConfirm),
		core.Hooks[openConfirmArgs]{Resolve: byHolder[openConfirmArgs]}))
	openDowngradeRow := from(0, core.Row[openDowngradeArgs, stateidRes](opOpenDowngrade, "OPEN_DOWNGRADE", core.NeedsFH, sequenced(h, errs, opOpenDowngrade, downgradeKey, false, h.openDowngrade),
		core.Hooks[openDowngradeArgs]{Resolve: byHolder[openDowngradeArgs]}))
	lockURow := from(0, core.Row[lockuArgs, stateidRes](opLockU, "LOCKU", core.NeedsFH, sequenced(h, errs, opLockU, lockuKey, false, h.locku),
		core.Hooks[lockuArgs]{Resolve: byHolder[lockuArgs]}))
	lockURow.Role = core.RoleRelease
	// TEST_STATEID and FREE_STATEID read no filehandle and act for the
	// session's client, so each needs the session its SEQUENCE opened.
	testStateidRow := from(1, core.Row[testStateidArgs, testStateidRes](opTestStateid, "TEST_STATEID", core.NeedsSession, h.testStateid(errs),
		core.Hooks[testStateidArgs]{Bound: testStateidBound}))
	freeStateidRow := from(1, core.Row[freeStateidArgs, void](opFreeStateid, "FREE_STATEID", core.NeedsSession, h.freeStateid))
	freeStateidRow.Role = core.RoleRelease
	delegReturnRow := from(
		0,
		core.Row[delegreturnArgs, void](opDelegReturn, "DELEGRETURN", core.NeedsFH, h.delegreturn,
			core.Hooks[delegreturnArgs]{Resolve: byHolder[delegreturnArgs]}),
	)
	delegReturnRow.Role = core.RoleRelease
	unsupported := func(first core.Version, code uint32, name string) *core.Op {
		return from(first, core.Row[illegalArgs, void](code, name, core.NeedsNothing, h.unsupported))
	}
	layoutReturnRow := unsupported(1, opLayoutReturn, "LAYOUTRETURN")
	layoutReturnRow.Role = core.RoleRelease
	createRow := from(0, core.Row[createArgs, createRes](opCreate, "CREATE", core.NeedsFH, h.create))
	createRow.Cacheable = true
	linkRow := from(0, core.Row[linkArgs, linkRes](opLink, "LINK", core.NeedsFH, h.link))
	linkRow.Cacheable = true
	removeRow := from(0, core.Row[removeArgs, removeRes](opRemove, "REMOVE", core.NeedsFH, h.remove))
	removeRow.Cacheable = true
	renameRow := from(0, core.Row[renameArgs, renameRes](opRename, "RENAME", core.NeedsFH, h.rename))
	renameRow.Cacheable = true
	reclaimCompleteRow := from(1, core.Row[reclaimCompleteArgs, reclaimCompleteRes](opReclaimComplete, "RECLAIM_COMPLETE", core.NeedsSession, h.ReclaimComplete))
	reclaimCompleteRow.Cacheable = true
	// decision: SETCLIENTID is an NFSv4.0 operation, and NFSv4.1 replaced it with
	// EXCHANGE_ID (RFC 8881 section 18.35), so a COMPOUND at any later minor
	// version that carries it is NFS4ERR_NOTSUPP, which its handler answers:
	// RFC 8881 section 8.8 asks NOTSUPP of it at NFSv4.1, and RFC 7862 section
	// 13 keeps its code defined, as must-not-implement, at NFSv4.2, so it is no
	// OP_ILLEGAL there. SETCLIENTID_CONFIRM answers the same. Overturned by a
	// minor version that serves SETCLIENTID, or one that drops its code.
	setClientIDRow := from(0, core.Row[setClientIDArgs, setClientIDRes](opSetClientID, "SETCLIENTID", core.NeedsNothing, h.SetClientID))
	setClientIDConfirmRow := from(0, core.Row[setClientIDConfirmArgs, setClientIDConfirmRes](opSetClientIDConf, "SETCLIENTID_CONFIRM", core.NeedsNothing, h.SetClientIDConfirm))
	// decision: RENEW is an NFSv4.0 operation too, which NFSv4.1 replaced by
	// SEQUENCE's renewal, so it answers as SETCLIENTID does at each minor
	// version. It is served while the node drains, so a client that holds its
	// lease through the drain reads where the share went (RFC 21 section 7.4).
	// Overturned by a minor version that serves RENEW, or one that drops its code.
	renewRow := from(0, core.Row[renewArgs, renewRes](opRenew, "RENEW", core.NeedsNothing, h.Renew))
	renewRow.Role = core.RoleContext
	destroySessionRow := from(1, core.Row[destroySessionArgs, destroySessionRes](
		opDestroySession, "DESTROY_SESSION", core.NeedsNothing, h.DestroySession))
	destroySessionRow.Role = core.RoleRelease
	destroyClientIDRow := from(1, core.Row[destroyClientIDArgs, destroyClientIDRes](
		opDestroyClientID, "DESTROY_CLIENTID", core.NeedsNothing, h.DestroyClientID))
	destroyClientIDRow.Role = core.RoleRelease
	setXattrRow := from(2, core.Row[setxattrArgs, setxattrRes](opSetXattr, "SETXATTR", core.NeedsFH, h.setxattr))
	setXattrRow.Cacheable = true
	removeXattrRow := from(2, core.Row[removexattrArgs, removexattrRes](opRemoveXattr, "REMOVEXATTR", core.NeedsFH, h.removexattr))
	removeXattrRow.Cacheable = true
	members := core.NewOpTable(errs, false,
		from(0, core.Row[illegalArgs, illegalRes](opIllegal, "ILLEGAL", core.NeedsNothing, h.illegal)),
		putFHRow,
		from(0, core.Row[void, void](opPutRootFH, "PUTROOTFH", core.NeedsNothing, h.putRootFH)),
		from(0, core.Row[void, void](opPutPubFH, "PUTPUBFH", core.NeedsNothing, h.putPubFH)),
		from(0, core.Row[void, getfhRes](opGetFH, "GETFH", core.NeedsFH, getFH)),
		getattrRow,
		from(0, core.Row[void, void](opSaveFH, "SAVEFH", core.NeedsFH, saveFH)),
		from(0, core.Row[void, void](opRestoreFH, "RESTOREFH", core.NeedsNothing, restoreFH)),
		from(0, core.Row[lookupArgs, void](opLookup, "LOOKUP", core.NeedsFH, h.lookup)),
		from(0, core.Row[void, void](opLookupp, "LOOKUPP", core.NeedsFH, h.lookupp)),
		from(0, core.Row[secinfoArgs, secinfoRes](opSecInfo, "SECINFO", core.NeedsFH, h.secInfo)),
		from(0, core.Row[readdirArgs, readdirRes](opReadDir, "READDIR", core.NeedsFH, h.readdir,
			core.Hooks[readdirArgs]{Bound: readdirBound})),
		from(1, core.Row[secinfoNoNameArgs, secinfoRes](opSecInfoNoName, "SECINFO_NO_NAME", core.NeedsFH, h.secInfoNoName)),
		from(0, core.Row[accessArgs, accessRes](opAccess, "ACCESS", core.NeedsFH, h.access)),
		setAttrRow,
		verifyRow,
		nverifyRow,
		writeRow,
		commitRow,
		openRow,
		closeRow,
		openConfirmRow,
		openDowngradeRow,
		// decision: LOCK's drain role is none, the row's default, as RFC 21
		// section 11.5 makes a LOCK a flush only when "its explicit stateid
		// names state under a delegation or a recall", and a LOCK carries only
		// an open or a lock stateid, whose recall the service answers no call
		// to read. The ceiling: a LOCK a client sends to keep a delegated lock
		// local while its delegation is recalled on a draining node is refused
		// and retried elsewhere, the recall waiting on it until the lease ends.
		// Overturned by a service read of a reference's recall state, if a
		// client is seen held up that way.
		from(0, core.Row[lockArgs, lockRes](opLock, "LOCK", core.NeedsFH, sequenced(h, errs, opLock, lockKey, false, h.lock),
			core.Hooks[lockArgs]{Resolve: lockResolve})),
		from(0, core.Row[locktArgs, locktRes](opLockT, "LOCKT", core.NeedsFH, h.lockt,
			core.Hooks[locktArgs]{Resolve: locktResolve})),
		lockURow,
		from(0, core.Row[releaseLockOwnerArgs, void](opReleaseLockOwner, "RELEASE_LOCKOWNER", core.NeedsNothing, h.releaseLockOwner,
			core.Hooks[releaseLockOwnerArgs]{Resolve: releaseLockOwnerResolve})),
		testStateidRow,
		freeStateidRow,
		delegReturnRow,
		unsupported(0, opOpenAttr, "OPENATTR"),
		unsupported(0, opDelegPurge, "DELEGPURGE"),
		unsupported(1, opSetSSV, "SET_SSV"),
		unsupported(1, opLayoutGet, "LAYOUTGET"),
		unsupported(1, opLayoutCommit, "LAYOUTCOMMIT"),
		layoutReturnRow,
		unsupported(1, opGetDeviceInfo, "GETDEVICEINFO"),
		unsupported(1, opGetDeviceList, "GETDEVICELIST"),
		// decision: ALLOCATE is not served. It promises that later writes to the
		// range will not fail for space, and nothing below this adapter reserves
		// space: the service offers no Allocate, and the journal admits writes
		// against its own capacity and the share's limit as they arrive, so a
		// reservation would be a promise no layer keeps. Answering success
		// without one is worse than refusing: an application that preallocated
		// would still meet NFS4ERR_NOSPC mid-write, while a client falls back on
		// NFS4ERR_NOTSUPP. Serve it when a lower layer defines a per-file
		// reservation charged against the share's limit (RFC 21 section 9.3).
		unsupported(2, opAllocate, "ALLOCATE"),
		unsupported(2, opCopyNotify, "COPY_NOTIFY"),
		unsupported(2, opIOAdvise, "IO_ADVISE"),
		unsupported(2, opWriteSame, "WRITE_SAME"),
		unsupported(2, opLayoutError, "LAYOUTERROR"),
		unsupported(2, opLayoutStats, "LAYOUTSTATS"),
		// An offload is named by the current filehandle and the stateid (RFC 7862
		// sections 15.8.3 and 15.9.3), though section 11.2 lists no
		// NFS4ERR_NOFILEHANDLE for either operation.
		from(2, core.Row[stateid4, void](opOffloadStatus, "OFFLOAD_STATUS", core.NeedsFH, offload)),
		from(2, core.Row[stateid4, void](opOffloadCancel, "OFFLOAD_CANCEL", core.NeedsFH, offload)),
		createRow,
		linkRow,
		removeRow,
		renameRow,
		from(0, core.Row[void, readlinkRes](opReadLink, "READLINK", core.NeedsFH, h.readlink)),
		from(1, core.Row[exchangeIDArgs, exchangeIDRes](opExchangeID, "EXCHANGE_ID", core.NeedsNothing, h.ExchangeID)),
		from(1, core.Row[createSessionArgs, createSessionRes](opCreateSession, "CREATE_SESSION", core.NeedsNothing, h.CreateSession)),
		from(1, core.Row[backchannelCtlArgs, backchannelCtlRes](
			opBackchannelCtl, "BACKCHANNEL_CTL", core.NeedsSession, h.BackchannelCtl)),
		from(1, core.Row[bindConnToSessionArgs, bindConnToSessionRes](
			opBindConnToSession, "BIND_CONN_TO_SESSION", core.NeedsNothing, h.BindConnToSession)),
		withLast(destroySessionRow),
		destroyClientIDRow,
		sequenceRow,
		// decision: DEALLOCATE, COPY and CLONE, though they change data, are
		// not Cacheable, nor are SEEK and READ_PLUS: the column is the NFSv4.0
		// duplicate-request cache's, and an NFSv4.2 member runs only after
		// SEQUENCE, whose Cacheable row hands every compound it ran in to the
		// slot (RFC 20 section 4.7). Overturned if a minor version below 2
		// comes to serve any of them.
		from(2, core.Row[deallocateArgs, void](opDeallocate, "DEALLOCATE", core.NeedsFH, h.deallocate)),
		from(2, core.Row[seekArgs, seekRes](opSeek, "SEEK", core.NeedsFH, h.seek)),
		reclaimCompleteRow,
		setClientIDRow,
		setClientIDConfirmRow,
		renewRow,
		// COPY and CLONE read the saved filehandle as their source, which their
		// handler checks, and the current one as their destination (RFC 7862
		// sections 15.2.3 and 15.13.3).
		from(2, core.Row[copyArgs, copyRes](opCopy, "COPY", core.NeedsFH, h.copy)),
		from(2, core.Row[cloneArgs, void](opClone, "CLONE", core.NeedsFH, h.clone)),
		from(2, core.Row[getxattrArgs, getxattrRes](opGetXattr, "GETXATTR", core.NeedsFH, h.getxattr)),
		setXattrRow,
		from(2, core.Row[listxattrsArgs, listxattrsRes](opListXattrs, "LISTXATTRS", core.NeedsFH, h.listxattrs,
			core.Hooks[listxattrsArgs]{Bound: listxattrsBound})),
		removeXattrRow,
	)
	h.wrapGates(members)
	wrapBounds(members)
	members.Ops[opRead] = wrapBound(h.wrapGate(from(0, core.Row[readArgs, readRes](opRead, "READ", core.NeedsFH, h.read,
		core.Hooks[readArgs]{Bound: readBound, Resolve: byHolder[readArgs]}))), true)
	members.Ops[opReadPlus] = wrapBound(h.wrapGate(from(2, core.Row[readArgs, readPlusRes](opReadPlus, "READ_PLUS", core.NeedsFH, h.readPlus,
		core.Hooks[readArgs]{Bound: readPlusBound}))), true)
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

// from has op serve the minor versions from first through the last the table
// serves, as RFC 7530 section 16, RFC 8881 section 18 and RFC 7862 section 15
// define each operation from one minor version on, and returns it.
func from(first core.Version, op *core.Op) *core.Op {
	op.Versions = core.Range{First: first, Last: lastMinor}
	return op
}

// wrapBounds holds the Bound hook of every row of the members' table to the
// session's reply budget, once, so each row it holds is covered (RFC 20 section
// 4.3). A row that clamps its own reply is wrapped with wrapBound(row, true)
// instead, and added to the table after this call.
func wrapBounds(members *core.OpTable) {
	for _, row := range members.Ops {
		wrapBound(row, false)
	}
}

// wrapBound is row with its Bound held to the session's reply budget: once
// SEQUENCE has set the budget, the bound a member's hook answers, and its result
// head, is compared with what is left of it and debited, and a member that does
// not fit is refused alone, before it runs. SEQUENCE keeps one result head in
// reserve for the refused member's own, so the reply stays within what the session
// granted (RFC 8881 section 2.10.6.4; RFC 20 section 4.3). Core asks a member's
// hook twice before any member runs and a third time just before it does; the
// budget is set by the first member, so only the third ask finds one, and the
// wrapper holds no count of asks.
//
// A row that clamps its own reply, a READ, is held to the grant by its own hook,
// which lowers the room core hands it, every member's result head counted in it,
// by State.Grant's shortfall from the record cap; once that hook has run the
// wrapper clears the marker, so no member after it is refused for the bytes it
// left of the grant, a truncated reply's rest being the client's next call (RFC
// 20 section 4.3). The cached size is not lowered by a clamp: it is checked and
// debited for the READ and every member after it.
//
// decision: the debit is the bound the hook answers, the unit of the record cap,
// not the bytes the reply then writes, which are never more. Overturned if a
// client is seen refused a member whose reply would have fit, which a debit
// of the written bytes would not do.
//
// A member refused under sa_cachethis because it does not fit the cached size
// answers NFS4ERR_REP_TOO_BIG_TO_CACHE and one the grant cannot hold
// NFS4ERR_REP_TOO_BIG, each by the error its Bound answers (RFC 8881 section
// 2.10.6.4). The refused member's result head is the reserve SEQUENCE kept, so
// the reply stays within the cached size and a resend is answered from the
// slot.
//
// ponytail: the wrap costs a closure per decoded member, like
// refuseAfterUncached's.
func wrapBound(row *core.Op, clamps bool) *core.Op {
	decode := row.Decode

	row.Decode = func(b []byte, v core.Version) (core.Invocation, int, error) {
		inv, n, err := decode(b, v)
		if err != nil {
			return inv, n, err
		}

		bound := inv.Bound

		inv.Bound = func(r *core.Request, room int) (int, error) {
			size, err := bound(r, room)

			st, isState := r.State.(*protocol.State)
			if err != nil || !isState || !st.Budgeted && !st.Cached {
				return size, err
			}

			need := wire.ResultHeadLen + size

			// The grant comes first, as it does for SEQUENCE's own result: a
			// member over it is NFS4ERR_REP_TOO_BIG whether or not the reply is
			// cached. A clamping READ is held to the grant by its own hook.
			if st.Budgeted && !clamps && need > st.MaxReply {
				return 0, core.ErrReplyTooBig
			}

			// The cached size holds for every member, a clamping READ and the ones
			// after it among them: a clamp lowers a reply to the grant alone.
			if st.Cached && need > st.MaxCached {
				return 0, errRepTooBigToCache
			}

			if st.Cached {
				st.MaxCached -= need
			}

			if clamps {
				st.Budgeted = false
			} else if st.Budgeted {
				st.MaxReply -= need
			}

			return size, nil
		}

		return inv, n, err
	}

	return row
}

// withLast is op, whose member learns whether it is the last of its COMPOUND:
// the bytes its arguments leave unread are the operations after it, so a decode
// that takes every byte it was given is the last, and the member's State says
// so as it runs. DESTROY_SESSION reads it, to be the last after a SEQUENCE that
// names its session; the operations that must be the only one read State.Sole,
// which Route sets from the operation count.
func withLast(op *core.Op) *core.Op {
	decode := op.Decode
	op.Decode = func(b []byte, v core.Version) (core.Invocation, int, error) {
		inv, n, err := decode(b, v)
		if err != nil {
			return inv, n, err
		}

		last, call := n == len(b), inv.Call
		inv.Call = func(ctx context.Context, r *core.Request) error {
			r.State.(*protocol.State).Last = last

			return call(ctx, r)
		}

		return inv, n, nil
	}

	return op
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
// that does not exist. A member a row's Versions refuses is never decoded,
// so its result is this head alone, ILLEGAL4res.
func encodeResult(out *resources.Buf, op uint32, s core.Status, v core.Version) error {
	if s == core.Status(wire.NFS4ErrOpIllegal) || !defined(op) {
		op = opIllegal
	}
	return (&resultHead{Op: op, Status: uint32(s)}).EncodeWire(v, out)
}
