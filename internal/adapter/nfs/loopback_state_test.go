package nfs

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"net/netip"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/adapter/settings"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// The NFSv4 operations the state rows send beside those the other loopback
// tests name, from RFC 7530 section 16 and RFC 8881 section 18.
const (
	opAccess      = 3
	opClose       = 4
	opCreate      = 6
	opLock        = 12
	opLockT       = 13
	opLockU       = 14
	opOpenConfirm = 20
	opRemove      = 28
	opRename      = 29
	opSaveFH      = 32
	opWrite       = 38
	opFreeStateid = 45
	opTestStateid = 55
)

// The statuses the state rows read, from RFC 7530 section 13 and RFC 8881
// section 15.1.
const (
	nfs4OK              = 0
	nfs4ErrAccess       = 13
	nfs4ErrDenied       = 10010
	nfs4ErrBadStateid   = 10025
	nfs4ErrClientIDBusy = 10074
)

// The AUTH_SYS users the rows of two principals send as, beside plainUID, and
// the operations a COMPOUND carries on the fore channel of a row that sends
// few (RFC 8881 section 18.36, ca_maxoperations).
const (
	aliceUID   = 1001
	malloryUID = 1002
	fewOps     = 8
)

// The argument values the state rows send (RFC 7530 sections 16.10, 16.16 and
// 16.36; RFC 8881 sections 18.46 and 18.32), and the result values they read.
const (
	shareAccessWrite = 2 // OPEN4_SHARE_ACCESS_WRITE
	shareAccessBoth  = 3 // OPEN4_SHARE_ACCESS_BOTH
	shareDenyNone    = 0 // OPEN4_SHARE_DENY_NONE
	openNoCreate     = 0 // OPEN4_NOCREATE
	openCreate       = 1 // OPEN4_CREATE
	createUnchecked  = 0 // UNCHECKED4
	claimNull        = 0 // CLAIM_NULL
	resultConfirm    = 2 // OPEN4_RESULT_CONFIRM
	delegateNone     = 0 // OPEN_DELEGATE_NONE
	delegateRead     = 1 // OPEN_DELEGATE_READ
	delegateWrite    = 2 // OPEN_DELEGATE_WRITE
	delegateNoneExt  = 3 // OPEN_DELEGATE_NONE_EXT
	wndContention    = 1 // WND4_CONTENTION
	wndResource      = 2 // WND4_RESOURCE
	writeLock        = 2 // WRITE_LT
	fileSync4        = 2 // FILE_SYNC4
	fattr4Size       = 4 // FATTR4_SIZE
	nf4Dir           = 2 // NF4DIR
	lengthToEnd      = ^uint64(0)

	// cbProgram is the callback program SETCLIENTID names, one of RFC 5531
	// section 8.3's transient numbers; cbIdent its callback_ident.
	cbProgram = 0x40000000
	cbIdent   = 5

	// The SEQ4_STATUS bits that report revoked state (RFC 8881 section
	// 18.46.3): every lease's expiry, some of it, an administrator's revoke and
	// a missed recall.
	seqExpiredAll   = 0x8
	seqExpiredSome  = 0x10
	seqAdminRevoked = 0x20
	seqRecallable   = 0x40
	seqRevoked      = seqExpiredAll | seqExpiredSome | seqAdminRevoked | seqRecallable
)

// The widths the state rows read and write, from RFC 4506 and RFC 8881
// section 3.3: a verifier4 and a sessionid4 are fixed opaques; a stateid4 is
// its seqid word and its 12-byte other, whose byte 0 holds the type tag and
// grace instance, bytes 1 to 3 the shard and bytes 4 to 11 the record's random
// bits (RFC 21 section 5.2 rule 1).
const (
	verifierLen  = 8
	sessionIDLen = 16
	changeInfo4  = wire.XDRUnit + 2*wire.XDRHyper // atomic, before, after
	otherAt      = wire.XDRUnit                   // other, past the stateid's seqid
	otherShardAt = otherAt + 1
	otherTokenAt = otherAt + wire.XDRUnit
	tokenLen     = stateidLen - otherTokenAt
	tokenBits    = tokenLen * 8

	// sequenceResOk is SEQUENCE4resok's width: the session ID and five
	// words, the status flags last.
	sequenceResOk = sessionIDLen + 5*wire.XDRUnit
	seqFlagsAt    = sequenceResOk - wire.XDRUnit
	// lockDenied is LOCK4denied's width before its owner's bytes: offset,
	// length, type, the owner's client ID and the owner's length word.
	lockDenied = 2*wire.XDRHyper + wire.XDRUnit + wire.XDRHyper + wire.XDRUnit
)

// stateNode is one node's NFS adapter over memory.New, as nfs.New wires it:
// the handlers' sessions, callbacks value and owners' last replies, served by
// core over loopback. Where nfs.New gives the sessions the host clock, the
// test rebuilds them, and the callbacks value over them, on the service's
// clock, so a client's leases and the renewal interval its SEQUENCEs read
// their status flags at move only as the row moves that clock, with no
// sleep. The test keeps the sessions, so it ends what its clients made, and
// every row's leak check, armed first, runs after the node's end.
type stateNode struct {
	t    *testing.T
	mem  *memory.Service
	reg  *protocol.Sessions
	addr netip.AddrPort
	held []vfs.ClientID // every client ID a client of the test was answered
}

// newStateNode serves versions on a node over a fresh memory service.
func newStateNode(t *testing.T, versions settings.VersionRange) *stateNode {
	t.Helper()

	d := leakChecked(t)
	mem := d.VFS.(*memory.Service)
	h := handlers(d)
	h.Sessions = protocol.NewSessions(d.Budgets, mem.Clock, rand.Reader)
	h.Callbacks = newCallbacks(h.Sessions, h.Owners)
	t.Cleanup(h.Owners.Close) // after Stop, so no reply is kept past it

	srv, err := core.NewServer(d, nfsSettings(versions), core.Listener{
		Services: []string{"nfs"},
		Network:  "tcp",
		Protocol: protocol.New(tables(d, h), d.Budgets, h.Sessions, hostClock{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	start(t, srv)

	n := &stateNode{t: t, mem: mem, reg: h.Sessions, addr: serving(t, srv)}
	t.Cleanup(func() {
		for _, cl := range n.held {
			dropHeld(n.reg, cl)
			n.reg.EndClient(cl)
		}
	})

	return n
}

// file makes a regular file of mode 0666 called name in the share's root,
// holding data, as the administrator, and answers its handle.
func (n *stateNode) file(name string, data []byte) vfs.Handle {
	n.t.Helper()
	return n.made(n.mem.Store.Root, name, vfs.CreateRegular, data)
}

// dir makes a directory of mode 0777 called name in the share's root, as the
// administrator, and answers its handle.
func (n *stateNode) dir(name string) vfs.Handle {
	n.t.Helper()
	return n.made(n.mem.Store.Root, name, vfs.CreateDir, nil)
}

// made makes name in parent as the administrator, of kind, a regular file of
// mode 0666 holding data or a directory of mode 0777, and answers its handle.
func (n *stateNode) made(parent vfs.Handle, name string, kind vfs.CreateKind, data []byte) vfs.Handle {
	n.t.Helper()

	mode := uint32(0o666)
	if kind == vfs.CreateDir {
		mode = 0o777
	}

	made, err := n.mem.Create(n.t.Context(), n.mem.Admin(), parent, []byte(name),
		vfs.CreateArgs{Kind: kind, Attrs: vfs.Attrs{}.WithMode(mode)})
	if err != nil {
		n.t.Fatal(err)
	}

	if len(data) > 0 {
		if _, err := n.mem.Write(n.t.Context(), n.mem.Admin(), vfs.Anonymous(made.Handle), 0, data, vfs.FileSync); err != nil {
			n.t.Fatal(err)
		}
	}

	return made.Handle
}

// user adds a user holding uid, called name, whom the share grants read and
// write.
func (n *stateNode) user(name string, uid uint32) {
	n.t.Helper()
	n.mem.Grant(n.t, n.mem.Store.Share.ID, n.mem.AddUser(n.t, name, uid))
}

// leaseRunOut runs out every lease mem holds: it waits for open state's sweep
// to be armed, advances mem's clock past a lease, and waits for the sweep that
// follows, the next one armed once it has run.
func leaseRunOut(t *testing.T, mem *memory.Service) {
	t.Helper()

	clock, bound := mem.Clock, time.Now().Add(time.Minute)
	for clock.Pending() == 0 {
		if time.Now().After(bound) {
			t.Fatal("the service armed no sweep")
		}

		runtime.Gosched()
	}

	swept := clock.Armed(memory.SweepEvery)
	clock.Advance(leaseFor + time.Second)

	select {
	case <-swept:
	case <-time.After(time.Minute):
		t.Fatal("no sweep ran past the lease")
	}
}

// v4client is one scripted client on its own connection under AUTH_SYS uid:
// at minor version 0 its client ID, which SETCLIENTID and its confirm made, or
// none for a client that sends only stateid operations; at minor version 1 its
// client ID and session, whose slot 0 its compounds take in turn.
type v4client struct {
	n     *stateNode
	c     *nfsclient.Client
	uid   uint32
	minor uint32
	id    uint64
	sess  protocol.SessionID
	seq   uint32 // the sequence ID of the session's next SEQUENCE
	next  uint32 // the sequence ID of the client's next CREATE_SESSION
}

// conn is a client of minor version minor as uid that holds no client ID yet.
func (n *stateNode) conn(uid, minor uint32) *v4client {
	n.t.Helper()
	return &v4client{n: n, c: client(n.t, n.addr), uid: uid, minor: minor}
}

// client40 is an NFSv4.0 client as uid, called name, whose boot verifier is
// eight bytes of boot, confirmed with SETCLIENTID and SETCLIENTID_CONFIRM.
func (n *stateNode) client40(uid uint32, name string, boot byte) *v4client {
	n.t.Helper()

	cl := n.conn(uid, 0)

	id, confirm := cl.setClientID(name, boot)
	cl.do(setClientIDConfirm4(id, confirm)).want(n.t, "SETCLIENTID_CONFIRM of "+name, nfs4OK)
	cl.id = id

	return cl
}

// setClientID sends SETCLIENTID of name under the boot verifier of eight bytes
// of boot, and answers the client ID and the confirm verifier.
func (cl *v4client) setClientID(name string, boot byte) (uint64, [verifierLen]byte) {
	t := cl.n.t
	t.Helper()

	r := cl.do(setClientID4(name, boot))
	r.want(t, "SETCLIENTID of "+name, nfs4OK)

	b := r.body(0)
	if len(b) != wire.XDRHyper+verifierLen {
		t.Fatalf("SETCLIENTID of %s answered %x, want a client ID and a confirm verifier", name, b)
	}

	id := binary.BigEndian.Uint64(b)
	cl.n.held = append(cl.n.held, vfs.ClientID(id))

	return id, [verifierLen]byte(b[wire.XDRHyper:])
}

// client41 is an NFSv4.1 client as uid, called name, whose boot verifier is
// eight bytes of boot, confirmed with EXCHANGE_ID and CREATE_SESSION, whose
// fore channel takes up to maxOps operations a compound.
func (n *stateNode) client41(uid uint32, name string, boot byte, maxOps uint32) *v4client {
	n.t.Helper()

	cl := n.conn(uid, 1)
	id, seq := cl.exchangeID(name, boot)
	cl.id = id
	cl.createSession(seq, maxOps)

	return cl
}

// exchangeID sends EXCHANGE_ID of name under the boot verifier of eight bytes
// of boot, and answers the client ID and the sequence ID its CREATE_SESSION
// takes.
func (cl *v4client) exchangeID(name string, boot byte) (uint64, uint32) {
	t := cl.n.t
	t.Helper()

	r := cl.lone(exchangeID4(name, boot))
	r.want(t, "EXCHANGE_ID of "+name, nfs4OK)

	b := r.body(0)
	if len(b) < wire.XDRHyper+wire.XDRUnit {
		t.Fatalf("EXCHANGE_ID of %s answered %x, want a client ID and a sequence ID", name, b)
	}

	id := binary.BigEndian.Uint64(b)
	cl.n.held = append(cl.n.held, vfs.ClientID(id))

	return id, binary.BigEndian.Uint32(b[wire.XDRHyper:])
}

// createSession confirms cl's client with CREATE_SESSION at sequence ID seq,
// and makes the session cl's compounds then take.
func (cl *v4client) createSession(seq, maxOps uint32) {
	t := cl.n.t
	t.Helper()

	r := cl.lone(createSession4(cl.id, seq, maxOps))
	r.want(t, "CREATE_SESSION", nfs4OK)

	b := r.body(0)
	if len(b) < sessionIDLen {
		t.Fatalf("CREATE_SESSION answered %x, want a session ID", b)
	}

	cl.sess, cl.seq, cl.next = protocol.SessionID(b[:sessionIDLen]), 1, seq+1
}

// do sends one COMPOUND of cl's minor version holding ops, behind a SEQUENCE
// of cl's session at minor version 1, and answers its reply, the SEQUENCE's
// result taken off it: a SEQUENCE not answered NFS4_OK fails t.
func (cl *v4client) do(ops ...[]byte) reply4 {
	t := cl.n.t
	t.Helper()

	if cl.minor == 0 {
		return cl.lone(ops...)
	}

	r := cl.lone(append([][]byte{sequence4(cl.sess, cl.seq)}, ops...)...)
	cl.seq++

	if len(r.res) == 0 || r.res[0].op != opSequence || r.res[0].status != nfs4OK {
		t.Fatalf("the SEQUENCE of a compound answered %+v, want NFS4_OK", r)
	}

	r.flags = binary.BigEndian.Uint32(r.res[0].body[seqFlagsAt:])
	r.res = r.res[1:]

	return r
}

// lone sends one COMPOUND of cl's minor version holding ops as they are, no
// SEQUENCE added, and answers its reply.
func (cl *v4client) lone(ops ...[]byte) reply4 {
	t := cl.n.t
	t.Helper()

	args := words(0, cl.minor, uint32(len(ops)))
	for _, op := range ops {
		args = append(args, op...)
	}

	rep, err := cl.c.Do(within(t), nfsclient.Call{
		Prog: progNFS, Vers: 4, Proc: procCompound, Cred: nfsclient.AuthSys(cl.uid, cl.uid), Args: args,
	})
	if err != nil {
		t.Fatal(err)
	}

	if rep.Denied || rep.Stat != 0 {
		t.Fatalf("the COMPOUND was answered %+v, want an accepted success", rep)
	}

	return parseCompound(t, rep.Body)
}

// result4 is one member's result in a COMPOUND's reply: its operation, its
// status and the bytes of its result past the status.
type result4 struct {
	op, status uint32
	body       []byte
}

// reply4 is a COMPOUND's reply as the client decodes it: its status, its
// results, and the status flags of the SEQUENCE that led it, if one did.
type reply4 struct {
	status uint32
	flags  uint32
	res    []result4
	raw    []byte // the reply's bytes, for a replay's comparison
}

// want fails t unless r carries one result per status, each answered its
// status in turn, and the COMPOUND's status is the last.
func (r reply4) want(t *testing.T, name string, statuses ...uint32) {
	t.Helper()

	got := make([]uint32, len(r.res))
	for i, res := range r.res {
		got[i] = res.status
	}

	if !slices.Equal(got, statuses) || r.status != statuses[len(statuses)-1] {
		t.Fatalf("%s answered %d with the results %v, want %v", name, r.status, got, statuses)
	}
}

// body is the result of member i past its status.
func (r reply4) body(i int) []byte {
	return r.res[i].body
}

// stateid is the stateid4 member i's result opens with: an OPEN's, an
// OPEN_CONFIRM's, a LOCK's, a LOCKU's or a CLOSE's.
func (r reply4) stateid(t *testing.T, i int) []byte {
	t.Helper()

	if b := r.body(i); len(b) >= stateidLen {
		return bytes.Clone(b[:stateidLen])
	}

	t.Fatalf("result %d is %x, want a stateid", i, r.body(i))

	return nil
}

// xdrReader reads the words and opaques of a reply, failing t past its end.
type xdrReader struct {
	t *testing.T
	b []byte
}

func (r *xdrReader) take(n int) []byte {
	r.t.Helper()

	if n < 0 || len(r.b) < n {
		r.t.Fatalf("the reply ends %d bytes into a field of %d", len(r.b), n)
	}

	b := r.b[:n]
	r.b = r.b[n:]

	return b
}

func (r *xdrReader) word() uint32 {
	r.t.Helper()
	return binary.BigEndian.Uint32(r.take(wire.XDRUnit))
}

// opaque reads an XDR opaque<>: its length, its bytes and their padding.
func (r *xdrReader) opaque() []byte {
	r.t.Helper()

	n := int(r.word())
	b := r.take(n)
	r.take(wire.Pad(n))

	return b
}

// bitmap reads a bitmap4: its count, then that many words.
func (r *xdrReader) bitmap() {
	r.t.Helper()
	r.take(wire.XDRUnit * int(r.word()))
}

// parseCompound reads a COMPOUND4res (RFC 8881 section 16.2.2): its status,
// its tag and each result, each sized by its operation and status as RFC 7530
// section 16 and RFC 8881 section 18 lay them out. The last result takes what
// is left; any other of an operation the rows do not send fails t.
func parseCompound(t *testing.T, b []byte) reply4 {
	t.Helper()

	r := &xdrReader{t: t, b: b}
	out := reply4{status: r.word(), raw: bytes.Clone(b)}
	r.opaque() // the tag

	for n := r.word(); n > 0; n-- {
		res := result4{op: r.word(), status: r.word()}
		start := r.b

		if n == 1 {
			res.body = r.take(len(r.b))
		} else {
			skipResult(r, res.op, res.status)
			res.body = start[:len(start)-len(r.b)]
		}

		out.res = append(out.res, res)
	}

	if len(r.b) != 0 {
		t.Fatalf("the reply holds %d bytes past its last result", len(r.b))
	}

	return out
}

// OPEN's want for no delegation, and the widths of open_delegation4's fixed
// parts (RFC 8881 sections 18.16.1 and 18.16.2).
const (
	wantNoDeleg = 0x0400           // OPEN4_SHARE_ACCESS_WANT_NO_DELEG
	spaceLimit4 = 3 * wire.XDRUnit // limitby, then a filesize or nfs_modified_limit4
	nfsace4Head = 3 * wire.XDRUnit // type, flag and access_mask before who
)

// skipDelegation reads the open_delegation4 that ends an OPEN's result (RFC
// 8881 section 18.16.2).
func skipDelegation(r *xdrReader) {
	r.t.Helper()

	switch d := r.word(); d {
	case delegateNone:
	case delegateRead, delegateWrite:
		r.take(stateidLen + wire.XDRUnit) // the stateid and recall

		if d == delegateWrite {
			r.take(spaceLimit4)
		}

		r.take(nfsace4Head)
		r.opaque()
	case delegateNoneExt:
		if why := r.word(); why == wndContention || why == wndResource {
			r.word() // the push or signal promise
		}
	default:
		r.t.Fatalf("an OPEN answered delegation type %d, which open_delegation4 does not define", d)
	}
}

// skipResult reads past the result of op answered status.
func skipResult(r *xdrReader, op, status uint32) {
	r.t.Helper()

	switch {
	case op == opLock && status == nfs4ErrDenied, op == opLockT && status == nfs4ErrDenied:
		r.take(lockDenied - wire.XDRUnit)
		r.opaque()
	case op == codeSetAttr:
		r.bitmap() // attrsset, whatever the status
	case status != nfs4OK:
	case op == opSequence:
		r.take(sequenceResOk)
	case op == opOpen4:
		r.take(stateidLen + changeInfo4 + wire.XDRUnit)
		r.bitmap()

		skipDelegation(r)
	case op == opOpenConfirm, op == opClose, op == opLock, op == opLockU:
		r.take(stateidLen)
	case op == codeRead:
		r.word() // eof
		r.opaque()
	case op == opWrite:
		r.take(2*wire.XDRUnit + verifierLen)
	case op == opAccess:
		r.take(2 * wire.XDRUnit)
	case op == opRemove:
		r.take(changeInfo4)
	case op == opRename:
		r.take(2 * changeInfo4)
	case op == opCreate:
		r.take(changeInfo4)
		r.bitmap()
	case op == codeGetFH:
		r.opaque()
	case op == opTestStateid:
		r.take(wire.XDRUnit * int(r.word()))
	case op == codePutFH, op == opSaveFH, op == opLockT, op == opRenew, op == opFreeStateid,
		op == opSetClientIDCnf, op == opDestroySession, op == opDestroyClientID:
	default:
		r.t.Fatalf("a result of operation %d before the last, which the rows do not read", op)
	}
}

// appendHyper appends v as XDR's eight big-endian bytes.
func appendHyper(b []byte, v uint64) []byte {
	return binary.BigEndian.AppendUint64(b, v)
}

// setClientID4 is SETCLIENTID (RFC 7530 section 16.33): the boot verifier of
// eight bytes of boot, the owner name, and a callback over tcp to an address
// the rows never answer.
func setClientID4(name string, boot byte) []byte {
	b := append(words(opSetClientID), bytes.Repeat([]byte{boot}, verifierLen)...)
	b = append(b, opaque([]byte(name))...)
	b = append(b, words(cbProgram)...)
	b = append(b, opaque([]byte("tcp"))...)
	b = append(b, opaque([]byte("127.0.0.1.0.1"))...)

	return append(b, words(cbIdent)...)
}

// setClientIDConfirm4 is SETCLIENTID_CONFIRM of client id and its confirm
// verifier (RFC 7530 section 16.34).
func setClientIDConfirm4(id uint64, confirm [verifierLen]byte) []byte {
	return append(appendHyper(words(opSetClientIDCnf), id), confirm[:]...)
}

// exchangeID4 is EXCHANGE_ID (RFC 8881 section 18.35) of the owner name under
// the boot verifier of eight bytes of boot: no flags, SP4_NONE and no
// implementation ID.
func exchangeID4(name string, boot byte) []byte {
	b := append(words(opExchangeID), bytes.Repeat([]byte{boot}, verifierLen)...)
	b = append(b, opaque([]byte(name))...)

	return append(b, words(0, 0, 0)...)
}

// createSession4 is CREATE_SESSION (RFC 8881 section 18.36) of client id at
// sequence ID seq: a fore channel of one slot taking maxOps operations a
// compound and 1 MiB each way, a back channel of one slot, and a callback
// under AUTH_NONE.
func createSession4(id uint64, seq, maxOps uint32) []byte {
	b := append(appendHyper(words(opCreateSession), id), words(seq, 0)...)
	b = append(b, words(0, 1<<20, 1<<20, 4<<10, maxOps, 1, 0)...) // the fore channel
	b = append(b, words(0, 4<<10, 4<<10, 0, 2, 1, 0)...)          // the back channel

	return append(b, words(cbProgram, 1, authNone)...)
}

// sequence4 is SEQUENCE (RFC 8881 section 18.46) of session sess at slot 0
// under sequence ID seq, the highest slot 0 and nothing asked cached.
func sequence4(sess protocol.SessionID, seq uint32) []byte {
	b := append(words(opSequence), sess[:]...)
	return append(b, words(seq, 0, 0, 0)...)
}

// open4 is OPEN (RFC 7530 section 16.16) by name in the current directory, at
// the open owner's seqid, asking access and denying nothing, for the open
// owner of client cl; create makes the file UNCHECKED4 with no attributes.
func open4(seqid, access uint32, cl uint64, owner string, create bool, name string) []byte {
	b := appendHyper(words(opOpen4, seqid, access, shareDenyNone), cl)
	b = append(b, opaque([]byte(owner))...)

	if create {
		b = append(b, words(openCreate, createUnchecked, 0, 0)...) // a bitmap4 and an attrlist4 of nothing
	} else {
		b = append(b, words(openNoCreate)...)
	}

	return append(append(b, words(claimNull)...), opaque([]byte(name))...)
}

// openConfirm4 is OPEN_CONFIRM of the open stateid sid at the owner's seqid
// (RFC 7530 section 16.18).
func openConfirm4(sid []byte, seqid uint32) []byte {
	return append(append(words(opOpenConfirm), sid...), words(seqid)...)
}

// close4 is CLOSE of the open stateid sid at the owner's seqid (RFC 7530
// section 16.2).
func close4(seqid uint32, sid []byte) []byte {
	return append(words(opClose, seqid), sid...)
}

// lockNew4 is LOCK (RFC 7530 section 16.10) of a range of type typ that
// introduces lock owner owner of client cl: the open stateid it locks under
// and its open owner's seqid, then the new lock owner's first seqid.
func lockNew4(typ uint32, off, length uint64, openSeqid uint32, openSid []byte, lockSeqid uint32, cl uint64, owner string) []byte {
	b := appendHyper(appendHyper(words(opLock, typ, 0), off), length)
	b = append(append(b, words(1, openSeqid)...), openSid...)
	b = appendHyper(append(b, words(lockSeqid)...), cl)

	return append(b, opaque([]byte(owner))...)
}

// lockExist4 is LOCK of a range of type typ by the lock owner whose lock
// stateid is sid, at its seqid.
func lockExist4(typ uint32, off, length uint64, sid []byte, seqid uint32) []byte {
	b := appendHyper(appendHyper(words(opLock, typ, 0), off), length)
	return append(append(append(b, words(0)...), sid...), words(seqid)...)
}

// lockt4 is LOCKT of a range of type typ for lock owner owner of client cl
// (RFC 7530 section 16.11).
func lockt4(typ uint32, off, length, cl uint64, owner string) []byte {
	b := appendHyper(appendHyper(appendHyper(words(opLockT, typ), off), length), cl)
	return append(b, opaque([]byte(owner))...)
}

// locku4 is LOCKU of a range of type typ under the lock stateid sid at the
// lock owner's seqid (RFC 7530 section 16.12).
func locku4(typ, seqid uint32, sid []byte, off, length uint64) []byte {
	b := append(words(opLockU, typ, seqid), sid...)
	return appendHyper(appendHyper(b, off), length)
}

// read4 is READ of count bytes from off under the stateid sid.
func read4(sid []byte, off uint64, count uint32) []byte {
	return append(appendHyper(append(words(codeRead), sid...), off), words(count)...)
}

// write4 is a FILE_SYNC4 WRITE of data at off under the stateid sid.
func write4(sid []byte, off uint64, data []byte) []byte {
	b := appendHyper(append(words(opWrite), sid...), off)
	return append(append(b, words(fileSync4)...), opaque(data)...)
}

// setSize4 is SETATTR of size to size under the stateid sid: a bitmap4 of
// one word holding FATTR4_SIZE, and its value.
func setSize4(sid []byte, size uint64) []byte {
	b := append(append(words(codeSetAttr), sid...), words(1, 1<<fattr4Size)...)
	return append(b, opaque(appendHyper(nil, size))...)
}

// testStateid4 is TEST_STATEID of the stateids sids (RFC 8881 section 18.48).
func testStateid4(sids ...[]byte) []byte {
	b := words(opTestStateid, uint32(len(sids)))
	for _, sid := range sids {
		b = append(b, sid...)
	}

	return b
}

// freeStateid4 is FREE_STATEID of sid (RFC 8881 section 18.38).
func freeStateid4(sid []byte) []byte {
	return append(words(opFreeStateid), sid...)
}

// renew4 is RENEW of client cl (RFC 7530 section 16.29).
func renew4(cl uint64) []byte {
	return appendHyper(words(opRenew), cl)
}

// destroySession4 is DESTROY_SESSION of sess (RFC 8881 section 18.37).
func destroySession4(sess protocol.SessionID) []byte {
	return append(words(opDestroySession), sess[:]...)
}

// destroyClientID4 is DESTROY_CLIENTID of client cl (RFC 8881 section 18.50).
func destroyClientID4(cl uint64) []byte {
	return appendHyper(words(opDestroyClientID), cl)
}

// getFH4 is GETFH (RFC 7530 section 16.8).
var getFH4 = words(codeGetFH)

// opened opens name in the share's root for owner of cl's client, asking
// access, and answers the open's stateid: at minor version 0 the new owner's
// OPEN at seqid 1, then its OPEN_CONFIRM at 2 through the handle GETFH
// answered, so the owner's next seqid is 3; at minor version 1 one OPEN.
func (cl *v4client) opened(name, owner string, access uint32) []byte {
	t := cl.n.t
	t.Helper()

	if cl.minor == 1 {
		r := cl.do(putFH(cl.n.mem.Store.Root), open4(0, access, cl.id, owner, false, name))
		r.want(t, "the OPEN of "+name, nfs4OK, nfs4OK)

		return r.stateid(t, 1)
	}

	r := cl.do(putFH(cl.n.mem.Store.Root), open4(1, access, cl.id, owner, false, name), getFH4)
	r.want(t, "the OPEN of "+name, nfs4OK, nfs4OK, nfs4OK)
	fh := (&xdrReader{t: t, b: r.body(2)}).opaque()

	c := cl.do(putFH(fh), openConfirm4(r.stateid(t, 1), 2))
	c.want(t, "the OPEN_CONFIRM of "+name, nfs4OK, nfs4OK)

	return c.stateid(t, 1)
}

// holder reads the LOCK4denied of a refused LOCK or LOCKT's result: the
// conflicting lock's client ID and owner.
func holder(t *testing.T, body []byte) (uint64, string) {
	t.Helper()

	r := &xdrReader{t: t, b: body}
	r.take(2*wire.XDRHyper + wire.XDRUnit) // offset, length, type
	cl := binary.BigEndian.Uint64(r.take(wire.XDRHyper))

	return cl, string(r.opaque())
}

// readBack is the data of a READ's result: its eof word, then the opaque.
func readBack(t *testing.T, body []byte) []byte {
	t.Helper()

	r := &xdrReader{t: t, b: body}
	r.word()

	return r.opaque()
}

// The open owner's replays of OPEN and of the LOCK that introduces a lock
// owner, and the lock owner's replay of its next LOCK, are each answered with
// the bytes first sent; that first LOCK advances its open owner's seqid, so
// the open owner's next request, a CLOSE at the seqid after it, is accepted
// once the lock owner's LOCKU has released its locks (RFC 21 sections 4.2 and
// 13, "§4.2 v4.0 owners (1 node)"; RFC 7530 sections 9.1.7 and 16.10.4).
// Catches a new lock owner's LOCK sequenced against the lock owner only, and a
// retransmission judged by the service instead of answered from the kept
// reply.
func TestTheV40OwnersOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", []byte("held")))
	root := putFH(n.mem.Store.Root)
	a := n.client40(plainUID, "owners", 1)

	// replayed sends ops twice, the second time as a retransmission, and fails
	// t unless the first is answered NFS4_OK for each and the second with the
	// same bytes.
	replayed := func(name string, ops ...[]byte) reply4 {
		t.Helper()

		first := a.do(ops...)
		first.want(t, name, nfs4OK, nfs4OK)

		if again := a.do(ops...); !bytes.Equal(again.raw, first.raw) {
			t.Errorf("%s retransmitted answered %x, want the first reply %x", name, again.raw, first.raw)
		}

		return first
	}

	opened := replayed("the OPEN of a new open owner", root, open4(1, shareAccessBoth, a.id, "oo", false, "f"))
	if rflags := binary.BigEndian.Uint32(opened.body(1)[stateidLen+changeInfo4:]); rflags&resultConfirm == 0 {
		t.Fatalf("the OPEN of a new open owner answered rflags %#x, want OPEN4_RESULT_CONFIRM", rflags)
	}

	confirmed := a.do(file, openConfirm4(opened.stateid(t, 1), 2))
	confirmed.want(t, "OPEN_CONFIRM at the owner's seqid 2", nfs4OK, nfs4OK)
	open := confirmed.stateid(t, 1)

	locked := replayed("the LOCK introducing a lock owner at the open owner's seqid 3", file,
		lockNew4(writeLock, 0, 10, 3, open, 0, a.id, "lo"))
	more := replayed("the lock owner's next LOCK at its seqid 1", file,
		lockExist4(writeLock, 20, 10, locked.stateid(t, 1), 1))

	a.do(file, locku4(writeLock, 2, more.stateid(t, 1), 0, lengthToEnd)).
		want(t, "the lock owner's LOCKU at its seqid 2", nfs4OK, nfs4OK)
	a.do(file, close4(4, open)).want(t, "the open owner's CLOSE at seqid 4, after the LOCK's 3", nfs4OK, nfs4OK)
}

// A client whose lease ran out on the service's clock is answered
// NFS4ERR_BAD_STATEID for a READ under its open's stateid, never
// NFS4ERR_STALE_CLIENTID: the stateid its client held is gone with it, and a
// stateid operation names no client the status could be about (RFC 21
// sections 5.1, 11.5 and 13, "§5.2 stateids (1 node)"). The same READ was
// served before the lease ran out.
func TestAnExpiredClientsStateidIsBadOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", []byte("held")))
	a := n.client40(plainUID, "expiring", 1)
	open := a.opened("f", "oo", shareAccessBoth)

	r := a.do(file, read4(open, 0, 64))
	r.want(t, "the READ under the open before the lease ran out", nfs4OK, nfs4OK)
	if got := readBack(t, r.body(1)); string(got) != "held" {
		t.Fatalf("the READ before the lease ran out read %q, want %q", got, "held")
	}

	leaseRunOut(t, n.mem)

	a.do(file, read4(open, 0, 64)).want(t, "the READ under an expired client's open", nfs4OK, nfs4ErrBadStateid)
}

// A stateid the node never issued, its type tag, grace instance and shard
// those of an open it did issue under the shard's current instance and only
// its random bits other, is answered NFS4ERR_BAD_STATEID by READ over NFSv4.0
// and over NFSv4.1, never NFS4ERR_STALE_STATEID, while the open it was made
// from is served (RFC 21 sections 5.2 rule 1 and 13, "§5.2 stateids (1
// node)"). Catches a miss under the current grace instance answered as state
// lost, which sends a client into a reclaim it has nothing to reclaim with.
func TestAStateidNeverIssuedIsBadOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", []byte("held")))

	for _, cl := range []*v4client{n.client40(plainUID, "forger", 1), n.client41(plainUID, "forger41", 2, fewOps)} {
		open := cl.opened("f", "oo", shareAccessBoth)
		cl.do(file, read4(open, 0, 64)).want(t, "the READ under the open issued", nfs4OK, nfs4OK)

		forged := bytes.Clone(open)
		for i := otherTokenAt; i < stateidLen; i++ {
			forged[i] ^= 0xff
		}

		cl.do(file, read4(forged, 0, 64)).want(t, "the READ under a stateid never issued", nfs4OK, nfs4ErrBadStateid)
	}
}

// A share removed while an NFSv4.1 client holds opens in it leaves their
// stateids NFS4ERR_BAD_STATEID to TEST_STATEID and to FREE_STATEID, and no
// SEQUENCE after the removal, the one that leads each and the client's next
// alone, sets a revoked-state flag, so the client is sent into no loop of
// TEST_STATEID over state nothing can free (RFC 21 sections 5.2 and 13, "§5.2
// stateids (1 node)"; RFC 8881 section 18.46.3). Before the removal both
// stateids test NFS4_OK.
func TestARemovedSharesStateidsAreBadOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	share, root := n.mem.AddShare(t, "gone", "/gone")

	for _, name := range []string{"f", "g"} {
		if _, err := n.mem.Create(t.Context(), n.mem.Admin(), root, []byte(name),
			vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o666)}); err != nil {
			t.Fatal(err)
		}
	}

	// plainUID is the share's administrator, the one principal AddShare grants.
	c := n.client41(plainUID, "remover", 1, fewOps)
	var sids [][]byte
	for _, name := range []string{"f", "g"} {
		r := c.do(putFH(root), open4(0, shareAccessBoth, c.id, "oo", false, name))
		r.want(t, "the OPEN of "+name+" in the share", nfs4OK, nfs4OK)
		sids = append(sids, r.stateid(t, 1))
	}

	tested := func(name string, want uint32) {
		t.Helper()

		r := c.do(testStateid4(sids...))
		r.want(t, name, nfs4OK)

		codes := (&xdrReader{t: t, b: r.body(0)})
		if count := codes.word(); count != uint32(len(sids)) {
			t.Fatalf("%s answered %d statuses, want %d", name, count, len(sids))
		}

		for i := range sids {
			if got := codes.word(); got != want {
				t.Errorf("%s answered stateid %d %d, want %d", name, i, got, want)
			}
		}

		if r.flags&seqRevoked != 0 {
			t.Errorf("the SEQUENCE leading %s set the status flags %#x, want no revoked-state flag", name, r.flags)
		}
	}

	tested("TEST_STATEID before the removal", nfs4OK)
	n.mem.RemoveShare(t, share)

	// Half a lease is past the interval a client's SEQUENCEs renew at and
	// within its lease, so the next SEQUENCE renews and its flags read the
	// status the removal left (RFC 14 section 4.1).
	n.mem.Clock.Advance(leaseFor / 2)
	tested("TEST_STATEID after the removal", nfs4ErrBadStateid)

	for i, sid := range sids {
		r := c.do(freeStateid4(sid))
		r.want(t, "FREE_STATEID of a removed share's stateid", nfs4ErrBadStateid)

		if r.flags&seqRevoked != 0 {
			t.Errorf("the SEQUENCE leading FREE_STATEID %d set the status flags %#x, want no revoked-state flag", i, r.flags)
		}
	}

	if r := c.do(); r.flags&seqRevoked != 0 {
		t.Errorf("the client's next SEQUENCE set the status flags %#x, want no revoked-state flag", r.flags)
	}
}

// Over NFSv4.0, a LOCK that introduces a lock owner of one client while
// quoting another client's open stateid is NFS4ERR_BAD_STATEID, though both
// clients are one principal: the stateid is checked against the client its
// lock owner names, not the principal (RFC 21 sections 5.2 rule 4 and 13,
// "§5.2 v4.0 stateids"). It sends the other client's open owner's next
// seqid, and leaves that client's lock held, as a LOCKT naming the holder
// shows, and its open owner's sequence where it was, as its next LOCK at
// that seqid is accepted. Catches a success, and NFS4ERR_ACCESS as if the
// stateid were checked against the principal.
func TestALockQuotingAnotherClientsOpenIsBadOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	n.user("alice", aliceUID)
	file := putFH(n.file("f", []byte("held")))
	a := n.client40(aliceUID, "a", 1)
	b := n.client40(aliceUID, "b", 2)

	open := a.opened("f", "oo", shareAccessBoth)
	a.do(file, lockNew4(writeLock, 0, 10, 3, open, 0, a.id, "la")).
		want(t, "a's LOCK at its open owner's seqid 3", nfs4OK, nfs4OK)

	b.do(file, lockNew4(writeLock, 20, 10, 4, open, 0, b.id, "lb")).
		want(t, "b's LOCK quoting a's open stateid", nfs4OK, nfs4ErrBadStateid)

	r := b.do(file, lockt4(writeLock, 0, 10, b.id, "lb"))
	r.want(t, "b's LOCKT of a's range", nfs4OK, nfs4ErrDenied)
	if cl, owner := holder(t, r.body(1)); cl != a.id || owner != "la" {
		t.Errorf("b's LOCKT named the holder %d %q, want a's lock owner %d %q", cl, owner, a.id, "la")
	}

	a.do(file, lockNew4(writeLock, 20, 10, 4, open, 0, a.id, "la2")).
		want(t, "a's next LOCK at its open owner's seqid 4", nfs4OK, nfs4OK)
}

// Over NFSv4.0, READ, WRITE and SETATTR of size quoting alice's open stateid
// with mallory's credential are each NFS4ERR_ACCESS, though the file's mode
// and the share let mallory read and write it on his own, and the file is left
// as it was: alice's READ under her open reads its bytes whole (RFC 21
// sections 5.2 rule 5 and 13, "§5.2 v4.0 stateids", over AUTH_SYS as two
// principals). Catches NFSv4.0 I/O authorised by the stateid alone.
func TestIOUnderAnotherPrincipalsOpenIsAccessOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	n.user("alice", aliceUID)
	n.user("mallory", malloryUID)
	file := putFH(n.file("f", []byte("held")))
	a := n.client40(aliceUID, "alice", 1)
	open := a.opened("f", "oo", shareAccessBoth)
	m := n.conn(malloryUID, 0)

	r := m.do(file, read4(make([]byte, stateidLen), 0, 64))
	r.want(t, "mallory's READ under the anonymous stateid", nfs4OK, nfs4OK)

	for _, op := range []struct {
		name string
		args []byte
	}{
		{"READ", read4(open, 0, 64)},
		{"WRITE", write4(open, 0, []byte("gone"))},
		{"SETATTR of size", setSize4(open, 0)},
	} {
		m.do(file, op.args).want(t, "mallory's "+op.name+" under alice's open", nfs4OK, nfs4ErrAccess)
	}

	r = a.do(file, read4(open, 0, 64))
	r.want(t, "alice's READ under her open", nfs4OK, nfs4OK)
	if got := readBack(t, r.body(1)); string(got) != "held" {
		t.Errorf("after mallory's refusals the file holds %q, want %q", got, "held")
	}
}

// otherTagBits is how many low bits of other's byte 0 its type tag takes, the
// grace instance's low bits above them (RFC 21 section 5.2 rule 1).
const otherTagBits = 3

// quoteRef is the stateid4 a client quotes for ref, spelled by hand from RFC
// 21 section 5.2's layout rather than by the codec under test: the seqid, then
// other's byte 0 of tag and grace instance, the shard's three bytes and the
// random bits, each big-endian.
func quoteRef(ref vfs.StateRef) []byte {
	b := make([]byte, stateidLen)
	binary.BigEndian.PutUint32(b, ref.Seq)
	binary.BigEndian.PutUint32(b[otherAt:], uint32(ref.Shard))
	b[otherAt] = byte(ref.Type) | ref.Instance<<otherTagBits
	binary.BigEndian.PutUint64(b[otherTokenAt:], ref.Token)

	return b
}

// delegate grants c's client a write delegation of h through the service, as
// an OPEN of uid's on c's session asking one would, and answers the
// delegation's stateid as the client quotes it. OPEN offers no delegation
// yet, so the service is asked directly, with the call the adapter makes for
// that OPEN: AUTH_SYS's claims, from the loopback address, on c's session.
func (n *stateNode) delegate(c *v4client, h vfs.Handle, uid uint32) []byte {
	n.t.Helper()

	sess, ok := n.reg.Get(c.sess)
	if !ok {
		n.t.Fatal("the node holds no session of the client to delegate to")
	}

	call := vfs.Call{
		Identity: vfs.Identity{
			Proof: vfs.ProofClaimed, Protection: vfs.ProtectionNone,
			Claims: vfs.Claims{UID: uid, GID: uid}, Client: netip.AddrFrom4([4]byte{127, 0, 0, 1}),
		},
		Caps: vfs.NFSv4Caps, Client: sess.Client, Session: sess.Ref,
	}

	r, err := n.mem.Open(n.t.Context(), call, vfs.OpenRequest{
		H: h, Disposition: vfs.OpenExisting, Access: vfs.ReadData | vfs.WriteData,
		Want: vfs.GrantRead | vfs.GrantWrite, Owner: vfs.LockOwner{Client: sess.Client, Name: []byte("od")},
	})
	if err != nil || r.Grant == nil {
		n.t.Fatalf("an open asking a write delegation answered %+v, %v", r.Grant, err)
	}

	ref := vfs.Delegated(r.Grant.ID, h).State
	ref.Seq = 1

	return quoteRef(ref)
}

// An NFSv4.1 client's open, lock and delegation stateids quoted over NFSv4.0
// by the same principal are each NFS4ERR_BAD_STATEID: READ, WRITE and SETATTR
// under the open, its CLOSE, a LOCK introducing a lock owner of the NFSv4.1
// client under it, LOCKU of the lock, and READ and WRITE under the
// delegation. Its state is left intact: TEST_STATEID finds all three, a
// LOCKT names its lock owner as the holder, its READ under the open reads the
// file whole and its WRITE under the delegation is served (RFC 21 sections
// 5.2 rules 5 and 6 and 13, "§5.2 v4.0 stateids"). Catches state made on a
// session served to a client that names no session.
func TestAnNFSv41ClientsStateQuotedOverNFSv40IsBadOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	n.user("alice", aliceUID)
	file := putFH(n.file("f", []byte("held")))
	g := n.file("g", []byte("held"))
	c := n.client41(aliceUID, "c41", 1, fewOps)

	open := c.opened("f", "oo", shareAccessBoth)
	r := c.do(file, lockNew4(writeLock, 0, 10, 0, open, 0, c.id, "lc"))
	r.want(t, "the NFSv4.1 client's LOCK", nfs4OK, nfs4OK)
	lock := r.stateid(t, 1)
	deleg := n.delegate(c, g, aliceUID)

	v40 := n.client40(aliceUID, "c40", 2)
	for _, op := range []struct {
		name     string
		fh, args []byte
	}{
		{"READ under the open", file, read4(open, 0, 64)},
		{"WRITE under the open", file, write4(open, 0, []byte("gone"))},
		{"SETATTR of size under the open", file, setSize4(open, 0)},
		{"CLOSE of the open", file, close4(1, open)},
		{"a LOCK introducing a lock owner of the NFSv4.1 client", file, lockNew4(writeLock, 20, 10, 1, open, 0, c.id, "lx")},
		{"LOCKU of the lock", file, locku4(writeLock, 1, lock, 0, 10)},
		{"READ under the delegation", putFH(g), read4(deleg, 0, 64)},
		{"WRITE under the delegation", putFH(g), write4(deleg, 0, []byte("gone"))},
	} {
		v40.do(op.fh, op.args).want(t, op.name+" over NFSv4.0", nfs4OK, nfs4ErrBadStateid)
	}

	r = c.do(testStateid4(open, lock, deleg))
	r.want(t, "TEST_STATEID of the NFSv4.1 client's state", nfs4OK)
	if got, want := r.body(0), words(3, nfs4OK, nfs4OK, nfs4OK); !bytes.Equal(got, want) {
		t.Errorf("TEST_STATEID of the open, lock and delegation answered %x, want %x", got, want)
	}

	r = v40.do(file, lockt4(writeLock, 0, 10, v40.id, "lt"))
	r.want(t, "a LOCKT of the NFSv4.1 client's range", nfs4OK, nfs4ErrDenied)
	if cl, owner := holder(t, r.body(1)); cl != c.id || owner != "lc" {
		t.Errorf("the LOCKT named the holder %d %q, want the NFSv4.1 client's %d %q", cl, owner, c.id, "lc")
	}

	r = c.do(file, read4(open, 0, 64))
	r.want(t, "the NFSv4.1 client's READ under its open", nfs4OK, nfs4OK)
	if got := readBack(t, r.body(1)); string(got) != "held" {
		t.Errorf("after the refusals the file holds %q, want %q", got, "held")
	}

	c.do(putFH(g), write4(deleg, 0, []byte("kept"))).
		want(t, "the NFSv4.1 client's WRITE under its delegation", nfs4OK, nfs4OK)
}

// compoundCap is the most operations a COMPOUND carries (RFC 21 section 11.5),
// so the most a session's fore channel is granted.
const compoundCap = 128

// risesWithOrder reports whether vs never falls and does not stay the same:
// a field that grows with the order its state was made.
func risesWithOrder(vs []uint64) bool {
	rose := false
	for i := 1; i < len(vs); i++ {
		if vs[i] < vs[i-1] {
			return false
		}

		rose = rose || vs[i] > vs[i-1]
	}

	return rose
}

// Ten thousand files opened by one NFSv4.1 client, each creating its file, a
// hundred to a directory so no directory's scan grows with the count, answer
// stateids no two of whose others share their random bits, each of the 64
// random bits set in close to half of them, and no field of them, the tag and
// grace instance, the shard and the random bits, rising with the order of the
// opens (RFC 21 sections 5.2 rule 2 and 13, "§5.2 unguessable other"; RFC 14
// section 2.11). Catches an other built from a counter. A fair bit lies
// within 40 standard deviations of half in a window of 30% to 70%, so the
// bound fails only a bit that is not drawn. The client's lease is run out at
// the end and the service's record emptied, so the state the opens made is
// not held through the leak check.
func TestTenThousandOpensShareNoRandomBitsOverLoopback(t *testing.T) {
	const (
		opens       = 10_000
		dirs        = 100
		perCompound = (compoundCap - 1) / 2 // SEQUENCE, then a PUTFH and an OPEN per open
		bitFloor    = opens * 3 / 10
		bitCeiling  = opens * 7 / 10
	)

	n := newStateNode(t, only4)
	var parents [][]byte
	for i := range dirs {
		parents = append(parents, putFH(n.dir("d"+strconv.Itoa(i))))
	}

	c := n.client41(plainUID, "opener", 1, compoundCap)

	others := make([][]byte, 0, opens)
	for len(others) < opens {
		var ops [][]byte
		for k := len(others); k < opens && len(ops) < 2*perCompound; k++ {
			ops = append(ops, parents[k%dirs], open4(0, shareAccessBoth, c.id, "oo", true, "f"+strconv.Itoa(k)))
		}

		r := c.do(ops...)
		want := make([]uint32, len(ops))
		r.want(t, "a COMPOUND of OPENs", want...)

		for i := 1; i < len(ops); i += 2 {
			others = append(others, r.stateid(t, i)[otherAt:])
		}
	}

	seen := make(map[string]int, opens)
	var tags, shards, tokens []uint64
	var ones [tokenBits]int

	for i, other := range others {
		token := other[otherTokenAt-otherAt:]
		if j, dup := seen[string(token)]; dup {
			t.Fatalf("opens %d and %d share the random bits %x", j, i, token)
		}

		seen[string(token)] = i
		tags = append(tags, uint64(other[0]))
		shards = append(shards, uint64(binary.BigEndian.Uint32(other)&(1<<(8*(otherTokenAt-otherShardAt))-1)))

		v := binary.BigEndian.Uint64(token)
		tokens = append(tokens, v)

		for bit := range tokenBits {
			ones[bit] += int(v >> bit & 1)
		}
	}

	for bit, n := range ones {
		if n < bitFloor || n > bitCeiling {
			t.Errorf("random bit %d is set in %d of %d opens, want between %d and %d", bit, n, opens, bitFloor, bitCeiling)
		}
	}

	for _, f := range []struct {
		name string
		vs   []uint64
	}{{"the tag and grace instance", tags}, {"the shard", shards}, {"the random bits", tokens}} {
		if risesWithOrder(f.vs) {
			t.Errorf("%s of other rise with the order of the opens", f.name)
		}
	}

	leaseRunOut(t, n.mem)
	n.mem.Reset()
}

// A client whose lease runs out with nothing in conflict keeps nothing: once
// the lease has run out on the service's clock, before any other client asks
// for its range, its READ under its lock stateid is NFS4ERR_BAD_STATEID and
// its RENEW NFS4ERR_STALE_CLIENTID, its state and its client ID released at
// once, and a client made after takes the range another client's LOCKT found
// held before (RFC 21 sections 5.1 and 13, "§5.1 no courtesy"). Catches a
// lease's end that keeps a client's state until a conflict revokes it, or
// revives the client at its next request.
func TestNoCourtesyForAnExpiredClientOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", nil))
	a := n.client40(plainUID, "holder", 1)
	open := a.opened("f", "oo", shareAccessBoth)
	r := a.do(file, lockNew4(writeLock, 0, 10, 3, open, 0, a.id, "la"))
	r.want(t, "the holder's LOCK", nfs4OK, nfs4OK)
	lock := r.stateid(t, 1)

	b := n.client40(plainUID, "tester", 2)
	b.do(file, lockt4(writeLock, 0, 10, b.id, "lb")).want(t, "a LOCKT of the held range", nfs4OK, nfs4ErrDenied)

	leaseRunOut(t, n.mem)

	a.do(file, read4(lock, 0, 4)).want(t, "the expired holder's READ under its lock", nfs4OK, nfs4ErrBadStateid)
	a.do(renew4(a.id)).want(t, "the expired holder's RENEW", nfs4StaleClient)

	c := n.client40(plainUID, "taker", 3)
	taken := c.opened("f", "oo", shareAccessBoth)
	c.do(file, lockNew4(writeLock, 0, 10, 3, taken, 0, c.id, "lc")).
		want(t, "a new client's LOCK of the expired client's range", nfs4OK, nfs4OK)
}

// An NFSv4.1 client holding an open ends its session with DESTROY_SESSION, and
// its DESTROY_CLIENTID is then NFS4ERR_CLIENTID_BUSY, the open intact: under a
// new session its READ under the open reads the file. Once the open is closed
// the client ends that session and its DESTROY_CLIENTID succeeds (RFC 21
// sections 5.1 and 13, "§5.1 destroy (1 node)"; RFC 8881 section 18.50.3).
// Catches state released to make DESTROY_CLIENTID succeed.
func TestDestroyClientIDOfAClientHoldingAnOpenIsBusyOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", []byte("held")))
	c := n.client41(plainUID, "destroyer", 1, fewOps)
	open := c.opened("f", "oo", shareAccessBoth|wantNoDeleg) // a delegation would keep it busy

	c.lone(destroySession4(c.sess)).want(t, "DESTROY_SESSION", nfs4OK)
	c.lone(destroyClientID4(c.id)).want(t, "DESTROY_CLIENTID of a client holding an open", nfs4ErrClientIDBusy)

	c.createSession(c.next, fewOps)
	r := c.do(file, read4(open, 0, 64))
	r.want(t, "the READ under the open after the refused destroy", nfs4OK, nfs4OK)
	if got := readBack(t, r.body(1)); string(got) != "held" {
		t.Errorf("the READ after the refused destroy read %q, want %q", got, "held")
	}

	c.do(file, close4(0, open)).want(t, "the CLOSE of the open", nfs4OK, nfs4OK)
	c.lone(destroySession4(c.sess)).want(t, "DESTROY_SESSION after the CLOSE", nfs4OK)
	c.lone(destroyClientID4(c.id)).want(t, "DESTROY_CLIENTID of a client holding nothing", nfs4OK)
}

// An NFSv4.0 client holding a lock reboots: its SETCLIENTID under a new boot
// verifier answers a new client ID, and before that is confirmed a RENEW of
// the old client ID succeeds and the lock is still held, as another client's
// LOCKT naming it shows. The confirm then releases the old client ID's state:
// the LOCKT finds the range free, and the old client ID's RENEW is
// NFS4ERR_STALE_CLIENTID (RFC 21 section 13, "§3.3 reboot racing renew (1
// node)"; RFC 7530 section 16.33.5).
func TestARebootRacingARenewOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", nil))
	a := n.client40(plainUID, "racer", 1)
	open := a.opened("f", "oo", shareAccessBoth)
	a.do(file, lockNew4(writeLock, 0, 10, 3, open, 0, a.id, "la")).want(t, "the racer's LOCK", nfs4OK, nfs4OK)
	b := n.client40(plainUID, "watcher", 9)

	rebooted := n.conn(plainUID, 0)
	id, confirm := rebooted.setClientID("racer", 2)
	if id == a.id {
		t.Fatalf("SETCLIENTID under a new boot verifier answered the old client ID %d, want a new one", id)
	}

	a.do(renew4(a.id)).want(t, "RENEW of the old client ID before the confirm", nfs4OK)

	r := b.do(file, lockt4(writeLock, 0, 10, b.id, "lb"))
	r.want(t, "a LOCKT of the racer's range before the confirm", nfs4OK, nfs4ErrDenied)
	if cl, owner := holder(t, r.body(1)); cl != a.id || owner != "la" {
		t.Errorf("the LOCKT before the confirm named the holder %d %q, want the old client's %d %q", cl, owner, a.id, "la")
	}

	rebooted.do(setClientIDConfirm4(id, confirm)).want(t, "SETCLIENTID_CONFIRM of the new client ID", nfs4OK)

	b.do(file, lockt4(writeLock, 0, 10, b.id, "lb")).want(t, "a LOCKT of the racer's range after the confirm", nfs4OK, nfs4OK)
	a.do(renew4(a.id)).want(t, "RENEW of the old client ID after the confirm", nfs4StaleClient)
}

// An NFSv4.1 client holding a lock reboots and sends EXCHANGE_ID under a new
// boot verifier but no CREATE_SESSION: its old client ID still holds the lock,
// as another client's LOCKT naming it shows. The new client ID's
// CREATE_SESSION confirms it and releases the old one's state, the LOCKT then
// finding the range free (RFC 21 sections 3.5 and 13, "§3.5 confirm"; RFC 8881
// section 18.35.4). Catches a client ID that acts before it is confirmed.
func TestARebootedClientsLockIsHeldUntilItsConfirmOverLoopback(t *testing.T) {
	n := newStateNode(t, only4)
	file := putFH(n.file("f", nil))
	x := n.client41(plainUID, "rebooter", 1, fewOps)
	open := x.opened("f", "oo", shareAccessBoth)
	x.do(file, lockNew4(writeLock, 0, 10, 0, open, 0, x.id, "lx")).want(t, "the rebooter's LOCK", nfs4OK, nfs4OK)
	y := n.client40(plainUID, "watcher", 9)

	rebooted := n.conn(plainUID, 1)
	id, seq := rebooted.exchangeID("rebooter", 2)
	if id == x.id {
		t.Fatalf("EXCHANGE_ID under a new boot verifier answered the old client ID %d, want a new one", id)
	}

	r := y.do(file, lockt4(writeLock, 0, 10, y.id, "ly"))
	r.want(t, "a LOCKT of the rebooter's range before CREATE_SESSION", nfs4OK, nfs4ErrDenied)
	if cl, owner := holder(t, r.body(1)); cl != x.id || owner != "lx" {
		t.Errorf("the LOCKT before CREATE_SESSION named the holder %d %q, want the old client's %d %q", cl, owner, x.id, "lx")
	}

	rebooted.id = id
	rebooted.createSession(seq, fewOps)

	y.do(file, lockt4(writeLock, 0, 10, y.id, "ly")).want(t, "a LOCKT of the rebooter's range after CREATE_SESSION", nfs4OK, nfs4OK)
}

// The NFSv3 procedures the read-only marker's row sends beside procRead and
// procRemove (RFC 1813 section 3), its status, and the attributes a
// post_op_attr carries.
const (
	nfs3SetAttr = 2
	nfs3Access  = 4
	nfs3Write   = 7
	nfs3Mkdir   = 9
	nfs3Rmdir   = 13
	nfs3Rename  = 14

	nfs3OK       = 0  // NFS3_OK
	nfs3ErrAcces = 13 // NFS3ERR_ACCES
	nfs3FileSync = 2  // FILE_SYNC

	// fattr3Len is fattr3's width: type, mode, nlink, uid and gid, then size,
	// used, rdev's two words, fsid, fileid, and three nfstime3 of two words.
	fattr3Len = 5*wire.XDRUnit + 2*wire.XDRHyper + 2*wire.XDRUnit + 2*wire.XDRHyper + 3*2*wire.XDRUnit
)

// The ACCESS bits the marker's row asks, NFSv3's and NFSv4's alike (RFC 1813
// section 3.3.4, RFC 7530 section 16.1).
const (
	accessRead   = 0x1
	accessModify = 0x4
	accessExtend = 0x8
)

// markerSide is one protocol's half of the read-only marker's row: each step
// sent over the wire on the side's file and its empty directory, both in a
// directory every caller may change, answering the step's status, which ok
// and refused name in the side's protocol. openWrite is nil for NFSv3.
type markerSide struct {
	name                                             string
	ok, refused                                      uint32
	write, setSize, openWrite, remove, rmdir, rename func() uint32
	unrename, mkdir, rmChild                         func() uint32
	read                                             func() (uint32, []byte)
	access                                           func() (status, granted uint32)
}

// outcome fails t unless r carries n results, all but the last NFS4_OK, and
// answers the last one's status.
func (r reply4) outcome(t *testing.T, name string, n int) uint32 {
	t.Helper()

	if len(r.res) != n {
		t.Fatalf("%s answered %d results, want %d", name, len(r.res), n)
	}

	for _, res := range r.res[:n-1] {
		if res.status != nfs4OK {
			t.Fatalf("%s answered operation %d %d before its last, want NFS4_OK", name, res.op, res.status)
		}
	}

	return r.res[n-1].status
}

// v4Marker is the NFSv4.1 half of the marker's row, through client c, on the
// file f and directory d called file and dir in parent.
func v4Marker(t *testing.T, c *v4client, parent vfs.Handle, file, dir string, f, d vfs.Handle) markerSide {
	root, anon := putFH(parent), make([]byte, stateidLen)
	step := func(name string, ops ...[]byte) func() uint32 {
		return func() uint32 {
			t.Helper()
			return c.do(ops...).outcome(t, "NFSv4 "+name, len(ops))
		}
	}

	return markerSide{
		name:    "NFSv4",
		ok:      nfs4OK,
		refused: nfs4ErrAccess,
		write:   step("WRITE", putFH(f), write4(anon, 0, []byte("w"))),
		setSize: step("SETATTR of size", putFH(f), setSize4(anon, 2)),
		openWrite: func() uint32 {
			t.Helper()

			r := c.do(root, open4(0, shareAccessWrite, c.id, "ow", false, file))
			st := r.outcome(t, "NFSv4 OPEN for write", 2)
			if st == nfs4OK {
				c.do(putFH(f), close4(0, r.stateid(t, 1))).want(t, "the CLOSE of the OPEN for write", nfs4OK, nfs4OK)
			}

			return st
		},
		remove:   step("REMOVE of the file", root, remove4(file)),
		rmdir:    step("REMOVE of the directory", root, remove4(dir)),
		rename:   step("RENAME of the file", root, words(opSaveFH), root, rename4(file, file+"b")),
		unrename: step("RENAME of the file back", root, words(opSaveFH), root, rename4(file+"b", file)),
		mkdir:    step("CREATE in the directory", putFH(d), mkdir4("sub")),
		rmChild:  step("REMOVE in the directory", putFH(d), remove4("sub")),
		read: func() (uint32, []byte) {
			t.Helper()

			r := c.do(putFH(f), read4(anon, 0, 64))
			if st := r.outcome(t, "NFSv4 READ", 2); st != nfs4OK {
				return st, nil
			}

			return nfs4OK, readBack(t, r.body(1))
		},
		access: func() (uint32, uint32) {
			t.Helper()

			r := c.do(putFH(f), words(opAccess, accessRead|accessModify|accessExtend))
			if st := r.outcome(t, "NFSv4 ACCESS", 2); st != nfs4OK {
				return st, 0
			}

			return nfs4OK, binary.BigEndian.Uint32(r.body(1)[wire.XDRUnit:])
		},
	}
}

// v3Marker is the NFSv3 half of the marker's row, as uid over c's connection,
// on the file f and directory d called file and dir in parent.
func v3Marker(t *testing.T, c *nfsclient.Client, uid uint32, parent vfs.Handle, file, dir string, f, d vfs.Handle) markerSide {
	where := func(h vfs.Handle, name string) []byte {
		return append(opaque(h), opaque([]byte(name))...)
	}
	send := func(name string, proc uint32, args []byte) *xdrReader {
		t.Helper()

		rep, err := c.Do(within(t), nfsclient.Call{Prog: progNFS, Vers: 3, Proc: proc, Cred: nfsclient.AuthSys(uid, uid), Args: args})
		if err != nil || rep.Denied || rep.Stat != 0 {
			t.Fatalf("NFSv3 %s was answered %+v, %v; want an accepted success", name, rep, err)
		}

		return &xdrReader{t: t, b: rep.Body}
	}
	step := func(name string, proc uint32, args []byte) func() uint32 {
		return func() uint32 {
			t.Helper()
			return send(name, proc, args).word()
		}
	}
	// postOp reads past a post_op_attr.
	postOp := func(r *xdrReader) {
		if r.word() != 0 {
			r.take(fattr3Len)
		}
	}
	root := parent

	write := appendHyper(opaque(f), 0)
	write = append(append(write, words(1, nfs3FileSync)...), opaque([]byte("w"))...)
	setSize := append(opaque(f), words(0, 0, 0, 1)...)           // mode, uid and gid unset, size set
	setSize = append(appendHyper(setSize, 2), words(0, 0, 0)...) // atime and mtime unchanged, no guard

	return markerSide{
		name:     "NFSv3",
		ok:       nfs3OK,
		refused:  nfs3ErrAcces,
		write:    step("WRITE", nfs3Write, write),
		setSize:  step("SETATTR of size", nfs3SetAttr, setSize),
		remove:   step("REMOVE of the file", procRemove, where(root, file)),
		rmdir:    step("RMDIR of the directory", nfs3Rmdir, where(root, dir)),
		rename:   step("RENAME of the file", nfs3Rename, append(where(root, file), where(root, file+"b")...)),
		unrename: step("RENAME of the file back", nfs3Rename, append(where(root, file+"b"), where(root, file)...)),
		mkdir:    step("MKDIR in the directory", nfs3Mkdir, append(where(d, "sub"), words(0, 0, 0, 0, 0, 0)...)),
		rmChild:  step("RMDIR in the directory", nfs3Rmdir, where(d, "sub")),
		read: func() (uint32, []byte) {
			t.Helper()

			r := send("READ", procRead, append(appendHyper(opaque(f), 0), words(64)...))
			if st := r.word(); st != nfs3OK {
				return st, nil
			}

			postOp(r)
			r.take(2 * wire.XDRUnit) // count, eof

			return nfs3OK, r.opaque()
		},
		access: func() (uint32, uint32) {
			t.Helper()

			r := send("ACCESS", nfs3Access, append(opaque(f), words(accessRead|accessModify|accessExtend)...))
			if st := r.word(); st != nfs3OK {
				return st, 0
			}

			postOp(r)

			return nfs3OK, r.word()
		},
	}
}

// remove4 is REMOVE of name in the current directory (RFC 7530 section 16.27).
func remove4(name string) []byte {
	return append(words(opRemove), opaque([]byte(name))...)
}

// rename4 is RENAME of from in the saved directory to to in the current one
// (RFC 7530 section 16.28).
func rename4(from, to string) []byte {
	return append(append(words(opRename), opaque([]byte(from))...), opaque([]byte(to))...)
}

// mkdir4 is CREATE of a directory called name in the current directory, with
// no attributes (RFC 7530 section 16.4).
func mkdir4(name string) []byte {
	return append(append(words(opCreate, nf4Dir), opaque([]byte(name))...), words(0, 0)...)
}

// The read-only marker an SMB client sets on a file and on an empty directory,
// through the service as an SMB call sets it, refuses over NFSv3 and NFSv4 a
// WRITE, a SETATTR of size, a REMOVE of the file, an OPEN for write and an
// RMDIR of the directory, each NFS3ERR_ACCES or NFS4ERR_ACCESS; ACCESS reports
// READ without MODIFY or EXTEND, and READ, RENAME and a create in the
// directory succeed. Once the marker is cleared the same way, every refused
// step succeeds and ACCESS reports MODIFY and EXTEND (RFC 21 sections 11.3 and
// 13, "§11.3 read-only marker", on one node). Catches the marker enforced for
// SMB only, or answered as a read-only filesystem.
func TestTheReadOnlyMarkerOverLoopback(t *testing.T) {
	n := newStateNode(t, allVersions)
	c := n.client41(plainUID, "marker", 1, fewOps)

	smb := n.mem.Admin()
	smb.Caps = vfs.SMBCaps
	mark := func(a vfs.Attrs, hs ...vfs.Handle) {
		t.Helper()

		for _, h := range hs {
			if _, err := n.mem.SetAttr(t.Context(), smb, vfs.Target{H: h}, vfs.AttrChange{Attrs: a}); err != nil {
				t.Fatalf("an SMB SetAttr of the flags %#x: %v", a.Flags, err)
			}
		}
	}

	parent := n.dir("p")
	var sides []markerSide
	var marked []vfs.Handle
	for _, p := range []string{"4", "3"} {
		f := n.made(parent, "ro"+p, vfs.CreateRegular, []byte("held"))
		d := n.made(parent, "rod"+p, vfs.CreateDir, nil)
		marked = append(marked, f, d)

		if p == "4" {
			sides = append(sides, v4Marker(t, c, parent, "ro"+p, "rod"+p, f, d))
		} else {
			sides = append(sides, v3Marker(t, client(t, n.addr), plainUID, parent, "ro"+p, "rod"+p, f, d))
		}
	}

	mark(vfs.Attrs{}.WithFlags(vfs.FlagReadOnly), marked...)

	for _, s := range sides {
		refused := map[string]func() uint32{"WRITE": s.write, "SETATTR of size": s.setSize, "an OPEN for write": s.openWrite}
		for _, name := range []string{"WRITE", "SETATTR of size", "an OPEN for write"} {
			if step := refused[name]; step != nil {
				if st := step(); st != s.refused {
					t.Errorf("%s %s of the marked file answered %d, want ACCESS", s.name, name, st)
				}
			}
		}

		if st, granted := s.access(); st != s.ok || granted&accessRead == 0 || granted&(accessModify|accessExtend) != 0 {
			t.Errorf("%s ACCESS of the marked file answered %d granting %#x, want READ without MODIFY or EXTEND", s.name, st, granted)
		}

		if st, data := s.read(); st != s.ok || string(data) != "held" {
			t.Errorf("%s READ of the marked file answered %d reading %q, want %q", s.name, st, data, "held")
		}

		if st := s.rename(); st != s.ok {
			t.Errorf("%s RENAME of the marked file answered %d, want it served", s.name, st)
		} else if st := s.unrename(); st != s.ok {
			t.Errorf("%s RENAME of the marked file back answered %d, want it served", s.name, st)
		}

		if st := s.rmdir(); st != s.refused {
			t.Errorf("%s removal of the marked empty directory answered %d, want ACCESS", s.name, st)
		}

		if st := s.mkdir(); st != s.ok {
			t.Errorf("%s create in the marked directory answered %d, want it served", s.name, st)
		}

		if st := s.remove(); st != s.refused {
			t.Errorf("%s REMOVE of the marked file answered %d, want ACCESS", s.name, st)
		}
	}

	mark(vfs.Attrs{}.WithFlags(0), marked...)

	for _, s := range sides {
		if st, granted := s.access(); st != s.ok || granted&(accessModify|accessExtend) != accessModify|accessExtend {
			t.Errorf("%s ACCESS after the marker was cleared answered %d granting %#x, want MODIFY and EXTEND", s.name, st, granted)
		}

		for _, step := range []struct {
			name string
			run  func() uint32
		}{
			{"WRITE", s.write}, {"SETATTR of size", s.setSize}, {"an OPEN for write", s.openWrite},
			{"removal in the directory", s.rmChild}, {"removal of the empty directory", s.rmdir},
			{"REMOVE of the file", s.remove},
		} {
			if step.run == nil {
				continue
			}

			if st := step.run(); st != s.ok {
				t.Errorf("%s %s after the marker was cleared answered %d, want it served", s.name, step.name, st)
			}
		}
	}
}
