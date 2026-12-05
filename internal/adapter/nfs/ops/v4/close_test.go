package v4

import (
	"bytes"
	"encoding/binary"
	"math"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsharness"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// The codes of CLOSE, OPEN_CONFIRM and OPEN_DOWNGRADE and the status their
// tests read beside the other files', from RFC 7530 sections 13 and 16.
const (
	codeClose          = 4
	codeOpenConfirm    = 20
	codeOpenDowngrade  = 21
	statusAdminRevoked = 10047
)

// closeDue, confirmDue and downgradeDue are a CLOSE, an OPEN_CONFIRM and an
// OPEN_DOWNGRADE due their one Close, ConfirmOpen and Downgrade.
var (
	closeDue     = adaptertest.Expect{Call: vfs.OpClose}
	confirmDue   = adaptertest.Expect{Call: vfs.OpConfirmOpen}
	downgradeDue = adaptertest.Expect{Call: vfs.OpDowngrade}
)

// invalidQuoted is the special invalid stateid by hand, seqid all ones and
// other zero (RFC 8881 section 8.2.3); currentQuoted NFSv4.1's current
// stateid, seqid one and other zero.
var (
	invalidQuoted = append(words(math.MaxUint32), make([]byte, len(stateid4{}.Other))...)
	currentQuoted = append(words(1), make([]byte, len(stateid4{}.Other))...)
)

// anOpen is an open's stateid, quoted by hand, that no test's service holds.
var anOpen = quote(vfs.StateRef{Type: vfs.StateOpen, Token: 1, Seq: 1})

// The want value and want flag the share_access of OPEN_DOWNGRADE's tests
// carry, from RFC 8881 section 18.16.1.
const (
	wantAnyDeleg = 0x0300  // OPEN4_SHARE_ACCESS_WANT_ANY_DELEG
	wantSignal41 = 0x10000 // OPEN4_SHARE_ACCESS_WANT_SIGNAL_DELEG_WHEN_RESRC_AVAIL
)

// closeArgsOf is CLOSE4args by hand: seqid, then the stateid.
func closeArgsOf(seqid uint32, stateid []byte) []byte {
	return append(words(seqid), stateid...)
}

// confirmArgsOf is OPEN_CONFIRM4args by hand: the stateid, then seqid.
func confirmArgsOf(stateid []byte, seqid uint32) []byte {
	return append(bytes.Clone(stateid), words(seqid)...)
}

// downgradeArgsOf is OPEN_DOWNGRADE4args by hand: the stateid, seqid,
// share_access and share_deny.
func downgradeArgsOf(stateid []byte, seqid, access, deny uint32) []byte {
	return append(bytes.Clone(stateid), words(seqid, access, deny)...)
}

// stateidAs checks got is code's success, NFS4_OK then a stateid and
// nothing past it, and answers the stateid's bytes.
func stateidAs(t *testing.T, name string, code uint32, got []byte) []byte {
	t.Helper()
	head := opHead(code, statusOK)
	if len(got) != len(head)+stateidLen || !bytes.Equal(got[:len(head)], head) {
		t.Fatalf("%s: answered %x, want NFS4_OK and a stateid", name, got)
	}
	return got[len(head):]
}

// regularFile is a regular file of mode 0644 to create.
var regularFile = vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)}

// opened41 opens name in the share's root for access, denying nothing, with
// an NFSv4.1 OPEN as c's owner "oo", and answers the stateid it answered.
func opened41(t *testing.T, rn *adaptertest.Runner, c vfs.Call, name string, access uint32) []byte {
	t.Helper()

	return openedAny(
		t,
		"OPEN of "+name,
		member(
			t,
			rn,
			c,
			1,
			rn.Mem.Store.Root,
			codeOpen,
			openArgsOf(0, access, denyNone, 0, "oo", byName(name)),
			openDue,
		),
		flagPOSIX,
	)
}

// currentOf makes the stateid quoted r's current one, as a member before
// that returned it would.
func currentOf(t *testing.T, r *core.Request, quoted []byte) {
	t.Helper()
	var s stateid4
	if _, err := s.DecodeWire(quoted, 0); err != nil {
		t.Fatal(err)
	}
	cur := &r.State.(*protocol.State).Cur
	cur.Stateid, cur.HasStateid = protocol.Stateid(s), true
}

// An NFSv4.0 OPEN_CONFIRM and OPEN_DOWNGRADE each answer the open's stateid
// at the seqid the service returned, the other kept, and make it current on
// the open's file: read at the consumer, the stateid each replaced is
// NFS4ERR_OLD_STATEID to the CLOSE quoting it, a refusal that advances the
// owner, and the CLOSE quoting the last answered, at the next seqid, is
// served (RFC 7530 sections 9.1.4, 16.18 and 16.19, RFC 21 section 5.2 rule
// 3).
func TestAnNFSv40ConfirmAndDowngradeAnswerTheSeqidTheServiceReturned(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	cl := nfs40(t, rn, "c40")
	opened := openedAs(t, "OPEN at seqid 1", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(1, accessRead|accessWrite, denyNone, cl, "oo", byName("f")), openDue), flagConfirm|flagPOSIX)
	cp := newCompound(t, rn, rn.Mem.Admin(), 0)
	cp.state().Cur.FH = f
	confirmed := stateidAs(t, "OPEN_CONFIRM at seqid 2", codeOpenConfirm, nfsharness.Member(t, rn, cp.members, codeOpenConfirm, cp.r, confirmArgsOf(opened, 2), confirmDue))
	if cur := cp.state().Cur; !bytes.Equal(cur.FH, f) || !cur.HasStateid || !bytes.Equal(quoteCur(cur.Stateid), confirmed) {
		t.Errorf("OPEN_CONFIRM left %+v current, want %v with %x", cur, f, confirmed)
	}
	downgraded := stateidAs(t, "OPEN_DOWNGRADE at seqid 3", codeOpenDowngrade, member(t, rn, rn.Mem.Admin(), 0, f, codeOpenDowngrade, downgradeArgsOf(confirmed, 3, accessRead, denyNone), downgradeDue))
	for i, s := range [][]byte{opened, confirmed, downgraded} {
		if !bytes.Equal(s[wire.XDRUnit:], opened[wire.XDRUnit:]) {
			t.Errorf("stateid %d is %x, another open's than %x", i, s, opened)
		}
	}
	for i, s := range [][]byte{opened, confirmed} {
		if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(uint32(4+i), s), closeDue); !bytes.Equal(got, opHead(codeClose, statusOldStateid)) {
			t.Errorf("CLOSE of the replaced %x at seqid %d answered %x, want NFS4ERR_OLD_STATEID", s, 4+i, got)
		}
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(6, downgraded), closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE of the answered %x at seqid 6 answered %x, want NFS4_OK", downgraded, got)
	}
}

// An NFSv4.1 OPEN_DOWNGRADE, whose seqid is ignored, answers the open's
// stateid at the seqid the service returned: a READ quoting the stateid it
// replaced is NFS4ERR_OLD_STATEID, a WRITE quoting the one it answered
// NFS4ERR_ACCESS, the open now reading alone, and a CLOSE quoting it is
// served (RFC 8881 section 18.18).
func TestAnNFSv41DowngradeAnswersTheSeqidTheServiceReturned(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	c := onSession(t, rn, "c41", 1)
	was := opened41(t, rn, c, "f", accessRead|accessWrite)
	downgraded := stateidAs(t, "OPEN_DOWNGRADE", codeOpenDowngrade, member(t, rn, c, 1, f, codeOpenDowngrade, downgradeArgsOf(was, 9, accessRead, denyNone), downgradeDue))
	if got := member(t, rn, c, 1, f, codeRead, readArgsOf(was, 0, 4), adaptertest.Expect{}); !bytes.Equal(got, opHead(codeRead, statusOldStateid)) {
		t.Errorf("READ of the replaced %x answered %x, want NFS4ERR_OLD_STATEID", was, got)
	}
	if got := member(t, rn, c, 1, f, codeWrite, writeArgsOf(downgraded, 0, unstable, []byte("d")), writeDue); !bytes.Equal(got, opHead(codeWrite, statusAccess)) {
		t.Errorf("WRITE of the downgraded %x answered %x, want NFS4ERR_ACCESS", downgraded, got)
	}
	if got := member(t, rn, c, 1, f, codeClose, closeArgsOf(0, downgraded), closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE of the answered %x answered %x, want NFS4_OK", downgraded, got)
	}
}

// From NFSv4.1 OPEN_DOWNGRADE masks the want value off its share_access and
// ignores it: READ with a want of any delegation downgrades the open to
// reading alone, so a WRITE quoting the stateid answered is NFS4ERR_ACCESS
// (RFC 8881 section 18.18.3).
func TestAnNFSv41DowngradeIgnoresItsWantValue(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	c := onSession(t, rn, "c41", 1)
	was := opened41(t, rn, c, "f", accessRead|accessWrite)
	downgraded := stateidAs(t, "OPEN_DOWNGRADE", codeOpenDowngrade, member(t, rn, c, 1, f, codeOpenDowngrade, downgradeArgsOf(was, 0, wantAnyDeleg|accessRead, denyNone), downgradeDue))
	if got := member(t, rn, c, 1, f, codeWrite, writeArgsOf(downgraded, 0, unstable, []byte("d")), writeDue); !bytes.Equal(got, opHead(codeWrite, statusAccess)) {
		t.Errorf("WRITE of the downgraded %x answered %x, want NFS4ERR_ACCESS", downgraded, got)
	}
}

// CLOSE answers the invalid stateid at every minor version, whatever the
// stateid it closed, and makes it current, the current filehandle kept: the
// closed open's stateid is then NFS4ERR_BAD_STATEID, and over NFSv4.1 every
// member after it quoting the current stateid is NFS4ERR_BAD_STATEID with no
// call (RFC 8881 sections 8.2.3 and 18.2.4, RFC 7530 section 16.2).
func TestCloseAnswersTheInvalidStateidAndMakesItCurrent(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	held := rn.Mem.Admin()
	held.ByHolder = true
	c40 := opened40(t, rn, nfs40(t, rn, "c40"), "oo", f)
	c41 := onSession(t, rn, "c41", 1)
	cases := []struct {
		name   string
		c      vfs.Call
		minor  core.Version
		ref    vfs.OpenRef
		quoted func(vfs.StateRef) []byte // the stateid CLOSE presents
		seqid  uint32
		after  vfs.Call // the call that reads the closed stateid
	}{
		{"NFSv4.0", rn.Mem.Admin(), 0, c40, quote, 3, held},
		{"NFSv4.1 at its seqid", c41, 1, opened(t, rn, c41, f), quote, 0, c41},
		{"NFSv4.1 at seqid 0", c41, 1, opened(t, rn, c41, newFile(t, rn, "g", regularFile)), func(s vfs.StateRef) []byte { s.Seq = 0; return quote(s) }, 0, c41},
		{"NFSv4.2 through the current stateid", c41, 2, opened(t, rn, c41, newFile(t, rn, "h", regularFile)), func(vfs.StateRef) []byte { return currentQuoted }, 0, c41},
	}
	for _, k := range cases {
		cp := newCompound(t, rn, k.c, k.minor)
		cp.state().Cur.FH = k.ref.Handle
		setCurrent(t, cp.r, k.ref.State)
		got := nfsharness.Member(t, rn, cp.members, codeClose, cp.r, closeArgsOf(k.seqid, k.quoted(k.ref.State)), closeDue)
		if want := append(opHead(codeClose, statusOK), invalidQuoted...); !bytes.Equal(got, want) {
			t.Errorf("%s: CLOSE answered %x, want %x", k.name, got, want)
		}
		if cur := cp.state().Cur; !bytes.Equal(cur.FH, k.ref.Handle) || !cur.HasStateid || !bytes.Equal(quoteCur(cur.Stateid), invalidQuoted) {
			t.Errorf("%s: CLOSE left %+v current, want %v with the invalid stateid", k.name, cur, k.ref.Handle)
		}
		if got := member(t, rn, k.after, k.minor, k.ref.Handle, codeRead, readArgsOf(quote(k.ref.State), 0, 4), adaptertest.Expect{}); !bytes.Equal(got, opHead(codeRead, statusBadStateid)) {
			t.Errorf("%s: READ of the closed open answered %x, want NFS4ERR_BAD_STATEID", k.name, got)
		}
		if k.minor == 0 {
			continue
		}
		for _, m := range []struct {
			code uint32
			args []byte
		}{
			{codeRead, readArgsOf(currentQuoted, 0, 4)},
			{codeClose, closeArgsOf(0, currentQuoted)},
			{codeOpenDowngrade, downgradeArgsOf(currentQuoted, 0, accessRead, denyNone)},
		} {
			if got := nfsharness.Member(t, rn, cp.members, m.code, cp.r, m.args, adaptertest.Expect{}); !bytes.Equal(got, opHead(m.code, statusBadStateid)) {
				t.Errorf("%s: operation %d after CLOSE quoting the current stateid answered %x, want NFS4ERR_BAD_STATEID", k.name, m.code, got)
			}
		}
	}
}

// From NFSv4.1 the current stateid stands, for CLOSE and OPEN_DOWNGRADE, for
// the one the member before returned with its seqid kept: once the open
// moved past it, each is NFS4ERR_OLD_STATEID, not run at the open's current
// seqid as a READ through it would be (RFC 8881 section 8.2.3).
func TestCloseAndDowngradeKeepTheCurrentStateidsSeqid(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	c := onSession(t, rn, "c41", 1)
	was := opened41(t, rn, c, "f", accessRead|accessWrite)
	stateidAs(t, "OPEN_DOWNGRADE", codeOpenDowngrade, member(t, rn, c, 1, f, codeOpenDowngrade, downgradeArgsOf(was, 0, accessRead|accessWrite, denyNone), downgradeDue))
	for _, m := range []struct {
		code uint32
		args []byte
		e    adaptertest.Expect
	}{
		{codeClose, closeArgsOf(0, currentQuoted), closeDue},
		{codeOpenDowngrade, downgradeArgsOf(currentQuoted, 0, accessRead, denyNone), downgradeDue},
	} {
		cp := newCompound(t, rn, c, 1)
		cp.state().Cur.FH = f
		currentOf(t, cp.r, was)
		if got := nfsharness.Member(t, rn, cp.members, m.code, cp.r, m.args, m.e); !bytes.Equal(got, opHead(m.code, statusOldStateid)) {
			t.Errorf("operation %d through the replaced current stateid answered %x, want NFS4ERR_OLD_STATEID", m.code, got)
		}
	}
	cp := newCompound(t, rn, c, 1)
	cp.state().Cur.FH = f
	currentOf(t, cp.r, was)
	if got := nfsharness.Member(t, rn, cp.members, codeRead, cp.r, readArgsOf(currentQuoted, 0, 4), adaptertest.Expect{}); statusOf(got) != statusOK {
		t.Errorf("READ through the replaced current stateid answered %x, want NFS4_OK", got)
	}
}

// Until its OPEN_CONFIRM, a new NFSv4.0 owner's READ and CLOSE are
// NFS4ERR_BAD_STATEID and advance nothing: its OPEN_CONFIRM at the seqid
// after its OPEN's is then served, a second OPEN_CONFIRM is
// NFS4ERR_BAD_STATEID and advances nothing either, and the owner's CLOSE at
// that same next seqid is served (RFC 21 section 4.2, RFC 7530 section
// 16.18.5).
func TestANewOwnersRequestsBeforeItsConfirmAreBad(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	cl := nfs40(t, rn, "c40")
	held := rn.Mem.Admin()
	held.ByHolder = true
	opened := openedAs(t, "OPEN at seqid 1", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(1, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagConfirm|flagPOSIX)
	if got := member(t, rn, held, 0, f, codeRead, readArgsOf(opened, 0, 4), adaptertest.Expect{}); !bytes.Equal(got, opHead(codeRead, statusBadStateid)) {
		t.Errorf("READ before the confirm answered %x, want NFS4ERR_BAD_STATEID", got)
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(2, opened), closeDue); !bytes.Equal(got, opHead(codeClose, statusBadStateid)) {
		t.Errorf("CLOSE before the confirm at seqid 2 answered %x, want NFS4ERR_BAD_STATEID", got)
	}
	confirmed := stateidAs(t, "OPEN_CONFIRM at seqid 2", codeOpenConfirm, member(t, rn, rn.Mem.Admin(), 0, f, codeOpenConfirm, confirmArgsOf(opened, 2), confirmDue))
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeOpenConfirm, confirmArgsOf(confirmed, 3), confirmDue); !bytes.Equal(got, opHead(codeOpenConfirm, statusBadStateid)) {
		t.Errorf("a second OPEN_CONFIRM at seqid 3 answered %x, want NFS4ERR_BAD_STATEID", got)
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(3, confirmed), closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE at seqid 3 answered %x, want NFS4_OK", got)
	}
}

// OPEN_CONFIRM, which NFSv4.1 defines and must not serve, is NFS4ERR_NOTSUPP
// there and in NFSv4.2 with no call, the open left unconfirmed for nothing
// (RFC 8881 section 15.2).
func TestOpenConfirmFromNFSv41IsNotSupp(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	c := onSession(t, rn, "c41", 1)
	ref := opened(t, rn, c, f)
	for _, minor := range []core.Version{1, 2} {
		if got := member(t, rn, c, minor, f, codeOpenConfirm, confirmArgsOf(quote(ref.State), 1), adaptertest.Expect{}); !bytes.Equal(got, opHead(codeOpenConfirm, statusNotSupp)) {
			t.Errorf("minor %d: OPEN_CONFIRM answered %x, want NFS4ERR_NOTSUPP", minor, got)
		}
	}
}

// An NFSv4.0 CLOSE, which names no client, is judged as the client holding
// the open its stateid names: from a principal other than the opener it is
// NFS4ERR_BAD_STATEID and advances nothing, so the opener's at the same seqid
// is served; one quoting an open made on a session is NFS4ERR_BAD_STATEID
// and leaves it open, so its own CLOSE over NFSv4.1 is served (RFC 14
// section 2.2, RFC 21 section 5.2 rules 4 and 5 and section 11.5, RFC 17
// section 3.0).
func TestAnNFSv40CloseIsJudgedByTheHolder(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	ref := opened40(t, rn, nfs40(t, rn, "c40"), "oo", f)
	if got := member(t, rn, grantedUser(t, rn), 0, f, codeClose, closeArgsOf(3, quote(ref.State)), closeDue); !bytes.Equal(got, opHead(codeClose, statusBadStateid)) {
		t.Errorf("CLOSE of the NFSv4.0 open by another principal answered %x, want NFS4ERR_BAD_STATEID", got)
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(3, quote(ref.State)), closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE of the NFSv4.0 open by its opener answered %x, want NFS4_OK", got)
	}
	c41 := onSession(t, rn, "c41", 1)
	sessioned := opened(t, rn, c41, f)
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(1, quote(sessioned.State)), closeDue); !bytes.Equal(got, opHead(codeClose, statusBadStateid)) {
		t.Errorf("CLOSE over NFSv4.0 of an open made on a session answered %x, want NFS4ERR_BAD_STATEID", got)
	}
	if got := member(t, rn, c41, 1, f, codeClose, closeArgsOf(0, quote(sessioned.State)), closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE over NFSv4.1 of its own open answered %x, want NFS4_OK", got)
	}
}

// State an administrator revoked is NFS4ERR_ADMIN_REVOKED to an NFSv4.0
// CLOSE, OPEN_CONFIRM and OPEN_DOWNGRADE once, the adapter then freeing it on
// the client's behalf, so its next use is NFS4ERR_BAD_STATEID; the first
// answer advances the open owner, which opened again after the revoke, so
// its CLOSE of its new open at the next seqid is served. Over NFSv4.1, which
// frees it by FREE_STATEID, CLOSE and OPEN_DOWNGRADE answer
// NFS4ERR_ADMIN_REVOKED each time (RFC 21 sections 4.2, 5.1 and 11.5, RFC
// 8881 section 8.2.4, RFC 14 sections 2.8 and 5.3).
func TestARevokedOpenIsAdminRevokedOnceOverNFSv40(t *testing.T) {
	ops := []struct {
		name string
		code uint32
		call vfs.Op
		args func(stateid []byte, seqid uint32) []byte
	}{
		{"CLOSE", codeClose, vfs.OpClose, func(s []byte, q uint32) []byte { return closeArgsOf(q, s) }},
		{"OPEN_CONFIRM", codeOpenConfirm, vfs.OpConfirmOpen, confirmArgsOf},
		{"OPEN_DOWNGRADE", codeOpenDowngrade, vfs.OpDowngrade, func(s []byte, q uint32) []byte { return downgradeArgsOf(s, q, accessRead, denyNone) }},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) { adminRevoked40(t, op.code, op.call, op.args) })
	}
	t.Run("NFSv4.1", func(t *testing.T) {
		rn := adaptertest.NewRunner(t)
		f := newFile(t, rn, "f", regularFile)
		c41 := onSession(t, rn, "c41", 1)
		ref := opened(t, rn, c41, f)
		rn.Mem.Revoke(t, c41.Client)
		for _, op := range []struct {
			code uint32
			args []byte
			e    adaptertest.Expect
		}{
			{codeClose, closeArgsOf(0, quote(ref.State)), closeDue},
			{codeOpenDowngrade, downgradeArgsOf(quote(ref.State), 0, accessRead, denyNone), downgradeDue},
			{codeClose, closeArgsOf(0, quote(ref.State)), closeDue},
		} {
			if got := member(t, rn, c41, 1, f, op.code, op.args, op.e); !bytes.Equal(got, opHead(op.code, statusAdminRevoked)) {
				t.Errorf("operation %d of the revoked open answered %x, want NFS4ERR_ADMIN_REVOKED", op.code, got)
			}
		}
	})
}

// adminRevoked40 checks that an NFSv4.0 request of code, due call and
// presenting an open an administrator revoked as args spell it, answers
// NFS4ERR_ADMIN_REVOKED, freeing the open, then NFS4ERR_BAD_STATEID, and
// that the first answer advanced the open's owner: its CLOSE of the open it
// made after the revoke, at the next seqid, is served.
func adminRevoked40(t *testing.T, code uint32, call vfs.Op, args func(stateid []byte, seqid uint32) []byte) {
	t.Helper()
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	cl := nfs40(t, rn, "c40")
	c := rn.Mem.Admin()
	c.Client = cl
	one := uint32(1)
	r, err := rn.Mem.Open(t.Context(), c, vfs.OpenRequest{
		H: f, Disposition: vfs.OpenExisting, Access: vfs.ReadData,
		Owner: vfs.LockOwner{Client: cl, Name: []byte("oo")}, Seqs: vfs.Seqs{Owner: &one},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	rn.Mem.Revoke(t, cl)
	again := opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2 again: its sequence ended with the revoke
	revoked := args(quote(r.Ref.State), 3)
	if got := member(t, rn, rn.Mem.Admin(), 0, f, code, revoked, adaptertest.Expect{Call: call, FreesRevoked: true}); !bytes.Equal(got, opHead(code, statusAdminRevoked)) {
		t.Errorf("the revoked open answered %x, want NFS4ERR_ADMIN_REVOKED", got)
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, code, revoked, adaptertest.Expect{Call: call}); !bytes.Equal(got, opHead(code, statusBadStateid)) {
		t.Errorf("the freed open answered %x, want NFS4ERR_BAD_STATEID", got)
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(4, quote(again.State)), closeDue); statusOf(got) != statusOK {
		t.Errorf("the owner's CLOSE of its new open at seqid 4, after NFS4ERR_ADMIN_REVOKED at 3: answered %x, want NFS4_OK", got)
	}
}

// An OPEN_DOWNGRADE whose share_access is not READ, WRITE or BOTH, from
// NFSv4.1 once its want value is masked off, is NFS4ERR_INVAL: over NFSv4.1
// a bit no minor version defines and a want flag, which OPEN takes, with no
// call; over NFSv4.0, which has no want part, a want value too, each through
// one Refuse, which advances the owner, so that the owner's next request, at
// the next seqid, is served, while the same refusal out of sequence is
// NFS4ERR_BAD_SEQID and advances nothing (RFC 8881 section 18.18.3, RFC 7530
// sections 9.1.7 and 16.19, RFC 21 section 4.2).
func TestAnOpenDowngradeBeyondReadWriteOrBothIsInvalid(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	c41 := onSession(t, rn, "c41", 1)
	sessioned := quote(opened(t, rn, c41, f).State)
	for _, access := range []uint32{accessUnknown | accessRead, wantSignal41 | accessRead} {
		if got := member(t, rn, c41, 1, f, codeOpenDowngrade, downgradeArgsOf(sessioned, 0, access, denyNone), adaptertest.Expect{}); !bytes.Equal(got, opHead(codeOpenDowngrade, statusInval)) {
			t.Errorf("NFSv4.1: share_access %#x answered %x, want NFS4ERR_INVAL", access, got)
		}
	}
	ref := opened40(t, rn, nfs40(t, rn, "c40"), "oo", f) // the owner's seqids 1 and 2
	quoted := quote(ref.State)
	for _, w := range []struct {
		name                string
		seqid, access, want uint32
	}{
		{"an unknown bit at seqid 3", 3, accessUnknown | accessRead, statusInval},
		{"an unknown bit at seqid 9", 9, accessUnknown | accessRead, statusBadSeqid},
		{"a want value at seqid 4", 4, wantAnyDeleg | accessRead, statusInval},
	} {
		if got := member(t, rn, rn.Mem.Admin(), 0, f, codeOpenDowngrade, downgradeArgsOf(quoted, w.seqid, w.access, denyNone), refuseDue); !bytes.Equal(got, opHead(codeOpenDowngrade, w.want)) {
			t.Errorf("NFSv4.0: %s answered %x, want %d", w.name, got, w.want)
		}
	}
	if got := member(t, rn, rn.Mem.Admin(), 0, f, codeClose, closeArgsOf(5, quoted), closeDue); statusOf(got) != statusOK {
		t.Errorf("NFSv4.0: CLOSE at seqid 5 answered %x, want NFS4_OK", got)
	}
}

// An OPEN_DOWNGRADE to an access or a deny the open does not hold, wider
// than it rather than narrower, is NFS4ERR_INVAL through its one Downgrade
// and changes nothing: an open for READ, denying nothing, is refused a
// downgrade to BOTH and one to READ denying WRITE, and its CLOSE quoting the
// stateid it was answered is then served, over NFSv4.0 at the owner's next
// seqid, each refusal having advanced it (RFC 8881 section 18.18.3, RFC 7530
// sections 9.1.7 and 16.19.4).
func TestAnOpenDowngradeToWiderAccessOrDenyIsInvalid(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	cl := nfs40(t, rn, "c40")
	open40 := openedAs(t, "OPEN at seqid 1", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(1, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagConfirm|flagPOSIX)
	confirmed := stateidAs(t, "OPEN_CONFIRM at seqid 2", codeOpenConfirm, member(t, rn, rn.Mem.Admin(), 0, f, codeOpenConfirm, confirmArgsOf(open40, 2), confirmDue))
	c41 := onSession(t, rn, "c41", 1)
	for _, k := range []struct {
		name   string
		c      vfs.Call
		minor  core.Version
		quoted []byte
	}{
		{"NFSv4.0", rn.Mem.Admin(), 0, confirmed},
		{"NFSv4.1", c41, 1, opened41(t, rn, c41, "f", accessRead)}, // its seqids ignored
	} {
		for _, w := range []struct {
			name                string
			seqid, access, deny uint32
		}{
			{"BOTH at seqid 3", 3, accessRead | accessWrite, denyNone},
			{"READ denying WRITE at seqid 4", 4, accessRead, denyWrite},
		} {
			if got := member(t, rn, k.c, k.minor, f, codeOpenDowngrade, downgradeArgsOf(k.quoted, w.seqid, w.access, w.deny), downgradeDue); !bytes.Equal(got, opHead(codeOpenDowngrade, statusInval)) {
				t.Errorf("%s: OPEN_DOWNGRADE of an open for READ to %s answered %x, want NFS4ERR_INVAL", k.name, w.name, got)
			}
		}
		if got := member(t, rn, k.c, k.minor, f, codeClose, closeArgsOf(5, k.quoted), closeDue); statusOf(got) != statusOK {
			t.Errorf("%s: CLOSE at seqid 5 after the refused downgrades answered %x, want NFS4_OK", k.name, got)
		}
	}
}

// An NFSv4.0 CLOSE and OPEN_DOWNGRADE quoting an open whose client's lease
// ran out, on the service's clock and before a sweep ends its state, and an
// OPEN_CONFIRM quoting another owner's open still unconfirmed, are each
// NFS4ERR_BAD_STATEID, never NFS4ERR_STALE_CLIENTID, which names a client ID
// the request sent (RFC 21 sections 5.1 and 11.5).
func TestTheOpenOperationsOfAnEndedClientAreBad(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	cl := nfs40(t, rn, "c40")
	quoted := quote(opened40(t, rn, cl, "oo", f).State)
	unconfirmed := openedAs(t, "OPEN of owner oc at seqid 1", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(1, accessRead, denyNone, cl, "oc", byName("f")), openDue), flagConfirm|flagPOSIX)
	// One sweep runs a second before the lease ends and arms the next, which
	// the second past the end does not reach.
	clock, bound := rn.Mem.Clock, time.Now().Add(time.Minute)
	for clock.Pending() == 0 {
		if time.Now().After(bound) {
			t.Fatal("the service armed no sweep")
		}
		runtime.Gosched()
	}
	armed := clock.Armed(memory.SweepEvery)
	clock.Advance(leaseSeconds*time.Second - time.Second)
	select {
	case <-armed:
	case <-time.After(time.Minute):
		t.Fatalf("no sweep armed its next of %v", memory.SweepEvery)
	}
	clock.Advance(2 * time.Second)
	for _, op := range []struct {
		code uint32
		args []byte
		e    adaptertest.Expect
	}{
		{codeClose, closeArgsOf(3, quoted), closeDue},
		{codeOpenConfirm, confirmArgsOf(unconfirmed, 2), confirmDue},
		{codeOpenDowngrade, downgradeArgsOf(quoted, 3, accessRead, denyNone), downgradeDue},
	} {
		if got := member(t, rn, rn.Mem.Admin(), 0, f, op.code, op.args, op.e); !bytes.Equal(got, opHead(op.code, statusBadStateid)) {
			t.Errorf("operation %d once the lease ran out answered %x, want NFS4ERR_BAD_STATEID", op.code, got)
		}
	}
}

// CLOSE, OPEN_CONFIRM and OPEN_DOWNGRADE each have a row at every minor
// version, OPEN_CONFIRM refusing from NFSv4.1 in its handler, need the
// current filehandle, and are not cacheable, a seqid-bearing request's
// duplicate being answered from its owner's last reply; CLOSE alone releases
// state while draining (RFC 21 sections 4.2 and 11.5, RFC 7530 section
// 9.1.7).
func TestTheCloseConfirmAndDowngradeRowsColumns(t *testing.T) {
	members := Table(&Handlers{}).Ops[wire.ProcCompound].Members
	for _, c := range []struct {
		code uint32
		name string
		role core.Role
	}{
		{codeClose, "CLOSE", core.RoleRelease},
		{codeOpenConfirm, "OPEN_CONFIRM", core.RoleNone},
		{codeOpenDowngrade, "OPEN_DOWNGRADE", core.RoleNone},
	} {
		op := members.Ops[c.code]
		if op == nil || op.Name != c.name {
			t.Errorf("code %d's row is %+v, want %s", c.code, op, c.name)
			continue
		}
		if want := (core.Range{First: 0, Last: 2}); op.Versions != want || op.Needs != core.NeedsFH || op.Role != c.role || op.Cacheable {
			t.Errorf("%s serves %+v, needs %#x, role %d, cacheable %v; want %+v, the filehandle, %d, false", c.name, op.Versions, op.Needs, op.Role, op.Cacheable, want, c.role)
		}
	}
}

// The captured CLOSEs and OPEN_CONFIRM decode to the arguments written here
// by hand from RFC 7530 sections 16.2.2 and 16.18.2, and their results encode
// byte for byte: knfsd's CLOSE answers the invalid stateid at both minor
// versions. OPEN_DOWNGRADE, which no capture holds, decodes and encodes as
// RFC 7530 section 16.19.2 lays it out.
func TestCloseAndConfirmCodecsReadCaptures(t *testing.T) {
	// Where each captured compound holds the operation: in the call its code,
	// the arguments following it to the call's end; in the reply its result,
	// the stateid following the result's head to the reply's end (RFC 7530
	// section 15.2, RFC 8881 section 16.2).
	const (
		close40Op       = 132 // CLOSE's code, after PUTFH's and GETATTR's arguments
		close40Result   = 108 // CLOSE's result, after PUTFH's and GETATTR's
		close41Op       = 152 // CLOSE's code, after SEQUENCE's and PUTFH's arguments
		close41Result   = 88  // CLOSE's result, after SEQUENCE's and PUTFH's
		confirm40Op     = 116 // OPEN_CONFIRM's code, after PUTFH's arguments
		confirm40Result = 44  // OPEN_CONFIRM's result, after PUTFH's

		resultHead = wire.XDRUnit + wire.XDRUnit // a result's code and status
	)
	other40 := [len(stateid4{}.Other)]byte{0xe1, 0xff, 0x06, 0x6b, 0x3f, 0xe7, 0x07, 0x01, 0x01}
	other41 := [len(stateid4{}.Other)]byte{0xe1, 0xff, 0x06, 0x6b, 0x44, 0xe7, 0x07, 0x01, 0x01}
	captures := []struct {
		capture string
		code    uint32
		minor   core.Version
		op      int // the operation's code in the call
		args    any // what the arguments after it decode to, a pointer
		result  int // the operation's result in the reply
		res     stateid4
	}{
		{"knfsd-nfs4-nfs40-close", codeClose, 0, close40Op, &closeArgs{Seqid: 2, Stateid: stateid4{Seqid: 2, Other: other40}}, close40Result, invalidStateid},
		{"knfsd-nfs4-nfs41-close", codeClose, 1, close41Op, &closeArgs{Stateid: stateid4{Seqid: 1, Other: other41}}, close41Result, invalidStateid},
		{"knfsd-nfs4-nfs40-openconfirm", codeOpenConfirm, 0, confirm40Op, &openConfirmArgs{Stateid: stateid4{Seqid: 1, Other: other40}, Seqid: 1}, confirm40Result, stateid4{Seqid: 2, Other: other40}},
	}
	for _, c := range captures {
		call, reply := golden(t, c.capture+"-call"), golden(t, c.capture+"-reply")
		if op := binary.BigEndian.Uint32(call[c.op:]); op != c.code {
			t.Fatalf("%s: the operation's code reads %d, want %d", c.capture, op, c.code)
		}
		at := c.op + wire.XDRUnit // the arguments, past the code
		got := reflect.New(reflect.TypeOf(c.args).Elem()).Interface().(interface {
			DecodeWire([]byte, uint32) (int, error)
		})
		if n, err := got.DecodeWire(call[at:], c.minor); err != nil || n != len(call)-at || !reflect.DeepEqual(got, c.args) {
			t.Errorf("%s: read %d bytes of %d, %v: %+v, want %+v", c.capture, n, len(call)-at, err, got, c.args)
		}
		if head := reply[c.result : c.result+resultHead]; !bytes.Equal(head, opHead(c.code, statusOK)) {
			t.Fatalf("%s: the result's head reads %x, want code %d and NFS4_OK", c.capture, head, c.code)
		}
		var out resources.Buf
		res := c.res
		if err := (&stateidRes{Ok: &res}).EncodeWire(c.minor, &out); err != nil || !bytes.Equal(out.B, reply[c.result+resultHead:]) {
			t.Errorf("%s: the result encodes as %x, %v; the capture %x", c.capture, out.B, err, reply[c.result+resultHead:])
		}
	}
	down := downgradeArgsOf(append(words(7), other40[:]...), 3, accessRead, denyWrite)
	want := openDowngradeArgs{Stateid: stateid4{Seqid: 7, Other: other40}, Seqid: 3, ShareAccess: accessRead, ShareDeny: denyWrite}
	var got openDowngradeArgs
	if n, err := got.DecodeWire(down, 0); err != nil || n != len(down) || got != want {
		t.Errorf("OPEN_DOWNGRADE4args read %d bytes of %d, %v: %+v, want %+v", n, len(down), err, got, want)
	}
}
