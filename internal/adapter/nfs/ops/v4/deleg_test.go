package v4

import (
	"bytes"
	"testing"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// The code of DELEGRETURN, the want value OPEN's tests below ask a read
// delegation with and the status a write through one is refused with,
// written from RFC 8881 sections 18.6, 18.16.1 and 15.1.
const (
	codeDelegReturn = 8
	askReadDeleg    = 0x0100 // OPEN4_SHARE_ACCESS_WANT_READ_DELEG
	statusOpenMode  = 10038  // NFS4ERR_OPENMODE
)

// delegReturnDue is a DELEGRETURN due its one AckRecall.
var delegReturnDue = adaptertest.Expect{Call: vfs.OpAckRecall}

// delegOpened opens name in the share's root over NFSv4.1 as c's owner "oo"
// with share_access access, its want part among it, and answers the open's
// stateid and the delegation OPEN offered, the stateid as a client quotes it.
func delegOpened(
	t *testing.T,
	rn *adaptertest.Runner,
	c vfs.Call,
	name string,
	access uint32,
) (open []byte, d openDelegation, deleg []byte) {
	t.Helper()
	got := member(
		t,
		rn,
		c,
		1,
		rn.Mem.Store.Root,
		codeOpen,
		openArgsOf(0, access, denyNone, 0, "oo", byName(name)),
		openDue,
	)

	open, raw := created(t, "OPEN of "+name, got, 0, 0, flagPOSIX)
	if _, err := d.DecodeWire(raw, 1); err != nil {
		t.Fatalf("OPEN of %s: delegation %v", name, err)
	}

	s := d.Read.Stateid
	if d.Type == delegWrite {
		s = d.Write.Stateid
	}

	return open, d, append(words(s.Seqid), s.Other[:]...)
}

// readDelegated opens name for read over NFSv4.1 as c, asking a read
// delegation, and answers the delegation's stateid; t fails unless OPEN
// offered a read one.
func readDelegated(t *testing.T, rn *adaptertest.Runner, c vfs.Call, name string) []byte {
	t.Helper()

	_, d, deleg := delegOpened(t, rn, c, name, accessRead|askReadDeleg)
	if d.Type != delegRead {
		t.Fatalf(
			"OPEN of %s for read asking a read delegation offered %+v, want a read one",
			name,
			d,
		)
	}

	return deleg
}

// sameClient is a principal the share grants, uid uid, on c's client and
// session.
func sameClient(
	t *testing.T,
	rn *adaptertest.Runner,
	c vfs.Call,
	name string,
	uid uint32,
) vfs.Call {
	t.Helper()
	rn.Mem.Grant(t, rn.Mem.Store.Share.ID, rn.Mem.AddUser(t, name, uid))
	p := claiming(rn, uid)
	p.Client, p.Session = c.Client, c.Session

	return p
}

// A read delegation alice's OPEN was offered, quoted by bob, another
// principal of her client whom the file's mode lets read, serves his READ:
// the stateid OPEN answered names the delegation the service holds (RFC 21
// section 5.2 rule 6). Catches a delegation stateid not read back as one.
func TestOpenDelegReadServed(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	alice := grantedUser(t, rn)
	c := onSession(t, rn, "c", 1)
	alice.Client, alice.Session = c.Client, c.Session
	deleg := readDelegated(t, rn, alice, "f")
	bob := sameClient(t, rn, c, "bob", 2001)
	reads(
		t,
		"bob's READ under alice's delegation",
		member(t, rn, bob, 1, f, codeRead, readArgsOf(deleg, 0, 16), adaptertest.Expect{}),
		ioHeld,
	)
}

// The read delegation OPEN offered one client is NFS4ERR_BAD_STATEID to a
// READ by the same principal on another client, and still serves its
// holder's (RFC 21 section 5.2 rule 6, RFC 8881 section 8.2.2). Catches a
// delegation stateid served across clients.
func TestOpenDelegOtherClient(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	c := onSession(t, rn, "c", 1)
	deleg := readDelegated(t, rn, c, "f")
	other := c
	other.Client = seed(t, rn, c, "d", [8]byte{2}, nil)
	other.Session = vfs.SessionRef{ID: 2}

	got := member(t, rn, other, 1, f, codeRead, readArgsOf(deleg, 0, 16), adaptertest.Expect{})
	if !bytes.Equal(got, opHead(codeRead, statusBadStateid)) {
		t.Errorf(
			"another client's READ under the delegation answered %x, want %x",
			got,
			opHead(codeRead, statusBadStateid),
		)
	}

	reads(
		t,
		"the holder's READ under the delegation",
		member(t, rn, c, 1, f, codeRead, readArgsOf(deleg, 0, 16), adaptertest.Expect{}),
		ioHeld,
	)
}

// The write delegation an OPEN for read and write with no preference was
// offered, quoted by bob, a principal of the same client whom the file's
// mode lets read but not write, serves his READ and does not let him write:
// his WRITE is decided on its own call and is NFS4ERR_ACCESS, the file left
// as it was (RFC 21 section 5.2 rule 6). Catches a delegation that bypasses
// authorisation, and a read through a write delegation refused to another
// principal of the holder's client.
func TestWriteUnderWriteDelegAccess(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	put(t, rn, f, 0, ioHeld)
	c := onSession(t, rn, "c", 1)

	_, d, deleg := delegOpened(t, rn, c, "f", accessRead|accessWrite)
	if d.Type != delegWrite {
		t.Fatalf("OPEN for read and write offered %+v, want a write delegation", d)
	}

	bob := sameClient(t, rn, c, "bob", 2001)
	reads(
		t,
		"bob's READ under the write delegation",
		member(t, rn, bob, 1, f, codeRead, readArgsOf(deleg, 0, 16), adaptertest.Expect{}),
		ioHeld,
	)

	got := member(
		t,
		rn,
		bob,
		1,
		f,
		codeWrite,
		writeArgsOf(deleg, 0, unstable, []byte("x")),
		writeDue,
	)
	if !bytes.Equal(got, opHead(codeWrite, statusAccess)) {
		t.Errorf(
			"bob's WRITE under the write delegation answered %x, want %x",
			got,
			opHead(codeWrite, statusAccess),
		)
	}
	// The holder reads under its delegation, where the administrator's own
	// read would recall it.
	reads(
		t,
		"the holder's READ after bob's WRITE",
		member(t, rn, c, 1, f, codeRead, readArgsOf(deleg, 0, 16), adaptertest.Expect{}),
		ioHeld,
	)
}

// A delegation outlives the open whose OPEN was offered it: once that open
// is closed, a READ under the delegation's stateid is served (RFC 8881
// section 10.2, RFC 21 section 5.3). Catches a delegation released with its
// open.
func TestReadAfterClose(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	c := onSession(t, rn, "c", 1)

	open, d, deleg := delegOpened(t, rn, c, "f", accessRead|askReadDeleg)
	if d.Type != delegRead {
		t.Fatalf("OPEN offered %+v, want a read delegation", d)
	}

	if got := member(t, rn, c, 1, f, codeClose, closeArgsOf(0, open), closeDue); statusOf(
		got,
	) != statusOK {
		t.Fatalf("CLOSE answered %x, want it served", got)
	}

	reads(
		t,
		"READ under the delegation after CLOSE",
		member(t, rn, c, 1, f, codeRead, readArgsOf(deleg, 0, 16), adaptertest.Expect{}),
		ioHeld,
	)
}

// Under the read delegation her own OPEN was offered, alice's WRITE and
// SETATTR of size are NFS4ERR_OPENMODE, though the file's mode lets her
// write, the file left as it was (RFC 8881 section 9.1.2, RFC 21 section
// 11.5). Catches a read delegation that admits a write.
func TestOpenModeReadDeleg(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	alice := grantedUser(t, rn)
	c := onSession(t, rn, "c", 1)
	alice.Client, alice.Session = c.Client, c.Session

	deleg := readDelegated(t, rn, alice, "f")
	for _, op := range stateIO[1:] {
		if got := member(t, rn, alice, 1, f, op.code, op.args(deleg), op.due); !bytes.Equal(
			got,
			op.refused(statusOpenMode),
		) {
			t.Errorf(
				"alice's %s under her read delegation answered %x, want %x",
				op.name,
				got,
				op.refused(statusOpenMode),
			)
		}

		unchanged(t, rn, f, "alice's "+op.name)
	}
}

// The open mode is judged before the caller's rights: bob, a principal of
// the holder's client whom the file's mode does not let write, quoting the
// holder's read delegation in a WRITE and a SETATTR of size, is
// NFS4ERR_OPENMODE, not NFS4ERR_ACCESS, while under the anonymous stateid,
// which carries no mode, the same calls are NFS4ERR_ACCESS, the file left as
// it was each time (RFC 8881 section 9.1.2, RFC 21 section 11.5). Catches the
// mode judged after authorisation, and judged for a stateid that is no
// delegation.
func TestOpenModeBeforeAuthz(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", regularFile)
	put(t, rn, f, 0, ioHeld)
	c := onSession(t, rn, "c", 1)
	deleg := readDelegated(t, rn, c, "f")
	bob := sameClient(t, rn, c, "bob", 2001)

	for _, s := range []struct {
		name   string
		quoted []byte
		want   uint32
	}{
		{"the read delegation", deleg, statusOpenMode},
		{"the anonymous stateid", anonymous, statusAccess},
	} {
		for _, op := range stateIO[1:] {
			name := "bob's " + op.name + " under " + s.name
			if got := member(t, rn, bob, 1, f, op.code, op.args(s.quoted), op.due); !bytes.Equal(
				got,
				op.refused(s.want),
			) {
				t.Errorf("%s answered %x, want %x", name, got, op.refused(s.want))
			}

			unchanged(t, rn, f, name)
		}
	}
}

// Every other operation that writes through a stateid refuses a read
// delegation's the same: DEALLOCATE, and COPY and CLONE into the file it
// covers, are NFS4ERR_OPENMODE, their row matched, the file left as it was
// (RFC 21 section 11.5, RFC 7862 sections 15.2, 15.4 and 15.13). Catches the
// row limited to WRITE and SETATTR, which would answer the fault.
func TestOpenModeOtherOps(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	src := newFile(t, rn, "src", regularFile)
	put(t, rn, src, 0, []byte("from"))
	c := onSession(t, rn, "c", 1)
	deleg := readDelegated(t, rn, c, "f")

	n := uint64(len(ioHeld))

	for _, op := range []struct {
		name string
		run  func() []byte
		code uint32
	}{
		{
			"DEALLOCATE",
			func() []byte {
				args := deallocateArgsOf(deleg, 0, n)

				return member(t, rn, c, 2, f, codeDeallocate, args, deallocateDue)
			},
			codeDeallocate,
		},
		{
			"COPY",
			func() []byte {
				args := copyArgsOf(anonymous, deleg, 0, 0, n)

				return copyMember(t, rn, c, src, f, codeCopy, args, copyDue)
			},
			codeCopy,
		},
		{
			"CLONE",
			func() []byte {
				args := cloneArgsOf(anonymous, deleg, 0, 0, n)

				return copyMember(t, rn, c, src, f, codeClone, args, cloneDue)
			},
			codeClone,
		},
	} {
		if got := op.run(); !bytes.Equal(got, opHead(op.code, statusOpenMode)) {
			t.Errorf(
				"%s under the read delegation answered %x, want %x",
				op.name,
				got,
				opHead(op.code, statusOpenMode),
			)
		}

		unchanged(t, rn, f, op.name)
	}
}

// Only a write and a size change are judged by the open mode: the holder's
// SETATTR of mode under its read delegation is served, the mode set, the
// file's bytes as they were (RFC 17 section 3.1, RFC 21 section 11.5).
// Catches every SETATTR through a read delegation refused as NFS4ERR_OPENMODE.
func TestModeUnderReadDeleg(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	c := onSession(t, rn, "c", 1)
	deleg := readDelegated(t, rn, c, "f")

	got := member(t, rn, c, 1, f, codeSetAttr, setMode(deleg), setattrDue)
	if statusOf(got) != statusOK || file(t, rn, f).Mode != 0o600 {
		t.Errorf(
			"SETATTR of mode under the read delegation answered %x, mode %o, want served, 600",
			got,
			file(t, rn, f).Mode,
		)
	}

	unchanged(t, rn, f, "the SETATTR of mode")
}

// DELEGRETURN returns the delegation its stateid names by one AckRecall,
// at seqid 1, the one a delegation keeps, or 0, which names the current
// one; seqid 2 and an open's stateid are NFS4ERR_BAD_STATEID with no call,
// the delegation kept, and a returned delegation is gone: its stateid no
// longer serves a READ, and a second DELEGRETURN of it is NFS4ERR_BAD_STATEID
// (RFC 8881 sections 8.2.2 and 18.6, RFC 21 section 5.2). Catches a stale
// seqid that returns the delegation, an open's stateid passed on to the
// service, a second call, and the grant named without its instance, which
// the service answers NFS4ERR_STALE_STATEID.
func TestDelegReturnSeqid(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := ioFile(t, rn)
	g := newFile(
		t,
		rn,
		"g",
		vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o666)},
	)
	c := onSession(t, rn, "c", 1)
	open, _, first := delegOpened(t, rn, c, "f", accessRead|accessWrite)
	_, _, second := delegOpened(t, rn, c, "g", accessRead|accessWrite)

	stale := append(words(delegSeqid+1), first[wire.XDRUnit:]...)
	if got := member(t, rn, c, 1, f, codeDelegReturn, stale, adaptertest.Expect{}); !bytes.Equal(
		got,
		opHead(codeDelegReturn, statusBadStateid),
	) {
		t.Errorf(
			"DELEGRETURN at seqid 2 answered %x, want %x",
			got,
			opHead(codeDelegReturn, statusBadStateid),
		)
	}

	if got := member(t, rn, c, 1, f, codeDelegReturn, open, adaptertest.Expect{}); !bytes.Equal(
		got,
		opHead(codeDelegReturn, statusBadStateid),
	) {
		t.Errorf(
			"DELEGRETURN of the open's stateid answered %x, want %x",
			got,
			opHead(codeDelegReturn, statusBadStateid),
		)
	}

	reads(
		t,
		"READ under the delegation kept",
		member(t, rn, c, 1, f, codeRead, readArgsOf(first, 0, 16), adaptertest.Expect{}),
		ioHeld,
	)

	for _, r := range []struct {
		name   string
		h      vfs.Handle
		quoted []byte
	}{
		{"at seqid 1", f, first},
		{"at seqid 0", g, append(words(0), second[wire.XDRUnit:]...)},
	} {
		if got := member(t, rn, c, 1, r.h, codeDelegReturn, r.quoted, delegReturnDue); !bytes.Equal(
			got,
			opHead(codeDelegReturn, statusOK),
		) {
			t.Errorf("DELEGRETURN %s answered %x, want it served", r.name, got)
		}
	}

	if got := member(t, rn, c, 1, f, codeDelegReturn, first, delegReturnDue); !bytes.Equal(
		got,
		opHead(codeDelegReturn, statusBadStateid),
	) {
		t.Errorf(
			"a second DELEGRETURN of the returned delegation answered %x, want %x",
			got,
			opHead(codeDelegReturn, statusBadStateid),
		)
	}

	got := member(t, rn, c, 1, f, codeRead, readArgsOf(first, 0, 16), adaptertest.Expect{})
	if !bytes.Equal(got, opHead(codeRead, statusBadStateid)) {
		t.Errorf(
			"READ under the returned delegation answered %x, want %x",
			got,
			opHead(codeRead, statusBadStateid),
		)
	}
}

// DELEGRETURN has a row at every minor version, needs the current
// filehandle and releases state, so it is served while draining and on an
// expired credential, where a recall waits on it (RFC 21 section 11.5).
// Catches a return refused while the service drains.
func TestTheDelegReturnRow(t *testing.T) {
	op := Table(&Handlers{}).Ops[wire.ProcCompound].Members.Ops[codeDelegReturn]
	if op == nil || op.Name != "DELEGRETURN" {
		t.Fatalf("code %d's row is %+v, want DELEGRETURN", codeDelegReturn, op)
	}

	if want := (core.Range{First: 0, Last: 2}); op.Versions != want || op.Needs != core.NeedsFH ||
		op.Role != core.RoleRelease {
		t.Errorf(
			"DELEGRETURN serves %+v, needs %#x, role %d; want %+v, the filehandle, %d",
			op.Versions,
			op.Needs,
			op.Role,
			want,
			core.RoleRelease,
		)
	}
}
