package v4

import (
	"bytes"
	"context"
	"math"
	"net/netip"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsharness"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// keptBytes is the connection-state budget and the owners' table's ceiling
// the tests here build: room for a few thousand kept replies.
const keptBytes = 1 << 20

// retransmitWait is how long a retransmission is given to be answered while
// the request it repeats is held in the service: no hook tells that it waits
// on its key's turn, so a bounded wait is the assertion that it was not
// answered meanwhile.
const retransmitWait = 200 * time.Millisecond

// keeping is NFSv4's members' table over a runner's service with an owners'
// table, each request a COMPOUND of its own, the owners' table shared by them
// all as the node's is.
type keeping struct {
	t       *testing.T
	rn      *adaptertest.Runner
	owners  *protocol.Owners
	members *core.OpTable
}

// newKeeping is the members' table over rn's service whose owners' table
// charges b, at most ceiling bytes of it.
func newKeeping(t *testing.T, rn *adaptertest.Runner, b *resources.Budget, ceiling int64) *keeping {
	return (&keeping{t: t, owners: protocol.NewOwners(b, ceiling)}).over(rn)
}

// over is k's owners' table under a members' table calling rn's service.
func (k *keeping) over(rn *adaptertest.Runner) *keeping {
	return &keeping{t: k.t, rn: rn, owners: k.owners, members: Table(&Handlers{VFS: rn.Rec, Owners: k.owners}).Ops[wire.ProcCompound].Members}
}

// send runs the member code over args as c at minor version minor on the
// current filehandle fh, due e, and answers its result and the COMPOUND's
// state it left.
func (k *keeping) send(c vfs.Call, minor core.Version, fh vfs.Handle, code uint32, args []byte, e adaptertest.Expect) ([]byte, *protocol.State) {
	k.t.Helper()
	st := &protocol.State{Cur: protocol.Current{FH: fh}}
	r := &core.Request{Call: c, Version: minor, Level: core.NeedsFH, State: st}
	return nfsharness.Member(k.t, k.rn, k.members, code, r, args, e), st
}

// do is send's result alone.
func (k *keeping) do(c vfs.Call, minor core.Version, fh vfs.Handle, code uint32, args []byte, e adaptertest.Expect) []byte {
	k.t.Helper()
	got, _ := k.send(c, minor, fh, code, args, e)
	return got
}

// An NFSv4.0 CLOSE sent twice at one seqid is answered twice alike, the
// second from its owner's last reply with no call, leaving the invalid
// stateid current on the file as the first did (RFC 7530 section 9.1.9, RFC
// 21 section 4.2).
func TestACloseSentTwiceIsAnsweredTwiceAlike(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	args := closeArgsOf(3, quote(opened40(t, rn, nfs40(t, rn, "c40"), "oo", f).State))
	first := k.do(rn.Mem.Admin(), 0, f, codeClose, args, closeDue)
	if want := append(opHead(codeClose, statusOK), invalidQuoted...); !bytes.Equal(first, want) {
		t.Fatalf("CLOSE at seqid 3 answered %x, want %x", first, want)
	}
	again, st := k.send(rn.Mem.Admin(), 0, f, codeClose, args, adaptertest.Expect{})
	if !bytes.Equal(again, first) {
		t.Errorf("the CLOSE retransmitted answered %x, want %x as the first", again, first)
	}
	if cur := st.Cur; !bytes.Equal(cur.FH, f) || !cur.HasStateid || cur.Stateid != protocol.Stateid(invalidStateid) {
		t.Errorf("the CLOSE retransmitted left %+v current, want %v with the invalid stateid", cur, f)
	}
}

// An NFSv4.0 OPEN of a confirmed owner that the service refuses,
// NFS4ERR_ACCESS for write on a read-only file, advances the owner and is
// kept: its retransmission is answered NFS4ERR_ACCESS with no call, the
// current filehandle left as it was, and the owner's next OPEN at the next
// seqid is served (RFC 7530 section 9.1.7, RFC 21 section 4.2).
func TestARefusedOpenIsKeptAndItsOwnerAdvanced(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	ro := newFile(t, rn, "ro", regularFile)
	setFile(t, rn, ro, vfs.Attrs{}.WithFlags(vfs.FlagReadOnly))
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	root := rn.Mem.Store.Root
	refused := openArgsOf(3, accessWrite, denyNone, cl, "oo", byName("ro"))
	refusedAs(t, "OPEN for write of the read-only file at seqid 3", k.do(rn.Mem.Admin(), 0, root, codeOpen, refused, openDue), statusAccess)
	again, st := k.send(rn.Mem.Admin(), 0, root, codeOpen, refused, adaptertest.Expect{})
	refusedAs(t, "its retransmission", again, statusAccess)
	if cur := st.Cur; !bytes.Equal(cur.FH, root) || cur.HasStateid {
		t.Errorf("the retransmission left %+v current, want the root as it was, with no stateid", cur)
	}
	openedAs(t, "the owner's next OPEN at seqid 4", k.do(rn.Mem.Admin(), 0, root, codeOpen, openArgsOf(4, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagPOSIX)
}

// An owner's seqid after 0xFFFFFFFF is 0: a new owner's OPEN at 0xFFFFFFFF,
// its OPEN_CONFIRM at 0, its OPEN of another file at 1 and its CLOSE at 2
// are each served by the service, none answered from the reply its key
// keeps at a numerically higher seqid (RFC 21 section 4.2).
func TestAnOwnersSeqidAfterAllOnesIsZero(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	newFile(t, rn, "g", regularFile)
	cl := nfs40(t, rn, "c40")
	root, admin := rn.Mem.Store.Root, rn.Mem.Admin()
	opened := openedAs(t, "OPEN at seqid 0xffffffff", k.do(admin, 0, root, codeOpen, openArgsOf(math.MaxUint32, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagConfirm|flagPOSIX)
	confirmed := stateidAs(t, "OPEN_CONFIRM at seqid 0", codeOpenConfirm, k.do(admin, 0, f, codeOpenConfirm, confirmArgsOf(opened, 0), confirmDue))
	openedAs(t, "the OPEN of g at seqid 1", k.do(admin, 0, root, codeOpen, openArgsOf(1, accessRead, denyNone, cl, "oo", byName("g")), openDue), flagPOSIX)
	if got := k.do(admin, 0, f, codeClose, closeArgsOf(2, confirmed), closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE at seqid 2 answered %x, want NFS4_OK", got)
	}
}

// An NFSv4.0 OPEN at the seqid of the owner's last, kept, OPEN but naming
// another file is not that OPEN's retransmission: the service judges it,
// NFS4ERR_BAD_SEQID, and the kept OPEN's own retransmission is still answered
// from the table, leaving current the opened file and the stateid the first
// left there, in place of the directory it was sent on (RFC 7530 section
// 9.1.9).
func TestTheKeptSeqidWithOtherArgumentsIsJudgedByTheService(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	newFile(t, rn, "g", regularFile)
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	root, admin := rn.Mem.Store.Root, rn.Mem.Admin()
	kept := openArgsOf(3, accessRead, denyNone, cl, "oo", byName("f"))
	first, st := k.send(admin, 0, root, codeOpen, kept, openDue)
	openedAs(t, "OPEN of f at seqid 3", first, flagPOSIX)
	if !bytes.Equal(st.Cur.FH, f) || !st.Cur.HasStateid {
		t.Fatalf("OPEN of f at seqid 3 left %+v current, want %v with its stateid", st.Cur, f)
	}
	refusedAs(t, "OPEN of g at seqid 3", k.do(admin, 0, root, codeOpen, openArgsOf(3, accessRead, denyNone, cl, "oo", byName("g")), openDue), statusBadSeqid)
	again, replayed := k.send(admin, 0, root, codeOpen, kept, adaptertest.Expect{})
	if !bytes.Equal(again, first) {
		t.Errorf("OPEN of f at seqid 3 retransmitted answered %x, want %x as the first", again, first)
	}
	if cur := replayed.Cur; !bytes.Equal(cur.FH, f) || cur.HasStateid != st.Cur.HasStateid || cur.Stateid != st.Cur.Stateid {
		t.Errorf("the retransmission left %+v current, want %+v as the first left", cur, st.Cur)
	}
}

// The kept OPEN's arguments sent on another current directory, one holding a
// file of the same name, are not its retransmission: the service judges
// them, NFS4ERR_BAD_SEQID at the owner's last seqid (RFC 7530 section 9.1.9).
func TestTheKeptOpenOnAnotherDirectoryIsJudgedByTheService(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	d := newDir(t, rn, "d")
	admin := rn.Mem.Admin()
	if _, err := rn.Mem.Create(t.Context(), admin, d, []byte("f"), regularFile); err != nil {
		t.Fatal(err)
	}
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	args := openArgsOf(3, accessRead, denyNone, cl, "oo", byName("f"))
	openedAs(t, "OPEN of f in the root at seqid 3", k.do(admin, 0, rn.Mem.Store.Root, codeOpen, args, openDue), flagPOSIX)
	refusedAs(t, "the same OPEN on d", k.do(admin, 0, d, codeOpen, args, openDue), statusBadSeqid)
}

// An NFSv4.0 CLOSE whose call a context's end ended, the connection's close
// or the attempt's deadline, before the service judged it is not kept: the
// owner has not moved, and its retransmission reaches the service, which
// serves it.
func TestARequestAContextEndedIsNotKept(t *testing.T) {
	for _, ended := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(ended.Error(), func(t *testing.T) {
			rn := adaptertest.NewRunner(t)
			k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
			f := newFile(t, rn, "f", regularFile)
			args := closeArgsOf(3, quote(opened40(t, rn, nfs40(t, rn, "c40"), "oo", f).State))
			admin := rn.Mem.Admin()
			rn.Faults.Fail(vfs.OpClose, ended)
			if got := k.do(admin, 0, f, codeClose, args, closeDue); statusOf(got) == statusOK {
				t.Fatalf("the CLOSE its context ended answered %x, want a refusal", got)
			}
			if got, want := k.do(admin, 0, f, codeClose, args, closeDue), append(opHead(codeClose, statusOK), invalidQuoted...); !bytes.Equal(got, want) {
				t.Errorf("its retransmission answered %x, want the service's %x", got, want)
			}
		})
	}
}

// A retransmission at the kept seqid with the kept arguments from another
// sender, a caller claiming a uid in place of the administrator's ticket, is
// not answered from the table: the service judges it.
func TestARetransmissionFromAnotherSenderIsJudgedByTheService(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	root := rn.Mem.Store.Root
	args := openArgsOf(3, accessRead, denyNone, cl, "oo", byName("f"))
	openedAs(t, "the administrator's OPEN at seqid 3", k.do(rn.Mem.Admin(), 0, root, codeOpen, args, openDue), flagPOSIX)
	refusedAs(t, "the same OPEN claiming uid 4242", k.do(claiming(rn, 4242), 0, root, codeOpen, args, openDue), statusBadSeqid)
}

// narrowings are a share's policy narrowed so that the administrator's own
// calls, from its address at, are still admitted, and the same principal's
// call, changed by as, is refused at admission: from an address the client
// rules do not admit, or under less protection than the share asks. closed
// is the service's answer to such a call retransmitting a CLOSE already
// answered NFS4_OK.
var narrowings = []struct {
	name   string
	policy func(at netip.Addr) memory.Policy
	as     func(vfs.Call) vfs.Call
	closed uint32
}{
	{
		"from an address the client rules refuse",
		func(at netip.Addr) memory.Policy {
			return memory.Policy{Clients: []netip.Prefix{netip.PrefixFrom(at, at.BitLen())}}
		},
		func(c vfs.Call) vfs.Call { c.Identity.Client = netip.MustParseAddr("192.0.2.9"); return c },
		statusBadStateid, // admission lets a CLOSE through the client rules, as a call that only releases state
	},
	{
		"under integrity where the share asks privacy",
		func(netip.Addr) memory.Policy { return memory.Policy{MinProof: "ticket", MinProtection: "privacy"} },
		func(c vfs.Call) vfs.Call { c.Identity.Protection = vfs.ProtectionIntegrity; return c },
		statusWrongSec,
	},
}

// A kept OPEN retransmitted by the same principal as a caller the share
// refuses at admission is not answered from the table: the service judges
// it, NFS4ERR_BAD_SEQID at the owner's last seqid, and the OPEN's own
// retransmission is still answered from the table, from its address mapped
// into IPv6 too, which client rules read as the same address.
func TestAnOpenRetransmittedAsACallerTheShareRefusesIsJudgedByTheService(t *testing.T) {
	for _, n := range narrowings {
		t.Run(n.name, func(t *testing.T) {
			rn := adaptertest.NewRunner(t)
			k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
			f := newFile(t, rn, "f", regularFile)
			rn.Mem.Admit(t, rn.Mem.Store.Share.ID, n.policy(rn.Mem.Admin().Identity.Client))
			cl := nfs40(t, rn, "c40")
			opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
			root, admin := rn.Mem.Store.Root, rn.Mem.Admin()
			args := openArgsOf(3, accessRead, denyNone, cl, "oo", byName("f"))
			first := k.do(admin, 0, root, codeOpen, args, openDue)
			openedAs(t, "the administrator's OPEN at seqid 3", first, flagPOSIX)
			refusedAs(t, "the same OPEN "+n.name, k.do(n.as(admin), 0, root, codeOpen, args, openDue), statusBadSeqid)
			mapped := admin
			mapped.Identity.Client = netip.AddrFrom16(admin.Identity.Client.As16())
			if again := k.do(mapped, 0, root, codeOpen, args, adaptertest.Expect{}); !bytes.Equal(again, first) {
				t.Errorf("the administrator's OPEN retransmitted from %v answered %x, want %x from the table", mapped.Identity.Client, again, first)
			}
		})
	}
}

// A kept CLOSE retransmitted by the same principal as a caller the share
// refuses at admission is not answered from the table: the service judges
// it, NFS4ERR_WRONGSEC under too little protection, and from an address the
// client rules refuse NFS4ERR_BAD_STATEID for the open the first closed.
func TestACloseRetransmittedAsACallerTheShareRefusesIsJudgedByTheService(t *testing.T) {
	for _, n := range narrowings {
		t.Run(n.name, func(t *testing.T) {
			rn := adaptertest.NewRunner(t)
			k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
			f := newFile(t, rn, "f", regularFile)
			rn.Mem.Admit(t, rn.Mem.Store.Share.ID, n.policy(rn.Mem.Admin().Identity.Client))
			args := closeArgsOf(3, quote(opened40(t, rn, nfs40(t, rn, "c40"), "oo", f).State))
			admin := rn.Mem.Admin()
			if got := k.do(admin, 0, f, codeClose, args, closeDue); statusOf(got) != statusOK {
				t.Fatalf("the administrator's CLOSE at seqid 3 answered %x, want NFS4_OK", got)
			}
			if got := k.do(n.as(admin), 0, f, codeClose, args, closeDue); !bytes.Equal(got, opHead(codeClose, n.closed)) {
				t.Errorf("the same CLOSE %s answered %x, want the service's %x", n.name, got, opHead(codeClose, n.closed))
			}
		})
	}
}

// A kept LOCK retransmitted by the same principal as a caller the share
// refuses at admission is not answered from the table, whether it introduces
// a lock owner at its open owner's seqid or comes from the lock owner itself:
// the service judges it, NFS4ERR_BAD_SEQID at the owner's last seqid, and
// the LOCK's own retransmission is still answered from the table, from its
// address mapped into IPv6 too.
func TestALockRetransmittedAsACallerTheShareRefusesIsJudgedByTheService(t *testing.T) {
	for _, n := range narrowings {
		t.Run(n.name, func(t *testing.T) {
			rn := adaptertest.NewRunner(t)
			k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
			f := newFile(t, rn, "f", regularFile)
			rn.Mem.Admit(t, rn.Mem.Store.Share.ID, n.policy(rn.Mem.Admin().Identity.Client))
			cl := nfs40(t, rn, "c40")
			admin := rn.Mem.Admin()
			mapped := admin
			mapped.Identity.Client = netip.AddrFrom16(admin.Identity.Client.As16())
			judged := func(name string, args []byte) []byte {
				t.Helper()
				first := k.do(admin, 0, f, codeLock, args, lockDue)
				lock := stateidAs(t, "the administrator's "+name, codeLock, first)
				if got := k.do(n.as(admin), 0, f, codeLock, args, lockDue); !bytes.Equal(got, opHead(codeLock, statusBadSeqid)) {
					t.Errorf("the same %s %s answered %x, want the service's %x", name, n.name, got, opHead(codeLock, statusBadSeqid))
				}
				if again := k.do(mapped, 0, f, codeLock, args, adaptertest.Expect{}); !bytes.Equal(again, first) {
					t.Errorf("the administrator's %s retransmitted from %v answered %x, want %x from the table", name, mapped.Identity.Client, again, first)
				}
				return lock
			}
			lock := judged("LOCK introducing lo at oo's seqid 3", newOwnerArgsOf(typeWrite, 0, 10, 3, quote(opened40(t, rn, cl, "oo", f).State), 0, cl, "lo"))
			judged("LOCK at lo's seqid 1", existArgsOf(typeWrite, 20, 10, lock, 1))
		})
	}
}

// An NFSv4.0 reply with a status RFC 7530 section 9.1.7 exempts is not kept:
// a CLOSE ahead of its owner's sequence is NFS4ERR_BAD_SEQID, and once the
// owner's OPEN of another file has taken the seqid it skipped, the same
// CLOSE is served, never answered the refusal again.
func TestAnExemptReplyIsNotKept(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	f := newFile(t, rn, "f", regularFile)
	newFile(t, rn, "g", regularFile)
	cl := nfs40(t, rn, "c40")
	ahead := closeArgsOf(4, quote(opened40(t, rn, cl, "oo", f).State)) // the owner's seqids 1 and 2
	admin := rn.Mem.Admin()
	if got := k.do(admin, 0, f, codeClose, ahead, closeDue); !bytes.Equal(got, opHead(codeClose, statusBadSeqid)) {
		t.Errorf("CLOSE at seqid 4 answered %x, want NFS4ERR_BAD_SEQID", got)
	}
	openedAs(t, "OPEN of g at seqid 3", k.do(admin, 0, rn.Mem.Store.Root, codeOpen, openArgsOf(3, accessRead, denyNone, cl, "oo", byName("g")), openDue), flagPOSIX)
	if got := k.do(admin, 0, f, codeClose, ahead, closeDue); statusOf(got) != statusOK {
		t.Errorf("CLOSE at seqid 4 sent again answered %x, want NFS4_OK", got)
	}
}

// A CLOSE retransmitted while the first is held in the service, with no
// duplicate-request cache in front, waits for the first and is answered its
// reply from the table: both answered alike, one Close in the two records
// (RFC 21 section 4.2).
func TestACloseRetransmittedWhileTheFirstRunsIsAnsweredOnce(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	// A second recorder over the same service, so each request is judged
	// against its own calls.
	k2 := k.over(&adaptertest.Runner{Mem: rn.Mem, Faults: rn.Faults, Rec: vfstest.RecordMutations(rn.Faults)})
	f := newFile(t, rn, "f", regularFile)
	args := closeArgsOf(3, quote(opened40(t, rn, nfs40(t, rn, "c40"), "oo", f).State))
	admin := rn.Mem.Admin()
	hold := rn.Faults.Hold(vfs.OpClose)
	firstDone, againDone := make(chan []byte, 1), make(chan []byte, 1)
	go func() { firstDone <- k.do(admin, 0, f, codeClose, args, closeDue) }()
	select {
	case <-hold.Reached():
	case <-time.After(time.Minute):
		hold.Release()
		t.Fatal("the first CLOSE never reached Close")
	}
	go func() { againDone <- k2.do(admin, 0, f, codeClose, args, adaptertest.Expect{}) }()
	select {
	case got := <-againDone:
		t.Errorf("the retransmission answered %x while the first was held, want it to wait", got)
	case <-time.After(retransmitWait):
	}
	hold.Release()
	var first, again []byte
	for _, got := range []struct {
		ch   chan []byte
		into *[]byte
	}{{firstDone, &first}, {againDone, &again}} {
		select {
		case *got.into = <-got.ch:
		case <-time.After(time.Minute):
			t.Fatal("a CLOSE was never answered")
		}
	}
	if want := append(opHead(codeClose, statusOK), invalidQuoted...); !bytes.Equal(first, want) || !bytes.Equal(again, first) {
		t.Errorf("the CLOSE answered %x and its retransmission %x, want both %x", first, again, want)
	}
}

// With the budget spent, keeping a reply evicts the least recently used
// spent one, a CLOSE's, and leaves a live OPEN's, whose retransmission is
// still answered from the table; with no spent reply left, it evicts the
// least recently used live one, an OPEN's, whose retransmission is then
// judged by the service, NFS4ERR_BAD_SEQID (RFC 21 section 4.2).
func TestAFullTableEvictsSpentRepliesFirst(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	b := resources.NewBudget("connection", keptBytes)
	k := newKeeping(t, rn, b, keptBytes)
	files := map[string]vfs.Handle{}
	for _, name := range []string{"f1", "f2", "f3"} {
		files[name] = newFile(t, rn, name, regularFile)
		if len(files[name]) != len(files["f1"]) {
			t.Fatalf("handles of %d and %d bytes: the charges below assume one length", len(files[name]), len(files["f1"]))
		}
	}
	cl := nfs40(t, rn, "c40")
	root, admin := rn.Mem.Store.Root, rn.Mem.Admin()
	openOf := func(owner, file string) []byte { return openArgsOf(1, accessRead, denyNone, cl, owner, byName(file)) }
	charged := func(send func()) int64 {
		before := b.Reserved()
		send()
		return b.Reserved() - before
	}

	var open1, s1, c1 []byte
	openCost := charged(func() {
		open1 = k.do(admin, 0, root, codeOpen, openOf("o1", "f1"), openDue)
		s1 = openedAs(t, "o1's OPEN", open1, flagConfirm|flagPOSIX)
	})
	confirmCost := charged(func() {
		c1 = stateidAs(t, "o1's OPEN_CONFIRM", codeOpenConfirm, k.do(admin, 0, files["f1"], codeOpenConfirm, confirmArgsOf(s1, 2), confirmDue))
	})
	// The CLOSE's reply replaces the OPEN_CONFIRM's under the stateid.
	closeCost := confirmCost + charged(func() {
		if got := k.do(admin, 0, files["f1"], codeClose, closeArgsOf(3, c1), closeDue); statusOf(got) != statusOK {
			t.Fatalf("o1's CLOSE answered %x, want NFS4_OK", got)
		}
	})
	s2 := openedAs(t, "o2's OPEN", k.do(admin, 0, root, codeOpen, openOf("o2", "f2"), openDue), flagConfirm|flagPOSIX)
	stateidAs(t, "o2's OPEN_CONFIRM", codeOpenConfirm, k.do(admin, 0, files["f2"], codeOpenConfirm, confirmArgsOf(s2, 2), confirmDue))

	// Spend the budget but for an OPEN's charge less the CLOSE's.
	fill, err := b.Reserve(keptBytes - b.Reserved() - (openCost - closeCost))
	if err != nil {
		t.Fatal(err)
	}
	defer fill.Release()
	s3 := openedAs(t, "o3's OPEN", k.do(admin, 0, root, codeOpen, openOf("o3", "f3"), openDue), flagConfirm|flagPOSIX)
	if got := b.Reserved(); got != keptBytes {
		t.Errorf("after o3's OPEN the budget holds %d bytes, want all %d: the CLOSE's evicted, the OPEN's charged", got, keptBytes)
	}
	if got := k.do(admin, 0, files["f1"], codeClose, closeArgsOf(3, c1), closeDue); !bytes.Equal(got, opHead(codeClose, statusBadStateid)) {
		t.Errorf("o1's CLOSE retransmitted answered %x, want the service's NFS4ERR_BAD_STATEID: its reply evicted", got)
	}
	if got := k.do(admin, 0, root, codeOpen, openOf("o1", "f1"), adaptertest.Expect{}); !bytes.Equal(got, open1) {
		t.Errorf("o1's OPEN retransmitted answered %x, want %x from the table", got, open1)
	}

	// o1's OPEN, just answered, is the most recently used: o2's is the oldest live.
	stateidAs(t, "o3's OPEN_CONFIRM", codeOpenConfirm, k.do(admin, 0, files["f3"], codeOpenConfirm, confirmArgsOf(s3, 2), confirmDue))
	refusedAs(t, "o2's OPEN retransmitted", k.do(admin, 0, root, codeOpen, openOf("o2", "f2"), openDue), statusBadSeqid)
	if got := k.do(admin, 0, root, codeOpen, openOf("o1", "f1"), adaptertest.Expect{}); !bytes.Equal(got, open1) {
		t.Errorf("o1's OPEN retransmitted again answered %x, want %x from the table", got, open1)
	}
}

// From NFSv4.1 the session's slot answers a retry and the owners' table
// answers nothing: an OPEN sent twice alike is served by the service twice.
func TestAnNFSv41OpenIsNeverAnsweredFromTheTable(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	k := newKeeping(t, rn, resources.NewBudget("connection", keptBytes), keptBytes)
	newFile(t, rn, "f", regularFile)
	c := onSession(t, rn, "c41", 1)
	args := openArgsOf(0, accessRead, denyNone, 0, "oo", byName("f"))
	for _, name := range []string{"the first OPEN", "the second OPEN"} {
		openedAny(t, name, k.do(c, 1, rn.Mem.Store.Root, codeOpen, args, openDue), flagPOSIX)
	}
}

// NFS4ERR_RESOURCE and NFS4ERR_MOVED, from RFC 7530 section 13.
const (
	statusResource = 10018
	statusMoved    = 10019
)

// The statuses whose replies the table keeps none of are exactly RFC 21
// section 4.2's list, which RFC 7530 section 9.1.7 gives, in its order.
func TestTheExemptStatusesAreTheRFCs(t *testing.T) {
	want := []uint32{statusStaleClient, statusStaleStateid, statusBadStateid, statusBadSeqid, statusBadXDR, statusResource, statusNoFileHandle, statusMoved}
	if len(exempt) != len(want) {
		t.Fatalf("%d exempt statuses, want %d", len(exempt), len(want))
	}
	for i, s := range exempt {
		if uint32(s) != want[i] {
			t.Errorf("exempt status %d is %d, want %d", i, s, want[i])
		}
	}
}
