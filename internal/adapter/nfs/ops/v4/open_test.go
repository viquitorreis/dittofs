package v4

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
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
)

// OPEN's code and the statuses its tests read beside the other files', from
// RFC 8881 section 15.1.
const (
	codeOpen          = 18
	statusGrace       = 10013
	statusShareDenied = 10015
	statusBadSeqid    = 10026
	statusNoGrace     = 10033
)

// The share_access and share_deny words and the result flags the tests
// spell, from RFC 8881 sections 18.16.1 and 18.16.2.
const (
	accessRead    = 0x1
	accessWrite   = 0x2
	accessUnknown = 0x4     // a bit no minor version defines
	shareBits     = 0x3     // READ and WRITE, of share_access and of share_deny alike
	wantValueMask = 0xff00  // OPEN4_SHARE_ACCESS_WANT_DELEG_MASK
	wantValueLast = 0x0500  // OPEN4_SHARE_ACCESS_WANT_CANCEL
	wantFlagBits  = 0x30000 // the two want flags
	denyNone      = 0x0
	denyWrite     = 0x2
	denyBoth      = 0x3
	flagConfirm   = 0x2  // OPEN4_RESULT_CONFIRM
	flagPOSIX     = 0x4  // OPEN4_RESULT_LOCKTYPE_POSIX
	flagMayNotify = 0x20 // OPEN4_RESULT_MAY_NOTIFY_LOCK
	openCreate    = 1    // opentype4's OPEN4_CREATE
)

// stateidLen is a stateid4's bytes on the wire: its seqid, then its other.
const stateidLen = wire.XDRUnit + len(stateid4{}.Other)

// openDue is an OPEN due its one Open; refuseDue one due its one Refuse, the
// refusal an NFSv4.0 OPEN makes before any other call.
var (
	openDue   = adaptertest.Expect{Call: vfs.OpOpen}
	refuseDue = adaptertest.Expect{Call: vfs.OpRefuse}
)

// openArgsOf is OPEN4args by hand, OPEN4_NOCREATE: the seqid, share_access
// and share_deny, the open owner named owner of client cl, then the claim.
func openArgsOf(seqid, access, deny uint32, cl vfs.ClientID, owner string, claim []byte) []byte {
	b := append(words(seqid, access, deny), u64(uint64(cl))...)
	b = append(b, opaque([]byte(owner))...)
	return append(append(b, words(0)...), claim...)
}

// claims is open_claim4 by hand for each claim type, on the file named where
// the claim carries a name, under a delegation stateid no delegation has
// where it carries one, and with OPEN_DELEGATE_NONE for CLAIM_PREVIOUS.
var claims = map[string]func(file string) []byte{
	"CLAIM_NULL":          func(f string) []byte { return append(words(0), opaque([]byte(f))...) },
	"CLAIM_PREVIOUS":      func(string) []byte { return words(1, 0) },
	"CLAIM_DELEGATE_CUR":  func(f string) []byte { return append(append(words(2), stateid(1, 7)...), opaque([]byte(f))...) },
	"CLAIM_DELEGATE_PREV": func(f string) []byte { return append(words(3), opaque([]byte(f))...) },
	"CLAIM_FH":            func(string) []byte { return words(4) },
	"CLAIM_DELEG_CUR_FH":  func(string) []byte { return append(words(5), stateid(1, 7)...) },
	"CLAIM_DELEG_PREV_FH": func(string) []byte { return words(6) },
}

// byName is CLAIM_NULL of file.
func byName(file string) []byte { return claims["CLAIM_NULL"](file) }

// recoverByRefusal is open state's RecoverRefusal, the recovery kind of an
// NFSv4.0 client, which learns its loss of state by a refusal.
const recoverByRefusal vfs.RecoveryKind = 2

// recoverNotice is open state's RecoverNotice, an NLM client's recovery kind.
const recoverNotice vfs.RecoveryKind = 4

// nfs40 confirms a client named name as SETCLIENTID and its confirm leave
// one, its record's minor version 0, and answers its ID; an NFSv4.0 member
// is called with no client, which OPEN's Resolve sets from the open owner.
func nfs40(t *testing.T, rn *adaptertest.Runner, name string) vfs.ClientID {
	t.Helper()
	c := rn.Mem.Admin()
	info := vfs.ClientInfo{Protocol: vfs.ProtocolNFSv4, Name: []byte(name), Boot: [8]byte{4}, Adapter: recBytes(t, 0, 0), Recovery: recoverByRefusal}
	p, err := rn.Mem.Propose(t.Context(), c, info)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	info.Proposal = &p
	cl, _, err := rn.Mem.Connect(t.Context(), c, info, &vfstest.Callbacks{})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return cl
}

// smbDelete is the DELETE access right an SMB client asks (MS-SMB2 section
// 2.2.13.1.1), the same bit in pkg/vfs's mask, which spells Windows' rights.
const smbDelete vfs.Access = 0x00010000

// smbCall is an SMB client's call on session s, which an SMB open needs.
func smbCall(t *testing.T, rn *adaptertest.Runner, s uint64) vfs.Call {
	t.Helper()
	c := onSession(t, rn, "smb", s)
	c.Caps = vfs.SMBCaps
	return c
}

// ownedDir makes a directory the admin owns, mode 0777, holding a regular
// file of mode 0666 for each name, and answers it with their handles: a
// directory its files' SMB opens may ask delete through, the admin holding no
// write on the root.
func ownedDir(t *testing.T, rn *adaptertest.Runner, names ...string) (vfs.Handle, []vfs.Handle) {
	t.Helper()
	d := newFile(t, rn, "d", vfs.CreateArgs{Kind: vfs.CreateDir, Attrs: vfs.Attrs{}.WithMode(0o777)})
	var hs []vfs.Handle
	for _, name := range names {
		made, err := rn.Mem.Create(t.Context(), rn.Mem.Admin(), d, []byte(name), vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o666)})
		if err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
		hs = append(hs, made.Handle)
	}
	return d, hs
}

// opened40 opens h for read through the service as owner of NFSv4.0 client
// cl at seqid 1, confirms the open at seqid 2, and answers its reference at
// the seqid the confirm returned.
func opened40(t *testing.T, rn *adaptertest.Runner, cl vfs.ClientID, owner string, h vfs.Handle) vfs.OpenRef {
	t.Helper()
	c := rn.Mem.Admin()
	c.Client = cl
	one, two := uint32(1), uint32(2)
	r, err := rn.Mem.Open(t.Context(), c, vfs.OpenRequest{
		H: h, Disposition: vfs.OpenExisting, Access: vfs.ReadData,
		Owner: vfs.LockOwner{Client: cl, Name: []byte(owner)}, Seqs: vfs.Seqs{Owner: &one},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	seq, err := rn.Mem.ConfirmOpen(t.Context(), c, r.Ref, vfs.Seqs{Owner: &two})
	if err != nil {
		t.Fatalf("ConfirmOpen: %v", err)
	}
	r.Ref.State.Seq = seq
	return r.Ref
}

// openedAs checks got is OPEN's success, written by hand: NFS4_OK, a stateid,
// change_info4 zero with atomic false, the result flags rflags, attrset
// naming set and OPEN_DELEGATE_NONE; it answers the stateid's bytes.
func openedAs(t *testing.T, name string, got []byte, rflags uint32, set ...int) []byte {
	t.Helper()
	return createdAs(t, name, got, 0, 0, rflags, set...)
}

// openedAny is openedAs for an NFSv4.1 OPEN the service may offer a
// delegation: it ends in any one open_delegation4.
func openedAny(t *testing.T, name string, got []byte, rflags uint32, set ...int) []byte {
	t.Helper()
	return createdAny(t, name, got, 0, 0, rflags, set...)
}

// refusedAs checks got is OPEN's failure with status s and nothing past it.
func refusedAs(t *testing.T, name string, got []byte, s uint32) {
	t.Helper()
	if want := opHead(codeOpen, s); !bytes.Equal(got, want) {
		t.Errorf("%s: OPEN answered %x, want %x", name, got, want)
	}
}

// shareLine is one line of testdata/shares.golden.
type shareLine struct {
	minor         core.Version
	access, deny  uint32
	inval         bool
	asked, denied vfs.Access
}

// rightNames are the rights shares.golden names, by their bits in pkg/vfs's
// mask, which spells Windows' access mask (MS-DTYP section 2.4.3, MS-SMB2
// section 2.2.13.1.1), written here apart from pkg/vfs's own names.
var rightNames = map[string]vfs.Access{
	"read-data": 0x1, "write-data": 0x2, "read-attributes": 0x80, "write-attributes": 0x100,
}

// shareLines reads testdata/shares.golden.
func shareLines(t testing.TB) []shareLine {
	t.Helper()
	data, err := os.ReadFile("testdata/shares.golden")
	if err != nil {
		t.Fatal(err)
	}
	hex := func(s string) uint32 {
		n, err := strconv.ParseUint(s, 16, 32)
		if err != nil {
			t.Fatalf("shares.golden: %q: %v", s, err)
		}
		return uint32(n)
	}
	rights := func(s string) vfs.Access {
		var a vfs.Access
		for name := range strings.SplitSeq(s, "+") {
			r, ok := rightNames[name]
			if s != "-" && !ok {
				t.Fatalf("shares.golden: %q names no right", s)
			}
			a |= r
		}
		return a
	}
	var lines []shareLine
	for line := range strings.SplitSeq(string(data), "\n") {
		if line, _, _ = strings.Cut(line, "#"); strings.TrimSpace(line) == "" {
			continue
		}
		f := strings.Fields(line)
		if len(f) != 4 && len(f) != 5 || len(f) == 4 && f[3] != "inval" {
			t.Fatalf("shares.golden: %q is neither a translation nor inval", line)
		}
		l := shareLine{minor: core.Version(hex(f[0])), access: hex(f[1]), deny: hex(f[2]), inval: len(f) == 4}
		if !l.inval {
			l.asked, l.denied = rights(f[3]), rights(f[4])
		}
		lines = append(lines, l)
	}
	if len(lines) == 0 {
		t.Fatal("shares.golden holds no line")
	}
	return lines
}

// Each share_access and share_deny pair translates as the golden file gives
// it: READ and WRITE each with the attribute right RFC 7 section 7.7 implies,
// the want part asking none, and a deny of the data rights alone, never
// delete; every pair outside the protocol's set at its minor version is
// errShareMode, never truncated to the bits that fit (RFC 21 section 11.4).
func TestEachSharePairTranslatesAsTheGoldenFile(t *testing.T) {
	for _, l := range shareLines(t) {
		asked, denied, err := shareMode(l.minor, l.access, l.deny)
		switch {
		case l.inval && err != errShareMode:
			t.Errorf("minor %d, %#x and %#x: translated to %#x and %#x, %v; want errShareMode", l.minor, l.access, l.deny, asked, denied, err)
		case !l.inval && (err != nil || asked != l.asked || denied != l.denied):
			t.Errorf("minor %d, %#x and %#x: translated to %#x and %#x, %v; want %#x and %#x", l.minor, l.access, l.deny, asked, denied, err, l.asked, l.denied)
		}
	}
}

// Each pair of the golden file opens a file of its own through one Open, or
// is NFS4ERR_INVAL with no Open: over NFSv4.1 with no call at all, and over
// NFSv4.0 through one Refuse, so the owner's sequence advances. From NFSv4.1
// the owner's client ID is ignored, the session's client opening, so one no
// client holds is served (RFC 21 sections 4.2 and 11.4, RFC 8881 section
// 18.16.3).
func TestEachSharePairOpensAsTheGoldenFile(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	c41 := onSession(t, rn, "c41", 1)
	cl := nfs40(t, rn, "c40")
	for i, l := range shareLines(t) {
		name := fmt.Sprintf("line %d: minor %d, %#x and %#x", i, l.minor, l.access, l.deny)
		file := fmt.Sprintf("f%d", i)
		newFile(t, rn, file, vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})

		c, id, rflags := c41, vfs.ClientID(0x0123456789), uint32(flagPOSIX)
		refused, opened := adaptertest.Expect{}, openedAny

		if l.minor == 0 {
			c, id, rflags = rn.Mem.Admin(), cl, flagConfirm|flagPOSIX
			refused, opened = refuseDue, openedAs
		}
		args := openArgsOf(1, l.access, l.deny, id, file, byName(file))
		if l.inval {
			refusedAs(t, name, member(t, rn, c, l.minor, rn.Mem.Store.Root, codeOpen, args, refused), statusInval)
			continue
		}

		opened(
			t,
			name,
			member(t, rn, c, l.minor, rn.Mem.Store.Root, codeOpen, args, openDue),
			rflags,
		)
	}
}

// The share reservation reaches the service as asked: an OPEN for read
// denying both is held against an SMB open asking read or write, which is
// refused, but not against one asking delete alone, which NFSv4 cannot deny;
// one denying write alone refuses an SMB open asking write and serves one
// asking read; and the first serves a READ through its stateid and refuses a
// WRITE,
// NFS4ERR_ACCESS, the open granted read alone (RFC 21 section 11.4, RFC 14
// section 2.2).
func TestTheShareReservationReachesTheService(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	d, hs := ownedDir(t, rn, "f", "g")
	f := hs[0]
	c := onSession(t, rn, "c", 1)
	// Each OPEN asks no delegation, which an SMB open beside it would recall.
	s := openedAny(
		t,
		"f: read, deny both",
		member(
			t,
			rn,
			c,
			1,
			d,
			codeOpen,
			openArgsOf(0, accessRead|wantNone, denyBoth, 0, "of", byName("f")),
			openDue,
		),
		flagPOSIX,
	)
	openedAny(
		t,
		"g: read, deny write",
		member(
			t,
			rn,
			c,
			1,
			d,
			codeOpen,
			openArgsOf(0, accessRead|wantNone, denyWrite, 0, "og", byName("g")),
			openDue,
		),
		flagPOSIX,
	)
	smb := smbCall(t, rn, 2)
	for _, w := range []struct {
		file, name string
		access     vfs.Access
		want       error
	}{
		{"f", "read", vfs.ReadData, vfs.ErrShareViolation},
		{"f", "write", vfs.WriteData, vfs.ErrShareViolation},
		{"f", "delete", smbDelete, nil},
		{"g", "read", vfs.ReadData, nil},
		{"g", "write", vfs.WriteData, vfs.ErrShareViolation},
	} {
		_, err := rn.Mem.Open(t.Context(), smb, vfs.OpenRequest{Dir: d, Name: []byte(w.file), Disposition: vfs.OpenExisting, Access: w.access})
		if (w.want == nil) != (err == nil) || w.want != nil && !errors.Is(err, w.want) {
			t.Errorf("%s: an SMB open asking %s beside it answered %v, want %v", w.file, w.name, err, w.want)
		}
	}
	if got := member(t, rn, c, 1, f, codeRead, readArgsOf(s, 0, 4), adaptertest.Expect{}); statusOf(got) != statusOK {
		t.Errorf("READ through the open answered %x, want NFS4_OK", got)
	}
	if got := member(t, rn, c, 1, f, codeWrite, writeArgsOf(s, 0, unstable, []byte("d")), writeDue); statusOf(got) != statusAccess {
		t.Errorf("WRITE through the open for read answered %x, want NFS4ERR_ACCESS", got)
	}
}

// An OPEN asks Open for the data rights its share_access names and no other:
// a non-owner the file's mode lets write and not read opens it for write, and
// one it lets read and not write opens it for read, each refused
// NFS4ERR_ACCESS the other way (RFC 21 section 11.4).
func TestAnOpenAsksOnlyTheRightsItsAccessNames(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	newFile(t, rn, "wo", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o622)})
	newFile(t, rn, "ro", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	a := grantedUser(t, rn)
	a.Client = seed(t, rn, a, "alice", [8]byte{2}, nil)
	a.Session = vfs.SessionRef{ID: 3}
	for i, w := range []struct {
		name, file string
		access     uint32
		want       uint32
	}{
		{"for write, of a file it may write alone", "wo", accessWrite, statusOK},
		{"for read, of a file it may write alone", "wo", accessRead, statusAccess},
		{"for read, of a file it may read alone", "ro", accessRead, statusOK},
		{"for write, of a file it may read alone", "ro", accessWrite, statusAccess},
	} {
		got := member(t, rn, a, 1, rn.Mem.Store.Root, codeOpen, openArgsOf(0, w.access, denyNone, 0, strconv.Itoa(i), byName(w.file)), openDue)
		if w.want == statusOK {
			openedAny(t, w.name, got, flagPOSIX)
			continue
		}
		refusedAs(t, w.name, got, w.want)
	}
}

// An OPEN for write holds write attributes, so a non-owner the file's mode
// lets write sets the client's times through its stateid, as RFC 7 section
// 7.7 lets an open's grant; through an OPEN for read alone the same SETATTR is
// NFS4ERR_ACCESS, the time left as it was (RFC 21 section 11.4).
func TestAnOpenForWriteHoldsWriteAttributes(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o666)})
	a := grantedUser(t, rn)
	a.Client = seed(t, rn, a, "alice", [8]byte{2}, nil)
	a.Session = vfs.SessionRef{ID: 3}
	past := time.Unix(315_532_800, 0)
	for _, w := range []struct {
		name   string
		access uint32
		want   uint32
	}{
		{"for read", accessRead, statusAccess},
		{"for write", accessWrite, statusOK},
	} {
		s := openedAny(
			t,
			w.name,
			member(
				t,
				rn,
				a,
				1,
				rn.Mem.Store.Root,
				codeOpen,
				openArgsOf(0, w.access, denyNone, 0, w.name, byName("f")),
				openDue,
			),
			flagPOSIX,
		)

		got := member(
			t,
			rn,
			a,
			1,
			f,
			codeSetAttr,
			append(bytes.Clone(s), fattrVals(clientTime(past), bitTimeModifySet)...),
			setattrDue,
		)
		if statusOf(got) != w.want {
			t.Errorf("%s: SETATTR of time_modify through the open answered %x, want status %d", w.name, got, w.want)
		}
		if m := file(t, rn, f).Modify.Equal(past); m != (w.want == statusOK) {
			t.Errorf("%s: the modify time set %v, want %v", w.name, m, w.want == statusOK)
		}
	}
}

// claimLine is one line of testdata/claims.golden.
type claimLine struct {
	claim          string
	minor          core.Version
	badXDR         bool
	byName         bool
	reclaim, flush bool
}

// claimLines reads testdata/claims.golden.
func claimLines(t testing.TB) []claimLine {
	t.Helper()
	data, err := os.ReadFile("testdata/claims.golden")
	if err != nil {
		t.Fatal(err)
	}
	var lines []claimLine
	for line := range strings.SplitSeq(string(data), "\n") {
		if line, _, _ = strings.Cut(line, "#"); strings.TrimSpace(line) == "" {
			continue
		}
		f := strings.Fields(line)
		if _, ok := claims[f[0]]; !ok || len(f) < 3 || f[1] != "0" && f[1] != "1" {
			t.Fatalf("claims.golden: %q names no claim and minor version", line)
		}
		l := claimLine{claim: f[0], minor: core.Version(f[1][0] - '0'), badXDR: f[2] == "badxdr"}
		switch {
		case l.badXDR && len(f) == 3:
		case len(f) == 5 && (f[2] == "name" || f[2] == "handle") && (f[3] == "open" || f[3] == "reclaim") && (f[4] == "none" || f[4] == "flush"):
			l.byName, l.reclaim, l.flush = f[2] == "name", f[3] == "reclaim", f[4] == "flush"
		default:
			t.Fatalf("claims.golden: %q is neither a mapping nor badxdr", line)
		}
		lines = append(lines, l)
	}
	if len(lines) == 0 {
		t.Fatal("claims.golden holds no line")
	}
	return lines
}

// Each claim maps as the golden file gives it: a claim carrying a name opens
// it through the current filehandle, a directory; every other opens the
// current filehandle with no directory, and so with Via zero; the reclaims
// set Reclaim; the claims of a delegated open flush while draining, every
// other none; and a claim the minor version does not define does not decode
// (RFC 21 sections 11.4 and 11.5).
func TestEachClaimMapsAsTheGoldenFile(t *testing.T) {
	members := Table(&Handlers{}).Ops[wire.ProcCompound].Members
	cur := vfs.Handle("the current filehandle")
	for _, l := range claimLines(t) {
		name := fmt.Sprintf("%s at minor %d", l.claim, l.minor)
		args := openArgsOf(1, accessRead, denyNone, 0, "oo", claims[l.claim]("f"))
		inv, _, err := members.Ops[codeOpen].Decode(args, l.minor)
		if l.badXDR {
			if err == nil {
				t.Errorf("%s: decoded", name)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		role, want := members.Ops[codeOpen].Role, core.RoleNone
		if inv.Role != nil {
			role = inv.Role(&core.Request{Version: l.minor, State: &protocol.State{Cur: protocol.Current{FH: cur}}})
		}
		if l.flush {
			want = core.RoleFlush
		}
		if role != want {
			t.Errorf("%s: role %d while draining, want %d", name, role, want)
		}
		var a openArgs
		if _, err := a.DecodeWire(args, l.minor); err != nil {
			t.Fatal(err)
		}
		req, err := openRequest(l.minor, cur, a)
		asks := vfs.OpenRequest{Disposition: vfs.OpenExisting, Access: vfs.ReadData | vfs.ReadAttributes, RegularOnly: true, H: cur, Reclaim: l.reclaim}
		if l.minor > 0 {
			asks.Want = vfs.GrantRead // no preference stated, read alone asked
		}
		if l.byName {
			asks.H, asks.Dir, asks.Name = nil, cur, []byte("f")
		}
		if err != nil || !reflect.DeepEqual(req, asks) {
			t.Errorf("%s: asks %+v, %v; want %+v", name, req, err, asks)
		}
	}
}

// Each claim the golden file maps opens its file from the current filehandle
// it names, over NFSv4.0 and NFSv4.1: one that opens, the directory's entry or
// the file itself, makes that file current with the open's stateid; a
// reclaim, from a client that owes none outside any grace, is
// NFS4ERR_NO_GRACE, the service's answer to a reclaim, and leaves the current
// filehandle as it was (RFC 21 sections 5.4 and 11.4, RFC 8881 section
// 16.2.3.1.2).
func TestEachClaimOpensItsFile(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	c41 := onSession(t, rn, "c41", 1)
	cl := nfs40(t, rn, "c40")
	for i, l := range claimLines(t) {
		if l.badXDR {
			continue
		}
		name := fmt.Sprintf("%s at minor %d", l.claim, l.minor)

		c, rflags, opened := c41, uint32(flagPOSIX), openedAny
		if l.minor == 0 {
			c, rflags, opened = rn.Mem.Admin(), flagConfirm|flagPOSIX, openedAs
		}
		from := f
		if l.byName {
			from = rn.Mem.Store.Root
		}
		cp := newCompound(t, rn, c, l.minor)
		protocol.SetFH(cp.r, from)
		got := nfsharness.Member(t, rn, cp.members, codeOpen, cp.r, openArgsOf(1, accessRead, denyNone, cl, strconv.Itoa(i), claims[l.claim]("f")), openDue)
		cur := cp.state().Cur
		if l.reclaim {
			refusedAs(t, name, got, statusNoGrace)
			if !bytes.Equal(cur.FH, from) || cur.HasStateid {
				t.Errorf("%s: the refused reclaim left %+v current, want %v as it was", name, cur, from)
			}
			continue
		}

		s := opened(t, name, got, rflags)
		if !bytes.Equal(cur.FH, f) || !cur.HasStateid || !bytes.Equal(quoteCur(cur.Stateid), s) {
			t.Errorf("%s: left %+v current, want %v with the stateid answered, %x", name, cur, f, s)
		}
	}
}

// quoteCur is a current stateid's bytes as a stateid4 spells them.
func quoteCur(s protocol.Stateid) []byte {
	return append(words(s.Seqid), s.Other[:]...)
}

// The stateid an NFSv4.1 OPEN answers is the one a READ quoting it reaches,
// and the one the current stateid names to a READ after it in the compound,
// as RFC 8881 section 16.2.3.1.2's Figure 4 has it: each reads the file's
// data through the open.
func TestTheStateidAnOpenAnswersIsTheOneAReadReaches(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	put(t, rn, f, 0, []byte("data"))
	c := onSession(t, rn, "c", 1)
	cp := newCompound(t, rn, c, 1)
	protocol.SetFH(cp.r, rn.Mem.Store.Root)
	s := openedAny(
		t,
		"CLAIM_NULL",
		nfsharness.Member(
			t,
			rn,
			cp.members,
			codeOpen,
			cp.r,
			openArgsOf(0, accessRead, denyNone, 0, "oo", byName("f")),
			openDue,
		),
		flagPOSIX,
	)
	read := append(opHead(codeRead, statusOK), append(words(1), opaque([]byte("data"))...)...)
	if got := nfsharness.Member(t, rn, cp.members, codeRead, cp.r, readArgsOf(stateid(1, 0), 0, 4), adaptertest.Expect{}); !bytes.Equal(got, read) {
		t.Errorf("READ under the current stateid after OPEN answered %x, want %x", got, read)
	}
	if got := member(t, rn, c, 1, f, codeRead, readArgsOf(s, 0, 4), adaptertest.Expect{}); !bytes.Equal(got, read) {
		t.Errorf("READ quoting the stateid OPEN answered, %x, answered %x, want %x", s, got, read)
	}
}

// An OPEN for write of a file an SMB client marked read-only, and an OPEN of
// a file an SMB client marked delete pending, each reach Open, which refuses
// them, and are NFS4ERR_ACCESS; an OPEN for read of the read-only file is
// served (RFC 21 sections 11.3 and 11.5).
func TestAnOpenOfAReadOnlyOrDeletePendingFileIsAccess(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	d, hs := ownedDir(t, rn, "ro", "gone")
	ro, gone := hs[0], hs[1]
	setFile(t, rn, ro, vfs.Attrs{}.WithFlags(vfs.FlagReadOnly))
	smb := smbCall(t, rn, 2)
	held, err := rn.Mem.Open(t.Context(), smb, vfs.OpenRequest{Dir: d, Name: []byte("gone"), Disposition: vfs.OpenExisting, Access: smbDelete})
	if err != nil {
		t.Fatalf("the SMB open asking delete: %v", err)
	}
	yes := true
	if _, err := rn.Mem.SetAttr(t.Context(), smb, vfs.Target{H: gone, Open: &held.Ref}, vfs.AttrChange{DeleteOnClose: &yes}); err != nil {
		t.Fatalf("the SMB delete on close: %v", err)
	}
	c := onSession(t, rn, "c", 1)
	for _, w := range []struct {
		name   string
		file   string
		access uint32
		want   uint32
	}{
		{"read-only, for write", "ro", accessWrite, statusAccess},
		{"delete pending, for read", "gone", accessRead, statusAccess},
		{"read-only, for read", "ro", accessRead, statusOK},
	} {
		got := member(t, rn, c, 1, d, codeOpen, openArgsOf(0, w.access, denyNone, 0, w.name, byName(w.file)), openDue)
		if w.want == statusOK {
			openedAny(t, w.name, got, flagPOSIX)
			continue
		}
		refusedAs(t, w.name, got, w.want)
	}
}

// An OPEN of a directory, a symbolic link or a FIFO made through the
// service, by name and, from NFSv4.1, by CLAIM_FH, is refused by its one Open
// for the file's type and answered from the TypeError and the minor version:
// a directory NFS4ERR_ISDIR and a symbolic link NFS4ERR_SYMLINK at both, a
// FIFO NFS4ERR_SYMLINK over NFSv4.0 and NFS4ERR_WRONG_TYPE from NFSv4.1; the
// current filehandle stays as it was, with no stateid. Over NFSv4.0 each
// refusal advances the confirmed owner, so its next OPEN at the next seqid is
// served (RFC 21 section 11.5, RFC 8881 section 18.16.4, RFC 7530 sections
// 9.1.7 and 16.16.6).
func TestAnOpenOfAFileNotRegularIsRefusedForItsType(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	c41 := onSession(t, rn, "c41", 1)
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	seqid := uint32(3)
	for _, c := range []struct {
		name, file string
		args       vfs.CreateArgs
		want       [2]uint32 // at minor versions 0 and 1
	}{
		{"a directory", "d", vfs.CreateArgs{Kind: vfs.CreateDir, Attrs: vfs.Attrs{}.WithMode(0o755)}, [2]uint32{statusIsDir, statusIsDir}},
		{"a symbolic link", "l", vfs.CreateArgs{Kind: vfs.CreateSymlink, Target: []byte("f"), Attrs: vfs.Attrs{}.WithMode(0o777)}, [2]uint32{statusSymlink, statusSymlink}},
		{"a FIFO", "p", vfs.CreateArgs{Kind: vfs.CreateFifo, Attrs: vfs.Attrs{}.WithMode(0o644)}, [2]uint32{statusSymlink, statusWrongType}},
	} {
		h := newFile(t, rn, c.file, c.args)
		got := member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(seqid, accessRead, denyNone, cl, "oo", byName(c.file)), openDue)
		refusedAs(t, fmt.Sprintf("%s by name over NFSv4.0", c.name), got, c.want[0])
		seqid++
		for _, by := range []struct {
			name  string
			from  vfs.Handle
			claim []byte
		}{{"by name", rn.Mem.Store.Root, byName(c.file)}, {"by CLAIM_FH", h, claims["CLAIM_FH"]("")}} {
			cp := newCompound(t, rn, c41, 1)
			protocol.SetFH(cp.r, by.from)
			got := nfsharness.Member(t, rn, cp.members, codeOpen, cp.r, openArgsOf(0, accessRead, denyNone, 0, "oo", by.claim), openDue)
			refusedAs(t, fmt.Sprintf("%s %s over NFSv4.1", c.name, by.name), got, c.want[1])
			if cur := cp.state().Cur; !bytes.Equal(cur.FH, by.from) || cur.HasStateid {
				t.Errorf("%s %s over NFSv4.1: the refused OPEN left %+v current, want %v as it was", c.name, by.name, cur, by.from)
			}
		}
	}
	openedAs(t, "the owner's next OPEN", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(seqid, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagPOSIX)
}

// An SMB open denying write, made through the service, refuses an OPEN for
// write, NFS4ERR_SHARE_DENIED, and serves one for read; an OPEN the service
// holds behind a break is NFS4ERR_DELAY, never refused at once (RFC 21
// sections 5.3 and 11.5).
func TestAnSMBDenyIsShareDeniedAndABreakIsDelay(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	if _, err := rn.Mem.Open(t.Context(), smbCall(t, rn, 2), vfs.OpenRequest{H: f, Disposition: vfs.OpenExisting, Access: vfs.ReadData, Deny: vfs.WriteData}); err != nil {
		t.Fatalf("the SMB open denying write: %v", err)
	}
	c := onSession(t, rn, "c", 1)
	refusedAs(
		t,
		"for write",
		member(
			t,
			rn,
			c,
			1,
			rn.Mem.Store.Root,
			codeOpen,
			openArgsOf(0, accessWrite, denyNone, 0, "w", byName("f")),
			openDue,
		),
		statusShareDenied,
	)
	openedAny(
		t,
		"for read",
		member(
			t,
			rn,
			c,
			1,
			rn.Mem.Store.Root,
			codeOpen,
			openArgsOf(0, accessRead, denyNone, 0, "r", byName("f")),
			openDue,
		),
		flagPOSIX,
	)
	rn.Faults.Fail(vfs.OpOpen, &vfs.Delay{Cause: vfs.DelayRecall})
	refusedAs(t, "behind a break", member(t, rn, c, 1, rn.Mem.Store.Root, codeOpen, openArgsOf(0, accessRead, denyNone, 0, "b", byName("f")), openDue), statusDelay)
}

// An owner's OPEN for write of a file its own open for read denies write to
// is NFS4ERR_SHARE_DENIED, as RFC 8881 section 9.7 counts the owner's own
// opens, and the first open stays as it was: a READ quoting the stateid it
// was answered still reads the file.
func TestAnOpenUpgradeIsRefusedByTheOwnersOwnDeny(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o666)})
	put(t, rn, f, 0, []byte("data"))
	c := onSession(t, rn, "c", 1)
	s := openedAny(
		t,
		"read, deny write",
		member(
			t,
			rn,
			c,
			1,
			rn.Mem.Store.Root,
			codeOpen,
			openArgsOf(0, accessRead, denyWrite, 0, "o1", byName("f")),
			openDue,
		),
		flagPOSIX,
	)
	refusedAs(
		t,
		"write, deny none",
		member(
			t,
			rn,
			c,
			1,
			rn.Mem.Store.Root,
			codeOpen,
			openArgsOf(0, accessWrite, denyNone, 0, "o1", byName("f")),
			openDue,
		),
		statusShareDenied,
	)
	read := append(opHead(codeRead, statusOK), append(words(1), opaque([]byte("data"))...)...)
	if got := member(t, rn, c, 1, f, codeRead, readArgsOf(s, 0, 4), adaptertest.Expect{}); !bytes.Equal(got, read) {
		t.Errorf("READ quoting the first open's stateid %x after the refused OPEN answered %x, want %x", s, got, read)
	}
}

// After the service restarted, an NFSv4.0 client that held an open reclaims
// it in the grace that began, by CLAIM_PREVIOUS from a new open owner: the
// reclaim is granted under the shard's new grace instance and answered
// without OPEN4_RESULT_CONFIRM, which a new owner's other opens carry; an
// OPEN that reclaims nothing is NFS4ERR_GRACE then (RFC 21 sections 4.2 and
// 5.4, RFC 7530 section 16.16.5).
func TestAReclaimInGraceAsksNoConfirm(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	held := opened40(t, rn, nfs40(t, rn, "c40"), "o1", f).State
	mem := rn.Mem.Restart(t)
	faults := vfstest.Faults(mem)
	rn = &adaptertest.Runner{Mem: mem, Faults: faults, Rec: vfstest.RecordMutations(faults)}
	cl := nfs40(t, rn, "c40") // the client's SETCLIENTID and confirm after the restart
	got := member(t, rn, rn.Mem.Admin(), 0, f, codeOpen, openArgsOf(1, accessRead, denyNone, cl, "o2", claims["CLAIM_PREVIOUS"]("")), openDue)
	s := openedAs(t, "the reclaim", got, flagPOSIX)
	if inst := s[wire.XDRUnit] >> otherTagBits; inst == held.Instance {
		t.Errorf("the reclaim's stateid %x carries the grace instance %d the lost open had", s, inst)
	}
	refusedAs(t, "an open in grace", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(1, accessRead, denyNone, cl, "o3", byName("f")), openDue), statusGrace)
}

// Until its OPEN_CONFIRM, a new NFSv4.0 owner's second OPEN, at a seqid out of
// order, is served and replaces the first: the first open is gone, its
// confirm NFS4ERR_BAD_STATEID through the service, and the second confirms
// (RFC 21 section 4.2, RFC 7530 section 16.18.5).
func TestAnUnconfirmedOwnersOpenReplacesItsFirst(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	cl := nfs40(t, rn, "c40")
	var refs [2]vfs.OpenRef
	for i, seqid := range []uint32{1, 5} {
		cp := newCompound(t, rn, rn.Mem.Admin(), 0)
		protocol.SetFH(cp.r, rn.Mem.Store.Root)
		got := nfsharness.Member(t, rn, cp.members, codeOpen, cp.r, openArgsOf(seqid, accessRead, denyNone, cl, "oo", byName("f")), openDue)
		s := openedAs(t, fmt.Sprintf("the OPEN at seqid %d", seqid), got, flagConfirm|flagPOSIX)
		ref, err := vfs.DecodeStateID(binary.BigEndian.Uint32(s), [len(stateid4{}.Other)]byte(s[wire.XDRUnit:]))
		if err != nil {
			t.Fatal(err)
		}
		ref.Handle = cp.state().Cur.FH
		refs[i] = ref
	}
	c := rn.Mem.Admin()
	c.Client = cl
	six := uint32(6)
	if _, err := rn.Mem.ConfirmOpen(t.Context(), c, refs[0], vfs.Seqs{Owner: &six}); !errors.Is(err, &vfs.StateError{Kind: vfs.StateBadState}) {
		t.Errorf("the first open's confirm answered %v, want BadState: it was released", err)
	}
	if _, err := rn.Mem.ConfirmOpen(t.Context(), c, refs[1], vfs.Seqs{Owner: &six}); err != nil {
		t.Errorf("the second open's confirm answered %v, want it confirmed", err)
	}
}

// An NFSv4.0 OPEN naming a client NFSv4.0 did not confirm, one EXCHANGE_ID
// confirmed for NFSv4.1, a client of another protocol, NLM's, or a client ID
// no client holds, is
// NFS4ERR_STALE_CLIENTID, read from the record before any call, so no Open
// and no Refuse is recorded (RFC 21 section 5.2 rule 5).
func TestAnNFSv40OpenOfAClientNFSv40DidNotConfirmIsStale(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	nlm := rn.Mem.Admin()
	nlm.Caps = vfs.NLMCaps
	host, _, err := rn.Mem.Connect(t.Context(), nlm, vfs.ClientInfo{Protocol: vfs.ProtocolNLM, Name: []byte("host"), Boot: [8]byte{5}, Recovery: recoverNotice}, &vfstest.Callbacks{})
	if err != nil {
		t.Fatalf("Connect of an NLM client: %v", err)
	}
	for _, w := range []struct {
		name string
		cl   vfs.ClientID
	}{
		{"confirmed by EXCHANGE_ID", seed(t, rn, rn.Mem.Admin(), "c41", [8]byte{1}, recBytes(t, 1, 0))},
		{"an NLM client", host},
		{"held by no client", 0x0123456789},
	} {
		for _, access := range []uint32{accessRead, accessUnknown} {
			got := member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(1, access, denyNone, w.cl, "oo", byName("f")), adaptertest.Expect{})
			refusedAs(t, fmt.Sprintf("%s, share_access %#x", w.name, access), got, statusStaleClient)
		}
	}
}

// An NFSv4.0 OPEN whose client record the service does not read answers the
// service's refusal, NFS4ERR_DELAY for a transient one, never a stale client
// ID, through one Refuse, which advances the confirmed owner, as RFC 7530
// section 9.1.7 asks for a status outside its list: the owner's next OPEN,
// at the next seqid, is served (RFC 21 sections 4.2 and 5.2 rule 5).
func TestAnNFSv40OpenWhoseRecordFailsAnswersItsRefusal(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	rn.Faults.Fail(vfs.OpRecord, vfs.ErrDelay)
	refusedAs(t, "Record delayed at seqid 3", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(3, accessRead, denyNone, cl, "oo", byName("f")), refuseDue), statusDelay)
	openedAs(t, "the next OPEN at seqid 4", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(4, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagPOSIX)
}

// An OPEN whose claim names "" is NFS4ERR_INVAL, and one naming "." or ".."
// NFS4ERR_BADNAME, before any Open: over NFSv4.1 with no call, and over
// NFSv4.0 through one Refuse each, so a confirmed owner's next OPEN at the
// next seqid is served (RFC 8881 section 18.16.3, RFC 21 section 4.2, RFC
// 7530 section 9.1.7).
func TestAnOpenOfABadNameIsRefusedBeforeAnyCall(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	c41 := onSession(t, rn, "c41", 1)
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	names := []struct {
		name string
		want uint32
	}{{"", statusInval}, {".", statusBadName}, {"..", statusBadName}}
	for i, w := range names {
		refusedAs(t, fmt.Sprintf("%q over NFSv4.1", w.name), member(t, rn, c41, 1, rn.Mem.Store.Root, codeOpen, openArgsOf(0, accessRead, denyNone, 0, "oo", byName(w.name)), adaptertest.Expect{}), w.want)
		refusedAs(t, fmt.Sprintf("%q over NFSv4.0", w.name), member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(uint32(3+i), accessRead, denyNone, cl, "oo", byName(w.name)), refuseDue), w.want)
	}
	next := uint32(3 + len(names))
	openedAs(t, "the next OPEN", member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, openArgsOf(next, accessRead, denyNone, cl, "oo", byName("f")), openDue), flagPOSIX)
}

// An NFSv4.0 OPEN of a confirmed owner that the adapter refuses, an unknown
// share_access bit or an EXCLUSIVE4_1 create, is answered its refusal through one Refuse,
// which advances the owner, so the owner's next OPEN at the next seqid is
// served; the same refusal out of sequence is NFS4ERR_BAD_SEQID and advances
// nothing (RFC 21 section 4.2, RFC 7530 section 9.1.7).
func TestAnNFSv40RefusalAdvancesTheOwner(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	cl := nfs40(t, rn, "c40")
	opened40(t, rn, cl, "oo", f) // the owner's seqids 1 and 2
	for _, w := range []struct {
		name string
		args []byte
		want uint32
	}{
		{"an unknown bit at seqid 3", openArgsOf(3, accessUnknown|accessRead, denyNone, cl, "oo", byName("f")), statusInval},
		{"an unknown bit at seqid 9", openArgsOf(9, accessUnknown|accessRead, denyNone, cl, "oo", byName("f")), statusBadSeqid},
		{"the next OPEN at seqid 4", openArgsOf(4, accessRead, denyNone, cl, "oo", byName("f")), statusOK},
		{"an EXCLUSIVE4_1 at seqid 5", openCreateArgs(5, accessRead, denyNone, cl, "oo", exclusive1([8]byte{1}, fattrVals(nil)), byName("f")), statusInval},
		{"the next OPEN at seqid 6", openArgsOf(6, accessRead, denyNone, cl, "oo", byName("f")), statusOK},
	} {
		if w.want == statusOK {
			openedAs(t, w.name, member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, w.args, openDue), flagPOSIX)
			continue
		}
		refusedAs(t, w.name, member(t, rn, rn.Mem.Admin(), 0, rn.Mem.Store.Root, codeOpen, w.args, refuseDue), w.want)
	}
}

// OPEN's row serves every minor version, needs the current filehandle, is
// none while draining but for its per-request role, and is not cacheable: a
// seqid-bearing request's duplicate is answered from its owner's last reply
// (RFC 21 sections 4.2 and 11.5, RFC 7530 section 9.1.7).
func TestTheOpenRowsColumns(t *testing.T) {
	op := Table(&Handlers{}).Ops[wire.ProcCompound].Members.Ops[codeOpen]
	if op == nil || op.Name != "OPEN" {
		t.Fatalf("code %d's row is %+v, want OPEN", codeOpen, op)
	}
	if want := (core.Range{First: 0, Last: 2}); op.Versions != want || op.Needs != core.NeedsFH || op.Role != core.RoleNone || op.Cacheable {
		t.Errorf("OPEN serves %+v, needs %#x, role %d, cacheable %v; want %+v, the filehandle, none, false", op.Versions, op.Needs, op.Role, op.Cacheable, want)
	}
}

// setStateid makes the file and the stateid pkg/vfs's codec spells current,
// and answers that stateid, spelled here by hand; the zero StateRef, which the
// codec spells as the anonymous stateid, and a state the codec refuses are
// errUnspelled, the current filehandle and stateid left as they were (RFC 8881
// section 16.2.3.1.2).
func TestSetStateidSetsWhatTheCodecSpells(t *testing.T) {
	before := protocol.Current{FH: vfs.Handle("dir"), HasStateid: true, Stateid: protocol.Stateid{Seqid: 3}}
	for _, ref := range []vfs.StateRef{{}, {Type: vfs.StateOpen, Instance: 1 << 5, Token: 1}} {
		r := &core.Request{State: &protocol.State{Cur: before}}
		if s, err := setStateid(r, vfs.Handle("f"), ref); err != errUnspelled || s != (stateid4{}) || !reflect.DeepEqual(r.State.(*protocol.State).Cur, before) {
			t.Errorf("%+v: answered %+v, %v, current %+v; want errUnspelled and %+v kept", ref, s, err, r.State.(*protocol.State).Cur, before)
		}
	}
	ref := vfs.StateRef{Type: vfs.StateOpen, Shard: 2, Instance: 3, Token: 0x0123456789abcdef, Seq: 4}
	r := &core.Request{State: &protocol.State{Cur: before}}
	s, err := setStateid(r, vfs.Handle("f"), ref)
	cur := r.State.(*protocol.State).Cur
	if err != nil || !bytes.Equal(quoteCur(protocol.Stateid(s)), quote(ref)) || !bytes.Equal(cur.FH, vfs.Handle("f")) || !cur.HasStateid || cur.Stateid != protocol.Stateid(s) {
		t.Errorf("answered %+v, %v, current %+v; want %x current on f", s, err, cur, quote(ref))
	}
}

// The open owner's bound, which the xdr tag spells as a number, is the
// longest owner name RFC 14 holds, wire.MaxClientName.
func TestTheOwnerTagIsTheLongestOwnerName(t *testing.T) {
	f, _ := reflect.TypeFor[stateOwner]().FieldByName("Owner")
	if want := fmt.Sprintf("max=%d", wire.MaxClientName); !slices.Contains(strings.Split(f.Tag.Get("xdr"), ","), want) {
		t.Errorf("stateOwner.Owner tag = %q, want %s", f.Tag.Get("xdr"), want)
	}
}

// The captured OPENs decode to the arguments written here by hand from
// RFC 8881 section 18.16.1, each an UNCHECKED4 create of nfs4-file setting
// size and mode; its NFSv4.0 result encodes byte for byte, and its NFSv4.1
// one but for the write delegation, which TestDelegationGolden checks. The
// captured creates are served through one Open each, the NFSv4.1 one stating
// no want of a delegation: over NFSv4.1 the OPEN creates the
// file with the mode, answering the directory's change and the mode alone as
// set; over NFSv4.0, its client ID made the confirmed client's, the file then
// exists, so the OPEN opens it and its size of zero truncates it (RFC 20
// section 5.4, RFC 8881 section 18.16.3).
func TestOpenCodecReadsCaptures(t *testing.T) {
	const ownerLen = 28 // each capture's open owner, in bytes
	createAttrs := fattr{Mask: [3]uint32{1 << bitSize, 1 << (bitMode - 32)}, Mode: 0o644}
	captures := []struct {
		capture       string
		minor         core.Version
		at, end       int // OPEN's arguments in the call
		clientID      uint64
		ownerAt       int
		result, until int // OPEN4resok in the reply, less its delegation
		res           openResOk
	}{
		{"knfsd-nfs4-nfs40", 0, 108, 216, 0xe1ff066b3fe70701, 132, 52, 104, openResOk{
			Stateid: stateid4{Seqid: 1, Other: [12]byte{0xe1, 0xff, 0x06, 0x6b, 0x3f, 0xe7, 0x07, 0x01, 0x01}},
			Cinfo:   changeInfo{Atomic: true, Before: 0x6b0700f91910ab1a, After: 0x6b0700fa309bbb09},
			Rflags:  flagConfirm | flagPOSIX, Attrset: createAttrs.Mask,
		}},
		{"knfsd-nfs4-nfs41", 1, 144, 252, 0xe1ff066b44e70701, 168, 96, 148, openResOk{
			Stateid: stateid4{Seqid: 1, Other: [12]byte{0xe1, 0xff, 0x06, 0x6b, 0x44, 0xe7, 0x07, 0x01, 0x01}},
			Cinfo:   changeInfo{Atomic: true, Before: 0x6b0700fd36901c78, After: 0x6b0700ff13efbc91},
			Rflags:  flagMayNotify | flagPOSIX, Attrset: createAttrs.Mask,
		}},
	}
	for _, c := range captures {
		call, reply := golden(t, c.capture+"-open-call"), golden(t, c.capture+"-open-reply")
		if op := binary.BigEndian.Uint32(call[c.at-wire.XDRUnit:]); op != codeOpen {
			t.Fatalf("%s: the code before the arguments reads %d, want OPEN", c.capture, op)
		}
		want := openArgs{
			ShareAccess: accessWrite,
			Owner:       stateOwner{ClientID: c.clientID, Owner: call[c.ownerAt : c.ownerAt+ownerLen]},
			How:         openFlag{Type: openCreate, Create: createHow{Unchecked: createAttrs}},
			Claim:       openClaim{File: component{Name: []byte("nfs4-file")}},
		}
		var got openArgs
		if n, err := got.DecodeWire(call[c.at:c.end], c.minor); err != nil || n != c.end-c.at || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: read %d bytes of %d, %v:\n  %+v\nwant\n  %+v", c.capture, n, c.end-c.at, err, got, want)
		}
		var out resources.Buf
		res := c.res
		if err := (&openRes{Ok: &res}).EncodeWire(c.minor, &out); err != nil {
			t.Fatal(err)
		}
		if enc := out.B[:len(out.B)-wire.XDRUnit]; !bytes.Equal(enc, reply[c.result:c.until]) {
			t.Errorf("%s: OPEN4resok encodes as %x, the capture %x", c.capture, enc, reply[c.result:c.until])
		}
	}

	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	c40, c41 := captures[0], captures[1]
	before := change(t, rn, root)
	args := bytes.Clone(golden(t, c41.capture+"-open-call")[c41.at:c41.end])
	// share_access follows seqid; it asks no delegation, which put would recall.
	binary.BigEndian.PutUint32(
		args[wire.XDRUnit:],
		binary.BigEndian.Uint32(args[wire.XDRUnit:])|wantNone,
	)
	got, made := opening(t, rn, onSession(t, rn, "c41", 1), 1, root, args, openDue)
	createdAny(t, "NFSv4.1", got, before, change(t, rn, root), flagPOSIX, bitMode)
	if f := file(t, rn, made); f.Mode&0o7777 != 0o644 {
		t.Errorf("the file made: mode %o, want 644", f.Mode)
	}
	put(t, rn, made, 0, []byte("data"))
	args = bytes.Clone(golden(t, c40.capture+"-open-call")[c40.at:c40.end])
	// The client ID follows seqid, share_access and share_deny, a word each.
	binary.BigEndian.PutUint64(args[3*wire.XDRUnit:], uint64(nfs40(t, rn, "c40")))
	openedAs(t, "NFSv4.0", member(t, rn, rn.Mem.Admin(), 0, root, codeOpen, args, openDue), flagConfirm|flagPOSIX, bitSize)
	if f := file(t, rn, made); f.Size != 0 {
		t.Errorf("the file opened: size %d, want 0", f.Size)
	}
}
