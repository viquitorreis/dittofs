package v4

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsharness"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// The createmode4 values the tests spell (RFC 8881 section 18.16.1), and the
// status and attribute numbers they read beside the other files' (RFC 8881
// sections 15.1, 5.6 and 5.7): bitNotServed is an attribute this server
// serves at no minor version, the first past the mask's three words.
const (
	modeUnchecked  = 0
	modeGuarded    = 1
	modeExclusive  = 2
	modeExclusive1 = 3
	bitTimeCreate  = 50
	bitNotServed   = 96
)

// openCreateArgs is OPEN4args by hand as openArgsOf spells it, but
// OPEN4_CREATE with how, a createhow4.
func openCreateArgs(seqid, access, deny uint32, cl vfs.ClientID, owner string, how, claim []byte) []byte {
	b := append(words(seqid, access, deny), u64(uint64(cl))...)
	b = append(b, opaque([]byte(owner))...)
	return append(append(append(b, words(openCreate)...), how...), claim...)
}

// withAttrs is the createhow4 of mode, UNCHECKED4 or GUARDED4, carrying attrs,
// a fattr4; exclusive is EXCLUSIVE4's, carrying verifier v; exclusive1 is
// EXCLUSIVE4_1's, carrying v and attrs.
func withAttrs(mode uint32, attrs []byte) []byte { return append(words(mode), attrs...) }

func exclusive(v [8]byte) []byte { return append(words(modeExclusive), v[:]...) }

func exclusive1(v [8]byte, attrs []byte) []byte {
	return append(append(words(modeExclusive1), v[:]...), attrs...)
}

// createdAs checks got is the success of an OPEN that created its file,
// written by hand: NFS4_OK, a stateid, change_info4 with atomic false and the
// directory's change before and after, the result flags rflags, attrset
// naming set and OPEN_DELEGATE_NONE; it answers the stateid's bytes.
func createdAs(t *testing.T, name string, got []byte, before, after uint64, rflags uint32, set ...int) []byte {
	t.Helper()

	s, d := created(t, name, got, before, after, rflags, set...)
	if !bytes.Equal(d, words(delegNone)) {
		t.Fatalf("%s: OPEN answered the delegation %x, want OPEN_DELEGATE_NONE", name, d)
	}

	return s
}

// createdAny is createdAs for an NFSv4.1 OPEN the service may offer a
// delegation: it ends in any one open_delegation4.
func createdAny(
	t *testing.T,
	name string,
	got []byte,
	before, after uint64,
	rflags uint32,
	set ...int,
) []byte {
	t.Helper()
	s, _ := created(t, name, got, before, after, rflags, set...)

	return s
}

// created checks got as createdAs does up to its attrset, then that one
// open_delegation4 ends it, and answers the stateid's bytes and the
// delegation's.
func created(
	t *testing.T,
	name string,
	got []byte,
	before, after uint64,
	rflags uint32,
	set ...int,
) (stateid, deleg []byte) {
	t.Helper()
	head := opHead(codeOpen, statusOK)
	m := mask(set...)
	tail := append(append(append(words(0), u64(before)...), u64(after)...), words(rflags, uint32(len(m)))...)
	tail = append(tail, words(m...)...)
	at := len(head) + stateidLen

	end := at + len(tail)
	if len(got) < end || !bytes.Equal(got[:len(head)], head) || !bytes.Equal(got[at:end], tail) {
		t.Fatalf("%s: OPEN answered %x, want NFS4_OK, a stateid, then %x", name, got, tail)
	}

	var d openDelegation
	if n, err := d.DecodeWire(got[end:], 1); err != nil || n != len(got)-end {
		t.Fatalf(
			"%s: OPEN answered %x past attrset, %v, want one open_delegation4",
			name,
			got[end:],
			err,
		)
	}

	return got[len(head):at], got[end:]
}

// opening runs OPEN over args as c at minor version minor in directory dir,
// due e, and answers its result and the current filehandle it left.
func opening(t *testing.T, rn *adaptertest.Runner, c vfs.Call, minor core.Version, dir vfs.Handle, args []byte, e adaptertest.Expect) ([]byte, vfs.Handle) {
	t.Helper()
	cp := newCompound(t, rn, c, minor)
	protocol.SetFH(cp.r, dir)
	got := nfsharness.Member(t, rn, cp.members, codeOpen, cp.r, args, e)
	return got, cp.state().Cur.FH
}

// Each createmode4 asks the Open written here, at the minor versions that
// define it: UNCHECKED4 opens or creates, an existing file truncated where
// its createattrs set size to zero; GUARDED4 creates; EXCLUSIVE4 and
// EXCLUSIVE4_1 create with their verifier, the attributes left to
// createAttrs, an EXCLUSIVE4_1 taking each attribute suppattr_exclcreat
// names at its minor version, acl among them and mode_umask at NFSv4.2;
// EXCLUSIVE4_1 under NFSv4.0, or setting an attribute outside
// suppattr_exclcreat, dacl, mode_set_masked, mode_umask under NFSv4.1 or one
// not served, and a create whose claim names no file are errCreateHow (RFC
// 8881 section 18.16.3, RFC 21 section 11.3 and Appendix B).
func TestEachCreateModeAsksItsOpen(t *testing.T) {
	cur := vfs.Handle("the current filehandle")
	v := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	none := fattrVals(nil)
	mode := fattrVals(words(0o600), bitMode)
	regular := vfs.CreateArgs{Kind: vfs.CreateRegular}
	verified := vfs.CreateArgs{Kind: vfs.CreateRegular, Verifier: &v}
	cases := []struct {
		name  string
		minor core.Version
		how   []byte
		claim string
		d     vfs.Disposition
		ca    vfs.CreateArgs
		err   error
	}{
		{"UNCHECKED4", 0, withAttrs(modeUnchecked, none), "CLAIM_NULL", vfs.OpenOrCreate, regular, nil},
		{"UNCHECKED4", 1, withAttrs(modeUnchecked, mode), "CLAIM_NULL", vfs.OpenOrCreate, regular, nil},
		{"UNCHECKED4 of size 0", 1, withAttrs(modeUnchecked, fattrVals(u64(0), bitSize)), "CLAIM_NULL", vfs.OverwriteOrCreate, regular, nil},
		{"UNCHECKED4 of size 5", 1, withAttrs(modeUnchecked, fattrVals(u64(5), bitSize)), "CLAIM_NULL", vfs.OpenOrCreate, regular, nil},
		{"GUARDED4", 0, withAttrs(modeGuarded, mode), "CLAIM_NULL", vfs.CreateNew, regular, nil},
		{"GUARDED4 of size 0", 1, withAttrs(modeGuarded, fattrVals(u64(0), bitSize)), "CLAIM_NULL", vfs.CreateNew, regular, nil},
		{"EXCLUSIVE4", 0, exclusive(v), "CLAIM_NULL", vfs.CreateNew, verified, nil},
		{"EXCLUSIVE4", 1, exclusive(v), "CLAIM_NULL", vfs.CreateNew, verified, nil},
		{"EXCLUSIVE4_1 with mode", 1, exclusive1(v, mode), "CLAIM_NULL", vfs.CreateNew, verified, nil},
		{"EXCLUSIVE4_1 with owner and times", 1, exclusive1(v, fattrVals(append(append(opaque([]byte("0")), opaque([]byte("0"))...), append(serverTime, serverTime...)...), bitOwner, bitOwnerGroup, bitTimeAccessSet, bitTimeModifySet)), "CLAIM_NULL", vfs.CreateNew, verified, nil},
		{"EXCLUSIVE4_1 with acl", 1, exclusive1(v, fattrVals(aces(everyoneR), bitACL)), "CLAIM_NULL", vfs.CreateNew, verified, nil},
		{"EXCLUSIVE4_1 with mode_umask", 2, exclusive1(v, fattrVals(modeUmask4(0o644, 0o022), bitModeUmask)), "CLAIM_NULL", vfs.CreateNew, verified, nil},
		{"EXCLUSIVE4_1 under NFSv4.0", 0, exclusive1(v, none), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with dacl", 1, exclusive1(v, fattrVals(acl41(0, everyoneR), bitDACL)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with mode_set_masked", 2, exclusive1(v, fattrVals(words(0o640, 0o007), bitModeSetMasked)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with mode_umask", 1, exclusive1(v, fattrVals(modeUmask4(0o644, 0o022), bitModeUmask)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with size", 1, exclusive1(v, fattrVals(u64(0), bitSize)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with time_create", 1, exclusive1(v, fattrVals(append(u64(1), words(0)...), bitTimeCreate)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with suppattr_exclcreat", 1, exclusive1(v, fattrVals(words(0), bitSuppattrExclcreat)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4_1 with an attribute not served", 1, exclusive1(v, fattrVals(words(0), bitNotServed)), "CLAIM_NULL", 0, vfs.CreateArgs{}, errCreateHow},
		{"UNCHECKED4 delegate cur", 1, withAttrs(modeUnchecked, none), "CLAIM_DELEGATE_CUR", vfs.OpenOrCreate, regular, nil},
		{"UNCHECKED4 delegate prev", 0, withAttrs(modeUnchecked, none), "CLAIM_DELEGATE_PREV", vfs.OpenOrCreate, regular, nil},
		{"UNCHECKED4 previous", 0, withAttrs(modeUnchecked, none), "CLAIM_PREVIOUS", 0, vfs.CreateArgs{}, errCreateHow},
		{"UNCHECKED4 fh", 1, withAttrs(modeUnchecked, none), "CLAIM_FH", 0, vfs.CreateArgs{}, errCreateHow},
		{"GUARDED4 deleg cur fh", 1, withAttrs(modeGuarded, none), "CLAIM_DELEG_CUR_FH", 0, vfs.CreateArgs{}, errCreateHow},
		{"EXCLUSIVE4 deleg prev fh", 1, exclusive(v), "CLAIM_DELEG_PREV_FH", 0, vfs.CreateArgs{}, errCreateHow},
	}
	for _, c := range cases {
		name := fmt.Sprintf("%s at minor %d", c.name, c.minor)
		var a openArgs
		if _, err := a.DecodeWire(openCreateArgs(1, accessWrite, denyNone, 0, "oo", c.how, claims[c.claim]("f")), c.minor); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		req, err := openRequest(c.minor, cur, a)
		if c.err != nil {
			if err != c.err {
				t.Errorf("%s: asks %+v, %v; want %v", name, req, err, c.err)
			}
			continue
		}
		asks := vfs.OpenRequest{Dir: cur, Name: []byte("f"), Disposition: c.d, Create: c.ca, Access: vfs.WriteData | vfs.WriteAttributes, RegularOnly: true, Reclaim: c.claim == "CLAIM_DELEGATE_PREV"}
		if c.minor > 0 {
			asks.Want = vfs.GrantRead | vfs.GrantWrite // no preference stated
		}
		if err != nil || !reflect.DeepEqual(req, asks) {
			t.Errorf("%s: asks %+v, %v; want %+v", name, req, err, asks)
		}
	}
}

// An UNCHECKED4 OPEN of a missing name creates the file with its createattrs,
// translated as SETATTR's are, through one Open, and answers the directory's
// change before and after it with the attributes set; of a name that exists
// it opens the file, its createattrs unused, answering change_info4 zero and
// no attribute set, but for a size of zero, which truncates the file and is
// answered as set; a create never answers a size as set (RFC 8881 section
// 18.16.3, RFC 21 section 11.3).
func TestAnUncheckedOpenCreatesOrOpens(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	put(t, rn, f, 0, []byte("data"))
	c := onSession(t, rn, "c", 1)
	past := time.Unix(315_532_800, 123_456_789)

	before := change(t, rn, root)
	attrs := fattrVals(
		append(append(u64(5), words(0o640)...), clientTime(past)...),
		bitSize,
		bitMode,
		bitTimeModifySet,
	)
	got, fh := opening(
		t,
		rn,
		c,
		1,
		root,
		openCreateArgs(
			0,
			accessWrite,
			denyNone,
			0,
			"oo",
			withAttrs(modeUnchecked, attrs),
			byName("n"),
		),
		openDue,
	)
	createdAny(
		t,
		"the create",
		got,
		before,
		change(t, rn, root),
		flagPOSIX,
		bitMode,
		bitTimeModifySet,
	)
	made, nf, err := rn.Mem.Lookup(t.Context(), rn.Mem.Admin(), root, []byte("n"))
	if err != nil || !bytes.Equal(fh, made) || nf.Mode&0o7777 != 0o640 || !nf.Modify.Equal(past) || nf.Size != 0 {
		t.Errorf("the new file %x: mode %o, modify %v, size %d, %v; want current %x, 640, %v and 0", made, nf.Mode, nf.Modify, nf.Size, err, fh, past)
	}

	for _, w := range []struct {
		name  string
		attrs []byte
		size  int64
		set   []int
	}{
		{"a mode", fattrVals(words(0o600), bitMode), 4, nil},
		{"a size of 5", fattrVals(u64(5), bitSize), 4, nil},
		{"a size of 0", fattrVals(u64(0), bitSize), 0, []int{bitSize}},
	} {
		got, fh := opening(t, rn, c, 1, root, openCreateArgs(0, accessWrite, denyNone, 0, "oo", withAttrs(modeUnchecked, w.attrs), byName("f")), openDue)
		openedAny(t, "the open with "+w.name, got, flagPOSIX, w.set...)
		if g := file(t, rn, f); !bytes.Equal(fh, f) || g.Mode&0o7777 != 0o644 || g.Size != w.size {
			t.Errorf("the open with %s: current %x, mode %o, size %d; want %x, 644 and %d", w.name, fh, g.Mode, g.Size, f, w.size)
		}
	}
}

// An UNCHECKED4 OPEN asking read alone whose size of zero truncates its file
// holds read alone, the truncate's write right decided but not held: it is
// offered no write delegation, and another owner's OPEN denying write beside
// it is granted (RFC 8881 section 18.16.3, RFC 21 section 11.4).
func TestATruncatingReadOpenHoldsReadAlone(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o666)})
	put(t, rn, f, 0, []byte("data"))
	c := onSession(t, rn, "c", 1)
	truncating := withAttrs(modeUnchecked, fattrVals(u64(0), bitSize))
	got, _ := opening(t, rn, c, 1, root, openCreateArgs(0, accessRead, denyNone, 0, "o1", truncating, byName("f")), openDue)

	_, d := created(t, "the truncating read open", got, 0, 0, flagPOSIX, bitSize)
	if bytes.HasPrefix(d, words(delegWrite)) {
		t.Errorf("the truncating read open answered the delegation %x, want no write one", d)
	}
	if size := file(t, rn, f).Size; size != 0 {
		t.Errorf("the file after the truncating open: size %d, want 0", size)
	}
	got, _ = opening(t, rn, c, 1, root, openArgsOf(0, accessRead, denyWrite, 0, "o2", byName("f")), openDue)
	openedAny(t, "another owner's open denying write", got, flagPOSIX)
}

// A GUARDED4 OPEN creates a missing name as UNCHECKED4 does, its owner string
// found by Find outside the one-call rule; of a name that exists it is
// NFS4ERR_EXIST, the service's refusal of the one Open; an owner no principal
// holds is NFS4ERR_BADOWNER with no Open, over NFSv4.0 through one Refuse, so
// the owner advances (RFC 8881 section 18.16.3, RFC 21 section 4.2).
func TestAGuardedOpenCreatesOrIsExist(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	alice := adaptertest.OtherUser(t, rn.Mem).Identity.Evidence.Principal
	owner, err := rn.Mem.Spell(t.Context(), alice, vfs.SchemeOwner)
	if err != nil {
		t.Fatalf("Spell alice: %v", err)
	}
	c := onSession(t, rn, "c", 1)
	attrs := fattrVals(append(words(0o604), opaque([]byte(owner.Text))...), bitMode, bitOwner)
	before := change(t, rn, root)
	got, _ := opening(t, rn, c, 1, root, openCreateArgs(0, accessRead, denyNone, 0, "oo", withAttrs(modeGuarded, attrs), byName("g")), adaptertest.Expect{Call: vfs.OpOpen, NamesPrincipal: true})
	createdAny(t, "the create", got, before, change(t, rn, root), flagPOSIX, bitMode, bitOwner)
	if _, g, err := rn.Mem.Lookup(t.Context(), rn.Mem.Admin(), root, []byte("g")); err != nil || g.Mode&0o7777 != 0o604 || g.Owner != alice {
		t.Errorf("the new file's mode %o, owner %v, %v; want 604 and alice %v", g.Mode, g.Owner, err, alice)
	}
	got, _ = opening(t, rn, c, 1, root, openCreateArgs(0, accessRead, denyNone, 0, "oo", withAttrs(modeGuarded, fattrVals(nil)), byName("f")), openDue)
	refusedAs(t, "an existing name", got, statusExist)
	stranger := withAttrs(modeGuarded, fattrVals(opaque([]byte("nobody-here@nowhere")), bitOwner))
	got, _ = opening(t, rn, c, 1, root, openCreateArgs(0, accessRead, denyNone, 0, "oo", stranger, byName("h")), adaptertest.Expect{NamesPrincipal: true})
	refusedAs(t, "an owner no principal holds", got, statusBadOwner)
	got, _ = opening(t, rn, rn.Mem.Admin(), 0, root, openCreateArgs(1, accessRead, denyNone, nfs40(t, rn, "c40"), "oo", stranger, byName("h")), adaptertest.Expect{Call: vfs.OpRefuse, NamesPrincipal: true})
	refusedAs(t, "an owner no principal holds, over NFSv4.0", got, statusBadOwner)
}

// An EXCLUSIVE4 OPEN creates the file with its verifier in CreateVerifier,
// not in a time, and no attribute set; its retransmission answers the same
// create, the same file made current; another verifier is NFS4ERR_EXIST; the
// SETATTR the client then sends clears the verifier, after which the
// retransmission is NFS4ERR_EXIST (RFC 8881 sections 18.16.3 and 18.16.4, RFC
// 21 section 11.3).
func TestAnExclusiveOpensRetransmissionAnswersTheCreate(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	c := onSession(t, rn, "c", 1)
	v := [8]byte{0x7f, 1, 2, 3, 0x7f, 4, 5, 6}
	args := openCreateArgs(0, accessWrite, denyNone, 0, "oo", exclusive(v), byName("x"))

	before := change(t, rn, root)
	got, made := opening(t, rn, c, 1, root, args, openDue)
	after := change(t, rn, root)
	createdAny(t, "the create", got, before, after, flagPOSIX)
	x := file(t, rn, made)
	if !bytes.Equal(x.CreateVerifier, v[:]) || !x.Access.Equal(x.Birth) || !x.Modify.Equal(x.Birth) {
		t.Errorf("the new file's verifier %x, access %v, modify %v; want %x and both its birth, %v", x.CreateVerifier, x.Access, x.Modify, v, x.Birth)
	}
	got, again := opening(t, rn, c, 1, root, args, openDue)

	s := createdAny(t, "the retransmission", got, after, after, flagPOSIX)
	if !bytes.Equal(again, made) {
		t.Errorf("the retransmission made %x current, want %x", again, made)
	}
	other := v
	other[0]++
	got, _ = opening(t, rn, c, 1, root, openCreateArgs(0, accessWrite, denyNone, 0, "oo", exclusive(other), byName("x")), openDue)
	refusedAs(t, "another verifier", got, statusExist)

	if got := member(t, rn, c, 1, made, codeSetAttr, append(bytes.Clone(s), fattrVals(words(0o644), bitMode)...), setattrDue); statusOf(got) != statusOK {
		t.Fatalf("the SETATTR after the create answered %x", got)
	}
	if x := file(t, rn, made); x.CreateVerifier != nil || x.Mode&0o7777 != 0o644 {
		t.Errorf("after the SETATTR: verifier %x, mode %o; want none and 644", x.CreateVerifier, x.Mode)
	}
	got, _ = opening(t, rn, c, 1, root, args, openDue)
	refusedAs(t, "the retransmission after the SETATTR", got, statusExist)
}

// An EXCLUSIVE4_1 OPEN creates the file with the attributes it carries,
// applied by the create's own transaction, which leaves the verifier in
// place, and answers them as set; an attribute outside suppattr_exclcreat, a
// size or one not served, is NFS4ERR_INVAL with no call (RFC 8881 section
// 18.16.3, RFC 21 section 11.3).
func TestAnExclusive41OpenSetsItsAttributesAndKeepsItsVerifier(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	c := onSession(t, rn, "c", 1)
	v := [8]byte{0x7f, 9, 8, 7, 0x7f, 6, 5, 4}
	past := time.Unix(315_532_800, 123_456_789)
	attrs := fattrVals(append(words(0o600), clientTime(past)...), bitMode, bitTimeModifySet)
	before := change(t, rn, root)
	got, made := opening(
		t,
		rn,
		c,
		1,
		root,
		openCreateArgs(0, accessWrite, denyNone, 0, "oo", exclusive1(v, attrs), byName("x")),
		openDue,
	)
	createdAny(
		t,
		"the create",
		got,
		before,
		change(t, rn, root),
		flagPOSIX,
		bitMode,
		bitTimeModifySet,
	)
	x := file(t, rn, made)
	if !bytes.Equal(x.CreateVerifier, v[:]) || x.Mode&0o7777 != 0o600 || !x.Modify.Equal(past) || !x.Access.Equal(x.Birth) {
		t.Errorf("the new file's verifier %x, mode %o, modify %v, access %v; want %x, 600, %v and its birth %v", x.CreateVerifier, x.Mode, x.Modify, x.Access, v, past, x.Birth)
	}
	for _, w := range []struct {
		name  string
		attrs []byte
	}{
		{"a size", fattrVals(u64(0), bitSize)},
		{"an attribute not served", fattrVals(words(0), bitNotServed)},
	} {
		got, _ := opening(t, rn, c, 1, root, openCreateArgs(0, accessWrite, denyNone, 0, "oo", exclusive1(v, w.attrs), byName("y")), adaptertest.Expect{})
		refusedAs(t, w.name, got, statusInval)
	}
}

// mode_set_masked in an UNCHECKED4 or GUARDED4 OPEN's createattrs is
// NFS4ERR_INVAL at NFSv4.1 and 4.2, the minor versions that define it, with
// no call and no file made: it is a SETATTR's alone (RFC 8881 section
// 6.2.5).
func TestModeSetMaskedIsRefusedInAnOpensCreate(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	root := rn.Mem.Store.Root
	c := onSession(t, rn, "c", 1)
	masked := fattrVals(words(0o640, 0o007), bitModeSetMasked)
	for _, mode := range []uint32{modeUnchecked, modeGuarded} {
		for _, minor := range []core.Version{1, 2} {
			name := fmt.Sprintf("createmode %d at minor %d", mode, minor)
			got, _ := opening(t, rn, c, minor, root, openCreateArgs(0, accessWrite, denyNone, 0, "oo", withAttrs(mode, masked), byName("m")), adaptertest.Expect{})
			refusedAs(t, name, got, statusInval)
			if _, _, err := rn.Mem.Lookup(t.Context(), rn.Mem.Admin(), root, []byte("m")); err == nil {
				t.Fatalf("%s: the refused OPEN made the file", name)
			}
		}
	}
}

// An OPEN's create applies the acl, dacl or sacl its createattrs carry in the
// create's own transaction, the new file holding the entries sent, and
// answers the attribute in attrset; EXCLUSIVE4_1 takes acl, which
// suppattr_exclcreat names, and keeps its verifier; a create carrying none
// answers none in attrset (RFC 8881 section 18.16.3, RFC 21 section 11.3).
func TestAnOpensCreateAppliesItsACL(t *testing.T) {
	f := newACLFixture(t)
	root := f.rn.Mem.Store.Root
	c := onSession(t, f.rn, "c", 1)
	v := [8]byte{0x7f, 3, 1, 4, 0x7f, 1, 5, 9}
	for _, w := range []struct {
		name, file string
		how        []byte
		set        []int
		entries    []vfs.ACE // the access list the new file holds, nil where none was sent
		audit      []vfs.ACE // its audit list, nil where none was sent
		verifier   bool      // whether the new file keeps v as its verifier
	}{
		{"a GUARDED4 acl", "acl", withAttrs(modeGuarded, fattrVals(aces(everyoneR), bitACL)), []int{bitACL}, []vfs.ACE{everyoneRStore}, nil, false},
		{"an UNCHECKED4 dacl", "dacl", withAttrs(modeUnchecked, fattrVals(acl41(0, everyoneR), bitDACL)), []int{bitDACL}, []vfs.ACE{everyoneRStore}, nil, false},
		{"an UNCHECKED4 sacl", "sacl", withAttrs(modeUnchecked, fattrVals(acl41(0, auditOKBytes), bitSACL)), []int{bitSACL}, nil, []vfs.ACE{auditOK}, false},
		{"an EXCLUSIVE4_1 acl", "excl", exclusive1(v, fattrVals(aces(everyoneR), bitACL)), []int{bitACL}, []vfs.ACE{everyoneRStore}, nil, true},
		{"a GUARDED4 mode alone", "mode", withAttrs(modeGuarded, fattrVals(words(0o600), bitMode)), []int{bitMode}, nil, nil, false},
	} {
		before := change(t, f.rn, root)
		got, made := opening(t, f.rn, c, 1, root, openCreateArgs(0, accessWrite, denyNone, 0, "oo", w.how, byName(w.file)), openDue)
		createdAny(t, w.name, got, before, change(t, f.rn, root), flagPOSIX, w.set...)
		acl := f.stored(t, made)
		switch {
		case w.entries != nil && !slices.Equal(acl.Entries, w.entries):
			t.Errorf("%s: the new file holds %+v, want the entries sent %+v", w.name, acl.Entries, w.entries)
		case w.entries == nil && slices.Contains(acl.Entries, everyoneRStore):
			t.Errorf("%s: the new file holds %+v, want no entry granting EVERYONE@ read", w.name, acl.Entries)
		}
		if w.audit != nil && !slices.Equal(acl.Audit, w.audit) {
			t.Errorf("%s: the new file's audit list is %+v, want the one sent %+v", w.name, acl.Audit, w.audit)
		}
		if x := file(t, f.rn, made); w.verifier && !bytes.Equal(x.CreateVerifier, v[:]) {
			t.Errorf("%s: the new file's verifier %x, want %x", w.name, x.CreateVerifier, v)
		}
	}
}

// A create whose claim names no file is NFS4ERR_INVAL before any call: over
// NFSv4.1 with none, over NFSv4.0 through one Refuse (RFC 8881 section
// 18.16.3).
func TestACreateNamingNoFileIsInval(t *testing.T) {
	rn := adaptertest.NewRunner(t)
	f := newFile(t, rn, "f", vfs.CreateArgs{Kind: vfs.CreateRegular, Attrs: vfs.Attrs{}.WithMode(0o644)})
	c41 := onSession(t, rn, "c41", 1)
	cl := nfs40(t, rn, "c40")
	how := withAttrs(modeUnchecked, fattrVals(nil))
	refusedAs(t, "CLAIM_FH", member(t, rn, c41, 1, f, codeOpen, openCreateArgs(0, accessRead, denyNone, 0, "oo", how, claims["CLAIM_FH"]("")), adaptertest.Expect{}), statusInval)
	refusedAs(t, "CLAIM_PREVIOUS", member(t, rn, rn.Mem.Admin(), 0, f, codeOpen, openCreateArgs(1, accessRead, denyNone, cl, "oo", how, claims["CLAIM_PREVIOUS"]("")), refuseDue), statusInval)
}

// inheritedByFile is e, inheritable by files, as a new file inherits it: the
// entry in effect, its inheritance flags dropped, marked inherited (RFC 8881
// section 6.4.3).
func inheritedByFile(e vfs.ACE) vfs.ACE {
	e.Flags = e.Flags&^(vfs.ACEFileInherit|vfs.ACEDirInherit) | vfs.ACEInherited
	return e
}

// onAliceSession is the fixture's alice on a session of her own, as onSession
// is the administrator on one.
func (f *aclFixture) onAliceSession(t *testing.T, s uint64) vfs.Call {
	t.Helper()
	c := f.alice
	c.Client = seed(t, f.rn, c, "alice", [8]byte{2}, nil)
	c.Session = vfs.SessionRef{ID: s}
	return c
}

// RFC 21 section 13's "App. B mode_umask" on an OPEN of a file, over NFSv4.2:
// an UNCHECKED4 OPEN with mu_mode 0666 and mu_umask 022 where nothing is
// inherited makes a 0644 file; under a parent whose ACL holds an entry
// inheritable by files granting GROUP@ read and write, the umask is
// ignored, the file's group bits read write and its list holds the inherited
// entry alone; under a parent holding only a directory-inherit entry, which a
// file does not inherit, the file is 0644; under a parent holding only an
// inheritable audit entry, which a file inherits, the umask is ignored and
// it is 0666. Each is one Open, answering mode_umask in attrset.
func TestTheModeUmaskRowOnAnOpen(t *testing.T) {
	f := newACLFixture(t)
	c := onSession(t, f.rn, "c", 1)
	// read and write alone, since a file's inherited entries are masked by
	// the mode it asks, 0666 here, which grants no execute.
	groupRW := vfs.ACE{Type: vfs.ACEAllow, Mask: vfs.ReadData | vfs.WriteData, Who: vfs.OwnerGroup}
	inheritable, dirOnly := groupRW, groupRW
	inheritable.Flags = vfs.ACEFileInherit | vfs.ACEDirInherit
	dirOnly.Flags = vfs.ACEDirInherit
	inheritableAudit := vfs.ACE{Type: vfs.ACEAudit, Flags: vfs.ACEFileInherit | vfs.ACEFailedAccess, Mask: vfs.WriteData, Who: vfs.Everyone}
	open := func(dir vfs.Handle) (vfs.Handle, vfs.File) {
		t.Helper()
		before := change(t, f.rn, dir)
		args := openCreateArgs(0, accessWrite, denyNone, 0, "oo", withAttrs(modeUnchecked, fattrVals(modeUmask4(0o666, 0o022), bitModeUmask)), byName("f"))
		got, made := opening(t, f.rn, c, 2, dir, args, openDue)
		createdAny(
			t,
			"the OPEN with mode_umask",
			got,
			before,
			change(t, f.rn, dir),
			flagPOSIX,
			bitModeUmask,
		)
		return made, file(t, f.rn, made)
	}

	if _, got := open(newDir(t, f.rn, "plain")); got.Mode&0o7777 != 0o644 {
		t.Errorf("a file opened with mode_umask {0666, 022}, nothing inherited, has mode %o, want 644", got.Mode&0o7777)
	}
	h, got := open(f.dirWith(t, "inherits", vfs.ACLSet{ACL: vfs.ACL{Entries: []vfs.ACE{inheritable}}, Parts: vfs.ACLAccess}))
	if got.Mode&0o020 == 0 {
		t.Errorf("a file inheriting GROUP@'s write has mode %o, want the group's write bit the umask 022 would clear", got.Mode&0o7777)
	}
	if acl, want := f.stored(t, h), []vfs.ACE{inheritedByFile(inheritable)}; !slices.Equal(acl.Entries, want) {
		t.Errorf("a file opened with mode_umask under an inheritable entry holds %+v, want the inherited entry alone, %+v", acl.Entries, want)
	}
	if _, got := open(f.dirWith(t, "dir-only", vfs.ACLSet{ACL: vfs.ACL{Entries: []vfs.ACE{dirOnly}}, Parts: vfs.ACLAccess})); got.Mode&0o7777 != 0o644 {
		t.Errorf("a file opened with mode_umask {0666, 022} under a directory-inherit entry alone has mode %o, want 644", got.Mode&0o7777)
	}
	if _, got := open(f.dirWith(t, "audited", vfs.ACLSet{ACL: vfs.ACL{Audit: []vfs.ACE{inheritableAudit}}, Parts: vfs.ACLAudit})); got.Mode&0o7777 != 0o666 {
		t.Errorf("a file opened with mode_umask {0666, 022} inheriting an audit entry alone has mode %o, want 666, the umask ignored", got.Mode&0o7777)
	}
}

// mode_umask in an OPEN's createattrs is refused NFS4ERR_INVAL beside mode
// and with a mu_umask of 01022, and NFS4ERR_ATTRNOTSUPP under NFSv4.1, which
// does not define it; no refusal makes a call, and no file is made (RFC 8275
// section 5, RFC 21 Appendix B).
func TestModeUmaskIsRefusedInAnOpensCreateOutside42(t *testing.T) {
	f := newACLFixture(t)
	c := onSession(t, f.rn, "c", 1)
	dir := newDir(t, f.rn, "d")
	mu := modeUmask4(0o644, 0o022)
	for _, w := range []struct {
		name  string
		minor core.Version
		attrs []byte
		want  uint32
	}{
		{"beside mode", 2, fattrVals(append(words(0o644), mu...), bitMode, bitModeUmask), statusInval},
		{"with mu_umask 01022", 2, fattrVals(modeUmask4(0o644, 0o1022), bitModeUmask), statusInval},
		{"under NFSv4.1", 1, fattrVals(mu, bitModeUmask), statusAttrNotSupp},
	} {
		for _, mode := range []uint32{modeUnchecked, modeGuarded} {
			name := fmt.Sprintf("an OPEN createmode %d with mode_umask %s", mode, w.name)
			got, _ := opening(t, f.rn, c, w.minor, dir, openCreateArgs(0, accessWrite, denyNone, 0, "oo", withAttrs(mode, w.attrs), byName("refused")), adaptertest.Expect{})
			refusedAs(t, name, got, w.want)
			if _, _, ok := f.made(t, dir, "refused"); ok {
				t.Fatalf("%s made the file", name)
			}
		}
	}
}

// An OPEN(CREATE) carrying mode_umask {mu_mode 0644, mu_umask 022} and a dacl
// granting GROUP@ write data stores the dacl as sent, as GETATTR reads it
// back, and a mode whose group bits read write, taken from the list and not
// from mu_mode or its umask: the mode and the ACL agree (RFC 21 section 11.3,
// RFC 19 section 4.4).
func TestAnOpensCreateWithADACLTakesItsModeFromTheList(t *testing.T) {
	f := newACLFixture(t)
	c := onSession(t, f.rn, "c", 1)
	dir := newDir(t, f.rn, "d")
	dacl := acl41(0, aceBytes(ace4Allow, 0, mask4Read|mask4Write, "OWNER@"), aceBytes(ace4Allow, ace4Group, mask4Write, "GROUP@"))
	attrs := fattrVals(append(bytes.Clone(dacl), modeUmask4(0o644, 0o022)...), bitDACL, bitModeUmask)
	before := change(t, f.rn, dir)
	got, made := opening(
		t,
		f.rn,
		c,
		2,
		dir,
		openCreateArgs(
			0,
			accessWrite,
			denyNone,
			0,
			"oo",
			withAttrs(modeGuarded, attrs),
			byName("made"),
		),
		adaptertest.Expect{Call: vfs.OpOpen, NamesPrincipal: true},
	)
	createdAny(
		t,
		"the OPEN with a dacl and mode_umask",
		got,
		before,
		change(t, f.rn, dir),
		flagPOSIX,
		bitDACL,
		bitModeUmask,
	)
	if mode := file(t, f.rn, made).Mode; mode&0o070 != 0o020 {
		t.Errorf("the file opened with a dacl granting GROUP@ write data has group bits %o, want 020 from the list", mode&0o070)
	}
	if got, want := f.getattr(t, f.admin, 2, made, bitDACL), attrsResult([]int{bitDACL}, dacl); !bytes.Equal(got, want) {
		t.Errorf("GETATTR of the new file's dacl answered %x, want the dacl as sent %x", got, want)
	}
}

// RFC 19 section 9's "§4.4 create-time ACL", its NFS half on OPEN(CREATE): a
// non-administrator's OPEN carrying an acl with no audit entry, under a parent
// with an inheritable audit entry, stores the access list as sent and keeps
// the inherited audit entry; its acl holding an audit entry, and its sacl,
// are NFS4ERR_ACCESS, the service's refusal of the one Open, with nothing
// made (RFC 21 section 11.3).
func TestAnOpensCreateTimeACLKeepsTheInheritedAuditList(t *testing.T) {
	f := newACLFixture(t)
	c := f.onAliceSession(t, 2)
	inheritedAudit := vfs.ACE{Type: vfs.ACEAudit, Flags: vfs.ACEFileInherit | vfs.ACEDirInherit | vfs.ACEFailedAccess, Mask: vfs.WriteData, Who: vfs.Everyone}
	all := vfs.ACE{Type: vfs.ACEAllow, Mask: vfs.EntryRights, Who: vfs.Everyone}
	dir := f.dirWith(t, "d", vfs.ACLSet{ACL: vfs.ACL{Entries: []vfs.ACE{all}, Audit: []vfs.ACE{inheritedAudit}}, Parts: vfs.ACLAccess | vfs.ACLAudit})
	open := func(name string, attrs []byte) ([]byte, vfs.Handle) {
		t.Helper()
		return opening(t, f.rn, c, 1, dir, openCreateArgs(0, accessWrite, denyNone, 0, "oo", withAttrs(modeGuarded, attrs), byName(name)), openDue)
	}

	before := change(t, f.rn, dir)
	got, made := open("acl", fattrVals(aces(ownerRWBytes), bitACL))
	createdAny(
		t,
		"alice's OPEN with an acl holding no audit entry",
		got,
		before,
		change(t, f.rn, dir),
		flagPOSIX,
		bitACL,
	)

	if acl, kept := f.stored(t, made), []vfs.ACE{inheritedByFile(inheritedAudit)}; !slices.Equal(acl.Entries, []vfs.ACE{ownerRW}) || !slices.Equal(acl.Audit, kept) {
		t.Errorf("the new file holds %+v and audit %+v, want the access list sent and the inherited audit entry %+v", acl.Entries, acl.Audit, kept)
	}
	for _, w := range []struct {
		name  string
		attrs []byte
	}{
		{"an acl holding an audit entry", fattrVals(aces(ownerRWBytes, auditOKBytes), bitACL)},
		{"a sacl", fattrVals(acl41(0, auditOKBytes), bitSACL)},
	} {
		got, _ := open("refused", w.attrs)
		refusedAs(t, "alice's OPEN with "+w.name, got, statusAccess)
		if _, _, ok := f.made(t, dir, "refused"); ok {
			t.Fatalf("alice's refused OPEN with %s made the file", w.name)
		}
	}
}

// An EXCLUSIVE4_1 OPEN carrying an acl creates the file with that ACL and its
// verifier in place, and its retransmission is answered as the same create:
// the same file made current, the directory's change unmoved, the acl
// answered as set, the ACL and the verifier as the create left them (RFC 8881
// sections 18.16.3 and 18.16.4, RFC 21 section 11.3).
func TestAnExclusive41OpenWithAnACLIsRetransmittedAsItsCreate(t *testing.T) {
	f := newACLFixture(t)
	root := f.rn.Mem.Store.Root
	c := onSession(t, f.rn, "c", 1)
	v := [8]byte{0x7f, 2, 7, 1, 0x7f, 8, 2, 8}
	args := openCreateArgs(0, accessWrite, denyNone, 0, "oo", exclusive1(v, fattrVals(aces(everyoneR), bitACL)), byName("x"))
	before := change(t, f.rn, root)
	got, made := opening(t, f.rn, c, 1, root, args, openDue)
	after := change(t, f.rn, root)
	createdAny(t, "the create", got, before, after, flagPOSIX, bitACL)
	got, again := opening(t, f.rn, c, 1, root, args, openDue)
	createdAny(t, "the retransmission", got, after, after, flagPOSIX, bitACL)
	if !bytes.Equal(again, made) {
		t.Errorf("the retransmission made %x current, want %x", again, made)
	}
	if acl, x := f.stored(t, made), file(t, f.rn, made); !slices.Equal(acl.Entries, []vfs.ACE{everyoneRStore}) || !bytes.Equal(x.CreateVerifier, v[:]) {
		t.Errorf("after the retransmission the file holds %+v and verifier %x, want the entries sent %+v and %x", acl.Entries, x.CreateVerifier, everyoneRStore, v)
	}
}
