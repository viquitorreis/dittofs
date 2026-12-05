package v4

import (
	"bytes"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/cubbit/dittofs/pkg/resources"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// wantKinds names the grant kinds testdata/wants.golden spells.
var wantKinds = map[string]vfs.GrantKind{
	"read+write": vfs.GrantRead | vfs.GrantWrite,
	"read":       vfs.GrantRead,
	"none":       vfs.GrantNone,
}

// wantAnswers names the open_delegation4 testdata/wants.golden spells for an
// OPEN given no grant.
var wantAnswers = map[string]openDelegation{
	"none":                {Type: delegNone},
	"none-ext not-wanted": {Type: delegNoneExt, None: openNoneDelegation{Why: whyNotWanted}},
	"none-ext cancelled":  {Type: delegNoneExt, None: openNoneDelegation{Why: whyCancelled}},
	"none-ext contention": {Type: delegNoneExt, None: openNoneDelegation{Why: whyContention}},
}

// Each want value OPEN may carry, beside a read, a write and both, asks the
// grant kind testdata/wants.golden names at each minor version, none at all
// under NFSv4.0, and with no grant given is answered the open_delegation4 it
// names, the reason for none among it (RFC 8881 sections 18.16.1 and
// 18.16.3, RFC 21 section 5.3). No share access word, defined or not, asks a
// handle grant, which NFSv4 has no delegation for. Catches a delegation
// offered to an NFSv4.0 client, a want mapped to the wrong kind, a write
// delegation asked for a read alone with no preference and a reason
// swapped.
func TestWantKinds(t *testing.T) {
	data, err := os.ReadFile("testdata/wants.golden")
	if err != nil {
		t.Fatal(err)
	}

	lines := 0

	for line := range strings.SplitSeq(string(data), "\n") {
		if line, _, _ = strings.Cut(line, "#"); strings.TrimSpace(line) == "" {
			continue
		}

		f := strings.Fields(line)
		minor, err1 := strconv.ParseUint(f[0], 10, 32)
		access, err2 := strconv.ParseUint(f[1], 16, 32)
		kind, ok1 := wantKinds[f[2]]

		answer, ok2 := wantAnswers[strings.Join(f[3:], " ")]
		if err1 != nil || err2 != nil || !ok1 || !ok2 {
			t.Fatalf("wants.golden: %q is no minor, access, kind and answer", line)
		}

		lines++

		if got := want(uint32(minor), uint32(access)); got != kind {
			t.Errorf("minor %d, access %#04x: asks kind %d, want %d (%s)",
				minor, access, got, kind, f[2])
		}

		w := uint32(access) & wantDelegMask

		got, err := delegation(nil, w)
		if err != nil || !reflect.DeepEqual(got, answer) {
			t.Errorf("want %#04x with no grant: answers %+v, %v; want %+v", w, got, err, answer)
		}
	}

	if lines != 39 {
		t.Fatalf("wants.golden: %d lines, want 39, 13 access words at each minor", lines)
	}

	for minor := range uint32(3) {
		for access := range uint32(1 << 16) {
			if got := want(minor, access); got&vfs.GrantHandle != 0 {
				t.Fatalf("minor %d, access %#x: asks kind %d, a handle grant", minor, access, got)
			}
		}
	}
}

// The open_delegation4 OPEN answers encodes as the golden files written by
// hand from RFC 8881 section 18.16.2 spell it: a read and a write
// delegation of one grant, its stateid at seqid 1, recall false, a write
// one's space limit the largest size and both an empty allowed ACE; with no
// grant, none for no preference and none with its reason for the rest.
// knfsd's NFSv4.0 OPEN answers the same OPEN_DELEGATE_NONE, and its NFSv4.1
// write delegation decodes and encodes again byte for byte, with the same
// empty ACE and the same space limit arm. Catches a wrong arm, a field out of
// place, a seqid other than 1 and a reason swapped.
func TestDelegationGolden(t *testing.T) {
	id := vfs.GrantID{Shard: 0x010203, Instance: 2, Token: 0x1112131415161718}
	for _, c := range []struct {
		golden string
		g      *vfs.CachingGrant
		w      uint32
	}{
		{"none", nil, wantNoPreference},
		{"read", &vfs.CachingGrant{ID: id, Kind: vfs.GrantRead}, wantRead},
		{
			"write",
			&vfs.CachingGrant{ID: id, Kind: vfs.GrantRead | vfs.GrantWrite},
			wantNoPreference,
		},
		{"not-wanted", nil, wantNone},
		{"cancelled", nil, wantCancel},
		{"contention", nil, wantAny},
	} {
		d, err := delegation(c.g, c.w)
		if err != nil {
			t.Fatalf("%s: %v", c.golden, err)
		}

		var out resources.Buf
		if err := d.EncodeWire(1, &out); err != nil {
			t.Fatalf("%s: %v", c.golden, err)
		}

		if want := golden(t, "codec-open-delegation-"+c.golden); !bytes.Equal(out.B, want) {
			t.Errorf("%s: encodes as %x, want %x", c.golden, out.B, want)
		}
	}

	const (
		nfs40At = 104 // OPEN4resok's delegation in knfsd's NFSv4.0 reply
		nfs41At = 148 // and in its NFSv4.1 one
	)

	none := golden(t, "codec-open-delegation-none")
	if got := golden(t, "knfsd-nfs4-nfs40-open-reply")[nfs40At:][:len(none)]; !bytes.Equal(
		got,
		none,
	) {
		t.Errorf("knfsd's NFSv4.0 OPEN answers delegation %x, want %x", got, none)
	}

	reply := golden(t, "knfsd-nfs4-nfs41-open-reply")[nfs41At:]

	var knfsd openDelegation

	n, err := knfsd.DecodeWire(reply, 1)
	if err != nil || knfsd.Type != delegWrite {
		t.Fatalf("knfsd's NFSv4.1 delegation decodes as %+v, %v; want a write one", knfsd, err)
	}

	var out resources.Buf
	if err := knfsd.EncodeWire(1, &out); err != nil || !bytes.Equal(out.B, reply[:n]) {
		t.Errorf("knfsd's write delegation encodes as %x, %v; want %x", out.B, err, reply[:n])
	}

	ours, err := delegation(
		&vfs.CachingGrant{Kind: vfs.GrantRead | vfs.GrantWrite},
		wantNoPreference,
	)
	if err != nil || ours.Write.Permissions.Type != knfsd.Write.Permissions.Type ||
		ours.Write.Permissions.Flag != knfsd.Write.Permissions.Flag ||
		ours.Write.Permissions.Mask != knfsd.Write.Permissions.Mask ||
		!bytes.Equal(ours.Write.Permissions.Who, knfsd.Write.Permissions.Who) ||
		ours.Write.SpaceLimit.LimitBy != knfsd.Write.SpaceLimit.LimitBy {
		t.Errorf(
			"our write delegation %+v, %v; knfsd's ACE and space limit arm %+v",
			ours.Write,
			err,
			knfsd.Write,
		)
	}
}
