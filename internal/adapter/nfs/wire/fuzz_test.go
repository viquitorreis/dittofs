package wire_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
)

// replyType is an RPC reply, the word after the transaction ID.
const replyType = 1

// roundTo4 pads a length to the four bytes XDR aligns it to.
func roundTo4(n int) int { return n + (4-n%4)%4 }

// overTheCapCall is an AUTH_SYS NULL call whose group list is 17, past RFC
// 5531's 16: its seed runs the fuzz's own assertion on every go test, with the
// caps refused where they are checked.
func overTheCapCall() []byte {
	parms := binary.BigEndian.AppendUint32(nil, 0)  // the stamp
	parms = append(parms, 0, 0, 0, 0)               // a machine name of no bytes
	parms = binary.BigEndian.AppendUint32(parms, 0) // the uid
	parms = binary.BigEndian.AppendUint32(parms, 0) // the gid
	parms = binary.BigEndian.AppendUint32(parms, 17)
	for range 17 {
		parms = binary.BigEndian.AppendUint32(parms, 0)
	}
	call := binary.BigEndian.AppendUint32(nil, 0x4d2)  // the transaction ID
	call = binary.BigEndian.AppendUint32(call, 0)      // a call
	call = binary.BigEndian.AppendUint32(call, 2)      // RPC version 2
	call = binary.BigEndian.AppendUint32(call, 100003) // the NFS program
	call = binary.BigEndian.AppendUint32(call, 3)      // version 3
	call = binary.BigEndian.AppendUint32(call, 0)      // the NULL procedure
	call = binary.BigEndian.AppendUint32(call, wire.AuthSys)
	call = binary.BigEndian.AppendUint32(call, uint32(len(parms)))
	call = append(call, parms...)
	call = binary.BigEndian.AppendUint32(call, 0) // no verifier
	call = binary.BigEndian.AppendUint32(call, 0)
	rec := binary.BigEndian.AppendUint32(nil, uint32(len(call)))
	return append(rec, call...)
}

// FuzzRecord fuzzes a record mark, the call after it and its AUTH_SYS body: no
// panic, no fragment past the cap accepted, no call accepted whose reply does
// not begin with its transaction ID, and no AUTH_SYS credential past RFC
// 5531's limits decoded (RFC 5531 sections 9 and 11, RFC 20 section 5.4).
func FuzzRecord(f *testing.F) {
	for _, name := range []string{"nfsv4-null-call", "nfsv4-null-reply", "nfsv4-compound-call", "mount-v3-null-call"} {
		f.Add(readGolden(f, name))
	}
	f.Add(overTheCapCall())
	f.Add(framed(seqCall("", 1, 1, seqOp([16]byte{1}, 1, 0, 0, true))))
	f.Add(framed(seqCall("", 1, 9, seqOp([16]byte{1}, 1, 0, 0, true))))
	f.Fuzz(func(t *testing.T, b []byte) {
		n, _, err := wire.Fragment(b)
		if err != nil {
			return
		}
		if n > wire.MaxRecord {
			t.Fatalf("a fragment of %d bytes is accepted, past %d", n, wire.MaxRecord)
		}
		rec := b[min(4, len(b)):]
		if n < len(rec) {
			rec = rec[:n]
		}
		c, _ := wire.ParseCall(rec)
		if c == nil {
			return
		}
		// SEQUENCE fields are read only from a COMPOUND past minor version 0 whose
		// arguments hold them: the tag length, the minor, the count, the code
		// and 32 bytes.
		if seq, ok := c.Sequence(); ok {
			if m, _ := c.MinorVersion(); m == 0 || len(c.Args()) < 48 {
				t.Fatalf("sequence fields read from minor %d, %d bytes of arguments",
					m, len(c.Args()))
			}
			// The count is the word past the tag and the minor version: a call
			// that reads SEQUENCE carries at least that one operation.
			at := 4 + roundTo4(len(c.Tag())) + 4
			if seq.Ops == 0 || seq.Ops != binary.BigEndian.Uint32(c.Args()[at:]) {
				t.Fatalf("a read SEQUENCE carries an operation count of %d, the call's is %d",
					seq.Ops, binary.BigEndian.Uint32(c.Args()[at:]))
			}
		}
		r := wire.AppendAccepted(nil, c.XID(), wire.AcceptProgUnavail)
		if len(r) < 8 || binary.BigEndian.Uint32(r) != c.XID() || binary.BigEndian.Uint32(r[4:]) != replyType {
			t.Fatalf("the reply to %#x does not begin with the call and a reply", c.XID())
		}
		if fl, cred := c.Credential(); fl == wire.AuthSys {
			a, err := wire.DecodeAuthSys(cred)
			if err == nil && (a.NameLen > 255 || a.NGIDs > 16) {
				t.Fatalf("an AUTH_SYS credential past RFC 5531's limits is decoded: %+v", a)
			}
			// A decode that succeeds consumes the whole body: the stamp, the
			// name and its padding, the uid, gid, count and groups (RFC 5531
			// Appendix A).
			if err == nil && len(cred) != 20+roundTo4(a.NameLen)+4*a.NGIDs {
				t.Fatalf("a decoded AUTH_SYS body of %d bytes holds a name of %d and %d groups", len(cred), a.NameLen, a.NGIDs)
			}
		}
	})
}

// handOpaque reads an XDR opaque at off in b by hand from RFC 4506 section
// 4.10, its length and padding counted in 64 bits so no length wraps, and no
// length past the record's cap: the body and the offset past its padding.
func handOpaque(b []byte, off int) (body []byte, next int, ok bool) {
	if off+4 > len(b) {
		return nil, 0, false
	}
	n := int64(binary.BigEndian.Uint32(b[off:]))
	if n > wire.MaxRecord {
		return nil, 0, false
	}
	end := int64(off) + 4 + (n+3)/4*4
	if end > int64(len(b)) {
		return nil, 0, false
	}
	return b[off+4 : off+4+int(n)], int(end), true
}

// handGSSCred decodes rpc_gss_cred_vers_1_t by hand from RFC 2203 section 5:
// version 1, a procedure of 0 to 3, a service of 1 to 3, and a handle filling
// the rest of the body, empty under INIT.
func handGSSCred(b []byte) (c wire.GSSCred, ok bool) {
	if len(b) < 16 || binary.BigEndian.Uint32(b) != 1 {
		return c, false
	}
	c.Proc, c.Seq, c.Service = binary.BigEndian.Uint32(b[4:]), binary.BigEndian.Uint32(b[8:]), binary.BigEndian.Uint32(b[12:])
	h, next, ok := handOpaque(b, 16)
	if !ok || next != len(b) || c.Proc > 3 || c.Service < 1 || c.Service > 3 || c.Proc == 1 && len(h) != 0 {
		return wire.GSSCred{}, false
	}
	c.Handle = h
	return c, true
}

// appendHandOpaque writes an XDR opaque by hand, zero-padded.
func appendHandOpaque(dst, b []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(b)))
	dst = append(dst, b...)
	return append(dst, make([]byte, roundTo4(len(b))-len(b))...)
}

// FuzzGSSCred fuzzes the RPCSEC_GSS credential and the INIT, integrity and
// privacy bodies: no panic; each decoder accepts exactly what a second decoder
// written by hand from RFC 2203 sections 5 and 5.3.2 accepts, to the same
// fields; every slice it hands out lies inside its input; and each decoded
// value re-encodes to bytes that decode to the same value (RFC 20 section
// 5.4).
func FuzzGSSCred(f *testing.F) {
	for _, w := range capturedGSSCalls {
		c, err := wire.ParseCall(readGolden(f, w.file))
		if err != nil {
			f.Fatalf("%s: %v", w.file, err)
		}
		_, cred := c.Credential()
		f.Add(cred)
		f.Add(c.Args())
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		inside := func(what string, s []byte) {
			if len(s) > len(b) {
				t.Fatalf("%s: %d bytes from an input of %d", what, len(s), len(b))
			}
		}

		got, err := wire.DecodeGSSCred(b)
		want, ok := handGSSCred(b)
		if (err == nil) != ok {
			t.Fatalf("DecodeGSSCred accepts %v, the hand decoder %v: %x", err == nil, ok, b)
		}
		if ok {
			inside("the handle", got.Handle)
			if got.Proc != want.Proc || got.Seq != want.Seq || got.Service != want.Service || !bytes.Equal(got.Handle, want.Handle) {
				t.Fatalf("DecodeGSSCred reads %+v, the hand decoder %+v", got, want)
			}
			again, err := wire.DecodeGSSCred(wire.AppendGSSCred(nil, got))
			if err != nil || again.Proc != got.Proc || again.Seq != got.Seq || again.Service != got.Service || !bytes.Equal(again.Handle, got.Handle) {
				t.Fatalf("%+v re-encodes to %+v (%v)", got, again, err)
			}
		}

		// rpc_gss_init_arg and rpc_gss_priv_data are each one opaque.
		hb, next, first := handOpaque(b, 0)
		ok = first && next == len(b)
		for _, d := range []struct {
			name   string
			decode func([]byte) ([]byte, error)
		}{{"DecodeGSSInitArg", wire.DecodeGSSInitArg}, {"GSSPrivBody", wire.GSSPrivBody}} {
			got, err := d.decode(b)
			if (err == nil) != ok || ok && !bytes.Equal(got, hb) {
				t.Fatalf("%s reads %x (%v), the hand decoder %x (%v)", d.name, got, err, hb, ok)
			}
			if ok {
				inside(d.name, got)
				if again, err := d.decode(appendHandOpaque(nil, got)); err != nil || !bytes.Equal(again, got) {
					t.Fatalf("%s: %x re-encodes to %x (%v)", d.name, got, again, err)
				}
			}
		}

		// rpc_gss_integ_data is two.
		body, sum, err := wire.GSSIntegBody(b)
		var hsum []byte
		ok2 := false
		if first {
			var end int
			hsum, end, ok2 = handOpaque(b, next)
			ok2 = ok2 && end == len(b)
		}
		if (err == nil) != ok2 || ok2 && (!bytes.Equal(body, hb) || !bytes.Equal(sum, hsum)) {
			t.Fatalf("GSSIntegBody reads %x, %x (%v), the hand decoder %x, %x (%v)", body, sum, err, hb, hsum, ok2)
		}
		if ok2 {
			inside("the integrity body", body)
			inside("the checksum", sum)
			b2, s2, err := wire.GSSIntegBody(appendHandOpaque(appendHandOpaque(nil, body), sum))
			if err != nil || !bytes.Equal(b2, body) || !bytes.Equal(s2, sum) {
				t.Fatalf("%x, %x re-encode to %x, %x (%v)", body, sum, b2, s2, err)
			}
		}
	})
}

// handClientRec reads the Adapter bytes by hand from the layout of the Adapter bytes: the
// version byte, then a union on the kind, 2 an NFSv4 arm and 3 an NLM arm, each
// bound checked before the bytes it bounds, and the whole input read. It is the
// second decoder FuzzClientRec holds the codec to, so it shares nothing with
// wire's runtime. Its errors are the package's three; the first one found stays.
type handClientRec struct {
	b   []byte
	err error
}

func (r *handClientRec) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *handClientRec) word() uint32 {
	if r.err != nil {
		return 0
	}

	if len(r.b) < 4 {
		r.fail(wire.ErrRecTruncated)
		return 0
	}

	v := binary.BigEndian.Uint32(r.b)
	r.b = r.b[4:]

	return v
}

// opaque reads a length word, refuses a length past max, then takes the bytes
// and their padding, as a copy; an empty one is nil.
func (r *handClientRec) opaque(max uint32) []byte {
	n := r.word()
	if r.err != nil {
		return nil
	}

	if n > max {
		r.fail(wire.ErrRecCorrupt)
		return nil
	}

	if uint32(len(r.b)) < (n+3)/4*4 {
		r.fail(wire.ErrRecTruncated)
		return nil
	}

	p := r.b[:n]

	r.b = r.b[(n+3)/4*4:]
	if n == 0 {
		return nil
	}

	return bytes.Clone(p)
}

// bitmap reads a count of at most 3 words, then the words.
func (r *handClientRec) bitmap() []uint32 {
	n := r.word()
	if r.err != nil {
		return nil
	}

	if n > 3 {
		r.fail(wire.ErrRecCorrupt)
		return nil
	}

	var w []uint32
	for range n {
		w = append(w, r.word())
	}

	return w
}

// present reads optional data's flag, 0 or 1.
func (r *handClientRec) present() bool {
	v := r.word()
	if v > 1 {
		r.fail(wire.ErrRecCorrupt)
	}

	return v == 1
}

// handAddr is an IPv4 or an IPv6 address's length.
func handAddr(a []byte) bool {
	return len(a) == 4 || len(a) == 16
}

func (r *handClientRec) decode(b []byte) (rec wire.ClientRec, err error) {
	if len(b) == 0 {
		return rec, wire.ErrRecTruncated
	}

	if b[0] != 1 {
		return rec, wire.ErrRecVersion
	}

	r.b = b[1:]

	rec.Kind = r.word()
	switch {
	case r.err != nil:
	case rec.Kind == 2:
		n := &rec.NFS4
		n.Minor, n.SessionSeq = r.word(), r.word()
		n.SessionReply = r.opaque(256)

		n.MustEnforce, n.MustAllow = r.bitmap(), r.bitmap()
		if r.present() {
			n.Callback = &wire.CBClient4{Program: r.word()}
			n.Callback.NetID = string(r.opaque(16))
			n.Callback.Addr = string(r.opaque(64))
			n.Callback.Ident = r.word()
		}

		if r.present() {
			n.Confirm = &wire.ClientRecConfirm{}
			for i := 0; i < 8; i += 4 {
				binary.BigEndian.PutUint32(n.Confirm.Verifier[i:], r.word())
			}
		}

		if r.err == nil && n.Minor > 1 {
			r.fail(wire.ErrRecCorrupt)
		}
	case rec.Kind == 3:
		n := &rec.NLM

		n.MonName = string(r.opaque(1024))
		for i := 0; i < 16; i += 4 {
			binary.BigEndian.PutUint32(n.Priv[i:], r.word())
		}

		n.Host, n.Server = r.opaque(16), r.opaque(16)
		if r.err == nil && (!handAddr(n.Host) || !handAddr(n.Server)) {
			r.fail(wire.ErrRecCorrupt)
		}
	default:
		r.fail(wire.ErrRecCorrupt)
	}

	if r.err == nil && len(r.b) != 0 {
		r.fail(wire.ErrRecCorrupt)
	}

	if r.err != nil {
		return wire.ClientRec{}, r.err
	}

	return rec, nil
}

// FuzzClientRec fuzzes the decoder of the Adapter bytes: no panic; it accepts
// exactly what the second decoder, written by hand from the layout of the Adapter bytes, accepts,
// with the same refusal and the same value; and a value it returns encodes to
// bytes that decode to that value (RFC 20 section 5.4).
func FuzzClientRec(f *testing.F) {
	for _, c := range recGolden {
		b := readGolden(f, c.file)
		f.Add(b)

		for n := range len(b) {
			f.Add(b[:n])
		}

		flipped := bytes.Clone(b)
		flipped[len(b)/2] ^= 0xff
		f.Add(flipped)

		for _, v := range []byte{0, 2} {
			other := bytes.Clone(b)
			other[0] = v
			f.Add(other)
		}
	}

	for _, row := range corruptRows {
		f.Add(row.b)
	}

	f.Fuzz(func(t *testing.T, b []byte) {
		got, err := wire.DecodeClientRec(b)

		want, werr := new(handClientRec).decode(b)
		for _, e := range []error{wire.ErrRecTruncated, wire.ErrRecCorrupt, wire.ErrRecVersion} {
			if errors.Is(err, e) != errors.Is(werr, e) {
				t.Fatalf("%x: the codec says %v, the hand decoder %v", b, err, werr)
			}
		}

		if (err == nil) != (werr == nil) {
			t.Fatalf("%x: the codec says %v, the hand decoder %v", b, err, werr)
		}

		if err != nil {
			if !errors.Is(err, wire.ErrRecTruncated) && !errors.Is(err, wire.ErrRecCorrupt) &&
				!errors.Is(err, wire.ErrRecVersion) {
				t.Fatalf("%x: %v is none of the three reasons", b, err)
			}

			return
		}

		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%x: the codec reads %+v, the hand decoder %+v", b, got, want)
		}

		enc, err := wire.AppendClientRec(nil, &got)
		if err != nil {
			t.Fatalf("%x: %+v does not encode: %v", b, got, err)
		}

		again, err := wire.DecodeClientRec(enc)
		if err != nil || !reflect.DeepEqual(again, got) {
			t.Fatalf("%+v encodes to %x, which reads %+v (%v)", got, enc, again, err)
		}
	})
}

// handAuthSysBody is an authsys_parms written by RFC 5531 Appendix A's
// grammar: the stamp, the machine name as an XDR string, the uid, the gid and
// the group list as an XDR array.
func handAuthSysBody(stamp uint32, name []byte, uid, gid uint32, gids []uint32) []byte {
	b := binary.BigEndian.AppendUint32(nil, stamp)
	b = binary.BigEndian.AppendUint32(b, uint32(len(name)))
	b = append(b, name...)
	b = append(b, make([]byte, roundTo4(len(name))-len(name))...)
	b = binary.BigEndian.AppendUint32(b, uid)
	b = binary.BigEndian.AppendUint32(b, gid)

	b = binary.BigEndian.AppendUint32(b, uint32(len(gids)))
	for _, g := range gids {
		b = binary.BigEndian.AppendUint32(b, g)
	}

	return b
}

// handAuthSys reads an authsys_parms by the same grammar, with no regard for
// the decoder under test: its limits are RFC 5531's, a machine name of at most
// 255 bytes and at most 16 groups, and the body is exactly one authsys_parms,
// so a byte past the group list refuses it. A padding byte's value is not
// read, as the decoder does not read it. ok is false for a body the grammar
// refuses.
func handAuthSys(b []byte) (stamp uint32, name []byte, uid, gid uint32, gids []uint32, ok bool) {
	word := func() (uint32, bool) {
		if len(b) < 4 {
			return 0, false
		}

		w := binary.BigEndian.Uint32(b)
		b = b[4:]

		return w, true
	}

	var more bool
	if stamp, more = word(); !more {
		return
	}

	n, more := word()
	if !more || n > 255 || int(n) > len(b) || roundTo4(int(n)) > len(b) {
		return
	}

	name, b = b[:n], b[roundTo4(int(n)):]

	if uid, more = word(); !more {
		return
	}

	if gid, more = word(); !more {
		return
	}

	count, more := word()
	if !more || count > 16 || 4*int(count) > len(b) {
		return
	}

	for range count {
		g, _ := word()
		gids = append(gids, g)
	}

	return stamp, name, uid, gid, gids, len(b) == 0
}

// FuzzAuthSys fuzzes an AUTH_SYS credential's body against a second decoder
// written in this test from RFC 5531 Appendix A: no panic, the decoder accepts
// exactly the bodies the grammar does, and reads the same fields from them (RFC
// 5531 section 8.2, RFC 20 section 5.4).
func FuzzAuthSys(f *testing.F) {
	groups := func(n int) []uint32 {
		g := make([]uint32, n)
		for i := range g {
			g[i] = uint32(i + 1)
		}

		return g
	}
	for _, n := range []int{0, 16, 17} {
		f.Add(handAuthSysBody(7, []byte("host"), 1000, 100, groups(n)))
	}

	for _, n := range []int{255, 256} {
		f.Add(handAuthSysBody(7, make([]byte, n), 1000, 100, groups(3)))
	}

	whole := handAuthSysBody(7, []byte("host"), 1000, 100, groups(3))
	f.Add(append(whole[:len(whole):len(whole)], 0))
	f.Add(whole[:len(whole)-2])
	f.Fuzz(func(t *testing.T, body []byte) {
		a, err := wire.DecodeAuthSys(body)

		stamp, name, uid, gid, gids, ok := handAuthSys(body)
		if (err == nil) != ok {
			t.Fatalf("the decoder answers %v for %x, the grammar accepts it: %v", err, body, ok)
		}

		if err != nil {
			return
		}

		same := a.Stamp == stamp && bytes.Equal(a.MachineName(), name)

		same = same && a.UID == uid && a.GID == gid
		if !same || !slices.Equal(a.Groups(), gids) {
			t.Fatalf("the decoder reads %+v from %x, the grammar reads %d %q %d %d %v",
				a, body, stamp, name, uid, gid, gids)
		}
	})
}
