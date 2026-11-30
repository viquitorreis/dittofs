package v4

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/resources"
)

// seeds adds every golden file to f, each as it is and, where it opens with a
// record mark, past it.
func seeds(f *testing.F, add func(b []byte)) {
	files, err := filepath.Glob("../../wire/testdata/golden/*.hex")
	if err != nil || len(files) == 0 {
		f.Fatalf("no golden file found: %v", err)
	}
	for _, name := range files {
		b := golden(f, strings.TrimSuffix(filepath.Base(name), ".hex"))
		add(b)
		if len(b) > 4 {
			add(b[4:])
		}
	}
}

// FuzzCompound holds the COMPOUND row's decoder to the header's parse, an
// independent decoder, for any call wire.ParseCall accepts as a COMPOUND. The
// decoder takes no more than the call's arguments. Where it decodes, it reads
// the header's minor version, and its count is the word after that minor
// version. The head it echoes carries wire.Call.Tag's tag. ILLEGAL's decoder
// takes exactly the bytes the COMPOUND row leaves (RFC 20 section 5.4, RFC 21
// section 11). Where the call is of minor version 1 or more and the header
// reads SEQUENCE's fields, the SEQUENCE row's decoder reads the same ones from
// the bytes after the operation's code (RFC 21 section 3.1).
func FuzzCompound(f *testing.F) {
	seeds(f, func(b []byte) { f.Add(b) })
	f.Add(sequenceSeed(1))
	f.Add(sequenceSeed(0))

	illegal := Table(&Handlers{}).Ops[wire.ProcCompound].Members.Ops[opIllegal]
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := wire.ParseCall(b)
		if err != nil {
			return
		}
		minor, ok := c.MinorVersion()
		if !ok {
			return
		}
		args := c.Args()
		inv, n, err := decodeCompound(args, core.Version(minor))
		if err != nil {
			return
		}
		var a compoundArgs
		if _, err := a.DecodeWire(args, core.Version(minor)); err != nil || int(a.Minor) != minor {
			t.Fatalf("the COMPOUND row's arguments read a minor version of %d (%v), the header's is %d", a.Minor, err, minor)
		}
		if n < 0 || n > len(args) {
			t.Fatalf("the COMPOUND row took %d bytes of %d", n, len(args))
		}
		tag := c.Tag()
		at := 4 + len(tag) + (4-len(tag)%4)%4 + 4 // the tag's length, the tag padded, the minor version
		if len(args) < at+4 {
			t.Fatalf("the COMPOUND row decoded %d bytes of arguments, which hold no count after the minor version at %d", len(args), at)
		}
		if want := int(binary.BigEndian.Uint32(args[at:])); inv.Count != want {
			t.Fatalf("the COMPOUND row reads a count of %d, the word after the minor version is %d", inv.Count, want)
		}
		out := &resources.Buf{}
		if err := inv.EncodeHead(out, core.Status(wire.NFS4ErrOpIllegal), 3, core.Version(minor)); err != nil {
			t.Fatal(err)
		}
		if want := wire.AppendCompoundStatus(nil, wire.NFS4ErrOpIllegal, tag, 3); !bytes.Equal(out.B, want) {
			t.Fatalf("the head echoes %x, the header's tag gives %x", out.B, want)
		}

		if seq, ok := c.Sequence(); ok {
			// the count and SEQUENCE's code follow the minor version.
			var got sequenceArgs

			k, err := got.DecodeWire(args[at+8:], uint32(minor))
			if err != nil || k != 32 {
				t.Fatalf("the header reads SEQUENCE's fields, the decoder %d bytes (%v)", k, err)
			}

			if got.SessionID != seq.Session || got.SequenceID != seq.SeqID ||
				got.SlotID != seq.Slot || got.HighestSlot != seq.HighestSlot ||
				got.CacheThis != seq.CacheThis {
				t.Fatalf("the header reads %+v, the decoder %+v", seq, got)
			}
		}
		rest := args[n:]
		if _, k, err := illegal.Decode(rest, core.Version(minor)); err != nil || k != len(rest) {
			t.Fatalf("ILLEGAL took %d bytes of %d, %v", k, len(rest), err)
		}
	})
}

// codec is what the generator writes for each struct codecTypes lists.
type codec interface {
	DecodeWire(b []byte, v uint32) (int, error)
	EncodeWire(v uint32, out *resources.Buf) error
}

// FuzzCodec decodes an input's bytes past its first two as the struct its
// first picks among every struct the generator wrote a codec for, at the
// minor version its second names: what decodes takes no more than the bytes,
// and re-encodes to bytes that decode, whole, to the same value, but for a
// fattr naming an attribute not served, which the decode keeps for the
// handler to refuse and no encoder writes (RFC 20 section 5.4). Seeded with every golden file for every struct. A round trip
// alone passes where encoder and decoder share a bug: the generator's runtime
// is held to a second decoder by wire's own FuzzCodec, and these structs'
// bytes by the golden files the loopback tests compare.
func FuzzCodec(f *testing.F) {
	kinds := len(codecTypes())
	seeds(f, func(b []byte) {
		for i := range kinds {
			f.Add(append([]byte{byte(i), 1}, b...))
		}
	})
	f.Fuzz(func(t *testing.T, in []byte) {
		if len(in) < 2 {
			return
		}
		pick, v, b := int(in[0])%kinds, uint32(in[1]%3), in[2:]
		got := codecTypes()[pick].(codec)
		n, err := got.DecodeWire(b, v)
		if err != nil {
			return
		}
		if n < 0 || n > len(b) {
			t.Fatalf("%T at %d: took %d bytes of %d", got, v, n, len(b))
		}
		if a, ok := got.(*fattr); ok && a.unsupported() != nil {
			return
		}
		out := &resources.Buf{}
		if err := got.EncodeWire(v, out); err != nil {
			t.Fatalf("%T at %d: a decoded value does not encode: %v", got, v, err)
		}
		again := codecTypes()[pick].(codec)
		if m, err := again.DecodeWire(out.B, v); err != nil || m != len(out.B) || !reflect.DeepEqual(again, got) {
			t.Fatalf("%T at %d: %+v encodes to %x, which reads back as %+v (%d of %d bytes, %v)", got, v, got, out.B, again, m, len(out.B), err)
		}
	})
}

// FuzzAttrs decodes an input's bytes past its first as fattr4 at the minor
// version its first names: what decodes takes no more than the bytes and came
// with a mask of at most eight words; one naming an attribute not served holds
// unserved alone, no attribute present; any other re-encodes to bytes that
// decode, whole, to the same value (RFC 20 section 5.4, RFC 21 section 11). Seeded
// with every 4-byte-aligned tail of knfsd's captured GETATTR and SETATTR calls
// and replies, at their minor version, so each fattr4 they carry starts a
// seed, and with a mask of nine words.
func FuzzAttrs(f *testing.F) {
	captures, err := filepath.Glob("../../wire/testdata/golden/knfsd-nfs4-nfs4?-*etattr*.hex")
	if err != nil || len(captures) == 0 {
		f.Fatalf("no GETATTR or SETATTR capture found: %v", err)
	}
	for _, path := range captures {
		name := strings.TrimSuffix(filepath.Base(path), ".hex")
		v := name[len("knfsd-nfs4-nfs4")] - '0'
		b := golden(f, name)
		for at := 0; at < len(b); at += 4 {
			f.Add(append([]byte{v}, b[at:]...))
		}
	}
	f.Add(append([]byte{0}, words(9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)...))
	f.Fuzz(func(t *testing.T, in []byte) {
		if len(in) < 1 {
			return
		}
		v, b := uint32(in[0]%3), in[1:]
		var a fattr
		n, err := a.DecodeWire(b, v)
		if err != nil {
			return
		}
		if n < 0 || n > len(b) {
			t.Fatalf("at %d: took %d bytes of %d", v, n, len(b))
		}
		if count := binary.BigEndian.Uint32(b); count > 8 {
			t.Fatalf("at %d: a mask of %d words decoded", v, count)
		}
		if a.unsupported() != nil {
			if !reflect.DeepEqual(a, fattr{unserved: true}) {
				t.Fatalf("at %d: an attribute present beside one not served: %+v", v, a)
			}
			return
		}
		out := &resources.Buf{}
		if err := a.EncodeWire(v, out); err != nil {
			t.Fatalf("at %d: a decoded fattr4 does not encode: %v", v, err)
		}
		var again fattr
		if m, err := again.DecodeWire(out.B, v); err != nil || m != len(out.B) || !reflect.DeepEqual(again, a) {
			t.Fatalf("at %d: %+v encodes to %x, which reads back as %+v (%d of %d bytes, %v)", v, a, out.B, again, m, len(out.B), err)
		}
	})
}

// sequenceSeed is a call of one COMPOUND of minor version minor whose one
// operation is SEQUENCE.
func sequenceSeed(minor uint32) []byte {
	args := words(0, minor, 1, opSequence)
	args = append(args, make([]byte, 16)...)
	args = append(args, words(1, 2, 3, 1)...)

	head := words(1, 0, 2, wire.ProgNFS, wire.VersNFS4, wire.ProcCompound, 0, 0, 0, 0)

	return append(head, args...)
}
