package metadata

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv/codec"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// FuzzCensusRecords decodes any bytes as a census delta, as a total and as
// what follows a total's key prefix. Nothing panics; a refusal is a named
// error; what a decoder accepts encodes back to bytes that decode to the
// same record, and an entry's key is the one it was read from, so no two
// entries share a total.
func FuzzCensusRecords(f *testing.F) {
	for _, c := range contentCodecCases() {
		if strings.HasPrefix(c.name, "census") {
			f.Add(mustHex(c.golden))
		}
	}

	var ns entity.NamespaceID

	prefix := censusTotalsPrefix(ns)
	// An ID holding a zero byte, and one that begins another.
	for _, id := range []string{"k1", "k1\x00", "k1\x00\x01", "k10", ""} {
		e := censusEntry{
			transform: 2,
			version:   1,
			material: entity.MaterialRef{
				Kind: "data-key",
				ID:   id,
			},
		}

		f.Add(censusTotalKey(ns, e)[len(prefix):])
	}

	whole := censusTotalKey(ns, censusEntry{})[len(prefix):]
	tooMany := censusDelta{entries: make([]censusEntry, maxCensusEntries+1)}

	// A fingerprint one byte short, one byte long, a delta of no entry and
	// one of more entries than a block may name.
	f.Add(whole[:len(whole)-1])
	f.Add(append(bytes.Clone(whole), 0))
	f.Add([]byte{v1, 0, 0})
	f.Add(encodeCensusDelta(tooMany))

	named := []error{
		errMalformed,
		keys.ErrMalformed,
		codec.ErrVersion,
		codec.ErrTruncated,
		codec.ErrTrailing,
	}
	refused := func(t *testing.T, b []byte, err error) {
		t.Helper()

		for _, n := range named {
			if errors.Is(err, n) {
				return
			}
		}

		t.Fatalf("%x: unnamed error %v", b, err)
	}

	f.Fuzz(func(t *testing.T, b []byte) {
		if d, err := decodeCensusDelta(b); err != nil {
			refused(t, b, err)
		} else {
			if len(d.entries) == 0 || len(d.entries) > maxCensusEntries {
				t.Fatalf("%x: a delta of %d entries", b, len(d.entries))
			}

			again, err := decodeCensusDelta(encodeCensusDelta(d))
			if err != nil || !reflect.DeepEqual(again, d) {
				t.Fatalf("%x: re-encoded decodes to\n%+v, %v\nwant %+v", b, again, err, d)
			}
		}

		if n, err := decodeCensusTotal(b); err != nil {
			refused(t, b, err)
		} else if again, err := decodeCensusTotal(encodeCensusTotal(n)); err != nil || again != n {
			t.Fatalf("%x: total %d re-encoded decodes to %d, %v", b, n, again, err)
		}

		if e, err := parseCensusTotalKey(b); err != nil {
			refused(t, b, err)
		} else if k := censusTotalKey(ns, e); !bytes.Equal(k[len(prefix):], b) {
			t.Fatalf("%x: entry %v, whose key is %x", b, e, k[len(prefix):])
		}
	})
}
