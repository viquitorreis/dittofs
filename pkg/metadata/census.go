package metadata

import (
	"encoding/binary"
	"fmt"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv/codec"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// maxCensusEntries is the most distinct census entries one block may name.
// Folding its delta deletes the delta and writes one total per entry, which
// must fit the smallest K, floorKeys.
const maxCensusEntries = floorKeys - 1

// censusEntry is what the census counts block records by: a transform, its
// version and one material, the zero one for a transform that takes none.
type censusEntry struct {
	transform uint16
	version   uint8
	material  entity.MaterialRef
}

func (e censusEntry) String() string {
	return fmt.Sprintf(
		"transform %d version %d, material %q %q %x",
		e.transform,
		e.version,
		e.material.Kind,
		e.material.ID,
		e.material.Fingerprint[:4],
	)
}

// censusDelta is one block's change to the census: every entry it names is
// one up at its creation, one down when it is pruned.
type censusDelta struct {
	pruned  bool
	entries []censusEntry
}

func censusDeltasPrefix(ns entity.NamespaceID) []byte {
	return append(keys.ID([]byte{keys.KindNS}, ns[:]), keys.NSCd)
}

func censusTotalsPrefix(ns entity.NamespaceID) []byte {
	return append(keys.ID([]byte{keys.KindNS}, ns[:]), keys.NSCt)
}

func censusDeltaKey(ns entity.NamespaceID, unique [32]byte) []byte {
	return keys.ID(censusDeltasPrefix(ns), unique[:])
}

func censusTotalKey(ns entity.NamespaceID, e censusEntry) []byte {
	k := binary.BigEndian.AppendUint16(censusTotalsPrefix(ns), e.transform)
	k = append(k, e.version)
	k = keys.String(k, []byte(e.material.Kind))
	k = keys.String(k, []byte(e.material.ID))

	return keys.ID(k, e.material.Fingerprint[:])
}

// parseCensusTotalKey reads a total's entry from rest, its key past the
// prefix.
func parseCensusTotalKey(rest []byte) (censusEntry, error) {
	fixed, rest, err := keys.ReadID(rest, transformIDLen+1)
	if err != nil {
		return censusEntry{}, err
	}

	kind, rest, err := keys.ReadString(rest)
	if err != nil {
		return censusEntry{}, err
	}

	id, rest, err := keys.ReadString(rest)
	if err != nil {
		return censusEntry{}, err
	}

	e := censusEntry{
		transform: binary.BigEndian.Uint16(fixed),
		version:   fixed[transformIDLen],
		material:  entity.MaterialRef{Kind: string(kind), ID: string(id)},
	}

	if len(rest) != len(e.material.Fingerprint) {
		return censusEntry{}, fmt.Errorf("%w: census total key", keys.ErrMalformed)
	}

	copy(e.material.Fingerprint[:], rest)

	return e, nil
}

func encodeCensusDelta(d censusDelta) []byte {
	w := codec.NewWriter(v1).Bool(d.pruned).Len(len(d.entries))

	for _, e := range d.entries {
		w.Fixed(binary.BigEndian.AppendUint16(nil, e.transform)).Uint8(e.version)
		w.String(e.material.Kind).String(e.material.ID).Fixed(e.material.Fingerprint[:])
	}

	return w.Encode()
}

// decodeCensusDelta reads a delta. It refuses one of no entry, which none is
// written for, and one of more than a block may name, which no fold could
// take within its key budget.
func decodeCensusDelta(b []byte) (censusDelta, error) {
	r, err := open(b)
	if err != nil {
		return censusDelta{}, err
	}

	d := censusDelta{pruned: r.Bool()}
	n := r.Len()

	if n > maxCensusEntries {
		return censusDelta{}, fmt.Errorf("%w: a census delta of %d entries", errMalformed, n)
	}

	for range n {
		var e censusEntry
		if id := r.Fixed(transformIDLen); id != nil {
			e.transform = binary.BigEndian.Uint16(id)
		}

		e.version = r.Uint8()
		e.material.Kind, e.material.ID = r.String(), r.String()
		copy(e.material.Fingerprint[:], r.Fixed(len(e.material.Fingerprint)))
		d.entries = append(d.entries, e)
	}

	if err := r.Done(); err != nil {
		return censusDelta{}, err
	}

	if n == 0 {
		return censusDelta{}, fmt.Errorf("%w: a census delta of no entry", errMalformed)
	}

	return d, nil
}

// encodeCensusTotal encodes a total. It may be below zero: a fold can take a
// block's prune before its creation.
func encodeCensusTotal(n int64) []byte {
	return codec.NewWriter(v1).Int64(n).Encode()
}

func decodeCensusTotal(b []byte) (int64, error) {
	r, err := open(b)
	if err != nil {
		return 0, err
	}

	n := r.Int64()

	return n, r.Done()
}
