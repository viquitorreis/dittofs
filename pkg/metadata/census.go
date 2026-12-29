package metadata

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"syscall"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/codec"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// maxCensusEntries is the most distinct census entries one block may name.
// Folding its delta deletes the delta and writes one total per entry, which
// must fit the smallest K, floorKeys.
const maxCensusEntries = floorKeys - 1

// The longest Kind and key ID a material of a new block may have, so a
// census total's key and a delta's value have a worst case the backend's
// limits are checked against at Open.
const (
	maxMaterialKind = 32
	maxMaterialID   = 255
)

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

// censusEntries are the distinct entries a block's encodings name, in the
// order they first appear. An encoding of several materials is one entry
// each, and one without material is one entry of the zero material: whether
// it was applied changes nothing, since a reader needs its transform anyway.
func censusEntries(encs []entity.Encoding) []censusEntry {
	var out []censusEntry

	seen := map[censusEntry]bool{}
	add := func(e censusEntry) {
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}

	for _, enc := range encs {
		e := censusEntry{
			transform: enc.Transform,
			version:   enc.Version,
		}

		if len(enc.Material) == 0 {
			add(e)
		}

		for _, m := range enc.Material {
			e.material = m
			add(e)
		}
	}

	return out
}

// newBlockRecord writes the record of a block that had none and counts its
// encodings in the namespace's census, in the caller's transaction (RFC 5
// §5.3). Every path that creates a block record goes through here. It
// refuses encodings past the census bounds with ErrInconsistent, and an
// Update that returns an error writes nothing.
//
// decision: a block recorded by a build older than the census is never
// counted, so a store that holds one answers a census too low. No release
// has created a store. Count the blocks a store already holds when it opens,
// if a released build can have written a block with encodings before the
// census.
func newBlockRecord(tx kv.Txn, ns entity.NamespaceID, b entity.Block) error {
	entries := censusEntries(b.Encodings)
	if len(entries) > maxCensusEntries {
		return fmt.Errorf("%w: block %s names %d transforms and keys, past %d",
			ErrInconsistent, b.Name, len(entries), maxCensusEntries)
	}

	for _, e := range entries {
		if len(e.material.Kind) > maxMaterialKind || len(e.material.ID) > maxMaterialID {
			return fmt.Errorf(
				"%w: block %s names a key of a %d byte kind and a %d byte ID, past %d and %d",
				ErrInconsistent,
				b.Name,
				len(e.material.Kind),
				len(e.material.ID),
				maxMaterialKind,
				maxMaterialID,
			)
		}
	}

	if err := countEncodings(tx, ns, b.Encodings, false); err != nil {
		return err
	}

	return tx.Set(blockKey(ns, b.Name), encodeBlock(b))
}

// countEncodings writes the census delta of a block created, or pruned, with
// encs, and nothing for a block without any. The delta's key is unique and
// nothing is read, so two blocks under one key never conflict here.
func countEncodings(
	tx kv.Txn,
	ns entity.NamespaceID,
	encs []entity.Encoding,
	pruned bool,
) error {
	if len(encs) == 0 {
		return nil
	}

	d := censusDelta{
		pruned:  pruned,
		entries: censusEntries(encs),
	}

	return tx.Set(censusDeltaKey(ns, nextUnique()), encodeCensusDelta(d))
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

// Census yields what the block records of the namespace name: one row for
// each transform, version and material, with how many records name it (RFC 5
// §5.3). A block counts from its creation until it is pruned, retired and
// deleted ones included, since a deleted block's object may still be read
// back. A row absent is a count of zero, and the rows come in no order.
//
// It folds the deltas first, then sums the totals and the deltas left in one
// view. A fold may take a block's prune while the creation of another block
// under the same key is still a delta, so a total alone can say zero for a
// key in use. A sum below zero is ErrInconsistent, never an absent row.
//
// ponytail: only a read folds, so deltas grow between reads, bounded by the
// refresher that reads the census every few minutes. Add a background fold
// when a namespace's unfolded deltas show in a census read's profile.
func (b Blocks) Census(ctx context.Context) iter.Seq2[entity.EncodingCount, error] {
	return func(yield func(entity.EncodingCount, error) bool) {
		counts, err := b.census(ctx)
		if err != nil {
			yield(entity.EncodingCount{}, err)

			return
		}

		for _, c := range counts {
			if !yield(c, nil) {
				return
			}
		}
	}
}

func (b Blocks) census(ctx context.Context) ([]entity.EncodingCount, error) {
	if err := b.foldCensus(ctx); err != nil {
		return nil, err
	}

	sums := map[censusEntry]int64{}

	err := b.s.kv.View(ctx, func(r kv.Reader) error {
		clear(sums)

		for _, sub := range []byte{keys.NSCt, keys.NSCd} {
			prefix := append(keys.ID([]byte{keys.KindNS}, b.ns[:]), sub)

			for row, err := range r.Scan(prefix, nil) {
				if err != nil {
					return err
				}

				if err := addCensusRow(sums, sub, row.Key[len(prefix):], row.Value); err != nil {
					return err
				}
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	var out []entity.EncodingCount

	for e, n := range sums {
		if n < 0 {
			return nil, fmt.Errorf(
				"%w: the census of namespace %s counts %d blocks under %v",
				ErrInconsistent, b.ns, n, e,
			)
		}

		if n > 0 {
			out = append(out, entity.EncodingCount{
				Transform: e.transform,
				Version:   e.version,
				Material:  e.material,
				Blocks:    n,
			})
		}
	}

	return out, nil
}

// addCensusRow adds one stored census row to sums: a total's count, or one
// block up or down for each entry of a delta. rest is the row's key past its
// sub-kind, sub.
func addCensusRow(sums map[censusEntry]int64, sub byte, rest, value []byte) error {
	if sub == keys.NSCt {
		e, err := parseCensusTotalKey(rest)
		if err != nil {
			return err
		}

		n, err := decodeCensusTotal(value)
		if err != nil {
			return err
		}

		sums[e] += n

		return nil
	}

	d, err := decodeCensusDelta(value)
	if err != nil {
		return err
	}

	d.addTo(sums)

	return nil
}

func (d censusDelta) addTo(sums map[censusEntry]int64) {
	by := int64(1)
	if d.pruned {
		by = -1
	}

	for _, e := range d.entries {
		sums[e] += by
	}
}

// foldCensus adds the namespace's deltas to its totals, in transactions
// within the key budget. It folds at most as many as it found when it
// started, so blocks committed as fast as it folds never keep it here.
//
// decision: a fold is not marked as freeing space, since it writes totals
// and any reader can start one. Refused for want of space it stops, and the
// census still answers, reading every delta left; each prune adds one until
// room returns. Mark it if that scan ever passes a transaction's limits.
func (b Blocks) foldCensus(ctx context.Context) error {
	left := 0

	err := b.s.kv.View(ctx, func(r kv.Reader) error {
		left = 0

		for _, err := range r.Scan(censusDeltasPrefix(b.ns), nil) {
			if err != nil {
				return err
			}

			left++
		}

		return nil
	})
	if err != nil {
		return err
	}

	for left > 0 {
		n, err := b.foldCensusBatch(ctx, left)
		if errors.Is(err, syscall.ENOSPC) {
			return nil
		}

		if err != nil {
			return err
		}

		if n == 0 { // another reader folded the rest
			return nil
		}

		left -= n
	}

	return nil
}

// foldCensusBatch folds up to most deltas in one transaction, stopping
// before one whose delete and totals would pass the key budget, and returns
// how many it took. Two folds of one delta conflict on its delete, so it is
// added once. The first delta always fits: maxCensusEntries bounds it.
func (b Blocks) foldCensusBatch(ctx context.Context, most int) (int, error) {
	n := 0
	err := b.s.kv.Update(ctx, func(tx kv.Txn) error {
		n = 0
		sums := map[censusEntry]int64{}

		var folded [][]byte

		for row, err := range tx.Scan(censusDeltasPrefix(b.ns), nil) {
			if err != nil {
				return err
			}

			if len(folded) == most {
				break
			}

			d, err := decodeCensusDelta(row.Value)
			if err != nil {
				return err
			}

			totals := len(sums)

			for _, e := range d.entries {
				if _, ok := sums[e]; !ok {
					totals++
				}
			}

			if len(folded)+1+totals > b.s.k {
				break
			}

			d.addTo(sums)

			folded = append(folded, bytes.Clone(row.Key))
		}

		for _, k := range folded {
			if err := tx.Delete(k); err != nil {
				return err
			}
		}

		for e, by := range sums {
			if err := addCensusTotal(tx, censusTotalKey(b.ns, e), by); err != nil {
				return err
			}
		}

		n = len(folded)

		return nil
	})

	return n, err
}

// addCensusTotal moves a total by by. One that reaches zero is dropped, and
// one below zero is stored as it is: the creation it lacks may be a delta
// not folded yet, since deltas are not in the order they were written.
func addCensusTotal(tx kv.Txn, key []byte, by int64) error {
	if by == 0 {
		return nil
	}

	v, ok, err := get(tx, key)
	if err != nil {
		return err
	}

	var n int64

	if ok {
		if n, err = decodeCensusTotal(v); err != nil {
			return err
		}
	}

	if n+by == 0 {
		return tx.Delete(key)
	}

	return tx.Set(key, encodeCensusTotal(n+by))
}

// checkCensus compares every namespace's census, totals and deltas, with
// want, the entries its block records name, and reports each that differs.
func checkCensus(
	r kv.Reader,
	want map[entity.NamespaceID]map[censusEntry]int64,
	report func(string, ...any),
) error {
	got := map[entity.NamespaceID]map[censusEntry]int64{}

	for row, err := range r.Scan([]byte{keys.KindNS}, nil) {
		if err != nil {
			return err
		}

		id, rest, err := keys.ReadID(row.Key[1:], keys.IDLen)
		if err != nil {
			return err
		}

		if len(rest) == 0 || rest[0] != keys.NSCt && rest[0] != keys.NSCd {
			continue
		}

		ns := entity.NamespaceID(id)
		if got[ns] == nil {
			got[ns] = map[censusEntry]int64{}
		}

		if err := addCensusRow(got[ns], rest[0], rest[1:], row.Value); err != nil {
			return err
		}
	}

	for ns, entries := range want {
		for e, n := range entries {
			if got[ns][e] != n {
				report(
					"census of namespace %s: %d blocks under %v, %d records name it",
					ns,
					got[ns][e],
					e,
					n,
				)
			}
		}
	}

	for ns, entries := range got {
		for e, n := range entries {
			if want[ns][e] == 0 && n != 0 {
				report("census of namespace %s: %d blocks under %v, no record names it", ns, n, e)
			}
		}
	}

	return nil
}
