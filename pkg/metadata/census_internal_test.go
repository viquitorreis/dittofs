package metadata

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"strings"
	"sync"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
)

// sealedBy is what a put sealed under one data key reports: a transform
// without a material, then the encrypting one naming the key.
func sealedBy(key string) []entity.Encoding {
	return []entity.Encoding{
		{
			Transform: 1,
			Version:   1,
			Applied:   true,
		},
		{
			Transform: 2,
			Version:   1,
			Applied:   true,
			Material: []entity.MaterialRef{
				{
					Kind:        "data-key",
					ID:          key,
					Fingerprint: [32]byte{31: 7},
				},
			},
		},
	}
}

// wide is materials distinct materials of one transform, then plain
// transforms that take none: one census entry each.
func wide(materials, plain int) []entity.Encoding {
	out := []entity.Encoding{
		{
			Transform: 1000,
		},
	}

	for i := range materials {
		out[0].Material = append(out[0].Material, entity.MaterialRef{ID: string(rune('a' + i))})
	}

	for i := range plain {
		out = append(out, entity.Encoding{Transform: uint16(i)})
	}

	return out
}

// encoded commits a block of one new chunk under encs, live under a ref of a
// file of its own.
func (f *cfix) encoded(encs []entity.Encoding) (entity.BlockName, entity.FileID) {
	f.t.Helper()

	name, file := f.name(), f.file(mib)
	h := entity.ChunkHash(name)

	if _, err := f.tryCommitEncoded(name, file, encs, carry(h), ref(0, mib, h, 1, 1)); err != nil {
		f.t.Fatal(err)
	}

	return name, file
}

// prunable commits a block under encs, drops its last ref and takes it to
// deleted with its object gone, so Prune may remove it.
func (f *cfix) prunable(encs []entity.Encoding) entity.BlockName {
	f.t.Helper()

	name, file := f.encoded(encs)
	f.retire(file)
	f.expire(name)

	return name
}

// intend records the put intent a named commit or an abandon needs.
func (f *cfix) intend(name entity.BlockName) {
	f.t.Helper()

	in := Intent{Domain: DomainShard}
	if err := f.s.Content().Intend(context.Background(), f.ns, name, in); err != nil {
		f.t.Fatal(err)
	}
}

// retire replaces a file's data ref with a zero ref, which retires the block
// it named.
func (f *cfix) retire(file entity.FileID) {
	f.t.Helper()

	if _, err := f.s.Content().Commit(context.Background(), BlockCommit{
		Namespace: f.ns,
		Files:     []FileCommit{f.fc(file, zeroRef(0, mib, 2))},
	}); err != nil {
		f.t.Fatal(err)
	}
}

// expire moves a retired block to deleted, its object gone.
func (f *cfix) expire(name entity.BlockName) {
	f.t.Helper()

	ctx, names := context.Background(), []entity.BlockName{name}

	f.due(name)

	if errs := f.s.Blocks(f.ns).MarkDeleted(ctx, names); errs[0] != nil {
		f.t.Fatal(errs[0])
	}

	if err := f.s.Blocks(f.ns).Deleted(ctx, names); err != nil {
		f.t.Fatal(err)
	}
}

// deltas and totals are how many rows of each the namespace holds.
func (f *cfix) deltas() int {
	return f.rows(censusDeltasPrefix(f.ns))
}

func (f *cfix) totals() int {
	return f.rows(censusTotalsPrefix(f.ns))
}

// trackingKV records every key and every prefix an Update reads or guards,
// and holds the first try of the two Updates after pairUp until both have
// run, so the two commit from snapshots that saw neither.
type trackingKV struct {
	kv.KV

	mu    sync.Mutex
	read  [][]byte
	tries int
	pair  *sync.WaitGroup
	free  int // the Updates the pair still waits for
}

func (k *trackingKV) pairUp() {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.read, k.tries = nil, 0
	k.pair, k.free = &sync.WaitGroup{}, 2
	k.pair.Add(k.free)
}

func (k *trackingKV) note(keys ...[]byte) {
	k.mu.Lock()
	defer k.mu.Unlock()

	for _, key := range keys {
		k.read = append(k.read, bytes.Clone(key))
	}
}

func (k *trackingKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	k.mu.Lock()
	first := k.free > 0

	if first {
		k.free--
	}

	pair := k.pair
	k.mu.Unlock()

	return k.KV.Update(ctx, func(tx kv.Txn) error {
		k.mu.Lock()
		k.tries++
		k.mu.Unlock()

		err := fn(&trackingTxn{tx, k})

		if first {
			first = false

			pair.Done()
			pair.Wait()
		}

		return err
	})
}

type trackingTxn struct {
	kv.Txn

	k *trackingKV
}

func (t *trackingTxn) Get(key []byte) ([]byte, error) {
	t.k.note(key)

	return t.Txn.Get(key)
}

func (t *trackingTxn) GetMany(keys [][]byte) ([][]byte, error) {
	t.k.note(keys...)

	return t.Txn.GetMany(keys)
}

func (t *trackingTxn) Versions(keys [][]byte) ([]uint64, error) {
	t.k.note(keys...)

	return t.Txn.Versions(keys)
}

func (t *trackingTxn) Scan(prefix, after []byte) iter.Seq2[kv.KeyValue, error] {
	t.k.note(prefix)

	return t.Txn.Scan(prefix, after)
}

func (t *trackingTxn) Before(prefix, key []byte) (kv.KeyValue, bool, error) {
	t.k.note(prefix)

	return t.Txn.Before(prefix, key)
}

func (t *trackingTxn) Guard(key []byte) error {
	t.k.note(key)

	return t.Txn.Guard(key)
}

func (t *trackingTxn) GuardRange(prefix []byte) error {
	t.k.note(prefix)

	return t.Txn.GuardRange(prefix)
}

// RFC 5 §5.3 counts a block's encodings in the transaction that creates or
// prunes it. Neither reads the census: a counter read there would make every
// two commits under one key conflict, so a busy namespace would retry its
// commits for ever.
func TestCensusCountingReadsNoCounter(t *testing.T) {
	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			var track *trackingKV

			f := b.open(t, func(db kv.KV) kv.KV {
				track = &trackingKV{KV: db}

				return track
			})
			blocks := f.s.Blocks(f.ns)
			ctx := t.Context()

			commit := func() func() error {
				name, file := f.name(), f.file(mib)
				h := entity.ChunkHash(name)

				f.intend(name)

				return func() error {
					_, err := f.s.Content().Commit(ctx, BlockCommit{
						Namespace: f.ns,
						Name:      name,
						Size:      mib,
						Chunks:    carry(h),
						Files:     []FileCommit{f.fc(file, ref(0, mib, h, 1, 1))},
						Encodings: sealedBy("k"),
					})

					return err
				}
			}
			prune := func() func() error {
				name := f.prunable(sealedBy("k"))

				return func() error {
					return blocks.Prune(ctx, []entity.BlockName{name})
				}
			}

			for _, c := range []struct {
				name   string
				first  func() error
				second func() error
			}{
				{
					name:   "two commits",
					first:  commit(),
					second: commit(),
				},
				{
					name:   "a prune and a commit",
					first:  prune(),
					second: commit(),
				},
				{
					name:   "two prunes",
					first:  prune(),
					second: prune(),
				},
			} {
				before := f.rows(censusDeltasPrefix(f.ns))

				track.pairUp()

				var (
					errs [2]error
					wg   sync.WaitGroup
				)

				for i, op := range []func() error{c.first, c.second} {
					wg.Go(func() {
						errs[i] = op()
					})
				}

				wg.Wait()

				track.mu.Lock()
				tries, read := track.tries, track.read
				track.mu.Unlock()

				if err := errors.Join(errs[:]...); err != nil {
					t.Fatalf("%s under one key: %v", c.name, err)
				}

				if tries != 2 {
					t.Errorf("%s under one key took %d tries, want 2, one each", c.name, tries)
				}

				census := [][]byte{censusDeltasPrefix(f.ns), censusTotalsPrefix(f.ns)}

				for _, key := range read {
					for _, census := range census {
						if bytes.HasPrefix(key, census) || bytes.HasPrefix(census, key) {
							t.Errorf("%s read %x, which reaches the census", c.name, key)
						}
					}
				}

				if n := f.rows(censusDeltasPrefix(f.ns)) - before; n != 2 {
					t.Errorf("%s wrote %d census deltas, want 2, one each", c.name, n)
				}
			}
		})
	}
}

// A block without encodings has nothing to count: neither its commit nor its
// prune, nor an abandoned name's record, writes a census key.
func TestCensusWritesNothingWithoutEncodings(t *testing.T) {
	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)
			blocks := f.s.Blocks(f.ns)
			ctx := t.Context()

			pruned, abandoned := f.prunable(nil), f.name()

			if err := blocks.Prune(ctx, []entity.BlockName{pruned}); err != nil {
				t.Fatal(err)
			}

			if _, ok := f.block(pruned); ok {
				t.Fatalf("block %s after Prune: still recorded", pruned)
			}

			f.intend(abandoned)

			if err := blocks.Abandon(ctx, []entity.BlockName{abandoned}); err != nil {
				t.Fatal(err)
			}

			if _, ok := f.block(abandoned); !ok {
				t.Fatalf("abandoned block %s: no record", abandoned)
			}

			if d, n := f.deltas(), f.totals(); d+n != 0 {
				t.Errorf("blocks without encodings left %d deltas and %d totals, want none", d, n)
			}

			f.checkCounts()
		})
	}
}

// A block at every census bound commits: the most distinct entries, the
// longest Kind and the longest ID. One past any of them is refused and
// writes nothing. A wider delta could never be folded within K at its floor.
func TestCensusBounds(t *testing.T) {
	named := func(kind, id int) []entity.Encoding {
		return []entity.Encoding{
			{
				Transform: 2,
				Material: []entity.MaterialRef{
					{
						Kind: strings.Repeat("k", kind),
						ID:   strings.Repeat("\x00", id),
					},
				},
			},
		}
	}

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)

			for _, c := range []struct {
				name string
				encs []entity.Encoding
				ok   bool
			}{
				{
					name: "15 distinct entries",
					encs: wide(4, 11),
					ok:   true,
				},
				{
					name: "16 distinct entries",
					encs: wide(4, 12),
				},
				{
					name: "a Kind of 32 bytes and an ID of 255",
					encs: named(32, 255),
					ok:   true,
				},
				{
					name: "a Kind of 33 bytes",
					encs: named(33, 255),
				},
				{
					name: "an ID of 256 bytes",
					encs: named(32, 256),
				},
			} {
				before := f.rows(censusDeltasPrefix(f.ns))
				name, file := f.name(), f.file(mib)
				h := entity.ChunkHash(name)

				_, err := f.tryCommitEncoded(name, file, c.encs, carry(h), ref(0, mib, h, 1, 1))
				if c.ok && err != nil || !c.ok && !errors.Is(err, ErrInconsistent) {
					t.Errorf("commit naming %s: %v, want applied %v", c.name, err, c.ok)
				}

				want := 0
				if c.ok {
					want = 1
				}

				_, recorded := f.block(name)
				_, owned := f.chunkRec(h)
				deltas := f.rows(censusDeltasPrefix(f.ns)) - before

				if recorded != c.ok || owned != c.ok || deltas != want {
					t.Errorf("commit naming %s: block %v, chunk %v, %d deltas, want %v, %v, %d",
						c.name, recorded, owned, deltas, c.ok, c.ok, want)
				}
			}

			f.checkCounts()
		})
	}
}
