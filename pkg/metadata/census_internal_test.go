package metadata

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
	"github.com/cubbit/dittofs/pkg/sim"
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

			f.s.SetKeyBudget(floorKeys)
			f.wantCensus("the blocks within the bounds", f.walk())

			if n := f.deltas(); n != 0 {
				t.Errorf("%d deltas no fold took, want none", n)
			}

			f.checkCounts()
		})
	}
}

// censusCounts is a census by entry, each key's Blocks left at zero.
type censusCounts map[entity.EncodingCount]int64

func entryOf(transform uint16, version uint8, m entity.MaterialRef) entity.EncodingCount {
	return entity.EncodingCount{
		Transform: transform,
		Version:   version,
		Material:  m,
	}
}

// keyEntry is the entry sealedBy(name) counts beside its plain transform.
func keyEntry(name string) entity.EncodingCount {
	return entryOf(2, 1, sealedBy(name)[1].Material[0])
}

// plainEntry is the entry of sealedBy's transform without a material.
var plainEntry = entryOf(1, 1, entity.MaterialRef{})

// census reads the namespace's census, refusing a row of no block or an
// entry yielded twice.
func (f *cfix) census() (censusCounts, error) {
	f.t.Helper()

	got := censusCounts{}

	for c, err := range f.s.Blocks(f.ns).Census(context.Background()) {
		if err != nil {
			return nil, err
		}

		n := c.Blocks
		c.Blocks = 0

		if _, twice := got[c]; twice || n <= 0 {
			f.t.Errorf("Census yielded %+v with %d blocks, repeated %v", c, n, twice)
		}

		got[c] = n
	}

	return got, nil
}

// wantCensus fails unless the census is want.
func (f *cfix) wantCensus(what string, want censusCounts) {
	f.t.Helper()

	got, err := f.census()
	if err != nil {
		f.t.Fatalf("%s: Census: %v", what, err)
	}

	if !maps.Equal(got, want) {
		f.t.Errorf("%s: Census = %v, want %v", what, got, want)
	}
}

// walk counts the entries of every block record, the census's definition.
func (f *cfix) walk() censusCounts {
	f.t.Helper()

	out := censusCounts{}

	if err := f.s.kv.View(context.Background(), func(r kv.Reader) error {
		clear(out)

		prefix := append([]byte{keys.KindB}, f.ns[:]...)

		for row, err := range r.Scan(prefix, nil) {
			if err != nil {
				return err
			}

			blk, err := decodeBlock(entity.BlockName(row.Key[len(prefix):]), row.Value)
			if err != nil {
				return err
			}

			names := map[entity.EncodingCount]bool{}

			for _, e := range blk.Encodings {
				if len(e.Material) == 0 {
					names[entryOf(e.Transform, e.Version, entity.MaterialRef{})] = true
				}

				for _, m := range e.Material {
					names[entryOf(e.Transform, e.Version, m)] = true
				}
			}

			for n := range names {
				out[n]++
			}
		}

		return nil
	}); err != nil {
		f.t.Fatal(err)
	}

	return out
}

func (f *cfix) prune(names ...entity.BlockName) {
	f.t.Helper()

	if err := f.s.Blocks(f.ns).Prune(context.Background(), names); err != nil {
		f.t.Fatal(err)
	}
}

// hookKV runs a hook right before each View, and one before each Update. A
// hook's own calls run none.
type hookKV struct {
	kv.KV

	view, update func()
}

func hooked(k **hookKV) func(kv.KV) kv.KV {
	return func(db kv.KV) kv.KV {
		*k = &hookKV{KV: db}

		return *k
	}
}

func (k *hookKV) run(hook func()) {
	if hook == nil {
		return
	}

	view, update := k.view, k.update
	k.view, k.update = nil, nil

	hook()

	k.view, k.update = view, update
}

func (k *hookKV) View(ctx context.Context, fn func(kv.Reader) error) error {
	k.run(k.view)

	return k.KV.View(ctx, fn)
}

func (k *hookKV) Update(ctx context.Context, fn func(kv.Txn) error) error {
	k.run(k.update)

	return k.KV.Update(ctx, fn)
}

// beforeLastView runs hook before the second of a Census's two views, the
// one that sums, once its fold is over.
func (k *hookKV) beforeLastView(hook func()) {
	views := 0
	k.view = func() {
		if views++; views == 2 {
			hook()
		}
	}
}

// RFC 5 §5.3: the census counts every block record until it is pruned. Over
// random commits, retirements, resurrections, abandons and prunes, a name
// given twice and pruned again included, it equals a walk of the records
// after every step.
func TestCensusEqualsAWalk(t *testing.T) {
	const (
		steps = 60
		seed  = 1
	)

	type held struct {
		name  entity.BlockName
		chunk entity.ChunkHash
		file  entity.FileID
	}

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)
			ctx := t.Context()
			rng := rand.New(rand.NewPCG(seed, 0))
			chains := [][]entity.Encoding{sealedBy("k1"), sealedBy("k2"), nil}

			var live, retired []held

			take := func(from *[]held) held {
				i := rng.IntN(len(*from))
				h := (*from)[i]
				*from = slices.Delete(*from, i, i+1)

				return h
			}

			ran := map[string]int{}

			for step := range steps {
				encs := chains[rng.IntN(len(chains))]

				var what string

				switch op := rng.IntN(6); {
				case op == 1 && len(live) > 0:
					what = "retire"
					h := take(&live)
					f.retire(h.file)
					retired = append(retired, h)
				case op == 2 && len(retired) > 0:
					what = "resurrect"
					h := take(&retired)
					h.file = f.file(mib)

					// A block that does not carry the chunk names it, so the
					// chunk's own block is live again.
					by := held{
						name: f.name(),
						file: f.file(mib),
					}
					by.chunk = entity.ChunkHash(by.name)

					f.intend(by.name)

					if _, err := f.s.Content().Commit(ctx, BlockCommit{
						Namespace: f.ns,
						Name:      by.name,
						Size:      mib,
						Chunks:    carry(by.chunk),
						Files: []FileCommit{
							f.fc(by.file, ref(0, mib, by.chunk, 1, 1)),
							f.fc(h.file, ref(0, mib, h.chunk, 1, 1)),
						},
						Encodings: encs,
					}); err != nil {
						t.Fatal(err)
					}

					if blk, _ := f.block(h.name); blk.State != entity.BlockLive {
						t.Fatalf("block %s after a new ref: %+v, want live", h.name, blk)
					}

					live = append(live, h, by)
				case op == 3 && len(retired) > 0:
					what = "prune"
					h := take(&retired)
					f.expire(h.name)
					f.prune(h.name, h.name)
					f.prune(h.name)
				case op == 4:
					what = "born retired"
					h := held{name: f.name()}
					h.chunk = entity.ChunkHash(h.name)

					// The file is gone, so the commit applies no ref.
					gone := entity.NewFileID()

					_, err := f.tryCommitEncoded(
						h.name,
						gone,
						encs,
						carry(h.chunk),
						ref(0, mib, h.chunk, 1, 1),
					)
					if err != nil {
						t.Fatal(err)
					}

					if blk, _ := f.block(h.name); blk.State != entity.BlockRetired {
						t.Fatalf("block %s of no ref: %+v, want retired", h.name, blk)
					}

					retired = append(retired, h)
				case op == 5:
					what = "abandon"
					name := f.name()

					f.intend(name)

					if err := f.s.Blocks(f.ns).Abandon(ctx, []entity.BlockName{name}); err != nil {
						t.Fatal(err)
					}
				default:
					what = "commit"
					h := held{}
					h.name, h.file = f.encoded(encs)
					h.chunk = entity.ChunkHash(h.name)
					live = append(live, h)
				}

				ran[what]++

				f.wantCensus(fmt.Sprintf("step %d, %s", step, what), f.walk())

				if t.Failed() {
					return
				}
			}

			if len(ran) != 6 {
				t.Errorf("the steps ran only %v", ran)
			}

			f.checkCounts()
		})
	}
}

// A block that takes over another's chunk is counted on its own: once the
// first is pruned the key it shared is still named by one block, so the key
// must not read as unused.
func TestCensusKeepsAKeyItsRepointedBlockNames(t *testing.T) {
	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)
			first, second, h := f.name(), f.name(), chunk(1)

			for _, name := range []entity.BlockName{first, second} {
				file := f.file(mib)

				_, err := f.tryCommitEncoded(
					name,
					file,
					sealedBy("k"),
					carry(h),
					ref(0, mib, h, 1, 1),
				)
				if err != nil {
					t.Fatal(err)
				}

				if name == first { // a chunk leaves only a block that is not live
					f.retire(file)
				}
			}

			if rec, ok := f.chunkRec(h); !ok || rec.Block != second {
				t.Fatalf("chunk after the second commit = %+v, want owned by block %s", rec, second)
			}

			f.wantCensus("both recorded", censusCounts{plainEntry: 2, keyEntry("k"): 2})
			f.expire(first)
			f.prune(first)
			f.wantCensus("the first pruned", censusCounts{plainEntry: 1, keyEntry("k"): 1})
			f.checkCounts()
		})
	}
}

// A block naming one entry in several encodings, or twice in one, counts
// once, and nothing is left of it once it is pruned.
func TestCensusCountsABlockOncePerEntry(t *testing.T) {
	m := entity.MaterialRef{
		Kind: "data-key",
		ID:   "k",
	}
	encs := []entity.Encoding{
		{
			Transform: 2,
			Version:   1,
			Applied:   true,
			Material:  []entity.MaterialRef{m, m},
		},
		{
			Transform: 2,
			Version:   1,
			Material:  []entity.MaterialRef{m},
		},
		{
			Transform: 1,
			Version:   1,
			Applied:   true,
		},
		{
			Transform: 1,
			Version:   1,
		},
	}

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)
			name := f.prunable(encs)

			f.wantCensus("deleted, not pruned", censusCounts{plainEntry: 1, entryOf(2, 1, m): 1})
			f.prune(name)
			f.wantCensus("pruned", censusCounts{})

			if n := f.totals(); n != 0 {
				t.Errorf("%d totals left once their only block is pruned, want none", n)
			}
		})
	}
}

// Entries that differ in one field alone, or that split one byte string
// differently between a kind and an ID, are counted apart: two keys taken
// for one would hide the last block of either.
func TestCensusCountsEachEntryApart(t *testing.T) {
	m := entity.MaterialRef{
		Kind:        "ab",
		ID:          "c",
		Fingerprint: [32]byte{1},
	}
	kind, id, print := m, m, m
	kind.Kind = "a"
	id.ID = "c\x00"
	print.Fingerprint[31] = 1

	moved := m
	moved.Kind, moved.ID = "a", "bc"

	entries := []entity.EncodingCount{
		entryOf(2, 1, m),
		entryOf(3, 1, m),
		entryOf(2, 2, m),
		entryOf(2, 1, kind),
		entryOf(2, 1, id),
		entryOf(2, 1, print),
		entryOf(2, 1, moved),
	}

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)
			want := censusCounts{}

			for i, e := range entries {
				for range i + 1 {
					f.encoded([]entity.Encoding{
						{
							Transform: e.Transform,
							Version:   e.Version,
							Material:  []entity.MaterialRef{e.Material},
						},
					})
				}

				want[e] = int64(i + 1)
			}

			f.wantCensus("one entry a field apart", want)

			if n := f.totals(); n != len(entries) {
				t.Errorf("%d totals stored, want %d", n, len(entries))
			}
		})
	}
}

// Two censuses read at once fold each delta once: their first folds start
// from one snapshot, and the one that commits second must find the deltas
// gone.
func TestCensusFoldedByTwoReadersCountsOnce(t *testing.T) {
	const blocks = 3 * floorKeys

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			var track *trackingKV

			f := b.open(t, func(db kv.KV) kv.KV {
				track = &trackingKV{KV: db}

				return track
			})
			f.s.SetKeyBudget(floorKeys)

			for range blocks {
				f.encoded(sealedBy("k"))
			}

			track.pairUp()

			var (
				got  [2]censusCounts
				errs [2]error
				wg   sync.WaitGroup
			)

			for i := range got {
				wg.Go(func() {
					got[i], errs[i] = f.census()
				})
			}

			wg.Wait()

			want := censusCounts{plainEntry: blocks, keyEntry("k"): blocks}

			for i := range got {
				if errs[i] != nil || !maps.Equal(got[i], want) {
					t.Errorf("census %d of two = %v, %v, want %v", i+1, got[i], errs[i], want)
				}
			}

			f.wantCensus("after both", want)

			if n := f.deltas(); n != 0 {
				t.Errorf("%d deltas left after the last census, want none", n)
			}
		})
	}
}

// A block committed after a census's fold and before it sums is counted. The
// fold had just taken the key's total to zero, so a sum of the totals alone
// would call a key in use unused, and erasing it loses the block.
func TestCensusSeesABlockCommittedAfterItsFold(t *testing.T) {
	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			var hook *hookKV

			f := b.open(t, hooked(&hook))
			name := f.prunable(sealedBy("k"))
			f.wantCensus("one block", censusCounts{plainEntry: 1, keyEntry("k"): 1})
			f.prune(name)

			committed := false

			hook.beforeLastView(func() {
				if n := f.deltas() + f.totals(); n != 0 {
					t.Errorf("%d census rows after the fold of a pruned block, want none", n)
				}

				f.encoded(sealedBy("k"))

				committed = true
			})
			f.wantCensus("a commit after the fold", censusCounts{plainEntry: 1, keyEntry("k"): 1})

			if !committed {
				t.Error("no block was committed before the census summed")
			}
		})
	}
}

// At K's floor every fold transaction writes at most K keys, whether many
// narrow deltas fill it or one of the widest a block may write. Each round's
// deltas are alike, so the order their random keys fold in changes nothing.
func TestCensusFoldsWithinK(t *testing.T) {
	const blocks = 20

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			var writes *kv.Counting

			f := b.open(t, countingWrap(&writes))

			for _, c := range []struct {
				name string
				encs []entity.Encoding
			}{
				{
					name: "narrow deltas",
					encs: sealedBy("k"),
				},
				{
					name: "the widest deltas",
					encs: wide(4, maxCensusEntries-4),
				},
			} {
				for range blocks {
					f.encoded(c.encs)
				}

				f.s.SetKeyBudget(floorKeys)
				writes.TakeUpdates()

				got, err := f.census()
				if err != nil {
					t.Fatal(err)
				}

				if w := writes.TakeUpdates().MostWrites; w != floorKeys {
					t.Errorf("%s: the largest fold wrote %d keys, want K %d", c.name, w, floorKeys)
				}

				if want := f.walk(); !maps.Equal(got, want) {
					t.Errorf("%s: Census = %v, want %v", c.name, got, want)
				}

				if n := f.deltas(); n != 0 {
					t.Errorf("%s: %d deltas left, want none", c.name, n)
				}
			}
		})
	}
}

// Check compares the census with the block records both ways and names the
// entry that differs, one the census cannot see itself included: a block
// never counted whose prune was, beside a live one, sums to zero.
func TestCheckNamesACensusMismatch(t *testing.T) {
	m := entity.MaterialRef{
		Kind: "data-key",
		ID:   "k",
	}
	entry := censusEntry{
		transform: 2,
		version:   1,
		material:  m,
	}
	encs := []entity.Encoding{
		{
			Transform: 2,
			Version:   1,
			Material:  []entity.MaterialRef{m},
		},
	}
	delta := func(f *cfix, pruned bool) {
		d := censusDelta{
			pruned:  pruned,
			entries: []censusEntry{entry},
		}
		rows(f.t, f.s, censusDeltaKey(f.ns, nextUnique()), encodeCensusDelta(d))
	}

	for _, c := range []struct {
		name  string
		plant func(f *cfix)
		want  string
	}{
		{
			name: "a block never counted",
			plant: func(f *cfix) {
				blk := entity.Block{
					Name:      f.name(),
					State:     entity.BlockRetired,
					Encodings: encs,
				}
				rows(f.t, f.s, blockKey(f.ns, blk.Name), encodeBlock(blk))
			},
			want: "0 blocks under " + entry.String() + ", 1 records name it",
		},
		{
			name: "a delta of no block",
			plant: func(f *cfix) {
				delta(f, false)
			},
			want: "1 blocks under " + entry.String() + ", no record names it",
		},
		{
			name: "a total of no block",
			plant: func(f *cfix) {
				rows(f.t, f.s, censusTotalKey(f.ns, entry), encodeCensusTotal(5))
			},
			want: "5 blocks under " + entry.String() + ", no record names it",
		},
		{
			name: "a total one too many",
			plant: func(f *cfix) {
				f.encoded(encs)
				rows(f.t, f.s, censusTotalKey(f.ns, entry), encodeCensusTotal(1))
			},
			want: "2 blocks under " + entry.String() + ", 1 records name it",
		},
		{
			name: "the prune of a block never counted, beside a live one",
			plant: func(f *cfix) {
				f.encoded(encs)
				delta(f, true)
				f.wantCensus("the two", censusCounts{})
			},
			want: "0 blocks under " + entry.String() + ", 1 records name it",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newContentFix(t, nil)
			f.checkCounts()
			c.plant(f)

			if err := f.s.Check(t.Context()); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Check = %v, want it to say %q", err, c.want)
			}
		})
	}
}

// A sum below zero is an error that names the entry, never an absent row,
// which would read as a key no block uses. The fold stores it as it is, so
// the creation it lacks, still a delta when the fold ran, brings it back.
func TestCensusBelowZeroIsAnError(t *testing.T) {
	entry := censusEntry{
		transform: 2,
		version:   1,
	}
	total := func(f *cfix) int64 {
		f.t.Helper()

		var n int64

		if err := f.s.kv.View(context.Background(), func(r kv.Reader) error {
			v, err := r.Get(censusTotalKey(f.ns, entry))
			if err != nil {
				return err
			}

			n, err = decodeCensusTotal(v)

			return err
		}); err != nil {
			f.t.Fatalf("total of %v: %v", entry, err)
		}

		return n
	}
	plant := func(f *cfix, pruned bool) {
		d := censusDelta{
			pruned:  pruned,
			entries: []censusEntry{entry},
		}
		rows(f.t, f.s, censusDeltaKey(f.ns, nextUnique()), encodeCensusDelta(d))
	}

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			var hook *hookKV

			f := b.open(t, hooked(&hook))
			plant(f, true)

			for range 2 { // folded, then read from the stored total
				got, err := f.census()
				if !errors.Is(err, ErrInconsistent) ||
					!strings.Contains(err.Error(), entry.String()) {
					t.Errorf(
						"one prune, no creation: Census = %v, %v, want ErrInconsistent naming %v",
						got,
						err,
						entry,
					)
				}

				if n := total(f); n != -1 {
					t.Errorf("stored total = %d, want -1", n)
				}
			}

			hook.beforeLastView(func() {
				plant(f, false)
			})
			f.wantCensus("the creation still a delta", censusCounts{})

			hook.view = nil

			f.wantCensus("both folded", censusCounts{})

			if n := f.totals(); n != 0 {
				t.Errorf("%d totals left at zero, want none", n)
			}
		})
	}
}

// A namespace's census is its own: a key of the same name in another
// namespace is another key, and folding one leaves the other's deltas.
func TestCensusKeepsNamespacesApart(t *testing.T) {
	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			f := b.open(t, nil)
			f.encoded(sealedBy("k"))

			// The next namespace in key order.
			other := *f
			other.ns[len(other.ns)-1]++

			blk := entity.Block{
				Name:      f.name(),
				State:     entity.BlockRetired,
				Encodings: sealedBy("k"),
			}
			if err := f.s.kv.Update(t.Context(), func(tx kv.Txn) error {
				if err := newBlockRecord(tx, other.ns, blk); err != nil {
					return err
				}

				blk.Name[0]++

				return newBlockRecord(tx, other.ns, blk)
			}); err != nil {
				t.Fatal(err)
			}

			f.wantCensus("the first namespace", censusCounts{plainEntry: 1, keyEntry("k"): 1})

			if n := other.deltas(); n != 2 {
				t.Errorf("%d deltas of the other namespace after a census of the first, want 2", n)
			}

			other.wantCensus("the other", censusCounts{plainEntry: 2, keyEntry("k"): 2})
			f.wantCensus("the first again", censusCounts{plainEntry: 1, keyEntry("k"): 1})
		})
	}
}

// Every read, write or decode that fails comes out of Census: a count taken
// from part of the rows would report keys in use as unused. A caller that
// stops early gets no more rows.
func TestCensusReportsEveryFailure(t *testing.T) {
	injected := errors.New("injected")

	for _, c := range []struct {
		name string
		rule sim.Rule
	}{
		{"counting the deltas", sim.Rule{Op: kvtest.OpScan, From: 1}},
		{"scanning them to fold", sim.Rule{Op: kvtest.OpScan, From: 2}},
		{"deleting a folded delta", sim.Rule{Op: kvtest.OpDelete}},
		{"reading a total to fold", sim.Rule{Op: kvtest.OpGet}},
		{"writing a total", sim.Rule{Op: kvtest.OpSet}},
		{"scanning the totals", sim.Rule{Op: kvtest.OpScan, From: 3}},
		{"scanning the deltas left", sim.Rule{Op: kvtest.OpScan, From: 4}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var faults *kvtest.FaultKV

			f := newContentFix(t, func(db kv.KV) kv.KV {
				faults = kvtest.NewFaultKV(db)

				return faults
			})
			f.encoded(sealedBy("k"))

			c.rule.Key, c.rule.Count = "*", 1
			c.rule.Action.Err = injected

			sched, err := sim.NewSchedule(1, nil, c.rule)
			if err != nil {
				t.Fatal(err)
			}

			faults.SetFault(sched)

			got, err := f.census()
			if !errors.Is(err, injected) {
				t.Errorf("Census = %v, %v, want the injected failure", got, err)
			}

			faults.SetFault(nil)
			f.wantCensus("once the store answers", censusCounts{plainEntry: 1, keyEntry("k"): 1})
		})
	}

	for _, c := range []struct {
		name string
		key  func(f *cfix) []byte
	}{
		{
			name: "a damaged delta",
			key: func(f *cfix) []byte {
				return censusDeltaKey(f.ns, nextUnique())
			},
		},
		{
			name: "a damaged total",
			key: func(f *cfix) []byte {
				return censusTotalKey(f.ns, censusEntry{})
			},
		},
		{
			name: "a malformed total",
			key: func(f *cfix) []byte {
				return append(censusTotalsPrefix(f.ns), 1)
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newContentFix(t, nil)
			rows(t, f.s, c.key(f), []byte{0xff})

			if got, err := f.census(); err == nil {
				t.Errorf("Census over %s = %v, want an error", c.name, got)
			}

			if err := f.s.Check(t.Context()); err == nil {
				t.Errorf("Check over %s = nil, want an error", c.name)
			}
		})
	}

	t.Run("a caller that stops", func(t *testing.T) {
		f := newContentFix(t, nil)
		f.encoded(sealedBy("k"))

		n := 0

		for range f.s.Blocks(f.ns).Census(t.Context()) {
			n++

			break
		}

		if n != 1 {
			t.Errorf("a caller that stopped at the first row got %d", n)
		}
	})
}

// Between the store's two free-space floors a prune, which frees space,
// commits its census delta, or a full store could never remove a block. The
// fold is refused there, and the census still answers from the deltas.
func TestCensusOnAFullStore(t *testing.T) {
	var free, seen atomic.Int64

	free.Store(1 << 50)

	var db *badgerkv.Store

	opts := badgerkv.Options{
		Dir: t.TempDir(),
		FreeSpace: func(string) (int64, error) {
			n := free.Load()
			seen.Store(n)

			return n, nil
		},
	}
	f := newContentFixWith(t, opts, func(s kv.KV) kv.KV {
		db = s.(*badgerkv.Store)

		return s
	})
	ctx := t.Context()
	name := f.prunable(sealedBy("k"))
	f.encoded(sealedBy("k"))

	floor, freeing := db.Floors()
	room := (floor + freeing) / 2
	free.Store(room)

	// The store reads its free space only on a commit, at most once a
	// period; a removal passes every floor, so one is committed until it has.
	probe := func(tx kv.Txn) error {
		return tx.Delete([]byte("probe"))
	}
	deadline := time.Now().Add(10 * time.Second)

	for ; seen.Load() != room; time.Sleep(10 * time.Millisecond) {
		if err := db.Update(ctx, probe); err != nil {
			t.Fatalf("a removal below the floor: %v", err)
		}

		if time.Now().After(deadline) {
			t.Fatalf("the store never read %d bytes free", room)
		}
	}

	if err := f.s.Blocks(f.ns).Prune(ctx, []entity.BlockName{name}); err != nil {
		t.Fatalf(
			"Prune with %d bytes free, between the floors %d and %d: %v",
			room,
			freeing,
			floor,
			err,
		)
	}

	f.wantCensus("a full store", censusCounts{plainEntry: 1, keyEntry("k"): 1})

	if d, n := f.deltas(), f.totals(); d != 3 || n != 0 {
		t.Errorf(
			"a full store holds %d deltas and %d totals after a census, want 3 and 0, no fold",
			d,
			n,
		)
	}

	f.checkCounts()
}

// A census folds as many deltas as it found and no more, so blocks committed
// as fast as it folds never keep it from answering, and it counts them all.
func TestCensusEndsUnderSteadyCommits(t *testing.T) {
	const (
		blocks = 3 * floorKeys
		most   = 50 // commits the hook makes at most, past which a fold that never ends would end
	)

	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			var hook *hookKV

			f := b.open(t, hooked(&hook))
			f.s.SetKeyBudget(floorKeys)

			for range blocks {
				f.encoded(sealedBy("k"))
			}

			steady := 0
			hook.update = func() {
				if steady < most {
					f.encoded(sealedBy("k"))

					steady++
				}
			}

			got, err := f.census()
			if err != nil {
				t.Fatal(err)
			}

			hook.update = nil

			if steady < 2 {
				t.Fatalf("%d blocks committed during the census, want one a fold", steady)
			}

			if n := f.deltas(); n != steady {
				t.Errorf(
					"%d deltas left after %d commits in the census, want as many, %d folded",
					n,
					steady,
					blocks,
				)
			}

			want := censusCounts{
				plainEntry:    int64(blocks + steady),
				keyEntry("k"): int64(blocks + steady),
			}
			if !maps.Equal(got, want) {
				t.Errorf("Census = %v, want %v", got, want)
			}
		})
	}
}
