package metadata

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
	"github.com/cubbit/dittofs/pkg/sim"
)

// The keys of a file's refs, spelled from the key layout (RFC 16 §4.2) rather
// than with the reader's own helpers, so a reader that scans or parses
// another key than the store's is caught.
func storedRefsPrefix(share entity.ShareID, file entity.FileID, subs ...byte) []byte {
	return append(keys.ID(keys.ID([]byte{keys.KindF}, share[:]), file[:]), subs...)
}

// storedRefKey is c's key: a live ref's, or with Died set a history ref's.
func storedRefKey(share entity.ShareID, file entity.FileID, c entity.ChunkRef) []byte {
	if c.Died == 0 {
		return keys.Uint64(storedRefsPrefix(share, file, keys.FRef), uint64(c.Offset))
	}

	k := storedRefsPrefix(share, file, keys.FHis, keys.FRef)

	return keys.Uint64(keys.Uint64(k, uint64(c.Offset)), uint64(c.Died))
}

// plant writes refs of a file as the store keeps them. No call writes a
// history ref yet, so the tests that need one plant it.
func (f *cfix) plant(file entity.FileID, refs ...entity.ChunkRef) {
	f.t.Helper()

	var kvs [][]byte
	for _, c := range refs {
		kvs = append(kvs, storedRefKey(f.share, file, c), encodeRef(c))
	}

	rows(f.t, f.s, kvs...)
}

// storedRef is a ref of file at off as the store reads it back, over a run
// long enough to pass the offsets after it. Every field the value holds is
// set, each apart from the others.
func storedRef(file entity.FileID, off int64, died entity.SnapshotCut) entity.ChunkRef {
	c := ref(off, 4096, chunk(byte(off)), 5, 7)
	c.File, c.Skip, c.NSGen, c.Born, c.Died = file, 512, 3, 2, died

	return c
}

// maxInspected is above the refs any test here stores, so a listing that
// passes it does not end.
const maxInspected = 5000

// inspected lists the refs of a file, up to the first error.
func (f *cfix) inspected(file entity.FileID, from int64) ([]entity.ChunkRef, error) {
	f.t.Helper()

	var out []entity.ChunkRef

	for c, err := range f.s.Inspect().Refs(context.Background(), f.share, file, from) {
		if err != nil {
			return out, err
		}

		if len(out) == maxInspected {
			f.t.Fatalf("Refs(from %d) yields over %d refs: it does not end", from, maxInspected)
		}

		out = append(out, c)
	}

	return out, nil
}

// wantRefs fails unless the refs of file from from are want, whole.
func (f *cfix) wantRefs(file entity.FileID, from int64, want []entity.ChunkRef) {
	f.t.Helper()

	got, err := f.inspected(file, from)
	if err != nil {
		f.t.Fatalf("Refs(from %d): %v", from, err)
	}

	if !slices.Equal(got, want) {
		f.t.Errorf(
			"Refs(from %d) = %d refs %+v\nwant %d refs %+v",
			from,
			len(got),
			got,
			len(want),
			want,
		)
	}
}

func onEveryBackend(t *testing.T, run func(*testing.T, contentFixOpener)) {
	for _, b := range locationBackends {
		t.Run(b.name, func(t *testing.T) {
			run(t, b.open)
		})
	}
}

// Live and history refs come in one list, each saying which it is: history
// refs carry the cut they died at, by rising cut before the live ref of
// their offset. The history of a hole and of an overwrite is no ref.
func TestInspectRefsHistory(t *testing.T) {
	onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
		f := open(t, nil)
		file := f.file(mib)
		want := []entity.ChunkRef{
			storedRef(file, 0, 0),
			storedRef(file, 100, 4),
			storedRef(file, 100, 9),
			storedRef(file, 100, 0),
			storedRef(file, 200, 6),
			storedRef(file, 300, 0),
			storedRef(file, 400, 8),
		}
		f.plant(file, want...)

		value := encodeRef(storedRef(file, 0, 0))
		for _, sub := range []byte{keys.FH, keys.FOv} {
			k := storedRefsPrefix(f.share, file, keys.FHis, sub)
			rows(t, f.s, keys.Uint64(keys.Uint64(k, 100), 4), value)
		}

		f.wantRefs(file, 0, want)
	})
}

// A read from an offset yields the refs that start there or later: those that
// start one byte before are out, though they run past it. It costs what it
// yields: the refs before are passed over with a seek, not read (RFC 6 §8.3).
func TestInspectRefsCost(t *testing.T) {
	onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
		var c *kv.Counting

		f := open(t, countingWrap(&c))
		file := f.file(mib)

		const from = 300

		var before []entity.ChunkRef
		for off := range int64(from) {
			before = append(before, storedRef(file, off, 4), storedRef(file, off, 0))
		}

		after := []entity.ChunkRef{
			storedRef(file, from, 4),
			storedRef(file, from, 0),
			storedRef(file, from+1, 0),
			storedRef(file, from+2, 4),
			storedRef(file, from+2, 0),
		}
		f.plant(file, before...)
		f.plant(file, after...)
		c.Take()

		f.wantRefs(file, from, after)

		if got := c.Take().Scanned; got != len(after) {
			t.Errorf(
				"Refs(from %d) scanned %d records, want the %d it yields",
				from,
				got,
				len(after),
			)
		}
	})
}

// A listing longer than a page yields each ref once, in order, whichever ref
// a page ends on: with three refs at each offset the pages end on the first,
// the second and the last of them. It costs what it yields, and at each full
// page's end the one row per scan read ahead, which the next page reads again
// (RFC 6 §8.3).
func TestInspectRefsPages(t *testing.T) {
	onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
		var c *kv.Counting

		f := open(t, countingWrap(&c))
		file := f.file(mib)

		var want []entity.ChunkRef
		for off := int64(0); len(want) <= 3*pageSize; off++ {
			want = append(
				want,
				storedRef(file, off, 4),
				storedRef(file, off, 5),
				storedRef(file, off, 0),
			)
		}

		f.plant(file, want...)
		c.Take()

		f.wantRefs(file, 0, want)

		// Both scans have refs left after each full page.
		pages := len(want) / pageSize
		if got, cost := c.Take().Scanned, len(want)+2*pages; got != cost {
			t.Errorf(
				"Refs scanned %d records for %d refs over %d full pages, want %d",
				got,
				len(want),
				pages,
				cost,
			)
		}
	})
}

// A live ref that moves to history at its own offset between two pages, as
// an offload commit under a snapshot cut moves it, is yielded once, on
// either side of the page's edge.
func TestInspectRefsMovedBetweenPages(t *testing.T) {
	const edge = pageSize - 1 // the place of a page's last ref

	for _, tc := range []struct {
		name string
		refs func(entity.FileID) []entity.ChunkRef // the first edge+1 fill a page
		want func([]entity.ChunkRef) []entity.ChunkRef
	}{
		{
			name: "the live ref was the last one yielded",
			refs: func(file entity.FileID) []entity.ChunkRef {
				var out []entity.ChunkRef
				for off := range int64(edge + 3) {
					out = append(out, storedRef(file, off, 0))
				}

				return out
			},
			want: func(before []entity.ChunkRef) []entity.ChunkRef {
				return before
			},
		},
		{
			name: "a history ref at its offset was the last one yielded",
			refs: func(file entity.FileID) []entity.ChunkRef {
				var out []entity.ChunkRef
				for off := range int64(edge) {
					out = append(out, storedRef(file, off, 0))
				}

				return append(
					out,
					storedRef(file, edge, 4),
					storedRef(file, edge, 0),
					storedRef(file, edge+1, 0),
				)
			},
			want: func(before []entity.ChunkRef) []entity.ChunkRef {
				after := slices.Clone(before)
				after[edge+1].Died = 9

				return after
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
				ctx := context.Background()
				f := open(t, nil)
				file := f.file(mib)
				before := tc.refs(file)
				f.plant(file, before...)

				var got []entity.ChunkRef

				for c, err := range f.s.Inspect().Refs(ctx, f.share, file, 0) {
					if err != nil {
						t.Fatal(err)
					}

					if got = append(got, c); len(got) != pageSize {
						continue
					}

					live := storedRef(file, edge, 0)

					if err := f.s.kv.Update(ctx, func(tx kv.Txn) error {
						return tx.Delete(storedRefKey(f.share, file, live))
					}); err != nil {
						t.Fatal(err)
					}

					f.plant(file, storedRef(file, edge, 9))
				}

				if want := tc.want(before); !slices.Equal(got, want) {
					t.Errorf("listed %d refs, the last %+v\nwant %d, the last %+v",
						len(got), got[min(edge, len(got)):], len(want), want[edge:])
				}
			})
		})
	}
}

// Damage is an error that ends the listing, never a ref left out or a
// history ref taken for a live one.
func TestInspectRefsDamaged(t *testing.T) {
	const pastEnd = math.MaxInt64 // the first offset no ref can end after

	cases := []struct {
		name string
		row  func(live, history, value []byte) (k, v []byte)
	}{
		{"live value cut short", func(live, _, value []byte) ([]byte, []byte) {
			return live, value[:len(value)-1]
		}},
		{"history value cut short", func(_, history, value []byte) ([]byte, []byte) {
			return history, value[:len(value)-1]
		}},
		{"live key short", func(live, _, value []byte) ([]byte, []byte) {
			return live[:len(live)-1], value
		}},
		{"live key long", func(live, _, value []byte) ([]byte, []byte) {
			return append(live, 0), value
		}},
		{"live offset past every file's end", func(live, _, value []byte) ([]byte, []byte) {
			return keys.Uint64(live[:len(live)-8], pastEnd), value
		}},
		{"history key short", func(_, history, value []byte) ([]byte, []byte) {
			return history[:len(history)-1], value
		}},
		{"history key long", func(_, history, value []byte) ([]byte, []byte) {
			return append(history, 0), value
		}},
		{"history key with no cut", func(_, history, value []byte) ([]byte, []byte) {
			return keys.Uint64(history[:len(history)-8], 0), value
		}},
		{"history offset past every file's end", func(_, history, value []byte) ([]byte, []byte) {
			return keys.Uint64(keys.Uint64(history[:len(history)-16], pastEnd), 4), value
		}},
	}

	onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
		f := open(t, nil)
		for _, tc := range cases {
			file := f.file(mib)
			f.plant(file, storedRef(file, 0, 0), storedRef(file, 900, 0))
			live, history := storedRef(file, 500, 0), storedRef(file, 500, 4)
			k, v := tc.row(
				storedRefKey(f.share, file, live),
				storedRefKey(f.share, file, history),
				encodeRef(live),
			)
			rows(t, f.s, k, v)

			var failed error
			for c, err := range f.s.Inspect().Refs(context.Background(), f.share, file, 0) {
				if failed != nil {
					t.Fatalf("%s: yielded %+v, %v after the error %v", tc.name, c, err, failed)
				}

				failed = err
			}

			if !merrs.FileRecordUndecodable(failed) {
				t.Errorf("%s: %v, want an error marked as the file's own record", tc.name, failed)
			}
		}
	})
}

// A scan the store fails, of the live refs or of the history, is the
// listing's error: neither kind is left out in silence.
func TestInspectRefsScanFails(t *testing.T) {
	onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
		var faults *kvtest.FaultKV

		f := open(t, func(db kv.KV) kv.KV {
			faults = kvtest.NewFaultKV(db)

			return faults
		})
		file := f.file(mib)
		f.plant(file, storedRef(file, 0, 0), storedRef(file, 0, 4))

		injected := errors.New("injected scan failure")
		for _, tc := range []struct {
			name   string
			prefix []byte
		}{
			{"live", storedRefsPrefix(f.share, file, keys.FRef)},
			{"history", storedRefsPrefix(f.share, file, keys.FHis, keys.FRef)},
		} {
			sched, err := sim.NewSchedule(1, nil, sim.Rule{
				Op:  kvtest.OpScan,
				Key: keys.Describe(tc.prefix),
				Action: sim.FaultAction{
					Err: injected,
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			faults.SetFault(sched)

			if _, err := f.inspected(file, 0); !errors.Is(err, injected) {
				t.Errorf("Refs with the %s scan failing: %v, want %v", tc.name, err, injected)
			}
		}
	})
}

// A file with no record yields what is stored under it, with no error: a
// release drops a file's record before its refs.
func TestInspectRefsNoFileRecord(t *testing.T) {
	onEveryBackend(t, func(t *testing.T, open contentFixOpener) {
		f := open(t, nil)
		file := entity.NewFileID()
		want := []entity.ChunkRef{storedRef(file, 0, 4), storedRef(file, 100, 0)}
		f.plant(file, want...)

		f.wantRefs(file, 0, want)
	})
}
