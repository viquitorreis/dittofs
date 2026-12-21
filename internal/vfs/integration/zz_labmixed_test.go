//go:build engine_bench

package integration

// Lab patch, not for merge (issue 8383, round 2): a small fsync (one 4 KiB
// write, then Commit) on a stream it shares with writers that write a lot and
// never fsync, through the same Write and Commit B5 uses, against the same
// fsync with the background idle, and the raw device doing the same.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/labsync"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/vfs"
	"golang.org/x/sys/unix"
)

const (
	labWPS       = 4         // background writer files per stream
	labPreMiB    = 16        // each writer file's committed content, MiB
	labProbeSize = 4 << 10   // the small fsync's write
	labChunk     = 256 << 10 // a background write
	labSettle    = 2 * time.Second
)

func BenchmarkLabMixed(b *testing.B) {
	for _, st := range []int{16, 1} {
		b.Run(fmt.Sprintf("burst/streams=%d", st), func(b *testing.B) { labMixed(b, st, false) })
	}
	for _, st := range []int{16, 1} {
		b.Run(fmt.Sprintf("rate/streams=%d", st), func(b *testing.B) { labMixed(b, st, true) })
	}
}

type labMix struct {
	c       *bench
	streams int
	nw      int // writer files; the probe file is index nw
	g       int // background goroutines
	poff    int64
	steps   map[string]stepSamples
	probes  map[string][]float64
	commits map[string][]float64
}

func labMixed(b *testing.B, streams int, rate bool) {
	labFindDev(os.Getenv(benchDirEnv))
	labRawMixedOnce.Do(func() { labRawMixed(os.Getenv(benchDirEnv)) })
	nw := streams * labWPS
	g := max(streams, labWPS)
	set := journal.Settings{Streams: streams, SpareTarget: g + streams + 4}
	c := composeBenchOn(b, nw+1, benchExistenceAge, 1<<30, set, nil)
	ctx := b.Context()
	m := &labMix{c: c, streams: streams, nw: nw, g: g, steps: map[string]stepSamples{}, probes: map[string][]float64{}, commits: map[string][]float64{}}

	labsync.Take()
	labsync.On.Store(true)
	// Placement: one file after another, so the room choice spreads them
	// over the streams; the probe file is placed last.
	small := make([]byte, labProbeSize)
	for i := 0; i <= nw; i++ {
		if _, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[i]), 0, small, vfs.Unstable); err != nil {
			b.Fatalf("place file %d: %v", i, err)
		}
	}
	// Committed content to overwrite.
	chunk := make([]byte, mib)
	if err := together(ctx, nw+1, func(ctx context.Context, i int) error {
		n := labPreMiB
		if i == nw {
			n = 1
		}
		for k := range n {
			if _, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[i]), int64(k)*mib, chunk, vfs.Unstable); err != nil {
				return err
			}
		}
		return c.e.CommitExistence(ctx, c.share.ID, c.ids[i])
	}); err != nil {
		b.Fatalf("prefill: %v", err)
	}
	time.Sleep(labSettle)
	evs := labsync.Take()
	place := map[int64]int{}
	for _, e := range evs {
		if e.K == "place" {
			place[e.A[1]]++
		}
	}
	fmt.Printf("LABMIX %s placement (stream: files) %v; last placed (probe) stream %d\n", b.Name(), place, labLastPlace(evs))

	b.ResetTimer()
	labsync.On.Store(true)
	start := labsync.Now()
	fmt.Printf("LABTIME start %s %d\n", b.Name(), start)
	if rate {
		for _, r := range []int{0, 16, 64, 192} {
			m.ratePoint(b, r)
		}
	} else {
		for _, x := range []int{0, 4, 16, 64} {
			rounds := 6
			if x == 64 {
				rounds = 4
			}
			m.burstPoint(b, x, rounds)
		}
	}
	b.StopTimer()
	m.report(b)
	labSyncEnd(b)
}

func labLastPlace(evs []labsync.Ev) int64 {
	last := int64(-1)
	for _, e := range evs {
		if e.K == "place" {
			last = e.A[1]
		}
	}
	return last
}

// probe writes 4 KiB to the probe file and commits it, recording both times
// under cat.
func (m *labMix) probe(b *testing.B, cat string, x int64) {
	c := m.c
	ctx := b.Context()
	data := make([]byte, labProbeSize)
	m.poff = (m.poff + labProbeSize) % mib
	t0 := labsync.Now()
	if _, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[m.nw]), m.poff, data, vfs.Unstable); err != nil {
		b.Fatalf("probe write: %v", err)
	}
	t1 := labsync.Now()
	c.steps.openWindow()
	if _, err := c.fs.Commit(ctx, c.admin, vfs.Anonymous(c.files[m.nw]), 0, 0); err != nil {
		b.Fatalf("probe commit: %v", err)
	}
	t2 := labsync.Now()
	st := c.steps.closeWindow()
	if m.steps[cat] == nil {
		m.steps[cat] = stepSamples{}
	}
	m.steps[cat].add(st)
	m.probes[cat] = append(m.probes[cat], ms(t2-t0))
	m.commits[cat] = append(m.commits[cat], ms(t2-t1))
	labsync.Add("probe", cat, t0, t1, t2, x)
}

// background writes per MiB to each writer file, g goroutines at once.
func (m *labMix) background(b *testing.B, perFile int) {
	c := m.c
	data := make([]byte, labChunk)
	if err := together(b.Context(), m.g, func(ctx context.Context, w int) error {
		for f := w; f < m.nw; f += m.g {
			for off := 0; off < perFile; off += labChunk {
				if _, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[f]), int64(off), data, vfs.Unstable); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		b.Fatalf("background: %v", err)
	}
}

// burstPoint: per round, a probe with the background idle, then x MiB per
// stream of background writes, then a probe at once.
func (m *labMix) burstPoint(b *testing.B, x, rounds int) {
	perFile := x * mib / labWPS
	for r := range rounds {
		time.Sleep(labSettle)
		m.probe(b, fmt.Sprintf("burst x=%03dMiB quiet", x), int64(x))
		stop := labBoxStart(time.Millisecond)
		tb := labsync.Now()
		m.background(b, perFile)
		te := labsync.Now()
		labsync.Add("bg", "", tb, te, int64(x))
		m.probe(b, fmt.Sprintf("burst x=%03dMiB loaded", x), int64(x))
		// A second one right after: what the first left.
		m.probe(b, fmt.Sprintf("burst x=%03dMiB after", x), int64(x))
		stop()
		fmt.Printf("LABMIX %s x=%d round=%d bg-write=%.1fms\n", b.Name(), x, r, ms(te-tb))
	}
}

// ratePoint: background writers at r MB/s in total for 6 s, a probe every
// 100 ms.
func (m *labMix) ratePoint(b *testing.B, r int) {
	const runFor = 6 * time.Second
	const every = 100 * time.Millisecond
	time.Sleep(labSettle)
	c := m.c
	ctx, cancel := context.WithCancel(b.Context())
	var wg sync.WaitGroup
	stopBox := labBoxStart(10 * time.Millisecond)
	if r > 0 {
		per := float64(r) * 1e6 / float64(m.g) // bytes/s per goroutine
		gap := time.Duration(float64(labChunk) / per * float64(time.Second))
		for w := range m.g {
			wg.Go(func() {
				data := make([]byte, labChunk)
				off := map[int]int{}
				next := time.Now().Add(time.Duration(w) * gap / time.Duration(m.g))
				f := w
				for ctx.Err() == nil {
					time.Sleep(time.Until(next))
					next = next.Add(gap)
					if f >= m.nw {
						f = w
					}
					if _, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[f]), int64(off[f]), data, vfs.Unstable); err != nil && ctx.Err() == nil {
						fmt.Printf("LABMIX bg write err %v\n", err)
						return
					}
					off[f] = (off[f] + labChunk) % (labPreMiB * mib)
					f += m.g
				}
			})
		}
	}
	t0 := time.Now()
	labsync.Add("rate", "", labsync.Now(), int64(r))
	for time.Since(t0) < runFor {
		next := time.Now().Add(every)
		cat := fmt.Sprintf("rate r=%03dMBps", r)
		if time.Since(t0) < 1500*time.Millisecond {
			cat += " warm"
		}
		m.probe(b, cat, int64(r))
		time.Sleep(time.Until(next))
	}
	cancel()
	wg.Wait()
	stopBox()
	labsync.Add("rate", "", labsync.Now(), -1)
}

func (m *labMix) report(b *testing.B) {
	cats := make([]string, 0, len(m.probes))
	for k := range m.probes {
		cats = append(cats, k)
	}
	slices.Sort(cats)
	for _, k := range cats {
		labDist(fmt.Sprintf("mix %s write+commit ms", k), m.probes[k])
		labDist(fmt.Sprintf("mix %s commit ms", k), m.commits[k])
		names := make([]string, 0)
		for n := range m.steps[k] {
			names = append(names, n)
		}
		slices.Sort(names)
		for _, n := range names {
			var xs []float64
			for _, d := range m.steps[k][n] {
				xs = append(xs, float64(d)/1e6)
			}
			labDist(fmt.Sprintf("mixstep %s %s ms", k, n), xs)
		}
	}
}

var labRawMixedOnce sync.Once

// labRawMixed: the raw device doing what the probe does, on the bench dir.
func labRawMixed(dir string) {
	root := filepath.Join(dir, "labrawmix")
	if err := os.MkdirAll(root, 0o755); err != nil {
		fmt.Printf("LABRAWMIX err %v\n", err)
		return
	}
	defer os.RemoveAll(root)
	const size = 256 * mib
	buf := make([]byte, mib)
	for i := range buf {
		buf[i] = byte(i * 13)
	}
	open := func(name string, n int) *os.File {
		f, err := os.OpenFile(filepath.Join(root, name), os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			panic(err)
		}
		for off := 0; off < n; off += mib {
			if _, err := f.WriteAt(buf, int64(off)); err != nil {
				panic(err)
			}
		}
		if err := unix.Fsync(int(f.Fd())); err != nil {
			panic(err)
		}
		return f
	}
	a, other, same := open("a", mib), open("other", size), open("same", size)
	defer a.Close()
	defer other.Close()
	defer same.Close()
	small := make([]byte, labProbeSize)
	fds := func(f *os.File) float64 {
		t := time.Now()
		if err := unix.Fdatasync(int(f.Fd())); err != nil {
			panic(err)
		}
		return ms(int64(time.Since(t)))
	}
	dirty := func(f *os.File, n int) {
		for off := 0; off < n; off += mib {
			if _, err := f.WriteAt(buf, int64(off)); err != nil {
				panic(err)
			}
		}
	}
	for _, x := range []int{0, 4, 16, 64, 256} {
		var alone, oth, othB, sm []float64
		for range 8 {
			_, _ = a.WriteAt(small, 0)
			alone = append(alone, fds(a))
			dirty(other, x*mib)
			_, _ = a.WriteAt(small, 0)
			oth = append(oth, fds(a))
			othB = append(othB, fds(other))
			dirty(same, x*mib)
			_, _ = same.WriteAt(small, int64(size-labProbeSize))
			sm = append(sm, fds(same))
		}
		labDist(fmt.Sprintf("rawmix x=%03dMiB 4KiB alone ms", x), alone)
		labDist(fmt.Sprintf("rawmix x=%03dMiB 4KiB, other file dirty ms", x), oth)
		labDist(fmt.Sprintf("rawmix x=%03dMiB then other file's own sync ms", x), othB)
		labDist(fmt.Sprintf("rawmix x=%03dMiB 4KiB + x in the same file ms", x), sm)
	}
}
