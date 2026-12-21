//go:build engine_bench

package integration

// Lab patch, not for merge (issue 8383): turns the journal sync path's
// lab-only recorder (internal/labsync) on for each benchmark's timed section,
// prints summary lines at its end and the raw events as gzip+base64, takes a
// raw device probe on the bench dir once, and a 1 s execution trace of the
// first B5 overwrite run.

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/trace"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/labsync"
	"golang.org/x/sys/unix"
)

var (
	labOnce      sync.Once
	labTraceOnce sync.Once
	labTraceMu   sync.Mutex
)

func labCmd(args ...string) {
	out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
	fmt.Printf("LABBOX $ %s (err=%v)\n%s\n", strings.Join(args, " "), err, out)
}

func labEmit(kind, name string, data []byte) {
	fmt.Printf("LABDATA-BEGIN %s %s %d\n", kind, name, len(data))
	enc := base64.StdEncoding.EncodeToString(data)
	for len(enc) > 0 {
		n := min(len(enc), 120)
		fmt.Println(enc[:n])
		enc = enc[n:]
	}
	fmt.Printf("LABDATA-END %s %s\n", kind, name)
}

func ms(d int64) float64 { return float64(d) / 1e6 }

func labDist(label string, xs []float64) {
	if len(xs) == 0 {
		fmt.Printf("LABSUM %-34s n=0\n", label)
		return
	}
	slices.Sort(xs)
	p := func(q float64) float64 { return xs[min(len(xs)-1, int(q*float64(len(xs))))] }
	sum := 0.0
	for _, x := range xs {
		sum += x
	}
	fmt.Printf("LABSUM %-34s n=%d p50=%.3f p90=%.3f p99=%.3f max=%.3f mean=%.3f\n",
		label, len(xs), p(0.5), p(0.9), p(0.99), xs[len(xs)-1], sum/float64(len(xs)))
}

// labRaw times flushes of the bench's own sizes on the bench dir, through
// plain files whose blocks are written first, as the journal's conditioned
// spares are.
func labRaw(dir string) {
	root := filepath.Join(dir, "labraw")
	if err := os.MkdirAll(root, 0o755); err != nil {
		fmt.Printf("LABRAW err %v\n", err)
		return
	}
	defer os.RemoveAll(root)
	const mib = 1 << 20
	buf := make([]byte, mib)
	for i := range buf {
		buf[i] = byte(i * 7)
	}
	open := func(name string, size int) *os.File {
		f, err := os.OpenFile(filepath.Join(root, name), os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			panic(err)
		}
		for off := 0; off < size; off += mib {
			if _, err := f.WriteAt(buf, int64(off)); err != nil {
				panic(err)
			}
		}
		if err := unix.Fsync(int(f.Fd())); err != nil {
			panic(err)
		}
		return f
	}
	write := func(f *os.File, off, n int) {
		for o := 0; o < n; o += mib {
			if _, err := f.WriteAt(buf, int64(off+o)); err != nil {
				panic(err)
			}
		}
	}
	sync1 := func(f *os.File) time.Duration {
		t := time.Now()
		if err := unix.Fdatasync(int(f.Fd())); err != nil {
			panic(err)
		}
		return time.Since(t)
	}
	// 16 files x 4 MiB, flushed at once: one burst of B5 overwrite over the
	// default 16 streams.
	var fs []*os.File
	for i := range 16 {
		fs = append(fs, open(fmt.Sprintf("s%02d", i), 8*mib))
	}
	labRawDelta := func() func() string {
		j0 := labJbd2()
		var s0 [][]int64
		for _, p := range labDevice.parts {
			s0 = append(s0, labStat(p))
		}
		return func() string {
			out := fmt.Sprintf("jbd2+%d", labJbd2()-j0)
			for i, p := range labDevice.parts {
				s1 := labStat(p)
				if len(s1) >= 17 && len(s0[i]) >= 17 {
					out += fmt.Sprintf(" %s:w+%d,sect+%d,fl+%d", p, s1[4]-s0[i][4], s1[6]-s0[i][6], s1[15]-s0[i][15])
				}
			}
			return out
		}
	}
	// Append-shape: each rep writes the next 4 MiB of 16 conditioned 64 MiB
	// files, as a burst does into the streams' segments.
	var as []*os.File
	for i := range 16 {
		as = append(as, open(fmt.Sprintf("a%02d", i), 64*mib))
	}
	for set := range 2 {
		for rep := range 16 {
			for _, f := range as {
				write(f, rep*4*mib, 4*mib)
			}
			d := labRawDelta()
			each := make([]time.Duration, len(as))
			t := time.Now()
			var wg sync.WaitGroup
			for i, f := range as {
				wg.Add(1)
				go func() { defer wg.Done(); each[i] = sync1(f) }()
			}
			wg.Wait()
			wall := time.Since(t)
			ds := d()
			slices.Sort(each)
			var l []string
			for _, e := range each {
				l = append(l, fmt.Sprintf("%.1f", ms(int64(e))))
			}
			fmt.Printf("LABRAW 16x4MiB-append set=%d rep=%d wall=%.2fms each=[%s] %s\n", set, rep, ms(int64(wall)), strings.Join(l, " "), ds)
		}
	}
	for _, f := range as {
		f.Close()
	}
	for rep := range 30 {
		for _, f := range fs {
			write(f, (rep%2)*4*mib, 4*mib)
		}
		d := labRawDelta()
		each := make([]time.Duration, len(fs))
		t := time.Now()
		var wg sync.WaitGroup
		for i, f := range fs {
			wg.Add(1)
			go func() { defer wg.Done(); each[i] = sync1(f) }()
		}
		wg.Wait()
		wall := time.Since(t)
		ds := d()
		slices.Sort(each)
		var l []string
		for _, e := range each {
			l = append(l, fmt.Sprintf("%.1f", ms(int64(e))))
		}
		fmt.Printf("LABRAW 16x4MiB-concurrent rep=%d wall=%.2fms each=[%s] %s\n", rep, ms(int64(wall)), strings.Join(l, " "), ds)
	}
	for _, f := range fs {
		f.Close()
	}
	big := open("big", 64*mib)
	for rep := range 3 {
		write(big, 0, 64*mib)
		fmt.Printf("LABRAW 1x64MiB rep=%d sync=%.2fms\n", rep, ms(int64(sync1(big))))
	}
	for rep := range 5 {
		write(big, 0, 4*mib)
		fmt.Printf("LABRAW 1x4MiB rep=%d sync=%.2fms\n", rep, ms(int64(sync1(big))))
	}
	small := make([]byte, 4096)
	var ks []float64
	for range 30 {
		if _, err := big.WriteAt(small, 0); err != nil {
			panic(err)
		}
		ks = append(ks, ms(int64(sync1(big))))
	}
	big.Close()
	labDist("raw 4KiB overwrite+fdatasync ms", ks)
}

func labSyncStart(b *testing.B) {
	dir := os.Getenv(benchDirEnv)
	labOnce.Do(func() {
		labCmd("uname", "-a")
		labCmd("nproc")
		labCmd("findmnt", "-T", dir)
		labCmd("lsblk", "-o", "NAME,MODEL,ROTA,SIZE,TYPE,MOUNTPOINT")
		labCmd("sh", "-c", "sysctl vm.dirty_ratio vm.dirty_background_ratio vm.dirty_expire_centisecs vm.dirty_writeback_centisecs vm.dirty_bytes vm.dirty_background_bytes")
		labFindDev(dir)
		labRaw(dir)
	})
	labsync.Take()
	name := strings.ReplaceAll(b.Name(), " ", "_")
	fmt.Printf("LABTIME start %s %d\n", name, labsync.Now())
	labsync.On.Store(true)
	if strings.HasPrefix(b.Name(), "BenchmarkB5/overwrite") {
		labTraceOnce.Do(func() {
			labTraceMu.Lock()
			go func() {
				defer labTraceMu.Unlock()
				time.Sleep(500 * time.Millisecond)
				var buf bytes.Buffer
				if err := trace.Start(&buf); err != nil {
					fmt.Printf("LABTRACE-ERR %v\n", err)
					return
				}
				fmt.Printf("LABTIME trace-start %s %d\n", name, labsync.Now())
				time.Sleep(time.Second)
				trace.Stop()
				fmt.Printf("LABTIME trace-stop %s %d\n", name, labsync.Now())
				labEmit("trace", name, buf.Bytes())
			}()
		})
	}
}

var labDigits = regexp.MustCompile(`[0-9a-f]{6,}|[0-9]+`)

func labSyncEnd(b *testing.B) {
	labsync.On.Store(false)
	labTraceMu.Lock() // a trace window still open finishes first
	labTraceMu.Unlock()
	name := strings.ReplaceAll(b.Name(), " ", "_")
	fmt.Printf("LABTIME end %s %d\n", name, labsync.Now())
	evs := labsync.Take()

	// The windows of the fsync bursts, to keep the commit-time events apart.
	var wins [][2]int64
	var open int64 = -1
	for _, e := range evs {
		if e.K == "win" {
			if e.A[0] == 1 {
				open = e.A[1]
			} else if open >= 0 {
				wins = append(wins, [2]int64{open, e.A[1]})
				open = -1
			}
		}
	}
	in := func(t int64) bool {
		for _, w := range wins {
			if t >= w[0] && t <= w[1] {
				return true
			}
		}
		return false
	}
	d := map[string][]float64{}
	add := func(k string, v float64) { d[k] = append(d[k], v) }
	for _, e := range evs {
		a := e.A
		switch e.K {
		case "call":
			if !in(a[0]) {
				continue
			}
			add("w call total ms", ms(a[3]-a[0]))
			add("w call before-await ms", ms(a[1]-a[0]))
			add("w call await ms", ms(a[2]-a[1]))
			add("w call after-await ms", ms(a[3]-a[2]))
			add("w call await-loops", float64(a[8]))
			add("w call targets", float64(a[7]))
		case "esync":
			if in(a[0]) {
				add("w esync total ms", ms(a[2]-a[0]))
				add("w esync h.Sync ms", ms(a[1]-a[0]))
				add("w esync drain ms", ms(a[2]-a[1]))
			}
		case "dpsync":
			if in(a[0]) {
				add("w dpsync before-dur ms", ms(a[1]-a[0]))
			}
		case "segsync":
			if a[3] == 0 {
				continue
			}
			p := "o"
			if in(a[1]) {
				p = "w"
			}
			add(p+" segsync lock+seal-wait ms", ms(a[2]-a[1]))
			add(p+" segsync fdatasync ms", ms(a[4]-a[3]))
			add(p+" segsync after ms", ms(a[5]-a[4]))
			add(p+" segsync bytes MiB", float64(a[6]-a[7])/(1<<20))
		case "fds", "fsdir":
			p := "o"
			if in(a[0]) {
				p = "w"
			}
			add(fmt.Sprintf("%s %s %s ms", p, e.K, labDigits.ReplaceAllString(e.S, "#")), ms(a[1]-a[0]))
		case "round":
			if a[3] == 1 {
				p := "o"
				if in(a[4]) {
					p = "w"
				}
				add(fmt.Sprintf("%s round waiter=%d ms", p, a[2]), ms(a[5]-a[4]))
			}
		case "pass":
			if in(a[2]) {
				add("w pass windows+reappend ms", ms(a[3]-a[2]))
				add("w pass drainCorrupt ms", ms(a[4]-a[3]))
				add("w pass complete ms", ms(a[5]-a[4]))
				add("w pass stamp ms", ms(a[6]-a[5]))
				add("w pass syncStep ms", ms(a[7]-a[6]))
				add("w pass ledger", float64(a[9]))
			}
		case "complete":
			if in(a[1]) {
				add("w complete ms", ms(a[2]-a[1]))
				add("w complete entries", float64(a[3]))
				add("w complete files", float64(a[4]))
				add("w complete domain-lock-wait ms", ms(a[5]))
				add("w complete lift ms", ms(a[6]))
				add("w complete registerOriginal ms", ms(a[7]))
			}
		}
	}
	fmt.Printf("LABSUM ==== %s events=%d windows=%d\n", name, len(evs), len(wins))
	keys := make([]string, 0, len(d))
	for k := range d {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		labDist(k, d[k])
	}
	var raw bytes.Buffer
	zw := gzip.NewWriter(&raw)
	enc := json.NewEncoder(zw)
	for _, e := range evs {
		_ = enc.Encode(e)
	}
	_ = zw.Close()
	labEmit("events", name, raw.Bytes())
}
