//go:build engine_bench

package integration

// Lab patch, not for merge (issue 8383, round 2): a sampler of the kernel's
// dirty and writeback memory and of the bench device's queue, every
// millisecond while a window is open, and the ext4 journal (jbd2) commit
// count around it.

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cubbit/dittofs/internal/labsync"
	"golang.org/x/sys/unix"
)

// labDev is the bench dir's block device and its members.
type labDev struct {
	name  string   // e.g. md2
	parts []string // /sys/class/block names: the device and its slaves
	jbd2  string   // /proc/fs/jbd2/<name>-8/info
}

var (
	labDevOnce sync.Once
	labDevice  labDev
)

func labFindDev(dir string) labDev {
	labDevOnce.Do(func() {
		var st unix.Stat_t
		if err := unix.Stat(dir, &st); err != nil {
			fmt.Printf("LABBOX dev err %v\n", err)
			return
		}
		maj, mnr := unix.Major(st.Dev), unix.Minor(st.Dev)
		link, err := filepath.EvalSymlinks(fmt.Sprintf("/sys/dev/block/%d:%d", maj, mnr))
		if err != nil {
			fmt.Printf("LABBOX dev err %v\n", err)
			return
		}
		d := labDev{name: filepath.Base(link)}
		d.parts = append(d.parts, d.name)
		if ents, err := os.ReadDir(filepath.Join(link, "slaves")); err == nil {
			for _, e := range ents {
				d.parts = append(d.parts, e.Name())
			}
		}
		d.jbd2 = fmt.Sprintf("/proc/fs/jbd2/%s-8/info", d.name)
		labDevice = d
		fmt.Printf("LABBOX dev %s parts %v jbd2 %s\n", d.name, d.parts, d.jbd2)
		labCmd("cat", "/proc/mdstat")
		labCmd("sh", "-c", "for f in /sys/block/"+d.name+"/md/bitmap/* /sys/block/"+d.name+"/queue/scheduler /sys/block/"+d.name+"/md/level; do echo $f: $(cat $f 2>&1); done")
		labCmd("sh", "-c", "for p in "+strings.Join(d.parts[1:], " ")+"; do echo $p: $(cat /sys/class/block/$p/../queue/scheduler 2>&1) wc=$(cat /sys/class/block/$p/../queue/write_cache 2>&1); done")
		labCmd("findmnt", "-no", "OPTIONS", "-T", dir)
		labCmd("cat", d.jbd2)
	})
	return labDevice
}

// labJbd2 is the jbd2 transaction count of the bench device, -1 when unread.
func labJbd2() int64 {
	if labDevice.jbd2 == "" {
		return -1
	}
	b, err := os.ReadFile(labDevice.jbd2)
	if err != nil {
		return -1
	}
	f := strings.Fields(string(b))
	if len(f) == 0 {
		return -1
	}
	n, _ := strconv.ParseInt(f[0], 10, 64)
	return n
}

func labMeminfo() (dirty, wb int64) {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return -1, -1
	}
	for _, l := range strings.Split(string(b), "\n") {
		f := strings.Fields(l)
		if len(f) < 2 {
			continue
		}
		switch f[0] {
		case "Dirty:":
			dirty, _ = strconv.ParseInt(f[1], 10, 64)
		case "Writeback:":
			wb, _ = strconv.ParseInt(f[1], 10, 64)
		}
	}
	return dirty, wb
}

// labStat is a /sys/class/block/<p>/stat line's fields: writes completed (4),
// sectors written (6), write ticks ms (7), in flight (8), flushes (14),
// flush ticks (15), 0-based after field 0 reads.
func labStat(p string) []int64 {
	b, err := os.ReadFile("/sys/class/block/" + p + "/stat")
	if err != nil {
		return nil
	}
	f := strings.Fields(string(b))
	out := make([]int64, len(f))
	for i, x := range f {
		out[i], _ = strconv.ParseInt(x, 10, 64)
	}
	return out
}

// labBoxSample records one "box" event per device part and one "mem" event.
func labBoxSample() {
	t := labsync.Now()
	d, w := labMeminfo()
	labsync.Add("mem", "", t, d, w)
	for _, p := range labDevice.parts {
		s := labStat(p)
		if len(s) < 11 {
			continue
		}
		fl, flt := int64(-1), int64(-1)
		if len(s) >= 17 {
			fl, flt = s[15], s[16]
		}
		// writes, sectors written, write ticks, in flight, io ticks, flushes, flush ticks
		labsync.Add("box", p, t, s[4], s[6], s[7], s[8], s[9], fl, flt)
	}
}

// labBoxStart samples every period until the returned stop is called; it
// records the jbd2 count at both ends as a "jbd2" event.
func labBoxStart(period time.Duration) func() {
	if labDevice.name == "" {
		return func() {}
	}
	j0 := labJbd2()
	t0 := labsync.Now()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tk := time.NewTicker(period)
		defer tk.Stop()
		labBoxSample()
		for {
			select {
			case <-stop:
				labBoxSample()
				return
			case <-tk.C:
				labBoxSample()
			}
		}
	}()
	return func() {
		close(stop)
		<-done
		labsync.Add("jbd2", "", t0, labsync.Now(), j0, labJbd2())
	}
}
