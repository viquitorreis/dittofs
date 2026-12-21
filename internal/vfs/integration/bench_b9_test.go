//go:build engine_bench

package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/kit"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// B9's workload: each writer rewrites b9Write bytes in place, moving through
// the b9Size bytes of committed content it starts with, for b9RunFor.
const (
	b9Size   = mib
	b9Write  = 4 << 10
	b9RunFor = 3 * time.Second
	b9Flush  = time.Second            // the unstable run's flush interval
	b9Hold   = 100 * time.Millisecond // how long the held run holds each unrelated append
)

// b9Appender is the unrelated append B9's last two runs make beside the
// writers, to a file of its own that shares their stream.
type b9Appender int

const (
	b9NoAppend b9Appender = iota // no append, the journal on the platform's storage
	b9Unheld                     // an append every b9Hold, over a HoldFS never armed
	b9Held                       // each append held in flight for b9Hold
)

// BenchmarkB9 is RFC 8 §15.4's B9, stable overwrites on a continuously
// available share, through the filesystem service rather than an adapter: 64
// writers rewriting committed content in place with every write stable,
// against the same run with unstable writes and one flush per second. It
// reports the write latency and the store transactions per burst and per
// write, and the group commit splits, and never fails: RFC 8 §15.4 bounds a
// stable write at one transaction per batch or marks write, never one per
// write, and makes a miss of its targets, counts included, the evidence for
// the write-intent upgrade of §5.1. A burst that misses the bound
// (burstTxnError) is logged.
//
// The held run makes the stable run's writes while one unrelated append to a
// file of the writers' stream is held in flight for b9Hold at a time, over the
// kit's HoldFS: a stable write's sync waits on the journal's proof of sync
// (RFC 1 §3.1), which cannot pass a record still being written. Its baseline is
// the unheld run, the same storage and the same append every b9Hold never
// held, since the journal does not condition its spares over a storage not its
// own, so a run on the plain directory is no baseline. The run with a snapshot
// cut every 10 s waits for snapshots.
//
// The appender's commits count in the two appender runs' store transactions
// (txn/burst, txn/write), so these do not compare with the plain stable run's.
// splits, appends, holds and shared are totals over the b.N iterations, not per-op
// values. holds and shared are reported for the held run only: the unheld run
// holds nothing, so both would be 0 by construction.
//
// Each run also reports the steps of its write bursts, as stepRecorder lists
// them; the appender's steps recorded during a burst count among them.
func BenchmarkB9(b *testing.B) {
	b.Run("stable/writers=64", func(b *testing.B) {
		benchB9(b, vfs.FileSync, b9NoAppend)
	})
	b.Run("unstable/writers=64", func(b *testing.B) {
		benchB9(b, vfs.Unstable, b9NoAppend)
	})
	b.Run("stable-unheld/writers=64", func(b *testing.B) {
		benchB9(b, vfs.FileSync, b9Unheld)
	})
	b.Run("stable-held/writers=64", func(b *testing.B) {
		benchB9(b, vfs.FileSync, b9Held)
	})
}

// benchB9 runs B9's workload with writes of stability s, beside appender's
// unrelated appends; an unstable run flushes every file once per b9Flush.
func benchB9(b *testing.B, s vfs.Stability, appender b9Appender) {
	files := benchWriters

	var (
		c    *bench
		hold *kit.HoldFS
	)

	if appender == b9NoAppend {
		c = composeBench(b, files, benchExistenceAge, 0)
	} else {
		// The appender's file is the last one.
		files++
		c = composeBenchOn(b, files, benchExistenceAge, 0, benchAppenderSettings, func(dir string) journal.Option {
			hold = kit.NewHoldFS(dir)
			return journal.WithStorage(hold)
		})
	}

	ctx := b.Context()
	data := make([]byte, b9Write)
	fill := make([]byte, b9Size)

	// The appender's file is filled in the writers' burst. The appender's
	// compositions have one stream, so its appends land beside the writers'
	// records wherever the journal places the file.
	if err := together(ctx, files, func(ctx context.Context, w int) error {
		_, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[w]), 0, fill, vfs.Unstable)
		return err
	}); err != nil {
		b.Fatalf("the content to rewrite: a write refused: %v", err)
	}

	c.awaitSizes(b, b9Size, 30*time.Second+10*benchExistenceAge)

	var (
		writes []time.Duration
		total  time.Duration
	)

	most, updates, bursts, split, missed := 0, 0, 0, 0, 0

	var miss error

	steps := stepSamples{}

	var appended b9Appended

	c.counts.TakeUpdates()
	b.ResetTimer()

	for run := range b.N {
		end := time.Now().Add(b9RunFor)

		stop, appends := make(chan struct{}), make(chan b9Appended, 1)
		stopAppends := sync.OnceFunc(func() {
			close(stop)
		})

		if appender != b9NoAppend {
			finished := make(chan struct{})

			go func() {
				defer close(finished)

				appends <- c.b9Append(b, hold, appender, run, stop)
			}()

			// A run that fails before its appends are collected still stops
			// the appender, and waits for it before the composition closes.
			b.Cleanup(func() {
				stopAppends()

				select {
				case <-finished:
				case <-time.After(benchBurstDeadline):
					b.Errorf("the unrelated appends did not stop within %v", benchBurstDeadline)
				}
			})
		}

		flushed := time.Now()
		for off := int64(0); time.Now().Before(end); off = (off + b9Write) % b9Size {
			// What ran since the last burst, the flush's commits and any timer
			// commit, belongs to the run's total, not to a burst.
			updates += c.counts.TakeUpdates().Updates
			c.txns.takeTxns()
			splits := c.splits()

			took := make([]time.Duration, benchWriters)

			c.steps.openWindow()
			if err := together(ctx, benchWriters, func(ctx context.Context, w int) error {
				start := time.Now()
				ctx = c.steps.withCallStart(ctx)
				_, err := c.fs.Write(ctx, c.admin, vfs.Anonymous(c.files[w]), off, data, s)
				took[w] = time.Since(start)

				return err
			}); err != nil {
				b.Fatalf("burst %d: a write failed: %v", bursts+1, err)
			}

			steps.add(c.steps.closeWindow())

			n := c.counts.TakeUpdates().Updates
			most, updates, bursts = max(most, n), updates+n, bursts+1

			// decision: how many batches a burst's stable writes form depends
			// on when each Sync returns, so the count is reported; a burst at
			// one transaction per write, or with a split, is logged as a miss,
			// never failed. The appender's timer commits and the existence
			// timer's count in the burst, a few batches more inside the bound.
			d := c.splits() - splits
			split += d

			if err := burstTxnError(len(c.txns.takeTxns()), d, 0, benchWriters); err != nil {
				missed, miss = missed+1, fmt.Errorf("burst %d of run %d: %w", bursts, run+1, err)
			}

			writes = append(writes, took...)
			for _, d := range took {
				total += d
			}

			if s == vfs.Unstable && time.Since(flushed) >= b9Flush {
				if err := together(ctx, benchWriters, func(ctx context.Context, w int) error {
					_, err := c.fs.Commit(ctx, c.admin, vfs.Anonymous(c.files[w]), 0, 0)
					return err
				}); err != nil {
					b.Fatalf("the flush after burst %d failed: %v", bursts, err)
				}

				flushed = time.Now()
			}
		}

		if appender != b9NoAppend {
			stopAppends()

			select {
			case got := <-appends:
				appended.add(got)
			case <-time.After(benchBurstDeadline):
				b.Fatalf("the unrelated appends did not stop within %v of the run's end", benchBurstDeadline)
			}
		}
	}

	b.StopTimer()

	if appender != b9NoAppend {
		appended.check(b, appender)
	}

	updates += c.counts.TakeUpdates().Updates

	if missed > 0 {
		b.Logf("%d of %d bursts missed the bound of RFC 8 section 15.4, the evidence for the "+
			"write-intent upgrade; the last: %v", missed, bursts, miss)
	}

	b.ReportMetric(0, "ns/op") // the fixed 3 s loop is not a latency: keep benchstat off it
	b.ReportMetric(microseconds(percentile(writes, 99)), "write-p99-µs")
	b.ReportMetric(microseconds(total/time.Duration(max(len(writes), 1))), "write-mean-µs")
	b.ReportMetric(float64(most), "txn/burst")
	b.ReportMetric(float64(split), "splits")
	b.ReportMetric(float64(updates)/float64(max(len(writes), 1)), "txn/write")
	steps.report(b)

	if appender != b9NoAppend {
		b.ReportMetric(float64(appended.appends), "appends")
	}

	if appender == b9Held {
		b.ReportMetric(float64(appended.holds), "holds")
		b.ReportMetric(float64(appended.shared), "shared")
	}
}

// b9Appended is what the unrelated appends of a run did.
type b9Appended struct {
	appends int
	holds   int   // appends that reached a hold
	shared  int   // holds a write to the held segment's file passed
	err     error // the first append that failed
}

func (a *b9Appended) add(o b9Appended) {
	a.appends += o.appends
	a.holds += o.holds
	a.shared += o.shared

	if a.err == nil {
		a.err = o.err
	}
}

// check fails a run with appends when they did not do what B9 measures: these
// check the fixture, never B9's targets, which it only reports. Both runs need
// appends that succeed, or the held run has no unheld baseline to compare with;
// the held one needs every append held, beside the writers' records.
func (a b9Appended) check(b *testing.B, appender b9Appender) {
	b.Helper()

	switch {
	case a.err != nil:
		b.Fatalf("an unrelated append failed: %v", a.err)
	case a.appends == 0:
		b.Fatalf("no unrelated append ran in the run")
	case appender != b9Held:
	case a.holds != a.appends:
		b.Fatalf("held run: %d of %d appends reached a hold, want every one: "+
			"the journal is not over the HoldFS, or a hold was missed", a.holds, a.appends)
	case a.shared == 0:
		b.Fatalf("held run: no writer's record passed a held append on its segment in %d holds: "+
			"the hold did not stop the stream", a.holds)
	}
}

// b9Append appends to the last file until stop closes, one b9Write append at a
// time in the benchmark's run-th iteration, each carrying a marker of its
// own. Held, each is held from the moment it reaches the storage until b9Hold
// later; unheld, one starts every b9Hold.
func (c *bench) b9Append(
	b *testing.B,
	hold *kit.HoldFS,
	appender b9Appender,
	run int,
	stop <-chan struct{},
) b9Appended {
	var a b9Appended

	ctx := b.Context()
	file := vfs.Anonymous(c.files[len(c.files)-1])
	data := make([]byte, b9Write)

	for off := int64(b9Size); ; off += b9Write {
		select {
		case <-stop:
			return a
		default:
		}

		// Each run starts again at the same offsets, so the run is in the
		// marker too: a repacked copy of an earlier run's record cannot take
		// the hold.
		marker := fmt.Appendf(nil, "b9-unrelated-append-%d-%d", run, off)
		copy(data, marker)

		var w *kit.WriteHold
		if appender == b9Held {
			w = hold.Arm(b, marker)
		}

		pace := time.NewTimer(b9Hold)
		done := make(chan error, 1)

		go func() {
			_, err := c.fs.Write(ctx, c.admin, file, off, data, vfs.Unstable)
			done <- err
		}()

		var err error

		if w != nil {
			select {
			case <-w.Reached():
				time.AfterFunc(b9Hold, w.Release)

				err = awaitAppend(done)
				a.holds++

				if w.Passed() > 0 {
					a.shared++
				}
			case <-time.After(benchBurstDeadline):
				w.Release()

				err = fmt.Errorf("an unrelated append neither reached storage nor returned in %v", benchBurstDeadline)
			case err = <-done:
				w.Release()

				// An append that never reached the hold, a failed one above
				// all, still waits out its pace, so the loop cannot spin.
				select {
				case <-pace.C:
				case <-stop:
				}
			}
		} else {
			err = awaitAppend(done)

			select {
			case <-pace.C:
			case <-stop:
			}
		}

		pace.Stop()

		a.appends++
		if err != nil && a.err == nil {
			a.err = err
		}
	}
}

// awaitAppend waits for an append's result, bounded by benchBurstDeadline as
// the appender's other waits are: it returns the error of an append still running past
// benchBurstDeadline, rather than hanging the benchmark.
func awaitAppend(done <-chan error) error {
	select {
	case err := <-done:
		return err
	case <-time.After(benchBurstDeadline):
		return fmt.Errorf("an unrelated append still running after %v", benchBurstDeadline)
	}
}
