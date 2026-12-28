package kv_test

import (
	"iter"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/kv/kvtest"
)

// scanDelays is a fault that only delays: a scan of each prefix, named as
// keys.Describe renders it, takes the backend that long before its first row.
type scanDelays map[string]time.Duration

func (d scanDelays) At(op string, key []byte) (time.Duration, int, error) {
	if op == kvtest.OpScan {
		time.Sleep(d[string(key)])
	}

	return 0, 0, nil
}

// scanTimes is an Observer keeping the time of each scan.
type scanTimes struct{ times []time.Duration }

func (*scanTimes) Begin()       {}
func (*scanTimes) Done(kv.Done) {}

func (s *scanTimes) Call(c kv.Call, d time.Duration) {
	if c == kv.CallScan {
		s.times = append(s.times, d)
	}
}

// Each scan is timed for its own reads of the backend alone, not for its
// caller's work between two rows nor for the other scan of the transaction,
// whether the caller reads the two in turns or one in the other's loop body.
// The clock is the test's, so the times are exact.
func TestObservedTimesEachScanApart(t *testing.T) {
	const ms = time.Millisecond

	s, err := badgerkv.Open(badgerkv.Options{})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = s.Close()
	})

	fast, slow := []byte{0xf1}, []byte{0xf2}

	err = s.Update(t.Context(), func(tx kv.Txn) error {
		for i := range byte(3) {
			if err := tx.Set(append(fast[:1:1], i), nil); err != nil {
				return err
			}

			if err := tx.Set(append(slow[:1:1], i), nil); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	faults := kvtest.NewFaultKV(s)
	faults.SetFault(scanDelays{
		keys.Describe(fast): 1 * ms,
		keys.Describe(slow): 10 * ms,
	})

	for _, tc := range []struct {
		name string
		read func(kv.Reader)
		want []time.Duration // by rising time
	}{
		{
			name: "in turns",
			read: func(r kv.Reader) {
				nextFast, stopFast := iter.Pull2(r.Scan(fast, nil))
				defer stopFast()

				nextSlow, stopSlow := iter.Pull2(r.Scan(slow, nil))
				defer stopSlow()

				for range 3 {
					_, _, _ = nextFast()
					_, _, _ = nextSlow()

					time.Sleep(100 * ms)
				}
			},
			want: []time.Duration{1 * ms, 10 * ms},
		},
		{
			name: "nested",
			read: func(r kv.Reader) {
				for range r.Scan(fast, nil) {
					for range r.Scan(slow, nil) {
						time.Sleep(100 * ms)
					}
				}
			},
			want: []time.Duration{1 * ms, 10 * ms, 10 * ms, 10 * ms},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obs := &scanTimes{}
				o := &kv.Observed{KV: faults, Observer: obs}

				err := o.View(t.Context(), func(r kv.Reader) error {
					tc.read(r)

					return nil
				})
				if err != nil {
					t.Fatal(err)
				}

				slices.Sort(obs.times)

				if !slices.Equal(obs.times, tc.want) {
					t.Errorf("scans timed %v, want %v", obs.times, tc.want)
				}
			})
		})
	}
}
