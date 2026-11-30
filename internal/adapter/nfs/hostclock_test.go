package nfs

import (
	"testing"
	"time"
)

// The host clock's elapsed read counts from its own origin and never falls:
// it is the reading the lease limiter charges on, and a reading that sat
// still or went backwards would renew each client's lease once and never
// again. No wall wait proves it: an origin an hour back answers one bounded
// read, and a second read shows the first did not go anywhere.
func TestHostClockElapsedCountsFromItsOrigin(t *testing.T) {
	const back = time.Hour

	c := hostClock{origin: time.Now().Add(-back)}

	first := c.Elapsed()
	if first < back || first > back+time.Minute {
		t.Fatalf(
			"Elapsed is %v for an origin an hour back, want it from an hour up",
			first,
		)
	}

	if second := c.Elapsed(); second < first {
		t.Fatalf("Elapsed went from %v back to %v, want it never to fall", first, second)
	}
}
