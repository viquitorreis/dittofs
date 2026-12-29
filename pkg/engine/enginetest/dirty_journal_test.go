package enginetest

import (
	"maps"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/sim"
)

// dirtyClock is the clock a journal's writes are timed by.
type dirtyClock interface {
	Now() time.Time
	Jump(d time.Duration)
}

// dirtyList is what h.DirtyFiles yields, refusing a file listed twice.
func dirtyList(t *testing.T, h engine.Handle) map[journal.FileID]time.Time {
	t.Helper()

	got := map[journal.FileID]time.Time{}

	for id, at := range h.DirtyFiles() {
		if _, twice := got[id]; twice {
			t.Fatalf("DirtyFiles yields file %v twice", id)
		}

		got[id] = at
	}

	return got
}

// wantDirty waits until h lists exactly want: the journal lifts the bytes a
// sync covered after that Sync returned.
func wantDirty(t *testing.T, h engine.Handle, when string, want map[journal.FileID]time.Time) {
	t.Helper()

	var got map[journal.FileID]time.Time

	end := time.Now().Add(10 * time.Second)

	for ; time.Now().Before(end); <-time.After(time.Millisecond) {
		got = dirtyList(t, h)
		if maps.EqualFunc(got, want, time.Time.Equal) {
			return
		}
	}

	t.Fatalf("%s: DirtyFiles = %v, want %v", when, got, want)
}

// writeNow writes s at off of id with the clock's time as its mtime, as the
// engine does, moves the clock on past the span the journal keeps one time for,
// and returns that time.
func writeNow(
	t *testing.T,
	h engine.Handle,
	clock dirtyClock,
	id journal.FileID,
	off int64,
	s string,
) (journal.Version, time.Time) {
	t.Helper()

	at := clock.Now()

	v, err := h.WriteAt(t.Context(), id, off, []byte(s), at.UnixNano())
	if err != nil {
		t.Fatal(err)
	}

	clock.Jump(time.Minute)

	return v, at
}

// The fake's DirtyFiles answers as the journal's: each of the share's files
// with an unset offloaded bit once, with the time of its oldest dirty write,
// which an overwrite and a sync, an offload of a part and one of the rest, and
// a release move on.
func TestDirtyFilesAgreesWithTheJournal(t *testing.T) {
	for _, c := range []struct {
		name string
		open func(t *testing.T) (engine.Journal, dirtyClock)
	}{
		{"fake", func(t *testing.T) (engine.Journal, dirtyClock) {
			return openedFake(t), sim.NewTestClock(time.Unix(1000, 0))
		}},
		{"journal", func(t *testing.T) (engine.Journal, dirtyClock) {
			f := journaltest.New(t)

			return engine.JournalOf(f.J), f
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			j, clock := c.open(t)
			dirtyFilesOf(t, j, clock)
		})
	}
}

func dirtyFilesOf(t *testing.T, j engine.Journal, clock dirtyClock) {
	h, ev := evictShare(t, j)

	other, err := j.Share(2, 0, journal.Version{})
	if err != nil {
		t.Fatal(err)
	}

	a, b := journal.NewFileID([16]byte{'a'}), journal.NewFileID([16]byte{'b'})

	first, firstAt := writeNow(t, h, clock, a, 0, "12345678")
	second, secondAt := writeNow(t, h, clock, a, 8, "12345678")
	_, bAt := writeNow(t, h, clock, b, 0, "12345678")
	writeNow(t, other, clock, journal.NewFileID([16]byte{'o'}), 0, "12345678")
	wantDirty(t, h, "three writes", map[journal.FileID]time.Time{a: firstAt, b: bAt})

	_, overAt := writeNow(t, h, clock, b, 0, "abcdefgh")
	if _, err := h.Sync(t.Context(), b); err != nil {
		t.Fatal(err)
	}

	wantDirty(t, h, "b overwritten and synced", map[journal.FileID]time.Time{a: firstAt, b: overAt})

	head, tail := journal.Extent{Off: 0, Len: 8}, journal.Extent{Off: 8, Len: 8}

	markOffloaded(t, h, a, first, head)
	wantDirty(t, h, "a's head offloaded", map[journal.FileID]time.Time{a: secondAt, b: overAt})

	markOffloaded(t, h, a, second, tail)
	wantDirty(t, h, "a offloaded whole", map[journal.FileID]time.Time{b: overAt})

	if err := ev.Release(t.Context(), a, []journal.Extent{head, tail}); err != nil {
		t.Fatal(err)
	}

	wantDirty(t, h, "a released", map[journal.FileID]time.Time{b: overAt})
}

// The journal alone: a file whose bytes were overwritten with no sync since is
// listed once, with the first write's time, as those bytes are kept until one;
// and after a reopen it is listed with no time.
func TestDirtyFilesOfTheJournalKeepsRetainedBytes(t *testing.T) {
	f := journaltest.New(t)
	h, _ := evictShare(t, engine.JournalOf(f.J))
	id := journal.NewFileID([16]byte{'r'})

	_, at := writeNow(t, h, f, id, 0, "12345678")
	writeNow(t, h, f, id, 0, "abcdefgh")

	if got := dirtyList(t, h); len(got) != 1 || !got[id].Equal(at) {
		t.Fatalf("DirtyFiles after an unsynced overwrite = %v, want the file at %v", got, at)
	}

	if _, err := h.Sync(t.Context(), id); err != nil {
		t.Fatal(err)
	}

	f.Reopen()

	reopened, _ := evictShare(t, engine.JournalOf(f.J))

	got := dirtyList(t, reopened)
	if zero, ok := got[id]; !ok || len(got) != 1 || !zero.IsZero() {
		t.Fatalf("DirtyFiles after a reopen = %v, want the file with the zero time", got)
	}
}
