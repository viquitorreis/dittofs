//go:build journal_conformance

package conformance

// The checks of RFC 28 section 4.2 C's reconcile half: a range that names
// no record is counted at open — the segment reported damaged, the loss
// generation raised once, the range named in Stats.Recovery — and the
// reconcile record the open appends keeps the debt on disk, one record for
// any number of opens until a settling record lands, in the spare kept for
// it and sealed early with its marker alone.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/raw"
)

// reconcileRecordSize is a reconcile record's whole size: its 96-byte
// header, no body, padded to the 8-byte grid a record slot starts at.
const reconcileRecordSize = int64(raw.RecordHeaderSize)

// reconcileRecords answers every reconcile record the directory's segments
// hold, whole: the bytes the open appended, so a row asserts the debt on
// disk without holding the whole directory's image.
func reconcileRecords(t *testing.T, f *journaltest.Fixture) [][]byte {
	t.Helper()
	var out [][]byte
	for _, name := range names(t, f) {
		b := liveBytes(t, f, name)
		for off := int64(raw.SegmentHeaderSize); off+reconcileRecordSize <= int64(len(b)); off += 8 {
			h, ok := rawParseReconcile(t, f, b[off:])
			if !ok || h.Kind != 15 {
				continue
			}
			out = append(out, slices.Clone(b[off:off+reconcileRecordSize]))
			off += reconcileRecordSize - 8
		}
	}
	return out
}

// rawParseReconcile parses one record header at the start of b, verifying it
// under the fixture's journal identity.
func rawParseReconcile(t *testing.T, f *journaltest.Fixture, b []byte) (raw.RecordHeader, bool) {
	t.Helper()
	if len(b) < raw.RecordHeaderSize {
		return raw.RecordHeader{}, false
	}
	h, ok := raw.ParseRecordHeader(b[:raw.RecordHeaderSize], f.ID())
	return h, ok
}

// names lists the fixture's segment files: the .seg names alone, for a scan
// that reads each — a spare's .spare.tmp is the journal's own in-progress name
// and may vanish between the listing and the read.
func names(t *testing.T, f *journaltest.Fixture) []string {
	t.Helper()
	ns, err := f.Seam.List()
	if err != nil {
		t.Fatalf("list the journal's directory: %v", err)
	}
	var out []string
	for _, n := range ns {
		if strings.HasSuffix(n, ".seg") {
			out = append(out, n)
		}
	}
	return out
}

// TestRFC28Reconcile_ARangeThatNamesNoRecord holds the counted half of the
// row over its named-predecessor trigger: a successor names a segment that
// ends without its seal marker, cut mid-record as an edit the journal never
// sees, so the missing end is a range that names no record. The open counts
// it — the segment is reported damaged, the loss generation rose by one,
// Stats.Recovery names the range — and the open succeeds where the open before the reconcile record refused,
// serving the records that verified below the cut.
func TestRFC28Reconcile_ARangeThatNamesNoRecord(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	recs, s1 := fillSegment(t, f, 0, 0, size)
	id := journaltest.File(0)
	other := writeSynced(t, f, 1, 1, 0, 64<<10)
	syncFiles(t, f.Share(0), id)

	// The named successor proves s1 was sealed before the cut; the cut
	// keeps the header of the record at it and 100 bytes of its body, as
	// an edit made while the journal was shut.
	s2 := entryAt(t, f, id, int64(len(recs))*size).Location.Segment
	if s2 == s1 {
		t.Fatalf("the stack never rolled into a successor: the last record still lives in the first segment")
	}
	cut := len(recs) / 2
	cutLoc := entryAt(t, f, id, recs[cut].extent.Off).Location
	f.Shutdown()
	truncateSegment(t, f, segmentName(s1), cutLoc.Offset+raw.RecordHeaderSize+100)

	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over a range that names no record: %v", err)
	}
	s := f.J.Stats()
	if !slices.Contains(s.Recovery.Ranges, journal.NamedRange{Segment: s1, Start: cutLoc.Offset, End: cutLoc.Offset + raw.RecordHeaderSize + 100}) {
		t.Fatalf("Stats.Recovery.Ranges = %+v, want the missing end of segment %d counted", s.Recovery.Ranges, s1)
	}
	if !s.Recovery.Owed {
		t.Fatalf("Stats.Recovery.Owed is false over a counted range, want the reconcile owed")
	}
	if !ownedSegment(t, f, s1).Damaged {
		t.Fatalf("the truncated segment %d is not reported as damaged", s1)
	}
	// The generation rose over the open exactly twice: once for the
	// counted range and once for the corrupt drop the cut record's
	// surviving header named. The exact count pins the row's own raises —
	// a spurious third, off the open's own figures, fails here.
	if got := s.LossGeneration; got != 2 {
		t.Fatalf("LossGeneration = %d, want the raises of the counted range and the corrupt drop it named — exactly 2", got)
	}
	// The records before the cut still read; the cut one and those past it
	// are gone with the missing end.
	for i, r := range recs {
		if i < cut {
			wantBytes(t, f.Share(0), id, r.extent.Off, r.p)
		} else {
			wantMissingFrom(t, f.Share(0), id, r.extent)
		}
	}
	wantBytes(t, f.Share(1), other.id, 0, other.p)
}

// TestRFC28Reconcile_TheReconcileStaysOwed holds the record half of the row,
// across a crash: an open that counted a range appends its reconcile record
// into the spare kept for it — sealed early, no footer — and a reopen over
// the same directory finds the record unsettled and owes the reconcile
// without appending a second one, one record however many opens read it.
func TestRFC28Reconcile_TheReconcileStaysOwed(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	recs, s1 := fillSegment(t, f, 0, 0, size)
	id := journaltest.File(0)
	syncFiles(t, f.Share(0), id)
	if got := entryAt(t, f, id, int64(len(recs))*size).Location.Segment; got == s1 {
		t.Fatalf("the stack never rolled into a successor: the last record still lives in the first segment")
	}
	cut := len(recs) / 2
	cutLoc := entryAt(t, f, id, recs[cut].extent.Off).Location
	f.Shutdown()
	truncateSegment(t, f, segmentName(s1), cutLoc.Offset+raw.RecordHeaderSize+100)
	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over a range that names no record: %v", err)
	}
	f.WaitSpares()
	first := reconcileRecords(t, f)
	if len(first) != 1 {
		t.Fatalf("the open appended %d reconcile records, want the one its counted range owes", len(first))
	}
	got := f.J.Stats()
	if !got.Recovery.Owed {
		t.Fatalf("Stats.Recovery.Owed is false over the open's own reconcile record")
	}
	// The record took the reconcile class's own spare, re-adopted first
	// among the crash's survivors: no headroom spare was borrowed, so
	// nothing reads short while the record stands.
	if short := got.HeadroomSparesShort; short != 0 {
		t.Fatalf("HeadroomSparesShort = %d over a record its own class served, want 0: no fallback was taken", short)
	}

	// A crash before any settle: the second open owes the same debt and
	// appends no second record — the one-append rule across opens. The
	// range itself counts again at every open until a per-range reconciled
	// record names it — the record's own dedup, whose writing is the
	// settle's half — so the reopen raises the generation once more,
	// never twice, and the records the open's loss records named raise
	// nothing further.
	gen := f.J.Stats().LossGeneration
	f.Crash()
	second := f.J.Stats()
	if !second.Recovery.Owed {
		t.Fatalf("the reopen over an unsettled reconcile record owes nothing")
	}
	if again := reconcileRecords(t, f); len(again) != 1 {
		t.Fatalf("the directory holds %d reconcile records after the reopen, want the one: the one-append rule across opens", len(again))
	}
	if got, want := second.LossGeneration, gen+1; got != want {
		t.Fatalf("LossGeneration = %d after the reopen, want the %d of one re-counted range alone", got, want)
	}
}

// TestRFC28Reconcile_AFollowedReconcileRecordAppendsItsOwn holds the one-append
// rule's second leg: an open that finds an unsettled reconcile record a
// per-range reconciled record follows appends a record of its own when it
// counts a new range — the followed record's ranges are covered, so the new
// range owes a record — while the debt itself stands, a per-range record
// never settling the reconcile it follows.
func TestRFC28Reconcile_AFollowedReconcileRecordAppendsItsOwn(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	recs, s1 := fillSegment(t, f, 0, 0, size)
	id := journaltest.File(0)
	syncFiles(t, f.Share(0), id)
	if got := entryAt(t, f, id, int64(len(recs))*size).Location.Segment; got == s1 {
		t.Fatalf("the stack never rolled into a successor: the last record still lives in the first segment")
	}
	cut := len(recs) / 2
	cutLoc := entryAt(t, f, id, recs[cut].extent.Off).Location

	// The planted pair, in a sealed segment of its own that a held write
	// keeps from any retirement: a reconcile record — the unsettled debt —
	// followed by a per-range reconciled record whose counted bounds differ
	// from the range the cut below makes, so the open's own range is new.
	f.Shutdown()
	host := newestID(t, f) + 1
	plant := raw.SegmentHeader{Identity: f.ID(), ID: uint64(host)}.Bytes()
	write := raw.Record{
		Kind: 1, Seq: 88, Identity: f.ID(), Segment: uint64(host),
		FileID: id.Bytes(), Offset: 3 << 20, Length: 32, Tag: 0,
		Version: raw.Version{Counter: 900},
		Write:   &raw.WriteBody{MTime: 1, Payload: make([]byte, 32)},
	}
	reconcile := raw.Record{
		Kind: 15, Seq: 90, Identity: f.ID(), Segment: uint64(host),
		FileID: [16]byte{}, Offset: 0, Length: 0, Tag: 0,
	}
	followed := raw.Record{
		Kind: 16, Seq: 91, Identity: f.ID(), Segment: uint64(host),
		FileID: [16]byte{}, Offset: 0, Length: 0, Tag: 0,
		// Bounds no range will take: segment s0,hole-bound [0, 8) — never
		// the cut's own, so the open's range counts as new.
		Reconciled: &raw.ReconciledBody{Segment: uint64(host), Start: 0, End: 8},
	}
	var entries [][raw.CatalogEntrySize]byte
	for _, r := range []raw.Record{write, reconcile, followed} {
		r.RecordOffset = uint32(len(plant))
		entries = append(entries, raw.Entry{
			FileID: r.FileID, Offset: r.Offset, RecordOffset: r.RecordOffset,
			Length: r.Length, Seq: r.Seq, Version: r.Version, Kind: r.Kind, Tag: r.Tag,
		}.Bytes())
		plant = append(plant, r.Bytes()...)
	}
	marker := len(plant)
	plant = append(plant, raw.SealMarker{Identity: f.ID(), Segment: uint64(host), Offset: uint64(marker)}.Bytes()...)
	for _, e := range entries {
		plant = append(plant, e[:]...)
	}
	plant = append(plant, raw.Trailer(1, uint64(marker+raw.SealMarkerSize), entries...)...)
	created, cerr := f.Seam.Create(segmentName(host))
	if cerr != nil {
		t.Fatalf("create %s for the followed pair: %v", segmentName(host), cerr)
	}
	if _, werr := created.WriteAt(plant, 0); werr != nil {
		t.Fatalf("write the followed pair's segment: %v", werr)
	}
	if serr := errors.Join(created.Sync(), created.Close(), f.Seam.SyncDir()); serr != nil {
		t.Fatalf("sync the followed pair's segment: %v", serr)
	}

	truncateSegment(t, f, segmentName(s1), cutLoc.Offset+raw.RecordHeaderSize+100)
	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over a new range beside a followed reconcile record: %v", err)
	}
	f.WaitSpares()

	st := f.J.Stats()
	if !st.Recovery.Owed {
		t.Fatalf("Stats.Recovery.Owed is false over the followed record: a per-range reconciled never settles the reconcile it follows")
	}
	if len(st.Recovery.Ranges) != 1 {
		t.Fatalf("Stats.Recovery.Ranges = %+v, want the cut's new range alone counted", st.Recovery.Ranges)
	}
	// The open appended exactly one record of its own: the followed record
	// keeps the debt, and the new range owes a record.
	ours := 0
	for _, b := range reconcileRecords(t, f) {
		if h, ok := rawParseReconcile(t, f, b[:raw.RecordHeaderSize]); ok && h.Seq > 91 {
			ours++
		}
	}
	if ours != 1 {
		t.Fatalf("the open appended %d reconcile records of its own beside a followed one, want the one the new range owes", ours)
	}
}

// TestRFC28Reconcile_AFailedAppendRetiresNothing holds the failure half of
// the record's order rule, at the open: a sync of the reconcile record the
// device refuses fails the open with that error, and the open has retired
// nothing — the directory's names stand as it found them, the loss records
// it never reached and the emptying behind them never run. The next open,
// over the same failure-free space, lands the record and serves.
func TestRFC28Reconcile_AFailedAppendRetiresNothing(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	recs, s1 := fillSegment(t, f, 0, 0, size)
	id := journaltest.File(0)
	syncFiles(t, f.Share(0), id)
	if got := entryAt(t, f, id, int64(len(recs))*size).Location.Segment; got == s1 {
		t.Fatalf("the stack never rolled into a successor: the last record still lives in the first segment")
	}
	cut := len(recs) / 2
	cutLoc := entryAt(t, f, id, recs[cut].extent.Off).Location
	// Every segment the index names holds records, data and seal alike:
	// the spares stand outside it, and the one the re-adoptions count
	// first — the reconcile class's — is the lowest of them, the spare
	// whose sync the fault below refuses so the failed append retires
	// nothing.
	data := map[string]bool{}
	for _, entries := range indexSnapshot(t, f) {
		for _, e := range entries {
			data[segmentName(e.Location.Segment)] = true
		}
	}
	// A segment the open ends and the emptying unlinks — a cap-sized
	// zero-header file whose one verifying clone-target record rotted, so
	// nothing holds it, the spare re-adoption rejects it (a record the scan
	// dropped) and only the emptying's unlink of the ended segments can
	// take it: the file whose listing answers the ORDER the row pins, for
	// an append that ran behind the emptying answers nothing of it, and a
	// failed append that ran first leaves it standing. It is planted with
	// the journal shut, as the sibling rows plant theirs: a running pool
	// refilling behind the stack's rolls takes the next id for a spare of
	// its own, racing the plant for the same name.
	f.Shutdown()
	ended := newestID(t, f) + 1
	data[segmentName(ended)] = true
	g := raw.SegmentHeader{Identity: f.ID(), ID: uint64(ended)}.Bytes()
	tgt := raw.Record{
		Kind: 7, Seq: 800, Identity: f.ID(), Segment: uint64(ended),
		FileID: id.Bytes(), Offset: 0x101, Length: 64, Tag: 0,
		Version: raw.Version{Counter: 800},
		Clone:   &raw.CloneBody{Share: [16]byte{2}, File: id.Bytes(), Off: 0x101, AsOf: raw.Version{Counter: 9}},
	}
	tgt.RecordOffset = uint32(len(g))
	gb := append(g, tgt.Bytes()...)
	// The clone spec — the record's body — rotted before the crash.
	gb[len(g)+raw.RecordHeaderSize] ^= 0xff
	gb = append(gb, make([]byte, int(journaltest.FixtureSegmentCap)-len(gb))...)
	created, cerr := f.Seam.Create(segmentName(ended))
	if cerr != nil {
		t.Fatalf("create the ended leftover %s: %v", segmentName(ended), cerr)
	}
	if _, werr := created.WriteAt(gb, 0); werr != nil {
		t.Fatalf("write the ended leftover: %v", werr)
	}
	if serr := errors.Join(created.Sync(), created.Close(), f.Seam.SyncDir()); serr != nil {
		t.Fatalf("sync the ended leftover: %v", serr)
	}
	truncateSegment(t, f, segmentName(s1), cutLoc.Offset+raw.RecordHeaderSize+100)

	spare := lowestSpareName(t, f, data)
	f.FailNext("sync", spare, 1)
	names := listOfSegs(t, f)

	if err := f.TryReopen(); err == nil {
		t.Fatalf("the open over a device that refuses the reconcile record's sync succeeded")
	} else if !errors.Is(err, syscall.EIO) {
		t.Fatalf("the open's error = %v, want the refused sync's EIO", err)
	}
	// Retired nothing: every name the directory held survives the failed
	// open. It may have gained a spare — the pool's own refill, started
	// before the failing append answered, is the failed open's collateral,
	// harmless: a spare no record reached — and the retry re-adopts it.
	got := listOfSegs(t, f)
	for _, n := range names {
		if !slices.Contains(got, n) {
			t.Fatalf("the failed open lost the file %s: a failed append retires nothing", n)
		}
	}

	// The retry, with the fault spent: the record lands, the reconcile is
	// owed, and the journal serves over the counted range.
	if err := f.TryReopen(); err != nil {
		t.Fatalf("the retry over the same directory: %v", err)
	}
	f.WaitSpares()
	if got := f.J.Stats(); !got.Recovery.Owed {
		t.Fatalf("the retry's figures do not owe the reconcile the failed open left")
	}
	// The retry's own debt records nothing more: every record on disk
	// carries the failed open's one sequence number — the leftover the
	// failed attempt wrote and whatever copy carried it, for the
	// unsettled record rides the emptying's carry — and no second debt
	// was appended.
	seqs := map[uint64]bool{}
	for _, b := range reconcileRecords(t, f) {
		if h, ok := rawParseReconcile(t, f, b[:raw.RecordHeaderSize]); ok {
			seqs[h.Seq] = true
		}
	}
	if len(seqs) != 1 {
		t.Fatalf("the directory holds reconcile records of %v sequence numbers after the retry, want the failed open's one alone: no second debt appended", seqs)
	}
}

// listOfSegs lists the directory's segment-file names, sorted.
func listOfSegs(t *testing.T, f *journaltest.Fixture) []string {
	t.Helper()
	var out []string
	for _, n := range names(t, f) {
		if strings.HasSuffix(n, ".seg") {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out
}

// lowestSpareName answers the lowest segment-file name the directory holds
// that data does not name: the spare the next open's re-adoptions count
// first, which is the reconcile class's.
func lowestSpareName(t *testing.T, f *journaltest.Fixture, data map[string]bool) string {
	t.Helper()
	var out []string
	for _, n := range names(t, f) {
		if strings.HasSuffix(n, ".seg") && !data[n] {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	if len(out) == 0 {
		t.Fatalf("the shutdown left the directory holding no spare for the reconcile record")
	}
	return out[0]
}

// borrowShape builds the fallback's fixture: a one-stream journal whose
// maximum holds its pool's whole class goal, a named predecessor cut below
// any header the sweep could name — so the open appends no loss record of
// its own and the reconcile record's spare draw is the pool's only
// consumer — and every spare the shutdown's pool left removed, so the
// reopen adopts none and the refill's makes are its own. It returns the
// fixture and the cut record's slot, for the leg's own faults.
func borrowShape(t *testing.T) (*journaltest.Fixture, int64) {
	t.Helper()
	const segCap = journaltest.FixtureSegmentCap
	f := journaltest.NewWith(t, func(s *journal.Settings) {
		s.Streams = 1
		s.SpareTarget = 1
		// The fixture's maximum holds the pool's class goal — one content
		// spare, the headroom's per-stream spare, one reserve and one
		// reconcile — beside the two data segments the stack fills.
		s.MaxBytes = 7 * segCap
	})
	const size = 64 << 10
	recs, s1 := fillSegment(t, f, 0, 0, size)
	id := journaltest.File(0)
	syncFiles(t, f.Share(0), id)
	if got := entryAt(t, f, id, int64(len(recs))*size).Location.Segment; got == s1 {
		t.Fatalf("the stack never rolled into a successor: the last record still lives in the first segment")
	}
	cut := len(recs) / 2
	cutLoc := entryAt(t, f, id, recs[cut].extent.Off).Location

	// Every segment the index names is data; the spares stand outside it.
	data := map[string]bool{}
	for _, entries := range indexSnapshot(t, f) {
		for _, e := range entries {
			data[segmentName(e.Location.Segment)] = true
		}
	}
	f.Shutdown()
	removed := 0
	for _, n := range names(t, f) {
		if strings.HasSuffix(n, ".seg") && !data[n] {
			removed++
			if err := f.Seam.Remove(n); err != nil {
				t.Fatalf("remove the spare %s: %v", n, err)
			}
		}
	}
	if removed == 0 {
		t.Fatalf("the shutdown left no spare to remove: the leg proves nothing")
	}
	if err := f.Seam.SyncDir(); err != nil {
		t.Fatalf("sync the directory past the removals: %v", err)
	}
	// The cut takes the cut record's header with it, so no header the
	// missing end frames verifies: the sweep names nothing and the open
	// appends no loss record — the reconcile record's spare draw is the
	// pool's only consumer.
	truncateSegment(t, f, segmentName(s1), cutLoc.Offset)
	return f, cutLoc.Offset
}

// TestRFC28Reconcile_AnOpenFindingNoReconcileSpareTakesTheHeadrooms holds
// the capacity row's fallback leg, at the open: a reopen that adopts no
// spare — the shutdown's edit removed them all — finds its reconcile class
// empty, for the one spare the room left makes goes to the headroom first
// (the refill's own class order), takes one of the headroom's for the
// record, and serves with Stats.HeadroomSparesShort counting the borrow;
// with room for one more spare the open returns only once the headroom's
// remake has landed, the short back at zero.
func TestRFC28Reconcile_AnOpenFindingNoReconcileSpareTakesTheHeadrooms(t *testing.T) {
	t.Run("room for one spare: borrowed and served short", func(t *testing.T) {
		f, cutAt := borrowShape(t)
		// The first refill make — the headroom spare — lands; every later
		// create answers ENOSPC, so the reconcile class stays empty and
		// the record takes the headroom's.
		f.FailFrom("create", "*spare.tmp", 2, 0)
		if err := f.TryReopen(); err != nil {
			t.Fatalf("the open over the headroom's borrowed spare: %v", err)
		}
		st := f.J.Stats()
		if !st.Recovery.Owed {
			t.Fatalf("Stats.Recovery.Owed is false over the borrowed record")
		}
		if got := st.HeadroomSparesShort; got < 1 {
			t.Fatalf("HeadroomSparesShort = %d, want at least 1: the record took the headroom's spare and no room remade it", got)
		}
		if len(st.Recovery.Ranges) != 1 || st.Recovery.Ranges[0].Start != cutAt {
			t.Fatalf("Stats.Recovery.Ranges = %+v, want the one counted range from the cut at %d", st.Recovery.Ranges, cutAt)
		}
		if all := reconcileRecords(t, f); len(all) != 1 {
			t.Fatalf("the directory holds %d reconcile records, want the one the borrowed spare holds", len(all))
		}
	})
	// decision: the remade-before-return half of the row has no
	// deterministic shape at the open. Pinning it needs the reconcile
	// class's own create to fail with the headroom's remake allowed — a
	// class-specific fault the seam cannot key, for every spare the maker
	// lays is the same `.spare.tmp` name, and the refill's class arms race
	// the open's takes (observed: the same once-failed create leaves the
	// reconcile spare remade before the borrow in one interleaving and
	// after it in another — 4 of 6 runs under -race, the cell's red). The
	// wait's own contract — that the open does not serve before the
	// headroom is ready again — is held where the classes are
	// controllable, at the pool's seat: TestPoolWaitHeadroomSparesBlocks
	// stands the remake behind a held create and shows the wait sitting
	// until it lands. Overturned by a per-class create key in the seam or
	// a filler whose refill arms cannot interleave the open's takes.
}

// TestRFC28Reconcile_TheOpenWaitsThroughAnInFlightSpareMake holds the
// class waits' parked half at the open's seat: while the spare create the
// record's draw waits on is parked at the seam — a make in progress, no
// spare ready — the open sits in its class wait and does not return; the
// release lands the spare and the open proceeds, the drawn class's spare
// on disk and the record durable.
//
// The waits are channel-synchronised: held.Reached and the error channel
// carry the events. Nowhere a clock can be injected — the open owns its
// context — the bounded 2 s read is itself the assertion that the open
// did not return while the create was in flight, the one wait a caller
// cannot observe; the other deadlines are backstops a lost signal trips.
func TestRFC28Reconcile_TheOpenWaitsThroughAnInFlightSpareMake(t *testing.T) {
	f, cutAt := borrowShape(t)
	// All the makes the room allows: the headroom spare, its remake once
	// borrowed, and ENOSPC past them.
	f.FailFrom("create", "*spare.tmp", 3, 0)
	// The first create — the headroom spare the record's draw reaches
	// first — is parked in flight: the open's WaitReconcileDraw sits on
	// it, answering nothing.
	held := f.Seam.HoldFirst(t, "create", "*spare.tmp")

	done := make(chan error, 1)
	deadline := time.After(30 * time.Second)
	go func() { done <- f.TryReopen() }()
	select {
	case <-held.Reached():
	case <-deadline:
		t.Fatalf("the open never reached the spare create its draw waits on")
	}
	select {
	case err := <-done:
		t.Fatalf("the open returned %v while the spare's create was still in flight: the class wait answered a make in progress", err)
	case <-time.After(2 * time.Second):
	}
	held.Release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the open once the spare landed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("the open never returned once the spare's create was released")
	}
	st := f.J.Stats()
	if !st.Recovery.Owed {
		t.Fatalf("Stats.Recovery.Owed is false over the drawn record")
	}
	if len(st.Recovery.Ranges) != 1 || st.Recovery.Ranges[0].Start != cutAt {
		t.Fatalf("Stats.Recovery.Ranges = %+v, want the one counted range from the cut at %d", st.Recovery.Ranges, cutAt)
	}
	if all := reconcileRecords(t, f); len(all) != 1 {
		t.Fatalf("the directory holds %d reconcile records, want the one the drawn spare holds", len(all))
	}
}

// TestRFC28Reconcile_V6NeverServed is the first half of the row's own
// wording: v6 of a range written and sealed, then overwritten stable with
// v7 in a segment sealed with no catalog, and a bit flipped in v7's
// header — a stable write the range lost. The open's half holds here: the
// open succeeds, the segment reports damaged, Stats.Recovery names the
// range and the loss generation rose. The row's own assertion — that v6,
// the content v7 superseded, is never served as current — is the
// consumer's (RFC 8 section 2.5's start gate): the
// reconcile this open owes is recorded on disk and reported, and until
// the engine gates files on it, this check fails red naming the gap:
// the fail-open the withdrawal marker at the classing states.
func TestRFC28Reconcile_V6NeverServed(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	id := journaltest.File(0)
	v6 := writeSynced(t, f, 0, 0, 0, size)
	writeSynced(t, f, 0, 0, 0, size) // v7: the stable overwrite, superseding v6
	other := writeSynced(t, f, 1, 1, 0, 64<<10)
	syncFiles(t, f.Share(0), id)
	v7Loc := entryAt(t, f, id, 0).Location

	// v7's segment is the stream's active one: shutdown leaves it sealed
	// full with a footer, so the flip below takes the trailer instead —
	// with the catalog gone, v7's rotted header is a range nothing names.
	// The flips read the bytes through the seam's live view, so they must
	// happen after the crash's view reset: Shutdown alone leaves the old
	// view's caches in place. The order is crash-first, flip-afterwards.
	f.Shutdown()
	if err := f.TryCrash(); err != nil {
		t.Fatalf("crash before the flips: %v", err)
	}
	flipAt(t, f, segmentName(v7Loc.Segment), v7Loc.Offset+raw.RecordLengthOffset)
	flipBit(t, f, segmentName(v7Loc.Segment), int64(len(durable(t, f, segmentName(v7Loc.Segment))))-raw.TrailerSize, 0)
	// The flips are the operator's edit the journal never sees: reopen
	// over them.
	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over the flipped image: %v", err)
	}

	// The open half: the range counts and the journal opens — the
	// withdrawal the earlier refusal promised.
	st := f.J.Stats()
	// The rotted v7's range: it starts at v7's slot and runs from there to
	// the next verifying header or the segment's end — whichever the
	// retained-extent fold holds behind it. The identity the row pins is
	// the start: the counted range is v7's, not v6's or any other's.
	if n := len(st.Recovery.Ranges); n != 1 || st.Recovery.Ranges[0].Segment != v7Loc.Segment || st.Recovery.Ranges[0].Start != v7Loc.Offset || st.Recovery.Ranges[0].End <= v7Loc.Offset {
		t.Fatalf("Stats.Recovery.Ranges = %+v, want the one range of segment %d from v7's slot %d counted", st.Recovery.Ranges, v7Loc.Segment, v7Loc.Offset)
	}
	if !st.Recovery.Owed {
		t.Fatalf("Stats.Recovery.Owed is false over a counted range: the reconcile the open appended is owed")
	}
	if st.LossGeneration != 1 {
		t.Fatalf("LossGeneration = %d over one counted range whose offloaded bit is unknown, want exactly the 1 raise the counting makes", st.LossGeneration)
	}

	// The row's own assertion: v6, the content the lost v7 superseded, is
	// never served as current. RED until the engine runs the reconcile at
	// start: nothing in this package gates a read on the debt, so v6's extent
	// reads back until that reconcile drops it.
	read := make([]byte, size)
	_, _, _, _, rerr := f.Share(0).ReadAt(t.Context(), id, 0, read)
	if rerr != nil {
		t.Fatalf("the read after the open: %v", rerr)
	}
	if bytes.Equal(read, v6.p) {
		t.Fatalf("the superseded v6 is served as current: the range the open counted lost the stable v7 overwrite, and nothing drops the older content until the engine runs the reconcile at start")
	}

	// The other stream reads: the damage stays in its own segment.
	wantBytes(t, f.Share(1), other.id, 0, other.p)
}

// TestRFC28Reconciled_ACountedRangeThroughReconciledNotCountedAgain holds
// the runtime half of RFC 28 §4.2 C's "a counted range is not counted
// again": an open that counts a range that names no record appends its
// reconcile record; Reconciled names that range — and only that range, in a
// per-range reconciled record of its own — then settles; once both records
// are durable the next open counts the range again no more, raises nothing
// and owes nothing. The partial-crash leg — only some of Reconciled's
// per-range records surviving — rides the same shape with a second range:
//
// ponytail: the two-range crash leg needs a second counted segment in the
// same journal whose per-range record a crash can take alone, which the
// single-stage truncate primitive here plants only with a second roll;
// build it in the crash-at-every-step sweep when the trace row owns one.
func TestRFC28Reconciled_ACountedRangeThroughReconciledNotCountedAgain(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	recs, s1 := fillSegment(t, f, 0, 0, size)
	id := journaltest.File(0)
	writeSynced(t, f, 1, 1, 0, 64<<10) // a file of another share, that the roll's successor names too
	syncFiles(t, f.Share(0), id)

	s2 := entryAt(t, f, id, int64(len(recs))*size).Location.Segment
	if s2 == s1 {
		t.Fatalf("the stack never rolled into a successor: the last record still lives in the first segment")
	}
	cut := len(recs) / 2
	cutLoc := entryAt(t, f, id, recs[cut].extent.Off).Location
	f.Shutdown()
	truncateSegment(t, f, segmentName(s1), cutLoc.Offset+raw.RecordHeaderSize+100)
	want := journal.NamedRange{Segment: s1, Start: cutLoc.Offset, End: cutLoc.Offset + raw.RecordHeaderSize + 100}

	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over a range that names no record: %v", err)
	}
	if s := f.J.Stats(); !slices.Contains(s.Recovery.Ranges, want) {
		t.Fatalf("the open counted no range: Stats.Recovery.Ranges = %+v, want %+v", s.Recovery.Ranges, want)
	}
	// The engine's walk drops the content metadata proves superseded, then
	// calls the journal's own Reconciled: the per-range record names the
	// counted range, and the settle follows.
	h, err := f.J.Share(journal.ShareTag(1), 0, journal.Version{})
	if err != nil {
		t.Fatalf("Share: %v", err)
	}
	defer func() { _ = h.Close() }()
	if terr := h.DropOlder(context.Background(), id, journal.Extent{Off: 0, Len: 1 << 20}, journal.Version{Counter: 1 << 40}); terr != nil {
		t.Fatalf("DropOlder over the counted range's files: %v", terr)
	}
	if rerr := f.J.Reconciled(context.Background()); rerr != nil {
		t.Fatalf("Reconciled: %v", rerr)
	}
	// The per-range reconciled record is on disk, naming exactly the
	// counted range.
	perRange := false
	for _, b := range reconciledRecords(t, f) {
		if journal.SegmentID(b.Segment) == want.Segment && b.Start == uint32(want.Start) && b.End == uint32(want.End) {
			perRange = true
		}
	}
	if !perRange {
		t.Fatalf("no reconciled record names the counted range %+v: %+v", want, reconciledRecords(t, f))
	}
	// The next open owes nothing and counts the range again no more.
	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over the settled debt: %v", err)
	}
	s := f.J.Stats()
	if slices.Contains(s.Recovery.Ranges, want) {
		t.Fatalf("the reopen re-counted the range %+v a reconciled record names", want)
	}
	if s.Recovery.Owed {
		t.Fatal("the reopen owes the reconcile over a durable settling record")
	}
	if rerr := f.J.Reconciled(context.Background()); rerr != nil {
		t.Fatalf("Reconciled of the reopened, settled journal: %v", rerr)
	}
}
func reconciledRecords(t *testing.T, f *journaltest.Fixture) []raw.ReconciledBody {
	t.Helper()
	var out []raw.ReconciledBody
	for _, name := range names(t, f) {
		b := liveBytes(t, f, name)
		for off := int64(raw.SegmentHeaderSize); off+raw.RecordHeaderSize <= int64(len(b)); {
			h, ok := rawParseReconcile(t, f, b[off:off+raw.RecordHeaderSize])
			if !ok {
				off += 8
				continue
			}
			if h.Kind == 16 {
				body := b[off+raw.RecordHeaderSize : off+raw.RecordHeaderSize+16]
				out = append(out, raw.ReconciledBody{
					Segment: binary.LittleEndian.Uint64(body[0:8]),
					Start:   binary.LittleEndian.Uint32(body[8:12]),
					End:     binary.LittleEndian.Uint32(body[12:16]),
				})
			}
			off += reconcileRecordSize
		}
	}
	return out
}

// TestRFC28Reconciled_ACrashKeepingSomePerRangeRecordsCountsTheRestAgain
// holds the partial-crash clause: a crash that keeps only some of
// Reconciled's per-range records leaves the ranges they name counted again
// no more, and the rest counted again by the next open, which owes the
// reconcile for exactly them (RFC 28 §4.2 C). The state is planted the way
// the crash leaves it — a reconciled record naming one counted range, a
// second range whose record never landed — for the discrimination the
// reopen makes is the clause's whole word.
func TestRFC28Reconciled_ACrashKeepingSomePerRangeRecordsCountsTheRestAgain(t *testing.T) {
	f := journaltest.New(t)
	const size = 64 << 10
	// Two shares' streams, each with a truncated sealed predecessor: two
	// counted ranges, one directory.
	rc0, s0 := fillSegment(t, f, 0, 0, size)
	id0 := journaltest.File(0)
	rc1, s1 := fillSegment(t, f, 1, 1, size)
	id1 := journaltest.File(1)
	syncFiles(t, f.Share(0), id0)
	syncFiles(t, f.Share(1), id1)
	cut0 := entryAt(t, f, id0, rc0[len(rc0)/2].extent.Off).Location
	cut1 := entryAt(t, f, id1, rc1[len(rc1)/2].extent.Off).Location
	f.Shutdown()
	truncateSegment(t, f, segmentName(s0), cut0.Offset+raw.RecordHeaderSize+100)
	truncateSegment(t, f, segmentName(s1), cut1.Offset+raw.RecordHeaderSize+100)
	namesake0 := journal.NamedRange{Segment: s0, Start: cut0.Offset, End: cut0.Offset + raw.RecordHeaderSize + 100}
	namesake1 := journal.NamedRange{Segment: s1, Start: cut1.Offset, End: cut1.Offset + raw.RecordHeaderSize + 100}

	// The partial persistence the crash kept: s0's per-range record
	// landed and survived; s1's never did. It is planted in a sealed
	// segment of its own — a write holding it from retirement, the shape
	// the followed-pair row plants — so the open reads the record the
	// same way it reads one a Reconciled crashed after syncing.
	host := newestID(t, f) + 1
	plant := raw.SegmentHeader{Identity: f.ID(), ID: uint64(host)}.Bytes()
	write := raw.Record{
		Kind: 1, Seq: 88, Identity: f.ID(), Segment: uint64(host),
		FileID: id0.Bytes(), Offset: 3 << 20, Length: 32, Tag: 0,
		Version: raw.Version{Counter: 900},
		Write:   &raw.WriteBody{MTime: 1, Payload: make([]byte, 32)},
	}
	survived := raw.Record{
		Kind: 16, Seq: 90, Identity: f.ID(), Segment: uint64(host),
		FileID: [16]byte{}, Offset: 0, Length: 0, Tag: 0,
		// The per-range record that survived, naming the first range
		// exactly. The record carries no tag and no file, as a
		// reconciled record's own encoding does — a planted tag pins its
		// segment's liveness against the row's final Close; tagless is
		// the on-disk truth.
		Reconciled: &raw.ReconciledBody{Segment: uint64(s0), Start: uint32(namesake0.Start), End: uint32(namesake0.End)},
	}
	var entries [][raw.CatalogEntrySize]byte
	for _, r := range []raw.Record{write, survived} {
		r.RecordOffset = uint32(len(plant))
		entries = append(entries, raw.Entry{
			FileID: r.FileID, Offset: r.Offset, RecordOffset: r.RecordOffset,
			Length: r.Length, Seq: r.Seq, Version: r.Version, Kind: r.Kind, Tag: r.Tag,
		}.Bytes())
		plant = append(plant, r.Bytes()...)
	}
	marker := len(plant)
	plant = append(plant, raw.SealMarker{Identity: f.ID(), Segment: uint64(host), Offset: uint64(marker)}.Bytes()...)
	for _, e := range entries {
		plant = append(plant, e[:]...)
	}
	plant = append(plant, raw.Trailer(1, uint64(marker+raw.SealMarkerSize), entries...)...)
	created, cerr := f.Seam.Create(segmentName(host))
	if cerr != nil {
		t.Fatalf("create the planted segment: %v", cerr)
	}
	if _, werr := created.WriteAt(plant, 0); werr != nil {
		t.Fatalf("write the planted segment: %v", werr)
	}
	if err := errors.Join(created.Sync(), created.Close(), f.Seam.SyncDir()); err != nil {
		t.Fatalf("durable the planted segment: %v", err)
	}

	// The reopen over the partial state: the planted record's range is
	// counted again no more, the other is counted and owed.
	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over the partial per-range state: %v", err)
	}
	st := f.J.Stats()
	if !st.Recovery.Owed {
		t.Fatal("the reopen owes no reconcile, want the range whose record the crash lost")
	}
	if slices.Contains(st.Recovery.Ranges, namesake0) {
		t.Fatalf("the reopen counted the range %+v a surviving per-range record names", namesake0)
	}
	if !slices.Contains(st.Recovery.Ranges, namesake1) {
		t.Fatalf("the open did not count the range %+v whose record the crash lost, want it counted again: %v", namesake1, st.Recovery.Ranges)
	}
	// The settle names the one range standing, and the next open owes
	// nothing and counts neither again.
	h, err := f.J.Share(journal.ShareTag(1), 0, journal.Version{})
	if err != nil {
		t.Fatalf("Share: %v", err)
	}
	defer func() { _ = h.Close() }()
	if rerr := f.J.Reconciled(context.Background()); rerr != nil {
		t.Fatalf("Reconciled over the one standing range: %v", rerr)
	}
	perRange := false
	for _, r := range reconciledRecords(t, f) {
		if journal.SegmentID(r.Segment) == namesake1.Segment && r.Start == uint32(namesake1.Start) && r.End == uint32(namesake1.End) {
			perRange = true
		}
	}
	if !perRange {
		t.Fatalf("no reconciled record names the re-counted range %+v: %+v", namesake1, reconciledRecords(t, f))
	}
	if err := f.TryReopen(); err != nil {
		t.Fatalf("reopen over the settled debt: %v", err)
	}
	st2 := f.J.Stats()
	if st2.Recovery.Owed {
		t.Fatal("the reopen still owes the reconcile over a durable settling record")
	}
	if slices.Contains(st2.Recovery.Ranges, namesake0) || slices.Contains(st2.Recovery.Ranges, namesake1) {
		t.Fatalf("the settled reopen counted a range again: %v", st2.Recovery.Ranges)
	}
}
