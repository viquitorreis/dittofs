package recovery

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/cubbit/dittofs/pkg/journal/internal/core"
	"github.com/cubbit/dittofs/pkg/journal/internal/format"
)

// fateKind says what the open does with one segment's tail.
type fateKind uint8

const (
	fateIntact      fateKind = iota // could have been open at a crash; whole; the tail's proof owns it
	fateSealed                      // sealed, the seal proven: a successor names it, or a marker no successor names was proven on the device at this open
	fateSealToProve                 // sealed by a marker no successor names; re-proven on the device later
	fateTornTail                    // a torn tail from Offset; truncated there and sealed
	fateEnded                       // ended at Offset; truncated there and then emptied
)

// String names the fate as the rules above spell it.
func (k fateKind) String() string {
	switch k {
	case fateIntact:
		return "intact"
	case fateSealed:
		return "sealed"
	case fateSealToProve:
		return "seal-to-prove"
	case fateTornTail:
		return "torn-tail"
	case fateEnded:
		return "ended"
	}
	return "unknown"
}

// segmentFate is one segment's fate. Offset is the start of the torn tail to
// cut for fateTornTail and fateEnded: the end of the last verifying record,
// never below a synced-through a verifying header names. It is 0 for every
// other kind and for an ended segment with no tail to cut, so 0 means nothing
// to cut. The later phase that truncates must never truncate at 0: no record
// sits below the first record slot, where a cut would begin, so 0 is never a
// cut point and truncating there would empty the verified records.
type segmentFate struct {
	ID     core.SegmentID
	Kind   fateKind
	Offset int64
}

// corruptRecord is a record dropped as corrupt, with the synced flag
// recovery proved for it.
type corruptRecord struct {
	Segment core.SegmentID
	Drop    droppedRecord
}

// at is the offset of the record the drop names: the catalogue entry's where
// one named it, the scanned header's otherwise.
func (c corruptRecord) at() int64 {
	if c.Drop.Entry.RecordOffset != 0 {
		return c.Drop.Entry.RecordOffset
	}
	return c.Drop.Header.Offset
}

// tails is the classing's answer for every own and unverified-header segment.
type tails struct {
	// Fates holds one fate per segment, ascending by id.
	Fates []segmentFate
	// Damaged holds every segment the open reports damaged, ascending.
	// A torn tail, a torn slot nothing proves, an intact segment and a
	// torn header nothing proves are never in it.
	Damaged []core.SegmentID
	// Corrupt holds the corrupt drops, ascending by segment, then by the
	// offset of the record the drop names.
	Corrupt []corruptRecord

	// TornTails counts the torn tails the cut-and-seal phase truncated, one
	// per torn-tail fate whose cut it made durable. It is the count the
	// journal's torn_tails counter reads: set by the seal phase alone.
	TornTails int

	// Ranges holds the uncounted ranges that name no record — each a run of
	// refused bytes a seal, a successor, a sync or a mark proves whole,
	// whose catalog does not verify so no footer entry names the record it
	// held — that this open counts: the segment lies damaged, the loss
	// generation rises once for each, and the reconcile record the open
	// appends keeps the debt each one owes. A range a reconciled record on
	// disk names with exactly these bounds was counted by an earlier open
	// and never enters: no damage report, no raise, no reconcile for it.
	// The marker refusals — a mark's refused range, a lost synced tail —
	// count their own ranges here too while the refusal stands, for the
	// open that fails carries them in its error. Ascending by segment,
	// then start.
	Ranges []core.NamedRange
}

// isCounted answers whether a reconciled record on disk names exactly the
// range [start, end) of segment id as counted, so an open that finds the
// range again with the same bounds counts it again no more. Damage whose
// bounds differ — anywhere else in the segment, or a wider or narrower run
// over the same bytes — is a new range.
func isCounted(counted []core.NamedRange, id core.SegmentID, start, end int64) bool {
	for _, r := range counted {
		if r.Segment == id && r.Start == start && r.End == end {
			return true
		}
	}
	return false
}

// countRange folds one range that names no record into tl's answer, the one
// the open reads for its report, its raise and its reconcile: counted says
// whether a reconciled record on disk already named the range — such a one
// counts again no more and enters nowhere — and damaged grows by the segment
// so the open reports it.
func countRange(tl *tails, counted []core.NamedRange, id core.SegmentID, start, end int64) {
	if isCounted(counted, id, start, end) {
		return
	}
	if !slices.Contains(tl.Damaged, id) {
		tl.Damaged = append(tl.Damaged, id)
		slices.Sort(tl.Damaged)
	}
	r := core.NamedRange{Segment: id, Start: start, End: end}
	i, _ := slices.BinarySearchFunc(tl.Ranges, r, func(a, b core.NamedRange) int {
		if a.Segment != b.Segment {
			return cmp.Compare(a.Segment, b.Segment)
		}
		return cmp.Compare(a.Start, b.Start)
	})
	if i < len(tl.Ranges) && tl.Ranges[i] == r {
		return
	}
	tl.Ranges = slices.Insert(tl.Ranges, i, r)
}

// successorSet is every own segment another own segment names as its
// predecessor: a segment a verified header names was sealed before its
// successor was made, one no header names could have been open at a crash.
// An id naming itself names nothing, and a name with no segment on disk is
// ignored. The run builds it once and hands the one set to the rebuild and
// to the classing, so the two never disagree on who is named.
func successorSet(own []SegmentInfo) map[core.SegmentID]bool {
	named := make(map[core.SegmentID]bool, len(own))
	for _, s := range own {
		if p := s.Header.Predecessor; p != 0 && p != s.ID {
			named[p] = true
		}
	}
	return named
}

// unverifiedSet is the id of every segment whose header slot did not verify,
// the zero-header ones included.
func unverifiedSet(att Attached) map[core.SegmentID]bool {
	unverified := make(map[core.SegmentID]bool, len(att.Unverified)+len(att.ZeroHeader))
	for _, id := range slices.Concat(att.Unverified, att.ZeroHeader) {
		unverified[id] = true
	}
	return unverified
}

// classifyTails decides, for each scanned segment, whether each bad fact is
// a crash's tear or damage, and gives the segment its fate. It reads only
// the scans and the two sets the run built once, named and unverified, plus
// the open's reader for the probes it makes, and counts each range that
// names no record — the corruption a seal, a successor or a sync proved
// whole whose catalog does not verify — into the answer the open reports,
// raises for and owes its reconcile, save one a reconciled record on disk
// names with exactly the same bounds. The classing no longer fails the
// open when a range does: the open counts it and proceeds.
//
// An unnamed unverified-header segment in which no record header verifies
// anywhere and no seal marker does is a spare: it takes no fate or damage
// here, the spare phase owning it.
func classifyTails(rd *reader, identity core.JournalID, named, unverified map[core.SegmentID]bool, counted []core.NamedRange, scans []segmentScan) (tails, error) {
	// The refusal is the first one met, so the visit order is the segment
	// id's, never the listing order the rebuild answered in.
	scans = slices.Clone(scans)
	slices.SortStableFunc(scans, func(a, b segmentScan) int { return cmp.Compare(a.ID, b.ID) })

	var out tails
	for _, sc := range scans {
		id := sc.ID
		if sc.Gone {
			continue // its file answered gone: no fact of it exists to class
		}
		// decision: this skip ignores sc.Ranges, so a segment whose records all
		// rotted, its bytes not zero, goes silent too: no fate and no damage.
		// It holds because no verifying header anywhere means nothing on the
		// segment can be proven synced or reported, and the spare phase owns
		// its bytes. Overturned by a spare re-adoption rule that needs more
		// than the record-less test.
		// A spare: no record header verifies anywhere in the segment, no seal
		// marker does, and no successor names it, so nothing in it was ever
		// durable. Re-adopting it is the spares phase's, a step the run lists but does
		// not yet build, so until then nothing changes it; it has no fate here.
		if unverified[id] && !named[id] && !sc.Sealed && sc.VerifiedEnd == format.SegmentHeaderSize &&
			len(sc.Aside) == 0 && len(sc.Dropped) == 0 {
			continue
		}
		damaged, tornSlot, tail := false, false, false
		tailAt := sc.VerifiedEnd // where a torn tail starts: before any torn drop at it
		var footer format.Footer
		footerRead, footerOK := false, false
		var err error
		for _, r := range sc.Ranges {
			switch {
			case named[id] && !sc.Sealed && r.Off >= sc.RecordsEnd:
				// A named predecessor's tail: the missing end below judges it.
			case named[id] || sc.Sealed:
				// A segment already sealed holds no torn slot: a crash
				// cannot tear bytes below a seal, so a refused range in
				// it is corruption. One no successor names, or whose header
				// slot did not verify, was never offered its catalog, so its
				// footer is read here: the entries inside
				// the range are the records it held, each confined as a
				// corrupt drop. A range with no entry in it names no record.
				var confined []format.CatalogEntry
				if !named[id] || unverified[id] {
					if !footerRead {
						footer, footerOK, err = readFooter(rd, identity, sc)
						if err != nil {
							return tails{}, err
						}
						footerRead = true
					}
					if footerOK {
						for _, e := range footer.Entries {
							if e.RecordOffset >= r.Off && e.RecordOffset < r.End {
								confined = append(confined, e)
							}
						}
					}
				}
				if len(confined) == 0 {
					// decision: a range that names no record opens the
					// journal rather than refusing it. The reconcile it
					// owes is recorded on disk (this open's own reconcile
					// record) and reported in Stats.Recovery.Owed. The
					// engine serves no share of a journal that owes the
					// reconcile until it runs one (RFC 8 section 2.5), so
					// content a stable overwrite the range lost superseded
					// is not read as current. Withdrawn when the engine runs
					// the reconcile at start; the ceiling is the open
					// itself: the range is counted, its segment damaged, the loss
					// generation raised and the reconcile owed on disk, so
					// no later open loses the debt —
					// TestRFC28Reconcile_V6NeverServed pins the row red
					// over the fail-open.
					//
					// A refused run no footer entry covers: corruption a
					// seal, a successor or a sync proved whole (this arm)
					// whose catalog does not verify, so nothing names the
					// record it held — a range that names no record. Every
					// header that verifies inside the run still names its
					// record, so each of those becomes a corrupt drop the
					// classing's proof fold decides and the open's loss
					// records answer, and only the bytes no header covers
					// count as the range: they are the corruption that owes
					// the reconcile.
					drops, serr := sweepRangeHeaders(rd, identity, sc, r.Off, r.End)
					if serr != nil {
						return tails{}, serr
					}
					sc.Dropped = append(sc.Dropped, drops...)
					var covered [][2]int64
					for _, d := range drops {
						covered = append(covered, [2]int64{d.Header.Offset, d.Header.Offset + d.Header.Size()})
					}
					for _, u := range uncoveredSpans(r.Off, r.End, covered) {
						countRange(&out, counted, id, u[0], u[1])
					}
					continue
				}
				for _, e := range confined {
					// The same largest-value rule the catalogue read applies
					// to the entries it feeds: a number this journal never
					// issues refuses the open, never a corrupt drop.
					if nerr := checkNumbers(headerFromEntry(id, e)); nerr != nil {
						return tails{}, nerr
					}
					// The reconcile kinds enter the kinds pass with the rest:
					// a reconcile (15) is headerborne alone, and a
					// reconciled (16) confined here loses its body's range
					// to the corruption the seal or successor proved. The
					// corruption may or may not owe the debt after it: a
					// confined record is one corrupt drop beside the
					// others, and the debt stands only where an unsettled
					// reconcile record or an uncounted range says it does —
					// the safe direction either way.
					sc.Dropped = append(sc.Dropped, droppedRecord{
						Entry: e, Header: headerFromEntry(id, e), Synced: true,
						Err: fmt.Errorf("%w: segment %d: a record at %d the footer names has a refused header",
							core.ErrCorrupt, id, e.RecordOffset),
					})
				}
			case r.Off < sc.SyncedThrough:
				// A sync proved these bytes whole, whether or not the record
				// that names it verified whole itself: a clone target whose
				// body failed still counts its synced-through. A sync
				// proves the run and no catalog verifies the segment, so
				// the run is a range that names no record: the bytes are
				// corruption, counted and reported, while every header that
				// verifies inside the run gets its corrupt drop and a loss
				// record; what no header covers owes the reconcile.
				drops, serr := sweepRangeHeaders(rd, identity, sc, r.Off, r.End)
				if serr != nil {
					return tails{}, serr
				}
				sc.Dropped = append(sc.Dropped, drops...)
				var covered [][2]int64
				for _, d := range drops {
					covered = append(covered, [2]int64{d.Header.Offset, d.Header.Offset + d.Header.Size()})
				}
				// The opens-rather-than-refuses decision at the first
				// range arm above governs this arm too.
				for _, u := range uncoveredSpans(r.Off, r.End, covered) {
					countRange(&out, counted, id, u[0], u[1])
				}
			case r.Off >= sc.VerifiedEnd:
				tail = true // the torn tail, or a rotten seal marker nothing names
			default:
				// A slot a crash tore before any proof reached it: it
				// was never acknowledged, so it is never reported.
				tornSlot = true
			}
		}

		// A named predecessor was sealed before its successor was made, so
		// its seal marker must verify. One that does not is a missing end
		// the open refuses, unless the marker alone rotted.
		if named[id] && !sc.Sealed {
			exempt, err := markerAloneRotted(rd, sc)
			if err != nil {
				return tails{}, err
			}
			if !exempt {
				// The missing end: the successor proves the segment sealed,
				// so its marker was truncated away with everything past the
				// last record that verified, and records past it may be
				// gone. The whole missing end — from the last verifying
				// record's end to the file's end, the whole file where no
				// record survived — is one range that names no record,
				// counted whatever it holds, while each header inside it
				// that verifies still names its record and gets its own
				// corrupt drop and loss record.
				start := min(sc.RecordsEnd, sc.Size)
				if sc.Size <= format.SegmentHeaderSize || sc.RecordsEnd <= format.SegmentHeaderSize {
					start = 0
				}
				drops, serr := sweepRangeHeaders(rd, identity, sc, start, sc.Size)
				if serr != nil {
					return tails{}, serr
				}
				sc.Dropped = append(sc.Dropped, drops...)
				// The end is atomic, one range whatever verifying headers
				// sit in it, counted once with a refused run of the same
				// bounds: an empty end — the records reach the file's end —
				// adds nothing where the range arms above already counted
				// the segment's refused run, this open or an earlier one's
				// recorded per-range counts alike, and counts its own empty
				// bounds only where nothing else did, the vanished file a
				// truncation cut to nothing stands for. A record the cut
				// left a header of is named by that header and still gets
				// its corrupt drop, but the bytes past the last record
				// that verified are the gone ones the successor's seal
				// once covered, and no header inside the truncation can
				// bound what they held.
				//
				// decision: an empty end beside a counted range of the
				// same segment folds into the range, never standing as a
				// range of its own, for the end's zero bytes bracket the
				// run the count already spans — the reading of "counted
				// once with a refused run of the same bounds" the tiling
				// takes. Overturned by a damage shape whose empty end and
				// refused run must report apart.
				// The opens-rather-than-refuses decision at the first
				// range arm above governs this count too.
				if start < sc.Size || (!rangeIn(out.Ranges, id) && !rangeIn(counted, id)) {
					countRange(&out, counted, id, start, sc.Size)
				}
			}
			damaged = true
		}

		// The header slot of an unverified-header segment is damaged
		// where a proof covers it (a record's synced-through past it or a
		// seal marker after it) and torn where none does. A successor
		// naming the segment needs no leg of its own: an unsealed one
		// refused as a missing end above, an exempt one is damaged
		// there, and a sealed one falls to the marker's leg.
		tornHeader := false
		if unverified[id] {
			if sc.SyncedThrough >= format.SegmentHeaderSize || sc.Sealed {
				damaged = true
			} else {
				tornHeader = true
			}
		}

		// A dropped record the catalogue confined is already synced. A scanned
		// one is synced where a proof covers it, which makes it corrupt; below
		// the last verifying record without one it is a torn slot, and past
		// that record it is the torn tail. Neither is ever written or reported.
		for _, d := range sc.Dropped {
			switch {
			case d.Synced || sc.Sealed || named[id] || d.Header.Offset < sc.SyncedThrough:
				d.Synced = true
				damaged = true
				out.Corrupt = append(out.Corrupt, corruptRecord{Segment: id, Drop: d})
			case d.Header.Offset >= sc.VerifiedEnd:
				// The tail starts at VerifiedEnd, before the record, never
				// at it: the drop did not verify, so nothing below may reach.
				tail = true
			default:
				tornSlot = true
			}
		}
		// decision: only the newest segment of each stream has its
		// sync-proven payloads read at open (the kinds pass's fold,
		// confineRotten), so a record those reads find rotten reaches this
		// loop as a drop the fold proved synced and the corrupt arm takes
		// below; a record ending past the synced-through belongs to the
		// tail proof instead. Every other segment's payload is read by no
		// open phase, so its rot is caught by the read that serves the
		// record's extent, through the corrupt path that raises the loss
		// event and drops it, and stays unreported until something reads
		// it.
		if damaged {
			out.Damaged = append(out.Damaged, id)
		}

		// The cut never goes below a verifying record: VerifiedEnd is where
		// the last one that verified whole ends, and it is the tail's start
		// wherever one exists.
		//
		// Nor does it go below a synced-through a verifying header names: the
		// bytes under it were proven whole, and the last verifying record may
		// end below it when the records that named it are clone targets whose
		// body failed. No input reaches past the file — a tail's offset is
		// always at or past the synced-through and inside the segment — so
		// this needs no cap.
		tailAt = max(tailAt, sc.SyncedThrough)
		f := segmentFate{ID: id}
		switch {
		case named[id]:
			f.Kind = fateSealed
		case sc.Sealed:
			f.Kind = fateSealToProve
		case tornSlot || tornHeader:
			f.Kind = fateEnded
			if tail {
				f.Offset = tailAt
			}
		case tail:
			f.Kind, f.Offset = fateTornTail, tailAt
		default:
			f.Kind = fateIntact
		}
		out.Fates = append(out.Fates, f)
	}

	sortTails(&out)
	return out, nil
}

// unsealByProof re-answers one segment's verdicts the moment the marker
// proof judges its seal marker absent: the segment never sealed, so what
// the sealed classing raised on the seal's word alone comes back off it —
// the corrupt entries whose drops an unsealed classing answers a torn slot
// or a torn tail instead (a drop the catalogue confined, or one a sync
// covers, stays corrupt: those never were the seal's doing), and the
// damaged verdict that hung on the corrupt ones with them. The fate is the
// one an unsealed classing draws: the segment ended where a torn slot or a
// torn header answers, the tail otherwise, its cut at the end of the last
// record that verified — never past it at the sealed area's end, where the
// absent marker left nothing but the seal's own claim.
//
// The drops that leave Corrupt answer their place exactly as the classing's
// own switch answers them, judged on the placement each corrupt entry
// names, over the scan's own copy of the drop — the one with the Synced the
// decode left on it, for the classing's copy in the corrupt entry sets
// every one. A torn slot below the last verifying record ends the segment
// as the loss record's own body failing to read would have had the
// journal never sealed; the tail the unsealed one draws always exists, for
// the seal slot itself is one once its marker goes.
func unsealByProof(tl *tails, fate *segmentFate, sc *segmentScan, unverified map[core.SegmentID]bool) {
	// The corrupt entry set: keep what an unsealed classing corrupts — a
	// drop the catalogue confined names no scanned header, and stays; one
	// a scan's own Synced or a synced-through covering it names stays; the
	// rest answer their place and leave.
	syncedAt := make(map[int64]bool, len(sc.Dropped))
	for _, d := range sc.Dropped {
		if d.Synced || d.Header.Offset < sc.SyncedThrough {
			syncedAt[d.Header.Offset] = true
		}
	}
	damaged := unverified[sc.ID] && sc.SyncedThrough >= format.SegmentHeaderSize
	tornSlot := false
	out := tl.Corrupt[:0]
	for _, c := range tl.Corrupt {
		if c.Segment != sc.ID {
			out = append(out, c)
			continue
		}
		if c.Drop.Entry.RecordOffset != 0 || syncedAt[c.Drop.Header.Offset] {
			damaged = true
			out = append(out, c)
			continue
		}
		if c.Drop.Header.Offset < sc.VerifiedEnd {
			tornSlot = true
		}
	}
	tl.Corrupt = out
	if damaged {
		if !slices.Contains(tl.Damaged, sc.ID) {
			tl.Damaged = append(tl.Damaged, sc.ID)
			slices.Sort(tl.Damaged)
		}
	} else {
		tl.Damaged = slices.DeleteFunc(tl.Damaged, func(id core.SegmentID) bool { return id == sc.ID })
	}
	// The unsealed fate: a torn header, or a torn slot below the last
	// verifying record, ends the segment as the classing's own switch
	// would; the seal slot alone makes the tail otherwise, drawn at the
	// same floor the classing draws one at, clamped to the file's size as
	// the flow's own cut rule clamps.
	tailAt := min(max(sc.VerifiedEnd, sc.SyncedThrough), sc.Size)
	if tornSlot || (unverified[sc.ID] && sc.SyncedThrough < format.SegmentHeaderSize) {
		fate.Kind = fateEnded
	} else {
		fate.Kind = fateTornTail
	}
	fate.Offset = tailAt
}

// sweepWindow is the bytes one refill of the range sweep's window reads, the
// same figure the format's own scan window takes.
const sweepWindow = 1 << 20

// sweepRangeHeaders reads the byte range [start, end) of segment sc at every
// record slot and hands back every record header that verifies there: a
// header the walk stepped over — its record overruns the file, the shape a
// truncation leaves — still names its record, so the classing gets it as a
// corrupt drop, with Synced unset for the proof fold to decide exactly as it
// decides a scanned drop. No header the walk attached sits inside a refused
// range, so what this returns is what the walk could not carry. A header
// whose numbers this journal never issues refuses the open, as the walk's
// own attachment of the same record would.
func sweepRangeHeaders(rd *reader, identity core.JournalID, sc segmentScan, start, end int64) ([]droppedRecord, error) {
	end = min(end, sc.Size)
	if start < format.SegmentHeaderSize {
		start = format.SegmentHeaderSize
	}
	start = (start + 7) &^ 7
	if start >= end {
		return nil, nil // an empty run: no slot to examine
	}
	var drops []droppedRecord
	// The window read: one page-read spans the sweep's slots, refilled as it
	// advances — the same shape scanSegment's window takes — so a refused
	// run a whole segment wide costs one read per window rather than one per
	// 8-byte slot. The bytes the window holds beyond the run's end are read,
	// never judged: the loop's bounds see them not.
	name := format.SegmentName(sc.ID)
	win := make([]byte, min(sweepWindow, int(end-start)))
	// The window's anchor: the offset the current refill began at, so a
	// slot at off decodes from win[off-base].
	base, wEnd := start, start
	for off := start; off+format.RecordHeaderSize <= end; off += 8 {
		// The window refills when the slot's whole header no longer fits
		// inside it — the format scan's own rule — so a header never decodes
		// from bytes past the window's read: the stale bytes of a shorter
		// tail read are re-read at their own slot, and the slice stays inside
		// the win's cap whatever the step jumped to.
		if off+format.RecordHeaderSize > wEnd {
			want := min(int64(len(win)), end-off)
			if want < format.RecordHeaderSize {
				return drops, nil
			}
			nRead, rerr := rd.ReadAt(name, win[:want], off)
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				if ranges := rd.Unreadable(); len(ranges) > 0 {
					return nil, &core.UnreadableRangesError{Ranges: ranges}
				}
				return nil, rerr
			}
			if nRead < format.RecordHeaderSize {
				return drops, nil
			}
			base = off
			wEnd = off + int64(nRead)
		}
		h, derr := format.DecodeRecordHeader(win[off-base:off-base+format.RecordHeaderSize], identity, sc.ID, off)
		switch {
		case derr == nil:
		case errors.Is(derr, format.ErrDamaged), errors.Is(derr, format.ErrForeign),
			errors.Is(derr, format.ErrWrongPlace):
			continue // no header verifies at this slot
		default:
			return nil, fmt.Errorf("%w: segment %d: the record at %d: %v", core.ErrUnknownFormat, sc.ID, off, derr)
		}
		if serr := checkNumbers(h); serr != nil {
			return nil, serr
		}
		drops = append(drops, droppedRecord{Header: h})
		// Past the record's whole slot — the sweep resumes behind it, never
		// inside a record it took.
		off = h.Offset + h.Size() - 8
	}
	return drops, nil
}

// uncoveredSpans answers the sub-spans of [off, end) that no covered span
// overlaps, ascending: covered holds discontiguous [start, end) pairs —
// the slots of records whose headers the sweep found verifying inside the
// refused range — and the bytes between them are what no record names.
// covered need not be sorted or disjoint; the fold is a single union pass.
func uncoveredSpans(off, end int64, covered [][2]int64) [][2]int64 {
	spans := make([][2]int64, 0, len(covered)+1)
	slices.SortFunc(covered, func(a, b [2]int64) int { return cmp.Compare(a[0], b[0]) })
	cursor := off
	for _, c := range covered {
		if c[0] > cursor {
			spans = append(spans, [2]int64{cursor, min(c[0], end)})
		}
		cursor = max(cursor, c[1])
		if cursor >= end {
			break
		}
	}
	if cursor < end {
		spans = append(spans, [2]int64{cursor, end})
	}
	return spans
}

// markerAloneRotted reports whether a named predecessor's missing seal marker
// is the only thing wrong with its end: every record before it verifies and
// its trailer verifies, naming a footer exactly past the marker's own slot.
// A read the bound did not clear refuses the open on the range it collected,
// never as a verdict on a trailer nobody read.
func markerAloneRotted(rd *reader, sc segmentScan) (bool, error) {
	footerOff, err := format.ReadTrailer(readerAt{rd: rd, name: format.SegmentName(sc.ID)}, sc.Size)
	switch {
	case err == nil:
		return footerOff == sc.RecordsEnd+format.SealMarkerSize, nil
	case errors.Is(err, format.ErrNoFooter):
		return false, nil
	case isContextErr(err):
		return false, err
	}
	if ranges := rd.Unreadable(); len(ranges) > 0 {
		return false, &core.UnreadableRangesError{Ranges: ranges}
	}
	return false, err
}

// readFooter reads the footer of a sealed segment no successor names: the
// footer and true when it verifies, false when it does not. A read the bound
// did not clear refuses the open on the range it collected, never as "no
// footer", exactly as markerAloneRotted's.
func readFooter(rd *reader, identity core.JournalID, sc segmentScan) (format.Footer, bool, error) {
	footer, err := format.ReadFooter(readerAt{rd: rd, name: format.SegmentName(sc.ID)}, sc.Size, identity, sc.ID)
	switch {
	case err == nil:
		return footer, true, nil
	case errors.Is(err, format.ErrNoFooter):
		return format.Footer{}, false, nil
	case isContextErr(err):
		return format.Footer{}, false, err
	}
	if ranges := rd.Unreadable(); len(ranges) > 0 {
		return format.Footer{}, false, &core.UnreadableRangesError{Ranges: ranges}
	}
	return format.Footer{}, false, err
}
