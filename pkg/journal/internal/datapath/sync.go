package datapath

import (
	"context"
	"fmt"
	"github.com/cubbit/dittofs/internal/labsync"

	"github.com/cubbit/dittofs/pkg/journal/internal/core"
	"github.com/cubbit/dittofs/pkg/journal/internal/format"
	"github.com/cubbit/dittofs/pkg/journal/internal/segment"
)

// Sync returns once every record of the named files appended before the call
// is durable, through the durability layer's Sync, whose answers it returns as
// they are: the per-stream marks on success, a *core.SyncError for a failed
// window, reported once per file, ctx.Err() when ctx is done first,
// core.ErrClosed once the layer stopped.
//
// A done ctx is refused first, then a handle whose close began, then a file
// of another share, with core.ErrOtherShare naming both tags; a refusal syncs
// nothing, clears no file's mark and returns no marks, the files of this share
// it names included. No lock domain is held across the wait: the tag checks
// release the file index before it, and the file's append domain is never
// taken, since the layer's worker takes it to complete the sync. The call
// counts as in flight on the handle, so the handle's Close waits for it.
func (c *Core) Sync(ctx context.Context, s *Share, ids ...core.FileID) ([]core.SyncMark, error) {
	return c.sync(ctx, s, nil, ids...)
}

// sync is Sync with, per named file, the caller's own applied bound on the
// content half of the unread gate: applied maps a file to the version the
// caller's existence commit covered, and only an unread content record ABOVE
// that version gates — the rule Since's exact bound gives the same gate
// (contentUnread). The header-only half fails closed for every caller: a
// header-only record gates regardless of any bound, as it does publicly.
// The offer's own pass syncs through here with the capture's Through, so an
// unread content record the pass has tried and dropped fails no other part of
// it (RFC 28 section 3.3's offer rule); a nil applied is the public Sync,
// failing closed everywhere. Every other rule of Sync is this method's own.
func (c *Core) sync(ctx context.Context, s *Share, applied map[core.FileID]core.Version, ids ...core.FileID) ([]core.SyncMark, error) {
	var lt0 int64
	if labsync.On.Load() {
		lt0 = labsync.Now()
	}
	exit, err := beginCall(ctx, s)
	if err != nil {
		return nil, err
	}
	defer exit()
	for _, id := range ids {
		if err := c.checkTag(s, id); err != nil {
			return nil, err
		}
	}
	// A Sync naming a file with an unread header-only record fails with
	// ErrUnreadable and syncs nothing: committing the file past the record
	// could answer a write whose effect the record names, and the journal
	// never commits or offloads an unread file. The gate is retried first —
	// an unread record that reads and verifies is re-applied on the spot
	// (retryGatedUnread) — and a forget-shaped record gates the share tag
	// instead of a file.
	for _, id := range ids {
		if err := c.retryGatedUnread(ctx, id, s.Tag); err != nil {
			return nil, err
		}
		if c.unread.FilesUnread(id) || c.unread.TagsUnread(s.Tag) {
			return nil, fmt.Errorf("%w: file %x holds an unread record", core.ErrUnreadable, id.Bytes())
		}
		// An unread CONTENT record makes its file unread the same way (RFC 28
		// section 3.3): every Sync naming the file tries the record again, so
		// a file nothing reads is still retried, and fails while one a read
		// of the file would serve stays unread. A caller that hands its own
		// existence commit bounds the gate by it, the way Since's from does.
		var bound *core.Version
		if applied != nil {
			if v, ok := applied[id]; ok {
				bound = &v
			}
		}
		if gated, err := c.contentUnread(ctx, id, bound); err != nil {
			return nil, err
		} else if gated {
			return nil, fmt.Errorf("%w: file %x holds an unread record", core.ErrUnreadable, id.Bytes())
		}
	}
	// decision: a read-only journal adds no refusal of its own here; the
	// layer's answers are RFC 1's. A file whose header-only record the
	// transition undid fails every Sync with the bare ErrJournalReadOnly
	// (§5.4: "every Sync that waits on one fails"); a file with a write in a
	// failed window gets that failure once, as a SyncError wrapping the
	// refusal, and the Sync after it reports only what happened since (§5.3);
	// a file whose records were all synced before the transition, or a Sync
	// naming no file, answers nil with its marks, since nothing it waits on
	// was failed. The engine reads the bare refusal as "the removal was
	// undone" and retries a removal whose Sync answered nil, so a blanket
	// refusal here would fail removals the journal made durable. Overturned
	// if RFC 1 §5.4 comes to refuse every Sync on a read-only journal, which
	// would change the engine's undid contract with it.
	if lt0 != 0 {
		lt1 := labsync.Now()
		defer func() { labsync.Add("dpsync", "", lt0, lt1, labsync.Now()) }()
	}
	return c.dur.Sync(ctx, ids...)
}

// latestRecord returns the whole place of the file's newest record, its
// sequence number and its kind: Config.Latest, which a Sync that names a file
// holding nothing unsynced takes its mark from. The index keeps the newest
// content place it names per file (Index.Newest) but not the record's number,
// kind or length, so the content record's header is read through its stream,
// which the caller never holds and which no file's append domain is held
// across. A removal or another header-only record is not in the index; the
// liveness tracker's registration names it, and its place is returned unread,
// because a mark must cover the record even when the device lost it: the
// next open's marks gate is what proves the loss. A content header that does
// not read leaves the file unmarked rather than naming an older header-only
// record. Sequence numbers order one file's records by append order, since
// both the content and the removal draw theirs under the file's append
// domain, so a later sequence wins whatever ids the segments carry.
func (c *Core) latestRecord(id core.FileID) (segment.Location, core.Seq, format.Kind, bool) {
	var (
		best  segment.Location
		seq   core.Seq
		kind  format.Kind
		found bool
	)
	if at, ok := c.index.Newest(id); ok {
		bp := recordBufs.Get().(*[]byte)
		defer recordBufs.Put(bp)
		head := recordBuf(bp, format.RecordHeaderSize)
		if _, err := c.streams.For(id).ReadAt(at.Segment, head, int64(at.Offset)); err != nil {
			return segment.Location{}, 0, 0, false
		}
		h, err := format.DecodeRecordHeader(head, c.identity, at.Segment, int64(at.Offset))
		if err != nil {
			return segment.Location{}, 0, 0, false
		}
		best = segment.Location{Segment: at.Segment, Off: int64(at.Offset), Len: h.Size()}
		seq, kind, found = h.Seq, h.Kind, true
	}
	// The index names content alone. A removal or another header-only record
	// is the file's newest just as a write is, and its mark must cover the
	// segment it sits in, so the tracker's registration wins when its
	// sequence is later.
	if rec, live := c.liveness.Newest(id); live && (!found || rec.Seq > seq) {
		return rec.Loc, rec.Seq, rec.Kind, true
	}
	if !found {
		return segment.Location{}, 0, 0, false
	}
	return best, seq, kind, true
}
