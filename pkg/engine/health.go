package engine

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cubbit/dittofs/pkg/health"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/workqueue"
)

// conditionJournalLost is RFC 25 §3.9's condition for a journal found
// missing or foreign: unhealthy, until an operator acknowledges the loss.
const conditionJournalLost = "journal_lost"

// conditionJournalUnsuitable is RFC 25 §3.9's condition for a journal whose
// open the platform profile refuses, or whose retried open failed: its shares
// stay unattached until an open succeeds (RFC 8 §2.5).
const conditionJournalUnsuitable = "journal_unsuitable"

// conditionJournalOpenRefused is the condition RFC 25 §3.9 registers as
// journal_open_refused: unhealthy, scoped to the journal, paged at 15 min. It
// is raised for a journal whose open the journal itself refuses at recovery
// for a cause a retry can clear, such as a record its recovery cannot copy
// out of a segment it ends. Its shares stay unattached and the open is retried every 30 s
// (RFC 8 §2.5); a record kind the journal cannot build fails Start instead
// and raises no condition.
const conditionJournalOpenRefused = "journal_open_refused"

// conditionJournalRangeUnreadable is RFC 25 §3.9's condition for a journal
// some of whose bytes no bounded read completed: its shares stay unattached
// and the open is retried (RFC 8 §2.5).
const conditionJournalRangeUnreadable = "journal_range_unreadable"

// conditionJournalUnreconciled is RFC 25 §3.9's condition for a journal
// whose debt the start could not settle or only metadata can judge: its
// shares are not served until that reconcile runs (RFC 8 §2.5).
const conditionJournalUnreconciled = "journal_unreconciled"

// conditionJournalReadOnly is RFC 8 §11.1's condition for a journal turned
// read-only: it refuses writes and serves reads.
const conditionJournalReadOnly = "journal_read_only"

// conditionJournalSparesUnready is the condition for a journal whose spare
// pool has not reached its targets because its latest make failed: the node
// stays starting until it does, and the condition names the error.
const conditionJournalSparesUnready = "journal_spares_unready"

// readOnlyCondition is journal_read_only for the journal id of device dir in
// state ro, and whether ro is read-only. It names the check the journal's
// probe found failing, which keeps the state, or else the error that entered
// it.
func readOnlyCondition(ro journal.ReadOnlyState, dir string, id journal.JournalID) (Condition, bool) {
	if !ro.ReadOnly {
		return Condition{}, false
	}
	cause := ro.Err
	if ro.Check != nil {
		cause = ro.Check
	}
	return Condition{
		Name:    conditionJournalReadOnly,
		Subject: Subject{Scope: ScopeJournal, ID: hex.EncodeToString(id[:]), Name: dir},
		Cause:   cause,
		Detail:  "the journal refuses writes until it is reopened; reads are served",
	}, true
}

// maxUnreadSample is how many unread ranges one journal_range_unreadable
// condition lists at most (RFC 8 §11.1's proposal): a failing device can
// leave many ranges unread, so the condition counts them all and lists these.
const maxUnreadSample = 16

// unreadAt is one unread range a condition lists, and its file where the
// journal knows it: all-zero means unknown, as the unread set reads it.
type unreadAt struct {
	journal.SegmentRange
	file journal.FileID
}

// unreadDetail is journal_range_unreadable's detail for total unread ranges
// of which sample lists the first, at most maxUnreadSample: the count, each
// listed range's segment and range and its file where known, how many it
// does not list, and then tail.
func unreadDetail(sample []unreadAt, total int, tail string) string {
	parts := make([]string, len(sample))
	for i, r := range sample {
		// A range a failed read marked carries no length: the read learned none.
		at := fmt.Sprintf("segment %d at %d", r.Segment, r.Off)
		if r.Len > 0 {
			at += fmt.Sprintf(" for %d bytes", r.Len)
		}
		// decision: the full file id is shown, as the engine's read errors
		// already carry it, so an operator can match it to the file's
		// metadata. Withdraw it if health reaches a viewer who may not learn
		// file ids.
		if r.file != (journal.FileID{}) {
			at += fmt.Sprintf(", file %v", entity.FileID(r.file.Bytes()))
		}
		parts[i] = at
	}
	noun := "range"
	if total > 1 {
		noun = "ranges"
	}
	detail := fmt.Sprintf("%d unread %s: %s", total, noun, strings.Join(parts, "; "))
	if more := total - len(sample); more > 0 {
		detail += fmt.Sprintf("; %d more not listed", more)
	}
	return detail + "; " + tail
}

// unreadRangesCondition is journal_range_unreadable for the unread ranges a
// serving journal reports in segs, for the journal id of device dir, and
// whether any is reported: one condition for the journal, counting the
// ranges and listing the first maxUnreadSample in the report's order, which
// is by segment and then offset. It clears once the journal stops reporting
// every range: a read, its 60 s re-read or an acknowledgement.
func unreadRangesCondition(segs []journal.SegmentInfo, dir string, id journal.JournalID) (Condition, bool) {
	var sample []unreadAt
	total := 0
	for _, s := range segs {
		for i, r := range s.UnreadRanges {
			total++
			if len(sample) == maxUnreadSample {
				continue
			}
			r.Segment = s.ID
			u := unreadAt{SegmentRange: r}
			if i < len(s.UnreadFiles) { // defensive: the journal gives one file per range
				u.file = s.UnreadFiles[i]
			}
			sample = append(sample, u)
		}
	}
	if total == 0 {
		return Condition{}, false
	}
	return Condition{
		Name:    conditionJournalRangeUnreadable,
		Subject: Subject{Scope: ScopeJournal, ID: hex.EncodeToString(id[:]), Name: dir},
		Cause:   journal.ErrUnreadable,
		Detail:  unreadDetail(sample, total, "reads of the files they hold fail until each reads or is acknowledged"),
	}, true
}

// unreadReraiseWindow is how long a cleared journal_range_unreadable keeps
// its first raise time: reported again within it, the condition is raised as
// of that time, so a device that fails 14 min, heals 16 min and fails again
// pages on its second failure.
const unreadReraiseWindow = time.Hour

// raiseTimes remembers when each journal's journal_range_unreadable was first
// raised and, once no Stats holds it, when it cleared.
//
// decision: the times live in memory only, so a restart forgets them: a
// condition standing across a restart is raised anew at the first Stats after
// it, so its page comes late by as long as it had already stood, and on a
// node restarting more often than the 15 min page delay a standing condition
// never pages. Overturned by a page missed across a restart, or a
// crash-looping node whose unread journal never paged, and then the times are
// kept in the store beside the journal's record.
//
// decision: the key is the condition's Subject.ID, so every builder of
// journal_range_unreadable sets it to the hex of the JournalID, as the open's
// refusal and the serving report both do; TestUnreadRaiseTimes holds the two
// to one key. A refusal of a device with no journal recorded keys on the zero
// id, so the condition the journal raises once it serves under its own id is
// raised anew. Overturned by Start serving more than one device, when two
// such refusals would share the zero key: key by device then.
type raiseTimes struct {
	mu sync.Mutex
	m  map[string]raised // by the condition's Subject.ID: the journal's id
}

// raised is one journal's first raise, as the wall time Since reports, and
// its clearing on the monotonic clock, while gone.
//
// ponytail: Since is wall time while the window is counted on the monotonic
// clock, so an evaluator paging on now minus Since pages early or late after
// the wall clock steps. Export the condition's age on the monotonic clock once
// an evaluator pages on Since.
type raised struct {
	at      time.Time
	cleared time.Duration
	gone    bool
}

// decision: a journal's clear time is when stamp first sees its condition
// gone, so the window is counted from the first Stats after the journal
// stopped reporting it, not from the read that ended it; the node reads Stats
// every second, so the error is about a second. Overturned by a journal that
// reports when each range left its report.
//
// stamp sets the Since of every journal_range_unreadable condition of
// journals, the open's refusal and the serving journal's report alike, to its
// journal's first raise: now for one not raised before, or cleared more than
// unreadReraiseWindow ago on the monotonic clock el. journals is every
// journal's conditions now, so a remembered journal absent from it is cleared
// at el, and forgotten once unreadReraiseWindow has passed since. The
// conditions are set in place: the caller's copy owns their slices.
func (r *raiseTimes) stamp(journals map[string]JournalStats, now time.Time, el time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]raised{}
	}
	var live map[string]bool
	for _, j := range journals {
		for i := range j.Conditions {
			c := &j.Conditions[i]
			if c.Name != conditionJournalRangeUnreadable {
				continue
			}
			if live == nil {
				live = map[string]bool{}
			}
			k := c.Subject.ID
			live[k] = true
			e, ok := r.m[k]
			if !ok || (e.gone && el-e.cleared > unreadReraiseWindow) {
				e.at = now
			}
			e.gone = false
			r.m[k] = e
			c.Since = e.at
		}
	}
	for k, e := range r.m {
		switch {
		case live[k]:
		case !e.gone:
			e.cleared, e.gone = el, true
			r.m[k] = e
		case el-e.cleared > unreadReraiseWindow:
			delete(r.m, k)
		}
	}
}

// sparesUnreadyCondition is journal_spares_unready for the journal id of
// device dir when its pool has not reached its targets and its latest make
// failed, and whether it is raised. It names the error, so an operator sees
// why the node stays starting.
func sparesUnreadyCondition(st journal.Stats, dir string, id journal.JournalID) (Condition, bool) {
	if st.SparesReady || st.SparesError == nil {
		return Condition{}, false
	}
	return Condition{
		Name:    conditionJournalSparesUnready,
		Subject: Subject{Scope: ScopeJournal, ID: hex.EncodeToString(id[:]), Name: dir},
		Cause:   st.SparesError,
		Detail:  "the journal's spare pool has not reached its targets; its latest make failed",
	}, true
}

// The engine raises the health package's conditions, so the node's evaluator
// reads them as they are.
type (
	Condition = health.Condition
	Subject   = health.Subject
	Scope     = health.Scope
)

const (
	ScopeJournal = health.ScopeJournal
	ScopeNode    = health.ScopeNode
	ScopeShare   = health.ScopeShare
)

// JournalStats is one device's journal, as Stats reports it.
type JournalStats struct {
	// ID is the journal's identity, as the store records it: the hex of
	// the ID is the journal_ series' journal label and the subject of its
	// conditions, one identity for both. Zero on a refusal that names no
	// journal it opened.
	ID journal.JournalID
	// Stats is the journal's own snapshot, one copy per Engine.Stats call.
	// nil when no journal is open behind this entry — a device refused at
	// Start or after Close — so no zero snapshot can read as healthy.
	Stats *journal.Stats
	// TagShares names the tag of every share attached to this journal, and
	// no other: only the engine knows which share holds a tag, and the
	// snapshot's Shares map, read through this map, is the one source of
	// every per-share figure.
	TagShares  map[journal.ShareTag]entity.ShareID
	Conditions []Condition
	// Work is the journal's work scheduler's figures, keyed by each source's
	// name as the engine registers it (offload, and removal, which holds no
	// entry while the journal's removal loop runs the removals, whose backlog
	// is RemovalsPending and OldestRemoval), and then by shard:
	// engine_queue_entries (Pending, Backoff and Running, by state),
	// engine_queue_oldest_pending_seconds,
	// engine_queue_last_done_timestamp_seconds,
	// engine_work_items_dropped_total (Dropped) and
	// engine_work_items_expired_total (Expired). Those two counters keep
	// the scheduler's own uint64. Of the series above, the node adapter
	// exports only engine_queue_entries so far.
	// Running counts entries in a run, not runs, so it is not
	// engine_work_runs_inflight: that series is Runs, the scheduler's count
	// of runs, which the node adapter does not export yet. Overdue is a
	// gauge of runs overdue now, which cannot feed
	// engine_work_runs_overdue_total (a run that returns between two reads
	// is missed): that series is OverdueRuns, the scheduler's count of the
	// runs that went overdue, which the node adapter does not export yet
	// either. WorkLimits is the limits each
	// source registered: their Total is engine_queue_entries_limit and
	// their Concurrency engine_work_runs_inflight_limit, which the node
	// adapter does not export yet.
	Work       map[string]map[entity.ShardID]workqueue.Stats
	WorkLimits map[string]workqueue.Limits
	// QueueEvents is engine_queue_events_total by its event label.
	QueueEvents map[string]int64
	// ReseedFilesRemaining is engine_reseed_files_remaining.
	ReseedFilesRemaining int64
}

// NodeStats is this node, as Stats reports it.
type NodeStats struct {
	Conditions []Condition
}

// ShareStats is one share, as Stats reports it. Device is the device a served
// share lives on, set only with Deps.JournalPerDevice. Device and Refused are
// set for a share refused at start, or refused by Bind over a journal that
// owes a reconcile: its device, and why; Refused alone for one the journal
// match placed on no device, at start or at a Bind.
type ShareStats struct {
	Device     string
	Refused    error
	Conditions []Condition
	// The share's offload figures, zero until offload records them:
	// DirtyBytes is engine_dirty_bytes, DrainBytesPerSecond
	// engine_drain_bytes_per_second, DrainTime engine_drain_seconds and
	// OldestUnoffloaded engine_unoffloaded_oldest_seconds. DrainTime at a zero
	// rate is as Stats's. The share's removal figures, read from its journal's
	// removal loop: RemovalsPending is engine_removals_pending and
	// OldestRemoval engine_removals_oldest_seconds.
	DirtyBytes          int64
	DrainBytesPerSecond float64
	DrainTime           time.Duration
	OldestUnoffloaded   time.Duration
	RemovalsPending     int64
	OldestRemoval       time.Duration
	// SpeculationInflightBytes is engine_speculation_inflight_bytes, the
	// share's speculative bytes in flight, and SpeculationInflightLimit
	// engine_speculation_inflight_bytes_limit, its speculation budget; both
	// zero for a share no flow is open on, which never speculates.
	SpeculationInflightBytes int64
	SpeculationInflightLimit int64
}

// WaitOffloaded returns once every byte written to the node before the call
// is offloaded; at ctx's end, an error naming the oldest file left and why
// (RFC 8 §11.4). Offload is not built, so it answers unbuilt.
func (e *Engine) WaitOffloaded(ctx context.Context) error {
	return errUnbuilt
}

// newStats is an empty Stats, its maps made.
func newStats() Stats {
	return Stats{
		Journals: map[string]JournalStats{},
		Shares:   map[entity.ShareID]ShareStats{},
	}
}

// clone is a copy of s that shares no map or slice with it, so a caller
// keeps what Stats returns. Each journal's maps are copied, the nested Work
// maps included, so a caller's edit never reaches the engine's record.
func (s Stats) clone() Stats {
	out := newStats()

	for dev, j := range s.Journals {
		j.Conditions = slices.Clone(j.Conditions)
		j.TagShares = maps.Clone(j.TagShares)
		j.WorkLimits = maps.Clone(j.WorkLimits)
		j.QueueEvents = maps.Clone(j.QueueEvents)
		if j.Work != nil {
			work := make(map[string]map[entity.ShardID]workqueue.Stats, len(j.Work))
			for src, shards := range j.Work {
				work[src] = maps.Clone(shards)
			}
			j.Work = work
		}
		out.Journals[dev] = j
	}

	for id, sh := range s.Shares {
		sh.Conditions = slices.Clone(sh.Conditions)
		out.Shares[id] = sh
	}

	return out
}

// The conditions the engine raises as it runs, beside those of start.
const (
	conditionExistenceCommitFailing = "existence_commit_failing"
	conditionRemovalStalled         = "removal_stalled"
	conditionJournalSyncFailed      = "journal_sync_failed"
	// conditionFileReplayHeld is a file a start skipped and holds: its reads
	// fail and its writes are taken, their existence commit waiting, until
	// its step 3 applies.
	conditionFileReplayHeld = "file_replay_held"
)

// syncFailedFor is how long journal_sync_failed stands after the latest
// failed window: the window leaves nothing to repair, only writes its
// clients resend.
const syncFailedFor = time.Hour

// errRemovalStalled is removal_stalled's cause.
var errRemovalStalled = fmt.Errorf("the removal failed %d times in a row", stallAfter)

// errSyncWindowFailed is journal_sync_failed's cause.
var errSyncWindowFailed = errors.New("a sync window failed and its unsynced writes were lost")

// condKey keys one raised condition: its name and what it is raised for.
type condKey struct {
	name string
	of   any
}

// journalSubject is the journal of device dir, which a condition raised as
// the engine runs is about, by its directory; Stats adds its identity.
func journalSubject(dir string) Subject {
	return Subject{Scope: ScopeJournal, Name: dir}
}

// raising is one raise of a condition, and what its lines carry beside it.
type raising struct {
	Condition
	level slog.Level    // the raise's line: Error for an unhealthy condition, Warn for a degraded one
	held  time.Duration // how long its cause had held before this raise
	lapse time.Duration // how long it stands after the latest raise; zero: until cleared
	// lines limits the lines of a condition that comes and goes to one raise a
	// minute, its clear with it, one still standing at the minute's end then
	// (RFC 25 §5.2); nil logs every one.
	lines *refusalLimiter
	attrs []any // more of what it names, as a file, on both lines
	// logged keeps it out of Stats, which derives the condition itself: it
	// is in the set for its lines alone.
	logged bool
}

// raisedCondition is a condition in the set. Its times are the clock's Elapsed.
type raisedCondition struct {
	raising
	at    time.Duration // when it was raised
	end   time.Duration // when it lapses; zero: never
	quiet bool          // its raise is not logged yet, so neither would its clear be
}

// conditionSet is the conditions the engine raises and clears as it runs.
// Its lock is taken last and held for no call but the log line of a raise or
// a clear, so the lines come in the order of the changes. A raise under a
// group commit's or a removal loop's lock waits on nothing else, and Stats,
// which takes only this one, waits on no content call.
type conditionSet struct {
	mu  sync.Mutex
	set map[condKey]raisedCondition
}

// raiseCondition raises r under k and logs it once: raised again while it
// stands, it takes r's cause and detail and logs nothing more (RFC 25 §3.4).
func (e *Engine) raiseCondition(k condKey, r raising) {
	s := &e.conds
	s.mu.Lock()
	defer s.mu.Unlock()
	now := e.d.Clock.Elapsed()
	e.lapseLocked(k, now)
	old, stands := s.set[k]
	n := raisedCondition{raising: r, at: now}
	if r.lapse != 0 {
		n.end = now + r.lapse
	}
	switch {
	case stands:
		n.at, n.quiet, n.held = old.at, old.quiet, old.held
		e.logLateLocked(&n, now)
	case r.lines == nil:
		e.logRaise(n, now, 0)
	default:
		logged, suppressed := r.lines.take(now)
		n.quiet = !logged
		if logged {
			e.logRaise(n, now, suppressed)
		}
	}
	if s.set == nil {
		s.set = map[condKey]raisedCondition{}
	}
	s.set[k] = n
}

// logRaise logs c's raise with how long its cause has held by now, and how
// many raises before it were not logged.
func (e *Engine) logRaise(c raisedCondition, now time.Duration, suppressed int64) {
	attrs := c.line(c.held + now - c.at)
	if suppressed > 0 {
		attrs = append(attrs, "suppressed", suppressed)
	}
	e.d.Logger.Log(context.Background(), c.level, c.Name, append(attrs, "detail", c.Detail)...)
}

// logLateLocked logs the raise of c, still standing, that its limit held back,
// once the limit lets a line through, so a condition that comes back within
// the minute and stays is logged. The caller holds the set's lock.
func (e *Engine) logLateLocked(c *raisedCondition, now time.Duration) {
	if !c.quiet || !c.lines.due(now) {
		return
	}
	_, suppressed := c.lines.take(now)
	c.quiet = false
	e.logRaise(*c, now, suppressed-1) // c's own raise was counted among them
}

// clearCondition clears what k holds, if anything, and logs it with how long
// it stood.
func (e *Engine) clearCondition(k condKey) {
	s := &e.conds
	s.mu.Lock()
	defer s.mu.Unlock()
	now := e.d.Clock.Elapsed()
	e.lapseLocked(k, now)
	if c, ok := s.set[k]; ok {
		e.clearLocked(k, c, now)
	}
}

// lapseLocked clears what k holds if it lapsed by now, as at its lapse; the
// caller holds the set's lock.
func (e *Engine) lapseLocked(k condKey, now time.Duration) {
	if c, ok := e.conds.set[k]; ok && c.end != 0 && now >= c.end {
		e.clearLocked(k, c, c.end)
	}
}

// clearLocked clears c, held by k, as of at; the caller holds the set's lock.
func (e *Engine) clearLocked(k condKey, c raisedCondition, at time.Duration) {
	delete(e.conds.set, k)
	if !c.quiet {
		e.d.Logger.Info(c.Name+" cleared", c.line(at-c.at)...)
	}
}

// line is what both of c's lines carry: the fields RFC 25 §3.4 names, and
// what else c names.
func (c raisedCondition) line(d time.Duration) []any {
	return append([]any{
		"condition", c.Name, "subject", cmp.Or(c.Subject.ID, c.Subject.Name), "cause", c.Cause, "duration", d,
	}, c.attrs...)
}

// conditions is the conditions standing now that Stats does not derive
// itself, those lapsed cleared and those whose raise waited for its limit
// logged.
func (e *Engine) conditions() []Condition {
	s := &e.conds
	s.mu.Lock()
	defer s.mu.Unlock()
	now := e.d.Clock.Elapsed()
	var out []Condition
	for k := range s.set {
		e.lapseLocked(k, now)
		c, ok := s.set[k]
		if !ok {
			continue
		}
		if c.quiet {
			e.logLateLocked(&c, now)
			s.set[k] = c
		}
		if !c.logged {
			out = append(out, c.Condition)
		}
	}
	slices.SortFunc(out, func(a, b Condition) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Subject.ID, b.Subject.ID), cmp.Compare(a.Detail, b.Detail))
	})
	return out
}
