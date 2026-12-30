// Package engine is the engine: it orders every content operation of the
// shares this node serves across the journals, one per device, and block
// metadata. The filesystem service is its only caller of the content methods;
// the node calls the lifecycle and share methods.
//
// Every byte is held in the journal: nothing is offloaded.
package engine

import (
	"cmp"
	"container/list"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// errUnbuilt answers every call whose behaviour is not built yet.
//
// decision: an unbuilt call answers vfserr.ErrUnavailable, wrapped so a test
// tells it from an outage, rather than an error of the engine's own: the
// engine returns only vfserr's values, and a caller maps this one already.
// It holds while nothing composes the engine; every call is built, and this
// removed, before the filesystem service runs over it.
var errUnbuilt = fmt.Errorf("engine: not built: %w", vfserr.ErrUnavailable)

// Engine is the engine of one node.
type Engine struct {
	d        Deps
	settings atomic.Pointer[Settings]
	shares   atomic.Pointer[bindings] // the share table; swapped whole, read without a lock
	files    *files                   // per-file state
	instance [16]byte                 // the process instance, a verifier input
	reads    readSeries
	fence    *fence // the self-fence, which the store views record into
	lost     lostLog
	// fetches is engine_fetches_total{shape="chunks"}, fetchBlocks
	// {shape="block"}, and fetchBytes engine_fetch_bytes_total: the encoded
	// bytes of the chunks fetched, a whole block's encoded size.
	fetches, fetchBlocks, fetchBytes atomic.Int64
	reresolves                       atomic.Int64 // engine_reresolves_total
	spec                             speculator   // the read table and read-ahead
	fillSeries                       fillSeries   // engine_fills_total
	// filling holds every fill in flight, which Close shuts and joins. A gate
	// rather than a WaitGroup, so a fill arriving once Close has begun, from
	// a read Close's contract excludes, is refused rather than added under
	// the join.
	filling gate

	// mu is the lifecycle mutex: Bind takes it only to read and swap the
	// share table and the fields below, never across I/O, and no content call
	// takes it.
	mu       sync.Mutex
	journals []*versionLimit             // the journals open, at most one per device, in the order they opened
	placed   map[entity.ShareID]string   // the device each share lives on, as the last placement read it
	busy     map[entity.ShareID]struct{} // the shares with a lifecycle call in progress
	raised   map[entity.ShardID]struct{} // the shards whose incarnation this process raised
	starting bool                        // a Start runs: a lifecycle call answers ErrDelay
	started  bool                        // a Start succeeded
	health   Stats                       // the shares refused at start, except the match's in unmatched, and the conditions raised
	// salvageRefused is why the last Start refused Deps.SalvagePath, nil when
	// it took it: every stranded tag's export fails with it (RFC 1 §3). A
	// salvage round that checks the path again replaces it.
	salvageRefused error
	// stranded is each device's stranded tags not yet exported and
	// forgotten, which the salvage rounds work through.
	stranded map[string]map[journal.ShareTag]*strandedTag
	// salvageFS is the filesystem the salvage exports write through: the
	// os, or a test's recorder around it.
	salvageFS salvageFS

	// unmatched is each share the journal match refused, at Start, at a Bind
	// or at a retried open, with the refusal: held back until the next start,
	// and dropped by the share's removal. Stats reports it under
	// share_journal_unmatched.
	unmatched map[entity.ShareID]error

	conds conditionSet // the conditions raised as the engine runs
	// unreadRaised is when each journal's journal_range_unreadable was first
	// raised, kept past its clearing for unreadReraiseWindow.
	unreadRaised raiseTimes

	// closed is set under mu when Close begins: every call answers
	// ErrUnavailable from then on, and every publish checks it under mu. It
	// is atomic so a content call, which never takes mu, reads it.
	closed atomic.Bool
	// sparesReady latches SparesReady's first true answer.
	sparesReady atomic.Bool
	stopping    chan struct{} // closed once, when the first Close begins: it ends Unbind's wait for work
	closing     *closeRun     // the Close running, or the last one
	ended       chan struct{} // closed, and replaced, each time a lifecycle call ends
	opened      atomic.Uint64 // the bindings made so far, which Close undoes in reverse
	cloning     sync.WaitGroup

	// doneMu is held for a change of done only, never with an entry's lock
	// held, nor taken while it is held.
	doneMu  sync.Mutex
	done    *list.List // the done clones remembered (doneClone), oldest first
	doneCap int        // how many done holds at most: doneClones, a test's seam lowers it

	gcMu            sync.Mutex
	gcs             map[Journal]*groupCommit                        // each journal's group commit
	gcsClosed       bool                                            // the group commits were closed: none starts again
	conflictBound   atomic.Int64                                    // nanoseconds: see bounded
	splits          atomic.Int64                                    // engine_group_commit_splits_total
	stabilityPoints atomic.Int64                                    // engine_stability_points_total
	pendingApplied  atomic.Int64                                    // engine_pending_existence_ops: operations committed
	readOnlyLogged  sync.Map                                        // each device whose journal_read_only raise was logged: see noteReadOnly
	hooks           struct{ taken, drained atomic.Pointer[func()] } // a test's seams: after a batch's take and a drain's read of the ring
	beforeTake      atomic.Pointer[func()]                          // a test's seam: run before each take of a group commit's loop
	fullChecked     atomic.Pointer[func()]                          // a test's seam: run each time a group commit's loop judged journal_full's room
	fullJudging     atomic.Pointer[func()]                          // a test's seam: run between a judge's reads and its verdict
	removalArm      atomic.Pointer[func()]                          // a test's seam: run between the removal loop's read of the clock and its timer's arm
	afterRegister   func() error                                    // a test's hook: run once a clone's registrations are installed; an error stops the clone there
	awaiting        func()                                          // a test's hook: run by AwaitClones once it has read the clones it waits for

	// cloneMarker, a test's stand-in for the clone's rebuild, is called by
	// start step 3 for each clone marker the journal yields above a file's
	// applied version, with the share, the file, the marker's spec and its
	// version, in place of the rebuild. Nothing above the marker is applied.
	cloneMarker cloneMarkerFunc

	// seams are a test's hooks: each fires when that wait has to wait, and is
	// nil in production. refused cannot be a wrapper: it marks the engine's
	// own decision to block, taken after the journal call returned, and there
	// is no dependency call to wrap there.
	seams struct {
		joining  atomic.Pointer[func(what string)] // a join of Close, with what it waits for
		draining atomic.Pointer[func()]            // Close's wait for the lifecycle calls
		refused  atomic.Pointer[func()]            // a refused call about to wait for the raise
		passing  atomic.Pointer[func()]            // a share pass started, before its sync begins
		// dropping is asked once per write's event and once per age tick, by
		// the name Stats counts it under, and answers whether to lose it whole.
		dropping atomic.Pointer[func(event string) bool]
	}
	// refusals is engine_write_refusals_total, the writes answered as refused.
	refusals atomic.Int64
	// unknownLimits holds the limits with no row of the refusal table that
	// were logged, so each is logged once.
	unknownLimits sync.Map

	// unsuitable holds each device whose shares wait for a retried open
	// (RFC 8 §2.5): a Bind, Unbind or Drop that names a share of that device
	// answers retry-later. mu guards it.
	unsuitable map[string]bool

	// owed holds each device whose journal opened owing a metadata
	// reconcile: its every share is refused, and so is any a Bind brings
	// later. mu guards it.
	owed map[string]bool

	block   uint64 // the versions one raise of the version limit covers
	raising raises // the version limit raises running

	// uploadWorkers is the pass bound, in block targets, offloadDue reads
	// through journalStats.Workers.
	//
	// ponytail: a per-engine default, set at New; replace it with the
	// upload_workers setting once the node loads it into Settings, at no
	// migration, since nothing persists it.
	uploadWorkers int

	// passing is the share passes in flight, which Close cancels and joins.
	passing sharePasses

	// adds ends every add of a share to its journal's work queue: Close
	// cancels it as it begins, since it waits for the call that makes one.
	adds struct {
		ctx    context.Context
		cancel context.CancelFunc
	}

	// work is a test's hooks on the work queues.
	work workHooks
	// queueWaits times every post to a journal's work queue (area
	// work_queue), as each waits for its scheduler's lock.
	queueWaits lockWaits

	// workTotals, when set, is the total of each source of the work queues
	// built after, so a test can fill one with few files. Zero is the
	// production total.
	workTotals [workSources]int

	// retrying is the retried opens of the journals refused as unsuitable,
	// one per device (RFC 8 §2.5), and the salvage loop: the context Close
	// cancels, and the group that joins them.
	retrying struct {
		ctx    context.Context
		cancel context.CancelFunc
		wg     sync.WaitGroup
		// latest is the newest Share each Bind carried while the retry
		// waits, which it answered ErrDelay, so the late attach binds
		// what the node last asked for. Guarded by mu.
		latest map[entity.ShareID]Share
	}

	// unapplied is the files whose step 3 a start skipped for an unread or
	// undecodable record, held out of reads until a retry applies them.
	unapplied unappliedSet

	// cloneRemoval, a test's stand-in for the clone's rebuild, is called by
	// start step 4 for each clone removal not done the shard's
	// unfinished-removal index lists, with the share, the file and the
	// record, in place of the rebuild. Nothing is posted for the file.
	cloneRemoval cloneRemovalFunc
}

// New checks d and builds the engine. It takes no settings, opens nothing and
// starts no goroutine. A missing member of d is refused with an error naming
// it.
func New(d Deps) (*Engine, error) {
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"Node", d.Node == (entity.NodeID{})},
		{"Devices", len(d.Devices) == 0},
		{"Open", d.Open == nil},
		{"Existence", d.Existence == nil},
		{"Content", d.Content == nil},
		{"Lifecycle", d.Lifecycle == nil},
		{"Holds", d.Holds == nil},
		{"Clock", d.Clock == nil},
		{"Watch", d.Watch == nil},
		{"Logger", d.Logger == nil},
		{"Tracer", d.Tracer == nil},
	} {
		if m.missing {
			return nil, fmt.Errorf("engine: Deps.%s is missing", m.name)
		}
	}
	d.Logger = d.Logger.With("component", "engine")
	f := &fence{clock: d.Clock, logger: d.Logger, node: d.Node}
	d.Existence = fencedExistence{d.Existence, f}
	d.Content = fencedContent{d.Content, f}
	d.Lifecycle = fencedLifecycle{d.Lifecycle, f}
	e := &Engine{
		fence:      f,
		d:          d,
		files:      newFiles(d.Clock),
		done:       list.New(),
		doneCap:    doneClones,
		instance:   instanceID(),
		busy:       map[entity.ShareID]struct{}{},
		raised:     map[entity.ShardID]struct{}{},
		placed:     map[entity.ShareID]string{},
		unmatched:  map[entity.ShareID]error{},
		unsuitable: map[string]bool{},
		owed:       map[string]bool{},
		stranded:   map[string]map[journal.ShareTag]*strandedTag{},
		salvageFS:  osFS{},
		ended:      make(chan struct{}),
		stopping:   make(chan struct{}),
		block:      cmp.Or(d.VersionBlock, defaultVersionBlock),
	}
	e.uploadWorkers = defaultUploadWorkers
	e.spec.e = e
	if e.d.FreeSpace == nil {
		e.d.FreeSpace = freeSpace
	}
	e.conflictBound.Store(int64(time.Second))
	e.raising.ctx, e.raising.cancel = context.WithCancel(context.Background())
	e.retrying.ctx, e.retrying.cancel = context.WithCancel(context.Background())
	e.passing.ctx, e.passing.cancel = context.WithCancel(context.Background())
	e.adds.ctx, e.adds.cancel = context.WithCancel(context.Background())

	return e, nil
}

// Apply hands the engine its node-level settings: first before Start, then on
// every change. An invalid one is refused and the engine keeps its last.
//
// decision: the two orderings of the retry backoff, retry_min at most
// retry_max_pressure and retry_max_pressure at most retry_max, since
// pressure lowers the cap, are the only relations between settings checked;
// every other setting is checked alone. Check another once a reader needs
// it.
//
// New retry bounds reach every share's entries in the work queues before Apply
// returns.
func (e *Engine) Apply(s Settings) error {
	switch {
	case s.ExistenceAge <= 0:
		return fmt.Errorf("engine: existence_age %v is not positive", s.ExistenceAge)
	case s.GroupCommitMaxFiles <= 0:
		return fmt.Errorf("engine: group_commit.max_files %d is not positive", s.GroupCommitMaxFiles)
	case s.CloneMaxLen <= 0:
		return fmt.Errorf("engine: clone_max_len %d is not positive", s.CloneMaxLen)
	case s.OffloadRetryMin <= 0:
		return fmt.Errorf("engine: offload.retry_min %v is not positive", s.OffloadRetryMin)
	// With retry_min positive, the two orderings keep both caps positive.
	case s.OffloadRetryMin > s.OffloadRetryMaxPressure:
		return fmt.Errorf("engine: offload.retry_min %v is above offload.retry_max_pressure %v",
			s.OffloadRetryMin, s.OffloadRetryMaxPressure)
	case s.OffloadRetryMaxPressure > s.OffloadRetryMax:
		return fmt.Errorf("engine: offload.retry_max_pressure %v is above offload.retry_max %v",
			s.OffloadRetryMaxPressure, s.OffloadRetryMax)
	case s.RemovalRescan <= 0:
		return fmt.Errorf("engine: removal.rescan %v is not positive", s.RemovalRescan)
	case !fraction(s.RepackThreshold):
		return fmt.Errorf("engine: eviction.repack_threshold %v is not inside (0, 1)", s.RepackThreshold)
	case !fraction(s.EvictionTarget):
		return fmt.Errorf("engine: eviction occupancy target %v is not inside (0, 1)", s.EvictionTarget)
	case !fraction(s.FillLowWater):
		return fmt.Errorf("engine: fill low-water mark %v is not inside (0, 1)", s.FillLowWater)
	}
	e.settings.Store(&s)
	e.applyWork()

	return nil
}

// fraction reports whether f is inside (0, 1); NaN is not.
func fraction(f float64) bool { return f > 0 && f < 1 }

// errStarted refuses a Start while one runs or after one succeeded.
var errStarted = fmt.Errorf("engine: already started: %w", vfserr.ErrInvalid)

// errDevices refuses a Start over more than one journal device without
// per-device journals.
var errDevices = fmt.Errorf("engine: more than one journal device, and per-device journals are off: %w", errUnbuilt)

// Start runs the start steps over shares, each complete before the next, and
// serves the shares once they have all run (RFC 8 §2.5). A step that fails
// closes in reverse what earlier steps opened and returns its error, so the
// engine is serving or as built, and Start may run again. A share refused
// at step 1 does not fail Start: it is not attached, and Stats names it and
// its device. Each device's journal opens, and its shares attach, on their
// own: a device whose open is refused leaves the others serving, and is
// retried alone. Any other step's failure on one device fails Start.
//
// Once the shares are published, each journal's work queue is given its own
// and then started, so no work of a journal runs before all its shares are in
// (RFC 8 §6.1). A share the queue refuses is logged and stays served. A Close
// that cuts one of those adds short ends Start with errClosed over shares
// already published, which that Close closes.
//
// Start runs once: a second, or one while one runs, is refused.
func (e *Engine) Start(ctx context.Context, shares []Share) error {
	e.mu.Lock()

	if e.closed.Load() {
		e.mu.Unlock()

		return errClosed
	}

	if e.started || e.starting {
		e.mu.Unlock()

		return errStarted
	}

	e.starting = true
	e.mu.Unlock()

	// The salvage path is checked against every device at every start, before
	// serving, and a refusal is kept for the exports rather than failing Start
	// (RFC 1 §3, RFC 13 §2.2).
	//
	// ponytail: the check's stat and mount reads take no context, so a
	// salvage.path on a hung network mount holds Start until the mount
	// answers. Bound the check, a timeout counting as a refusal, once a node
	// is found salvaging onto one.
	salvage := e.checkSalvage()
	// decision: an unset path reads nothing and logs only at Debug, so a node
	// that sets no salvage.path, the default while offload is off, starts as
	// it did before the check. A set path is checked whatever offload's state.
	// Raise an unset path to Warn once offload is on and the bootstrap passes
	// salvage.path; each export reports it anyway.
	switch {
	case errors.Is(salvage, errSalvageUnset):
		e.d.Logger.Debug("salvage path unset")
	case salvage != nil:
		e.d.Logger.Warn("salvage path refused", "path", e.d.SalvagePath, "err", salvage)
	}

	os, p, err := e.start(ctx, shares)
	unplaced := p.refusals(e.d.Devices, shares)
	if err == nil {
		for i := range os {
			for id, sh := range os[i].stats.Shares {
				e.d.Logger.Warn(
					"share refused at start",
					"share", id, "device", sh.Device, "err", sh.Refused,
				)
			}

			// Each served share's binding takes its journal's group commit
			// once every start step succeeded, so a failed Start leaves none
			// running.
			for _, b := range os[i].table {
				if !b.removed {
					b.gc = e.groupCommitFor(b.j, b.vl.open)
				}
			}
		}

		for id, err := range unplaced {
			e.d.Logger.Warn("share refused at start", "share", id, "err", err)
		}
	}

	defer func() {
		e.mu.Lock()
		defer e.mu.Unlock()

		e.starting = false
		e.lifecycleEnded()
	}()

	if err != nil {
		return err
	}

	e.publishStart(os, p, shares, unplaced, salvage)

	// Outside the lifecycle mutex, as an add reads the journal's dirty files:
	// starting still holds every Bind off, and Close waits for it.
	for i := range os {
		if vl := os[i].journal; vl != nil {
			q := e.queueOf(vl.j)

			if !e.addShares(q, q.claim(), os[i].table) {
				err = errClosed
			}
		}
	}

	return err
}

// publishStart publishes what a Start whose steps all succeeded opened, and
// starts the retries and the salvage rounds it leaves behind.
func (e *Engine) publishStart(
	os []opened,
	p placement,
	shares []Share,
	unplaced map[entity.ShareID]error,
	salvage error,
) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for i := range os {
		e.publishOpened(&os[i])
	}

	e.placed = p.of

	maps.Copy(e.unmatched, unplaced)

	e.started = true
	e.salvageRefused = salvage

	held := p.held(e.d.Devices, "", shares)

	for _, o := range os {
		if o.unsuitable {
			mine, _ := p.on(e.d.Devices, o.dir, shares)
			e.retrying.wg.Add(1)

			go e.retryUnsuitable(o.dir, mine, held)
		}
	}

	// decision: the salvage rounds start once Start has published the
	// shares, so an export never holds back service (RFC 1 §3, RFC 8 §2.5
	// step 5): a stranded tag no share record names serves nothing, and its
	// bytes stay held until the export is done.
	if e.d.Salvage != nil {
		e.retrying.wg.Add(1)

		go e.salvageLoop()
	}
}

// publishOpened makes what start steps 1 to 5 left of one device the
// engine's: the shares served join the table, the journal joins its journals
// beside the other devices', the device's health replaces what it was, and the
// removals found are posted to their loops, as is the rebuild of each clone.
// It is Start's last step for each device and a late attach's, and the caller
// holds mu.
func (e *Engine) publishOpened(o *opened) {
	// Held before the table is published, so no read reaches a skipped file.
	e.holdUnapplied(o.unapplied)

	t := make(bindings, len(e.table())+len(o.table))
	maps.Copy(t, e.table())
	maps.Copy(t, o.table)
	e.shares.Store(&t)

	// The device's journal replaces any listed for it, in a new slice, as
	// Stats and SparesReady range over the old one outside mu.
	//
	// decision: the replaced journal is not closed, since none is listed
	// today: a device's open is retried only while it has none. Close it
	// here once a device can open a journal over one still listed.
	if o.journal != nil {
		js := make([]*versionLimit, 0, len(e.journals)+1)
		for _, vl := range e.journals {
			if vl.open.dir != o.dir {
				js = append(js, vl)
			}
		}
		e.journals = append(js, o.journal)
	}

	for _, id := range o.raised {
		e.raised[id] = struct{}{}
	}

	e.publishHealth(o)

	// A device's open strands its tags anew, so its list replaces the last.
	if o.journal != nil {
		m := map[journal.ShareTag]*strandedTag{}
		for _, tag := range o.stranded {
			m[tag] = &strandedTag{}
		}
		e.stranded[o.dir] = m
	}

	if o.owed {
		e.owed[o.dir] = true
	} else {
		delete(e.owed, o.dir)
	}

	// The removals are posted once the table is published, and run on other
	// goroutines, so Start never waits for a batch.
	for _, q := range o.removals {
		q.post()
	}

	if o.journal != nil {
		for _, b := range o.table {
			if !b.removed {
				b.gc.queue.index(b)
			}
		}
	}

	for _, run := range o.rebuilt {
		run()
	}
}

// start places the shares and runs the start steps for each device, closing
// in reverse what they opened when one fails, and returns what Start
// publishes for each device, with the placement it read.
func (e *Engine) start(ctx context.Context, shares []Share) ([]opened, placement, error) {
	var u undo

	// decision: without Deps.JournalPerDevice a node serves one device, as
	// before per-device journals, so a default node behaves as it did while
	// per-device journals are tested behind it. Drop the option once they
	// are on by default.
	if !e.d.JournalPerDevice && len(e.d.Devices) != 1 {
		return nil, placement{}, errDevices
	}

	p, err := e.place(ctx)
	if err != nil {
		return nil, p, err
	}

	var os []opened

	held := p.held(e.d.Devices, "", shares)

	for _, dir := range e.d.Devices {
		mine, tags := p.on(e.d.Devices, dir, shares)

		o, err := e.startOver(ctx, dir, p.ids[dir], mine, held, tags, p.tags, &u)
		if err != nil {
			for i := len(os) - 1; i >= 0; i-- {
				os[i].takeBack()
			}

			return nil, p, u.unwind(err)
		}

		os = append(os, o)
	}

	return os, p, nil
}

// startOver runs the start steps for device dir, whose journal the store
// records as id, over shares, the shares handed to the start that live there,
// and tags, the share records that do; all is every share record, and held
// the handed shares the placement holds back. What the steps open is pushed
// on u, which the caller unwinds when a step fails; a clone a failed step
// rebuilt is taken back first.
func (e *Engine) startOver(
	ctx context.Context,
	dir string,
	id journal.JournalID,
	shares []Share,
	held []heldShare,
	tags, all map[entity.ShareID]entity.TagRecord,
	u *undo,
) (opened, error) {
	o, err := e.openJournal(ctx, dir, id, shares, held, tags, all, u)
	if err != nil {
		return opened{}, err
	}

	if err := e.raiseAtStart(ctx, &o); err != nil {
		return opened{}, err
	}

	// From the replay on, a step can rebuild a clone onto the files, which
	// a later failure must take back before the journal is closed.
	fail := func(err error) (opened, error) {
		o.takeBack()
		return opened{}, err
	}

	if err := e.replay(ctx, &o); err != nil {
		return fail(err)
	}

	if err := e.collectRemovals(ctx, &o); err != nil {
		return fail(err)
	}

	if err := o.heldByClone(); err != nil {
		return fail(err)
	}

	if err := e.strandUnclaimed(&o); err != nil {
		return fail(err)
	}

	return o, nil
}

// Stats reports the engine's counters, its journals' figures and its
// conditions: before Start, none. The figures and a read-only journal's
// condition are read from the journal's own Stats on each call, so they are
// current and the condition clears once the journal takes writes again. It
// evaluates the self-fence, as a write's gate does.
//
// It is a read: of the engine's locks it takes only the lifecycle mutex,
// which no content call takes, the condition set's, which is held for no
// call but a condition's log line, each removal loop's, held for no run and no store call (a log
// write can make either of the last two wait), the unread raise times' and the group commits'
// table's, held for no call, and each work scheduler's, held for no Rebuild and no Run;
// it reads the share table and the counters without a lock and makes no I/O beyond each
// journal's Stats. While a journal counts a suspect segment it also walks the journal's
// segment listing, whose rows take each durability stream's mutex.
//
// ponytail: the walk lists every segment to find the suspect ones. Add a journal
// accessor that lists only the suspect segments' unread ranges once Stats shows in a
// profile of a journal with many segments.
func (e *Engine) Stats() Stats {
	e.mu.Lock()
	s := e.health.clone()
	js := e.journals
	// A match refusal replaces a device's for the same share, as Bind answers
	// it first.
	for id, err := range e.unmatched {
		sh := s.Shares[id]
		sh.Refused = err
		sh.Conditions = append(sh.Conditions, unmatchedCondition(id, err))
		s.Shares[id] = sh
	}
	failed := e.salvageFailures()
	e.mu.Unlock()

	table := e.table()
	conds := e.conditions()

	for _, j := range js {
		dir, id := j.open.dir, journal.JournalID(j.open.journal)
		js := s.Journals[dir]
		js.ID = id
		// The snapshot a close leaves out stays nil (JournalStats.Stats's
		// own doc): a closed journal answers its zero Stats, and no caller
		// may read that as an open, empty journal exporting zeros. The
		// journal is read first, the flag after: a false read after it
		// proves the journal was open through the read, and a true read
		// drops the snapshot, so a Close racing this call leaves either
		// the open journal's figures or none, never the closed journal's
		// zeros.
		st := j.j.Stats()
		if !e.closed.Load() {
			js.Stats = &st
		}

		q := e.queueOf(j.j)
		js.Work, js.WorkLimits = q.stats()
		js.QueueEvents = q.events()
		js.TagShares = map[journal.ShareTag]entity.ShareID{}
		for sid, b := range table {
			if b.removed || b.j != j.j {
				continue
			}
			js.TagShares[b.share.Tag] = sid
		}
		if c, ok := readOnlyCondition(st.ReadOnly, dir, id); ok {
			js.Conditions = append(js.Conditions, c)
		}
		if c, ok := sparesUnreadyCondition(st, dir, id); ok {
			js.Conditions = append(js.Conditions, c)
		}
		// The per-segment walk runs only while the journal counts a suspect
		// segment; with none, every range it raised has cleared.
		if st.SuspectSegments > 0 {
			if c, ok := unreadRangesCondition(j.j.Segments(), dir, id); ok {
				js.Conditions = append(js.Conditions, c)
			}
		}
		s.Node.Conditions = append(s.Node.Conditions, strandedConditions(failed[dir], st, e.d.Node, id)...)
		for _, c := range conds {
			if c.Subject.Scope == ScopeJournal && c.Subject.Name == dir {
				c.Subject.ID = hex.EncodeToString(id[:])
				js.Conditions = append(js.Conditions, c)
			}
		}
		s.Journals[dir] = js
	}
	// One stamp over every journal's conditions, the open's refusals among
	// them, so one device's report never clears another's.
	e.unreadRaised.stamp(s.Journals, e.d.Clock.Now(), e.d.Clock.Elapsed())

	for id, b := range table {
		// A default node names only a refused share's device, as before
		// per-device journals.
		if !b.removed && e.d.JournalPerDevice {
			sh := s.Shares[id]
			sh.Device = b.dev
			s.Shares[id] = sh
		}
	}

	for _, c := range conds {
		if c.Subject.Scope != ScopeShare {
			continue
		}
		if sid, err := entity.ParseShareID(c.Subject.ID); err == nil {
			sh := s.Shares[sid]
			sh.Conditions = append(sh.Conditions, c)
			s.Shares[sid] = sh
		}
	}

	e.unapplied.conditions(&s, table)

	if c, ok := e.fence.condition(); ok {
		s.Node.Conditions = append(s.Node.Conditions, c)
	}
	e.counters(&s, table)

	return s
}

// SparesReady reports whether every open journal's spare pool has reached its
// targets at least once since it started. Before Start, and after Close, it is
// false. A started engine with no open journal because no share is bound has
// no pool to wait for, so it is true. A refused device's retried open is
// answered true without latching, so the journal it attaches is waited for as
// one Start opened. Once true it stays true until Close.
func (e *Engine) SparesReady() bool {
	if e.closed.Load() {
		return false
	}
	if e.sparesReady.Load() {
		return true
	}
	e.mu.Lock()
	started := e.started
	unsuitable := len(e.unsuitable) > 0
	js := slices.Clone(e.journals)
	e.mu.Unlock()
	if !started {
		return false
	}
	for _, j := range js {
		if !j.j.SparesReady() {
			return false
		}
	}
	if unsuitable {
		// The retried open has not attached its journal yet: answer for the
		// refused device without latching, or the node reads ready over a
		// pool that has made no spare.
		return true
	}
	e.sparesReady.Store(true)
	return true
}

// counters copies the engine's counters into s, the removal runs summed over
// the group commits of the shares in table, and each share's removals not
// done.
func (e *Engine) counters(s *Stats, table bindings) {
	s.SelfFences = e.fence.fences.Load()
	s.StabilityPoints = e.stabilityPoints.Load()
	s.WriteRefusals = e.refusals.Load()
	s.PendingExistenceOps = e.pendingApplied.Load()
	s.GroupCommitSplits = e.splits.Load()
	s.Reads = map[string]int64{}
	for c, name := range readClassNames {
		n := e.reads.byClass[c].Load()
		// decision: the remote class is reported from the first read served
		// from the remote, and the fetch series below from the first fetch.
		// Only a share with a flow fetches, so a node that never fetches
		// exports neither. Report them at 0 from a flow's attach once a
		// dashboard needs the series before the first fetch.
		if name == "" || readClass(c) == classRemote && n == 0 {
			continue
		}
		s.Reads[name] = n
	}
	s.ReadSeconds = Series{Count: e.reads.count.Load(), Total: time.Duration(e.reads.total.Load())}
	if n, b := e.fetches.Load(), e.fetchBlocks.Load(); n+b > 0 {
		s.Fetches = map[string]int64{string(shapeChunks): n, string(shapeBlock): b}
		s.FetchBytes = e.fetchBytes.Load()
	}
	s.Reresolves = e.reresolves.Load()
	s.SpeculationBytes = e.spec.bytes.Load()
	s.SpeculationUsedBytes = e.spec.used.Load()
	fs := &e.fillSeries
	if done, refused, lw, sc, bd := fs.done.Load(), fs.refused.Load(), fs.lowWater.Load(), fs.scan.Load(), fs.bound.Load(); done+refused+lw+sc+bd > 0 {
		s.Fills = map[string]int64{"done": done, "refused": refused, "declined": lw + sc + bd}
		s.FillDeclines = map[string]int64{declinedLowWater: lw, declinedScan: sc, declinedBound: bd}
	}

	s.WorkQueueLockWaits = Series{
		Count: e.queueWaits.count.Load(),
		Total: time.Duration(e.queueWaits.total.Load()),
	}
	s.FileStateLockWaits = Series{Count: e.files.waits.count.Load(), Total: time.Duration(e.files.waits.total.Load())}
	for id, b := range table {
		if b.holdsNoJournal() || b.flow == nil {
			continue
		}
		sh := s.Shares[id]
		sh.SpeculationInflightBytes, sh.SpeculationInflightLimit = b.spec.held.Load(), b.settings.Load().SpeculationBudget
		s.Shares[id] = sh
	}
	s.RemovalRuns = map[string]int64{}
	seen := map[*groupCommit]bool{}
	for _, b := range table {
		if b.removed || b.gc == nil || seen[b.gc] {
			continue
		}
		seen[b.gc] = true
		for r, name := range runResultNames {
			s.RemovalRuns[name] += b.gc.removals.runs[r].Load()

			if q := b.gc.queue; q != nil {
				s.RemovalRuns[name] += q.removals.runs[r].Load()
			}
		}

		for _, figures := range []map[entity.ShareID]removalFigures{
			b.gc.removals.byShare(),
			b.gc.queue.removalFiguresOf(),
		} {
			for id, f := range figures {
				sh := s.Shares[id]
				sh.RemovalsPending += f.pending
				sh.OldestRemoval = max(sh.OldestRemoval, f.oldest)
				s.Shares[id] = sh
				s.RemovalsPending += f.pending
				s.OldestRemoval = max(s.OldestRemoval, f.oldest)
			}
		}
	}
}
