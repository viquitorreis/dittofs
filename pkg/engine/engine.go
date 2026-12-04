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

	// mu is the lifecycle mutex: Bind takes it only to read and swap the
	// share table and the fields below, never across I/O, and no content call
	// takes it.
	mu        sync.Mutex
	journals  []*versionLimit             // the journals open, one per device; Start opens them
	journalID journal.JournalID           // the identity of journals[0], as the store records it
	busy      map[entity.ShareID]struct{} // the shares with a lifecycle call in progress
	raised    map[entity.ShardID]struct{} // the shards whose incarnation this process raised
	starting  bool                        // a Start runs: a lifecycle call answers ErrDelay
	started   bool                        // a Start succeeded
	health    Stats                       // the shares refused at start and the conditions raised

	conds conditionSet // the conditions raised as the engine runs

	// closed is set under mu when Close begins: every call answers
	// ErrUnavailable from then on, and every publish checks it under mu. It
	// is atomic so a content call, which never takes mu, reads it.
	closed   atomic.Bool
	stopping chan struct{} // closed once, when the first Close begins: it ends Unbind's wait for work
	closing  *closeRun     // the Close running, or the last one
	ended    chan struct{} // closed, and replaced, each time a lifecycle call ends
	opened   atomic.Uint64 // the bindings made so far, which Close undoes in reverse
	cloning  sync.WaitGroup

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
	readOnlyLogged  atomic.Bool                                     // the journal's turn read-only was logged: see noteReadOnly
	hooks           struct{ taken, drained atomic.Pointer[func()] } // a test's seams: after a batch's take and a drain's read of the ring
	beforeTake      atomic.Pointer[func()]                          // a test's seam: run before each take of a group commit's loop
	fullChecked     atomic.Pointer[func()]                          // a test's seam: run each time a group commit's loop judged journal_full's room
	fullJudging     atomic.Pointer[func()]                          // a test's seam: run between a judge's reads and its verdict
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
	}
	// refusals is engine_write_refusals_total, the writes answered as refused.
	refusals atomic.Int64
	// unknownLimits holds the limits with no row of the refusal table that
	// were logged, so each is logged once.
	unknownLimits sync.Map

	// unsuitable is set while the journal's shares wait for a retried open
	// (RFC 8 §2.5): a Bind, Unbind or Drop that names a share the journal
	// would serve answers retry-later. mu guards it.
	unsuitable bool

	// owed is set when the journal opened owing a metadata reconcile: every
	// share is refused, and so is any a Bind brings later. mu guards it.
	owed bool

	block   uint64 // the versions one raise of the version limit covers
	raising raises // the version limit raises running

	// passing is the share passes in flight, which Close cancels and joins.
	passing sharePasses

	// retrying is the retried open of a journal refused as unsuitable
	// (RFC 8 §2.5): the context Close cancels, and the group that joins it.
	retrying struct {
		ctx    context.Context
		cancel context.CancelFunc
		wg     sync.WaitGroup
		// latest is the newest Share each Bind carried while the retry
		// waits, which it answered ErrDelay, so the late attach binds
		// what the node last asked for. Guarded by mu.
		latest map[entity.ShareID]Share
	}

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
		fence:    f,
		d:        d,
		files:    newFiles(d.Clock),
		done:     list.New(),
		doneCap:  doneClones,
		instance: instanceID(),
		busy:     map[entity.ShareID]struct{}{},
		raised:   map[entity.ShardID]struct{}{},
		ended:    make(chan struct{}),
		stopping: make(chan struct{}),
		block:    cmp.Or(d.VersionBlock, defaultVersionBlock),
	}
	if e.d.FreeSpace == nil {
		e.d.FreeSpace = freeSpace
	}
	e.conflictBound.Store(int64(time.Second))
	e.raising.ctx, e.raising.cancel = context.WithCancel(context.Background())
	e.retrying.ctx, e.retrying.cancel = context.WithCancel(context.Background())
	e.passing.ctx, e.passing.cancel = context.WithCancel(context.Background())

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
	return nil
}

// fraction reports whether f is inside (0, 1); NaN is not.
func fraction(f float64) bool { return f > 0 && f < 1 }

// errStarted refuses a Start while one runs or after one succeeded.
var errStarted = fmt.Errorf("engine: already started: %w", vfserr.ErrInvalid)

// errDevices refuses a Start over more than one journal device.
var errDevices = fmt.Errorf("engine: more than one journal device, and no shard record names its share's journal: %w", errUnbuilt)

// Start runs the start steps over shares, each complete before the next, and
// serves the shares once they have all run (RFC 8 §2.5). A step that fails
// closes in reverse what earlier steps opened and returns its error, so the
// engine is serving or as built, and Start may run again. A share refused
// at step 1 does not fail Start: it is not attached, and Stats names it and
// its device. Start runs once: a second, or one while one runs, is refused.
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

	o, err := e.start(ctx, shares)
	if err == nil {
		for id, sh := range o.stats.Shares {
			e.d.Logger.Warn(
				"share refused at start",
				"share", id, "device", sh.Device, "err", sh.Refused,
			)
		}

		// Each served share's binding takes its journal's group commit once
		// every start step succeeded, so a failed Start leaves none running.
		for _, b := range o.table {
			if !b.removed {
				b.gc = e.groupCommitFor(b.j, b.vl.open)
			}
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	e.starting = false
	e.lifecycleEnded()

	if err != nil {
		return err
	}

	e.publishOpened(&o)
	e.started = true

	if o.unsuitable {
		e.retrying.wg.Add(1)

		go e.retryUnsuitable(slices.Clone(shares))
	}

	return nil
}

// publishOpened makes what start steps 1 to 5 left the engine's: the shares
// served join the table, the journal its journals, and the removals found are
// posted to their loops, as is the rebuild of each clone. It is Start's last
// step and a late attach's, and the caller holds mu.
func (e *Engine) publishOpened(o *opened) {
	t := make(bindings, len(e.table())+len(o.table))
	maps.Copy(t, e.table())
	maps.Copy(t, o.table)
	e.shares.Store(&t)

	if o.journal != nil {
		e.journals = []*versionLimit{o.journal}
		e.journalID = o.id
	}

	for _, id := range o.raised {
		e.raised[id] = struct{}{}
	}

	e.health = o.stats
	e.unsuitable = o.unsuitable
	e.owed = o.owed

	// The removals are posted once the table is published, and the loop runs
	// them on its own goroutine, so Start never waits for a batch.
	for _, q := range o.removals {
		q.b.gc.removals.enqueue(q.it)
	}

	for _, run := range o.rebuilt {
		run()
	}
}

// start runs the start steps, closing in reverse what they opened when one
// fails, and returns what Start publishes.
func (e *Engine) start(ctx context.Context, shares []Share) (opened, error) {
	var u undo

	return e.startOver(ctx, shares, &u)
}

// startOver is start over the undo u, which holds what the steps opened once
// they succeed, for a caller that must close it after all.
func (e *Engine) startOver(ctx context.Context, shares []Share, u *undo) (opened, error) {
	// ponytail: Start serves one journal device only, as nothing the engine
	// reads names the journal a share lives on, so it cannot tell which
	// device's journal gives a share its handle, counts in its floor or
	// forgets its tag. The ceiling is a node with more than one device not
	// starting at all. Serve every device once the shard record carries its
	// primary's journal identity and Start matches it against the identity
	// JournalID answers for each device.
	if len(e.d.Devices) != 1 {
		return opened{}, errDevices
	}

	o, err := e.openJournal(ctx, shares, u)
	if err != nil {
		return opened{}, u.unwind(err)
	}

	if err := e.raiseAtStart(ctx, &o); err != nil {
		return opened{}, u.unwind(err)
	}

	// From the replay on, a step can rebuild a clone onto the files, which
	// a later failure must take back before the journal is closed.
	fail := func(err error) (opened, error) {
		for i := len(o.undoRebuilds) - 1; i >= 0; i-- {
			o.undoRebuilds[i]()
		}
		return opened{}, u.unwind(err)
	}

	if err := e.replay(ctx, &o); err != nil {
		return fail(err)
	}

	if err := e.collectRemovals(ctx, &o); err != nil {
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
// which no content call takes, and the condition set's, which is held for no
// call; it reads the share table and the counters without a lock and makes
// no I/O beyond each journal's Stats.
func (e *Engine) Stats() Stats {
	e.mu.Lock()
	s := e.health.clone()
	js, id := e.journals, e.journalID
	e.mu.Unlock()

	table := e.table()
	conds := e.conds.current(e.d.Clock.Now())

	for _, j := range js { // Start serves one device: journals[0] is Devices[0]'s
		dir := e.d.Devices[0]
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
		// ponytail: every journal condition the set holds is reported for
		// the one device Start serves, as Start's own ponytail says. Key
		// them by the group commit's journal once Start serves more.
		for _, c := range conds {
			if c.Subject.Scope == ScopeJournal {
				c.Subject.ID, c.Subject.Name = hex.EncodeToString(id[:]), dir
				js.Conditions = append(js.Conditions, c)
			}
		}
		s.Journals[dir] = js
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

	if c, ok := e.fence.condition(); ok {
		s.Node.Conditions = append(s.Node.Conditions, c)
	}
	e.counters(&s, table)

	return s
}

// counters copies the engine's counters into s, the removal runs summed over
// the group commits of the shares in table.
func (e *Engine) counters(s *Stats, table bindings) {
	s.SelfFences = e.fence.fences.Load()
	s.StabilityPoints = e.stabilityPoints.Load()
	s.WriteRefusals = e.refusals.Load()
	s.PendingExistenceOps = e.pendingApplied.Load()
	s.GroupCommitSplits = e.splits.Load()
	s.Reads = map[string]int64{}
	for c, name := range readClassNames {
		if name != "" {
			s.Reads[name] = e.reads.byClass[c].Load()
		}
	}
	s.ReadSeconds = Series{Count: e.reads.count.Load(), Total: time.Duration(e.reads.total.Load())}
	s.FileStateLockWaits = Series{Count: e.files.waits.count.Load(), Total: time.Duration(e.files.waits.total.Load())}
	s.RemovalRuns = map[string]int64{}
	seen := map[*groupCommit]bool{}
	for _, b := range table {
		if b.removed || b.gc == nil || seen[b.gc] {
			continue
		}
		seen[b.gc] = true
		for r, name := range runResultNames {
			s.RemovalRuns[name] += b.gc.removals.runs[r].Load()
		}
	}
}
