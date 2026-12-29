//go:build vfs_load || engine_bench

package integration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/identity/identitymem"
	"github.com/cubbit/dittofs/internal/node/content"
	"github.com/cubbit/dittofs/internal/prof"
	filesystem "github.com/cubbit/dittofs/internal/vfs"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/health/monitor"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/journal/journaltest"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
	"github.com/cubbit/dittofs/pkg/openstate"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/prometheus/client_golang/prometheus"
)

// nodeInstall is the installation the node composition's journal is created
// under, and nodeID the node its engine runs as.
var (
	nodeInstall = journal.InstallationID{'v', 'f', 's', 'l', 'o', 'a', 'd'}
	nodeID      = entity.NodeID{'v', 'f', 's', 'l', 'o', 'a', 'd'}
)

// nodeClient is the address every call of a node composition's clients
// comes from.
var nodeClient = netip.MustParseAddr("10.0.0.6")

// nodeDirMode is the journal directory's permission: the owner's alone.
const nodeDirMode = 0o700

// sharedRootMode is the share root's permission when clients are made:
// every user lists, enters and changes it.
const sharedRootMode = 0o777

// nodeStopBound bounds the composition's stop, each step of it.
const nodeStopBound = time.Minute

// nodeSparesBackstop bounds the wait for the journal's first spares: about
// 25 spares of the format's segment size a minute on an idle box, and 76 of
// 80 in 10 minutes on a loaded one. It bounds the wait for the pool to go
// idle too, whose conditioning writes each spare it upgrades once more.
const nodeSparesBackstop = 30 * time.Minute

// nodeSparesPoll is the pause between two looks at the journal's spares.
const nodeSparesPoll = time.Millisecond

// nodeParams sizes a node composition and changes what its runs need
// changed; the zero value is the node's own composition, at the journal's
// defaults.
type nodeParams struct {
	// journal is the journal's settings, at its init and at every open.
	// SpareTarget, when set, is also the spares the composition waits for
	// before it answers, since a write that needs a spare before the pool
	// has made it is refused.
	journal journal.Settings
	// suitable takes journaltest.SuitableMount, so a temporary directory on
	// tmpfs is not refused as unsuitable.
	suitable bool
	// engine changes the node's engine defaults before they are applied.
	engine func(*engine.Settings)
	// limit is the share's journal limit; zero, the node's, is none.
	limit int64
	// wrap wraps the store's KV; nil leaves Badger's.
	wrap func(kv.KV) kv.KV
	// deps changes the engine's dependencies, as content.Compose built them,
	// before the engine is built over them; nil leaves them.
	deps func(*engine.Deps)
	// content wraps the engine as the filesystem calls it; nil leaves the
	// engine.
	content func(filesystem.Content) filesystem.Content
	// storage, called once with the journal's directory, gives the option
	// that sets the journal's storage over it, at its init and at every open;
	// nil leaves the operating system's. The one option is reused at every
	// open, so what it carries is shared by them: a kit.Seam view, which ends
	// at a crash, is not for it.
	storage func(dir string) journal.Option
	// clients is how many users are made, each granted read and write on
	// the share and handed back as a call.
	clients int
	// clock is the node's clock, read by the journal, the store, open state,
	// the engine and the filesystem; nil is the wall clock, as dfs start
	// builds it.
	clock engine.Clock
}

// nodeClock is p's clock, or a wall clock started now when it names none.
func (p nodeParams) nodeClock() engine.Clock {
	if p.clock != nil {
		return p.clock
	}
	return newWallClock()
}

// nodeComposition is the filesystem service composed as node.New and the
// node's start compose it: the metadata store on Badger on disk, open state
// and the engine's dependencies from content.Compose, the engine with the
// node's defaults applied, the filesystem with a metrics registry and the
// clock, then content.Start and the filesystem's Start; stopped in reverse.
type nodeComposition struct {
	fs      *filesystem.Filesystem
	e       *engine.Engine
	store   *metadatatest.FS
	share   engine.Share
	opens   *openstate.Table
	journal string // the journal's directory
	// jstorage is p.storage's option over the journal's directory, or none.
	jstorage []journal.Option
	clients  []vfs.Call
	// spares is the spare pool's wait of the journal the last start opened.
	spares journaltest.SparesWait

	p      nodeParams
	logger *slog.Logger
	// db is the store's Badger database, which a restart closes and opens
	// again, and kv the KV the store is opened over, db as p.wrap wraps it.
	db *reopenable
	kv kv.KV
	// contentUp and fsUp say which of the two halves is running, so a stop
	// stops only what a start started.
	contentUp, fsUp bool
	// foldStop ends the store's delta fold, which start runs as the node's
	// fold loop does, and foldDone closes once it has ended.
	foldStop context.CancelFunc
	foldDone chan struct{}
}

// nodeFoldInterval is the wait between the composition's delta folds, the
// node's fold interval.
const nodeFoldInterval = time.Second

// fold runs the store's FoldDeltas at once and then every nodeFoldInterval on
// clock, again at once while it answers More, until ctx ends, as the node's
// fold loop does, so a directory's Get reads few deltas here as on a node. A
// fold that fails is reported and retried at the next turn.
func (c *nodeComposition) fold(ctx context.Context, clock engine.Clock) {
	defer close(c.foldDone)
	for {
		next := clock.After(nodeFoldInterval)
		for ctx.Err() == nil {
			fd, err := c.store.Store.Nodes().FoldDeltas(ctx)
			if err != nil {
				if ctx.Err() == nil {
					c.logger.Warn("compose: fold", "error", err)
				}
				break
			}
			if !fd.More {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-next:
		}
	}
}

// reopenable is the store's Badger database as it is now: a restart closes
// it and opens it again over the same directory, so the KV the store's
// fixture holds reaches the reopened database.
type reopenable struct {
	kv.KV
	open func() (kv.KV, error)
}

// reopen closes the database and opens it again.
func (r *reopenable) reopen() error {
	if err := r.Close(); err != nil {
		return fmt.Errorf("close the store: %w", err)
	}
	db, err := r.open()
	if err != nil {
		return fmt.Errorf("open the store again: %w", err)
	}
	r.KV = db
	return nil
}

// composeNode builds the node composition under base, which it must be
// able to create two directories in, and registers its stop as a cleanup.
//
// decision: the composition differs from node.New where the node's other
// parts are not under test. The installation and the share are recorded by
// metadatatest.NewFS, journal.Init and RecordJournal rather than by dfs init
// and the API; the identity server is identitymem's, the real one with no
// secrets; of the node's loops only the store's delta fold runs, so no
// reconcile, adapter, API or sidecar does, and the engine's defaults are
// applied once, before the start, as the node's first reconcile pass applies
// them; the filesystem starts only once the journal holds its spares, which
// the node does not wait for, so a run's first writes are not refused for want
// of one; and with clients the share's root is opened to every user, as an
// administrator exporting it to them would. Withdraw this once node.New gains
// a data-plane step the composition lacks.
func composeNode(tb testing.TB, base string, p nodeParams) *nodeComposition {
	tb.Helper()
	ctx := tb.Context()
	clock := p.nodeClock()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	jopts := []journal.Option{journal.WithSettings(p.journal)}
	if p.suitable {
		jopts = append(jopts, journaltest.SuitableMount())
	}
	jdir := filepath.Join(base, "journal")
	if err := os.Mkdir(jdir, nodeDirMode); err != nil {
		tb.Fatalf("compose: journal directory: %v", err)
	}

	var jstorage []journal.Option
	if p.storage != nil {
		jstorage = []journal.Option{p.storage(jdir)}
	}

	jopts = append(jopts, jstorage...)
	id, err := journal.Init(ctx, jdir, nodeInstall, append([]journal.Option{journal.WithClock(clock)}, jopts...)...)
	if err != nil {
		tb.Fatalf("compose: journal init: %v", err)
	}

	c := &nodeComposition{journal: jdir, jstorage: jstorage, p: p, logger: logger}
	c.store = metadatatest.NewFS(tb, func(tb testing.TB) kv.KV {
		c.db = &reopenable{open: func() (kv.KV, error) {
			return badgerkv.Open(badgerkv.Options{Dir: filepath.Join(base, "store"), NodeID: nodeID, Clock: clock.Now})
		}}
		var err error
		if c.db.KV, err = c.db.open(); err != nil {
			tb.Fatalf("compose: store: %v", err)
		}
		// Registered first, so it runs after the composition's own stop.
		prof.Cleanup(tb, func() { _ = c.db.Close() })
		c.kv = c.db
		if p.wrap != nil {
			c.kv = p.wrap(c.db)
		}
		return c.kv
	})
	meta := c.store.Store
	if err := meta.RecordJournal(ctx, id, nodeID, entity.JournalDir(jdir)); err != nil {
		tb.Fatalf("compose: record the journal: %v", err)
	}
	sh, _, err := meta.ShareIndex().Share(ctx, c.store.Share.ID)
	if err != nil {
		tb.Fatalf("compose: read the share: %v", err)
	}
	c.share = content.Binding(sh, p.limit)

	// Through prof.Cleanup, so a watch's heap check does not count the stopped
	// composition this closes over.
	prof.Cleanup(tb, func() { c.stop(tb) })
	c.start(tb)

	if p.clients > 0 {
		// The clients share the root, as an export the administrator opened
		// to every user would be.
		if _, err := meta.Files().SetAttrs(ctx, c.store.Admin, c.store.Root, entity.Attrs{}.WithMode(sharedRootMode), nil, nil, nil); err != nil {
			tb.Fatalf("compose: the root's mode: %v", err)
		}
	}
	for i := range p.clients {
		c.clients = append(c.clients, c.client(tb, i))
	}
	return c
}

// start builds open state, the engine and the filesystem over the store and
// the journal's directory, as the node's start does, and starts them: open
// state and the engine, then, once the journal holds its spares, the
// filesystem.
func (c *nodeComposition) start(tb testing.TB) {
	tb.Helper()
	ctx := tb.Context()
	clock := c.p.nodeClock()
	meta := c.store.Store
	jopts := []journal.Option{journal.WithSettings(c.p.journal)}
	if c.p.suitable {
		jopts = append(jopts, journaltest.SuitableMount())
	}

	jopts = append(jopts, c.jstorage...)
	jopts = append(jopts, journaltest.WithSparesReady(&c.spares))
	open, deps, err := content.Compose(content.Params{
		Node:    nodeID,
		Devices: []string{c.journal},
		Store:   meta,
		Clock:   clock,
		Watch:   monitor.NewWatchdog(clock),
		Logger:  c.logger,
		Journal: jopts,
	})
	if err != nil {
		tb.Fatalf("compose: %v", err)
	}
	c.opens = open
	if c.p.deps != nil {
		c.p.deps(&deps)
	}
	if c.e, err = engine.New(deps); err != nil {
		tb.Fatalf("compose: engine: %v", err)
	}
	settings := content.EngineDefaults
	if c.p.engine != nil {
		c.p.engine(&settings)
	}
	if err := c.e.Apply(settings); err != nil {
		tb.Fatalf("compose: engine settings: %v", err)
	}
	ids := identitymem.New(tb, meta)

	var engineContent filesystem.Content = c.e
	if c.p.content != nil {
		engineContent = c.p.content(c.e)
	}

	if c.fs, err = filesystem.New(filesystem.Deps{
		Meta: meta, Open: open, Engine: engineContent, Metrics: prometheus.NewRegistry(),
		Logger: c.logger, Clock: clock, Identity: ids, Auth: ids, Names: ids,
	}); err != nil {
		tb.Fatalf("compose: filesystem: %v", err)
	}

	if err := content.Start(ctx, open, c.e, c.fs, c.fs.Admission, []engine.Share{c.share}); err != nil {
		tb.Fatalf("compose: %v", err)
	}
	c.contentUp = true
	if err := c.awaitSpares(ctx, c.p.journal.SpareTarget); err != nil {
		tb.Fatalf("compose: %v", err)
	}
	if err := c.fs.Start(ctx); err != nil {
		tb.Fatalf("compose: filesystem start: %v", err)
	}
	c.fsUp = true
	var foldCtx context.Context
	foldCtx, c.foldStop = context.WithCancel(context.Background())
	c.foldDone = make(chan struct{})
	go c.fold(foldCtx, clock)
}

// stop stops what start started, in the node's order: the filesystem
// drained and stopped, then the engine closed and open state stopped.
func (c *nodeComposition) stop(tb testing.TB) {
	ctx, cancel := context.WithTimeout(context.Background(), nodeStopBound)
	defer cancel()
	if c.foldStop != nil {
		c.foldStop()
		<-c.foldDone
		c.foldStop = nil
	}
	if c.fsUp {
		c.fsUp = false
		if err := errors.Join(c.fs.Drain(ctx), c.fs.Stop()); err != nil {
			tb.Errorf("compose: filesystem stop: %v", err)
		}
	}
	if c.contentUp {
		c.contentUp = false
		if err := content.Stop(ctx, c.opens, c.e); err != nil {
			tb.Errorf("compose: %v", err)
		}
	}
}

// restart stops the composition, closes the store and opens it again, and
// builds and starts everything again over the same directories, as a node's
// restart would. Each step failing fails tb.
//
// decision: the restart is clean, and comes after every file is synced: the
// filesystem drains before it stops, and the engine and the store close as
// the node's stop closes them, so what a check reads after it is only what
// the engine promises for synced writes. What a crash leaves is the engine
// soak's, which simulates the crash below the journal; this composition has
// no crash seam, and killing the process would test the kill rather than the
// service. Withdraw this when a bug turns up that a clean restart cannot
// reach and the soak's crash seam cannot either.
func (c *nodeComposition) restart(tb testing.TB) {
	tb.Helper()
	c.stop(tb)
	if tb.Failed() {
		tb.FailNow()
	}
	if err := c.db.reopen(); err != nil {
		tb.Fatalf("restart: %v", err)
	}
	meta, err := metadata.Open(tb.Context(), c.kv)
	if err != nil {
		tb.Fatalf("restart: open the store: %v", err)
	}
	c.store.Store = meta
	c.start(tb)
}

// awaitSpares returns once the journal's pool holds want spares: the engine's
// start opens the journal while the pool is still making them. It polls the
// real condition, since the pool works in real time.
func (c *nodeComposition) awaitSpares(ctx context.Context, want int) error {
	ctx, cancel := context.WithTimeout(ctx, nodeSparesBackstop)
	defer cancel()
	for {
		have := 0
		if s := c.e.Stats().Journals[c.journal].Stats; s != nil {
			have = s.Spares
		}
		if have >= want {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the journal's pool made %d of %d spares: %w", have, want, ctx.Err())
		case <-time.After(nodeSparesPoll):
		}
	}
}

// awaitPoolIdle returns once the journal's spare pool writes nothing in the
// background: no spare being made, refilled, recycled or conditioned. Spares
// past the stock filled at open are made allocated and conditioned after it,
// so a pool holding its target can still be writing for minutes. A
// conditioner paused by fast takes resumes on its own timer, so the wait ends
// without a take; a pool that never settles fails it at nodeSparesBackstop.
func (c *nodeComposition) awaitPoolIdle(ctx context.Context) error {
	if c.spares == nil {
		return errors.New("the journal handed out no spare pool wait")
	}

	return awaitPoolIdle(ctx, c.spares.WaitIdle, nodeSparesBackstop)
}

// clientUID is the first client's uid; each further client takes the next.
const clientUID = 60001

// client records client i as a user granted read and write on the share and
// answers its call, as an NFSv3 adapter would make it.
func (c *nodeComposition) client(tb testing.TB, i int) vfs.Call {
	tb.Helper()
	ctx := tb.Context()
	cp := c.store.Store.ControlPlane()
	uid := fmt.Sprint(clientUID + i)
	u := entity.User{Principal: entity.NewUser(), Name: fmt.Sprintf("client%d", i),
		IDs: entity.ProtocolIDs{{Scheme: entity.SchemeUID, Value: uid}, {Scheme: entity.SchemeSID, Value: "sid-" + uid}}}
	if _, err := cp.PutUser(ctx, u, 0, entity.Alloc{}); err != nil {
		tb.Fatalf("compose: client %d: %v", i, err)
	}
	g, _, err := cp.ShareGrant(ctx, c.share.ID, u.Principal)
	if err != nil {
		tb.Fatalf("compose: client %d's grant: %v", i, err)
	}
	if _, err := cp.SetGrant(ctx, entity.ShareGrant{Share: c.share.ID, Principal: u.Principal, Access: entity.AccessReadWrite}, g.Version); err != nil {
		tb.Fatalf("compose: client %d's grant: %v", i, err)
	}
	return vfs.Call{Caps: vfs.NFSv3Caps, Identity: vfs.Identity{
		Proof: vfs.ProofTicket, Protection: vfs.ProtectionPrivacy,
		Evidence: vfs.Evidence{Principal: u.Principal}, Client: nodeClient,
	}}
}

// wallClock is the node's clock read from the operating system, as dfs start
// builds it: Now is the wall time, Elapsed the monotonic time since the
// clock was made, and After a real timer.
type wallClock struct {
	origin time.Time
}

func newWallClock() *wallClock {
	return &wallClock{origin: time.Now()}
}

func (c *wallClock) Now() time.Time {
	return time.Now()
}

func (c *wallClock) Elapsed() time.Duration {
	return time.Since(c.origin)
}

func (c *wallClock) After(d time.Duration) <-chan struct{} {
	ch := make(chan struct{})

	time.AfterFunc(d, func() {
		close(ch)
	})

	return ch
}
