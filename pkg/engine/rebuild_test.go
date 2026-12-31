package engine_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/node/content"
	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/openstate"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// runLen is the length of each of the source's two journal-held runs in the
// rebuild tests; a hole of the same length lies between them.
const runLen = 64 << 10

// markerCrash is a rig whose journal a crash left with a clone's marker
// above the destination's applied version: the source holding two runs and a
// hole between them, and the destination holding the first copies of
// them, as many as the crash let the clone make.
type markerCrash struct {
	*rig
	src, dst entity.FileID
	want     []byte // the source extent at the clone's asOf
}

func newMarkerCrash(t *testing.T, copies int, opts ...starterOption) *markerCrash {
	t.Helper()
	r := newRig(t, append([]starterOption{withOpenState()}, opts...)...)
	r.serve(t)
	_, src := r.newFile(t, "src")
	_, dst := r.newFile(t, "dst")
	ctx := t.Context()

	m := &markerCrash{rig: r, src: src, dst: dst,
		want: slices.Concat(fill(runLen, 's'), make([]byte, runLen), fill(runLen, 't'))}
	var asOf journal.Version
	for _, off := range []int64{0, 2 * runLen} {
		v, err := r.jh.WriteAt(ctx, journal.NewFileID(src), off, m.want[off:off+runLen], writeMtime.UnixNano())
		if err != nil {
			t.Fatal(err)
		}
		asOf = v
	}
	spec := journal.CloneSpec{SrcShare: journal.ShareID(r.one.ID), Src: journal.NewFileID(src), Len: 3 * runLen, AsOf: asOf}
	if _, err := r.jh.CloneTarget(ctx, journal.NewFileID(dst), spec); err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 2 * runLen}[:copies] {
		if _, err := r.jh.WriteAt(ctx, journal.NewFileID(dst), off, m.want[off:off+runLen], writeMtime.UnixNano()); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

// withOpenState has the engine hold clones in the real open-state table over
// the starter's store, a new one at each restart, as a new process runs.
func withOpenState() starterOption {
	return func(c *starterConfig) { c.open = true }
}

// openState starts a new open-state table over the store, serving no shard,
// and answers it as a CloneHold.
func (s *starter) openState(t *testing.T) engine.CloneHold {
	t.Helper()
	tb, err := openstate.New(openstate.Deps{Records: s.fs.Store, Clients: s.fs.Store.Clients(), Opens: s.fs.Store.Opens(), Entries: s.fs.Store.Namespace(), Node: entity.NodeID{15: 1}, Clock: s.clock, Rand: rand.Reader,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Start(t.Context(), &enginetest.Sink{}, func(entity.FileID) func() { return func() {} }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tb.Stop)
	s.tb = tb
	return content.EngineHolds(tb, s.fs.Store.Opens())
}

// serve has open state's recovery serve share one's shard.
func (s *starter) serve(t *testing.T) {
	t.Helper()
	if err := s.tb.Recovery().ServeShard(t.Context(), s.one.ID, s.one.Shard, 1); err != nil {
		t.Fatal(err)
	}
}

// writeErr is a one-byte write at off of f in share s.
func (r *rig) writeErr(t *testing.T, s entity.ShareID, f entity.FileID, off int64) error {
	t.Helper()
	_, err := r.e.Write(t.Context(), s, f, off, []byte("x"), engine.WriteOpts{Done: func() {}})
	return err
}

// until advances the rig's clock past the queue's backoff until cond holds. It
// moves the clock only while no removal runs or is due: a clock that passes the
// bound of a run under way cuts it, so a slow run would never finish and would
// count as failed.
func (r *rig) until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}
		if r.e.WakeQueues() {
			r.clock.Advance(time.Second)
		}
		time.Sleep(time.Millisecond)
	}
}

// cloneDone waits until neither file holds a registration of the clone.
func (r *rig) cloneDone(t *testing.T, src, dst entity.FileID) {
	t.Helper()
	r.until(t, "the rebuilt clone done", func() bool {
		s, _ := r.e.Registrations(src)
		_, d := r.e.Registrations(dst)
		return s == 0 && d == 0
	})
}

// readIn reads n bytes at off of f in share s.
func (r *rig) readIn(t *testing.T, s entity.ShareID, f entity.FileID, off int64, n int) []byte {
	t.Helper()
	p := make([]byte, n)
	if _, err := r.e.Read(t.Context(), s, f, off, p); err != nil {
		t.Fatalf("read [%d, %d): %v", off, off+int64(n), err)
	}
	return p
}

// A clone a crash cut short before its phase 1 is rebuilt from its journal
// marker: both extents are registered before Start serves a file, so a write
// into the source extent and a read of the destination's answer ErrDelay;
// the copies the journal holds are kept, only the others made again, the
// first of them waking the version limit's raise as a live copy does; and
// the clone finishes with the destination reading the source at its asOf,
// never zeros where it held bytes, as a marker applied as a plain removal
// would leave it.
func TestACloneIsRebuiltFromItsMarkerAtEachCrashPoint(t *testing.T) {
	for _, c := range []struct {
		name   string
		copies int
	}{
		{"after the journal step", 0},
		{"after one copy", 1},
		{"after the copies", 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := newMarkerCrash(t, c.copies)
			m.e.TrackRaisesForTest()
			m.begin(t)
			// The version limit's raise falls due on the next version issued,
			// and on none before: the first copy made again wakes it.
			m.e.WaitRaises(t)
			limit := m.j.Stats().VersionLimit.Counter
			m.j.SkipTo(limit - engine.DefaultVersionBlock/2 - 1)

			if err := m.writeErr(t, m.one.ID, m.src, runLen/2); !isDelay(err, vfserr.DelayClone) {
				t.Errorf("a write into the source extent before the clone is done: %v, want DelayClone", err)
			}
			if _, err := m.e.Read(t.Context(), m.one.ID, m.dst, 0, make([]byte, 8)); !isDelay(err, vfserr.DelayClone) {
				t.Errorf("a read of the destination extent before the clone is done: %v, want DelayClone", err)
			}
			m.run()
			m.cloneDone(t, m.src, m.dst)

			if got := m.readIn(t, m.one.ID, m.dst, 0, 3*runLen); !bytes.Equal(got, m.want) {
				t.Error("the rebuilt clone's destination does not read the source at its asOf")
			}
			remade := 2 - c.copies
			// The copies kept are the first c.copies runs: the others the
			// destination holds were made again.
			var copies []journal.Version
			for _, off := range []int64{0, 2 * runLen}[c.copies:] {
				copies = append(copies, heldIn(t, m.jh, m.dst, off, runLen)...)
			}
			if len(copies) != remade {
				t.Fatalf("%d copies made again, want %d", len(copies), remade)
			}
			m.e.WaitRaises(t)
			if raised := m.j.Stats().VersionLimit.Counter > limit; raised != (remade > 0) {
				t.Errorf("the version limit raised: %v, want %v, with %d copies made again and the first crossing the trigger", raised, remade > 0, remade)
			}
			if err := m.writeErr(t, m.one.ID, m.src, runLen/2); err != nil {
				t.Errorf("a write into the source extent once the clone is done: %v", err)
			}
			// That write's version can wake a raise under the small block; it
			// settles before the test's store closes, not after.
			m.e.WaitRaises(t)
		})
	}
}

// A write the rebuild re-applies above a clone's marker keeps the overwrite
// record the journal's Since names for it: v2 covers all of v1, which Since no
// longer yields, and the store still writes the record at v2 over v1's run.
func TestARebuiltCloneKeepsTheOverOfAWriteAboveItsMarker(t *testing.T) {
	m := newMarkerCrash(t, 2)
	m.write(t, m.dst, 4*runLen, 4096, writeMtime)
	v2 := m.write(t, m.dst, 4*runLen, 4096, otherMtime)
	m.begin(t)
	m.run()
	m.cloneDone(t, m.src, m.dst)

	m.wantOverwrites(t, m.dst, 4*runLen, 4096, []entity.Span{
		{Extent: entity.Extent{Offset: 4 * runLen, Length: 4096}, Overwrite: jver(v2)},
	})
}

// A rebuilt clone whose copies the destination's journal has no space for
// waits, uncounted, the calls behind it answering DelayCapacity, and does not
// hold up Start or any other file; it finishes once the journal reserves.
func TestARebuiltCloneWaitsForSpace(t *testing.T) {
	m := newMarkerCrash(t, 0)
	m.j.RefuseReserve(&journal.NoSpaceError{Limit: journal.LimitShare, Missing: runLen, Unit: journal.UnitBytes})
	m.begin(t)
	m.run()
	_, other := m.newFile(t, "other")
	if err := m.writeErr(t, m.one.ID, other, 0); err != nil {
		t.Errorf("a write to another file while the clone waits for space: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for err := m.writeErr(t, m.one.ID, m.dst, 0); !isDelay(err, vfserr.DelayCapacity); err = m.writeErr(t, m.one.ID, m.dst, 0) {
		if time.Now().After(deadline) {
			t.Fatalf("a write into the destination extent of a clone waiting for space: %v, want DelayCapacity", err)
		}
		time.Sleep(time.Millisecond)
	}
	if err := m.writeErr(t, m.one.ID, m.src, 0); !isDelay(err, vfserr.DelayCapacity) {
		t.Errorf("a write into the source extent of a clone waiting for space: %v, want DelayCapacity", err)
	}
	m.cloneDone(t, m.src, m.dst)
	if got := m.readIn(t, m.one.ID, m.dst, 0, 3*runLen); !bytes.Equal(got, m.want) {
		t.Error("the clone that waited for space does not read the source")
	}
}

// A clone of a destination already holding every copy, on a share whose
// journal has no space left, asks no reservation and finishes.
func TestARebuiltCloneHoldingEveryCopyReservesNothing(t *testing.T) {
	m := newMarkerCrash(t, 2)
	m.j.RefuseReserve(&journal.NoSpaceError{Limit: journal.LimitShare, Missing: 1, Unit: journal.UnitBytes})
	m.begin(t)
	m.run()
	m.cloneDone(t, m.src, m.dst)
	// The refusal answers the first Reserve only: still armed, no clone asked one.
	if res, err := m.jh.Reserve(1, 1); err == nil {
		_ = res.Close()
		t.Error("the clone asked a reservation at a full limit, every copy held, want none")
	}
	if got := m.readIn(t, m.one.ID, m.dst, 0, 3*runLen); !bytes.Equal(got, m.want) {
		t.Error("the destination does not read the source")
	}
}

// removalCrash is a rig whose clone's phase 1 committed before a crash cut
// its phase 2 short, restarted with the engine and open state of the next
// process built and not started; open state serves the source's shard at
// once when served is set, else only once the test serves it.
//
// Both files are in one share: the store gives every share a namespace of
// its own, so its phase 1 refuses a clone between two of the rig's shares.
type removalCrash struct {
	*rig
	src, dst entity.FileID
	want     []byte
}

func newRemovalCrash(t *testing.T, served bool) *removalCrash {
	t.Helper()
	r := newRig(t, withOpenState())
	r.serve(t)
	r.begin(t)
	r.run()
	m := &removalCrash{rig: r, src: r.newFile2(t, "src"), dst: r.newFile2(t, "dst"),
		want: fill(runLen, 's')}
	ctx := t.Context()
	if _, err := r.e.Write(ctx, r.one.ID, m.src, 0, m.want, engine.WriteOpts{Done: func() {}}); err != nil {
		t.Fatal(err)
	}
	r.content.freeze(true) // phase 2 never runs: the crash comes between the phases
	cctx, cancel := context.WithCancel(ctx)
	errc := make(chan error, 1)
	go func() { errc <- r.e.Clone(cctx, r.one.ID, m.src, r.one.ID, m.dst, vfserr.Extent{Len: runLen}) }()
	// Phase 1 writes the source's clone-kind open record with its commit.
	r.until(t, "the clone's phase 1 committed", func() bool {
		select {
		case err := <-errc:
			t.Fatalf("the clone answered %v before its phase 2", err)
		default:
		}
		recs, err := r.fs.Store.Opens().Of(ctx, r.one.ID, m.src)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(recs, func(o entity.OpenRecord) bool { return o.Kind == entity.OpenCloneSource })
	})
	cancel()
	if err := <-errc; !isDelay(err, vfserr.DelayClone) {
		t.Fatalf("the clone cut short between its phases answered %v, want DelayClone", err)
	}
	r.restart(t)
	r.content.freeze(false)
	if served {
		r.serve(t)
	}
	return m
}

// newFile2 is newFile, answering the file's ID alone.
func (r *rig) newFile2(t *testing.T, name string) entity.FileID {
	t.Helper()
	_, f := r.newFile(t, name)
	return f
}

// A rebuilt clone waiting for its source's shard raises removal_stalled in
// Stats after five rounds, and clears it once the shard is served.
func TestARebuiltCloneWaitingForItsSourceRaisesRemovalStalled(t *testing.T) {
	m := newRemovalCrash(t, false)
	m.begin(t)
	m.run()

	// Each try waits out the conflict bound on the real clock.
	m.e.SetConflictBound(10 * time.Millisecond)
	m.until(t, "the rebuilt clone removal_stalled", func() bool { return m.e.RemovalStalled(m.dst) })
	if !namesShare(m.e.Stats(), m.one.ID, "removal_stalled") {
		t.Fatal("Stats does not name removal_stalled for the destination while the clone waits for its source shard")
	}

	m.e.SetConflictBound(time.Minute)
	m.serve(t)
	m.until(t, "removal_stalled cleared once the source is served", func() bool {
		return !namesShare(m.e.Stats(), m.one.ID, "removal_stalled")
	})
	if m.e.RemovalStalled(m.dst) {
		t.Error("the clone is still removal_stalled after its source was served")
	}
	m.cloneDone(t, m.src, m.dst)
}

// A rebuilt clone that waited long for its source's shard goes on within ten
// seconds of the shard being served, and writes into its source with it.
func TestARebuiltCloneGoesOnSoonAfterItsSourceIsServed(t *testing.T) {
	m := newRemovalCrash(t, false)
	m.begin(t)
	m.run()

	step := func() {
		if err := m.e.Idle(t.Context(), m.one.ID); err != nil {
			t.Fatal(err)
		}

		m.clock.Advance(time.Second)

		if err := m.e.Idle(t.Context(), m.one.ID); err != nil {
			t.Fatal(err)
		}
	}

	// Each try waits out the conflict bound on the real clock.
	m.e.SetConflictBound(10 * time.Millisecond)

	// By then an offload's wait has reached its cap.
	for range 70 {
		step()
	}

	m.e.SetConflictBound(time.Minute)

	if err := m.writeErr(t, m.one.ID, m.src, 0); !isDelay(err, vfserr.DelayClone) {
		t.Fatalf("a write into the source before its shard is served: %v, want DelayClone", err)
	}

	m.serve(t)

	for range 10 {
		step()
	}

	if err := m.writeErr(t, m.one.ID, m.src, 0); err != nil {
		t.Errorf("a write into the source 10s after its shard is served: %v, want it taken", err)
	}
}

// Once its source's shard is served, a rebuilt clone whose phase 2 then fails
// raises removal_stalled again, no longer saying it waits for the shard: that
// would send the operator after the wrong cause.
func TestARebuiltCloneOnceServedNoLongerSaysItWaits(t *testing.T) {
	const waits = "waiting for its source shard"

	m := newRemovalCrash(t, false)
	m.begin(t)
	m.run()

	// stalled is what removal_stalled says of the share, "" when not raised.
	stalled := func() string {
		for _, c := range m.e.Stats().Shares[m.one.ID].Conditions {
			if c.Name == "removal_stalled" {
				return c.Detail
			}
		}

		return ""
	}

	// Each try waits out the conflict bound on the real clock.
	m.e.SetConflictBound(10 * time.Millisecond)
	m.until(t, "the clone stalled by its source's shard", func() bool {
		return strings.HasSuffix(stalled(), waits)
	})

	m.e.SetConflictBound(time.Minute)
	m.content.freeze(true)
	m.serve(t)
	m.until(t, "the clone stalled by its own phase 2", func() bool {
		why := stalled()

		return why != "" && !strings.HasSuffix(why, waits)
	})

	m.content.freeze(false)
	m.cloneDone(t, m.src, m.dst)
}

// A clone a crash cut short between its phases is rebuilt from its removal
// record: a write into the source extent answers ErrDelay as the first call
// after Start, and once open state serves the source's shard the clone's
// phase 2 runs and the destination reads the source. Open state's hold is
// idempotent, the one its recovery installed being kept, so whether Start
// held the source shows nowhere; the hold is shown by phase 2 finishing,
// which it runs under, and by its release afterwards: the clone-kind record
// gone from the store and the table holding the open no longer.
func TestACloneIsRebuiltFromItsRemoval(t *testing.T) {
	m := newRemovalCrash(t, true)
	ctx := t.Context()
	recs, err := m.fs.Store.Opens().Of(ctx, m.one.ID, m.src)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(recs, func(o entity.OpenRecord) bool { return o.Kind == entity.OpenCloneSource })
	if i < 0 {
		t.Fatal("the source holds no clone-kind open record after the crash")
	}
	hold := recs[i].ID
	m.begin(t)
	if err := m.writeErr(t, m.one.ID, m.src, 0); !isDelay(err, vfserr.DelayClone) {
		t.Errorf("a write into the source extent as the first call after Start: %v, want DelayClone", err)
	}
	m.run()
	m.cloneDone(t, m.src, m.dst)
	// The pending count drops once the run that released the hold has
	// answered; the queue parked with nothing pending is the item done.
	m.until(t, "the clone's removal item done", func() bool {
		return m.e.RemovalsPending() == 0 && m.e.LoopParked(m.one.ID)
	})
	if recs, err := m.fs.Store.Opens().Of(ctx, m.one.ID, m.src); err != nil {
		t.Fatal(err)
	} else if slices.ContainsFunc(recs, func(o entity.OpenRecord) bool { return o.Kind == entity.OpenCloneSource }) {
		t.Error("the source still holds the clone-kind open record once the clone is done")
	}
	if err := m.tb.Opens().CloneClose(ctx, hold); !errors.Is(err, openstate.ErrBadState) {
		t.Errorf("closing the clone's hold once the clone is done: %v, want ErrBadState, the hold released", err)
	}
	if got := m.readIn(t, m.one.ID, m.dst, 0, runLen); !bytes.Equal(got, m.want) {
		t.Error("the rebuilt clone's destination does not read the source")
	}
	if err := m.writeErr(t, m.one.ID, m.src, 0); err != nil {
		t.Errorf("a write into the source extent once the clone is done: %v", err)
	}
}

// A clone rebuilt from its removal runs no batch until open state serves its
// source's shard: it is removal_stalled after five backoffs of waiting,
// named by its destination, and cleared once the shard is served, after
// which it finishes.
func TestARebuiltCloneWaitsForItsSourcesShard(t *testing.T) {
	m := newRemovalCrash(t, false)
	resumed := m.content.resumed(m.dst)
	m.begin(t)
	m.run()
	// Each try waits out the conflict bound on the real clock.
	m.e.SetConflictBound(10 * time.Millisecond)
	m.until(t, "removal_stalled for the destination", func() bool { return m.e.RemovalStalled(m.dst) })
	if n := m.content.resumed(m.dst); n != resumed {
		t.Errorf("the clone's phase 2 ran %d times before its source's shard was served", n-resumed)
	}
	if !logged(m.logs, slog.LevelError, "removal_stalled", m.dst) {
		t.Error("no removal_stalled line at Error names the destination")
	}
	if err := m.writeErr(t, m.one.ID, m.src, 0); !isDelay(err, vfserr.DelayClone) {
		t.Errorf("a write into the source extent while the clone waits: %v, want DelayClone", err)
	}
	m.e.SetConflictBound(time.Minute)
	m.serve(t)
	m.cloneDone(t, m.src, m.dst)
	if m.e.RemovalStalled(m.dst) || !logged(m.logs, slog.LevelInfo, "removal_stalled cleared", m.dst) {
		t.Error("removal_stalled not cleared, at Info, once the source's shard was served")
	}
	if got := m.readIn(t, m.one.ID, m.dst, 0, runLen); !bytes.Equal(got, m.want) {
		t.Error("the rebuilt clone's destination does not read the source")
	}
}

// A Start that fails after it rebuilt a clone takes back what the rebuild put
// on the files, the destination's guard and both registrations, so Start runs
// again as on a new engine: it rebuilds the clone once more, without waiting
// on a guard the failed Start left, and the clone finishes with one
// registration on each file, not a stale pair that would answer DelayClone
// for good.
func TestAStartThatFailsAfterARebuildRunsAgain(t *testing.T) {
	m := newMarkerCrash(t, 0)
	m.content.listErr = errors.New("the listing failed")
	m.atRestart()
	if err := m.start(t); err == nil {
		t.Fatal("Start with a failing listing succeeded")
	}
	if s, _ := m.e.Registrations(m.src); s != 0 {
		t.Errorf("after the failed Start the source holds %d registrations, want 0", s)
	}
	if _, d := m.e.Registrations(m.dst); d != 0 {
		t.Errorf("after the failed Start the destination holds %d registrations, want 0", d)
	}

	m.content.listErr = nil
	m.j.Reopen()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := m.e.Start(ctx, append([]engine.Share{m.one, m.two}, m.more...)); err != nil {
		t.Fatalf("Start again after a failed one: %v", err)
	}
	s, _ := m.e.Registrations(m.src)
	_, d := m.e.Registrations(m.dst)
	if s != 1 || d != 1 {
		t.Errorf("the rebuilt clone holds %d source and %d destination registrations, want 1 and 1", s, d)
	}
	m.run()
	m.cloneDone(t, m.src, m.dst)
	if got := m.readIn(t, m.one.ID, m.dst, 0, 3*runLen); !bytes.Equal(got, m.want) {
		t.Error("the clone rebuilt by the second Start does not read the source at its asOf")
	}
}
