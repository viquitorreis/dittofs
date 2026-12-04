package engine_test

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/engine/enginetest"
	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// owedStarter is a starter whose journal opens owing the metadata reconcile,
// closed with the test.
func owedStarter(t *testing.T, opts ...starterOption) *starter {
	t.Helper()

	s := newStarter(t, opts...)
	s.closeAtEnd(t)
	s.j.OweReconcile()

	return s
}

// lateShare is a share the store gains after Start.
func lateShare(t *testing.T, s *starter) engine.Share {
	t.Helper()

	return enginetest.AddShare(t, s.fs.Store, "late", 1<<30)
}

// A journal that opens owing the metadata reconcile is kept open and serves
// none of its shares: Start succeeds, Stats names each share refused and
// raises journal_unreconciled, and a write answers retry-later, so content a
// lost range replaced is never read as current (RFC 8 §2.5).
func TestStartRefusesTheSharesOfAJournalThatOwesAReconcile(t *testing.T) {
	s := owedStarter(t)

	if err := s.start(t); err != nil {
		t.Fatalf("Start = %v, want nil: a journal owing a reconcile does not stop the node", err)
	}

	st := s.e.Stats()

	if got := st.Journals[startDevice].ID; got != s.id {
		t.Errorf("the device's journal ID = %v, want the open journal's %v", got, s.id)
	}

	for _, sh := range []engine.Share{s.one, s.two} {
		got := st.Shares[sh.ID]
		if got.Device != startDevice || !errors.Is(got.Refused, engine.ErrReconcileOwed) {
			t.Errorf("share %v: device %q, refused %v; want %q and ErrReconcileOwed",
				sh.ID, got.Device, got.Refused, startDevice)
		}

		if err := s.write(t, sh.ID); !isDelay(err, vfserr.DelayFrozen) {
			t.Errorf("a write on share %v = %v, want ErrDelay(DelayFrozen)", sh.ID, err)
		}

		if !warned(s.logs, sh.ID, startDevice) {
			t.Errorf("no Warn names share %v as refused", sh.ID)
		}
	}

	conds := st.Journals[startDevice].Conditions
	if len(conds) != 1 {
		t.Fatalf(
			"%d conditions on the device, want exactly journal_unreconciled: %+v",
			len(conds),
			conds,
		)
	}

	c := conds[0]
	if !strings.Contains(c.Detail, "the debt comes from an earlier open") {
		t.Errorf("Detail = %q, want it to say the debt comes from an earlier open", c.Detail)
	}

	if c.Name != "journal_unreconciled" || c.Subject.Scope != engine.ScopeJournal ||
		c.Subject.Name != startDevice || c.Subject.ID != hex.EncodeToString(s.id[:]) ||
		!errors.Is(c.Cause, engine.ErrReconcileOwed) || strings.Contains(c.Detail, "retried") {
		t.Errorf("condition = %+v, want journal_unreconciled of the device, not retried", c)
	}

	js := st.Journals[startDevice].Stats
	if js == nil || !js.Recovery.Owed {
		t.Errorf("the journal's Stats = %+v, want the open journal's, owing the reconcile", js)
	}
}

// No retry is armed, because no retry could clear a debt the disk keeps. The
// retry's timer is armed by another goroutine after Start returns, so the
// test closes the engine, which arms one timer of its own, and counts them.
func TestAJournalThatOwesAReconcileArmsNoRetry(t *testing.T) {
	s := newStarter(t)
	s.j.OweReconcile()

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	if err := s.e.Close(context.Background()); err != nil {
		t.Fatalf("Close = %v", err)
	}

	if got := s.clock.Pending(); got != 1 {
		t.Errorf("%d timers pending after Close, want 1: Close's own stop bound", got)
	}

	if got := len(s.openCalls()); got != 1 {
		t.Errorf("%d opens, want exactly 1", got)
	}
}

// A share created after the start is refused too, and recorded as refused so
// the node treats it as final, not as one to retry.
func TestABindOverAJournalThatOwesAReconcileIsRefused(t *testing.T) {
	s := owedStarter(t)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	late := lateShare(t, s)

	for range 2 {
		err := s.e.Bind(t.Context(), late)
		if !errors.Is(err, vfserr.ErrUnavailable) || !errors.Is(err, engine.ErrReconcileOwed) {
			t.Fatalf("Bind = %v, want ErrUnavailable and ErrReconcileOwed", err)
		}
	}

	if got := s.refused(late.ID); !errors.Is(got, engine.ErrReconcileOwed) {
		t.Errorf("Stats names the late share refused with %v, want ErrReconcileOwed", got)
	}

	if err := s.write(t, late.ID); !isDelay(err, vfserr.DelayFrozen) {
		t.Errorf("a write on the late share = %v, want ErrDelay(DelayFrozen)", err)
	}
}

// A share the start refused is not promised to be served at the next start:
// the debt outlives a restart.
func TestABindOfAShareRefusedForAReconcileMakesNoFalsePromise(t *testing.T) {
	s := owedStarter(t)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	err := s.e.Bind(t.Context(), s.one)
	if !errors.Is(err, vfserr.ErrUnavailable) || strings.Contains(err.Error(), "next start") {
		t.Errorf("Bind = %v, want ErrUnavailable that does not promise the next start", err)
	}
}

// A refused share can still be removed: its tag is forgotten, and the other
// share's data stays.
func TestARefusedShareOfAJournalOwingAReconcileCanBeRemoved(t *testing.T) {
	s := owedStarter(t)
	s.seed(t, s.one.Tag)
	s.seed(t, s.two.Tag)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	if err := s.e.Unbind(t.Context(), s.one.ID, false); err != nil {
		t.Fatalf("Unbind = %v, want nil", err)
	}

	if err := s.e.Drop(t.Context(), s.one.ID, s.one.Tag); err != nil {
		t.Fatalf("Drop = %v, want nil", err)
	}

	held := s.j.Stats().Shares
	if got := held[s.one.Tag].HeldBytes; got != 0 {
		t.Errorf("the removed share holds %d bytes, want 0", got)
	}

	if got := held[s.two.Tag].HeldBytes; got != 1 {
		t.Errorf("the other share holds %d bytes, want 1", got)
	}

	if err := s.e.Bind(t.Context(), s.one); !errors.Is(err, vfserr.ErrStale) {
		t.Errorf("Bind of the removed share = %v, want ErrStale", err)
	}
}

// Live tags are not reported as ownerless: only the tag no share has is
// stranded.
func TestAJournalOwingAReconcileStrandsOnlyTheUnclaimedTag(t *testing.T) {
	s := owedStarter(t)
	s.seed(t, s.one.Tag)
	s.seed(t, s.two.Tag)
	s.seed(t, 77)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	if got := s.j.Stranded(); len(got) != 1 || got[0] != 77 {
		t.Errorf("stranded = %v, want [77]", got)
	}
}

// A share whose removal finished before the start has its tag forgotten even
// when the journal owes a reconcile.
func TestAJournalOwingAReconcileForgetsAFinishedRemovalsTag(t *testing.T) {
	s := owedStarter(t)
	gone := s.removing(t, "gone", entity.TagForgotten)
	s.seed(t, gone.Tag)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	if got := s.j.Stats().Shares[gone.Tag].HeldBytes; got != 0 {
		t.Errorf("the finished removal's tag holds %d bytes, want 0", got)
	}
}

// A journal that cannot be opened at first and opens owing the reconcile at
// the retry ends the retry: the shares are refused for the debt, each logged,
// and a share created later is refused too.
func TestARetriedOpenOverAJournalThatOwesAReconcileEndsTheRetry(t *testing.T) {
	s := owedStarter(t, withOpens(unsuitable()))

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	s.retry(t, retryEvery)
	eventually(t, "journal_unreconciled is raised", func() bool {
		_, ok := conditionOf(s.e.Stats(), "journal_unreconciled")

		return ok
	})

	if _, ok := conditionOf(s.e.Stats(), "journal_unsuitable"); ok {
		t.Error("journal_unsuitable stays raised after the retry opened the journal")
	}

	if got := s.clock.Pending(); got != 0 {
		t.Errorf("%d timers pending, want 0: no retry can clear the debt", got)
	}

	for _, sh := range []engine.Share{s.one, s.two} {
		if got := s.refused(sh.ID); !errors.Is(got, engine.ErrReconcileOwed) {
			t.Errorf("share %v refused with %v, want ErrReconcileOwed", sh.ID, got)
		}

		n := 0

		for _, r := range s.logs.warnings() {
			if attr(r, "share") == sh.ID.String() &&
				attr(r, "err") == engine.ErrReconcileOwed.Error() {
				n++
			}
		}

		if n != 1 {
			t.Errorf("%d Warn lines name share %v refused for the debt, want 1", n, sh.ID)
		}
	}

	late := lateShare(t, s)
	if err := s.e.Bind(t.Context(), late); !errors.Is(err, engine.ErrReconcileOwed) {
		t.Errorf("Bind of a late share = %v, want ErrReconcileOwed", err)
	}
}

// A journal that owes nothing is served as before.
func TestAJournalThatOwesNothingIsServed(t *testing.T) {
	s := newStarter(t)
	s.closeAtEnd(t)

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	for _, sh := range []engine.Share{s.one, s.two} {
		if err := s.write(t, sh.ID); err != nil {
			t.Errorf("a write on share %v = %v, want nil", sh.ID, err)
		}
	}

	if _, ok := conditionOf(s.e.Stats(), "journal_unreconciled"); ok {
		t.Error("journal_unreconciled raised over a journal that owes nothing")
	}
}

// Close closes the journal a refusal for the debt left open.
func TestCloseClosesAJournalThatOwesAReconcile(t *testing.T) {
	s := newStarter(t)
	s.j.OweReconcile()

	if err := s.start(t); err != nil {
		t.Fatal(err)
	}

	if err := s.e.Close(t.Context()); err != nil {
		t.Fatalf("Close = %v", err)
	}

	if _, err := s.j.FakeJournal.Share(9, 0, journal.Version{}); !errors.Is(
		err,
		journal.ErrClosed,
	) {
		t.Errorf("a share of the journal after Close = %v, want ErrClosed", err)
	}
}
