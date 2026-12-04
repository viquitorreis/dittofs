package node_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/cubbit/dittofs/internal/node"
	"github.com/cubbit/dittofs/internal/node/nodetest"
	"github.com/cubbit/dittofs/pkg/journal/journaltest/raw"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// damageJournal plants, in the stopped node's device, a segment cut short and
// the one after it, which names it: the journal then opens owing the
// metadata reconcile.
func damageJournal(t *testing.T, h *nodetest.Harness, dev string) {
	t.Helper()

	id, err := h.Store().Lifecycle().JournalID(t.Context(), h.NodeID(), entity.JournalDir(dev))
	if err != nil {
		t.Fatalf("read the journal identity: %v", err)
	}

	names, err := filepath.Glob(filepath.Join(dev, "*.seg"))
	if err != nil {
		t.Fatal(err)
	}

	var n uint64

	for _, name := range names {
		var got uint64
		if _, err := fmt.Sscanf(filepath.Base(name), "%020d.seg", &got); err != nil {
			t.Fatalf("segment name %q: %v", name, err)
		}

		n = max(n, got)
	}

	plant := func(seg uint64, b []byte) {
		if err := os.WriteFile(filepath.Join(dev, fmt.Sprintf("%020d.seg", seg)), b, 0o600); err != nil {
			t.Fatalf("plant segment %d: %v", seg, err)
		}
	}

	plant(n+1, make([]byte, 20))
	plant(n+2, raw.SegmentHeader{Identity: id, ID: n + 2, Predecessor: n + 1}.Bytes())
}

// keptRefused reports whether the engine's Stats name share id refused.
func keptRefused(h *nodetest.Harness, id entity.ShareID) bool {
	return h.Node().Engine().Stats().Shares[id].Refused != nil
}

// A node over a journal that owes the metadata reconcile starts, refuses the
// share that stays after every start, and still finishes the removal of the
// other: at its mark, found by Start and run at its step 3, and midway, begun
// on the refused node and cut by a restart.
func TestAShareIsRemovedFromAJournalThatOwesAReconcile(t *testing.T) {
	for _, midway := range []bool{false, true} {
		name := "at its mark"
		if midway {
			name = "midway"
		}

		t.Run(name, func(t *testing.T) {
			var dev string

			h := nodetest.New(
				t,
				nodetest.Watch(),
				nodetest.WithNew(func(cfg node.Config) (*node.Node, error) {
					dev = cfg.Bootstrap.Journals[0].Path

					return node.New(cfg)
				}),
			)

			if err := h.Node().Start(t.Context()); err != nil {
				t.Fatalf("Start over a healthy journal: %v", err)
			}

			// Restart stops this node; the cleanup does it when the test fails first.
			first := h.Node()
			t.Cleanup(func() {
				_ = first.Stop(context.Background())
			})

			configure(t, h, storeA)
			sh := createShare(t, h, "sh", storeA)
			kept := createShare(t, h, "kept", storeA)
			caughtUp(t, h)
			h.Restart(t)
			damageJournal(t, h, dev)

			var op entity.Operation

			if midway {
				g := gateRunner(h)
				defer g.release()

				if err := h.Node().Start(t.Context()); err != nil {
					t.Fatalf("Start over a journal that owes a reconcile: %v", err)
				}

				if !keptRefused(h, kept.ID) {
					t.Fatal("the first start serves the share that stays, want it refused")
				}

				op = deleteShare(t, h, sh)
				g.took(t)
				g.offloaded(t, sh.ID)
				h.Restart(t)
			} else {
				op = deleteShare(t, h, sh)
			}

			started(t, h)

			if !keptRefused(h, kept.ID) {
				t.Error("the last start serves the share that stays, want it refused")
			}

			if got := ended(t, h, op.ID); got.State != entity.OpSucceeded {
				t.Errorf("the deletion ended %v, want %v", got.State, entity.OpSucceeded)
			}
		})
	}
}
