package metadata

import (
	"context"
	"fmt"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
)

// lateConflict fails the next View's first attempt with a conflict once its
// function has done every read, running between before the retry.
type lateConflict struct {
	kv.KV
	between func()
}

func (l *lateConflict) View(ctx context.Context, fn func(kv.Reader) error) error {
	between := l.between
	l.between = nil
	return l.KV.View(ctx, func(r kv.Reader) error {
		err := fn(r)
		if between == nil {
			return err
		}
		between()
		between = nil
		return kv.ErrConflict
	})
}

// A read a conflict runs again answers what one run does: nothing the first
// run gathered is left in the answer.
func TestReadsAnswerAlikeAfterARetry(t *testing.T) {
	ctx := context.Background()
	lc := &lateConflict{}
	f := newContentFix(t, func(db kv.KV) kv.KV { lc.KV = db; return lc })
	a := chunk(1)
	file := f.file(mib)
	f.commit(file, carry(a), ref(0, mib, a, 1, 1))
	f.commit(f.file(mib), carry(a), ref(0, mib, a, 1, 1)) // its block is born retired, due at once
	// A count Check reports.
	rec, _ := f.chunkRec(a)
	rec.Refcount++
	rows(t, f.s, chunkKey(f.ns, a), encodeChunk(rec))

	blocks := f.s.Blocks(f.ns)
	for _, c := range []struct {
		name string
		read func() (n int, answer string)
	}{
		{"ShareIndex.List", func() (int, string) {
			v, shares, err := f.s.ShareIndex().List(ctx)
			return len(shares), fmt.Sprint(v, shares, err)
		}},
		{"Blocks.Due", func() (n int, answer string) {
			for name, err := range blocks.Due(ctx, f.clk.now().Add(storeTimeLead)) {
				n++
				answer += fmt.Sprintln(name, err)
			}
			return n, answer
		}},
		{"Blocks.Holders", func() (n int, answer string) {
			for h, err := range blocks.Holders(ctx, a) {
				n++
				answer += fmt.Sprintln(h, err)
			}
			return n, answer
		}},
		{"Inspect.Refs", func() (n int, answer string) {
			for c, err := range f.s.Inspect().Refs(ctx, f.share, file, 0) {
				n++
				answer += fmt.Sprintln(c, err)
			}

			return n, answer
		}},
		{"Check", func() (int, string) {
			err := f.s.Check(ctx)
			if err == nil {
				return 0, ""
			}
			return 1, err.Error()
		}},
	} {
		n, want := c.read()
		if n == 0 {
			t.Fatalf("%s found nothing, so a rerun could repeat nothing", c.name)
		}
		lc.between = func() {}
		if _, got := c.read(); got != want {
			t.Errorf("%s run again after a conflict = %s, want %s", c.name, got, want)
		}
	}

	if err := f.s.Content().Intend(ctx, f.ns, f.name(), Intent{Domain: DomainShard}); err != nil {
		t.Fatal(err)
	}
	lc.between = func() {}
	if n, err := blocks.AbandonShardIntents(ctx); err != nil || n != 1 {
		t.Errorf("AbandonShardIntents run again after a conflict = %d, %v; want 1", n, err)
	}
}

// A run that a truncate empties between a read's two attempts is empty, not
// the first attempt's.
func TestAllocationForgetsAConflictedRun(t *testing.T) {
	lc := &lateConflict{}
	f := newContentFix(t, func(db kv.KV) kv.KV { lc.KV = db; return lc })
	file := f.file(mib)
	x := f.get(file)
	lc.between = func() {
		x.Size = 0
		rows(t, f.s, fileKey(f.share, file), encodeFile(x))
	}
	run, _, err := f.s.Existence().Allocation(context.Background(), f.share, file, 0, 0)
	if err != nil || run != (entity.Extent{}) {
		t.Errorf("Allocation of a file emptied before the retry = %v, %v; want an empty run", run, err)
	}
}

// Delete allowed through the parent is decided again on a retry: an entry
// gone by then no longer grants it.
func TestDeleteThroughParentDecidedAgainOnRetry(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name  string
		grant func(Files, entity.Identity, entity.Handle, entity.Handle, []byte) (bool, error)
	}{
		{"Authorize", func(fs Files, id entity.Identity, h, via entity.Handle, name []byte) (bool, error) {
			err := fs.Authorize(ctx, id, h, via, name, entity.Delete)
			if merrs.IsAccessDeniedError(err) {
				return false, nil
			}
			return err == nil, err
		}},
		{"Granted", func(fs Files, id entity.Identity, h, via entity.Handle, _ []byte) (bool, error) {
			got, err := fs.Granted(ctx, id, h, via, entity.Delete)
			return got == entity.Delete, err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			lc := &lateConflict{}
			f := newContentFix(t, func(db kv.KV) kv.KV { lc.KV = db; return lc })
			cp := f.s.ControlPlane()
			alice := entity.User{Principal: entity.NewUser(), Name: "alice"}
			if _, err := cp.PutUser(ctx, alice, 0, entity.Alloc{}); err != nil {
				t.Fatal(err)
			}
			if _, err := cp.SetGrant(ctx, entity.ShareGrant{Share: f.share, Principal: alice.Principal, Access: entity.AccessReadWrite}, 0); err != nil {
				t.Fatal(err)
			}
			file := f.file(0)
			var entry []byte
			var rootID entity.FileID
			if err := f.s.kv.View(ctx, func(r kv.Reader) (err error) {
				entry, rootID, err = f.entryOf(r, file)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			root := f.get(rootID)
			root.Mode = 0o777
			rows(t, f.s, fileKey(f.share, rootID), encodeFile(root))

			id := entity.Identity{Principal: alice.Principal}
			h, via, name := entity.NewHandle(f.share, file), entity.NewHandle(f.share, rootID), []byte(file.String())
			if ok, err := c.grant(f.s.Files(), id, h, via, name); err != nil || !ok {
				t.Fatalf("delete through the parent = %v, %v; want it granted while the entry stands", ok, err)
			}
			lc.between = func() {
				if err := lc.Update(ctx, func(tx kv.Txn) error { return tx.Delete(entry) }); err != nil {
					t.Fatal(err)
				}
			}
			if ok, err := c.grant(f.s.Files(), id, h, via, name); err != nil || ok {
				t.Errorf("delete after the entry went before the retry = %v, %v; want it denied", ok, err)
			}
		})
	}
}
