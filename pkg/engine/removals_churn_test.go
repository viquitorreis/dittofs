package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// churnFile is a file of the churn, and what it must read.
type churnFile struct {
	share engine.Share
	name  string
	id    entity.FileID
	want  []byte
	cut   []byte       // what it reads instead if the clone a Close cut short never began
	clone <-chan error // its clone's answer, while one runs onto it
	src   *churnFile   // that clone's source, held still until the answer
	gone  bool         // deleted
}

// churn runs random operations over the files of two shares, with the store
// refusing phases 1 at random, and keeps what each file must read.
type churn struct {
	*rig
	rng     *rand.Rand
	refuse  atomic.Bool
	files   []*churnFile
	unbound bool // share two is unbound
	step    int
}

const (
	churnSteps = 120
	churnFiles = 6
	churnSize  = 8 << 10 // the highest offset a write starts at
	churnWrite = 4 << 10 // the longest write
)

// free reports whether f may take a write: no clone runs from it or onto it.
// A phase 1 retry may hold its guard.
func (c *churn) free(f *churnFile) bool {
	if f.gone || f.clone != nil || c.unbound && f.share.ID == c.two.ID {
		return false
	}

	for _, o := range c.files {
		if o.src == f {
			return false
		}
	}

	return true
}

// still reports whether f may take any operation: it is free, and no phase 1
// retry holds it.
func (c *churn) still(f *churnFile) bool {
	return c.free(f) && !c.e.GuardHeld(f.id)
}

// answers takes the answers of the clones that ended.
func (c *churn) answers(t *testing.T) {
	t.Helper()

	for _, f := range c.files {
		if f.clone == nil {
			continue
		}

		select {
		case err := <-f.clone:
			switch {
			case err == nil:
			case c.unbound && isStale(err): // the Unbind came first
				f.want = f.cut
			default:
				t.Fatalf("step %d: a clone answered %v", c.step, err)
			}

			f.clone, f.src, f.cut = nil, nil, nil
		default:
		}
	}
}

// errorOf runs call on its own goroutine and answers where its error comes.
func errorOf(call func() error) <-chan error {
	out := make(chan error, 1)

	go func() {
		out <- call()
	}()

	return out
}

// finish runs call beside a clock that moves, as a call that waits for a
// retry needs, and answers its error.
func (c *churn) finish(t *testing.T, what string, call func() error) (err error) {
	t.Helper()

	done := errorOf(call)

	c.until(t, what, func() bool {
		select {
		case err = <-done:
			return true
		default:
			return false
		}
	})

	return err
}

// write writes random bytes to f, which a phase 1 retry may hold.
func (c *churn) write(t *testing.T, f *churnFile) {
	t.Helper()

	off := c.rng.IntN(churnSize)
	p := make([]byte, 1+c.rng.IntN(churnWrite))

	for i := range p {
		p[i] = fuzzByte(c.step, int64(off+i))
	}

	opts := engine.WriteOpts{
		Done: func() {},
	}

	if _, err := c.e.Write(t.Context(), f.share.ID, f.id, int64(off), p, opts); err != nil {
		t.Fatalf("step %d: Write = %v", c.step, err)
	}

	f.want = grown(f.want, off+len(p))
	copy(f.want[off:], p)
}

// grown is a copy of p of at least n bytes, zeros past its end.
func grown(p []byte, n int) []byte {
	out := make([]byte, max(len(p), n))
	copy(out, p)

	return out
}

// truncate cuts f at a random size.
func (c *churn) truncate(t *testing.T, f *churnFile) {
	t.Helper()

	if len(f.want) == 0 {
		return
	}

	size := c.rng.IntN(len(f.want))

	err := c.e.Truncate(t.Context(), f.share.ID, f.id, int64(size))
	if err != nil && !isDelay(err, vfserr.DelayConflict) {
		t.Fatalf("step %d: Truncate = %v", c.step, err)
	}

	f.want = slices.Clone(f.want[:size])
}

// cloneOnto starts a clone of all of src onto the start of f.
func (c *churn) cloneOnto(f, src *churnFile) {
	if len(src.want) == 0 {
		return
	}

	x := vfserr.Extent{
		Len: int64(len(src.want)),
	}
	f.clone = errorOf(func() error {
		return c.e.Clone(context.Background(), src.share.ID, src.id, f.share.ID, f.id, x)
	})
	f.src = src
	f.cut = f.want
	f.want = grown(f.want, len(src.want))
	copy(f.want, src.want)
}

// unbind unbinds share two, which is bound again at the next reopen.
func (c *churn) unbind(t *testing.T) {
	t.Helper()

	if c.unbound {
		return
	}

	// An Unbind waits for the clones in flight, for as long as the store
	// refuses them.
	c.refuse.Store(false)

	err := c.finish(t, "the Unbind", func() error {
		return c.e.Unbind(context.Background(), c.two.ID, false)
	})
	if err != nil {
		t.Fatalf("step %d: Unbind = %v", c.step, err)
	}

	c.unbound = true
}

// unlink removes f's only name, and releases its content.
func (c *churn) unlink(t *testing.T, f *churnFile) {
	t.Helper()

	ctx := t.Context()

	root, _, err := c.fs.Store.Files().Root(ctx, c.fs.Admin, f.share.ID)
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.fs.Store.Namespace().Unlink(ctx, c.fs.Admin, root, []byte(f.name), nil)
	if err != nil {
		t.Fatalf("step %d: Unlink = %v", c.step, err)
	}

	if _, err := c.e.Delete(ctx, f.share.ID, f.id); err != nil {
		t.Fatalf("step %d: Delete = %v", c.step, err)
	}

	f.gone = true
}

// held reports whether an open record, a clone's hold for one, still names f.
func (c *churn) held(t *testing.T, f *churnFile) bool {
	t.Helper()

	recs, err := c.fs.Store.Opens().Of(t.Context(), f.share.ID, f.id)
	if err != nil {
		t.Fatal(err)
	}

	return len(recs) > 0
}

// reopen closes the engine whatever still runs, and starts a new one over the
// same store and journal.
func (c *churn) reopen(t *testing.T) {
	t.Helper()

	// A file let go too soon keeps the last group commit from ever ending.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	if err := c.e.Close(ctx); err != nil {
		t.Fatalf("step %d: Close = %v", c.step, err)
	}

	var cut []*churnFile

	for _, f := range c.files {
		if f.clone == nil {
			continue
		}

		if err := returned(t, "a clone the restart cut", f.clone); err != nil {
			cut = append(cut, f)
		}

		f.clone, f.src = nil, nil
	}

	c.refuse.Store(false)
	c.restart(t)
	c.serveBoth(t)

	if err := c.start(t); err != nil {
		t.Fatalf("step %d: Start = %v", c.step, err)
	}

	c.run()

	c.unbound = false

	// A clone Close cut short is whole after the start, or never began.
	for _, f := range cut {
		c.settled(t, f)

		if got := c.content(t, f); bytes.Equal(got, f.cut) {
			f.want = f.cut
		}
	}
}

// serveBoth has open state serve the shards of both shares.
func (c *churn) serveBoth(t *testing.T) {
	t.Helper()

	for _, s := range []engine.Share{c.one, c.two} {
		if err := c.tb.Recovery().ServeShard(t.Context(), s.ID, s.Shard, 1); err != nil {
			t.Fatal(err)
		}
	}
}

// settled waits until nothing in memory holds f: no guard, no clone.
func (c *churn) settled(t *testing.T, f *churnFile) {
	t.Helper()
	c.until(t, fmt.Sprintf("file %v free at step %d", f.id, c.step), func() bool {
		src, dst := c.e.Registrations(f.id)

		return src == 0 && dst == 0 && !c.e.GuardHeld(f.id)
	})
}

// content is all f reads.
func (c *churn) content(t *testing.T, f *churnFile) []byte {
	t.Helper()

	p := make([]byte, churnSize+churnWrite)

	n, err := c.e.Read(t.Context(), f.share.ID, f.id, 0, p)
	if err != nil {
		t.Fatalf("step %d: Read = %v", c.step, err)
	}

	return p[:n]
}

// check waits until no removal is left unfinished and compares every file to
// what it must read.
func (c *churn) check(t *testing.T) {
	t.Helper()
	c.refuse.Store(false)
	c.until(t, "the clones' answers", func() bool {
		c.answers(t)

		return !slices.ContainsFunc(c.files, func(f *churnFile) bool {
			return f.clone != nil
		})
	})

	c.until(t, "every removal finished", func() bool {
		return len(c.unfinished(t, c.one)) == 0 && len(c.unfinished(t, c.two)) == 0
	})
	c.until(t, "no removal left in memory", func() bool {
		return c.e.SlotsInUse() == 0
	})

	for i, f := range c.files {
		c.settled(t, f)

		if f.gone {
			continue
		}

		if got := c.content(t, f); !bytes.Equal(got, f.want) {
			t.Errorf("step %d: file %d reads %d bytes that differ from the %d it must",
				c.step, i, len(got), len(f.want))
		}
	}
}

// one step of the churn.
func (c *churn) next(t *testing.T) {
	t.Helper()
	c.answers(t)
	c.refuse.Store(c.rng.IntN(2) == 0)

	f, src := c.files[c.rng.IntN(churnFiles)], c.files[c.rng.IntN(churnFiles)]

	switch op := c.rng.IntN(100); {
	case op < 5:
		c.reopen(t)
	case op < 12:
		c.unbind(t)
	case op < 25:
		c.clock.Advance(time.Duration(c.rng.IntN(8)) * time.Second)
	case !c.free(f):
	case op < 60:
		c.write(t, f)
	case !c.still(f):
	case op < 80:
		c.truncate(t, f)
	case op < 98:
		if src != f && src.share.ID == f.share.ID && c.still(src) {
			c.cloneOnto(f, src)
		}
	case !c.held(t, f):
		c.unlink(t, f)
	}
}

// Writes, truncates, clones and deletes at random over two shares, with
// phases 1 refused, one share unbound, and the engine closed and started again
// under them: once all is quiet every file reads what the
// operations left it, no file is guarded and no removal is owed, and a share
// dropped with retries waiting leaves no guard behind.
func TestRemovalsUnderChurnLoseNothing(t *testing.T) {
	for seed := range uint64(8) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newChurn(t, seed)

			for c.step = range churnSteps {
				c.next(t)
			}

			// Before the restart, whose recovery would mend what was lost.
			if !c.unbound {
				c.check(t)
			}

			c.reopen(t)
			c.check(t)
			c.dropTwo(t)
		})
	}
}

// newChurn starts an engine of two shares with the churn's files.
func newChurn(t *testing.T, seed uint64) *churn {
	t.Helper()

	c := &churn{
		rng: rand.New(rand.NewPCG(seed, 0)),
	}
	refused := func(d *engine.Deps) {
		onRemove(func(
			ctx context.Context, next engine.Existence, s entity.ShareID, f entity.FileID,
			epoch uint64, op metadata.RemoveOp, pending []metadata.PendingOp,
		) error {
			if c.refuse.Load() {
				return metadata.ErrConflict
			}

			return next.Remove(ctx, s, f, epoch, op, pending, nil)
		})(d)
		onClone(func(
			ctx context.Context, next engine.Existence, op metadata.CloneOp,
			pending []metadata.PendingOp,
		) error {
			if c.refuse.Load() {
				return metadata.ErrConflict
			}

			return next.Clone(ctx, op, pending)
		})(d)
	}

	c.rig = newRig(t, withOpenState(), withStartDeps(refused))
	c.serveBoth(t)

	for i := range churnFiles {
		s := c.one
		if i%2 == 1 {
			s = c.two
		}

		name := fmt.Sprintf("churn%d", i)
		c.files = append(c.files, &churnFile{
			share: s,
			name:  name,
			id:    c.fileIn(t, s, name),
		})
	}

	c.begin(t)
	c.run()

	return c
}

// dropTwo drops share two with a truncate of each of its files waiting for its
// retry.
func (c *churn) dropTwo(t *testing.T) {
	t.Helper()
	c.refuse.Store(true)

	for _, f := range c.files {
		if f.share.ID == c.two.ID && !f.gone {
			c.truncate(t, f)
		}
	}

	if err := c.e.Unbind(t.Context(), c.two.ID, false); err != nil {
		t.Fatalf("the last Unbind = %v", err)
	}

	if err := c.e.Drop(t.Context(), c.two.ID, c.two.Tag); err != nil {
		t.Fatalf("Drop = %v", err)
	}

	for i, f := range c.files {
		if c.e.GuardHeld(f.id) {
			t.Errorf("file %d is guarded after the Drop", i)
		}
	}

	if got := c.e.SlotsInUse(); got != 0 {
		t.Errorf("%d removals counted in memory after the Drop, want 0", got)
	}
}
