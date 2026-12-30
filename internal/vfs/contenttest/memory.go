package contenttest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/cubbit/dittofs/pkg/engine"
	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// Clock is the time Memory stamps its operations and versions with.
type Clock interface{ Now() time.Time }

// Memory is Content held in memory: every write is durable once staged, so a
// Commit only answers, and nothing is lost but by Lose. A file's operations
// stay pending, in its Overlay and holding their writes' Dones, until
// CommitExistence or Delete commits them; over a store, CommitExistence
// commits them to its File records too. A share answers only once bound, and
// a file only through the share it was first named with.
//
// ponytail: one lock serves every share and file, one more serialises every
// existence commit and release, and a file's bytes are held whole, a sparse
// file costing its size. Split the locks per file, or keep extents, if a
// test's load or sizes ever show in its run time.
type Memory struct {
	clock Clock
	store *metadata.Store // nil: an existence commit is kept nowhere but here
	// commits serialises existence commits and releases, as the engine's
	// file guard does, so no two take the same pending operations.
	commits sync.Mutex
	mu      sync.Mutex
	shares  map[entity.ShareID]*journal
	files   map[entity.FileID]*file
	owners  map[entity.FileID]entity.ShareID // the share each file was first named with
	// released holds each file whose release committed: a Read of a byte or
	// an Allocation of it answers ErrStale, as the engine's do once phase 1
	// has committed, rather than reading an empty file.
	released map[entity.FileID]bool
	pause    func() // PauseCopy's wait, which the next copy takes
}

var _ Content = (*Memory)(nil)

// journal is a bound share's: the last version it issued and its loss
// generation, which its verifier carries.
type journal struct {
	last, gen uint64
}

// file is one file's content: its bytes, which of them are data rather than
// hole, its pending operations in version order, and its loss sequence.
type file struct {
	b    []byte
	data []bool
	ops  []op
	loss uint64
}

// op is one pending operation as Overlay replays it.
type op struct {
	truncate bool
	grow     bool               // a clone's raise of the size to its end, past its last data run
	size     int64              // a truncate's size; else the end of the bytes it changed, 0 for none
	x        entity.Extent      // the bytes a write or clone changed, or the extent a removal cuts
	cut      entity.RemovalKind // a shrinking truncate's or a deallocate's; zero for any other
	at       time.Time
	mtime    bool // it moves the modification time
	version  uint64
	done     func()
}

// New is a Memory with no share bound, reading clock.
func New(clock Clock) *Memory {
	return &Memory{clock: clock, shares: map[entity.ShareID]*journal{}, files: map[entity.FileID]*file{}, owners: map[entity.FileID]entity.ShareID{}, released: map[entity.FileID]bool{}}
}

// NewOver is a Memory whose existence commits reach st's File records, as the
// engine's do: a filesystem over it reads a file's size and times from st once
// its operations are no longer pending. Every file it commits must have a
// record there.
func NewOver(clock Clock, st *metadata.Store) *Memory {
	m := New(clock)
	m.store = st
	return m
}

// Bind makes s served: before it, every call naming s answers a Delay with
// DelayFrozen, as the engine answers a share with no binding.
func (m *Memory) Bind(s entity.ShareID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shares[s] == nil {
		m.shares[s] = &journal{last: uint64(max(m.clock.Now().UnixNano(), 0))}
	}
}

// Lose is a loss of file f of share s, as a failed sync window reports one:
// it raises the share's loss generation, changing its verifier, and f's loss
// sequence.
//
// ponytail: a loss drops no byte, as every write here is durable once staged;
// drop the file's pending writes, calling their Dones, once a test needs to
// read what a loss took.
func (m *Memory) Lose(s entity.ShareID, f entity.FileID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j := m.shares[s]; j != nil {
		j.gen++
		m.file(f).loss++
	}
}

// PauseCopy arms the next copy or clone to wait once its first extent is
// staged, holding none of Memory's locks: staged is closed when it waits
// there, and release, which may be called again, lets it finish. It is how a
// test puts a loss between a copy's first chunk and its answer.
func (m *Memory) PauseCopy() (staged <-chan struct{}, release func()) {
	s, r := make(chan struct{}), make(chan struct{})
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pause = func() { close(s); <-r }
	return s, sync.OnceFunc(func() { close(r) })
}

// bound is s's journal for a call naming f: the Delay of a share with no
// binding, or ErrCorrupt for a file first named through another share, as
// the engine answers a file another share's journal holds. The caller holds
// mu.
//
// decision: any call naming f through a bound share makes it that share's,
// where the engine's journal claims a file only at a write or removal. A
// test naming one file through two shares is wrong whichever call does it;
// claim at a write or removal only if a test ever needs a draw or read
// through one share before another writes.
func (m *Memory) bound(s entity.ShareID, f entity.FileID) (*journal, error) {
	j := m.shares[s]
	if j == nil {
		return nil, &vfs.Delay{Cause: vfs.DelayFrozen}
	}
	if was, ok := m.owners[f]; ok && was != s {
		return nil, fmt.Errorf("contenttest: file %v is share %v's, named through %v: %w", f, was, s, vfs.ErrCorrupt)
	}
	m.owners[f] = s
	return j, nil
}

// file is f's content, created empty. The caller holds mu.
func (m *Memory) file(f entity.FileID) *file {
	fl := m.files[f]
	if fl == nil {
		fl = &file{}
		m.files[f] = fl
	}
	return fl
}

// draw is j's next version: one above the last it issued, counted on from
// the clock's nanoseconds at the bind, as the journal counts on from its
// floor, one per operation, while the store stamps its records with the
// time. The caller holds mu.
func (m *Memory) draw(j *journal) uint64 {
	j.last++
	return j.last
}

// stage appends o to f's pending operations at j's next version. The caller
// holds mu.
func (m *Memory) stage(j *journal, fl *file, o op) {
	o.at, o.version = m.clock.Now(), m.draw(j)
	fl.ops = append(fl.ops, o)
}

func verifier(j *journal) vfs.Verifier {
	var v vfs.Verifier
	binary.BigEndian.PutUint64(v[:], j.gen+1) // never the zero verifier, which a reply holding none carries
	return v
}

// outside reports whether [off, off+n) is no range of a file.
func outside(off, n int64) bool { return off < 0 || n < 0 || n > math.MaxInt64-off }

// grow extends fl with hole to at least n bytes, appended as zeros over any
// capacity a truncate left, never re-exposing what it cut.
func (fl *file) grow(n int64) {
	if d := n - int64(len(fl.b)); d > 0 {
		fl.b = append(fl.b, make([]byte, d)...)
		fl.data = append(fl.data, make([]bool, d)...)
	}
}

func (m *Memory) Draw(ctx context.Context, s entity.ShareID, f entity.FileID) (entity.JournalVersion, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, err := m.bound(s, f)
	if err != nil {
		return entity.JournalVersion{}, err
	}
	return entity.VersionOf(m.draw(j)), nil
}

func (m *Memory) Write(ctx context.Context, s entity.ShareID, f entity.FileID, off int64, p []byte, o engine.WriteOpts) (vfs.Verifier, error) {
	if outside(off, int64(len(p))) {
		return vfs.Verifier{}, vfs.ErrInvalid
	}
	m.mu.Lock()
	j, err := m.bound(s, f)
	if err != nil {
		m.mu.Unlock()
		return vfs.Verifier{}, err
	}
	v := verifier(j)
	if len(p) == 0 { // stages nothing, so nothing commits it
		m.mu.Unlock()
		if o.Done != nil {
			o.Done()
		}
		return v, nil
	}
	fl := m.file(f)
	end := off + int64(len(p))
	fl.grow(end)
	copy(fl.b[off:], p)
	for i := off; i < end; i++ {
		fl.data[i] = true
	}
	m.stage(j, fl, op{size: end, x: entity.ExtentOf(off, end), mtime: o.Suspend&entity.TimeModify == 0, done: o.Done})
	m.mu.Unlock()
	return v, nil
}

func (m *Memory) Commit(ctx context.Context, s entity.ShareID, f entity.FileID, off, n int64) (vfs.Verifier, uint64, error) {
	if outside(off, n) {
		return vfs.Verifier{}, 0, vfs.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	j, err := m.bound(s, f)
	if err != nil {
		return vfs.Verifier{}, 0, err
	}
	return verifier(j), m.file(f).loss, nil
}

// CommitExistence commits f's pending operations, calling their writes'
// Dones once committed. Over a store it first commits them to f's File
// record; one that fails leaves them pending, to commit again, as the store
// skips what it has already applied.
func (m *Memory) CommitExistence(ctx context.Context, s entity.ShareID, f entity.FileID) error {
	ops, err := m.commitExistence(ctx, s, f)
	finish(ops) // after the commits lock, as the engine runs Dones after its guard: a Done may commit another file
	return err
}

// commitExistence commits f's pending operations and answers them, under
// the commits lock.
func (m *Memory) commitExistence(ctx context.Context, s entity.ShareID, f entity.FileID) ([]op, error) {
	m.commits.Lock()
	defer m.commits.Unlock()
	m.mu.Lock()
	if _, err := m.bound(s, f); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	fl := m.file(f)
	ops := fl.ops
	m.mu.Unlock()
	if m.store != nil {
		if err := m.commit(ctx, s, f, ops); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	fl.ops = fl.ops[len(ops):] // what was staged meanwhile stays pending
	m.mu.Unlock()
	return ops, nil
}

// commit applies ops to f's File record in st, in version order: each write,
// clone and growing truncate as the store's pending operation, each removal
// through the store's Remove, with the operations before it, then its phase
// 2, as the engine runs them.
//
// decision: a clone or copy commits as one write per data run it copied, then
// a truncate up to its end, which set the size, times and charge the store's
// clone does, rather than as the store's clone, which adopts the source's
// chunks: Memory carves none. A hole copied over the destination's data is
// the one difference: Allocation answers it a hole, the store keeps it
// charged, as nothing cuts it. Commit it as a clone once Memory keeps chunks.
//
// ponytail: no write names the earlier pending writes it overlaps (the
// store's Over), so no overwrite record covers them; nothing reads one
// without chunks. Compute them once Memory keeps chunks.
func (m *Memory) commit(ctx context.Context, s entity.ShareID, f entity.FileID, ops []op) error {
	x, c := m.store.Existence(), m.store.Content()
	var pending []metadata.PendingOp
	for _, o := range ops {
		p := metadata.PendingOp{Version: entity.VersionOf(o.version), Kind: metadata.OpWrite, Extent: o.x, Ctime: o.at}
		if o.mtime {
			p.Mtime = o.at
		}
		switch {
		case o.cut != 0:
			r := metadata.RemoveOp{Version: p.Version, Kind: o.cut, Extent: o.x, Time: o.at}
			if !o.mtime {
				r.Suspend = entity.TimeModify
			}
			if err := x.Remove(ctx, s, f, 0, r, pending, nil); err != nil {
				return err
			}
			pending = nil
			if _, err := c.Resume(ctx, s, f, entity.JournalVersion{}); err != nil {
				return err
			}
			if err := c.PruneRemovals(ctx, s, f, p.Version); err != nil {
				return err
			}
			continue
		case o.truncate, o.grow:
			p.Kind, p.Extent, p.Size = metadata.OpGrow, entity.Extent{}, o.size
		}
		pending = append(pending, p)
	}
	if len(pending) == 0 {
		return nil
	}
	failed, err := x.Commit(ctx, []metadata.PendingExistence{{Share: s, File: f, Ops: pending}}, nil)
	if err == nil {
		err = failed[f]
	}
	return err
}

// finish calls the Done of each of ops' writes.
func finish(ops []op) {
	for _, o := range ops {
		if o.done != nil {
			o.done()
		}
	}
}

// AwaitClones answers nil at once: Memory's Clone and Copy run whole under
// its lock, so no clone is ever running when another call can look.
func (m *Memory) AwaitClones(context.Context, entity.FileID) error { return nil }

func (m *Memory) LossSeq(s entity.ShareID, f entity.FileID) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.bound(s, f); err != nil {
		return 0
	}
	return m.file(f).loss
}

func (m *Memory) Read(ctx context.Context, s entity.ShareID, f entity.FileID, off int64, dst []byte) (int, error) {
	if outside(off, int64(len(dst))) {
		return 0, vfs.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.bound(s, f); err != nil {
		return 0, err
	}
	if m.released[f] && len(dst) > 0 {
		return 0, vfs.ErrStale
	}
	b := m.file(f).b
	if off >= int64(len(b)) {
		return 0, nil
	}
	return copy(dst, b[off:]), nil
}

// Truncate stages the new size. Over a store a shrinking one then commits
// f's pending existence, as the engine's removal does (RFC 8 §8.1).
func (m *Memory) Truncate(ctx context.Context, s entity.ShareID, f entity.FileID, size int64) error {
	if size < 0 {
		return vfs.ErrInvalid
	}
	m.mu.Lock()
	j, err := m.bound(s, f)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	fl := m.file(f)
	o := op{truncate: true, size: size, mtime: engine.Suspended(ctx)&entity.TimeModify == 0}
	if size < int64(len(fl.b)) {
		fl.b, fl.data = fl.b[:size], fl.data[:size]
		o.cut, o.x = entity.RemoveTruncate, entity.ExtentOf(size, entity.EndOfFile)
	}
	fl.grow(size)
	m.stage(j, fl, o)
	m.mu.Unlock()
	if o.cut != 0 && m.store != nil {
		return m.CommitExistence(ctx, s, f)
	}
	return nil
}

// Deallocate stages the removal of [off, off+n). Over a store it then
// commits f's pending existence, as the engine's removal does (RFC 8 §8.1).
func (m *Memory) Deallocate(ctx context.Context, s entity.ShareID, f entity.FileID, off, n int64) error {
	if outside(off, n) {
		return vfs.ErrInvalid
	}
	m.mu.Lock()
	j, err := m.bound(s, f)
	if err != nil || n == 0 {
		m.mu.Unlock()
		return err
	}
	fl := m.file(f)
	from, to := min(off, int64(len(fl.b))), min(off+n, int64(len(fl.b)))
	clear(fl.b[from:to])
	clear(fl.data[from:to])
	m.stage(j, fl, op{cut: entity.RemoveDeallocate, x: entity.Extent{Offset: off, Length: n}, mtime: engine.Suspended(ctx)&entity.TimeModify == 0})
	m.mu.Unlock()
	if m.store != nil {
		return m.CommitExistence(ctx, s, f)
	}
	return nil
}

// Delete releases f within the call, its pending writes' Dones called, so it
// never answers a retry channel: Memory has no clone running past its call.
// Over a store the release commits there too, with f's pending operations,
// and a holder the store records aborts it, vfserr.ErrFileOpen, changing
// nothing. A write staged while the release commits is released with it.
func (m *Memory) Delete(ctx context.Context, s entity.ShareID, f entity.FileID) (<-chan error, error) {
	ops, err := m.release(ctx, s, f)
	finish(ops) // after the commits lock, as CommitExistence does
	return nil, err
}

// release releases f and answers the operations it dropped, under the
// commits lock.
func (m *Memory) release(ctx context.Context, s entity.ShareID, f entity.FileID) ([]op, error) {
	m.commits.Lock()
	defer m.commits.Unlock()
	m.mu.Lock()
	j, err := m.bound(s, f)
	if err != nil {
		m.mu.Unlock()
		return nil, err
	}
	var ops []op
	if fl := m.files[f]; fl != nil {
		ops = fl.ops
	}
	release := op{cut: entity.RemoveRelease, x: entity.ExtentOf(0, entity.EndOfFile), at: m.clock.Now(), version: m.draw(j)}
	m.mu.Unlock()
	if m.store != nil {
		err := m.commit(ctx, s, f, append(slices.Clip(ops), release))
		if errors.Is(err, metadata.ErrHeld) {
			return nil, vfserr.ErrFileOpen
		}
		if err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ops = nil
	if fl := m.files[f]; fl != nil {
		ops = fl.ops // with any staged while the store committed
	}
	delete(m.files, f)
	delete(m.owners, f)
	m.released[f] = true
	return ops, nil
}

// Clone copies x. Over a store it then commits the pending existence of its
// destination and its source, as the engine's clone does (RFC 8 §8.1); a
// Copy commits neither.
func (m *Memory) Clone(ctx context.Context, srcShare entity.ShareID, src entity.FileID, dstShare entity.ShareID, dst entity.FileID, x vfs.Extent) error {
	if _, _, err := m.Copy(ctx, srcShare, src, dstShare, dst, []vfs.Extent{x}); err != nil || m.store == nil {
		return err
	}
	if err := m.CommitExistence(ctx, dstShare, dst); err != nil || src == dst {
		return err
	}
	return m.CommitExistence(ctx, srcShare, src)
}

// Copy copies xs in order, all at once: Memory has no chunk to fail part-way
// and no deadline to meet. Once both shares answer, it runs ctx's admitted
// hook (engine.WithAdmitted), holding none of its locks, as the engine does
// once its admission passed. An extent whose source ends past the source's
// size stops it, as the engine's does: ErrInvalid if it is the first, else
// the bytes of the extents before it. The verifier it answers is sampled
// before the first extent is staged, so a loss during a copy PauseCopy holds
// is not in it.
func (m *Memory) Copy(ctx context.Context, srcShare entity.ShareID, src entity.FileID, dstShare entity.ShareID, dst entity.FileID, xs []vfs.Extent) (int64, vfs.Verifier, error) {
	for _, x := range xs {
		if invalid(x, src == dst) {
			return 0, vfs.Verifier{}, vfs.ErrInvalid
		}
	}
	bound := func() (*journal, error) {
		if _, err := m.bound(srcShare, src); err != nil {
			return nil, err
		}
		return m.bound(dstShare, dst)
	}
	m.mu.Lock()
	_, err := bound()
	m.mu.Unlock()
	if err == nil {
		err = engine.Admitted(ctx)
	}
	if err != nil {
		return 0, vfs.Verifier{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	j, err := bound()
	if err != nil {
		return 0, vfs.Verifier{}, err
	}
	v := verifier(j)
	from, to := m.file(src), m.file(dst)
	mtime := engine.Suspended(ctx)&entity.TimeModify == 0
	var n int64
	for i, x := range xs {
		if x.SrcOff+x.Len > int64(len(from.b)) {
			if n > 0 {
				return n, v, nil
			}
			return 0, vfs.Verifier{}, vfs.ErrInvalid
		}
		size, end := int64(len(to.b)), x.DstOff+x.Len
		to.grow(end)
		copy(to.b[x.DstOff:], from.b[x.SrcOff:x.SrcOff+x.Len])
		copy(to.data[x.DstOff:], from.data[x.SrcOff:x.SrcOff+x.Len])
		staged := false
		for at := x.DstOff; at < end; { // one write per data run, so a hole copied is charged nothing
			run := at
			for run < end && to.data[run] == to.data[at] {
				run++
			}
			if to.data[at] {
				m.stage(j, to, op{size: run, x: entity.ExtentOf(at, run), mtime: mtime})
				size, staged = max(size, run), true
			}
			at = run
		}
		switch {
		case end > size:
			m.stage(j, to, op{grow: true, size: end, mtime: mtime})
		case !staged: // all hole within the file: it still moves the times
			m.stage(j, to, op{mtime: mtime})
		}
		n += x.Len
		if i == 0 && m.pause != nil {
			pause := m.pause
			m.pause = nil
			m.mu.Unlock()
			pause()
			m.mu.Lock()
		}
	}
	return n, v, nil
}

// invalid reports whether x is an extent no clone moves: empty, outside a
// file, or overlapping itself within one file.
func invalid(x vfs.Extent, oneFile bool) bool {
	return x.Len <= 0 || outside(x.SrcOff, x.Len) || outside(x.DstOff, x.Len) ||
		oneFile && x.SrcOff < x.DstOff+x.Len && x.DstOff < x.SrcOff+x.Len
}

// Overlay replays f's pending operations in version order: a truncate sets
// the size exactly, each later write or clone raises it to its end, each
// write adds its bytes to Written and a truncate or a deallocate cuts them, the
// change time is the newest operation's and the modification time the newest
// of one that moved it, and Versions holds each one's.
func (m *Memory) Overlay(ctx context.Context, s entity.ShareID, f entity.FileID) (engine.Overlay, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.bound(s, f); err != nil {
		return engine.Overlay{}, false, err
	}
	var o engine.Overlay
	fl := m.files[f]
	if fl == nil || len(fl.ops) == 0 {
		return o, false, nil
	}
	for _, p := range fl.ops {
		switch {
		case p.truncate:
			o.Size, o.SizeSet = p.size, true
			o.Cut(entity.ExtentOf(p.size, entity.EndOfFile))
		case p.cut != 0:
			o.Cut(p.x)
		case !p.grow:
			o.Write(p.x)
		}
		if !p.truncate {
			o.Size = max(o.Size, p.size)
		}
		o.Ctime = p.at
		if p.mtime {
			o.Mtime = p.at
		}
		o.Version = entity.VersionOf(p.version)
		o.Versions = append(o.Versions, o.Version)
	}
	return o, true, nil
}

// Allocation is the longest run from off that is all hole or all data, a
// written zero byte being data, stopping at off+limit for a limit above 0;
// at or past the end of file the span is empty. A released file answers
// ErrStale.
func (m *Memory) Allocation(ctx context.Context, s entity.ShareID, f entity.FileID, off, limit int64) (entity.Span, error) {
	if off < 0 || limit < 0 {
		return entity.Span{}, vfs.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.bound(s, f); err != nil {
		return entity.Span{}, err
	}
	if m.released[f] {
		return entity.Span{}, vfs.ErrStale
	}
	data := m.file(f).data
	if off >= int64(len(data)) {
		return entity.Span{Extent: entity.Extent{Offset: off}, Class: entity.Hole}, nil
	}
	stop := int64(len(data))
	if limit > 0 {
		stop = min(stop, entity.Extent{Offset: off, Length: limit}.End())
	}
	end := off
	for end < stop && data[end] == data[off] {
		end++
	}
	class := entity.Hole
	if data[off] {
		class = entity.Uncarved // data no chunk holds: Memory carves nothing
	}
	return entity.Span{Extent: entity.Extent{Offset: off, Length: end - off}, Class: class}, nil
}
