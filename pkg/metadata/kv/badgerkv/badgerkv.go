// Package badgerkv is the embedded single-node kv backend, on Badger.
package badgerkv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"sync"
	"time"

	badger "github.com/dgraph-io/badger/v4"

	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/internal/backend"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// Options configures a Store.
type Options struct {
	// Dir holds the store. Empty keeps it in memory, which loses everything at
	// Close and is meant for tests.
	Dir string
	// NodeID names this node's clock record, N‖node‖clk.
	NodeID [keys.IDLen]byte
	// Clock is the node's clock; nil is time.Now.
	Clock func() time.Time
	// MemTableSize is Badger's memtable size in bytes; 0 is Badger's
	// default. It sets the batch limits, so Limits' TxnEntries and TxnBytes
	// scale with it.
	MemTableSize int64
	// CeilingAhead is how far past the clock each raise of the clock's
	// ceiling reaches, so how far store time can follow a clock moved on
	// between raises; 0 is backend.CeilingAhead. A test that moves the clock
	// by hours sets it longer.
	CeilingAhead time.Duration
	// CeilingPeriod is how often the clock's ceiling is raised, each raise a
	// commit and a sync round of its own; 0 is backend.CeilingPeriod. A test
	// that reads the store's synced version across its own commits sets it,
	// and CeilingAhead, longer than the test, so no raise lands between them.
	CeilingPeriod time.Duration
	// FreeSpace reads the free space, in bytes, of the filesystem holding a
	// directory; nil reads it from the operating system. A store in memory
	// reads none.
	FreeSpace func(dir string) (int64, error)
	// SyncFile syncs one of Badger's files, only its data when dataOnly; nil
	// syncs it through the operating system. An error it marks with errSync
	// is a failed sync, which stops the store; any other fails one round. A
	// test wraps the real one to fail a sync.
	SyncFile func(path string, dataOnly bool) error
	// Unsynced skips the device sync of each commit: a commit returns once
	// Badger has written it, so it survives a reopen but not a power loss.
	// For a test that simulates its crash above the store, whose calls would
	// otherwise wait on the host's disk; a node never sets it.
	Unsynced bool
}

// Store is a kv.KV on Badger. Unless Options.Unsynced is set, every commit is
// synced to the device before Update returns, and concurrent commits share
// one sync (syncer): Badger's own sync is off, because it syncs its memtable WAL once per transaction even
// when it writes several in one batch. No result rests on a commit before it is
// durable either: a View reads the last synced snapshot, and an Update that
// returns having read a newer commit waits for its sync.
type Store struct {
	db     *badger.DB
	sync   *syncer // nil in memory and when unsynced
	clk    []byte  // this node's clock-ceiling key
	time   *backend.Clock
	limits kv.TxnLimits
	room   *room // nil in memory

	// ended is a discarded transaction. A reader is given it when its View
	// returns, so a later use of it fails instead of reading a snapshot that
	// other Views share.
	ended *badger.Txn

	// commitMu orders every commit's conflict check, so a range guard's
	// check and the commit it admits see no other commit between them.
	commitMu sync.Mutex

	stop chan struct{}
	done chan struct{}

	// gate is held shared by every Update and View attempt and exclusively
	// by Close, which so waits for the calls in flight before it stops the
	// syncer they wait on. closed is set under it.
	gate   sync.RWMutex
	closed bool
}

// Open opens or creates the store and raises its clock ceiling before
// returning, so no Now precedes a durable ceiling.
//
// decision: Open writes the ceiling into whatever store it opens, so a
// start over a v1 store — which the start check passes on its MANIFEST —
// carries this one v2 key once Open returns. The write is kept because the
// ceiling is the one key the metadata store disregards: metadata.Open and Init
// both look past it, find the v1 keys and refuse the store as foreign, so it
// is never served and never initialised over.
// Withdraw it by reading the store's keys without opening it, once the
// backend tolerates a read-only open after an unclean close.
func Open(opts Options) (*Store, error) {
	bo := badger.DefaultOptions(opts.Dir).WithLogger(nil).WithSyncWrites(false)
	if opts.Dir == "" {
		bo = bo.WithInMemory(true)
	}
	if opts.MemTableSize > 0 {
		bo = bo.WithMemTableSize(opts.MemTableSize)
	}
	db, err := badger.Open(bo)
	if err != nil {
		return nil, err
	}
	var lim kv.TxnLimits
	// Badger refuses a transaction whose estimated size reaches its batch
	// limits, counting one entry and markerSize bytes for its commit marker
	// and estimating each entry at no more than its key and value plus
	// entryOverhead bytes. Declaring the limits net of that overhead keeps
	// every transaction Limits admits inside Badger's.
	// TxnBytes counts conflict ranges too, which Badger does not, so it only
	// adds to what Badger's own estimate counts.
	lim.TxnEntries = int(db.MaxBatchCount()) - 2
	lim.TxnBytes = int(db.MaxBatchSize()) - 1 - markerSize - entryOverhead*lim.TxnEntries
	lim.Key = maxKeySize
	// decision: no value reaches the value log, so nothing runs its GC.
	// Badger keeps a value smaller than ValueThreshold (1 MiB) in the LSM
	// tree, where compaction reclaims it once overwritten or deleted, and
	// writes a larger one to the value log, which only RunValueLogGC
	// reclaims. Value is capped below the threshold, on disk as in memory,
	// where Badger admits a value of exactly the threshold and then panics
	// writing it. The filesystem's records stay far below it (an xattr, the
	// largest, is 64 KiB); the ones that can pass it are a management write's
	// audit record and idempotent answer, whose size follows the request
	// body's, and those are refused with ErrTooLarge, as the replicated
	// backend refuses any value past about 100 kB. Overturned by a record that
	// must outgrow the threshold: then raise the cap, run RunValueLogGC on a
	// schedule, and have the syncer sync the value log every round again.
	lim.Value = min(int(bo.ValueThreshold)-1, lim.TxnBytes-1)
	lim.Age = maxAge
	var y *syncer
	var r *room
	if !bo.InMemory {
		read := opts.FreeSpace
		if read == nil {
			read = freeSpace
		}
		if r, err = newRoom(opts.Dir, read, floor(bo.MemTableSize, int64(lim.Value)), freeingFloor(bo.MemTableSize)); err != nil {
			_ = db.Close() // the open already failed; that error is the one returned
			return nil, err
		}
		// Unsynced has no syncer, so durable answers at once, as in memory.
		if !opts.Unsynced {
			y, err = newSyncer(db, opts.Dir, opts.SyncFile)
		}
		if err != nil {
			_ = db.Close() // the open already failed; that error is the one returned
			return nil, err
		}
	}
	s := &Store{
		db:     db,
		sync:   y,
		room:   r,
		limits: lim,
		clk:    append(keys.ID([]byte{keys.KindN}, opts.NodeID[:]), keys.NClk),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		ended:  db.NewTransaction(false),
	}
	s.ended.Discard()

	// A start resumes from the stored ceiling, so a clock stepped back across
	// a restart cannot carry Now backward.
	if err := db.View(func(t *badger.Txn) error {
		c, err := readCeiling(t, s.clk)
		s.time = backend.NewClock(opts.Clock, c, opts.CeilingAhead)
		return err
	}); err != nil {
		s.closeSync()
		_ = db.Close() // the open already failed; that error is the one returned
		return nil, err
	}
	if err := s.raiseCeiling(); err != nil {
		s.closeSync()
		_ = db.Close() // the open already failed; that error is the one returned
		return nil, err
	}
	go func() {
		defer close(s.done)
		s.time.Run(s.stop, opts.CeilingPeriod, s.writeCeiling)
	}()
	return s, nil
}

const (
	entryOverhead = 12
	maxKeySize    = 65000 // Badger's
	markerSize    = 64
)

// decision: Badger holds a snapshot for as long as a transaction lives, so it
// sets no age of its own; this one is the replicated store's five seconds, so
// a batch sized and timed on the embedded store also commits on that one.
// Raise it only together with that backend's.
const maxAge = 5 * time.Second

func (s *Store) Limits() kv.TxnLimits { return s.limits }

// Floors returns the free space, in bytes, below which the store refuses a
// commit that writes a key, and below which it refuses one marked as freeing
// space; both are zero for a store in memory, which has no floor.
func (s *Store) Floors() (floor, freeing int64) {
	if s.room == nil {
		return 0, 0
	}
	return s.room.floor, s.room.freeing
}

func (s *Store) Close() error {
	s.gate.Lock()
	if s.closed {
		s.gate.Unlock()
		return nil
	}
	s.closed = true
	s.gate.Unlock()
	close(s.stop)
	<-s.done
	s.closeSync()
	return s.db.Close()
}

// enter admits one call, refusing it once the store is closed; the caller
// runs leave when it is done.
func (s *Store) enter() error {
	s.gate.RLock()
	if s.closed {
		s.gate.RUnlock()
		return kv.ErrClosed
	}
	return nil
}

func (s *Store) leave() { s.gate.RUnlock() }

func (s *Store) closeSync() {
	if s.sync != nil {
		s.sync.close()
	}
}

// durable returns once every commit at or below version ts is durable.
func (s *Store) durable(ts uint64) error {
	if s.sync == nil || ts <= s.sync.synced.Load() {
		return nil
	}
	return s.sync.wait(ts)
}

func (s *Store) Update(ctx context.Context, fn func(kv.Txn) error) error {
	return kv.Retry(ctx, func() error { return s.attempt(fn) })
}

// View retries as Update does, though no read here conflicts by itself: fn may
// return a conflict of its own, as a wrapper injecting faults makes it.
func (s *Store) View(ctx context.Context, fn func(kv.Reader) error) error {
	return kv.Retry(ctx, func() error { return s.view(fn) })
}

func (s *Store) view(fn func(kv.Reader) error) error {
	if err := s.enter(); err != nil {
		return err
	}
	defer s.leave()

	if s.sync != nil {
		if p := s.sync.acquire(); p != nil {
			return s.viewShared(p, fn)
		}
	}

	r := s.db.NewTransaction(false)
	defer r.Discard()
	if err := s.durable(r.ReadTs()); err != nil {
		return err
	}
	return fn(&reader{snap: r})
}

// errScanOpen is a View that returned with one of its scans still open, which
// only an iter.Pull never stopped can do.
var errScanOpen = errors.New("badgerkv: view returned with a scan still open")

// viewShared runs fn on p and drops it. Under an open scan p is kept instead,
// and never discarded: Badger panics on a discard under an open iterator, and
// the last to drop p may be another View or the syncer.
func (s *Store) viewShared(p *snapshot, fn func(kv.Reader) error) (err error) {
	r := &reader{snap: p.txn}

	defer func() {
		r.snap = s.ended

		if r.scans != 0 {
			err = errors.Join(err, errScanOpen)

			return
		}

		s.sync.drop(p)
	}()

	return fn(r)
}

func (s *Store) attempt(fn func(kv.Txn) error) error {
	if err := s.enter(); err != nil {
		return err
	}
	defer s.leave()
	t := &txn{s: s, reader: reader{own: backend.Overlay{}}, now: s.time.Now()}
	t.w, t.snap = s.snapshotPair()
	start := time.Now()
	defer t.w.Discard()
	defer t.snap.Discard()
	if err := fn(t); err != nil {
		// What fn read decided its error, so the error waits as a result would.
		if derr := s.durable(t.snap.ReadTs()); derr != nil {
			return errors.Join(err, derr)
		}
		return err
	}
	if age := time.Since(start); age > s.limits.Age {
		return fmt.Errorf("%w: transaction open %v, past its age limit of %v", kv.ErrConflict, age, s.limits.Age)
	}
	// Refused here, before Badger writes a byte of it: past the floor a write
	// into Badger's mapped log faults rather than fails.
	//
	// decision: a commit that only removes keys passes below the floor. It
	// still writes Badger's log, spending the margin, so removals enough, or
	// another writer filling the same filesystem, can still fault. The clock
	// ceiling's raise is a write and is refused like any other: Now holds at
	// the stored ceiling until room returns, and Open fails on a store
	// already below its floor. Revisit once the store is kept on a
	// filesystem no other writer fills.
	//
	// decision: a commit marked as freeing space (Txn.Freeing) passes below
	// the floor, down to the freeing floor, so a client can delete its way out
	// of a full store: an unlink, an rmdir or a rename sets keys too, and
	// neither the count of keys nor their removal tells it from a data commit.
	// The mark is safe because what such a commit writes is bounded and small:
	// the records of one name's removal or move, or of a content removal's
	// phase 1 or one batch of its phase 2 within the key budget, or one census
	// record of a few KiB for each deleted block a prune removes, whose caller
	// keeps the blocks within the key budget, each far
	// under Badger's value threshold, so it writes nothing to the value log and gives up only the
	// room the floor keeps for the largest value, never the log's mapping or
	// the margin. A rename marks itself only when it removes a target: one that
	// replaces nothing frees nothing and could repeat without end, spending
	// the room between the floors. Overturn this if a marked transaction can
	// grow with the data, such as one that writes a file's content records.
	if s.room != nil {
		if err := s.room.check(t.writes, t.freeing); err != nil {
			return err
		}
	}
	done := make(chan error, 1)
	s.commitMu.Lock()
	if err := s.checkRanges(t); err != nil {
		s.commitMu.Unlock()
		return err
	}
	// CommitWith checks conflicts and takes the commit timestamp before it
	// returns, then writes in the background, so the lock covers no write.
	t.w.CommitWith(func(err error) { done <- err })
	s.commitMu.Unlock()
	if err := <-done; err != nil {
		if errors.Is(err, badger.ErrConflict) {
			return kv.ErrConflict
		}
		// This commit may be written all the same: Badger gives every commit
		// of a write batch the batch's one error. So the error waits for a
		// round, or a View after it could miss a commit that a later round
		// makes durable, and mark clean a directory the commit changed.
		return errors.Join(inDoubt(err), s.durable(math.MaxUint64))
	}
	if t.count == 0 {
		return s.durable(t.snap.ReadTs())
	}
	// Written, not yet durable: the next shared sync covers it.
	return inDoubt(s.durable(math.MaxUint64))
}

// inDoubt is err, met once a commit's write was sent, marked so: the write
// may be in the log, where a reader or the next Open finds it.
func inDoubt(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", kv.ErrInDoubt, err)
}

// checkRanges fails with kv.ErrConflict if any transaction committed a write
// under one of t's guarded ranges after t's snapshot. Badger tracks no range,
// so the store does: a snapshot opened now waits for every commit that has
// passed its conflict check, and under commitMu no other commit can pass one
// before t's does.
//
// ponytail: a range-guarded commit holds commitMu while the fresh snapshot
// waits for the commits ahead of it to be written, which the store does not
// sync first, stalling every other commit that long, and it reads every
// version under its ranges. Both are
// cheap while range guards stay rare (a directory removal); track ranges in
// memory when a workload guards ranges often enough to show in a profile.
func (s *Store) checkRanges(t *txn) error {
	if len(t.ranges) == 0 {
		return nil
	}
	now := s.db.NewTransaction(false)
	defer now.Discard()
	opts := badger.DefaultIteratorOptions
	opts.AllVersions = true
	opts.PrefetchValues = false
	for _, prefix := range t.ranges {
		opts.Prefix = prefix
		it := now.NewIterator(opts)
		for it.Seek(prefix); it.Valid(); it.Next() {
			if it.Item().Version() > t.snap.ReadTs() {
				it.Close()
				return kv.ErrConflict
			}
		}
		it.Close()
	}
	return nil
}

// snapshotPair opens a read-write transaction and a read-only one on the same
// snapshot. Badger tracks every key an iterator in a read-write transaction
// visits, which would make a scan conflict with any write under its range, so
// scans read the read-only twin and merge the transaction's own writes.
func (s *Store) snapshotPair() (w, r *badger.Txn) {
	for {
		w = s.db.NewTransaction(true)
		r = s.db.NewTransaction(false)
		if w.ReadTs() == r.ReadTs() {
			return w, r
		}
		// A commit landed between the two; try again.
		w.Discard()
		r.Discard()
	}
}

// raiseCeiling raises this node's clock ceiling now, as the loop does once
// per period.
func (s *Store) raiseCeiling() error { return s.time.Raise(s.writeCeiling) }

// writeCeiling stores the clock ceiling through Update, so the commit is
// ordered by commitMu like every other.
func (s *Store) writeCeiling(v []byte) error {
	return s.Update(context.Background(), func(t kv.Txn) error { return t.Set(s.clk, v) })
}

func readCeiling(t *badger.Txn, key []byte) (time.Time, error) {
	item, err := t.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	b, err := item.ValueCopy(nil)
	if err != nil {
		return time.Time{}, err
	}
	return backend.DecodeCeiling(b)
}

// reader reads one snapshot.
type reader struct {
	snap  *badger.Txn
	own   backend.Overlay // the transaction's own writes; nil in a View
	scans int             // scans open now
}

func (r *reader) Get(key []byte) ([]byte, error) {
	return get(r.snap, key)
}

func (r *reader) GetMany(keys [][]byte) ([][]byte, error) { return getMany(keys, r.Get) }

// getMany reads each key with get, in turn: Badger reads from memory, so a
// batch gains nothing from reading concurrently. An absent key is nil; Badger
// already gives an empty value as a non-nil empty slice.
func getMany(keys [][]byte, get func([]byte) ([]byte, error)) ([][]byte, error) {
	out := make([][]byte, len(keys))
	for i, k := range keys {
		v, err := get(k)
		if errors.Is(err, kv.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// ponytail: a point read copies the value three times: Txn.Get into the item,
// Item.Value into the item's buffer, and ValueCopy into the slice returned,
// the one copy this layer adds. Dropping it takes a Reader method that hands
// the value to a callback to decode in place, in every backend and wrapper
// with kvtest rows; the first two are Badger's own and stay either way. Add
// it once a point read's copy, not a scan's, leads a heap profile.
func get(t *badger.Txn, key []byte) ([]byte, error) {
	item, err := t.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, kv.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return item.ValueCopy(nil)
}

func (r *reader) Scan(prefix, after []byte) iter.Seq2[kv.KeyValue, error] {
	return func(yield func(kv.KeyValue, error) bool) {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.PrefetchValues = false
		it := r.snap.NewIterator(opts)
		r.scans++

		defer func() {
			it.Close()

			r.scans--
		}()

		start := prefix
		if bytes.Compare(after, prefix) > 0 {
			start = after
		}
		it.Seek(start)
		if it.Valid() && after != nil && bytes.Equal(it.Item().Key(), after) {
			it.Next()
		}
		r.own.Scan(prefix, after, cursor{it}, yield)
	}
}

// Before merges a reverse walk of the snapshot below key with the
// transaction's own writes.
func (r *reader) Before(prefix, key []byte) (kv.KeyValue, bool, error) {
	c := newBelow(r.snap, prefix, key)
	defer c.it.Close()

	return r.own.Before(prefix, key, c)
}

// below walks the live keys under prefix below a key in reverse, for the
// overlay's merge. Badger's own reverse walk skips deleted keys without
// checking the prefix, so it would cross every deleted key below the prefix
// until it found a live one. below reads every version itself instead and
// stops at the prefix's edge, so a seek costs the versions under its prefix
// only.
type below struct {
	it      *badger.Iterator
	prefix  []byte
	key     []byte
	value   []byte
	ok      bool
	err     error
	visited int // versions read, for tests: the walk's cost
}

func newBelow(snap *badger.Txn, prefix, key []byte) *below {
	opts := badger.DefaultIteratorOptions
	opts.Reverse = true
	opts.AllVersions = true
	opts.PrefetchValues = false

	c := &below{it: snap.NewIterator(opts), prefix: prefix}

	// A key past the prefix's range seeks from the range's end, so the keys
	// between them are never read. The end itself lies outside the range.
	seek := key
	if end := prefixEnd(prefix); end != nil && bytes.Compare(key, end) > 0 {
		seek = end
	}

	c.it.Seek(seek)

	for c.it.Valid() && bytes.Equal(c.it.Item().Key(), seek) {
		c.visited++
		c.it.Next()
	}

	c.Next()

	return c
}

// prefixEnd is the first key past every key under prefix, nil if none.
func prefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xFF {
			return append(bytes.Clone(prefix[:i]), prefix[i]+1)
		}
	}

	return nil
}

// Next moves to the next live key below. In reverse a key's versions come
// oldest first, all at or below the snapshot, so its last one is what the
// snapshot reads.
func (c *below) Next() {
	c.ok = false

	var value []byte // reused for every version this call copies; the last live one stays

	for c.it.Valid() && bytes.HasPrefix(c.it.Item().Key(), c.prefix) && c.err == nil {
		key := c.it.Item().KeyCopy(nil)
		live := false

		for c.it.Valid() && bytes.Equal(c.it.Item().Key(), key) {
			c.visited++

			item := c.it.Item()

			live = !item.IsDeletedOrExpired()
			if live {
				if value, c.err = item.ValueCopy(value); c.err != nil {
					return
				}
			}

			c.it.Next()
		}

		if live {
			c.key, c.value, c.ok = key, value, true

			return
		}
	}
}

func (c *below) Valid() bool {
	return c.ok
}

func (c *below) Key() []byte {
	return c.key
}

func (c *below) Value([]byte) ([]byte, error) {
	return c.value, nil
}

func (c *below) Err() error {
	return c.err
}

// cursor walks a Badger iterator for the overlay's merge. Value copies into
// dst's storage, so a Scan's rows share one buffer: a value is valid only
// until the iteration moves on, as its key already is.
type cursor struct{ it *badger.Iterator }

func (c cursor) Valid() bool                      { return c.it.Valid() }
func (c cursor) Key() []byte                      { return c.it.Item().Key() }
func (c cursor) Value(dst []byte) ([]byte, error) { return c.it.Item().ValueCopy(dst) }
func (c cursor) Next()                            { c.it.Next() }
func (c cursor) Err() error                       { return nil } // Badger's iterator reports errors through Value

// Versions reads the snapshot, untracked, and refuses a key the transaction
// wrote: its version is the commit's, which Badger assigns only then.
func (r *reader) Versions(keys [][]byte) ([]uint64, error) {
	vs := make([]uint64, len(keys))
	for i, k := range keys {
		if r.own.Has(k) {
			return nil, kv.ErrUncommittedVersion
		}
		item, err := r.snap.Get(k)
		if errors.Is(err, badger.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		vs[i] = item.Version()
	}
	return vs, nil
}

// txn is one attempt of an Update.
type txn struct {
	reader
	s            *Store
	w            *badger.Txn
	now          time.Time
	count, bytes int
	ranges       [][]byte
	writes       bool // it sets a key, so it grows the store
	freeing      bool // marked by Freeing as a commit that frees space
}

func (t *txn) Freeing() { t.freeing = true }

// Get reads through the read-write transaction, which tracks the key and
// sees the transaction's own writes.
func (t *txn) Get(key []byte) ([]byte, error) {
	if err := t.track(len(key)); err != nil {
		return nil, err
	}
	return get(t.w, key)
}

// GetMany reads each key as Get does: tracked, and counted toward TxnBytes.
func (t *txn) GetMany(keys [][]byte) ([][]byte, error) { return getMany(keys, t.Get) }

// track counts n bytes of conflict range toward TxnBytes.
func (t *txn) track(n int) error {
	if t.bytes+n > t.s.limits.TxnBytes {
		return kv.ErrTooLarge
	}
	t.bytes += n
	return nil
}

// Guard is a tracked read whose value is dropped. Badger tracks a key read
// even when it is absent, so a guard of a missing key conflicts with its
// create.
//
// decision: a transaction that guards but writes nothing is not checked:
// Badger commits a read-only transaction without a conflict check, as
// FoundationDB does, and the interface lets a backend skip that check. Such a
// transaction changes nothing a guard protects. Check it at commit if a caller
// ever has to act on a guard in a transaction that only reads.
func (t *txn) Guard(key []byte) error {
	_, err := t.Get(key)
	if errors.Is(err, kv.ErrNotFound) {
		return nil
	}
	return err
}

func (t *txn) GuardRange(prefix []byte) error {
	if err := t.track(len(prefix)); err != nil {
		return err
	}
	t.ranges = append(t.ranges, bytes.Clone(prefix))
	return nil
}

func (t *txn) Set(key, value []byte) error {
	return t.write(key, value, false)
}

func (t *txn) Delete(key []byte) error {
	return t.write(key, nil, true)
}

// write reads the key first: Badger checks only read keys against later
// commits, so without the read two blind writers of one key would both commit
// and one write would be lost. That read is the write's own conflict range,
// counted once with the write.
func (t *txn) write(key, value []byte, deleted bool) error {
	l := t.s.limits
	if len(key) > l.Key || len(value) > l.Value ||
		t.count+1 > l.TxnEntries || t.bytes+len(key)+len(value) > l.TxnBytes {
		return kv.ErrTooLarge
	}
	// The read registers the key for Badger's conflict check, which its Set
	// does not, so two blind writers of one key conflict; the value it
	// would copy is not needed.
	if _, err := t.w.Get(key); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	key, value = bytes.Clone(key), bytes.Clone(value)
	var err error
	if deleted {
		err = t.w.Delete(key)
	} else {
		err = t.w.Set(key, value)
	}
	if err != nil {
		return err
	}
	t.count++
	t.bytes += len(key) + len(value)
	t.writes = t.writes || !deleted
	t.own.Put(key, value, deleted)
	return nil
}

func (t *txn) Now() time.Time { return t.now }
