package kv

import (
	"context"
	"errors"
	"iter"
	"sync"
	"time"
)

// Counts is what transactions read and wrote: keys asked for by Get, Guard and
// Versions, seeks by Before, ranges guarded, records a Scan yielded, keys
// written by Set and Delete. GuardOnly counts the Updates that guarded and wrote nothing: a
// backend may skip such a transaction's check, so no caller may make one.
type Counts struct {
	Gets, Guards, RangeGuards, Versions, Scanned, Sets, Deletes int
	Befores                                                     int
	GuardOnly                                                   int
}

func (c *Counts) add(o Counts) {
	c.Gets += o.Gets
	c.Guards += o.Guards
	c.RangeGuards += o.RangeGuards
	c.Versions += o.Versions
	c.Scanned += o.Scanned
	c.Sets += o.Sets
	c.Deletes += o.Deletes
	c.Befores += o.Befores
	c.GuardOnly += o.GuardOnly
}

// UpdateCounts is how many Updates committed or failed, and the most keys,
// set or deleted, one of them wrote in its final attempt.
type UpdateCounts struct {
	Updates    int
	MostWrites int
}

// tally is one transaction's Counts and its reads: each Get, GetMany,
// Versions, Before and Scan call is one, however many keys it names, so a
// remote store pays one round trip for it.
type tally struct {
	Counts
	reads int
	// bytes is what the transaction counts toward TxnLimits.TxnBytes.
	bytes int
	// readKind and writeKind are the first byte of the first key read and of
	// the first key written, plus one; zero is none.
	readKind, writeKind int
	// obs, when set, is handed each read call's duration.
	obs Observer
	// failed is whether a read call answered an error of the backend's,
	// which fn may then return as its own.
	failed bool
}

// answered notes a read call's error: any but ErrNotFound and
// ErrUncommittedVersion, which answer what fn asked, is the backend's.
func (t *tally) answered(err error) {
	if err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrUncommittedVersion) {
		t.failed = true
	}
}

// read counts one read call whose first key, or prefix, is key.
func (t *tally) read(key []byte) {
	t.reads++
	if t.readKind == 0 && len(key) > 0 {
		t.readKind = int(key[0]) + 1
	}
}

// track counts a tracked key, or prefix, toward TxnBytes.
func (t *tally) track(key []byte) { t.bytes += len(key) }

// write counts a Set or a Delete toward TxnBytes.
func (t *tally) write(key, value []byte) {
	t.bytes += len(key) + len(value)
	if t.writeKind == 0 && len(key) > 0 {
		t.writeKind = int(key[0]) + 1
	}
}

// start is when a timed call starts: the zero time when nothing observes.
func (t *tally) start() time.Time {
	if t.obs == nil {
		return time.Time{}
	}
	return time.Now()
}

// timed hands the observer, when set, the duration of call since start.
func (t *tally) timed(call Call, start time.Time) {
	if t.obs != nil {
		t.obs.Call(call, time.Since(start))
	}
}

// Counting wraps a KV and counts the keys each transaction touches, so a test
// can assert an operation's cost. Only a transaction's final attempt counts:
// retries are the store's cost, not the operation's.
type Counting struct {
	KV
	mu      sync.Mutex
	total   Counts
	reads   int
	updates UpdateCounts
}

func (c *Counting) Update(ctx context.Context, fn func(Txn) error) error {
	var last tally
	err := c.KV.Update(ctx, func(t Txn) error {
		last = tally{}
		return fn(&countingTxn{Txn: t, c: &last})
	})
	if last.Guards+last.RangeGuards > 0 && last.Sets+last.Deletes == 0 {
		last.GuardOnly = 1
	}
	c.record(last)

	c.mu.Lock()
	c.updates.Updates++
	c.updates.MostWrites = max(c.updates.MostWrites, last.Sets+last.Deletes)
	c.mu.Unlock()

	return err
}

func (c *Counting) View(ctx context.Context, fn func(Reader) error) error {
	var last tally
	err := c.KV.View(ctx, func(r Reader) error {
		last = tally{}
		return fn(&countingReader{Reader: r, c: &last})
	})
	c.record(last)
	return err
}

// TakeUpdates returns the Update counts since the last TakeUpdates and
// resets them.
func (c *Counting) TakeUpdates() UpdateCounts {
	c.mu.Lock()

	defer c.mu.Unlock()

	u := c.updates
	c.updates = UpdateCounts{}

	return u
}

// Take returns the counts since the last Take and resets them.
func (c *Counting) Take() Counts {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.total
	c.total = Counts{}
	return t
}

// TakeReads returns the read calls since the last TakeReads and resets them.
func (c *Counting) TakeReads() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.reads
	c.reads = 0
	return n
}

func (c *Counting) record(n tally) {
	c.mu.Lock()
	c.total.add(n.Counts)
	c.reads += n.reads
	c.mu.Unlock()
}

type countingReader struct {
	Reader
	c *tally
}

func (r *countingReader) Get(key []byte) ([]byte, error) {
	r.c.Gets++
	r.c.read(key)
	defer r.c.timed(CallGet, r.c.start())
	v, err := r.Reader.Get(key)
	r.c.answered(err)
	return v, err
}

// GetMany counts a read per key, as that many Gets would: a key count stays
// the same whichever way the store reads.
func (r *countingReader) GetMany(keys [][]byte) ([][]byte, error) {
	r.c.Gets += len(keys)
	r.c.read(first(keys))
	defer r.c.timed(CallGetMany, r.c.start())
	v, err := r.Reader.GetMany(keys)
	r.c.answered(err)
	return v, err
}

func (r *countingReader) Versions(keys [][]byte) ([]uint64, error) {
	r.c.Versions += len(keys)
	r.c.read(first(keys))
	defer r.c.timed(CallVersions, r.c.start())
	v, err := r.Reader.Versions(keys)
	r.c.answered(err)
	return v, err
}

func (r *countingReader) Scan(prefix, after []byte) iter.Seq2[KeyValue, error] {
	r.c.read(prefix)
	return countScan(r.Reader.Scan(prefix, after), r.c)
}

func (r *countingReader) Before(prefix, key []byte) (KeyValue, bool, error) {
	r.c.Befores++
	r.c.read(prefix)
	defer r.c.timed(CallBefore, r.c.start())
	kv, ok, err := r.Reader.Before(prefix, key)
	r.c.answered(err)
	return kv, ok, err
}

type countingTxn struct {
	Txn
	c *tally
}

func (t *countingTxn) Get(key []byte) ([]byte, error) {
	t.c.Gets++
	t.c.read(key)
	t.c.track(key)
	defer t.c.timed(CallGet, t.c.start())
	v, err := t.Txn.Get(key)
	t.c.answered(err)
	return v, err
}

func (t *countingTxn) GetMany(keys [][]byte) ([][]byte, error) {
	t.c.Gets += len(keys)
	t.c.read(first(keys))
	for _, k := range keys {
		t.c.track(k)
	}
	defer t.c.timed(CallGetMany, t.c.start())
	v, err := t.Txn.GetMany(keys)
	t.c.answered(err)
	return v, err
}

func (t *countingTxn) Scan(prefix, after []byte) iter.Seq2[KeyValue, error] {
	t.c.read(prefix)
	return countScan(t.Txn.Scan(prefix, after), t.c)
}

func (t *countingTxn) Before(prefix, key []byte) (KeyValue, bool, error) {
	t.c.Befores++
	t.c.read(prefix)
	defer t.c.timed(CallBefore, t.c.start())
	kv, ok, err := t.Txn.Before(prefix, key)
	t.c.answered(err)
	return kv, ok, err
}

func (t *countingTxn) Versions(keys [][]byte) ([]uint64, error) {
	t.c.Versions += len(keys)
	t.c.read(first(keys))
	defer t.c.timed(CallVersions, t.c.start())
	v, err := t.Txn.Versions(keys)
	t.c.answered(err)
	return v, err
}

func (t *countingTxn) Guard(key []byte) error {
	t.c.Guards++
	t.c.track(key)
	return t.Txn.Guard(key)
}

func (t *countingTxn) GuardRange(prefix []byte) error {
	t.c.RangeGuards++
	t.c.track(prefix)
	return t.Txn.GuardRange(prefix)
}

func (t *countingTxn) Set(key, value []byte) error {
	t.c.Sets++
	t.c.write(key, value)
	return t.Txn.Set(key, value)
}

func (t *countingTxn) Delete(key []byte) error {
	t.c.Deletes++
	t.c.write(key, nil)
	return t.Txn.Delete(key)
}

func first(keys [][]byte) []byte {
	if len(keys) == 0 {
		return nil
	}
	return keys[0]
}

// countScan counts the records s yields and, when observed, times the scan:
// the time spent in the backend, not in the caller's loop body. Each scan
// keeps its own, so scans nested in one another or read in turns are each
// timed apart.
func countScan(s iter.Seq2[KeyValue, error], c *tally) iter.Seq2[KeyValue, error] {
	if c.obs == nil {
		return func(yield func(KeyValue, error) bool) {
			for kv, err := range s {
				if err == nil {
					c.Scanned++
				}
				c.answered(err)
				if !yield(kv, err) {
					return
				}
			}
		}
	}
	return func(yield func(KeyValue, error) bool) {
		var inCaller time.Duration

		start := time.Now()
		defer func() {
			c.obs.Call(CallScan, time.Since(start)-inCaller)
		}()

		for kv, err := range s {
			if err == nil {
				c.Scanned++
			}
			c.answered(err)
			t := time.Now()
			more := yield(kv, err)
			inCaller += time.Since(t)
			if !more {
				return
			}
		}
	}
}
