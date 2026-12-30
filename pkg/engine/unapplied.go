package engine

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cubbit/dittofs/pkg/journal"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
)

// unappliedKey names a file whose start step 3 was skipped.
type unappliedKey struct {
	share entity.ShareID
	file  entity.FileID
}

// unappliedFile is a file whose step 3 a start skipped because its journal
// record is unread or a store record of its own does not decode, with the
// version the journal drew next at that start.
type unappliedFile struct {
	key     unappliedKey
	id      journal.FileID
	ceiling journal.Version
	err     error     // what held it: ErrUnreadable, or the store's refusal of a record that does not decode
	since   time.Time // when the set took it
	listed  bool      // its raise line was logged at its start, so its retry's failure is too; Stats may list it later without either
}

// unappliedSet is the files whose step 3 waits for their record to read or be
// repaired. It is read on every Read and every group commit capture, so the
// empty case is one atomic load. It outlives Close, which clears nothing: an
// engine is never started again after Close, and the next process skips the
// files again from the journal.
type unappliedSet struct {
	n atomic.Int64 // len(files), read without mu

	mu      sync.RWMutex
	files   map[unappliedKey]unappliedFile
	running bool                  // the retry goroutine is running
	failing map[unappliedKey]bool // files whose last re-run failed otherwise than unread, logged once until one succeeds
}

// failed notes that the re-run of k failed otherwise than unread and reports
// whether it is the first since one succeeded, which is logged.
func (u *unappliedSet) failed(k unappliedKey) (first bool) {
	u.mu.Lock()
	defer u.mu.Unlock()

	if u.failing == nil {
		u.failing = map[unappliedKey]bool{}
	}

	first = !u.failing[k]
	u.failing[k] = true

	return first
}

// has reports whether k is held out of service.
func (u *unappliedSet) has(k unappliedKey) bool {
	if u.n.Load() == 0 {
		return false
	}

	u.mu.RLock()
	defer u.mu.RUnlock()

	_, ok := u.files[k]

	return ok
}

// skipUnread records the file whose step 3 failed with err, an ErrUnreadable
// from Since or a store's refusal of a record of the file's own that does not
// decode, as skipped by o's start. The file is held out of service, and
// file_replay_held raised, when o is published; a start that fails before
// then leaves only this Debug line.
func (e *Engine) skipUnread(o *opened, b *binding, id journal.FileID, ceiling journal.Version, err error) {
	f := entity.FileID(id.Bytes())

	e.d.Logger.Debug("start skipped a file", "share", b.share.ID, "file", f, "err", err)

	o.unapplied = append(o.unapplied, unappliedFile{
		key:     unappliedKey{share: b.share.ID, file: f},
		id:      id,
		ceiling: ceiling,
		err:     err,
	})
}

// heldByClone fails o's start when it holds a file for a store record that
// does not decode and a clone it rebuilt reads or writes that file, wrapping
// the store's refusal.
//
// decision: such a start fails as it did before the file could be held, for
// the reason a live clone of a held file is refused (Clone): the clone would
// copy from, or commit into, existence that lacks the held backlog, with no
// error. A file held for an unread record is left as it was. Overturned by a
// rebuild that waits for its held file's re-run.
func (o *opened) heldByClone() error {
	for _, u := range o.unapplied {
		if merrs.FileRecordUndecodable(u.err) && slices.Contains(o.cloneFiles, u.key) {
			return fmt.Errorf("%w: file %v of share %v, a file of a rebuilt clone: %w",
				errUndecodableClone, u.key.file, u.key.share, u.err)
		}
	}

	return nil
}

// maxHeldConditions is how many file_replay_held conditions one share raises at
// most, as journal_range_unreadable caps its ranges: a failing device or
// store can hold many files, and one condition each would flood the set.
const maxHeldConditions = 16

// conditions adds to s file_replay_held for the files the set holds on a
// share of table, read from the set itself, so a file's condition clears when
// its re-run settles it or its share is removed: at most maxHeldConditions per
// share, lowest by file, the last giving how many it does not list.
func (u *unappliedSet) conditions(s *Stats, table bindings) {
	if u.n.Load() == 0 {
		return
	}

	u.mu.RLock()
	files := make([]unappliedFile, 0, len(u.files))
	for k, f := range u.files {
		if b := table[k.share]; b != nil && !b.removed {
			files = append(files, f)
		}
	}
	u.mu.RUnlock()

	slices.SortFunc(files, byShareThenFile)

	for i := 0; i < len(files); {
		j := i
		for j < len(files) && files[j].key.share == files[i].key.share {
			j++
		}

		of := files[i:j]
		unlisted := max(len(of)-maxHeldConditions, 0)
		of = of[:len(of)-unlisted]

		for k, f := range of {
			detail := f.detail()
			if unlisted > 0 && k == len(of)-1 {
				noun := "file"
				if unlisted > 1 {
					noun = "files"
				}
				detail += fmt.Sprintf("; %d more held %s not listed", unlisted, noun)
			}

			sh := s.Shares[f.key.share]
			sh.Conditions = append(sh.Conditions, Condition{
				Name:    conditionFileReplayHeld,
				Subject: Subject{Scope: ScopeShare, ID: f.key.share.String()},
				Cause:   f.err,
				Detail:  detail,
				Since:   f.since,
			})
			s.Shares[f.key.share] = sh
		}

		i = j
	}
}

// detail is what file_replay_held says of f: the file, what holds it, and
// what it serves meanwhile.
func (f unappliedFile) detail() string {
	why := "its journal record is unread; it is retried until the record reads"
	if merrs.FileRecordUndecodable(f.err) {
		why = "a store record of its own does not decode; it is retried until the record is repaired"
	}

	return "file " + f.key.file.String() + ": held since the start: " + why +
		"; its reads fail and its writes are taken, their existence commit waiting, until then"
}

// byShareThenFile orders held files as file_replay_held lists them: by share,
// then lowest file first.
func byShareThenFile(a, b unappliedFile) int {
	return cmp.Or(bytes.Compare(a.key.share[:], b.key.share[:]), bytes.Compare(a.key.file[:], b.key.file[:]))
}

// holdUnapplied adds the files a start skipped to the set and starts the retry
// that runs their step 3 again, if none runs. The caller holds mu.
func (e *Engine) holdUnapplied(files []unappliedFile) {
	if len(files) == 0 || e.closed.Load() {
		return
	}

	u := &e.unapplied

	now := e.d.Clock.Now()
	for i := range files {
		files[i].since = now
	}

	// The raise lines are logged before the set takes the files, so no re-run
	// can clear a line before it is raised, and outside u.mu, so no Read or
	// group commit waits on the log. The files Stats lists are logged: at
	// most maxHeldConditions of a share, lowest first; the clear of one not
	// logged logs nothing.
	slices.SortFunc(files, byShareThenFile)
	logged := map[entity.ShareID]int{}
	for i, f := range files {
		if logged[f.key.share] == maxHeldConditions {
			continue
		}
		logged[f.key.share]++
		files[i].listed = true
		e.raiseCondition(condKey{conditionFileReplayHeld, f.key}, raising{
			Condition: Condition{
				Name:    conditionFileReplayHeld,
				Subject: Subject{Scope: ScopeShare, ID: f.key.share.String()},
				Cause:   f.err,
				Detail:  f.detail(),
			},
			level:  slog.LevelError,
			attrs:  []any{"file", f.key.file},
			logged: true,
		})
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	if u.files == nil {
		u.files = map[unappliedKey]unappliedFile{}
	}

	for _, f := range files {
		u.files[f.key] = f
	}

	u.n.Store(int64(len(u.files)))

	if !u.running {
		u.running = true

		e.retrying.wg.Add(1)

		go e.retryUnapplied()
	}
}

// retryUnapplied is the retry of step 3 for the files a start skipped, one
// goroutine for the engine: every unreadableRetry it runs the step again for
// each, until none is left or Close cancels it. The journal re-tests an unread
// file's gate on every Since, so the step's own call is the probe and no timer
// retries a record itself (RFC 28 §3.3).
func (e *Engine) retryUnapplied() {
	defer e.retrying.wg.Done()

	for {
		select {
		case <-e.d.Clock.After(unreadableRetry):
		case <-e.retrying.ctx.Done():
			return
		}

		if e.rerunUnapplied(e.retrying.ctx) {
			return
		}
	}
}

// rerunUnapplied runs step 3 once for every file in the set and reports
// whether the set is empty, which ends the retry, or ctx ended.
func (e *Engine) rerunUnapplied(ctx context.Context) bool {
	u := &e.unapplied

	u.mu.RLock()

	files := make([]unappliedFile, 0, len(u.files))
	for _, f := range u.files {
		files = append(files, f)
	}

	u.mu.RUnlock()

	for _, f := range files {
		if ctx.Err() != nil {
			return true
		}

		if e.rerunFile(ctx, f) {
			u.mu.Lock()
			delete(u.files, f.key)
			delete(u.failing, f.key)
			u.n.Store(int64(len(u.files)))
			u.mu.Unlock()
			e.clearCondition(condKey{conditionFileReplayHeld, f.key})
		}
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	if len(u.files) == 0 {
		u.running = false

		return true
	}

	return ctx.Err() != nil
}

// rerunFile is step 3 for one skipped file, under its share's gate so the
// share's handle stays open, and reports whether the file is settled: applied,
// or no longer the engine's because its share was removed. A file still
// unread, a share not serving now, or a failure is kept for the next run.
//
// decision: the re-run applies the backlog only: the changes below the
// version the journal drew next at the start that skipped the file. A write
// the file took while held is above it and is the group commit's, which
// leaves the file alone until this run applies, so no version is applied
// twice and none is committed below the applied version, where the store
// would skip it as already committed. Overturned by a re-run that must also
// apply writes taken while held, which would need the group commit to commit
// them in version order with the backlog.
func (e *Engine) rerunFile(ctx context.Context, f unappliedFile) bool {
	b, err := e.enter(f.key.share)
	if err != nil {
		return errors.Is(err, errRemoved)
	}
	defer b.gate.leave()

	var o opened

	err = e.replayFile(ctx, &o, b, f.id, e.d.Clock.Now(), f.ceiling)
	if err != nil {
		for i := len(o.undoRebuilds) - 1; i >= 0; i-- {
			o.undoRebuilds[i]()
		}

		// Logged once per file until a re-run succeeds, as the group commit logs
		// a failing commit once and its clearing once, so a store outage does
		// not log every minute for every held file; and only for a file whose
		// raise line was logged, so many held files log no more than their
		// conditions list.
		if f.listed && !errors.Is(err, journal.ErrUnreadable) && ctx.Err() == nil && e.unapplied.failed(f.key) {
			e.d.Logger.Warn(
				"step 3 of a file the start skipped failed, retried later",
				"share", f.key.share, "file", f.key.file, "err", err,
			)
		}

		return false
	}

	// What the replay rebuilt is posted as publishOpened posts it.
	for _, q := range o.removals {
		q.post()
	}

	for _, run := range o.rebuilt {
		run()
	}

	return true
}
