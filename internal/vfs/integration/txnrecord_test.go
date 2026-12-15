package integration

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
)

// txnKeys is what the final attempt of one committed transaction wrote, by
// class: an overwrite record (existence), a watched file's record (size, and
// files counts them), a journal's sync mark (marks), or any key that is not an
// overwrite record (other, a file record and a sync mark included). straddled
// says the record was emptied while the transaction was under way.
type txnKeys struct {
	existence, size, marks, other bool
	files                         int
	straddled                     bool
}

// txnRecord passes every call through to the store's kv.KV and records, for
// each Update that committed, whether its final attempt wrote an existence key
// (an overwrite record, F‖share‖file‖ov), a size key (the file record,
// F‖share‖file, of a watched file once watch was called), a sync mark key
// (J‖journal‖sm‖stream), only other keys, or
// several of them. Earlier attempts the backend retried count for nothing. It
// answers nothing in the store's place: it is the pass-through record a test
// may assert on, beside kv.Counting.
//
// decision: a transaction is classified by its keys' prefixes, from the key
// layout of pkg/metadata/kv/keys; a change of that layout must change
// existenceKey, sizeKey and syncMarkKey, or every transaction reads as the
// storm's. Only the overwrite record marks an existence commit: a chmod writes
// the share's version floor (S‖share‖vf) too, so that key would count every
// chmod as the engine's. Only the file record marks a size commit: the sync
// marks of a journal (J‖journal‖sm) and the open generation it reads are not
// sizes.
type txnRecord struct {
	kv.KV

	now func() time.Time // nil: time.Now

	mu       sync.Mutex
	recorded []txnKeys
	began    []time.Time            // when each recorded transaction began, by index
	watched  map[entity.FileID]bool // nil: every file record is a size
	drains   int                    // how many times the record was emptied
}

// clock is the record's time: now, or the wall clock.
func (r *txnRecord) clock() time.Time {
	if r.now != nil {
		return r.now()
	}

	return time.Now()
}

// recordTxn notes the keys one attempt of a transaction writes.
type recordTxn struct {
	kv.Txn

	seen    *txnKeys
	watched map[entity.FileID]bool
}

func (t recordTxn) Set(key, value []byte) error {
	t.note(key)

	return t.Txn.Set(key, value)
}

func (t recordTxn) Delete(key []byte) error {
	t.note(key)

	return t.Txn.Delete(key)
}

func (t recordTxn) note(key []byte) {
	switch {
	case existenceKey(key):
		t.seen.existence = true
	case sizeKey(key) && (t.watched == nil || t.watched[fileOf(key)]):
		t.seen.size, t.seen.other = true, true
		t.seen.files++
	case syncMarkKey(key):
		t.seen.marks, t.seen.other = true, true
	default:
		t.seen.other = true
	}
}

// watch makes only the records of ids sizes from now on, so a file record
// the store writes for another reason, a directory's fold or a file the
// benchmark does not write, reads as other. Transactions recorded before stay
// as they were classified.
func (r *txnRecord) watch(ids []entity.FileID) {
	watched := make(map[entity.FileID]bool, len(ids))
	for _, id := range ids {
		watched[id] = true
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.watched = watched
}

func (r *txnRecord) Update(ctx context.Context, fn func(kv.Txn) error) error {
	began := r.clock()

	r.mu.Lock()
	watched, drains := r.watched, r.drains
	r.mu.Unlock()

	var seen txnKeys

	err := r.KV.Update(ctx, func(t kv.Txn) error {
		seen = txnKeys{}

		return fn(recordTxn{Txn: t, seen: &seen, watched: watched})
	})
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	seen.straddled = r.drains != drains
	r.recorded = append(r.recorded, seen)
	r.began = append(r.began, began)

	return nil
}

// takeTxns returns the transactions committed since the last take or
// takeTxns, in commit order, and resets the record.
func (r *txnRecord) takeTxns() []txnKeys {
	recorded, _ := r.takeTimed()

	return recorded
}

// takeTimed is takeTxns with when each transaction began.
func (r *txnRecord) takeTimed() ([]txnKeys, []time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	recorded, began := r.recorded, r.began
	r.recorded, r.began = nil, nil
	r.drains++

	return recorded, began
}

// existenceCommit is one existence commit of a window: how many watched files
// it wrote and when its transaction began, from the window's start.
type existenceCommit struct {
	files int
	at    time.Duration
}

func (c existenceCommit) String() string {
	return fmt.Sprintf("%d files at %v", c.files, c.at)
}

// window runs wait as a measurement window and returns the watched files'
// existence commits of it, with how long it lasted. The clock starts before the
// record is emptied, so that length covers every commit counted.
func (r *txnRecord) window(wait func()) (commits []existenceCommit, took time.Duration) {
	start := r.clock()

	r.takeTxns()
	wait()

	txns, began := r.takeTimed()
	for i, t := range txns {
		if counted(t) {
			commits = append(commits, existenceCommit{files: t.files, at: began[i].Sub(start)})
		}
	}

	return commits, r.clock().Sub(start)
}

// take returns the committed transactions since the last take, those that
// wrote an existence key (mixed ones included) and those among them that also
// wrote other keys, and resets the record.
func (r *txnRecord) take() (engine, mixed int) {
	for _, t := range r.takeTxns() {
		if t.existence {
			engine++
		}

		if t.existence && t.other {
			mixed++
		}
	}

	return engine, mixed
}

// kindLen is the length of a key's leading kind byte.
const kindLen = 1

// fileRecordLen is the length of F‖share‖file, the file record's key; a key
// under it has a sub-kind byte after.
const fileRecordLen = kindLen + 2*keys.IDLen

// journalKeyLen is the length of J‖journal, a journal record's key prefix;
// the sub-kind byte follows it.
const journalKeyLen = 1 + keys.IDLen

// syncMarkStreamLen is the width of the stream in a sync mark key.
const syncMarkStreamLen = 4

// existenceKey reports whether key is an overwrite record, which only an
// existence commit of an overwrite writes.
func existenceKey(key []byte) bool {
	return len(key) > fileRecordLen && key[0] == keys.KindF && key[fileRecordLen] == keys.FOv
}

// sizeKey reports whether key is a file record, the key that holds the file's
// committed size, which an existence commit of an append writes.
func sizeKey(key []byte) bool {
	return len(key) == fileRecordLen && key[0] == keys.KindF
}

// syncMarkKey reports whether key is a journal's sync mark,
// J‖journal‖sm‖stream, which the group commit writes on an fsync's path. Only
// the whole key counts: writeMarks sets no shorter one (a prefix of it is no
// mark).
func syncMarkKey(key []byte) bool {
	return len(key) == journalKeyLen+1+syncMarkStreamLen && key[0] == keys.KindJ && key[journalKeyLen] == keys.JSm
}

// fileOf is the file ID of a file record, F‖share‖file.
func fileOf(key []byte) entity.FileID {
	return entity.FileID(key[kindLen+keys.IDLen : fileRecordLen])
}

// appendBurstError checks the transactions committed while the 64 fsyncs of an
// appending burst ran, in a composition whose existence timer cannot come due
// in the window: no transaction may write a watched file's record (a size),
// the existence commit RFC 8 §15.4's B5 forbids on an fsync's path. It answers
// how many transactions wrote a sync mark, the group commit's marks, and how
// many wrote neither, such as the composition's usage fold, a directory's fold
// or the record of a file the benchmark does not write, which it leaves
// unbounded.
//
// decision: marks transactions are the journal reporting its sync marks, the
// node's real behaviour, and are outside the bound. The others run on no
// fsync's path, so they are counted apart, not as marks: syncAndCommit returns
// before committing an empty batch (pkg/engine/groupcommit.go:953), and the
// folds are the only other writers in this composition. A third writer in
// the composition, or an fsync that waits on one of the others, reopens it.
func appendBurstError(txns []txnKeys) (marks, others int, err error) {
	sizes := 0

	for _, t := range txns {
		switch {
		case t.size:
			sizes++
		case t.marks:
			marks++
		default:
			others++
		}
	}

	if sizes > 0 {
		return marks, others, fmt.Errorf(
			"%d transactions wrote a file record, want none: no existence commit on an fsync path",
			sizes,
		)
	}

	return marks, others, nil
}

// existenceCommits returns, for each transaction that wrote a watched file's
// record, how many it wrote: the existence commits of the watched files, one
// entry per transaction, so a round split in two shows as two entries. A
// transaction already under way when the record was emptied is left out, even
// one that lands inside the window: the count may miss one commit at the
// window's start, never count one from before it.
func existenceCommits(txns []txnKeys) []int {
	var files []int

	for _, t := range txns {
		if counted(t) {
			files = append(files, t.files)
		}
	}

	return files
}

// counted is whether t is an existence commit of the watched files that the
// window counts: one that wrote a watched file's record and was not under way
// when the record was emptied.
func counted(t txnKeys) bool {
	return t.size && !t.straddled
}

// appendIntervalError checks the existence commits of an append-interval
// window, which opens once every watched write was staged: RFC 8 §5.2 commits
// every file synced since the last group commit together, so one group commit
// takes them all and the window holds at most one.
func appendIntervalError(commits []existenceCommit) error {
	if len(commits) > 1 {
		return fmt.Errorf(
			"%d existence commits %v, want at most one: every watched write was staged "+
				"before the window, so one group commit takes them all",
			len(commits),
			commits,
		)
	}

	return nil
}
