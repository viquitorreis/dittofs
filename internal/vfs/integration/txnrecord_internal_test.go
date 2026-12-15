package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/badgerkv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/metadatatest"
)

// fileKeyOf builds F‖share‖file the way the metadata store lays it out
// (pkg/metadata keys.go), from the key package's own pieces, so a
// change of KindF or IDLen moves the test with them.
func fileKeyOf(sub ...byte) []byte {
	key := []byte{keys.KindF}
	key = keys.ID(key, make([]byte, keys.IDLen))
	key = keys.ID(key, make([]byte, keys.IDLen))

	return append(key, sub...)
}

// shareKeyOf builds S‖share‖sub.
func shareKeyOf(sub byte) []byte {
	key := keys.ID([]byte{keys.KindS}, make([]byte, keys.IDLen))

	return append(key, sub)
}

// syncMarkKeyOf builds J‖journal‖sm‖stream, the stream 4 bytes big-endian, a
// key the group commit writes on every fsync's path.
func syncMarkKeyOf() []byte {
	key := keys.ID([]byte{keys.KindJ}, make([]byte, keys.IDLen))
	key = append(key, keys.JSm)

	return binary.BigEndian.AppendUint32(key, 1)
}

// openGenKeyOf builds J‖journal‖og, the journal's open generation, which a
// marks write reads and never writes.
func openGenKeyOf() []byte {
	key := keys.ID([]byte{keys.KindJ}, make([]byte, keys.IDLen))

	return append(key, keys.JOg)
}

func TestKeyClassifiers(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		key                    []byte
		existence, size, marks bool
	}{
		{"overwrite record", keys.Uint64(fileKeyOf(keys.FOv), 4096), true, false, false},
		{"overwrite range prefix", fileKeyOf(keys.FOv), true, false, false},
		{"file record", fileKeyOf(), false, true, false},
		{"acl", fileKeyOf(keys.FAcl), false, false, false},
		{"streams", fileKeyOf(keys.FS), false, false, false},
		{"hole", keys.Uint64(fileKeyOf(keys.FH), 0), false, false, false},
		{"history", fileKeyOf(keys.FHis), false, false, false},
		{"share version floor", shareKeyOf(keys.SVf), false, false, false},
		{"share sync mark sub-kind", shareKeyOf(keys.JSm), false, false, false},
		{"sync mark", syncMarkKeyOf(), false, false, true},
		{"sync marks prefix, no stream", syncMarkKeyOf()[:journalKeyLen+1], false, false, false},
		{"sync mark, stream one byte short", syncMarkKeyOf()[:journalKeyLen+syncMarkStreamLen], false, false, false},
		{"sync mark, one byte long", append(syncMarkKeyOf(), 0), false, false, false},
		{"open generation", openGenKeyOf(), false, false, false},
		{"journal kind alone", []byte{keys.KindJ}, false, false, false},
		{"journal id alone", syncMarkKeyOf()[:journalKeyLen], false, false, false},
		{"format record", keys.Format, false, false, false},
		{"empty", nil, false, false, false},
		{"file kind alone", []byte{keys.KindF}, false, false, false},
		{"one byte short of a file record", fileKeyOf()[:keys.IDLen*2], false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := existenceKey(tc.key); got != tc.existence {
				t.Errorf("existenceKey = %v, want %v", got, tc.existence)
			}

			if got := sizeKey(tc.key); got != tc.size {
				t.Errorf("sizeKey = %v, want %v", got, tc.size)
			}

			if got := syncMarkKey(tc.key); got != tc.marks {
				t.Errorf("syncMarkKey = %v, want %v", got, tc.marks)
			}
		})
	}
}

func TestTxnRecordClassifiesCommittedTransactions(t *testing.T) {
	db, err := badgerkv.Open(badgerkv.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}

	t.Cleanup(func() {
		_ = db.Close()
	})

	rec := &txnRecord{KV: db}
	ctx := context.Background()

	set := func(keys ...[]byte) error {
		return rec.Update(ctx, func(tx kv.Txn) error {
			for _, key := range keys {
				if err := tx.Set(key, []byte("v")); err != nil {
					return err
				}
			}

			return nil
		})
	}

	if err := set(fileKeyOf()); err != nil {
		t.Fatal(err)
	}

	if err := set(syncMarkKeyOf()); err != nil {
		t.Fatal(err)
	}

	if err := set(keys.Uint64(fileKeyOf(keys.FOv), 0), fileKeyOf()); err != nil {
		t.Fatal(err)
	}

	errAbort := errors.New("abort")
	if err := rec.Update(ctx, func(tx kv.Txn) error {
		if err := tx.Set(fileKeyOf(), []byte("v")); err != nil {
			return err
		}

		return errAbort
	}); !errors.Is(err, errAbort) {
		t.Fatalf("an aborted update returned %v, want %v", err, errAbort)
	}

	want := []txnKeys{
		{size: true, other: true, files: 1},
		{marks: true, other: true},
		{existence: true, size: true, other: true, files: 1},
	}
	if got := rec.takeTxns(); !slices.Equal(got, want) {
		t.Fatalf("takeTxns = %+v, want %+v", got, want)
	}

	if got := rec.takeTxns(); len(got) != 0 {
		t.Fatalf("takeTxns after a take = %+v, want none", got)
	}
}

func TestTakeAndTakeTxnsShareOneReset(t *testing.T) {
	rec := &txnRecord{
		recorded: []txnKeys{
			{existence: true, other: true},
			{existence: true},
			{other: true},
		},
	}

	if engine, mixed := rec.take(); engine != 2 || mixed != 1 {
		t.Fatalf("take = %d existence, %d mixed, want 2 and 1", engine, mixed)
	}

	if got := rec.takeTxns(); len(got) != 0 {
		t.Fatalf("takeTxns after take = %+v, want none: both read one record", got)
	}
}

// TestTxnRecordClassifiesTheStoresOwnKeys builds the store as the bench does,
// over a record around a real badger, and classifies what the store itself
// writes: a create writes a file record and an append's existence commit
// does too, and only an overwrite's existence commit writes an overwrite
// record. A marks write writes only sync mark keys, which also pins
// syncMarkKey against the store. A drift of the store's key layout from
// existenceKey, sizeKey and syncMarkKey fails here, which TestKeyClassifiers'
// own key builders cannot show.
func TestTxnRecordClassifiesTheStoresOwnKeys(t *testing.T) {
	rec, fs := recordedFS(t)

	_, made := fs.Create(t, fs.Admin, fs.Root, "f", metadata.Regular(0o644))
	if got := countOf(rec.takeTxns()); got.size != 1 || got.existence != 0 {
		t.Fatalf(
			"create: %d size, %d existence transactions, want 1 and 0",
			got.size,
			got.existence,
		)
	}

	version := made.Version.Counter()
	commit := func(counter uint64) {
		t.Helper()
		commitWrite(t, fs, made.ID, counter)
	}

	commit(version + 1)

	if got := countOf(rec.takeTxns()); got.size != 1 || got.existence != 0 {
		t.Fatalf(
			"append: %d size, %d existence transactions, want 1 and 0",
			got.size,
			got.existence,
		)
	}

	commit(version + 2)

	if got := countOf(rec.takeTxns()); got.size != 1 || got.existence != 1 {
		t.Fatalf(
			"overwrite: %d size, %d existence transactions, want 1 and 1",
			got.size,
			got.existence,
		)
	}

	if _, err := fs.Store.Existence().Commit(t.Context(), nil, &metadata.MarksWrite{
		Marks: []entity.SyncMark{{Stream: 1, Segment: 1, Through: 4096}},
	}); err != nil {
		t.Fatalf("write the marks: %v", err)
	}

	if got := rec.takeTxns(); !slices.Equal(got, []txnKeys{{marks: true, other: true}}) {
		t.Fatalf("marks: %+v, want one marks transaction and nothing else", got)
	}
}

type txnCounts struct {
	size, existence, marks int
}

func countOf(txns []txnKeys) txnCounts {
	var c txnCounts

	for _, t := range txns {
		if t.size {
			c.size++
		}

		if t.existence {
			c.existence++
		}

		if t.marks {
			c.marks++
		}
	}

	return c
}

func TestAppendBurstError(t *testing.T) {
	marks := txnKeys{marks: true, other: true}
	share := txnKeys{other: true}
	size := txnKeys{size: true, other: true}

	for _, tc := range []struct {
		name                  string
		txns                  []txnKeys
		wantMarks, wantOthers int
		wantErr               bool
	}{
		{"nothing committed", nil, 0, 0, false},
		{"one marks transaction", []txnKeys{marks}, 1, 0, false},
		{"three marks transactions", []txnKeys{marks, marks, marks}, 3, 0, false},
		{"one share transaction", []txnKeys{share}, 0, 1, false},
		{"a marks and a share transaction", []txnKeys{share, marks}, 1, 1, false},
		{"one grouped existence commit", []txnKeys{size}, 0, 0, true},
		{"two grouped existence commits", []txnKeys{size, size}, 0, 0, true},
		{"a marks transaction and a grouped commit", []txnKeys{marks, size}, 1, 0, true},
		{"a commit per file", slices.Repeat([]txnKeys{size}, 64), 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotMarks, gotOthers, err := appendBurstError(tc.txns)
			if (err != nil) != tc.wantErr {
				t.Fatalf("appendBurstError = %v, want an error: %v", err, tc.wantErr)
			}

			if gotMarks != tc.wantMarks || gotOthers != tc.wantOthers {
				t.Fatalf(
					"appendBurstError = %d marks, %d others, want %d and %d",
					gotMarks,
					gotOthers,
					tc.wantMarks,
					tc.wantOthers,
				)
			}
		})
	}
}

// recordedFS is a store as the bench builds it, over a record around a real
// badger, with the record emptied of the store's own setup.
func recordedFS(t *testing.T) (*txnRecord, *metadatatest.FS) {
	t.Helper()

	rec := &txnRecord{}
	fs := metadatatest.NewFS(t, func(tb testing.TB) kv.KV {
		db, err := badgerkv.Open(badgerkv.Options{Dir: tb.TempDir()})
		if err != nil {
			tb.Fatalf("open the store: %v", err)
		}

		tb.Cleanup(func() {
			_ = db.Close()
		})

		rec.KV = db

		return rec
	})

	rec.takeTxns()

	return rec, fs
}

// commitWrite commits the existence of one 4 KiB write of file at version
// counter, as the engine's group commit does.
func commitWrite(t *testing.T, fs *metadatatest.FS, file entity.FileID, counter uint64) {
	t.Helper()

	op := metadata.PendingOp{
		Version: entity.VersionOf(counter),
		Kind:    metadata.OpWrite,
		Extent:  entity.Extent{Length: 4096},
		Mtime:   time.Now(),
		Ctime:   time.Now(),
	}

	failed, err := fs.Store.Existence().Commit(t.Context(), []metadata.PendingExistence{{
		Share: fs.Share.ID,
		File:  file,
		Ops:   []metadata.PendingOp{op},
	}}, nil)
	if err != nil || failed[file] != nil {
		t.Fatalf("commit existence: %v, %v", err, failed[file])
	}
}

// fileRecordOf builds F‖share‖file with the share's bytes unlike any file
// ID the tests use, so a file ID read from the wrong offset cannot match.
func fileRecordOf(file entity.FileID) []byte {
	key := keys.ID([]byte{keys.KindF}, bytes.Repeat([]byte{0xaa}, keys.IDLen))

	return keys.ID(key, file[:])
}

// TestTxnRecordWatchesOnlyTheGivenFiles: once watching, a transaction is a
// size only for a watched file's record, however many other keys it wrote,
// and a record of any other file reads as other.
func TestTxnRecordWatchesOnlyTheGivenFiles(t *testing.T) {
	db, err := badgerkv.Open(badgerkv.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}

	t.Cleanup(func() {
		_ = db.Close()
	})

	watched, unwatched := entity.FileID{1}, entity.FileID{2}
	rec := &txnRecord{KV: db}
	rec.watch([]entity.FileID{watched})

	set := func(keys ...[]byte) {
		t.Helper()

		if err := rec.Update(t.Context(), func(tx kv.Txn) error {
			for _, key := range keys {
				if err := tx.Set(key, []byte("v")); err != nil {
					return err
				}
			}

			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	set(syncMarkKeyOf(), fileRecordOf(unwatched), fileRecordOf(watched), shareKeyOf(keys.SVf))
	set(fileRecordOf(unwatched), fileRecordOf(entity.FileID{3}))

	want := []txnKeys{
		{size: true, marks: true, other: true, files: 1},
		{other: true},
	}

	got := rec.takeTxns()
	if !slices.Equal(got, want) {
		t.Fatalf("takeTxns = %+v, want %+v", got, want)
	}

	if commits := existenceCommits(got); !slices.Equal(commits, []int{1}) {
		t.Fatalf("existenceCommits = %v, want [1]: the watched record's transaction alone", commits)
	}
}

func TestExistenceCommits(t *testing.T) {
	commit := txnKeys{size: true, other: true, files: 64}
	fold := txnKeys{other: true}

	for _, tc := range []struct {
		name string
		txns []txnKeys
		want []int
	}{
		{"nothing committed", nil, nil},
		{"folds alone", []txnKeys{fold, fold}, nil},
		{"the probed window", []txnKeys{commit, fold, fold, fold, commit}, []int{64, 64}},
		{
			"a round split in two",
			[]txnKeys{{size: true, files: 40}, {size: true, files: 24}},
			[]int{40, 24},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := existenceCommits(tc.txns); !slices.Equal(got, tc.want) {
				t.Fatalf("existenceCommits = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestTxnRecordIgnoresAFoldOfTheirDirectory runs the fold the node runs every
// second over the directory the bench's files were created in: it rewrites
// the directory's record, which no watched file is, so neither the fsync
// burst check nor the existence count sees it, while an existence commit of
// a watched file still counts once.
func TestTxnRecordIgnoresAFoldOfTheirDirectory(t *testing.T) {
	rec, fs := recordedFS(t)

	ids := make([]entity.FileID, 4)
	versions := make([]uint64, len(ids))

	for i := range ids {
		_, made := fs.Create(t, fs.Admin, fs.Root, fmt.Sprintf("f%d", i), metadata.Regular(0o644))
		ids[i], versions[i] = made.ID, made.Version.Counter()
	}

	fold := func() []txnKeys {
		t.Helper()

		folded, err := fs.Store.Nodes().FoldDeltas(t.Context())
		if err != nil || folded.Dirs != 1 {
			t.Fatalf("fold = %+v, %v, want the root folded", folded, err)
		}

		return rec.takeTxns()
	}

	rec.takeTxns()

	if got := countOf(fold()); got.size != 1 {
		t.Fatalf("an unwatched fold: %d size transactions, want the directory's record", got.size)
	}

	// One more create, so the directory owes a fold again.
	fs.Create(t, fs.Admin, fs.Root, "more", metadata.Regular(0o644))
	rec.watch(ids)
	rec.takeTxns()

	txns := fold()
	if _, _, err := appendBurstError(txns); err != nil {
		t.Fatalf("appendBurstError over the fold = %v, want nil", err)
	}

	if commits := existenceCommits(txns); len(commits) != 0 {
		t.Fatalf("existenceCommits over the fold = %v, want none", commits)
	}

	commitWrite(t, fs, ids[2], versions[2]+1)

	if commits := existenceCommits(rec.takeTxns()); !slices.Equal(commits, []int{1}) {
		t.Fatalf("existenceCommits over an append = %v, want [1]", commits)
	}
}

// TestTxnRecordResetAtTheWindowStart: a create recorded before the watch was
// classified with every file record a size, so a window that does not empty
// the record at its start counts it. The bench measures through window, which
// empties it, so a watched commit before its start is not counted and the one
// inside it is.
func TestTxnRecordResetAtTheWindowStart(t *testing.T) {
	rec, fs := recordedFS(t)

	_, made := fs.Create(t, fs.Admin, fs.Root, "f", metadata.Regular(0o644))
	rec.watch([]entity.FileID{made.ID})

	if commits := existenceCommits(rec.takeTxns()); len(commits) != 1 {
		t.Fatalf("existenceCommits with no reset = %v, want the create counted once", commits)
	}

	_, again := fs.Create(t, fs.Admin, fs.Root, "g", metadata.Regular(0o644))
	rec.watch([]entity.FileID{made.ID, again.ID})
	// The write phase commits before the window.
	commitWrite(t, fs, made.ID, made.Version.Counter()+1)

	commits, _ := rec.window(func() {
		commitWrite(t, fs, again.ID, again.Version.Counter()+1)
	})
	if len(commits) != 1 || commits[0].files != 1 {
		t.Fatalf("window = %v, want one commit of 1 file: the window's one commit", commits)
	}
}

// TestTxnRecordWindowTimesEachCommit: each counted commit carries when its
// transaction began, from the window's start, and neither a transaction before
// the window nor one that is not counted between them shifts the times. The
// record's clock steps one second on every read.
func TestTxnRecordWindowTimesEachCommit(t *testing.T) {
	db, err := badgerkv.Open(badgerkv.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}

	t.Cleanup(func() {
		_ = db.Close()
	})

	var ticks time.Duration

	rec := &txnRecord{
		KV: db,
		now: func() time.Time {
			ticks += time.Second

			return time.Unix(0, 0).Add(ticks)
		},
	}

	set := func(key []byte) {
		t.Helper()

		if err := rec.Update(t.Context(), func(tx kv.Txn) error {
			return tx.Set(key, []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
	}

	set(fileKeyOf()) // before the window: neither counted nor timed in it

	commits, took := rec.window(func() {
		set(fileKeyOf())
		set(syncMarkKeyOf())
		set(fileKeyOf())
	})

	want := []existenceCommit{{files: 1, at: time.Second}, {files: 1, at: 3 * time.Second}}
	if !slices.Equal(commits, want) || took != 4*time.Second {
		t.Fatalf("window = %v in %v, want %v in 4s", commits, took, want)
	}
}

func TestAppendIntervalError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		commits []existenceCommit
		want    string
	}{
		{"nothing committed", nil, ""},
		{"one round", []existenceCommit{{files: 64, at: 900 * time.Millisecond}}, ""},
		{
			"a round split in two",
			[]existenceCommit{
				{files: 13, at: 900 * time.Millisecond},
				{files: 51, at: 905 * time.Millisecond},
			},
			"2 existence commits [13 files at 900ms 51 files at 905ms], " +
				"want at most one: every watched write was staged before the window, " +
				"so one group commit takes them all",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := appendIntervalError(tc.commits)

			got := ""
			if err != nil {
				got = err.Error()
			}

			if got != tc.want {
				t.Fatalf("appendIntervalError = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestTxnRecordLeavesOutACommitUnderWayAtTheReset: a transaction under way
// when the record is emptied may commit before that and be recorded after it,
// so the existence count leaves it out. The record is emptied from inside the
// transaction, which needs no second goroutine.
func TestTxnRecordLeavesOutACommitUnderWayAtTheReset(t *testing.T) {
	rec, _ := recordedFS(t)

	if err := rec.Update(t.Context(), func(tx kv.Txn) error {
		rec.takeTxns()

		// A delete is noted as a write and leaves no record for the store's check to read.
		return tx.Delete(fileKeyOf())
	}); err != nil {
		t.Fatal(err)
	}

	txns := rec.takeTxns()
	if got := countOf(txns); got.size != 1 {
		t.Fatalf("%d size transactions recorded, want the one under way", got.size)
	}

	if commits := existenceCommits(txns); len(commits) != 0 {
		t.Fatalf("existenceCommits = %v, want none: it was under way at the reset", commits)
	}
}
