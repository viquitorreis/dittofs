package metadatatest

import (
	"errors"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// A block that carries one chunk twice is refused, since the repeat would
// count the chunk twice against the block's live count, and the refusal
// leaves the block's intent in place for a correct commit.
func testCommitRefusesRepeatedChunk(t *testing.T, kvo Opener) {
	const mib = 1 << 20
	f := newFS(t, kvo, entity.FoldIdentity)
	_, file := f.create(f.admin, f.root, "data", regular(0o644))
	ns := shareNamespace(t, f.s, f.share.ID)
	var name entity.BlockName
	name[31] = 1
	var a, b entity.ChunkHash
	a[31], b[31] = 1, 2
	must(t, f.s.Content().Intend(ctx, ns, name, metadata.Intent{Domain: metadata.DomainShard}))

	commit := func(second entity.ChunkHash) error {
		v := entity.VersionOf(1)
		_, err := f.s.Content().Commit(ctx, metadata.BlockCommit{Namespace: ns, Name: name, Size: 2 * mib,
			Encodings: testEncodings(),
			Chunks:    []metadata.ChunkAt{{Hash: a, Length: mib}, {Hash: second, Position: mib, Length: mib}},
			Files: []metadata.FileCommit{{Share: f.share.ID, File: file.ID, Refs: []entity.ChunkRef{
				{Length: mib, Chunk: a, Oldest: v, Newest: v},
				{Offset: mib, Length: mib, Chunk: second, Oldest: v, Newest: v}}}}})
		return err
	}
	if err := commit(a); !errors.Is(err, metadata.ErrInconsistent) {
		t.Fatalf("a block carrying a chunk twice: %v, want ErrInconsistent", err)
	}
	if err := commit(b); err != nil {
		t.Fatalf("the corrected commit after a refusal: %v", err)
	}
}

// An intent recorded again under its name, identical, succeeds, so a writer
// whose reply was lost can try again in place, and a commit consumes it; a
// different intent under the name is refused, and so is any intent once the
// name's commit or abandon consumed its intent, which a late duplicate would
// otherwise bring back.
func testIntendAcceptsTheSameIntentAgain(t *testing.T, kvo Opener) {
	const mib = 1 << 20
	f := newFS(t, kvo, entity.FoldIdentity)
	_, file := f.create(f.admin, f.root, "data", regular(0o644))
	ns := shareNamespace(t, f.s, f.share.ID)
	var name entity.BlockName
	name[31] = 2
	i := metadata.Intent{Domain: metadata.DomainShard, ID: 1, Epoch: 2, Node: [16]byte{3}, NodeEpoch: 4}
	must(t, f.s.Content().Intend(ctx, ns, name, i))
	if err := f.s.Content().Intend(ctx, ns, name, i); err != nil {
		t.Fatalf("the same intent recorded again: %v, want success", err)
	}
	other := i
	other.Epoch++
	if err := f.s.Content().Intend(ctx, ns, name, other); !errors.Is(err, metadata.ErrInconsistent) {
		t.Fatalf("a different intent under an intended name: %v, want ErrInconsistent", err)
	}

	var a entity.ChunkHash
	a[31] = 1
	v := entity.VersionOf(1)
	commit := metadata.BlockCommit{Namespace: ns, Name: name, Size: mib,
		Encodings: testEncodings(),
		Chunks:    []metadata.ChunkAt{{Hash: a, Length: mib}},
		Files: []metadata.FileCommit{{Share: f.share.ID, File: file.ID, Refs: []entity.ChunkRef{
			{Length: mib, Chunk: a, Oldest: v, Newest: v}}}}}
	if _, err := f.s.Content().Commit(ctx, commit); err != nil {
		t.Fatalf("the commit after the intent recorded twice: %v", err)
	}
	if err := f.s.Content().Intend(ctx, ns, name, i); !errors.Is(err, metadata.ErrInconsistent) {
		t.Fatalf("the same intent after its commit: %v, want ErrInconsistent", err)
	}

	var abandoned entity.BlockName
	abandoned[31] = 3
	must(t, f.s.Content().Intend(ctx, ns, abandoned, i))
	must(t, f.s.Content().Abandon(ctx, ns, []entity.BlockName{abandoned}))
	if err := f.s.Content().Intend(ctx, ns, abandoned, i); !errors.Is(err, metadata.ErrInconsistent) {
		t.Fatalf("the same intent after its abandon: %v, want ErrInconsistent", err)
	}
}
