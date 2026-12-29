package metadatatest

import (
	"slices"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// Inspect.Refs answers a file's live refs whole and in offset order, those
// starting at or after the offset asked, and no other file's or share's.
func testInspectRefs(t *testing.T, kvo Opener) {
	const mib = 1 << 20

	f := newFS(t, kvo, entity.FoldIdentity)
	sh, _, err := f.s.ControlPlane().Share(ctx, f.share.ID)
	must(t, err)

	ha, a := f.create(f.admin, f.root, "a", regular(0o644))
	hb, b := f.create(f.admin, f.root, "b", regular(0o644))
	f.wrote(ha, 3*mib)
	f.wrote(hb, 3*mib)

	v := entity.VersionOf(5)
	ns, name := shareNamespace(t, f.s, f.share.ID), entity.BlockName{0: 0xB1}
	must(t, f.s.Content().Intend(ctx, ns, name, metadata.Intent{
		Domain: metadata.DomainShard,
	}))
	block := metadata.BlockCommit{
		Namespace: ns,
		Name:      name,
		Size:      4 * mib,
		Encodings: testEncodings(),
	}

	refs := make([]entity.ChunkRef, 4)
	for i := range refs {
		h := entity.ChunkHash{0: 0xC0, 31: byte(i)}
		block.Chunks = append(block.Chunks, metadata.ChunkAt{
			Hash:     h,
			Position: int64(i) * mib,
			Length:   mib,
		})
		refs[i] = entity.ChunkRef{
			Offset: int64(i) * mib,
			Length: mib,
			Chunk:  h,
			Oldest: v,
			Newest: v,
		}
	}

	refs[1].Skip, refs[1].Length = 4096, mib-4096
	refs[3].Offset = 0
	block.Files = []metadata.FileCommit{
		{
			Share: f.share.ID,
			File:  a.ID,
			Refs:  []entity.ChunkRef{refs[2], refs[0], refs[1]},
		},
		{
			Share: f.share.ID,
			File:  b.ID,
			Refs:  refs[3:],
		},
	}
	must(t, errOf(f.s.Content().Commit(ctx, block)))

	// What the store adds to a ref as it is committed.
	want := slices.Clone(refs[:3])
	for i := range want {
		want[i].File, want[i].NSGen = a.ID, sh.Write
	}

	for _, tc := range []struct {
		from int64
		want []entity.ChunkRef
	}{
		{-1, want},
		{0, want},
		{1, want[1:]},
		{mib, want[1:]},
		{mib + 1, want[2:]},
		{3 * mib, nil},
	} {
		got := all(t, f.s.Inspect().Refs(ctx, f.share.ID, a.ID, tc.from))
		if !slices.Equal(got, tc.want) {
			t.Errorf("Refs(from %d) = %+v\nwant %+v", tc.from, got, tc.want)
		}
	}

	if got := all(t, f.s.Inspect().Refs(ctx, f.share.ID, b.ID, 0)); len(got) != 1 ||
		got[0].File != b.ID || got[0].Chunk != refs[3].Chunk {
		t.Errorf("Refs of the block's other file = %+v, want its own ref alone", got)
	}

	if got := all(t, f.s.Inspect().Refs(ctx, entity.NewShareID(), a.ID, 0)); len(got) != 0 {
		t.Errorf("Refs of the file under another share = %+v, want none", got)
	}
}
