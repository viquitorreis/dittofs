package metadatatest

import (
	"maps"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// testEncodings is how the suite's blocks say they were written: a transform
// that takes no material, then one under a data key. A block without
// encodings writes nothing in the census, so with it Check, which every case
// ends with, compares a census that is not empty.
func testEncodings() []entity.Encoding {
	return []entity.Encoding{
		{
			Transform: 1,
			Version:   1,
			Applied:   true,
		},
		{
			Transform: 2,
			Version:   1,
			Applied:   true,
			Material: []entity.MaterialRef{
				{
					Kind:        "data-key",
					ID:          "k1",
					Fingerprint: [32]byte{31: 1},
				},
			},
		},
	}
}

// The census counts each block with encodings once per transform and key it
// names, whether a commit or an abandon created its record, and answers the
// same once its deltas are folded.
func testCensus(t *testing.T, kvo Opener) {
	const mib = 1 << 20

	f := newFS(t, kvo, entity.FoldIdentity)
	_, file := f.create(f.admin, f.root, "data", regular(0o644))
	ns := shareNamespace(t, f.s, f.share.ID)
	v := entity.VersionOf(1)
	blocks := []entity.BlockName{{31: 1}, {31: 2}, {31: 3}}

	for _, name := range blocks {
		must(t, f.s.Content().Intend(ctx, ns, name, metadata.Intent{
			Domain: metadata.DomainShard,
		}))
	}

	encs := testEncodings()

	// The second block is under the key alone, the third is never committed.
	for i, name := range blocks[:2] {
		h := entity.ChunkHash{31: byte(i + 1)}
		off := int64(i) * mib

		must(t, errOf(f.s.Content().Commit(ctx, metadata.BlockCommit{
			Namespace: ns,
			Name:      name,
			Size:      mib,
			Encodings: encs[i:],
			Chunks: []metadata.ChunkAt{
				{
					Hash:   h,
					Length: mib,
				},
			},
			Files: []metadata.FileCommit{
				{
					Share: f.share.ID,
					File:  file.ID,
					Refs: []entity.ChunkRef{
						{
							Offset: off,
							Length: mib,
							Chunk:  h,
							Oldest: v,
							Newest: v,
						},
					},
				},
			},
		})))
	}

	must(t, f.s.Content().Abandon(ctx, ns, blocks[2:]))

	want := map[entity.EncodingCount]bool{
		{
			Transform: 1,
			Version:   1,
			Blocks:    1,
		}: true,
		{
			Transform: 2,
			Version:   1,
			Material:  encs[1].Material[0],
			Blocks:    2,
		}: true,
	}

	for _, when := range []string{"first read", "read again, folded"} {
		got := map[entity.EncodingCount]bool{}
		for _, c := range all(t, f.s.Blocks(ns).Census(ctx)) {
			got[c] = true
		}

		if !maps.Equal(got, want) {
			t.Errorf("census, %s = %v, want %v", when, got, want)
		}
	}

	must(t, f.s.Check(ctx))
}
