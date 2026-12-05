package v4

import (
	"math"

	"github.com/cubbit/dittofs/pkg/vfs"
)

// The want values of share_access's want part OPEN reads beside
// wantCancel (RFC 8881 section 18.16.1).
const (
	wantNoPreference = 0x0000 // OPEN4_SHARE_ACCESS_WANT_NO_PREFERENCE
	wantRead         = 0x0100 // OPEN4_SHARE_ACCESS_WANT_READ_DELEG
	wantWrite        = 0x0200 // OPEN4_SHARE_ACCESS_WANT_WRITE_DELEG
	wantAny          = 0x0300 // OPEN4_SHARE_ACCESS_WANT_ANY_DELEG
	wantNone         = 0x0400 // OPEN4_SHARE_ACCESS_WANT_NO_DELEG
)

// The open_delegation_type4 values, the why_no_delegation4 reasons OPEN
// answers and limit_by4's NFS_LIMIT_SIZE (RFC 8881 section 18.16.2).
const (
	delegNone      = 0 // OPEN_DELEGATE_NONE
	delegRead      = 1 // OPEN_DELEGATE_READ
	delegWrite     = 2 // OPEN_DELEGATE_WRITE
	delegNoneExt   = 3 // OPEN_DELEGATE_NONE_EXT
	whyNotWanted   = 0 // WND4_NOT_WANTED
	whyContention  = 1 // WND4_CONTENTION
	whyCancelled   = 7 // WND4_CANCELLED
	limitSize      = 1 // NFS_LIMIT_SIZE
	delegSeqid     = 1 // the seqid a delegation stateid keeps
	aceAllowedType = 0 // ACE4_ACCESS_ALLOWED_ACE_TYPE
)

// openDelegation is open_delegation4: no delegation, a read or a write one,
// or from NFSv4.1 none with its reason; a type past OPEN_DELEGATE_NONE_EXT,
// or that one under NFSv4.0, fails decoding.
type openDelegation struct {
	Type  uint32              `xdr:"union"`
	_     struct{}            `xdr:"case=0"`         // OPEN_DELEGATE_NONE
	Read  openReadDelegation  `xdr:"case=1"`         // OPEN_DELEGATE_READ
	Write openWriteDelegation `xdr:"case=2"`         // OPEN_DELEGATE_WRITE
	None  openNoneDelegation  `xdr:"case=3,since=1"` // OPEN_DELEGATE_NONE_EXT
}

// openReadDelegation is open_read_delegation4.
type openReadDelegation struct {
	Stateid     stateid4
	Recall      bool
	Permissions nfsace4
}

// openWriteDelegation is open_write_delegation4.
type openWriteDelegation struct {
	Stateid     stateid4
	Recall      bool
	SpaceLimit  spaceLimit
	Permissions nfsace4
}

// spaceLimit is nfs_space_limit4: a size in bytes or a count of blocks; a
// limit_by4 past NFS_LIMIT_BLOCKS fails decoding.
type spaceLimit struct {
	LimitBy  uint32    `xdr:"union"`
	Filesize uint64    `xdr:"case=1"` // NFS_LIMIT_SIZE
	Blocks   modBlocks `xdr:"case=2"` // NFS_LIMIT_BLOCKS
}

// modBlocks is nfs_modified_limit4.
type modBlocks struct {
	NumBlocks     uint32
	BytesPerBlock uint32
}

// openNoneDelegation is open_none_delegation4: why no delegation was given,
// with the promise WND4_CONTENTION and WND4_RESOURCE carry, nothing for any
// other reason.
type openNoneDelegation struct {
	Why        uint32   `xdr:"union"`
	WillPush   bool     `xdr:"case=1"` // WND4_CONTENTION
	WillSignal bool     `xdr:"case=2"` // WND4_RESOURCE
	_          struct{} `xdr:"default"`
}

// want is the caching grant an OPEN at minor version minor asks for its
// share_access word access, which shareMode has checked: read and write for
// any delegation or a write one, read for a read one, none for no delegation
// and a cancel, whatever access it asks, and never a handle grant; with no
// preference, read and write where it asks write, read where it asks read
// alone. The push and signal flags are hints and never answered, as nothing
// pushes a delegation or signals one available.
//
// decision: an OPEN that states no preference asks the delegation its
// access needs, read and write for a write and read for a read alone, so a
// client that never names a want is offered what it opened for, and a
// second reader is not recalled over a write delegation the first never
// needed (RFC 8881 section 18.16.3 leaves the choice to the server and reads
// a named want regardless of the access). Overturned if a supported client
// is seen recalled over files it never meant to cache.
func want(minor, access uint32) vfs.GrantKind {
	if minor == 0 {
		// decision: no delegations for NFSv4.0 clients. A recall there needs
		// the separate callback connection the client names, opened from the
		// node that last heard from it, with no rebinding after a node loss,
		// and an NFSv4.0 stateid is checked against a principal only, not a
		// client (RFC 21 section 5.3). Overturned if pinned NFSv4.0 clients
		// show the extra round trips in a benchmark.
		return vfs.GrantNone
	}

	switch access & wantDelegMask {
	case wantNoPreference:
		if access&shareWrite == 0 {
			return vfs.GrantRead
		}

		return vfs.GrantRead | vfs.GrantWrite
	case wantAny, wantWrite:
		return vfs.GrantRead | vfs.GrantWrite
	case wantRead:
		return vfs.GrantRead
	default:
		return vfs.GrantNone
	}
}

// delegation is the open_delegation4 OPEN answers for the grant g the open
// was given, nil for none, at the want value w: a write delegation where g
// caches writes, a read one otherwise; with none, OPEN_DELEGATE_NONE where w
// stated no preference, else OPEN_DELEGATE_NONE_EXT, WND4_NOT_WANTED for no
// delegation, WND4_CANCELLED for a cancel and WND4_CONTENTION for the rest,
// a refusal at the grant budget among them, since the service names no
// reason, with no push promised. A delegation's stateid is g's at seqid 1,
// recall false, a write one's space limit the largest size and both one
// empty ACE4_ACCESS_ALLOWED entry: each value promises the client nothing,
// no limit to honour and no access decided on its own, as RFC 8881 section
// 18.16.2 gives no default for them. It is errUnspelled for a grant no
// stateid spells.
func delegation(g *vfs.CachingGrant, w uint32) (openDelegation, error) {
	if g == nil {
		switch w {
		case wantNoPreference:
			return openDelegation{Type: delegNone}, nil
		case wantNone:
			return openDelegation{
				Type: delegNoneExt,
				None: openNoneDelegation{Why: whyNotWanted},
			}, nil
		case wantCancel:
			return openDelegation{
				Type: delegNoneExt,
				None: openNoneDelegation{Why: whyCancelled},
			}, nil
		default:
			return openDelegation{
				Type: delegNoneExt,
				None: openNoneDelegation{Why: whyContention},
			}, nil
		}
	}

	seq, other, err := vfs.EncodeStateID(vfs.StateRef{
		Type:     vfs.StateGrant,
		Shard:    g.ID.Shard,
		Instance: g.ID.Instance,
		Token:    g.ID.Token,
		Seq:      delegSeqid,
	})
	if err != nil {
		return openDelegation{}, errUnspelled
	}

	s := stateid4{Seqid: seq, Other: other}

	empty := nfsace4{Type: aceAllowedType}
	if g.Kind&vfs.GrantWrite != 0 {
		return openDelegation{
			Type: delegWrite,
			Write: openWriteDelegation{
				Stateid:     s,
				SpaceLimit:  spaceLimit{LimitBy: limitSize, Filesize: math.MaxUint64},
				Permissions: empty,
			},
		}, nil
	}

	return openDelegation{
		Type: delegRead,
		Read: openReadDelegation{Stateid: s, Permissions: empty},
	}, nil
}
