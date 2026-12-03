package state

import (
	"net/netip"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// Client is a client's record and what the table holds for it in memory.
type Client struct {
	entity.ClientRecord
	Expires time.Duration // the Deps.Clock.Elapsed reading its lease ends at, at this node; zero: no lease
	Pending *Pending      // a proposed instance awaiting its confirm
	// Proved is an input of Propose and Connect, held in a proposal for its
	// confirm: the caller proves the machine credential a Protect record
	// stands on. Without it a caller of the record's own principal is still
	// refused the name of one, at Propose, at a Connect with no proposal, and
	// at the Connect that confirms a proposal (by what Propose was given).
	Proved bool
	// Existing is an input of Connect: find the name's current record of a
	// client whose Recovery is notice and create none, answering not found
	// when there is none.
	Existing bool
	// HeldID is an input of Connect: the client ID the caller claims to hold.
	// A two-step client's Connect with no proposal rebinds only this ID, and
	// a zero one is ErrInvalid; it is checked against the record's own ID and
	// never stored in it, which is why it is not ClientRecord.ID.
	HeldID entity.ClientID
	// From is an input of Connect: the source address a new record of a
	// client whose Recovery is notice is counted against.
	From netip.Addr
}

// Pending is a proposed client instance awaiting its confirm. It is held only
// by the node that answered, and never written.
type Pending struct {
	ID      entity.ClientID  // the ID a confirm makes current: this client's, or a new one for a new Boot
	Boot    [8]byte          // the instance proposed
	Owner   entity.Principal // who proposed it; only it may confirm
	Confirm [8]byte          // what the confirm must present: 64 bits from Deps.Rand
	Expires time.Duration    // Deps.Clock.Elapsed one lease period after the proposal; then it is gone
	Adapter []byte           // becomes the record's Adapter at the confirm; never read here
}

// Proposal is what Propose answers and Connect confirms.
type Proposal struct {
	Client  entity.ClientID // Pending.ID
	Confirm [8]byte         // Pending.Confirm
}

// ClientStatus is what a renewal reports beside the lease.
type ClientStatus struct {
	AdminRevoked      bool       // a reference an administrator revoked is in the client's revoked set
	RecallableRevoked bool       // a grant revoked at its recall deadline is
	ReclaimNeeded     bool       // a shard of its state is in a grace instance it has not finished
	Reclaim           []GraceRef // those instances, which the adapter keeps per session for ReclaimComplete
}

// SessionEnd is how Disconnect ends one session.
type SessionEnd struct {
	Logoff bool   // a logoff or a failed re-authentication's teardown: every open of the session closes
	Last   bool   // the node's last session of the client: the node leaves Reach.Sessions in the same call, at Gen
	Gen    uint64 // with Last: the node's entry's Gen when its last session was decided; a later listing's keeps the entry, and Disconnect returns its Gen
}

// RevokeReason is why a client's state ended without the client asking.
type RevokeReason uint8

const (
	RevokedLeaseExpired RevokeReason = iota // its lease expired, or a reboot replaced it
	RevokedByAdmin                          // an administrator revoked the client
	RevokedGrant                            // one caching grant whose recall missed its deadline
	RevokedShardState                       // a shard's open state was lost: Shard names it
	RevokedShare                            // a share was removed, or moved away to Addr: Share names it
)

// Revocation names state ended without the client asking: Grant for
// RevokedGrant; Shard for RevokedShardState; Share, and Addr for a move
// naming one, for RevokedShare; every piece of the client's state for
// RevokedByAdmin. Adapter is the client record's own bytes, so the
// adapter acts with no read: an NLM host's notice address.
type Revocation struct {
	Client  entity.ClientID
	Grant   GrantID
	Shard   entity.ShardID
	Share   entity.ShareID
	Addr    netip.Addr
	Reason  RevokeReason
	Adapter []byte
	State   uint32 // RevokedShardState of a client whose Recovery is notice: the NSM state number the loss raised, which the host's notice carries; zero otherwise
}
