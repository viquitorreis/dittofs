// Package vfs is the filesystem service's contract: the one interface the
// protocol adapters call, the values they pass and receive, the errors they
// map, and the codecs of every name a client holds. An adapter imports this
// package and nothing else of the core, so every type it needs from the
// metadata store, open state or identity is aliased here.
package vfs

import (
	"time"

	"github.com/cubbit/dittofs/pkg/identity"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/openstate/state"
)

// The metadata store's types an adapter passes or receives.
type (
	Handle     = entity.Handle // opaque: stored and returned, never built, parsed or compared
	File       = entity.File
	FileID     = entity.FileID
	Attrs      = entity.Attrs
	AttrMask   = entity.AttrMask
	ACL        = entity.ACL
	ACLParts   = entity.ACLParts
	ACLSet     = entity.ACLSet
	ACLFlags   = entity.ACLFlags
	ACE        = entity.ACE
	ACEType    = entity.ACEType
	ACEFlags   = entity.ACEFlags
	Xattr      = entity.Xattr
	Principal  = entity.Principal
	Access     = entity.AccessMask // an access mask in the store's terms
	Usage      = entity.Usage
	Quota      = entity.Quota
	ShareID    = entity.ShareID
	ShardID    = entity.ShardID
	ClientID   = entity.ClientID
	OpenID     = entity.OpenID
	SessionRef = entity.SessionRef
	Durability = entity.Durability
	Protocol   = entity.Protocol // the client record's kind: NFSv3, NFSv4, NLM or SMB
	TimeMask   = entity.TimeMask
	SMBFlags   = entity.SMBShareFlags
	FileType   = entity.FileType
)

// The types a File's Type takes, so an adapter names them from here.
const (
	TypeRegular     = entity.Regular
	TypeDirectory   = entity.Directory
	TypeSymlink     = entity.Symlink
	TypeBlockDevice = entity.BlockDevice
	TypeCharDevice  = entity.CharDevice
	TypeFIFO        = entity.FIFO
	TypeSocket      = entity.Socket
	TypeStream      = entity.Stream
)

// The attributes an Attrs' Mask names, so an adapter reads a PartialError's
// Applied from here.
const (
	AttrOwner  = entity.AttrOwner
	AttrGroup  = entity.AttrGroup
	AttrMode   = entity.AttrMode
	AttrBirth  = entity.AttrBirth
	AttrAccess = entity.AttrAccess
	AttrModify = entity.AttrModify
	AttrSize   = entity.AttrSize
)

// The markers a File's Flags holds that a protocol reports as attributes of
// their own, so an adapter names them from here.
const (
	FlagHidden   = entity.FlagHidden
	FlagSystem   = entity.FlagSystem
	FlagArchive  = entity.FlagArchive
	FlagReadOnly = entity.FlagReadOnly
)

// The rights an Access mask holds that an adapter asks for by name, each the
// store's, so an adapter names them from here. A directory's are the same
// bits under their directory names.
const (
	ReadData        = entity.ReadData
	WriteData       = entity.WriteData
	AppendData      = entity.AppendData
	Execute         = entity.Execute
	DeleteChild     = entity.DeleteChild
	ListDirectory   = entity.ListDirectory
	AddFile         = entity.AddFile
	AddSubdirectory = entity.AddSubdirectory
	ReadNamedAttrs  = entity.ReadNamedAttrs
	WriteNamedAttrs = entity.WriteNamedAttrs
)

// The parts of an ACL a GetACL reads or an ACLSet changes, each the store's.
const (
	ACLAccess      = entity.ACLAccess
	ACLAudit       = entity.ACLAudit
	ACLAuditIfHeld = entity.ACLAuditIfHeld
	ACLListFlags   = entity.ACLListFlags
)

// An ACL entry's kinds and flags, each list's flags, and the rights an entry
// holds, each the store's, so a translation names them from here.
const (
	ACEAllow = entity.ACEAllow
	ACEDeny  = entity.ACEDeny
	ACEAudit = entity.ACEAudit
	ACEAlarm = entity.ACEAlarm

	ACEFileInherit      = entity.ACEFileInherit
	ACEDirInherit       = entity.ACEDirInherit
	ACENoPropagate      = entity.ACENoPropagate
	ACEInheritOnly      = entity.ACEInheritOnly
	ACESuccessfulAccess = entity.ACESuccessfulAccess
	ACEFailedAccess     = entity.ACEFailedAccess
	ACEInherited        = entity.ACEInherited

	ACLProtected     = entity.ACLProtected
	ACLAutoInherited = entity.ACLAutoInherited
	ACLDefaulted     = entity.ACLDefaulted

	EntryRights = entity.EntryRights

	PrincipalGroup = entity.PrincipalGroup // a Principal's Kind when it names a group
)

// The well-known principals an ACL entry names, each the store's.
var (
	Owner              = entity.Owner
	OwnerGroup         = entity.OwnerGroup
	Everyone           = entity.Everyone
	OwnerRights        = entity.OwnerRights
	CreatorOwner       = entity.CreatorOwner
	CreatorGroup       = entity.CreatorGroup
	AuthenticatedUsers = entity.AuthenticatedUsers
	Administrators     = entity.Administrators
	System             = entity.System
	Network            = entity.Network
	BuiltinUsers       = entity.BuiltinUsers
	AnonymousPrincipal = entity.AnonymousPrincipal
	RootPrincipal      = entity.RootPrincipal
)

// The protocols an NFS request is labelled with: NFSv3 with MOUNT, NFSv4, and
// NLM with NSM. Each kind's label is entity's.
const (
	ProtocolNFSv3 = entity.ProtocolNFSv3
	ProtocolNFSv4 = entity.ProtocolNFSv4
	ProtocolNLM   = entity.ProtocolNLM
)

// Open state's types an adapter passes or receives.
type (
	StateRef     = state.StateRef
	StateType    = state.StateType
	OpenRef      = state.OpenRef
	RefKind      = state.RefKind
	Seqs         = state.Seqs
	GrantID      = state.GrantID
	GrantKind    = state.GrantKind
	LeaseKey     = state.LeaseKey
	WatchID      = state.WatchID
	ClientStatus = state.ClientStatus
	ClientRecord = state.Client
	SessionEnd   = state.SessionEnd
	Proposal     = state.Proposal
	GraceRef     = state.GraceRef
	Revocation   = state.Revocation
	RevokeReason = state.RevokeReason
	LockOwner    = state.LockOwner
	ByteRange    = state.ByteRange
	LockRange    = state.LockRange
	Lock         = state.Lock
	LockedError  = state.LockedError
	LockSequence = state.LockSequence
	LockWaiter   = state.LockWaiter
	WaitKind     = state.WaitKind
	CachingGrant = state.CachingGrant
	ChangeMask   = state.ChangeMask
	Change       = state.Change
	AppInstance  = state.AppInstance
)

// The values of open state's enumerations, so an adapter names them from here.
const (
	StateOpen  = state.StateOpen
	StateLock  = state.StateLock
	StateGrant = state.StateGrant
	StateWatch = state.StateWatch

	RefOpened    = state.RefOpened
	RefLocked    = state.RefLocked
	RefDelegated = state.RefDelegated
	RefAnonymous = state.RefAnonymous

	GrantNone   = state.GrantNone
	GrantRead   = state.GrantRead
	GrantWrite  = state.GrantWrite
	GrantHandle = state.GrantHandle

	WaitNone     = state.WaitNone
	WaitPoll     = state.WaitPoll
	WaitCallback = state.WaitCallback

	RevokedLeaseExpired = state.RevokedLeaseExpired
	RevokedByAdmin      = state.RevokedByAdmin
	RevokedGrant        = state.RevokedGrant
	RevokedShardState   = state.RevokedShardState
	RevokedShare        = state.RevokedShare

	ChangeRemove    = state.ChangeRemove
	ChangeRename    = state.ChangeRename
	ChangeAddEntry  = state.ChangeAddEntry
	ChangeAttrs     = state.ChangeAttrs
	ChangeSetID     = state.ChangeSetID
	ChangeSize      = state.ChangeSize
	ChangeTimes     = state.ChangeTimes
	ChangeSecurity  = state.ChangeSecurity
	ChangeStreams   = state.ChangeStreams
	ChangeEnumerate = state.ChangeEnumerate
)

// Identity's value types an adapter passes or receives.
type (
	Identity         = identity.Identity
	ProofKind        = identity.ProofKind
	Protection       = identity.Protection
	Claims           = identity.Claims
	Evidence         = identity.Evidence
	SignInStep       = identity.SignInStep
	SignInService    = identity.Service // vfs.Service is the filesystem's interface
	Transport        = identity.Transport
	NTLMAuthenticate = identity.NTLMAuthenticate
	SignInResult     = identity.SignInResult
	Keys             = identity.Keys
	Scheme           = identity.Scheme
	Spelling         = identity.Spelling
)

// The values of identity's enumerations, so an adapter names them from here.
const (
	ProofNone    = identity.ProofNone
	ProofClaimed = identity.ProofClaimed
	ProofSecret  = identity.ProofSecret
	ProofTicket  = identity.ProofTicket

	ProtectionNone      = identity.ProtectionNone
	ProtectionIntegrity = identity.ProtectionIntegrity
	ProtectionPrivacy   = identity.ProtectionPrivacy

	ServiceNFS  = identity.ServiceNFS
	ServiceCIFS = identity.ServiceCIFS
	ServiceHost = identity.ServiceHost

	TransportNFS = identity.TransportNFS
	TransportSMB = identity.TransportSMB

	SchemeUID        = identity.SchemeUID
	SchemeGID        = identity.SchemeGID
	SchemeSID        = identity.SchemeSID
	SchemeKrb        = identity.SchemeKrb
	SchemeDir        = identity.SchemeDir
	SchemeUserName   = identity.SchemeUserName
	SchemeGroupName  = identity.SchemeGroupName
	SchemeOIDC       = identity.SchemeOIDC
	SchemeOwner      = identity.SchemeOwner
	SchemeQualified  = identity.SchemeQualified
	SchemeOwnerGroup = identity.SchemeOwnerGroup
	SchemeWho        = identity.SchemeWho
	SchemeWhoGroup   = identity.SchemeWhoGroup
)

// Call is one call's caller: the Identity it proved and, beside it, never in
// it, the client, session and channel it came on. Every Service method that
// acts for a caller takes one; a call naming no open leaves Client unused.
// Each call's client is Client, never one the Identity names. Identity is
// what a resolver caches, keyed on its proof; Identity.Client, its address,
// is per machine and carried in the key separately wherever a client rule
// decided. The call's Client is per call, so it is never cached, and two
// clients proving the same user never pass for each other.
//
// An NFSv4.0 call has no session. For an operation that names an open or
// lock owner its Client is that owner's client, and only a client confirmed
// under NFSv4.0, which the adapter reads from the record's Adapter bytes: a
// stateid of a client confirmed by EXCHANGE_ID, a delegation's among them, is
// NotYours, and the service answers state created on a session NotYours,
// Sessioned. An operation that names only a stateid leaves Client zero and
// sets ByHolder: the service then judges the call as the client holding the
// state each reference it presents names, a revoked reference as the client
// and principal its revoked entry keeps, and checks the session mark and the
// opener's principal as for any call. The mark is never read from a zero
// Client: a call with no session, no client and no mark presenting held
// state is NotYours. A call with no session counts as the activity of the
// client it names or is judged by, keeping that client's lease, unless it is
// refused for its reference or its principal. The address
// SETCLIENTID_CONFIRM recorded is where callbacks go, never a check. NFSv4.0
// is offered no delegation, so I/O through an open is checked against the
// open's principal.
type Call struct {
	Identity Identity
	Caps     Caps       // the adapter's profile (SMBCaps, NFSv4Caps, ...): every rule that differs between clients reads one of its bits
	Client   ClientID   // the client the adapter proved the call came from; zero: none, as NFSv3 has, and an NFSv4.0 operation naming only a stateid
	Session  SessionRef // the SMB or NFSv4.1 session; zero: none, as NFSv4.0 and NFSv3 have
	ByHolder bool       // with no session and a zero Client, judge the call as the holder of the state it presents; set only by an NFSv4.0 row
	Channel  struct {
		Seq    uint16 // the SMB channel sequence the request carried
		Replay bool   // the request is marked a replay
	}
}

// Target is what a mutation acts on: the file for an attribute change, the
// directory for a name change. Open, when set, is the open the request came
// through, whose grant authorises it: always an open of the file the change
// acts on, never of the directory in H.
type Target struct {
	H    Handle
	Open *OpenRef
}

// Cursor is where a listing resumes: the 63-bit digest of the last entry
// returned, zero to start.
type Cursor uint64

// EntryFields says which fields of each listed entry a listing fills.
type EntryFields uint8

const (
	EntryHandle EntryFields = 1 << iota
	EntryFile
)

// DirEntry is one listed entry; Handle and File are filled as the listing's
// EntryFields asks. Number is the file's Number, or for a mount its pseudo
// directory's, filled for every entry the caller may list, also where a
// caller who may not traverse it is given no Handle or File, as POSIX
// readdir gives d_ino without search permission.
type DirEntry struct {
	Name   []byte
	Handle Handle
	Cursor Cursor
	Number uint64
	File   *File
}

// Page is one page of a listing.
type Page struct {
	Entries []DirEntry
	Next    Cursor
	EOF     bool
}

// AttrChange is an attribute change. Guard, when set, refuses it unless the
// file's ctime still equals it. Suspend and Resume are set only through an
// open. ModeMask, when set, makes Attrs' mode apply only to the bits it
// names, the stored mode keeping the rest, as a chmod of those bits: a zero
// mask changes none. ACL, when set, is an ACL set by its parts, applied with
// the attributes in one transaction: a set naming the access list is stored
// as sent, and only setuid, setgid and sticky are then taken from the mode.
type AttrChange struct {
	Attrs
	Guard           *time.Time
	DeleteOnClose   *bool
	Suspend, Resume TimeMask
	ModeMask        *uint32
	ACL             *ACLSet
}

// WCC is one object's attributes either side of a mutation, from one hold of
// its accept lock. Before is nil where the service cannot capture it
// atomically with the change.
type WCC struct {
	Before *File
	After  File
}

// CreateResult is what Create and Link answer.
type CreateResult struct {
	Handle Handle
	File   File
	Dir    WCC
}

// UnlinkResult is what Unlink and Rmdir answer.
type UnlinkResult struct{ Dir WCC }

// RenameResult is what Rename answers; Moved is set when the moved file's own
// attributes changed.
type RenameResult struct {
	From, To WCC
	Moved    *WCC
}

// ShareRef names a share as the client sent it: Path over NFS, Name over SMB.
// The zero value is the pseudo-root.
type ShareRef struct {
	Path string
	Name string
}

// ShareInfo is what a share tells a client about itself.
type ShareInfo struct {
	Name          string
	Path          string // the share's NFS path, absolute and normalised, which MOUNT's EXPORT lists and MNT takes
	Flavors       []AuthFlavor
	Comment       string
	Hidden        bool
	MaximalAccess Access   // the caller's at the share's root, as an open's is: without what only privilege grants unless the call states PrivilegeOnEveryCall
	SMB           SMBFlags // encrypt, continuously available
}

// FilesystemInfo is what a share reports about itself.
//
// ponytail: declared here because the store has no Capacity.Info yet; alias
// the store's once it declares one.
type FilesystemInfo struct {
	Share        ShareID
	Capabilities Capabilities
	Usage        Usage  // the share's, or its project's
	Quota        Quota  // the share-wide limit, or its project's
	MountedOn    uint64 // the numeric id of the pseudo-filesystem node at the share's path; zero for a pseudo directory
}

// Capabilities is what a share's files can carry, fixed while it is mounted.
type Capabilities struct {
	CaseSensitive, CasePreserving bool
	MaxNameBytes                  int
	ACLs, Xattrs, Streams, Links  bool
	TimeGranularity               time.Duration
	UTF8Only                      bool // no name that is not UTF-8: the windows name rule, or a case-insensitive share
}

// SnapshotInfo is one snapshot visible at a path.
//
// ponytail: it carries nothing while the store has no snapshot view and
// Snapshots answers an empty list; give it the snapshot's fields with that
// view.
type SnapshotInfo struct{}

// ClientInfo is what Propose and Connect register. Proposal is the proposal
// Connect confirms; nil for a client that confirms in one step.
type ClientInfo struct {
	Protocol Protocol // the record's kind, which keys its name; no rule reads it
	Name     []byte
	Boot     [8]byte
	Protect  bool   // state protection: only the client's owner may act on its state
	Adapter  []byte // the adapter's own bytes, kept with the record, never read by the service and handed back by Record: NFSv4 keeps there the minor version that confirmed the client
	Proposal *Proposal
	Recovery RecoveryKind // how a loss of the client's state reaches it, the adapter's pick: status for NFSv4.1, refusal for NFSv4.0, reconnect for SMB, notice for NLM; Connect refuses a zero one ErrInvalid
	Existing bool         // for Connect of a client whose Recovery is notice: find the name's current record and create none, ErrNotFound when there is none
	HeldID   ClientID     // the ID a two-step client's Connect with no Proposal rebinds; zero is ErrInvalid
}

// RecoveryKind is how a loss of a client's state reaches it.
type RecoveryKind = entity.RecoveryKind

// AuthFlavor is a flavour a share admits.
type AuthFlavor uint8

const (
	FlavorNone AuthFlavor = iota + 1
	FlavorSys
	FlavorKrb5
	FlavorKrb5i
	FlavorKrb5p
	FlavorNTLM
)

// Stability is how durable a write must be before it is answered.
type Stability uint8

const (
	Unstable Stability = iota
	DataSync
	FileSync
)

// XattrMode is what SetXattr requires of the name.
type XattrMode uint8

const (
	XattrEither  XattrMode = iota
	XattrCreate            // the name must not exist
	XattrReplace           // the name must exist
)

// SeekWhat is what Seek looks for.
type SeekWhat uint8

const (
	SeekData SeekWhat = iota
	SeekHole
)

// Refusal is why an adapter refused a numbered request before any other
// call, which Refuse passes on.
type Refusal uint8

const (
	RefusedInvalid  Refusal = iota + 1 // its arguments do not translate: the owner's sequence advances
	RefusedBadState                    // the reference it presents is refused as bad: nothing advances
)

// CreateKind is the type of object Create makes.
type CreateKind uint8

const (
	CreateRegular CreateKind = iota + 1
	CreateDir
	CreateSymlink
	CreateFifo
	CreateSocket
	CreateChar
	CreateBlock
)

// CreateArgs is what a create makes. Verifier is an exclusive create's;
// Target a symlink's; Dev a device's. Unchecked is NFSv3's UNCHECKED create
// of a regular file: a name already holding a regular file answers that
// file, its size set to Attrs' where Attrs names one, and a name holding any
// other type is still ErrExist; with any other kind, or with Verifier, it is
// ErrInvalid. Umask is a umask the protocol carries apart from the mode,
// applied to it only when the new file inherits no entry, an audit entry
// counting; a file inheriting only audit entries takes the mode as sent,
// with the access list it implies. ACL, when set, is the new file's ACL set,
// applied in the create's transaction: an access list it names takes the
// inherited one's place and gives the file its permission bits, umask or
// not, and naming the audit list asks the system-security right, ErrAccess
// without it.
type CreateArgs struct {
	Kind      CreateKind
	Attrs     Attrs
	Verifier  *[8]byte
	Target    []byte
	Dev       uint64
	Unchecked bool
	Umask     uint32
	ACL       *ACLSet
}

// WriteResult is what Write answers.
type WriteResult struct {
	N        int
	Verifier Verifier
	WCC      WCC
}

// CopyArgs is a copy's or a clone's source and destination: for Copy the
// extents in order, for Clone exactly one.
type CopyArgs struct {
	Src, Dst OpenRef
	Extents  []Extent
}

// CopyResult is what Copy answers; N may be short.
//
// decision: Verifier is the destination's write verifier as the engine
// sampled it before the copy's first chunk was staged, or at the copy's
// start when it stages none, as a Write's is sampled before its bytes are
// (RFC 17 §5.8). A loss while the copy runs then shows as a later Commit's
// verifier differing from it, and the client copies again; sampled once the
// copy ends, it would carry the loss and hide it. An adapter with no
// verifier to answer ignores it. Overturned by a protocol that asks for the
// verifier a copy ends under.
type CopyResult struct {
	N        int64
	Verifier Verifier
	WCC      WCC
}

// LockReq is one lock request: every range in one step, all or none.
// StateOwner acts for the owner of the lock state the reference names, as an
// NFSv4 LOCK with an existing lock owner names none, and leaves Owner unread;
// with a reference that is not a lock state's it is StateError BadState.
type LockReq struct {
	Ranges     []LockRange
	Wait       WaitKind
	Reclaim    bool
	Owner      LockOwner
	StateOwner bool
	Replay     *LockSequence
	Seqs       Seqs
}

// WatchSpec is what a watch observes.
type WatchSpec struct {
	Dir       Handle
	Recursive bool
	Filter    ChangeMask
}
