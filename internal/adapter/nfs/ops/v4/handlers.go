// Package v4 is NFSv4's operations: the one table every minor version shares,
// its COMPOUND row and the members' table each operation is a row of (RFC 20
// section 4.8, RFC 21 section 11).
package v4

//go:generate go run ../../wire/gen -o codec_gen.go -types codec_types_gen_test.go access.go acl.go attrs.go backchannel_ctl.go bind_conn_to_session.go clone.go close.go commit.go compound.go copy.go create.go create_session.go deallocate.go delegreturn.go destroy_clientid.go destroy_session.go exchange_id.go freestateid.go getattr.go getfh.go getxattr.go illegal.go link.go listxattrs.go lock.go lockt.go locku.go lookup.go null.go open.go open_deleg.go openconfirm.go opendowngrade.go putfh.go read.go read_plus.go readdir.go readlink.go reclaim_complete.go releaselockowner.go remove.go removexattr.go rename.go renew.go secinfo.go seek.go sequence.go setattr.go setclientid.go setclientid_confirm.go setxattr.go stateid.go table.go teststateid.go verify.go write.go

import (
	"context"
	"log/slog"

	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// Handlers is what NFSv4's handlers share: the service every operation calls,
// and the constructor of the callbacks value Connect registers per client.
type Handlers struct {
	VFS vfs.Service
	// Callbacks is set by nfs.New; the value Connect registers, for a client
	// connected with protocol p at NFSv4 minor version minor.
	//
	// decision: the minor version rides beside the protocol, since the
	// service knows NFSv4.0 and NFSv4.1 as one protocol and only a 4.1
	// client has CB_RECALL_ANY to be sent. Overturned if the service ever
	// tells the two apart itself.
	Callbacks func(cl vfs.ClientID, p vfs.Protocol, minor uint32) vfs.Callbacks
	// Sessions holds the proposals EXCHANGE_ID answered until their confirm.
	Sessions *protocol.Sessions
	// Owners is the node's NFSv4.0 owners' last replies, set by nfs.New; nil
	// answers no retransmission from a kept reply.
	Owners *protocol.Owners
	// Server is what EXCHANGE_ID names the node by.
	Server Server
	// Retry repeats a call the node's retrier holds until it returns nil
	// (pkg/adapter Deps.Retry); nil drops the call.
	Retry func(call func(ctx context.Context) error)
	// Stopped reports that the adapter has stopped, so a repeat of the
	// Disconnect that ends a session stops at a newer Gen of the node's
	// entry; nil is never stopped.
	Stopped func() bool
	// Log is where a call the retrier repeated, and failed for good, is
	// written; nil discards.
	Log *slog.Logger

	ends endings
}

// Server is the installation's ID and this node's ID, which EXCHANGE_ID
// answers as the server owner and scope (RFC 21 section 3.3).
type Server struct {
	Installation [16]byte
	Node         [16]byte
}

// unsupported answers every operation a minor version defines that this
// server does not serve, OPENATTR, DELEGPURGE, SET_SSV, the layout and device
// operations, ALLOCATE, COPY_NOTIFY, IO_ADVISE and WRITE_SAME, with its error,
// mapped NFS4ERR_NOTSUPP (RFC 21 sections 3.3, 8.2 and 9.3, Appendices B to
// D). Its arguments, never read, are ILLEGAL's:
// every byte left in the COMPOUND.
func (h *Handlers) unsupported(context.Context, *core.Request, illegalArgs) (void, error) {
	return void{}, errNotSupp
}
