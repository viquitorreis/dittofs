package v4

import (
	"context"

	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// reclaimCompleteArgs is RECLAIM_COMPLETE4args (RFC 8881 section 18.51.2).
type reclaimCompleteArgs struct {
	OneFS bool // rca_one_fs: the completion is one file system's, not all of them
}

// reclaimCompleteRes is RECLAIM_COMPLETE4res past its status: nothing, as
// ILLEGAL's is (RFC 8881 section 18.51.2).
type reclaimCompleteRes struct{}

// ReclaimComplete answers RECLAIM_COMPLETE (RFC 8881 section 18.51; RFC 21
// section 3.1): the client tells the node it has reclaimed every open and lock
// it means to, so the grace instances its session's replies showed are the
// service's to end, in the one mutating call this member makes. The call names
// the session the SEQUENCE before it set on the request, so only that
// session's shown instances reach the service, never another session's.
//
// decision: rca_one_fs set names a completion of the one file system the
// current filehandle designates, its locks reclaimed after a migration onto
// this node (RFC 8881 sections 18.51.3 and 18.51.4: a current filehandle is
// required then, and for a file system not in the process of migration the
// operation returns NFS4_OK and is otherwise ignored; a server with no
// support for becoming a migration's destination server SHOULD ignore the
// operation, since no per-file-system completion can be legitimate). This
// node is no
// migration destination, so the call is answered NFS4_OK with nothing run
// and no accepted mark taken, a later global completion still running:
// reading rca_one_fs as a global completion would end the client's grace
// for every file system early, the server misuse the section names.
// Without a current filehandle the branch cannot be judged and the call is
// refused NFS4ERR_NOFILEHANDLE, as the section has it. Overturned when
// this node gains the destination side of a file system migration: from
// then on a completion with rca_one_fs set clears the one file system's
// instances alone.
func (h *Handlers) ReclaimComplete(
	ctx context.Context,
	r *core.Request,
	a reclaimCompleteArgs,
) (reclaimCompleteRes, error) {
	st := r.State.(*protocol.State)

	if a.OneFS {
		if st.Cur.FH != nil {
			return reclaimCompleteRes{}, nil
		}

		return reclaimCompleteRes{}, errNoFileHandle
	}

	sess := h.Sessions.ByRef(r.Call.Client, r.Call.Session)
	if sess == nil {
		return reclaimCompleteRes{}, errBadSession
	}

	already, err := h.Sessions.Complete(sess, func(shown []vfs.GraceRef) error {
		return h.VFS.ReclaimComplete(ctx, r.Call, sess.Client, shown)
	})
	if err != nil {
		return reclaimCompleteRes{}, err
	}

	if already {
		return reclaimCompleteRes{}, errCompleteAlready
	}

	return reclaimCompleteRes{}, nil
}
