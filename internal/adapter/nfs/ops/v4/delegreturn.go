package v4

import (
	"context"

	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// delegreturnArgs is DELEGRETURN4args (RFC 8881 section 18.6.1): the
// delegation's stateid.
type delegreturnArgs struct {
	Stateid stateid4
}

// delegreturn answers DELEGRETURN with one AckRecall of the delegation its
// stateid names to GrantNone, which returns it whether or not a recall is in
// flight. The stateid is read as namedRef reads it, its seqid kept: one that
// names no delegation, a special stateid among them, or whose seqid is
// neither 0, the current one, nor 1, the one a delegation keeps, is
// NFS4ERR_BAD_STATEID with no call (RFC 21 section 5.2, RFC 8881 section
// 8.2.2). Whether the delegation is held, and by the caller's client, is
// the service's to answer.
func (h *Handlers) delegreturn(
	ctx context.Context,
	r *core.Request,
	a delegreturnArgs,
) (void, error) {
	ref, err := namedRef(r, a.Stateid, true)
	if err != nil {
		return void{}, err
	}

	s := ref.State
	if ref.Kind != vfs.RefDelegated || s.Seq > delegSeqid {
		return void{}, errBadStateid
	}

	g := vfs.GrantID{Shard: s.Shard, Instance: s.Instance, Token: s.Token}

	// decision: the grant's file is not compared with the current filehandle,
	// so a stateid sent under another file still returns its delegation:
	// AckRecall takes a GrantID and no file (RFC 17 section 3.1, RFC 14
	// section 2.4). Compare them once AckRecall takes the file.
	return void{}, h.VFS.AckRecall(ctx, r.Call, g, vfs.GrantNone)
}
