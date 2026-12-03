package vfs

import (
	"context"
	"errors"
	"slices"

	"github.com/cubbit/dittofs/pkg/identity"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	"github.com/cubbit/dittofs/pkg/openstate"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// The Clients area: client records and leases over open state's Clients,
// Recovery, Locks and Grants views, and the Callbacks Connect registers. A call
// here names no share, so its caller is mapped under no share's policy and
// never squashed: the principal a client record's Owner names.
//
// decision: this node's sessions are recorded under the zero node ID, and a
// session ref names node zero, as a single node has no other to tell apart;
// each entry carries the node epoch open state raised at its start. No
// Connect calls Rebind, since
// on one node the back channel never moves to another and nothing calls
// ChannelDown. Give the filesystem the node's ID, and rebind at a Connect
// that moves the path here, with the cluster.

// who is the openstate caller c acts as for client cl: the principal its
// Identity maps to, never squashed, on c's session if it has one, judged by
// the holder of the state it presents where c is marked so.
func (fs *Filesystem) who(ctx context.Context, c vfs.Call, cl vfs.ClientID) (openstate.Caller, error) {
	r, err := fs.identity.Resolve(ctx, c.Identity, entity.SharePolicy{}, identity.ReadOnlyNotNarrowed)
	if err != nil {
		return openstate.Caller{}, err
	}
	return openstate.Caller{Client: cl, Principal: r.Mapped, Sessioned: c.Session != (vfs.SessionRef{}), ByHolder: c.ByHolder, Caps: c.Caps}, nil
}

// record is the client record info proposes or connects for call c, owned
// by p. A record of a client that is a whole machine holds no Owner: many users' sessions share one machine's record, and a host's lock
// service proves no one.
//
// decision: so a stranger who presents a machine's ClientGuid joins its
// record, and shares its grant budget and the caching fence after a missed
// break: by holding grants, or missing a break of its own, it can deny the
// machine caching. It cannot read the machine's breaks, which go by open,
// nor answer them. Keying the record by principal would refuse every user
// but the first on a shared host. Overturned if a ClientGuid shared this way
// is seen in the wild.
func record(c vfs.Call, info vfs.ClientInfo, p entity.Principal) openstate.Client {
	if clientIsMachine(c) {
		p = entity.Principal{}
	}
	return openstate.Client{ClientRecord: entity.ClientRecord{
		Protocol: info.Protocol, Name: info.Name, Boot: info.Boot,
		Owner: p, Protect: info.Protect, Adapter: info.Adapter, Recovery: info.Recovery,
	}, Existing: info.Existing, HeldID: info.HeldID, From: c.Identity.Client}
}

func (fs *Filesystem) Propose(ctx context.Context, c vfs.Call, info vfs.ClientInfo) (vfs.Proposal, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return vfs.Proposal{}, err
	}
	defer done()
	who, err := fs.who(ctx, c, 0)
	if err != nil {
		return vfs.Proposal{}, err
	}
	cl := record(c, info, who.Principal)
	cl.Proved = c.Identity.Proof >= vfs.ProofTicket && c.Identity.Protection >= vfs.ProtectionIntegrity
	p, err := fs.clients.Propose(ctx, cl, c.Identity.Client)
	return p, openErr(err)
}

// Connect makes the client current in open state and registers cb as its
// Callbacks, replacing any this node held for it: who may connect a client
// is open state's to refuse, by the principal its record names. A client
// that recovers by reconnecting is connected at its first authenticated
// session on the node, which lists the node among its sessions, under the
// node's current epoch, until the Disconnect of its last session there. A
// call below a shared-secret proof never connects such a client, and is
// ErrInvalid: one that reconnects its opens must have proved who it is. So is a zero info.Recovery: the
// kind sticks for the record's life, and a client of none is never told of a
// lost shard, so it holds the shard's grace open for the whole period.
// It answers the entry's Gen, zero for any other client.
//
// The adapter decides which session is a client's first and last on the
// node under a per-client step held only around that decision; the Gen
// orders the calls, so a session set up while the last one ends either lists
// the node again before the last Disconnect, which then removes nothing, or
// after it, listing the node anew. A re-list with no session behind it that
// lands after the last Disconnect lists the node too, at a Gen above the
// removed one, and the adapter, finding no session on its return, unlists
// the node with that Gen.
func (fs *Filesystem) Connect(ctx context.Context, c vfs.Call, info vfs.ClientInfo, cb vfs.Callbacks) (vfs.ClientID, uint64, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer done()
	if cb == nil || info.Recovery == 0 || info.Recovery == entity.RecoverReconnect && c.Identity.Proof < vfs.ProofSecret {
		return 0, 0, vfs.ErrInvalid
	}
	who, err := fs.who(ctx, c, 0)
	if err != nil {
		return 0, 0, err
	}
	cl := record(c, info, who.Principal)
	cl.Proved = c.Identity.Proof >= vfs.ProofTicket && c.Identity.Protection >= vfs.ProtectionIntegrity
	id, gen, err := fs.clients.Connect(ctx, cl, info.Proposal)
	if err != nil {
		return 0, 0, openErr(err)
	}
	var host string
	if info.Recovery == entity.RecoverNotice {
		host = string(info.Name) // registered by name for its restart notice
	}
	fs.reg.register(id, host, cb)
	return id, gen, nil
}

// AddSession records a session of the client here.
func (fs *Filesystem) AddSession(ctx context.Context, c vfs.Call, cl vfs.ClientID, prev []byte, next []byte) (vfs.ClientRecord, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return vfs.ClientRecord{}, err
	}
	defer done()
	rec, err := fs.clients.AddSession(ctx, cl, entity.NodeID{}, prev, next)
	return rec, openErr(err)
}

// ClientByName reads the confirmed record under (p, name) through open
// state's table, never the store, and compares the call's mapped principal
// with its Owner there, as Propose does, except that it does not zero the
// principal for a machine call: no NFSv4 call is one. It proposes nothing and
// writes nothing.
func (fs *Filesystem) ClientByName(ctx context.Context, c vfs.Call, p vfs.Protocol, name []byte) (vfs.ClientRecord, bool, bool, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return vfs.ClientRecord{}, false, false, err
	}
	defer done()
	who, err := fs.who(ctx, c, 0)
	if err != nil {
		return vfs.ClientRecord{}, false, false, err
	}
	rec, found, same, err := fs.clients.ByName(ctx, p, name, who.Principal)
	return rec, found, same, openErr(err)
}

// Record reads the record of cl, changing nothing. A call with no session
// naming a client counts as that client's activity (RFC 17 §3.1), so a
// client whose request is refused after the read still keeps its lease.
func (fs *Filesystem) Record(ctx context.Context, c vfs.Call, cl vfs.ClientID) (vfs.ClientRecord, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return vfs.ClientRecord{}, err
	}
	defer done()
	if c.Session == (vfs.SessionRef{}) && c.Client != 0 {
		if err := fs.clients.Active(ctx, c.Client); err != nil {
			return vfs.ClientRecord{}, openErr(err)
		}
	}
	rec, err := fs.clients.Record(ctx, cl)
	return rec, openErr(err)
}

func (fs *Filesystem) Renew(ctx context.Context, c vfs.Call, cl vfs.ClientID) (vfs.ClientStatus, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return vfs.ClientStatus{}, err
	}
	defer done()
	st, err := fs.clients.Renew(ctx, cl)
	return st, openErr(err)
}

// Disconnect ends session sess of the client in open state as end says, and
// answers the newer Gen of an entry a later listing kept. A last session's
// end that leaves an SMB record holding nothing releases it there, and its
// Callbacks are then dropped here.
func (fs *Filesystem) Disconnect(ctx context.Context, c vfs.Call, cl vfs.ClientID, sess vfs.SessionRef, end vfs.SessionEnd) (uint64, error) {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return 0, err
	}
	defer done()
	gen, err := fs.clients.Disconnect(ctx, cl, sess, end)
	if errors.Is(err, openstate.ErrStaleClient) && end.Last {
		// A repeat after the release, which the adapter counts as success: the
		// Callbacks a failed first call left go too.
		fs.reg.unregister(cl)
		return 0, openErr(err)
	}
	if err != nil || !end.Last || gen != 0 {
		return gen, openErr(err)
	}
	if _, err := fs.clients.Record(ctx, cl); errors.Is(err, openstate.ErrStaleClient) {
		fs.reg.unregister(cl)
	}
	return 0, nil
}

// Destroy deletes the client in open state, then its Callbacks here.
func (fs *Filesystem) Destroy(ctx context.Context, c vfs.Call, cl vfs.ClientID) error {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	who, err := fs.who(ctx, c, cl)
	if err != nil {
		return err
	}
	if err := fs.clients.Destroy(ctx, who); err != nil {
		return openErr(err)
	}
	fs.reg.unregister(cl)
	return nil
}

func (fs *Filesystem) ReclaimComplete(ctx context.Context, c vfs.Call, cl vfs.ClientID, shown []vfs.GraceRef) error {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	who, err := fs.who(ctx, c, cl)
	if err != nil {
		return err
	}
	return openErr(fs.recovery.ReclaimComplete(ctx, who, shown))
}

func (fs *Filesystem) FreeState(ctx context.Context, c vfs.Call, cl vfs.ClientID, ref vfs.StateRef) error {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	who, err := fs.who(ctx, c, cl)
	if err != nil {
		return err
	}
	return openErr(fs.recovery.FreeState(ctx, who, ref))
}

func (fs *Filesystem) TestState(ctx context.Context, c vfs.Call, cl vfs.ClientID, refs []vfs.StateRef) []error {
	errs := make([]error, len(refs))
	ctx, done, err := fs.enter(ctx)
	if err == nil {
		defer done()
		var who openstate.Caller
		if who, err = fs.who(ctx, c, cl); err == nil {
			for i, err := range fs.recovery.TestState(ctx, who, refs) {
				errs[i] = openErr(err)
			}
			return errs
		}
	}
	for i := range errs {
		errs[i] = err
	}
	return errs
}

func (fs *Filesystem) ReleaseLockOwner(ctx context.Context, c vfs.Call, cl vfs.ClientID, o vfs.LockOwner) error {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	who, err := fs.who(ctx, c, cl)
	if err != nil {
		return err
	}
	return openErr(fs.lockState.ReleaseLockOwner(ctx, who, o))
}

// HostRestarted ends the host's record when it is held under a state other
// than the notice's, 0 included, as a reboot ends it, telling the client
// through its Revoked. It never adopts the state and writes nothing for a
// host with no record: the host's next lock creates one.
func (fs *Filesystem) HostRestarted(ctx context.Context, c vfs.Call, host []byte, state uint32) error {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	return openErr(fs.clients.Restarted(ctx, entity.ProtocolNLM, host, entity.NSMBoot(state)))
}

// AckRecall answers a recall of g for the caller's client. A lease or an
// oplock is answered only by one of its openers' principals, never on the
// client alone: anyone else, a stranger presenting the machine's ClientGuid
// included, is StateError NotYours, and the recall stays in flight.
func (fs *Filesystem) AckRecall(ctx context.Context, c vfs.Call, g vfs.GrantID, to vfs.GrantKind) error {
	ctx, done, err := fs.enter(ctx)
	if err != nil {
		return err
	}
	defer done()
	who, err := fs.who(ctx, c, c.Client)
	if err != nil {
		return err
	}
	opens, err := fs.grants.Openers(ctx, g)
	if err != nil {
		return openErr(err)
	}
	if len(opens) > 0 && !slices.ContainsFunc(opens, func(o openstate.Open) bool { return o.Principal == who.Principal }) {
		return &vfs.StateError{Kind: vfs.StateNotYours}
	}
	return openErr(fs.grants.AckRecall(ctx, who, g, to))
}
