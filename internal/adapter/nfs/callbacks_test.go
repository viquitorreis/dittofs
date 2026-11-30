package nfs

import (
	"encoding/binary"
	"testing"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/pkg/adapter"
	"github.com/cubbit/dittofs/pkg/vfs"
)

// TestHandlersCarryACallbacksConstructorForTheClientAsked checks the handlers
// nfs.New builds carry a callbacks constructor, and that each call hands out
// one value holding the client and protocol asked for: Connect registers that
// value (RFC 20 section 3.3), and a nil, swapped or shared one would send a
// recall or a revocation to the wrong client or to none.
func TestHandlersCarryACallbacksConstructorForTheClientAsked(t *testing.T) {
	h := handlers(adapter.Deps{Budgets: adaptertest.Budgets()})
	if h.Callbacks == nil {
		t.Fatal("h.Callbacks = nil, want a constructor")
	}

	a := h.Callbacks(7, vfs.ProtocolNFSv4)

	ca, ok := a.(*callbacks)
	if !ok {
		t.Fatalf("h.Callbacks returned %T, want *callbacks", a)
	}

	if ca.client != 7 {
		t.Errorf("ca.client = %d, want 7", ca.client)
	}

	if ca.protocol != vfs.ProtocolNFSv4 {
		t.Errorf("ca.protocol = %d, want ProtocolNFSv4 (%d)", ca.protocol, vfs.ProtocolNFSv4)
	}

	b := h.Callbacks(9, vfs.ProtocolNLM)

	cb, ok := b.(*callbacks)
	if !ok {
		t.Fatalf("h.Callbacks returned %T, want *callbacks", b)
	}

	if cb.client != 9 {
		t.Errorf("cb.client = %d, want 9", cb.client)
	}

	if cb.protocol != vfs.ProtocolNLM {
		t.Errorf("cb.protocol = %d, want ProtocolNLM (%d)", cb.protocol, vfs.ProtocolNLM)
	}

	if a == b {
		t.Error("h.Callbacks returned the same value for client 7 and client 9")
	}
}

// A client whose lease expired has its sessions ended and their pool charge
// returned, and only its: another client's session stays, and so does a
// session of the client when the revocation is of another kind, since a
// session lives under the lease alone (RFC 21 section 3.3). A session left
// would answer a client the service has forgotten and hold the pool for it.
func TestRevokedLeaseExpiryEndsTheClientsSessions(t *testing.T) {
	spec := protocol.Spec{
		Fore: protocol.Channel{
			Slots:       1,
			MaxRequest:  4096,
			MaxResponse: 4096,
			MaxOps:      1,
		},
	}

	for _, tc := range []struct {
		name   string
		reason vfs.RevokeReason
		ended  bool
	}{
		{"lease expiry", vfs.RevokedLeaseExpired, true},
		{"an administrator's revoke", vfs.RevokedByAdmin, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := adapter.Deps{Budgets: adaptertest.Budgets()}
			h := handlers(d)

			mine, err := h.Sessions.Create(7, spec)
			if err != nil {
				t.Fatal(err)
			}

			other, err := h.Sessions.Create(9, spec)
			if err != nil {
				t.Fatal(err)
			}

			before := d.Budgets.Connection.Reserved()

			h.Callbacks(7, vfs.ProtocolNFSv4).Revoked(
				t.Context(),
				vfs.Revocation{Client: 7, Reason: tc.reason},
			)

			if _, held := h.Sessions.Get(mine.ID); held == tc.ended {
				t.Errorf("client 7's session is held: %v, want %v", held, !tc.ended)
			}

			if _, held := h.Sessions.Get(other.ID); !held {
				t.Error("client 9's session is gone, want it kept")
			}

			if got := d.Budgets.Connection.Reserved(); tc.ended && got >= before {
				t.Errorf(
					"the pool holds %d bytes, want fewer than %d: the charge returned",
					got,
					before,
				)
			}

			if got := d.Budgets.Connection.Reserved(); !tc.ended && got != before {
				t.Errorf("the pool holds %d bytes, want %d: nothing returned", got, before)
			}

			h.Sessions.EndClient(7)
			h.Sessions.EndClient(9)
		})
	}
}

// A SEQUENCE a client sends after its lease expired is answered BADSESSION,
// through the whole stack: the revocation the engine sent the node's callbacks
// value ended the client's sessions, so no expired session is served, no
// courtesy window (RFC 21 section 3.1). The test wires the stack the way
// nfs.New does, without the checks that constructor runs on the dependencies
// it is given: the handlers, the tables built on them, and the protocol over
// a server the socket serves.
func TestSequenceAnswersBadSessionAfterTheCallbacksEndedTheLease(t *testing.T) {
	d := leakChecked(t)
	h := handlers(d)
	ts := tables(d, h)

	srv, err := core.NewServer(d, nfsSettings(only4), core.Listener{
		Services: []string{"nfs"},
		Network:  "tcp",
		Protocol: protocol.New(ts, d.Budgets, h.Sessions, hostClock{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	start(t, srv)

	c := client(t, srv.Addrs()[adapter.Socket{Service: "nfs", Network: "tcp"}][0])

	rep, err := c.Do(within(t), exchangeIDCall(t, 100))
	if err != nil {
		t.Fatal(err)
	}

	cl := binary.BigEndian.Uint64(rep.Body[replyClientID:])
	seq := binary.BigEndian.Uint32(rep.Body[replySeqID:])

	rep, err = c.Do(within(t), createSessionCall(100, cl, seq))
	if err != nil {
		t.Fatal(err)
	}

	if got := binary.BigEndian.Uint32(rep.Body[replyOpStatus:]); got != 0 {
		t.Fatalf("CREATE_SESSION answered %d, want NFS4_OK", got)
	}

	sess := append([]byte(nil), rep.Body[replySession:replySession+16]...)

	// a SEQUENCE over the session: its ID, the sequence ID on slot 0, and the
	// reply's status is the member's own.
	sequence := func(seqid uint32) uint32 {
		t.Helper()

		args := append(words(0, 1, 1, opSequence), sess...)
		args = append(args, words(seqid, 0, 0, 0)...)

		rep, err := c.Do(within(t), nfsclient.Call{
			Prog: progNFS,
			Vers: 4,
			Proc: 1,
			Cred: nfsclient.AuthSys(100, 100),
			Args: args,
		})
		if err != nil {
			t.Fatal(err)
		}

		return binary.BigEndian.Uint32(rep.Body[replyOpStatus:])
	}

	if got := sequence(1); got != 0 {
		t.Fatalf("the SEQUENCE before the lease ended answered %d, want NFS4_OK", got)
	}

	h.Callbacks(vfs.ClientID(cl), vfs.ProtocolNFSv4).Revoked(
		t.Context(),
		vfs.Revocation{Client: vfs.ClientID(cl), Reason: vfs.RevokedLeaseExpired},
	)

	// the next SEQUENCE over the ended session: the reply's refusal is the
	// member's own.
	if got := sequence(2); got != 10052 {
		t.Errorf("the SEQUENCE after the lease ended answered %d, want 10052, BADSESSION", got)
	}
}
