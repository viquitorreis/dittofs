package nfs

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest/nfsclient"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/internal/adapter/nfs/ops/cb"
	"github.com/cubbit/dittofs/internal/adapter/nfs/protocol"
	"github.com/cubbit/dittofs/internal/adapter/nfs/wire"
	"github.com/cubbit/dittofs/pkg/metrics"
	"github.com/cubbit/dittofs/pkg/vfs"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest"
	"github.com/cubbit/dittofs/pkg/vfs/vfstest/memory"
)

// Where a callback's second operation lies in the call golden, past
// CB_SEQUENCE, and where CB_RECALL's status lies in the reply golden; the
// read and write delegation bits of CB_RECALL_ANY's mask (RFC 8881 section
// 20.6: RCA4_TYPE_MASK_RDATA_DLG is bit 0, RCA4_TYPE_MASK_WDATA_DLG bit 1).
const (
	cbcSecondOp     = 128 // the second operation's code
	cbcAnyKeep      = 132 // CB_RECALL_ANY's craa_objects_to_keep
	cbcAnyMask      = 136 // its craa_type_mask: the word count, then the word
	cbrRecallOp     = 76  // the reply's CB_RECALL operation code
	cbrRecallStatus = 80  // its status
	recallReadWrite = 0x3
	cbBadStateid    = 10025 // NFS4ERR_BAD_STATEID
	cbBadHandle     = 10001 // NFS4ERR_BADHANDLE
	anyKeep         = 2048
)

// callbackNode is a node over memory.New, wrapped in faults, its sessions on
// the service's clock, that keeps every callbacks value a Connect registered,
// in order: the values the tests call are the ones the service holds.
type callbackNode struct {
	*stateNode

	faults  *vfstest.FaultService
	metrics *metrics.Registry

	mu   sync.Mutex
	vals []vfs.Callbacks

	created uint32 // the sequence ID of the last CREATE_SESSION session made
}

// newCallbackNode serves NFSv4 over a fresh memory service.
func newCallbackNode(t *testing.T) *callbackNode {
	t.Helper()

	d := leakChecked(t)
	mem := d.VFS.(*memory.Service)
	faults := vfstest.Faults(mem)
	d.VFS = faults
	h := handlers(d)
	h.Sessions = protocol.NewSessions(d.Budgets, mem.Clock, rand.Reader)
	t.Cleanup(h.Owners.Close)

	n := &callbackNode{faults: faults, metrics: d.Metrics}
	made := newCallbacks(h.Sessions, h.Owners)
	h.Callbacks = func(cl vfs.ClientID, p vfs.Protocol, minor uint32) vfs.Callbacks {
		v := made(cl, p, minor)

		n.mu.Lock()
		n.vals = append(n.vals, v)
		n.mu.Unlock()

		return v
	}

	srv, err := core.NewServer(d, nfsSettings(only4), core.Listener{
		Services: []string{"nfs"},
		Network:  "tcp",
		Protocol: protocol.New(tables(d, h), d.Budgets, h.Sessions, hostClock{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	start(t, srv)

	n.stateNode = &stateNode{
		t:    t,
		mem:  mem,
		reg:  h.Sessions,
		addr: serving(t, srv),
	}
	t.Cleanup(func() {
		for _, cl := range n.held {
			dropHeld(n.reg, cl)
			n.reg.EndClient(cl)
		}
	})

	return n
}

// last is the callbacks value the latest Connect registered.
func (n *callbackNode) last(t *testing.T) vfs.Callbacks {
	t.Helper()

	n.mu.Lock()
	defer n.mu.Unlock()

	if len(n.vals) == 0 {
		t.Fatal("no Connect registered a callbacks value")
	}

	return n.vals[len(n.vals)-1]
}

// peer is a client on its own connection with a session of slots back slots
// under AUTH_NONE, bound to that connection, and the callbacks value its
// last Connect registered.
func (n *callbackNode) peer(t *testing.T, slots uint32) (*nfsclient.Client, *peer, vfs.Callbacks) {
	t.Helper()

	c := client(t, n.addr)
	p := &peer{
		sess: backSession(t, c, n.reg, plainUID, slots, flavourNone, nil),
		seq:  1,
	}

	return c, p, n.last(t)
}

// grant is a read delegation of a fresh file called name, offered to the
// client of sess on an open the service holds for it, and the file's handle.
func (n *callbackNode) grant(
	t *testing.T,
	sess *protocol.Session,
	name string,
) (vfs.CachingGrant, vfs.Handle) {
	t.Helper()

	h := n.file(name, nil)

	c := n.mem.Admin()
	c.Caps, c.Client, c.Session = vfs.NFSv4Caps, sess.Client, sess.Ref

	r, err := n.mem.Open(t.Context(), c, vfs.OpenRequest{
		H:           h,
		Disposition: vfs.OpenExisting,
		Access:      vfs.ReadData,
		Want:        vfs.GrantRead,
		Owner: vfs.LockOwner{
			Client: sess.Client,
			Name:   []byte(name),
		},
	})
	if err != nil || r.Grant == nil {
		t.Fatalf(
			"the open of %s answered the grant %+v (%v), want a read delegation",
			name,
			r.Grant,
			err,
		)
	}

	return *r.Grant, h
}

// mustRecall calls v's RecallGrant of g on h and fails t unless the recall
// is reported sent.
func mustRecall(t *testing.T, v vfs.Callbacks, g vfs.CachingGrant, h vfs.Handle) {
	t.Helper()

	sent, err := v.RecallGrant(within(t), vfs.SessionRef{}, nil, g, h, vfs.GrantNone)
	if !sent || err != nil {
		t.Fatalf("RecallGrant answered %t, %v, want sent", sent, err)
	}
}

// shift is how far a callback's fields lie past the call golden's, whose
// credential body is 32 bytes.
func shift(rec []byte) int {
	return int(binary.BigEndian.Uint32(rec[cbcCredLen:])) - (cbcVerf - cbcCredBody)
}

// stateidOf is the stateid a recall of g names: its StateRef through the
// stateid codec, at seqid 1.
func stateidOf(t *testing.T, g vfs.CachingGrant) cb.Stateid {
	t.Helper()

	seq, other, err := vfs.EncodeStateID(vfs.StateRef{
		Type:     vfs.StateGrant,
		Shard:    g.ID.Shard,
		Instance: g.ID.Instance,
		Token:    g.ID.Token,
		Seq:      1,
	})
	if err != nil {
		t.Fatal(err)
	}

	return cb.Stateid{
		Seqid: seq,
		Other: other,
	}
}

// recalled is the stateid a CB_RECALL names, failing t unless rec is one
// CB_RECALL of the handle h with truncate false.
func recalled(t *testing.T, rec []byte, h vfs.Handle) cb.Stateid {
	t.Helper()

	s := shift(rec)
	fh := wire.XDRUnit + len(h) + (wire.XDRUnit-len(h)%wire.XDRUnit)%wire.XDRUnit

	if len(rec) != cbcFH-wire.XDRUnit+s+fh {
		t.Fatalf(
			"the callback holds %d bytes, want one CB_RECALL of a %d-byte handle",
			len(rec),
			len(h),
		)
	}

	if op := binary.BigEndian.Uint32(rec[cbcSecondOp+s:]); op != cb.OpRecall {
		t.Fatalf("the callback's second operation is %d, want CB_RECALL", op)
	}

	if tr := binary.BigEndian.Uint32(rec[cbcTruncate+s:]); tr != 0 {
		t.Errorf("CB_RECALL's truncate is %d, want false", tr)
	}

	n := binary.BigEndian.Uint32(rec[cbcFH-wire.XDRUnit+s:])
	if got := vfs.Handle(rec[cbcFH+s : cbcFH+s+int(n)]); string(got) != string(h) {
		t.Errorf("CB_RECALL names the handle %x, want %x", got, h)
	}

	var id cb.Stateid

	id.Seqid = binary.BigEndian.Uint32(rec[cbcStateid-wire.XDRUnit+s:])
	copy(id.Other[:], rec[cbcStateid+s:cbcTruncate+s])

	return id
}

// recallReply is the answer to the CB_RECALL rec: CB_SEQUENCE NFS4_OK, then
// CB_RECALL answered status.
func recallReply(t *testing.T, rec []byte, status uint32) []byte {
	t.Helper()

	r := okReply(t, rec, 0)
	if len(r) != cbrRecallStatus+wire.XDRUnit {
		t.Fatalf("the reply golden holds %d bytes, want CB_SEQUENCE then CB_RECALL", len(r))
	}

	if op := binary.BigEndian.Uint32(r[cbrRecallOp:]); op != cb.OpRecall {
		t.Fatalf("the reply golden's second result is operation %d, want CB_RECALL", op)
	}

	binary.BigEndian.PutUint32(r[cbrStatus:], status)
	binary.BigEndian.PutUint32(r[cbrRecallStatus:], status)

	return r
}

// unbound waits for the close of the session's only connection to unbind
// it from the back channel, read on the channel itself: a Send then finds no
// connection.
func unbound(t *testing.T, sess *protocol.Session) {
	t.Helper()

	ctx := within(t)
	for sess.Back.Conns() != 0 {
		if ctx.Err() != nil {
			t.Fatal("the closed connection was never unbound from the back channel")
		}

		runtime.Gosched()
	}
}

// callOn reads the next callback on the connection called name, failing t
// with that name when none comes.
func callOn(t *testing.T, c *nfsclient.Client, name string) []byte {
	t.Helper()

	rec, err := c.Read(within(t))
	if err != nil {
		t.Fatalf("no callback came on connection %s: %v", name, err)
	}

	return rec
}

// A recall with no session and no openers goes out as one CB_COMPOUND on the
// client's back channel: CB_SEQUENCE on slot 0 at sequence ID 1, then
// CB_RECALL of the delegation's stateid at seqid 1 and of its file's handle,
// truncate false, reported sent (RFC 21 section 3.4; RFC 8881 section 20.2).
func TestRecallGrantSendsCBRecallOfTheGrantAndHandle(t *testing.T) {
	n := newCallbackNode(t)
	c, p, v := n.peer(t, 1)
	g, h := n.grant(t, p.sess, "f")

	sent, err := v.RecallGrant(within(t), vfs.SessionRef{}, nil, g, h, vfs.GrantNone)
	if !sent || err != nil {
		t.Fatalf("RecallGrant answered %t, %v, want sent", sent, err)
	}

	rec := readCall(t, c)
	wantSlotSeq(t, "the recall", rec, 0, 1)

	if got, want := recalled(t, rec, h), stateidOf(t, g); got != want {
		t.Errorf("CB_RECALL names the stateid %+v, want %+v", got, want)
	}
}

// Of a client's two sessions, each on its own connection, the recall goes on
// the one bound last, and once a third connection is bound to the first
// session's back channel, on that one: the client's latest bind wins,
// whichever session the registration came from (RFC 21 section 3.4).
func TestRecallGoesToTheLatestBoundConnection(t *testing.T) {
	n := newCallbackNode(t)

	a := client(t, n.addr)
	first := n.session(t, a, nil)
	g, h := n.grant(t, first, "f")
	v := n.last(t)

	b := client(t, n.addr)
	n.session(t, b, first)

	mustRecall(t, v, g, h)

	rec := callOn(t, b, "B, of the session bound last")
	recalled(t, rec, h)
	nothingRead(t, a)
	answer(t, b, recallReply(t, rec, 0))

	c := client(t, n.addr)
	bindOK(t, c, first, bindBack)
	mustRecall(t, v, g, h)

	rec = callOn(t, c, "C, bound last to the first session")
	recalled(t, rec, h)
	nothingRead(t, a)
	nothingRead(t, b)
	answer(t, c, recallReply(t, rec, 0))
}

// Of a client's two sessions, the one bound last losing its only connection,
// the recall goes on the older session's connection, still live, and is
// reported sent (RFC 21 section 3.4).
func TestRecallSkipsASessionWithNoConnectionLeft(t *testing.T) {
	n := newCallbackNode(t)

	a := client(t, n.addr)
	older := n.session(t, a, nil)
	g, h := n.grant(t, older, "f")
	v := n.last(t)

	b := client(t, n.addr)
	newer := n.session(t, b, older)

	_ = b.Close()

	unbound(t, newer)

	mustRecall(t, v, g, h)

	rec := callOn(t, a, "A, of the older session")
	if got, want := recalled(t, rec, h), stateidOf(t, g); got != want {
		t.Errorf("CB_RECALL names the stateid %+v, want %+v", got, want)
	}

	answer(t, a, recallReply(t, rec, 0))
}

// session is a session of one back slot made by CREATE_SESSION with the
// back channel on c: of a fresh client after EXCHANGE_ID when of is nil, of
// of's client otherwise.
func (n *callbackNode) session(
	t *testing.T,
	c *nfsclient.Client,
	of *protocol.Session,
) *protocol.Session {
	t.Helper()

	rep, err := c.Do(within(t), exchangeIDCall(t, plainUID))
	if err != nil {
		t.Fatal(err)
	}

	cl := binary.BigEndian.Uint64(rep.Body[replyClientID:])
	seq := binary.BigEndian.Uint32(rep.Body[replySeqID:])

	if of != nil {
		seq = n.created + 1
	}

	rep, err = c.Do(within(t), backSessionCall(plainUID, cl, seq, 1, flavourNone, nil))
	if err != nil || len(rep.Body) != createReplyLen {
		t.Fatalf("CREATE_SESSION answered %x (%v)", rep.Body, err)
	}

	n.created = seq

	sess, ok := n.reg.Get(protocol.SessionID(rep.Body[replySession : replySession+16]))
	if !ok {
		t.Fatal("the node holds no session of the CREATE_SESSION")
	}

	if of == nil {
		n.held = append(n.held, sess.Client)
	}

	return sess
}

// One back slot held by an unanswered recall: a second recall whose context
// ends first reports not sent and no error, and queues nothing (RFC 21
// section 3.4).
func TestRecallGrantWithTheSlotBusyQueuesNothing(t *testing.T) {
	n := newCallbackNode(t)
	c, p, v := n.peer(t, 1)
	g, h := n.grant(t, p.sess, "f")

	mustRecall(t, v, g, h)

	readCall(t, c)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	sent, err := v.RecallGrant(ctx, vfs.SessionRef{}, nil, g, h, vfs.GrantNone)
	if sent || err != nil {
		t.Errorf(
			"RecallGrant with the slot busy answered %t, %v, want not sent and no error",
			sent,
			err,
		)
	}

	nothingRead(t, c)
}

// With the back channel's only connection closed, a recall fails with the
// missing back channel, makes no service call and is kept nowhere: a fresh
// bind reads nothing (RFC 21 section 3.4).
func TestRecallGrantWithNoBackChannelFailsAndSendsNothing(t *testing.T) {
	n := newCallbackNode(t)
	c, p, v := n.peer(t, 1)
	g, h := n.grant(t, p.sess, "f")

	_ = c.Close()

	unbound(t, p.sess)
	n.mem.Reset()

	sent, err := v.RecallGrant(within(t), vfs.SessionRef{}, nil, g, h, vfs.GrantNone)
	if sent || !errors.Is(err, protocol.ErrNoBackChannel) {
		t.Errorf(
			"RecallGrant with no back channel answered %t, %v, want ErrNoBackChannel",
			sent,
			err,
		)
	}

	if calls := n.mem.Calls(); len(calls) != 0 {
		t.Errorf("RecallGrant made the service calls %v, want none", calls)
	}

	fresh := client(t, n.addr)
	if calls := bindOK(t, fresh, p.sess, bindBack|bindFore); len(calls) != 0 {
		t.Errorf("the fresh bind read %d callbacks, want none", len(calls))
	}

	nothingRead(t, fresh)
}

// A 4.1 client with no back channel left: RecallAny fails with the missing
// back channel, with no service call (RFC 21 section 3.4).
func TestRecallAnyWithNoBackChannelFails(t *testing.T) {
	n := newCallbackNode(t)
	c, p, v := n.peer(t, 1)

	_ = c.Close()

	unbound(t, p.sess)
	n.mem.Reset()

	if err := v.RecallAny(within(t), anyKeep); !errors.Is(err, protocol.ErrNoBackChannel) {
		t.Errorf("RecallAny with no back channel answered %v, want ErrNoBackChannel", err)
	}

	if calls := n.mem.Calls(); len(calls) != 0 {
		t.Errorf("RecallAny made the service calls %v, want none", calls)
	}
}

// A back channel the client refused twice in a row is silent: a recall fails
// with it, and the value makes no service call, ChannelDown included, which
// the registry's sweep makes (RFC 21 section 3.4).
func TestRecallGrantOnASilentChannelFails(t *testing.T) {
	n := newCallbackNode(t)
	c, p, v := n.peer(t, 1)
	g, h := n.grant(t, p.sess, "f")

	for range 2 {
		p.mustSend(t)
		answer(t, c, unavailReply(t, readCall(t, c)))
		p.sequence(t, c)
	}

	n.mem.Reset()

	sent, err := v.RecallGrant(within(t), vfs.SessionRef{}, nil, g, h, vfs.GrantNone)
	if sent || !errors.Is(err, protocol.ErrChannelSilent) {
		t.Errorf(
			"RecallGrant on a silent channel answered %t, %v, want ErrChannelSilent",
			sent,
			err,
		)
	}

	if calls := n.mem.Calls(); len(calls) != 0 {
		t.Errorf("RecallGrant made the service calls %v, want none", calls)
	}
}

// Eight delegations recalled at once by the service through one back slot:
// each CB_RECALL goes out as soon as the one before it is answered, none
// while the slot is busy, with the service's clock never advanced, so none
// waits for the sink's retry (RFC 21 section 3.4).
func TestEightRecallsThroughOneSlotWithoutTheClock(t *testing.T) {
	n := newCallbackNode(t)
	c, p, _ := n.peer(t, 1)

	want := make(map[cb.Stateid]vfs.Handle, 8)
	handles := make([]vfs.Handle, 0, 8)

	for i := range 8 {
		g, h := n.grant(t, p.sess, string(rune('a'+i)))
		want[stateidOf(t, g)] = h
		handles = append(handles, h)
	}

	for _, h := range handles {
		_, err := n.mem.Write(
			t.Context(),
			n.mem.Admin(),
			vfs.Anonymous(h),
			0,
			[]byte("x"),
			vfs.Unstable,
		)
		if !errors.Is(err, vfs.ErrDelay) {
			t.Fatalf("a write against the delegation answered %v, want ErrDelay", err)
		}
	}

	for i := range 8 {
		rec := readCall(t, c)
		at := seqAt(rec)
		id := cb.Stateid{Seqid: binary.BigEndian.Uint32(rec[cbcStateid-wire.XDRUnit+shift(rec):])}
		copy(id.Other[:], rec[cbcStateid+shift(rec):])

		h, ok := want[id]
		if !ok {
			t.Fatalf("recall %d names the stateid %+v, none of the eight left", i, id)
		}

		recalled(t, rec, h)
		delete(want, id)

		if got := binary.BigEndian.Uint32(rec[at:]); got != uint32(i+1) {
			t.Errorf("recall %d went at sequence ID %d, want %d", i, got, i+1)
		}

		nothingRead(t, c)
		answer(t, c, recallReply(t, rec, 0))
	}
}

// A CB_RECALL the client answers NFS4ERR_BAD_STATEID or NFS4ERR_DELAY, its
// CB_SEQUENCE NFS4_OK, advances the slot and is held, once however often it
// is answered so; one answered NFS4_OK or another error, NFS4ERR_BADHANDLE,
// is not held (RFC 8881 sections 20.2.4 and 2.10.6.1).
func TestRecallAnsweredBadStateidOrDelayIsHeld(t *testing.T) {
	for _, status := range []uint32{cbBadStateid, cbDelay} {
		t.Run(statusName(status), func(t *testing.T) {
			n := newCallbackNode(t)
			c, p, v := n.peer(t, 1)
			g, h := n.grant(t, p.sess, "f")
			other, oh := n.grant(t, p.sess, "other")
			held := []cb.RecallArgs{{
				Stateid: stateidOf(t, g),
				FH:      h,
			}}

			for seq, step := range []struct {
				g      vfs.CachingGrant
				h      vfs.Handle
				status uint32
			}{{g, h, status}, {g, h, status}, {other, oh, 0}, {other, oh, cbBadHandle}} {
				mustRecall(t, v, step.g, step.h)

				rec := readCall(t, c)
				wantSlotSeq(t, "the recall", rec, 0, uint32(seq+1))

				if seq > 0 {
					wantHeld(t, p.sess, held)
				}

				answer(t, c, recallReply(t, rec, step.status))
			}

			mustRecall(t, v, other, oh)

			wantSlotSeq(t, "the last recall", readCall(t, c), 0, 5)
			wantHeld(t, p.sess, held)
		})
	}
}

// TestHeldRecallsStayWithinTheSlotCount checks the back channel holds at most
// one recall per slot, the oldest dropped first: two more recalls than the
// channel has slots, each answered NFS4ERR_DELAY, leave held exactly the last
// ones, in the order they were answered. A client asking for more than 16
// slots gets 16.
func TestHeldRecallsStayWithinTheSlotCount(t *testing.T) {
	for _, tc := range []struct{ asked, slots int }{{1, 1}, {2, 2}, {17, 16}} {
		t.Run(fmt.Sprintf("%d slots", tc.asked), func(t *testing.T) {
			n := newCallbackNode(t)
			c, p, v := n.peer(t, uint32(tc.asked))

			var held []cb.RecallArgs

			for i := range tc.slots + 2 {
				g, h := n.grant(t, p.sess, fmt.Sprint("f", i))
				mustRecall(t, v, g, h)

				rec := readCall(t, c)
				wantSlotSeq(t, fmt.Sprint("recall ", i), rec, 0, uint32(i+1))
				wantHeld(t, p.sess, held[max(0, len(held)-tc.slots):])
				answer(t, c, recallReply(t, rec, cbDelay))

				held = append(held, cb.RecallArgs{
					Stateid: stateidOf(t, g),
					FH:      h,
				})
			}

			g, h := n.grant(t, p.sess, "last")
			mustRecall(t, v, g, h)

			wantSlotSeq(t, "the last recall", readCall(t, c), 0, uint32(tc.slots+3))
			wantHeld(t, p.sess, held[2:])
		})
	}
}

// statusName names a CB_RECALL status for a subtest.
func statusName(status uint32) string {
	if status == cbDelay {
		return "delay"
	}

	return "bad stateid"
}

// wantHeld fails t unless sess's back channel holds exactly the recalls want.
func wantHeld(t *testing.T, sess *protocol.Session, want []cb.RecallArgs) {
	t.Helper()

	got := sess.Back.Overtaken()
	if len(got) != len(want) {
		t.Fatalf("the back channel holds the recalls %+v, want %+v", got, want)
	}

	for i := range got {
		same := got[i].Stateid == want[i].Stateid && string(got[i].FH) == string(want[i].FH)
		if !same || got[i].Truncate {
			t.Errorf("held recall %d is %+v, want %+v", i, got[i], want[i])
		}
	}
}
