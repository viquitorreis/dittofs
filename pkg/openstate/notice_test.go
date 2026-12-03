package openstate

import (
	"bytes"
	"errors"
	"testing"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/metadata/kv/keys"
	"github.com/cubbit/dittofs/pkg/metadata/kvstore/kvstoretest"
)

// counted is a fixture over an in-memory store whose client records the test
// can count.
type counted struct {
	*fixture
	db kv.KV
}

func newCounted(t *testing.T) counted {
	t.Helper()
	var db kv.KV
	fs := kvstoretest.NewFS(t, func(tb testing.TB) kv.KV { db = memKV(tb); return db })
	return counted{reopen(t, fs, &fakeClock{}), db}
}

// records is how many client records the store holds, by its name index.
func (c counted) records(t *testing.T) int {
	t.Helper()
	n := 0
	if err := c.db.View(ctx, func(r kv.Reader) error {
		for _, err := range r.Scan([]byte{keys.KindCLO}, nil) {
			if err != nil {
				return err
			}
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// notice is a client whose Recovery is notice, as an NLM host is, under boot.
func notice(name string, boot byte) Client {
	return Client{ClientRecord: entity.ClientRecord{
		Protocol: entity.ProtocolNLM, Name: []byte(name), Boot: [8]byte{boot}, Recovery: entity.RecoverNotice,
	}}
}

// connectAs connects c and answers a caller of the client it got.
func (f *fixture) connectAs(t *testing.T, c Client) Caller {
	t.Helper()
	id, _, err := f.Connect(ctx, c, nil)
	if err != nil {
		t.Fatalf("Connect %s under %v: %v", c.Name, c.Boot, err)
	}
	return Caller{Client: id, Principal: entity.NewUser()}
}

func (f *fixture) bootOf(t *testing.T, c entity.ClientID) [8]byte {
	t.Helper()
	rec, err := f.Record(ctx, c)
	if err != nil {
		t.Fatalf("Record %d: %v", c, err)
	}
	return rec.Boot
}

// A notice client adopts its first state: a record created under 0 takes the
// first nonzero Boot it is connected with, keeping its ID and its opens; a
// change between two nonzero Boots stays a reboot; a Connect under 0 returns
// the record as it is (RFC 14 L71; R19, R41).
func TestANoticeClientAdoptsItsFirstState(t *testing.T) {
	f := newFixture(t)

	h := f.connectAs(t, notice("h", 0))
	file := anyFile()
	f.mustOpen(t, h, file, OpenRequest{Access: rd, Deny: wr, Owner: owner(h, "share")})
	if again := f.connectAs(t, notice("h", 5)); again.Client != h.Client {
		t.Fatalf("a record under 0 connected under 5 answered ID %d, want %d kept", again.Client, h.Client)
	}
	if b := f.bootOf(t, h.Client); b != [8]byte{5} {
		t.Errorf("the adopting record holds Boot %v, want 5", b)
	}
	w := f.caller(t, smb("pc"))
	if _, err := f.open(w, file, OpenRequest{Access: wr}); !errors.Is(err, ErrShareViolation) {
		t.Errorf("a write open after the adoption: %v, want refused by the kept deny-write open", err)
	}

	if same := f.connectAs(t, notice("h", 0)); same.Client != h.Client || f.bootOf(t, h.Client) != [8]byte{5} {
		t.Errorf("a record under 5 connected under 0 answered ID %d, Boot %v; want %d unchanged under 5", same.Client, f.bootOf(t, same.Client), h.Client)
	}

	g := f.connectAs(t, notice("g", 5))
	f.mustLock(t, g, file, LockReq{Owner: owner(g, "p"), Ranges: []LockRange{x(0, 10)}})
	if next := f.connectAs(t, notice("g", 6)); next.Client == g.Client {
		t.Errorf("a record under 5 connected under 6 kept ID %d, want a reboot", g.Client)
	}
	if h := f.holder(t, file, br(0, 10)); h != nil {
		t.Errorf("the rebooted client's lock is still held: %+v", h)
	}
}

// The adoption is the Recovery's, never the protocol's: a notice client of
// another kind adopts, and a status client of NLM's kind under 5 then 0 is
// rebooted (R60).
func TestTheAdoptionIsReadByTheRecovery(t *testing.T) {
	f := newFixture(t)
	other := notice("v4", 0)
	other.Protocol = entity.ProtocolNFSv4
	a := f.connectAs(t, other)
	other.Boot = [8]byte{5}
	if b := f.connectAs(t, other); b.Client != a.Client {
		t.Errorf("a notice client of NFSv4's kind under 0 then 5 answered ID %d, want %d adopted", b.Client, a.Client)
	}

	status := notice("st", 5)
	status.Recovery = entity.RecoverStatus
	s := f.connect(t, status)
	status.Boot = [8]byte{}
	if z := f.connect(t, status); z == s {
		t.Errorf("a status client of NLM's kind under 5 then 0 kept ID %d, want a reboot", s)
	}
}

// A Connect that keeps a notice client's record writes the Adapter bytes it
// carries, so a host whose calls arrive on another floating address is told
// from that one (R18).
func TestAKeptNoticeRecordTakesTheNewAdapterBytes(t *testing.T) {
	f := newFixture(t)
	c := notice("h", 5)
	c.Adapter = []byte("floating-1")
	h := f.connectAs(t, c)
	c.Adapter = []byte("floating-2")
	f.connectAs(t, c)
	if rec, err := f.Record(ctx, h.Client); err != nil || !bytes.Equal(rec.Adapter, c.Adapter) {
		t.Errorf("the record holds Adapter %q, %v; want %q", rec.Adapter, err, c.Adapter)
	}
}

// An Existing Connect of a name with no record is not found and writes none;
// of a name with one, it finds it (D5).
func TestAnExistingConnectCreatesNoRecord(t *testing.T) {
	f := newCounted(t)
	c := notice("h", 0)
	c.Existing = true
	before := f.records(t)
	if _, _, err := f.Connect(ctx, c, nil); !merrs.IsNotFoundError(err) {
		t.Errorf("an Existing Connect of an unknown name: %v, want not found", err)
	}
	if n := f.records(t); n != before {
		t.Errorf("an Existing Connect of an unknown name left %d client records, want %d", n, before)
	}
	h := f.connectAs(t, notice("h", 3))
	if got := f.connectAs(t, c); got.Client != h.Client {
		t.Errorf("an Existing Connect of a known name answered %d, want %d", got.Client, h.Client)
	}
}

// A restart notice ends a record held under another state, 0 included,
// raising ClientEnded and releasing its locks; under the record's own state it
// ends nothing, and for a name with no record it writes none (RFC 14 L72).
func TestARestartNoticeEndsARecordUnderAnotherState(t *testing.T) {
	f := newCounted(t)
	file := anyFile()
	five, zero := f.connectAs(t, notice("five", 5)), f.connectAs(t, notice("zero", 0))
	f.mustLock(t, five, file, LockReq{Owner: owner(five, "p"), Ranges: []LockRange{x(0, 10)}})
	f.mustLock(t, zero, file, LockReq{Owner: owner(zero, "p"), Ranges: []LockRange{x(20, 10)}})

	if err := f.Restarted(ctx, entity.ProtocolNLM, []byte("five"), [8]byte{5}); err != nil {
		t.Fatal(err)
	}
	if h := f.holder(t, file, br(0, 10)); h == nil {
		t.Error("a notice under the record's own state released its lock")
	}
	for _, c := range []struct {
		name string
		id   entity.ClientID
		r    ByteRange
	}{{"five", five.Client, br(0, 10)}, {"zero", zero.Client, br(20, 10)}} {
		if err := f.Restarted(ctx, entity.ProtocolNLM, []byte(c.name), [8]byte{7}); err != nil {
			t.Fatal(err)
		}
		if h := f.holder(t, file, c.r); h != nil {
			t.Errorf("%s's lock is held after a notice under 7: %+v", c.name, h)
		}
		if _, err := f.Record(ctx, c.id); err == nil {
			t.Errorf("%s's record is kept after a notice under 7", c.name)
		}
	}
	f.sink.mu.Lock()
	ends := f.sink.ended
	f.sink.mu.Unlock()
	if len(ends) != 2 || ends[0].c != five.Client || ends[1].c != zero.Client {
		t.Errorf("ClientEnded raised for %+v, want %d then %d", ends, five.Client, zero.Client)
	}

	before := f.records(t)
	if err := f.Restarted(ctx, entity.ProtocolNLM, []byte("unknown"), [8]byte{7}); err != nil {
		t.Fatal(err)
	}
	if n := f.records(t); n != before {
		t.Errorf("a notice for an unknown name left %d client records, want %d", n, before)
	}
}

// A record under 0 holding a deny-write open, as a SHARE makes, is ended by a
// restart notice, which adopts no state: the open goes with it, and a write
// open is then granted (R42).
func TestARestartNoticeEndsARecordUnderZeroWithItsShare(t *testing.T) {
	f := newFixture(t)
	h := f.connectAs(t, notice("h", 0))
	file := anyFile()
	f.mustOpen(t, h, file, OpenRequest{Access: rd, Deny: wr, Owner: owner(h, "share")})
	if err := f.Restarted(ctx, entity.ProtocolNLM, []byte("h"), [8]byte{4}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Record(ctx, h.Client); err == nil {
		t.Error("the record under 0 is kept after a notice under 4")
	}
	w := f.caller(t, smb("pc"))
	if _, err := f.open(w, file, OpenRequest{Access: wr}); err != nil {
		t.Errorf("a write open after the notice: %v, want granted", err)
	}
}

// A notice client that closes its last open, or whose first lock or first
// open is refused, holds nothing and keeps no record.
func TestANoticeClientHoldingNothingKeepsNoRecord(t *testing.T) {
	f := newCounted(t)
	file := anyFile()
	before := f.records(t)
	h := f.connectAs(t, notice("h", 0))
	o := f.mustOpen(t, h, file, OpenRequest{Access: rd, Deny: wr, Owner: owner(h, "share")})
	f.close(t, h, o)
	if n := f.records(t); n != before {
		t.Errorf("after the host's only open closed: %d client records, want %d", n, before)
	}

	holder := f.connectAs(t, notice("holder", 1))
	f.mustLock(t, holder, file, LockReq{Owner: owner(holder, "p"), Ranges: []LockRange{x(0, 10)}})
	before = f.records(t)
	r := f.connectAs(t, notice("r", 2))
	if _, err := f.lock(r, file, LockReq{Owner: owner(r, "p"), Ranges: []LockRange{x(0, 10)}}); !errors.Is(err, ErrLocked) {
		t.Fatalf("the refused host's first lock: %v, want ErrLocked", err)
	}
	if n := f.records(t); n != before {
		t.Errorf("after a host's first lock was refused: %d client records, want %d", n, before)
	}
	w := f.caller(t, smb("pc"))
	held := f.mustOpen(t, w, file, OpenRequest{Access: rd, Deny: wr})
	before = f.records(t)
	oc := f.connectAs(t, notice("o", 3))
	if _, err := f.open(oc, file, OpenRequest{Access: wr, Owner: owner(oc, "share")}); !errors.Is(err, ErrShareViolation) {
		t.Fatalf("the refused host's first open: %v, want ErrShareViolation", err)
	}
	if n := f.records(t); n != before {
		t.Errorf("after a host's first open was refused: %d client records, want %d", n, before)
	}
	f.close(t, w, held)
}

// A TestLock with a zero client needs no record: it reports another host's
// lock over its range, nil past it, and writes nothing.
func TestATestLockWithNoClientReadsOnly(t *testing.T) {
	f := newCounted(t)
	file := in(1)
	h := f.connectAs(t, notice("h", 1))
	f.mustLock(t, h, file, LockReq{Owner: owner(h, "p"), Ranges: []LockRange{x(0, 10)}})
	before := f.records(t)
	o := LockOwner{Name: []byte("p")}
	held, err := f.Locks().TestLock(ctx, Caller{}, file, o, br(5, 1), true)
	if err != nil || held == nil || held.Owner.Client != h.Client {
		t.Errorf("a zero client's TestLock over the host's lock: %+v, %v; want the host's lock", held, err)
	}
	if held, err := f.Locks().TestLock(ctx, Caller{}, file, o, br(10, 5), true); err != nil || held != nil {
		t.Errorf("a zero client's TestLock past the host's lock: %+v, %v; want nil", held, err)
	}
	if n := f.records(t); n != before {
		t.Errorf("after a zero client's TestLock: %d client records, want %d", n, before)
	}
}

// An adopted state is durable: after a restart the record holds it, and the
// host's reclaim under it is a reclaim.
func TestAnAdoptedStateOutlivesARestart(t *testing.T) {
	f := newFixture(t)
	h := f.connectAs(t, notice("h", 0))
	file := in(5)
	f.mustLock(t, h, file, LockReq{Owner: owner(h, "p"), Ranges: []LockRange{x(0, 10)}})
	f.connectAs(t, notice("h", 5))

	g := f.restart(t)
	if b := g.bootOf(t, h.Client); b != [8]byte{5} {
		t.Fatalf("after a restart the record holds Boot %v, want the adopted 5", b)
	}
	again := g.connectAs(t, notice("h", 5))
	if again.Client != h.Client {
		t.Fatalf("after a restart the host under 5 answered ID %d, want %d", again.Client, h.Client)
	}
	g.mustLock(t, again, file, LockReq{Owner: owner(again, "p"), Ranges: []LockRange{x(0, 10)}, Reclaim: true})
}

// Each raise of the restart-notice number, as consecutive restarts make, is
// above the last and odd, NSM's parity for a monitor that is up, also from
// an even number an earlier raise left held.
func TestARaisedNoticeNumberIsOdd(t *testing.T) {
	f := newFixture(t)
	held := uint32(2)
	if err := f.fs.Store.RaiseNSMState(ctx, held); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		n, err := f.raiseNotice(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n <= held || n%2 == 0 {
			t.Errorf("raise %d of the restart-notice number from %d answered %d, want an odd number above it", i, held, n)
		}
		if stored, _ := f.fs.Store.NSMState(ctx); stored != n {
			t.Errorf("raise %d answered %d, the store holds %d", i, n, stored)
		}
		held = n
	}
}
