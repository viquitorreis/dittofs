package openstate

import (
	"errors"
	"testing"
	"time"

	"github.com/cubbit/dittofs/pkg/metadata/entity"
)

// rebinding is c as a two-step client's Connect with no proposal sends it: the
// client ID it holds, and the Boot it connects under.
func rebinding(c Client, id entity.ClientID, boot byte) Client {
	c.HeldID = id
	c.Boot = [8]byte{boot}

	return c
}

// byName reads the confirmed record under c's name, failing the test on an
// error.
func (f *fixture) byName(t *testing.T, c Client) (Client, bool) {
	t.Helper()

	rec, found, _, err := f.ByName(ctx, c.Protocol, c.Name, c.Owner)
	if err != nil {
		t.Fatalf("ByName: %v", err)
	}

	return rec, found
}

// A two-step client's Connect with no proposal that holds the record's ID
// under its Boot answers that ID and changes nothing, for both two-step kinds.
func TestRebindKeepsTheRecord(t *testing.T) {
	for _, kind := range []entity.RecoveryKind{entity.RecoverStatus, entity.RecoverRefusal} {
		t.Run(kind.String(), func(t *testing.T) {
			f := newFixture(t)
			c := nfs("a", 5, entity.NewUser())
			c.Recovery = kind
			id := f.connect(t, c)

			got, _, err := f.Connect(ctx, rebinding(c, id, 5), nil)
			if err != nil || got != id {
				t.Fatalf("rebind of ID %d: answered %d, %v; want that ID", id, got, err)
			}

			if n := len(f.sink.endedOf(id)); n != 0 {
				t.Errorf("the rebind ended the client %d times, want 0", n)
			}
		})
	}
}

// A Connect with no proposal that holds no ID is ErrInvalid before any record
// is read: the record under the name, and a name with none, are left as they
// were and no ID is minted.
func TestRebindWithoutAnIDIsInvalid(t *testing.T) {
	f := newFixture(t)
	c := nfs("a", 5, entity.NewUser())
	id := f.connect(t, c)

	for _, boot := range []byte{5, 6} {
		if _, _, err := f.Connect(ctx, rebinding(c, 0, boot), nil); !errors.Is(err, ErrInvalid) {
			t.Errorf("boot %d holding no ID: %v, want ErrInvalid", boot, err)
		}
	}

	none := nfs("none", 5, entity.NewUser())
	if _, _, err := f.Connect(ctx, none, nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("an unknown name holding no ID: %v, want ErrInvalid", err)
	}

	if rec, err := f.Record(ctx, id); err != nil || rec.Boot != c.Boot {
		t.Errorf("after the refusals: %+v, %v; want the record as it was", rec.ClientRecord, err)
	}

	if _, found := f.byName(t, none); found {
		t.Error("a record was created for a Connect that held no ID")
	}
}

// A name with no confirmed record is ErrStaleClient and gets none, however
// the held ID looks: the proposal's own ID is one no record holds yet.
func TestRebindOfAnUnknownNameIsStaleAndWritesNothing(t *testing.T) {
	f := newFixture(t)
	c := nfs("a", 5, entity.NewUser())

	if _, _, err := f.Connect(ctx, rebinding(c, 7, 5), nil); !errors.Is(err, ErrStaleClient) {
		t.Fatalf("a name with no record: %v, want ErrStaleClient", err)
	}

	if _, found := f.byName(t, c); found {
		t.Error("a Connect with no proposal created a record")
	}

	if _, err := f.Record(ctx, 7); !errors.Is(err, ErrStaleClient) {
		t.Errorf("the held ID 7 now reads %v, want ErrStaleClient", err)
	}
}

// A lapsed record is expired as the timer would, once, and the call is
// ErrStaleClient: it does not revive the record and mints no ID.
func TestRebindOfALapsedRecordExpiresItAndIsStale(t *testing.T) {
	f := newFixture(t)
	c := nfs("a", 5, entity.NewUser())
	id := f.connect(t, c)
	f.clock.advance(leasePeriod + time.Second)

	if _, _, err := f.Connect(ctx, rebinding(c, id, 5), nil); !errors.Is(err, ErrStaleClient) {
		t.Fatalf("a lapsed record: %v, want ErrStaleClient", err)
	}

	if n := len(f.sink.endedOf(id)); n != 1 {
		t.Errorf("ClientEnded raised %d times, want once", n)
	}

	if _, found := f.byName(t, c); found {
		t.Error("the name still has a record after its lapsed one was expired")
	}
}

// A Boot other than the record's, older or newer, is ErrStaleClient and
// reboots nothing: the record keeps its ID and Boot and its state.
func TestRebindWithAnotherBootKeepsTheRecord(t *testing.T) {
	for _, boot := range []byte{0, 4, 6} {
		f := newFixture(t)
		c := nfs("a", 5, entity.NewUser())
		id := f.connect(t, c)

		_, _, err := f.Connect(ctx, rebinding(c, id, boot), nil)
		if !errors.Is(err, ErrStaleClient) {
			t.Errorf("boot %d against a record under 5: %v, want ErrStaleClient", boot, err)
		}

		rec, err := f.Record(ctx, id)
		if err != nil || rec.Boot != c.Boot {
			t.Errorf("boot %d: record %+v, %v; want ID %d kept", boot, rec.ClientRecord, err, id)
		}

		if n := len(f.sink.endedOf(id)); n != 0 {
			t.Errorf("boot %d ended the client %d times, want 0", boot, n)
		}
	}
}

// A late call for an ID that ended does not take over the client that took
// its name under the same Boot: that client is reached by its own confirm.
func TestRebindOfAnEndedIDLeavesTheNewerClient(t *testing.T) {
	f := newFixture(t)
	c := nfs("a", 5, entity.NewUser())
	old := f.connect(t, c)

	if err := f.Destroy(ctx, Caller{Client: old, Principal: c.Owner}); err != nil {
		t.Fatal(err)
	}

	newer := f.connect(t, c)
	if newer == old {
		t.Fatalf("a confirm after the destroy kept ID %d, want a new one", old)
	}

	if _, _, err := f.Connect(ctx, rebinding(c, old, 5), nil); !errors.Is(err, ErrStaleClient) {
		t.Fatalf("the ended ID %d: %v, want ErrStaleClient", old, err)
	}

	if got, found := f.byName(t, c); !found || got.ID != newer {
		t.Errorf("the name holds %d, %v; want ID %d kept", got.ID, found, newer)
	}
}

// The checks run in order: a lapsed record is stale before the principal is
// read, the principal and a protected record's proof before the held ID and
// the Boot.
func TestRebindChecksRunInOrder(t *testing.T) {
	alice, bob := entity.NewUser(), entity.NewUser()
	unproved := func(c Client) Client { c.Proved = false; return c }

	cases := map[string]struct {
		call  func(c Client, id entity.ClientID) Client
		lapse bool
		want  error
	}{
		"another principal, a wrong ID and Boot": {
			call: func(c Client, id entity.ClientID) Client {
				c.Owner = bob

				return rebinding(c, id+1, 9)
			},
			want: ErrClientInUse,
		},
		"an unproved owner, a wrong Boot": {
			call: func(c Client, id entity.ClientID) Client { return unproved(rebinding(c, id, 9)) },
			want: ErrClientInUse,
		},
		"another principal, lapsed": {
			call: func(c Client, id entity.ClientID) Client {
				c.Owner = bob

				return rebinding(c, id, 5)
			},
			lapse: true,
			want:  ErrStaleClient,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			c := nfs("a", 5, alice)
			id := f.connect(t, c)

			if tc.lapse {
				f.clock.advance(leasePeriod + time.Second)
			}

			if _, _, err := f.Connect(ctx, tc.call(c, id), nil); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}
