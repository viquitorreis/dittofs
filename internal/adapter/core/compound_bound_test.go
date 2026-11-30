package core_test

import (
	"context"
	"slices"
	"testing"

	"github.com/cubbit/dittofs/internal/adapter/adaptertest"
	"github.com/cubbit/dittofs/internal/adapter/adaptertest/testproto"
	"github.com/cubbit/dittofs/internal/adapter/core"
	"github.com/cubbit/dittofs/pkg/adapter"
)

// asked is what the hooks saw: for each of the two Echo members, the room and the
// reply budget's reservation at each ask.
type asked struct {
	rooms    [2][]int
	reserved [2][]int64
}

// boundSpy is the protocol of a compound of two Echo members, whose first
// member's call is counted, and whose second member's hook refuses the ask made
// after the first member ran: a member before it that lowered what is left, as a
// SEQUENCE's budget does. Each hook records every ask. The spy is the test's own
// protocol, not a double of the code under test.
func boundSpy(t *testing.T, a *asked, first *int) *served {
	t.Helper()
	var (
		seen int
		s    *served
	)

	s = newServedOn(t, 1<<20, adapter.Deps{}, echoMember(func(inv core.Invocation) core.Invocation {
		i := seen % 2
		seen++

		if i == 0 {
			call := inv.Call
			inv.Call = func(ctx context.Context, r *core.Request) error {
				*first++
				return call(ctx, r)
			}
		}

		bound := inv.Bound
		inv.Bound = func(r *core.Request, room int) (int, bool) {
			a.rooms[i] = append(a.rooms[i], room)
			a.reserved[i] = append(a.reserved[i], s.budgets.Reply.Reserved())

			n, ok := bound(r, room)

			return n, ok && (i == 0 || *first == 0)
		}

		return inv
	}))

	return s
}

// A member's hook is asked a third time just before its member runs, with the
// room it was handed at the second ask, and the member it refuses is refused
// alone: the member before it ran and answered, and the compound is answered
// (RFC 20 section 4.3).
func TestAMembersHookIsAskedAgainBeforeItRuns(t *testing.T) {
	var (
		a     asked
		first int
	)

	s := boundSpy(t, &a, &first)
	adaptertest.CheckLeaks(t, s.budgets)

	s.compound(1, testproto.Msg{Op: testproto.OpPutFH, Handle: s.root}, echo, echo)

	st, rs := s.results()
	if st != testproto.StatusReplyTooBig || !slices.Equal(rs, []core.Status{
		testproto.StatusOK, testproto.StatusOK, testproto.StatusReplyTooBig,
	}) {
		t.Fatalf(
			"the compound is answered %d with %v, want its first Echo run and its second refused alone, the compound's status that member's",
			st,
			rs,
		)
	}

	if first != 1 {
		t.Errorf("the first Echo ran %d times, want its effect kept once", first)
	}

	for i, rooms := range a.rooms {
		if len(rooms) != 3 {
			t.Fatalf(
				"Echo %d's hook was asked %d times (rooms %v), want 3: before any member, with its room, and just before it runs",
				i,
				len(rooms),
				rooms,
			)
		}

		if rooms[2] != rooms[1] {
			t.Errorf(
				"Echo %d's third ask was handed room %d, want the %d its second was handed",
				i,
				rooms[2],
				rooms[1],
			)
		}

		if rooms[1] > rooms[0] {
			t.Errorf(
				"Echo %d's second ask was handed room %d, above the first's %d",
				i,
				rooms[1],
				rooms[0],
			)
		}
	}

	if a.rooms[1][1] >= a.rooms[1][0] {
		t.Errorf(
			"the second Echo's second ask was handed room %d, not below its first %d: the members before it were not counted",
			a.rooms[1][1],
			a.rooms[1][0],
		)
	}
}

// The third ask does not grow the reply reservation: the compound's reservation
// of the summed bounds is made after the second ask and held as it was at each
// member's third ask (RFC 20 section 4.3).
func TestTheThirdAskLeavesTheReplyReservationAsItWas(t *testing.T) {
	var (
		a     asked
		first int
	)

	s := boundSpy(t, &a, &first)
	adaptertest.CheckLeaks(t, s.budgets)

	s.compound(1, testproto.Msg{Op: testproto.OpPutFH, Handle: s.root}, echo, echo)
	s.results()

	for i := range a.reserved {
		if len(a.reserved[i]) != 3 {
			t.Fatalf("Echo %d's hook saw %d reservations, want 3 asks", i, len(a.reserved[i]))
		}
	}

	before, third0, third1 := a.reserved[0][1], a.reserved[0][2], a.reserved[1][2]
	if before != 0 || third0 <= 0 || third1 != third0 {
		t.Errorf(
			"reserved %d at the second ask, %d at the first Echo's third and %d at the second's, want none, the reservation, then the same",
			before,
			third0,
			third1,
		)
	}
}
