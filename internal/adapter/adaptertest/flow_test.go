package adaptertest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/cubbit/dittofs/internal/adapter/core"
)

// nothing is a header no flow reads: the conformance's flows here admit on the
// place alone.
type nothing struct{}

func (nothing) Op() uint32            { return 0 }
func (nothing) Version() core.Version { return 0 }
func (nothing) Next() int             { return 0 }
func (nothing) Related() bool         { return false }

// semaphore is a flow of n places. A place's release frees it once. With
// deaf, Admit never looks at its context: it waits for a place however its
// context ends. With wrong, a full flow's refusal is an error that is not the
// context's.
type semaphore struct {
	places chan struct{}
	deaf   bool
	wrong  bool
}

func newSemaphore(n int, deaf bool) *semaphore {
	return &semaphore{places: make(chan struct{}, n), deaf: deaf}
}

func (s *semaphore) Admit(ctx context.Context, _ core.Header) (func(), error) {
	select {
	case s.places <- struct{}{}:
	default:
		if s.deaf {
			s.places <- struct{}{}

			break
		}

		select {
		case s.places <- struct{}{}:
		case <-ctx.Done():
			if s.wrong {
				return nil, errors.New("full")
			}

			return nil, ctx.Err()
		}
	}

	var once sync.Once

	return func() { once.Do(func() { <-s.places }) }, nil
}

// stingy is a flow of room places that refuses its refusedth Admit, with a
// place free.
type stingy struct {
	*semaphore
	refused int
	calls   int
}

func (s *stingy) Admit(ctx context.Context, h core.Header) (func(), error) {
	s.calls++
	if s.calls == s.refused {
		return nil, errors.New("refused with a place free")
	}

	return s.semaphore.Admit(ctx, h)
}

// counted is a flow of n places that counts the places held, which a
// conformance check must leave at none.
type counted struct {
	*semaphore
	open int
}

func (c *counted) Admit(ctx context.Context, h core.Header) (func(), error) {
	release, err := c.semaphore.Admit(ctx, h)
	if err != nil {
		return nil, err
	}

	c.open++

	return func() { c.open--; release() }, nil
}

// unlimited is a flow with no cap that refuses nothing.
type unlimited struct{}

func (unlimited) Admit(context.Context, core.Header) (func(), error) { return func() {}, nil }

// A flow of the right cap that answers an ended context at once conforms,
// and so does one with no cap.
func TestFlowConformanceAcceptsAFlowThatKeepsItsContract(t *testing.T) {
	FlowConformance(t, func() core.FlowControl { return newSemaphore(64, false) }, nothing{}, 64)
	FlowConformance(t, func() core.FlowControl { return unlimited{} }, nothing{}, 0)
	// a flow of 200 places is taken for one with no cap: the check admits
	// that many under an ended context and no more
	FlowConformance(t, func() core.FlowControl { return newSemaphore(200, false) }, nothing{}, 0)
}

// Each flow that breaks the contract is named by the problem it breaks: the
// wrong cap either way, one that waits under an ended context, and one that
// has a cap where none was declared.
func TestFlowConformanceNamesWhatAFlowBreaks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		flow     func() core.FlowControl
		capacity int
		want     string
	}{
		{"a cap of 65", func() core.FlowControl { return newSemaphore(65, false) }, 64, "65th"},
		{"a cap of 63", func() core.FlowControl {
			return newSemaphore(63, false)
		}, 64, "with a place free"},
		{"waiting under an ended context", func() core.FlowControl {
			return newSemaphore(64, true)
		}, 64, "ended context"},
		{"an error that is not the context's", func() core.FlowControl {
			return &semaphore{places: make(chan struct{}, 64), wrong: true}
		}, 64, "ended context"},
		{"no cap where 64 are declared", func() core.FlowControl {
			return unlimited{}
		}, 64, "65th"},
		{"a cap where none is declared", func() core.FlowControl {
			return newSemaphore(1, false)
		}, 0, "no cap"},
		{"a cap of 199 where none is declared", func() core.FlowControl {
			return newSemaphore(199, false)
		}, 0, "no cap"},
		{"an Admit refused with a place free", func() core.FlowControl {
			return &stingy{semaphore: newSemaphore(3, false), refused: 2}
		}, 3, "Admit number 2 of 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := flowProblems(t, tc.flow, nothing{}, tc.capacity)
			if len(got) == 0 {
				t.Fatal("no problem found, want one")
			}

			if !strings.Contains(strings.Join(got, "\n"), tc.want) {
				t.Errorf("problems %q, want one naming %q", got, tc.want)
			}
		})
	}
}

// A flow that admits one request past its cap is named, and the place the
// check took beyond the cap is released with the rest: none stays held.
func TestFlowConformanceReleasesEveryPlaceItTook(t *testing.T) {
	f := &counted{semaphore: newSemaphore(4, false)}

	got := flowProblems(t, func() core.FlowControl { return f }, nothing{}, 3)
	if !strings.Contains(strings.Join(got, "\n"), "4th") {
		t.Fatalf("problems %q, want one naming the 4th Admit", got)
	}

	if f.open != 0 {
		t.Errorf("%d places still held after the check, want every release called", f.open)
	}
}

// A flow that keeps its contract ends the check with no place held: the
// release the check calls on a place it already freed is not a second one.
func TestFlowConformanceEndsAConformantFlowWithNoPlaceHeld(t *testing.T) {
	var s *semaphore

	got := flowProblems(t, func() core.FlowControl {
		s = newSemaphore(3, false)

		return s
	}, nothing{}, 3)
	if len(got) != 0 {
		t.Fatalf("problems %q, want none", got)
	}

	if n := len(s.places); n != 0 {
		t.Errorf("%d places held after the check, want none", n)
	}
}

// grudge waits when full, and answers an error when a place frees, instead of
// the place: the refusal the check names after a release.
type grudge struct {
	*semaphore
	freed chan struct{}
}

func (g *grudge) Admit(ctx context.Context, _ core.Header) (func(), error) {
	select {
	case g.places <- struct{}{}:
	default:
		select {
		case <-g.freed:
			return nil, errors.New("lost")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return func() {
		<-g.places

		select {
		case g.freed <- struct{}{}:
		default:
		}
	}, nil
}

// An Admit that waits at the cap and is refused when a place frees is named
// as the Admit after a release, not as one admitted.
func TestFlowConformanceNamesARefusalAfterARelease(t *testing.T) {
	got := flowProblems(t, func() core.FlowControl {
		return &grudge{semaphore: newSemaphore(2, false), freed: make(chan struct{}, 1)}
	}, nothing{}, 2)
	if !strings.Contains(strings.Join(got, "\n"), "the 3th Admit after a release") {
		t.Errorf("problems %q, want one naming the 3th Admit after a release", got)
	}
}
