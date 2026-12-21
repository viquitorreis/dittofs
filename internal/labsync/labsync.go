// Package labsync is a lab-only event recorder for the journal sync path
// (issue 8383). Not for merge. Off by default: every hook is one atomic load.
package labsync

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// On turns recording on.
var On atomic.Bool

var base = time.Now()

// Now is nanoseconds since the process's base.
func Now() int64 { return int64(time.Since(base)) }

// Ev is one event: a kind, a string and numbers.
type Ev struct {
	K string  `json:"k"`
	S string  `json:"s,omitempty"`
	A []int64 `json:"a"`
}

var (
	mu  sync.Mutex
	evs []Ev
)

// Add records an event when recording is on.
func Add(k, s string, a ...int64) {
	if !On.Load() {
		return
	}
	mu.Lock()
	evs = append(evs, Ev{K: k, S: s, A: a})
	mu.Unlock()
}

// Take returns and clears the events.
func Take() []Ev {
	mu.Lock()
	defer mu.Unlock()
	out := evs
	evs = nil
	return out
}

type ctxKey struct{}

// WithCounter puts a loop counter in ctx.
func WithCounter(ctx context.Context, c *int64) context.Context {
	return context.WithValue(ctx, ctxKey{}, c)
}

// Count increments ctx's counter, if any.
func Count(ctx context.Context) {
	if !On.Load() {
		return
	}
	if c, ok := ctx.Value(ctxKey{}).(*int64); ok {
		*c++
	}
}
