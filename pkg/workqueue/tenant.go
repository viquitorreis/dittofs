package workqueue

import (
	"context"
	"errors"
	"fmt"
	"math/big"
)

// errAdding is SetTenant's answer while the same tenant's Rebuild still runs.
var errAdding = errors.New("workqueue: SetTenant: the tenant's Rebuild is running")

// source is one registration.
type source struct {
	src     Source
	limits  Limits
	tenants map[TenantID]*tenant
	staging map[TenantID]*tenant // added, their Rebuild still running, cancelled or not
	runs    map[*run]struct{}    // in flight, a cancelled tenant's too
	held    map[Key]*run         // keys a cancelled tenant's run still has
}

// tenant returns id's tenant, or nil for one absent or cancelled, and whether
// it is live: its Rebuild has returned.
func (so *source) tenant(id TenantID) (t *tenant, live bool) {
	if t := so.tenants[id]; t != nil {
		return t, true
	}

	if t := so.staging[id]; t != nil && !t.cancelled {
		return t, false
	}

	return nil, false
}

// all returns the tenants that share the total, one whose Rebuild still runs
// included, since what it stages counts too.
func (so *source) all() []*tenant {
	out := make([]*tenant, 0, len(so.tenants)+len(so.staging))

	for _, t := range so.tenants {
		out = append(out, t)
	}

	for _, t := range so.staging {
		if !t.cancelled {
			out = append(out, t)
		}
	}

	return out
}

// reserve gives each tenant its reservation, its weight's share of the total
// rounded down and at least one entry, and drops what a smaller one no longer
// has room for. It changes nothing and reports false when the reservations
// would add up to more than the total, which that least one entry can do.
//
// decision: a tenant never borrows the room another leaves empty, so a flood
// in one takes no other's room, and the source's own scan brings back what the
// flood lost (RFC 8 §6.1.1). Withdraw this if a consumer needs one tenant to
// use an idle source's whole total.
//
// decision: the reservations never exceed the total. SetTenant refuses what
// would exceed it, and a smaller reservation drops its excess at once: kept,
// each tenant added after the others filled theirs would grow the entries past
// the total. A cancel or a failed Rebuild has no caller to refuse, so when the
// reservations without that tenant would exceed the total, they stay as they
// were. Withdraw this if a consumer needs more tenants than the shares fit.
func (so *source) reserve() bool {
	all := so.all()

	// The weights come from the consumer, so their sum can pass an int.
	sum := new(big.Int)
	for _, t := range all {
		sum.Add(sum, big.NewInt(int64(t.conf.Weight)))
	}

	rooms := make([]int, len(all))
	left := so.limits.Total

	for i, t := range all {
		share := big.NewInt(int64(so.limits.Total))
		share.Mul(share, big.NewInt(int64(t.conf.Weight))).Quo(share, sum)
		rooms[i] = max(1, int(share.Int64()))

		if left -= rooms[i]; left < 0 {
			return false
		}
	}

	for i, t := range all {
		t.room = rooms[i]
		t.evict()
	}

	return true
}

// free frees the keys r, a returned run of a cancelled tenant, still had.
func (so *source) free(r *run) {
	for _, e := range r.entries {
		k := e.item.Key
		if so.held[k] != r {
			continue
		}

		delete(so.held, k)

		if t, _ := so.tenant(k.Tenant); t != nil {
			t.free(k)
		}
	}
}

// SetTenant adds t to src, running src's Rebuild for it, or changes its
// settings.
//
// Rebuild runs without the lock, so posts to other tenants never wait on it.
// The tenant's own posts meanwhile are staged as entries are held, merging
// repeated keys, and take effect when Rebuild returns nil. A Rebuild error
// leaves the tenant absent, its staged entries dropped, so a second call
// rebuilds it. A SetTenant for a tenant whose Rebuild still runs returns an
// error and changes nothing, so the caller retries once the first returns. A
// CancelTenant or a Stop during the Rebuild ends its ctx, as the end of
// SetTenant's own does, and wins over it: once Rebuild returns, SetTenant
// returns context.Canceled, whatever Rebuild returned, and the tenant is absent.
// A tenant added after Stop is answered the same way.
//
// It returns an error and changes nothing for a Weight below 1, and for one
// that would take the source's reservations past its Total. A tenant whose
// reservation shrinks loses the entries past it at the call, before Rebuild
// runs, the latest due first and none in a run; they are counted in Dropped,
// and the source re-derives them.
func (s *Scheduler) SetTenant(ctx context.Context, src SourceID, t TenantID, c Tenant) error {
	// A reservation divides by the weights.
	if c.Weight < 1 {
		return errors.New("workqueue: SetTenant: Tenant.Weight must be at least 1")
	}

	s.mu.Lock()

	so := s.source(src)

	switch {
	case so == nil:
		s.mu.Unlock()

		return fmt.Errorf("workqueue: SetTenant: no source %d", src)
	case so.tenants[t] != nil:
		defer s.mu.Unlock()

		live := so.tenants[t]
		old := live.conf
		live.conf = c

		if c.Weight != old.Weight && !so.reserve() {
			live.conf = old

			return pastTotal(src, so)
		}

		return nil
	case so.staging[t] != nil:
		s.mu.Unlock()

		return errAdding
	}

	staged := &tenant{row: &row{}, id: t, conf: c, entries: map[Key]*entry{}}

	for r := range so.runs {
		if r.t.id == t {
			staged.row = r.t.row
		}
	}

	so.staging[t] = staged

	if !so.reserve() {
		delete(so.staging, t)
		s.mu.Unlock()

		return pastTotal(src, so)
	}

	staged.ctx, staged.stop = context.WithCancel(s.ctx)
	s.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	detach := context.AfterFunc(staged.ctx, cancel)
	err := so.src.Rebuild(ctx, t, func(it Item) { s.Post(src, it) })

	detach()
	cancel()

	s.mu.Lock()
	defer s.mu.Unlock()

	delete(so.staging, t)

	// Cancelled, or the scheduler stopped.
	if staged.ctx.Err() != nil {
		err = context.Canceled
	}

	if err != nil {
		staged.stop()
		so.reserve()

		return err
	}

	so.tenants[t] = staged

	s.wakeUp()

	return nil
}

// pastTotal is SetTenant's refusal of a weight the total cannot take.
func pastTotal(src SourceID, so *source) error {
	return fmt.Errorf(
		"workqueue: SetTenant: source %d: the reservations would pass its total of %d",
		src,
		so.limits.Total,
	)
}

// CancelTenant drops t's entries in src and cancels its Runs; it refuses t's
// posts until SetTenant.
//
// It does not wait for the Runs: WaitTenant does. Each still counts for t in
// Stats until it returns, and a key one of them still has is not dispatched for
// the tenant added back before that.
func (s *Scheduler) CancelTenant(src SourceID, t TenantID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if so := s.source(src); so != nil {
		so.cancelTenant(t)
	}
}

// cancelTenant ends id's tenant, if there is one. The caller holds the lock.
func (so *source) cancelTenant(id TenantID) {
	t, _ := so.tenant(id)
	if t == nil {
		return
	}

	for r := range so.runs {
		if r.t != t {
			continue
		}

		for i, e := range r.entries {
			if !r.reported[i] {
				so.held[e.item.Key] = r
			}
		}
	}

	// A staged tenant stays in staging, cancelled, until its Rebuild returns.
	delete(so.tenants, id)

	t.cancelled = true
	t.entries, t.due, t.held = nil, nil, nil
	t.stop()
	so.reserve()
}

// WaitTenant returns once every Run of t in src that was in flight at the call
// has returned, those of a cancelled t included. It returns ctx's error if ctx
// ends first, and an error for a src Register never gave.
//
// It does not wait for a Rebuild in progress: that one has returned once its
// SetTenant has.
func (s *Scheduler) WaitTenant(ctx context.Context, src SourceID, t TenantID) error {
	s.mu.Lock()

	so := s.source(src)
	if so == nil {
		s.mu.Unlock()

		return fmt.Errorf("workqueue: WaitTenant: no source %d", src)
	}

	var gone []chan struct{}

	for r := range so.runs {
		if r.t.id == t {
			gone = append(gone, r.gone)
		}
	}
	s.mu.Unlock()

	for _, ch := range gone {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}
