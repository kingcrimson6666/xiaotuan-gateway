package access

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Only scheduled WebSocket and connector checks join a cohort. Every cohort reads a new
// committed database snapshot. There is no cached authorization or extension
// of the caller's deadline. Immediate checks (admission, response, effects)
// never wait on a timer or reuse a previous decision.
const cohortLimit = 64
const collectFor = 8 * time.Millisecond

type deviceID struct{ account, device string }
type proof struct {
	deviceID
	epoch   uint64
	binding Binding
}
type cohort struct {
	ids   []deviceID
	done  chan struct{}
	valid map[proof]bool
}
type rechecks struct {
	mu                        sync.Mutex
	current                   *cohort
	groups, lookups, failures atomic.Uint64
}

func (s *MySQL) RecheckStats() (uint64, uint64, uint64) {
	return s.periodic.groups.Load(), s.periodic.lookups.Load(), s.periodic.failures.Load()
}
func (s *MySQL) Confirm(ctx context.Context, p Person, b Binding, scheduled bool) bool {
	if ctx.Err() != nil || !p.Expires.After(time.Now()) || p.Account != b.Account || b.Generation == 0 {
		return false
	}
	want := proof{deviceID{p.Account, p.Device}, p.Epoch, b}
	if !scheduled {
		var ok int
		err := s.db.QueryRowContext(ctx, `SELECT 1 FROM ag_devices d
      JOIN ag_users u ON u.account=d.account
      JOIN ag_bindings b ON b.account=d.account
      WHERE d.account=? AND d.device=? AND d.epoch=? AND d.enabled=1 AND u.enabled=1
        AND b.instance=? AND b.generation=?`, p.Account, p.Device, p.Epoch, b.Instance, b.Generation).Scan(&ok)
		return err == nil && ok == 1 && ctx.Err() == nil && p.Expires.After(time.Now())
	}
	return s.grouped(ctx, &s.periodic, want) && p.Expires.After(time.Now())
}

// ConfirmOwner validates the entire binding, including generation, even when
// a later registration uses the same account and computer.
func (s *MySQL) ConfirmOwner(ctx context.Context, b Binding) bool {
	return b.Generation != 0 && Name(b.Account) && Instance(b.Instance) && s.grouped(ctx, &s.owners, proof{deviceID{b.Account, ""}, 0, b})
}
func (s *MySQL) OwnerStats() (uint64, uint64, uint64) {
	return s.owners.groups.Load(), s.owners.lookups.Load(), s.owners.failures.Load()
}
func (s *MySQL) grouped(ctx context.Context, state *rechecks, want proof) bool {
	if ctx.Err() != nil {
		return false
	}
	state.lookups.Add(1)
	state.mu.Lock()
	group := state.current
	if group == nil {
		group = &cohort{done: make(chan struct{})}
		state.current = group
		time.AfterFunc(collectFor, func() {
			state.mu.Lock()
			if state.current != group {
				state.mu.Unlock()
				return
			}
			state.current = nil
			state.mu.Unlock()
			s.resolve(state, group)
		})
	}
	group.ids = append(group.ids, want.deviceID)
	full := len(group.ids) == cohortLimit
	if full {
		state.current = nil
	}
	state.mu.Unlock()
	if full {
		go s.resolve(state, group)
	}
	select {
	case <-ctx.Done():
		return false
	case <-group.done:
		return ctx.Err() == nil && group.valid[want]
	}
}

func (s *MySQL) resolve(state *rechecks, g *cohort) {
	defer close(g.done)
	state.groups.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 1800*time.Millisecond)
	defer cancel()
	seen := make(map[deviceID]struct{}, len(g.ids))
	args := make([]any, 0, len(g.ids)*2)
	for _, id := range g.ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		args = append(args, id.account)
		if state == &s.periodic {
			args = append(args, id.device)
		}
	}
	// Placeholder count is bounded, all values stay in SQL parameters.
	q := `SELECT d.account,d.device,d.epoch,b.instance,b.generation
      FROM ag_devices d JOIN ag_users u ON u.account=d.account
      JOIN ag_bindings b ON b.account=d.account
      WHERE d.enabled=1 AND u.enabled=1 AND (d.account,d.device) IN (` + strings.Repeat("(?,?),", len(seen)-1) + "(?,?))"
	if state == &s.owners {
		q = `SELECT b.account,'',0,b.instance,b.generation FROM ag_bindings b
 JOIN ag_users u ON u.account=b.account
 WHERE u.enabled=1 AND b.account IN (` + strings.Repeat("?,", len(seen)-1) + "?)"
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		state.failures.Add(1)
		return
	}
	defer rows.Close()
	valid := make(map[proof]bool, len(seen))
	for rows.Next() {
		var p proof
		if rows.Scan(&p.account, &p.device, &p.epoch, &p.binding.Instance, &p.binding.Generation) != nil {
			state.failures.Add(1)
			return
		}
		p.binding.Account = p.account
		valid[p] = true
	}
	if rows.Err() != nil || ctx.Err() != nil {
		state.failures.Add(1)
		return
	}
	// Publish only a complete result; close(done) synchronizes all readers.
	g.valid = valid
}
