package access

import (
	"context"
	"sync"
	"time"
)

// Fixed is a provisioned, read-only binding for isolated tests. It cannot
// provision accounts, permanently revoke devices or change ownership.
type Fixed struct {
	mu        sync.RWMutex
	accounts  map[string]Binding
	devices   map[string]map[string]bool
	instances map[string]Binding
}
type Fixture struct {
	Binding
	Devices []string `json:"devices"`
}

func NewFixed(rows []Fixture) (*Fixed, error) {
	f := &Fixed{accounts: make(map[string]Binding), instances: make(map[string]Binding), devices: make(map[string]map[string]bool)}
	for _, row := range rows {
		if !Name(row.Account) || !Instance(row.Instance) || row.Generation == 0 || len(row.Devices) == 0 || f.accounts[row.Account].Account != "" || f.instances[row.Instance].Account != "" {
			return nil, ErrConflict
		}
		f.accounts[row.Account] = row.Binding
		f.instances[row.Instance] = row.Binding
		f.devices[row.Account] = make(map[string]bool)
		for _, d := range row.Devices {
			if !Name(d) || f.devices[row.Account][d] {
				return nil, ErrDenied
			}
			f.devices[row.Account][d] = true
		}
	}
	return f, nil
}
func (f *Fixed) Check(_ context.Context, p Person) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if p.Epoch != 1 || time.Now().After(p.Expires) || !f.devices[p.Account][p.Device] {
		return ErrDenied
	}
	return nil
}
func (f *Fixed) Owner(_ context.Context, x string) (Binding, error) {
	if b, ok := f.instances[x]; ok {
		return b, nil
	}
	return Binding{}, ErrDenied
}
func (f *Fixed) Bound(_ context.Context, a string) (Binding, error) {
	if b, ok := f.accounts[a]; ok {
		return b, nil
	}
	return Binding{}, ErrDenied
}
func (*Fixed) Pair(context.Context, Person, string) (Binding, error) { return Binding{}, ErrDenied }
func (*Fixed) Unbind(context.Context, Person, uint64) error          { return ErrDenied }
func (f *Fixed) Revoke(ctx context.Context, p Person, d string) error {
	if f.Check(ctx, p) != nil {
		return ErrDenied
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.devices[p.Account][d] {
		return ErrConflict
	}
	delete(f.devices[p.Account], d)
	return nil
}
