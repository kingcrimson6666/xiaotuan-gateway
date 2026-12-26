package pipe

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
)

type bucket struct {
	sync.RWMutex
	links map[string]*Link
}
type Registry struct {
	seed  maphash.Seed
	table [64]bucket
	count atomic.Int64
}

func NewRegistry() *Registry {
	r := &Registry{seed: maphash.MakeSeed()}
	for i := range r.table {
		r.table[i].links = make(map[string]*Link)
	}
	return r
}
func (r *Registry) shard(k string) *bucket {
	return &r.table[maphash.String(r.seed, k)%uint64(len(r.table))]
}
func (r *Registry) Get(k string) *Link {
	b := r.shard(k)
	b.RLock()
	l := b.links[k]
	b.RUnlock()
	return l
}
func (r *Registry) Count() int64 { return r.count.Load() }

// Count only current registrations. Replaced or disconnected links cannot
// leave a permanently open gauge. No per-account labels are exported.
func (r *Registry) CircuitCounts() (tripped, probing int) {
	for i := range r.table {
		b := &r.table[i]
		b.RLock()
		for _, l := range b.links {
			for _, c := range [...]*Circuit{&l.ProductHTTP, &l.NativeHTTP, &l.NativeSocket, &l.EventsSocket} {
				open, probe := c.state()
				if open {
					tripped++
				}
				if probe {
					probing++
				}
			}
		}
		b.RUnlock()
	}
	return tripped, probing
}
func (r *Registry) Put(l *Link) {
	b := r.shard(l.Account)
	b.Lock()
	old := b.links[l.Account]
	b.links[l.Account] = l
	if old == nil {
		r.count.Add(1)
	}
	b.Unlock()
	if old != nil && old != l {
		old.Stop()
	}
}
func (r *Registry) Remove(l *Link) {
	b := r.shard(l.Account)
	b.Lock()
	if b.links[l.Account] == l {
		delete(b.links, l.Account)
		r.count.Add(-1)
	}
	b.Unlock()
	l.Stop()
}
