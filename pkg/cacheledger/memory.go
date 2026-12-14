/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cacheledger

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/client_golang/prometheus"
)

// memoryShards spreads tenants over independent locks so one busy tenant does
// not serialize the others.
const memoryShards = 64

// MemoryStore is a Store held in process memory. Its state is lost on restart
// and is not shared between replicas, so it suits a single replica or tests.
type MemoryStore struct {
	shards [memoryShards]memoryShard
	now    func() time.Time
	budget *entryBudget
}

// SetMaxEntries bounds the block hashes and breakpoint markers the store
// holds; zero or less removes the bound. Call it before the store is used.
func (s *MemoryStore) SetMaxEntries(n int64) {
	s.budget.max = max(n, 0)
}

// entryBudget bounds the entries a MemoryStore holds, block hashes and
// breakpoint markers together, so a burst of unique prompts cannot grow the
// process past its memory limit. A new entry past the bound is not recorded:
// the ledger then under-reports a later hit on it, which fails open, instead
// of running out of memory. Refreshing an entry already held is always
// allowed.
type entryBudget struct {
	max     int64 // zero: unbounded
	held    atomic.Int64
	dropped atomic.Int64
}

func (b *entryBudget) take() bool {
	if b.held.Add(1) > b.max && b.max > 0 {
		b.held.Add(-1)
		b.dropped.Add(1)
		return false
	}
	return true
}

type memoryShard struct {
	mu     sync.Mutex
	budget *entryBudget
	// tenants maps tenant to block hash to expiry.
	tenants map[string]map[uint64]time.Time
	// breakpoints maps tenant to the hash a breakpoint ends on to the
	// breakpoint's expiry.
	breakpoints map[string]map[uint64]time.Time
}

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	s := &MemoryStore{now: time.Now, budget: &entryBudget{}}
	for i := range s.shards {
		s.shards[i].budget = s.budget
		s.shards[i].tenants = make(map[string]map[uint64]time.Time)
		s.shards[i].breakpoints = make(map[string]map[uint64]time.Time)
	}
	return s
}

func (s *MemoryStore) shard(tenant string) *memoryShard {
	return &s.shards[xxhash.Sum64String(tenant)%memoryShards]
}

// MatchAndTouch implements Store.
func (s *MemoryStore) MatchAndTouch(_ context.Context, tenant string, hashes []uint64, ttl time.Duration) (Match, error) {
	sh := s.shard(tenant)
	now := s.now()

	sh.mu.Lock()
	defer sh.mu.Unlock()
	matched := sh.leading(tenant, hashes, now)
	sh.extend(tenant, hashes, now.Add(ttl))
	return matched, nil
}

// MatchBreakpoints implements Store.
func (s *MemoryStore) MatchBreakpoints(_ context.Context, tenant string, hashes []uint64, bps []Breakpoint) (Match, error) {
	sh := s.shard(tenant)
	now := s.now()
	ttls := blockTTLs(len(hashes), bps)

	sh.mu.Lock()
	defer sh.mu.Unlock()
	markers := sh.breakpoints[tenant]
	var matched Match
	for k := sh.leading(tenant, hashes, now).Blocks; k > 0; k-- {
		if exp, found := markers[hashes[k-1]]; found && exp.After(now) {
			matched = Match{Blocks: k, Remaining: exp.Sub(now)}
			break
		}
	}

	for i, h := range hashes {
		sh.extend(tenant, []uint64{h}, now.Add(ttls[i]))
	}
	if markers == nil {
		markers = make(map[uint64]time.Time, len(bps))
		sh.breakpoints[tenant] = markers
	}
	mark := func(blocks int) {
		h, expiry := hashes[blocks-1], now.Add(ttls[blocks-1])
		exp, found := markers[h]
		if !found && !sh.budget.take() {
			return
		}
		if !found || exp.Before(expiry) {
			markers[h] = expiry
		}
	}
	for _, bp := range bps {
		mark(bp.Blocks)
	}
	if matched.Blocks > 0 {
		mark(matched.Blocks)
	}
	return matched, nil
}

// leading matches the leading hashes the tenant holds unexpired.
func (s *MemoryStore) leading(tenant string, hashes []uint64) Match {
	sh := s.shard(tenant)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.leading(tenant, hashes, s.now())
}

// extend sets each hash's expiry to at least expiry.
func (s *MemoryStore) extend(tenant string, hashes []uint64, expiry time.Time) {
	sh := s.shard(tenant)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.extend(tenant, hashes, expiry)
}

func (sh *memoryShard) leading(tenant string, hashes []uint64, now time.Time) Match {
	entries := sh.tenants[tenant]
	var m Match
	for _, h := range hashes {
		exp, found := entries[h]
		if !found || !exp.After(now) {
			break
		}
		m = Match{Blocks: m.Blocks + 1, Remaining: exp.Sub(now)}
	}
	return m
}

// extend only ever lengthens an entry's life: a request asking for a shorter
// retention must not cut short a longer one already promised.
func (sh *memoryShard) extend(tenant string, hashes []uint64, expiry time.Time) {
	entries, ok := sh.tenants[tenant]
	if !ok {
		entries = make(map[uint64]time.Time, len(hashes))
		sh.tenants[tenant] = entries
	}
	for _, h := range hashes {
		exp, found := entries[h]
		if !found && !sh.budget.take() {
			continue
		}
		if !found || exp.Before(expiry) {
			entries[h] = expiry
		}
	}
}

// size returns how many block hashes and breakpoint markers the store holds,
// including expired ones not yet swept.
func (s *MemoryStore) size() (blocks, markers int) {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for _, entries := range sh.tenants {
			blocks += len(entries)
		}
		for _, entries := range sh.breakpoints {
			markers += len(entries)
		}
		sh.mu.Unlock()
	}
	return blocks, markers
}

// RegisterMetrics registers gauges of the store's size on reg.
func (s *MemoryStore) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "llm_d_cache_ledger_memory_entries",
			Help: "Block hashes held by the in-memory store, including expired ones not yet swept.",
		}, func() float64 {
			blocks, _ := s.size()
			return float64(blocks)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "llm_d_cache_ledger_memory_breakpoints",
			Help: "Breakpoint markers held by the in-memory store, including expired ones not yet swept.",
		}, func() float64 {
			_, markers := s.size()
			return float64(markers)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "llm_d_cache_ledger_memory_max_entries",
			Help: "Bound on the block hashes and breakpoint markers the in-memory store holds (--max-entries); 0 is unbounded.",
		}, func() float64 {
			return float64(s.budget.max)
		}),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "llm_d_cache_ledger_memory_dropped_entries_total",
			Help: "New entries the in-memory store did not record because it held --max-entries. Each can turn a later hit into a reported miss.",
		}, func() float64 {
			return float64(s.budget.dropped.Load())
		}),
	)
}

// Run removes expired entries every interval until ctx is done. Lookups
// already ignore expired entries; this only bounds memory.
func (s *MemoryStore) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweep()
		}
	}
}

func (s *MemoryStore) sweep() {
	now := s.now()
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		swept := sweepExpired(sh.tenants, now) + sweepExpired(sh.breakpoints, now)
		sh.mu.Unlock()
		s.budget.held.Add(-swept)
	}
}

func sweepExpired(tenants map[string]map[uint64]time.Time, now time.Time) int64 {
	var swept int64
	for tenant, entries := range tenants {
		for h, exp := range entries {
			if !exp.After(now) {
				delete(entries, h)
				swept++
			}
		}
		if len(entries) == 0 {
			delete(tenants, tenant)
		}
	}
	return swept
}
