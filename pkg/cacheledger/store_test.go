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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// storeUnderTest pairs a Store with a way to move its clock forward.
type storeUnderTest struct {
	store   Store
	advance func(time.Duration)
}

func storesUnderTest(t *testing.T) map[string]func() storeUnderTest {
	t.Helper()
	return map[string]func() storeUnderTest{
		"memory": func() storeUnderTest {
			now := time.Unix(1_000_000, 0)
			var mu sync.Mutex
			s := NewMemoryStore()
			s.now = func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return now
			}
			return storeUnderTest{store: s, advance: func(d time.Duration) {
				mu.Lock()
				defer mu.Unlock()
				now = now.Add(d)
			}}
		},
		"redis": func() storeUnderTest {
			mr := miniredis.RunT(t)
			s, err := NewRedisStore("redis://" + mr.Addr())
			if err != nil {
				t.Fatalf("NewRedisStore: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return storeUnderTest{store: s, advance: mr.FastForward}
		},
	}
}

func matchAndTouch(t *testing.T, s Store, tenant string, hashes []uint64, ttl time.Duration) int {
	t.Helper()
	m, err := s.MatchAndTouch(context.Background(), tenant, hashes, ttl)
	if err != nil {
		t.Fatalf("MatchAndTouch: %v", err)
	}
	return m.Blocks
}

func TestStoreMatchesLeadingRetainedPrefix(t *testing.T) {
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			s := newStore().store
			if got := matchAndTouch(t, s, "a", []uint64{1, 2, 3}, time.Minute); got != 0 {
				t.Fatalf("first request matched %d, want 0", got)
			}
			if got := matchAndTouch(t, s, "a", []uint64{1, 2, 3, 4}, time.Minute); got != 3 {
				t.Fatalf("extended prompt matched %d, want 3", got)
			}
			if got := matchAndTouch(t, s, "a", []uint64{1, 2, 9, 4}, time.Minute); got != 2 {
				t.Fatalf("divergent prompt matched %d, want 2: a retained hash after the first miss must not count", got)
			}
			if got := matchAndTouch(t, s, "a", []uint64{7, 1, 2}, time.Minute); got != 0 {
				t.Fatalf("prompt missing its first block matched %d, want 0", got)
			}
		})
	}
}

func TestStoreIsolatesTenants(t *testing.T) {
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			s := newStore().store
			matchAndTouch(t, s, "a", []uint64{1, 2}, time.Minute)
			if got := matchAndTouch(t, s, "b", []uint64{1, 2}, time.Minute); got != 0 {
				t.Fatalf("tenant b matched %d of tenant a's blocks, want 0", got)
			}
		})
	}
}

func TestStoreExpiresAndRefreshes(t *testing.T) {
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			sut := newStore()
			s := sut.store
			matchAndTouch(t, s, "a", []uint64{1, 2}, time.Minute)

			sut.advance(50 * time.Second)
			// A hit refreshes the TTL, so the prefix outlives its first minute.
			if got := matchAndTouch(t, s, "a", []uint64{1, 2}, time.Minute); got != 2 {
				t.Fatalf("matched %d before expiry, want 2", got)
			}
			sut.advance(50 * time.Second)
			if got := matchAndTouch(t, s, "a", []uint64{1, 2}, time.Minute); got != 2 {
				t.Fatalf("matched %d after a refresh, want 2", got)
			}

			sut.advance(61 * time.Second)
			if got := matchAndTouch(t, s, "a", []uint64{1, 2}, time.Minute); got != 0 {
				t.Fatalf("matched %d after expiry, want 0", got)
			}
		})
	}
}

func TestStoreNeverShortensRetention(t *testing.T) {
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			sut := newStore()
			matchAndTouch(t, sut.store, "a", []uint64{1}, time.Hour)
			matchAndTouch(t, sut.store, "a", []uint64{1}, time.Minute)
			sut.advance(2 * time.Minute)
			if got := matchAndTouch(t, sut.store, "a", []uint64{1}, time.Minute); got != 1 {
				t.Fatalf("matched %d, want 1: a 1m request cut short a 1h retention", got)
			}
		})
	}
}

func matchBreakpoints(t *testing.T, s Store, hashes []uint64, bps ...Breakpoint) int {
	t.Helper()
	m, err := s.MatchBreakpoints(context.Background(), "a", hashes, bps)
	if err != nil {
		t.Fatalf("MatchBreakpoints: %v", err)
	}
	return m.Blocks
}

func TestStoreMatchesOnlyMarkedBreakpoints(t *testing.T) {
	bp := func(blocks int) Breakpoint { return Breakpoint{Blocks: blocks, TTL: time.Minute} }
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			s := newStore().store
			if got := matchBreakpoints(t, s, []uint64{1, 2, 3, 4}, bp(4)); got != 0 {
				t.Fatalf("first request matched %d, want 0", got)
			}
			if got := matchBreakpoints(t, s, []uint64{1, 2, 3, 4, 5, 6}, bp(6)); got != 4 {
				t.Fatalf("extended prompt matched %d, want the 4 blocks of the earlier breakpoint", got)
			}
			if got := matchBreakpoints(t, s, []uint64{1, 2, 9}, bp(3)); got != 0 {
				t.Fatalf("divergent prompt matched %d, want 0: no earlier request marked a breakpoint after block 2", got)
			}
			if got := matchBreakpoints(t, s, []uint64{1, 2, 7}, bp(2), bp(3)); got != 0 {
				t.Fatalf("matched %d, want 0", got)
			}
			if got := matchBreakpoints(t, s, []uint64{1, 2, 8}, bp(3)); got != 2 {
				t.Fatalf("matched %d, want the 2 blocks an earlier request marked", got)
			}
			// A prefix the ledger recorded under implicit caching carries no marker.
			matchAndTouch(t, s, "a", []uint64{20, 21}, time.Minute)
			if got := matchBreakpoints(t, s, []uint64{20, 21, 22}, bp(3)); got != 0 {
				t.Fatalf("matched %d, want 0: an implicit write is not a breakpoint", got)
			}
		})
	}
}

func TestStoreKeepsEachBreakpointForItsOwnTTL(t *testing.T) {
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			sut := newStore()
			matchBreakpoints(t, sut.store, []uint64{1, 2}, Breakpoint{Blocks: 1, TTL: time.Hour}, Breakpoint{Blocks: 2, TTL: 5 * time.Minute})
			sut.advance(10 * time.Minute)
			if got := matchBreakpoints(t, sut.store, []uint64{1, 2}, Breakpoint{Blocks: 2, TTL: 5 * time.Minute}); got != 1 {
				t.Fatalf("matched %d, want 1: the 1h breakpoint outlives the 5m one", got)
			}
		})
	}
}

func TestStoreReportsTheRemainingTTLOfAHit(t *testing.T) {
	for name, newStore := range storesUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			sut := newStore()
			matchAndTouch(t, sut.store, "a", []uint64{1, 2}, time.Minute)
			sut.advance(20 * time.Second)
			m, err := sut.store.MatchAndTouch(context.Background(), "a", []uint64{1, 2, 3}, time.Minute)
			if err != nil {
				t.Fatalf("MatchAndTouch: %v", err)
			}
			if m.Blocks != 2 || m.Remaining != 40*time.Second {
				t.Errorf("match = %+v, want 2 blocks with 40s left", m)
			}

			matchBreakpoints(t, sut.store, []uint64{5, 6}, Breakpoint{Blocks: 2, TTL: time.Hour})
			sut.advance(10 * time.Minute)
			m, err = sut.store.MatchBreakpoints(context.Background(), "a", []uint64{5, 6, 7}, []Breakpoint{{Blocks: 3, TTL: time.Hour}})
			if err != nil {
				t.Fatalf("MatchBreakpoints: %v", err)
			}
			if m.Blocks != 2 || m.Remaining != 50*time.Minute {
				t.Errorf("breakpoint match = %+v, want 2 blocks with 50m left", m)
			}
		})
	}
}

func TestBlockTTLs(t *testing.T) {
	got := blockTTLs(4, []Breakpoint{{Blocks: 1, TTL: time.Hour}, {Blocks: 3, TTL: time.Minute}})
	want := []time.Duration{time.Hour, time.Minute, time.Minute, 0}
	if !slices.Equal(got, want) {
		t.Errorf("blockTTLs = %v, want %v", got, want)
	}
}

func TestMemoryStoreSweepDropsExpiredEntries(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	s := NewMemoryStore()
	s.now = func() time.Time { return now }
	matchAndTouch(t, s, "a", []uint64{1, 2}, time.Minute)
	matchAndTouch(t, s, "b", []uint64{3}, time.Hour)

	now = now.Add(2 * time.Minute)
	s.sweep()

	if sh := s.shard("a"); len(sh.tenants["a"]) != 0 {
		t.Errorf("tenant a kept %d expired entries", len(sh.tenants["a"]))
	}
	if sh := s.shard("b"); len(sh.tenants["b"]) != 1 {
		t.Errorf("tenant b has %d entries, want its 1 live entry", len(sh.tenants["b"]))
	}
}

func TestRedisKeyDoesNotCollideAcrossTenants(t *testing.T) {
	if redisKey("a", 1) == redisKey("a}:0000000000000000", 1) {
		t.Fatal("distinct tenants produced the same key")
	}
}

func TestMemoryStoreMaxEntriesEvictsTheLeastRecentlyUsed(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	s.SetMaxEntries(3)
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	touch := func(hashes ...uint64) Match {
		t.Helper()
		m, err := s.MatchAndTouch(ctx, "t", hashes, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	held := func(h uint64) bool {
		_, ok := s.shard("t").tenants["t"][h]
		return ok
	}

	touch(1)
	now = now.Add(time.Second)
	touch(2)
	now = now.Add(time.Second)
	touch(3)
	now = now.Add(time.Second)
	touch(1) // 1 is now the most recently used; 2 the least
	now = now.Add(time.Second)
	touch(4)

	if blocks, _ := s.size(); blocks != 3 {
		t.Fatalf("held %d entries, want the bound of 3", blocks)
	}
	if held(2) || !held(1) || !held(3) || !held(4) {
		t.Errorf("held 1:%v 2:%v 3:%v 4:%v, want 2 evicted", held(1), held(2), held(3), held(4))
	}
	if got := s.budget.evicted.Load(); got != 1 {
		t.Errorf("evicted %d, want 1", got)
	}

	// A prompt longer than the bound keeps its last blocks: each evicts an older one.
	now = now.Add(time.Second)
	touch(10, 11, 12, 13, 14)
	if got := s.budget.held.Load(); got != 3 {
		t.Errorf("held %d after a long prompt, want 3", got)
	}
	if got := s.budget.dropped.Load(); got != 0 {
		t.Errorf("dropped %d, want 0 while there is something to evict", got)
	}

	// Expired entries are swept and free the budget.
	now = now.Add(2 * time.Minute)
	s.sweep()
	if got := s.budget.held.Load(); got != 0 {
		t.Fatalf("held %d after the sweep, want 0", got)
	}
}

// A hash evicted from the middle of a retained prefix cuts the next match at
// the hole, and that request records the hole again, so the one after it
// matches the whole prefix.
func TestMemoryStoreHealsAHoleInAPrefix(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	prompt := []uint64{1, 2, 3, 4, 5}
	if _, err := s.MatchAndTouch(ctx, "t", prompt, time.Minute); err != nil {
		t.Fatal(err)
	}
	delete(s.shard("t").tenants["t"], 3)

	for _, want := range []int{2, 5} {
		m, err := s.MatchAndTouch(ctx, "t", prompt, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if m.Blocks != want {
			t.Fatalf("matched %d blocks, want %d", m.Blocks, want)
		}
	}
}
