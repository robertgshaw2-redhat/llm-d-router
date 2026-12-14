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

// Package cacheledger records the prompt prefixes each tenant sent within a
// retention window, so prompt-cache hits can be billed against the retention
// the provider promised rather than the hits an engine realized.
package cacheledger

import (
	"context"
	"time"
)

// Store holds per-tenant block hashes with an expiry.
type Store interface {
	// MatchAndTouch matches the leading hashes the tenant recorded that have
	// not expired, then records every hash with expiry now+ttl. The match
	// reflects the state before this call's writes. Concurrent calls for one
	// tenant must not interleave between the match and the writes.
	MatchAndTouch(ctx context.Context, tenant string, hashes []uint64, ttl time.Duration) (Match, error)

	// MatchBreakpoints serves a request that caches only at the positions its
	// client marked, as the Anthropic Messages API does. It matches the largest
	// k such that the first k hashes are live and a request before this one
	// marked a breakpoint after hash k-1, or zero. It then extends each hash to
	// the longest TTL of the breakpoints at or after it, and records a marker
	// at every breakpoint and at the matched position. bps are sorted by Blocks,
	// each in [1, len(hashes)], and the last covers every hash. The match
	// reflects the state before this call's writes, and the two are atomic per
	// tenant.
	MatchBreakpoints(ctx context.Context, tenant string, hashes []uint64, bps []Breakpoint) (Match, error)
}

// Match is what a Store found for a request.
type Match struct {
	// Blocks is how many leading hashes matched.
	Blocks int
	// Remaining is how long the entry the match ended on had left before this
	// call refreshed it: the last matched hash, or the matched breakpoint
	// marker. Zero when nothing matched. It measures how close hits come to
	// expiring.
	Remaining time.Duration
}

// Breakpoint is a prompt position a client asked to be cached.
type Breakpoint struct {
	// Blocks is how many leading hashes the cached prefix covers.
	Blocks int
	TTL    time.Duration
}

// blockTTLs returns, for each of n hashes, the longest TTL among the
// breakpoints at or after it. A breakpoint's marker is only usable while
// every hash before it is live, so each hash lives as long as the longest
// breakpoint it supports.
func blockTTLs(n int, bps []Breakpoint) []time.Duration {
	ttls := make([]time.Duration, n)
	j := len(bps) - 1
	var longest time.Duration
	for i := n - 1; i >= 0; i-- {
		for j >= 0 && bps[j].Blocks > i {
			longest = max(longest, bps[j].TTL)
			j--
		}
		ttls[i] = longest
	}
	return ttls
}
