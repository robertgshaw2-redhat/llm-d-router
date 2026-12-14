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
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// redisKeyPrefix namespaces ledger keys in a shared Redis.
const redisKeyPrefix = "llm-d:cache-ledger:"

// matchAndTouchScript runs the match and the writes in one script, so
// concurrent requests sharing a prefix are serialized by Redis. A write only
// ever extends a key's TTL: a request asking for a shorter retention must not
// cut short a longer one already promised.
// KEYS are the block keys in prompt order; ARGV[1] is the TTL in milliseconds.
// It returns the match and the last matched key's remaining TTL in
// milliseconds.
//
//nolint:dupword // Each Lua "end" closes its own nested block.
var matchAndTouchScript = redis.NewScript(`
local ttl = tonumber(ARGV[1])
local matched = 0
local last = 0
local contiguous = true
for _, key in ipairs(KEYS) do
	local remaining = redis.call("PTTL", key)
	if contiguous then
		if remaining > 0 then
			matched = matched + 1
			last = remaining
		else
			contiguous = false
		end
	end
	if remaining < ttl then
		redis.call("SET", key, "1", "PX", ttl)
	end
end
return {matched, last}
`)

// matchBreakpointsScript implements Store.MatchBreakpoints. KEYS are the n
// block keys in prompt order followed by the n breakpoint-marker keys of the
// same hashes. ARGV[1] is n, then one (blocks, ttl in milliseconds) pair per
// breakpoint, sorted by blocks. It returns the match and the matched
// marker's remaining TTL in milliseconds.
//
//nolint:dupword // Each Lua "end" closes its own nested block.
var matchBreakpointsScript = redis.NewScript(`
local n = tonumber(ARGV[1])
local leading = 0
while leading < n and redis.call("PTTL", KEYS[leading + 1]) > 0 do
	leading = leading + 1
end
local matched = 0
local remaining = 0
for k = leading, 1, -1 do
	local pttl = redis.call("PTTL", KEYS[n + k])
	if pttl > 0 then
		matched = k
		remaining = pttl
		break
	end
end

local ttls = {}
local j = #ARGV - 1
local longest = 0
for i = n, 1, -1 do
	while j >= 2 and tonumber(ARGV[j]) >= i do
		longest = math.max(longest, tonumber(ARGV[j + 1]))
		j = j - 2
	end
	ttls[i] = longest
end

local function extend(key, ttl)
	if redis.call("PTTL", key) < ttl then
		redis.call("SET", key, "1", "PX", ttl)
	end
end
for i = 1, n do
	extend(KEYS[i], ttls[i])
end
for j = 2, #ARGV, 2 do
	local blocks = tonumber(ARGV[j])
	extend(KEYS[n + blocks], ttls[blocks])
end
if matched > 0 then
	extend(KEYS[n + matched], ttls[matched])
end
return {matched, remaining}
`)

// touchScript extends each key's TTL to at least the matching ARGV entry, in
// milliseconds, creating the key if it is gone.
//
//nolint:dupword // Each Lua "end" closes its own nested block.
var touchScript = redis.NewScript(`
for i, key in ipairs(KEYS) do
	local ttl = tonumber(ARGV[i])
	if redis.call("PTTL", key) < ttl then
		redis.call("SET", key, "1", "PX", ttl)
	end
end
return 0
`)

// RedisStore is a Store backed by Redis, shared by every ledger replica that
// points at the same Redis. Entry expiry uses Redis key TTLs.
type RedisStore struct {
	rdb *redis.Client
}

// NewRedisStore connects to the Redis at url, for example redis://redis:6379/0.
func NewRedisStore(url string) (*RedisStore, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("invalid redis url: %w", err)
	}
	return &RedisStore{rdb: redis.NewClient(opts)}, nil
}

// Ping checks that Redis is reachable.
func (s *RedisStore) Ping(ctx context.Context) error {
	return s.rdb.Ping(ctx).Err()
}

// Close releases the Redis connections.
func (s *RedisStore) Close() error {
	return s.rdb.Close()
}

// MatchAndTouch implements Store.
func (s *RedisStore) MatchAndTouch(ctx context.Context, tenant string, hashes []uint64, ttl time.Duration) (Match, error) {
	if len(hashes) == 0 {
		return Match{}, nil
	}
	keys := make([]string, len(hashes))
	for i, h := range hashes {
		keys[i] = redisKey(tenant, h)
	}
	m, err := scriptMatch(matchAndTouchScript.Run(ctx, s.rdb, keys, ttl.Milliseconds()))
	if err != nil {
		return Match{}, fmt.Errorf("cache ledger match-and-touch: %w", err)
	}
	return m, nil
}

// scriptMatch reads a script's {blocks, remaining milliseconds} reply.
func scriptMatch(cmd *redis.Cmd) (Match, error) {
	reply, err := cmd.Int64Slice()
	if err != nil {
		return Match{}, err
	}
	if len(reply) != 2 {
		return Match{}, fmt.Errorf("script returned %d values, want 2", len(reply))
	}
	return Match{Blocks: int(reply[0]), Remaining: time.Duration(reply[1]) * time.Millisecond}, nil
}

// MatchBreakpoints implements Store.
func (s *RedisStore) MatchBreakpoints(ctx context.Context, tenant string, hashes []uint64, bps []Breakpoint) (Match, error) {
	if len(hashes) == 0 {
		return Match{}, nil
	}
	keys := make([]string, 2*len(hashes))
	for i, h := range hashes {
		keys[i] = redisKey(tenant, h)
		keys[len(hashes)+i] = redisBreakpointKey(tenant, h)
	}
	args := make([]any, 0, 1+2*len(bps))
	args = append(args, len(hashes))
	for _, bp := range bps {
		args = append(args, bp.Blocks, bp.TTL.Milliseconds())
	}
	m, err := scriptMatch(matchBreakpointsScript.Run(ctx, s.rdb, keys, args...))
	if err != nil {
		return Match{}, fmt.Errorf("cache ledger match-breakpoints: %w", err)
	}
	return m, nil
}

// Touch extends the TTL of each hash to at least the given duration, without
// matching. Non-positive durations are skipped.
func (s *RedisStore) Touch(ctx context.Context, tenant string, ttls map[uint64]time.Duration) error {
	keys := make([]string, 0, len(ttls))
	args := make([]any, 0, len(ttls))
	for h, ttl := range ttls {
		if ttl.Milliseconds() <= 0 {
			continue
		}
		keys = append(keys, redisKey(tenant, h))
		args = append(args, ttl.Milliseconds())
	}
	if len(keys) == 0 {
		return nil
	}
	if err := touchScript.Run(ctx, s.rdb, keys, args...).Err(); err != nil {
		return fmt.Errorf("cache ledger touch: %w", err)
	}
	return nil
}

// RegisterMetrics registers gauges read from Redis at scrape time, and the
// client's connection-pool counters, on reg.
func (s *RedisStore) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(&redisCollector{rdb: s.rdb})
}

var (
	redisUpDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_up",
		"Whether the last scrape could read Redis's statistics.", nil, nil)
	redisKeysDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_keys",
		"Keys in the ledger's Redis database: block hashes and breakpoint markers.", nil, nil)
	redisUsedMemoryDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_used_memory_bytes",
		"Memory Redis reports in use.", nil, nil)
	redisMaxMemoryDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_maxmemory_bytes",
		"Redis's maxmemory setting; zero means no limit.", nil, nil)
	redisEvictedDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_evicted_keys_total",
		"Keys Redis evicted under memory pressure. Each was a hit the ledger owed and no longer reports.", nil, nil)
	redisExpiredDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_expired_keys_total",
		"Keys Redis removed when their TTL ran out.", nil, nil)
	redisPoolDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_pool_events_total",
		"Connection-pool events of the ledger's Redis client: hit (an idle connection was reused), miss (one was dialed), or timeout (none was free in time).",
		[]string{"event"}, nil)
	redisConnsDesc = prometheus.NewDesc("llm_d_cache_ledger_redis_pool_connections",
		"Connections in the ledger's Redis client pool, by state: idle or total.", []string{"state"}, nil)
)

// redisCollectTimeout bounds the Redis calls one scrape makes.
const redisCollectTimeout = 2 * time.Second

type redisCollector struct {
	rdb *redis.Client
}

func (c *redisCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{redisUpDesc, redisKeysDesc, redisUsedMemoryDesc, redisMaxMemoryDesc,
		redisEvictedDesc, redisExpiredDesc, redisPoolDesc, redisConnsDesc} {
		ch <- d
	}
}

func (c *redisCollector) Collect(ch chan<- prometheus.Metric) {
	pool := c.rdb.PoolStats()
	ch <- prometheus.MustNewConstMetric(redisPoolDesc, prometheus.CounterValue, float64(pool.Hits), "hit")
	ch <- prometheus.MustNewConstMetric(redisPoolDesc, prometheus.CounterValue, float64(pool.Misses), "miss")
	ch <- prometheus.MustNewConstMetric(redisPoolDesc, prometheus.CounterValue, float64(pool.Timeouts), "timeout")
	ch <- prometheus.MustNewConstMetric(redisConnsDesc, prometheus.GaugeValue, float64(pool.IdleConns), "idle")
	ch <- prometheus.MustNewConstMetric(redisConnsDesc, prometheus.GaugeValue, float64(pool.TotalConns), "total")

	ctx, cancel := context.WithTimeout(context.Background(), redisCollectTimeout)
	defer cancel()
	keys, err := c.rdb.DBSize(ctx).Result()
	if err != nil {
		ch <- prometheus.MustNewConstMetric(redisUpDesc, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(redisUpDesc, prometheus.GaugeValue, 1)
	ch <- prometheus.MustNewConstMetric(redisKeysDesc, prometheus.GaugeValue, float64(keys))

	// A Redis-compatible server may not implement INFO; the metrics it
	// carries are then left out.
	info, err := c.rdb.Info(ctx, "memory", "stats").Result()
	if err != nil {
		return
	}
	fields := parseRedisInfo(info)
	for _, m := range []struct {
		desc  *prometheus.Desc
		kind  prometheus.ValueType
		field string
	}{
		{redisUsedMemoryDesc, prometheus.GaugeValue, "used_memory"},
		{redisMaxMemoryDesc, prometheus.GaugeValue, "maxmemory"},
		{redisEvictedDesc, prometheus.CounterValue, "evicted_keys"},
		{redisExpiredDesc, prometheus.CounterValue, "expired_keys"},
	} {
		if v, ok := fields[m.field]; ok {
			ch <- prometheus.MustNewConstMetric(m.desc, m.kind, v)
		}
	}
}

// parseRedisInfo reads the numeric fields of an INFO reply.
func parseRedisInfo(info string) map[string]float64 {
	fields := make(map[string]float64)
	for line := range strings.Lines(info) {
		key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		if v, err := strconv.ParseFloat(value, 64); err == nil {
			fields[key] = v
		}
	}
	return fields
}

// redisKey places the tenant in a hash tag so every key of one tenant lands in
// one Redis Cluster slot, which a multi-key script requires. The hash has a
// fixed width, so distinct tenants cannot produce the same key.
func redisKey(tenant string, hash uint64) string {
	return redisKeyPrefix + "{" + tenant + "}:" + fmt.Sprintf("%016x", hash)
}

// redisBreakpointKey marks a breakpoint ending on hash. It shares the
// tenant's hash tag, and "bp:" cannot begin a fixed-width hex hash.
func redisBreakpointKey(tenant string, hash uint64) string {
	return redisKeyPrefix + "{" + tenant + "}:bp:" + fmt.Sprintf("%016x", hash)
}
