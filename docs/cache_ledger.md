# Cache Ledger

The cache ledger bills prompt-cache hits against a retention window instead of
against the hits an engine realized. A prefix a tenant sent within the TTL is
reported as cached whether or not any engine still holds its KV blocks.

The ledger is a standalone gRPC service (`cmd/cache-ledger`). The coordinator's
`cache-ledger` pipeline step calls it once per request and writes the answer
into `cached_tokens` in the usage block the client receives.

## Motivation

Engines report realized hits: the prompt tokens whose KV blocks were still
resident on the pod that served the request. That number depends on decisions
the client cannot see or influence:

- which pod the router picked,
- what that pod evicted under memory pressure,
- whether a prefill/decode handoff happened.

Two requests with an identical prefix, sent a minute apart, can be billed
differently. Under realized-hit billing, a provider that improves routing or
adds KV offload earns less, because every extra hit is a discount.

Retention-based billing fixes the price at the time the client sends the
request: if the tenant sent this prefix within the TTL, it is billed as cached.
Realized hits remain an operational metric, and the gap between the two is the
cost of routing and eviction misses, which the provider absorbs.

## Goals and non-goals

Goals:

- Answer "how many leading prompt tokens did this tenant send within the TTL"
  in about a millisecond per request.
- Keep tenants isolated: one tenant's prompts never produce hits for another.
- Share state across ledger replicas, and keep it across restarts.
- Keep the wire contract language-neutral, so a renderer outside this
  repository can call the ledger.

Non-goals:

- Storing prompts or KV data. The ledger holds 64-bit hashes and expiry times.
- Routing. The ledger does not influence which pod serves a request.
- Pricing. The ledger reports token counts; rates belong to the billing system.

## Architecture

```mermaid
flowchart LR
    Client -->|"x-llm-d-tenant"| GW[Gateway]
    GW --> Coord[Coordinator]

    subgraph Pipeline [Coordinator pipeline]
        direction TB
        R[render] --> L[cache-ledger]
        L --> P[prefill]
        P --> D[decode]
    end

    Coord --- Pipeline
    R <-->|"/v1/chat/completions/render"| Renderer[vLLM renderer]
    L <-->|"gRPC MatchAndTouch"| Ledger

    subgraph Ledger [cache-ledger replicas]
        direction TB
        L1[replica 1<br/>local cache]
        L2[replica 2<br/>local cache]
    end

    L1 <--> Redis[(Redis)]
    L2 <--> Redis
    P --> Workers[Prefill / decode workers]
    D --> Workers
    D -->|"usage.cached_tokens = ledger count"| Client
```

| Component | Role |
| :---- | :---- |
| `render` step | Tokenizes the request with the model's tokenizer and chat template. |
| `cache-ledger` step | Hashes the token IDs into blocks, calls the ledger, stores the result on the request context. |
| `decode` / `conditional-decode` steps | Rewrite `cached_tokens` in the response usage block with the ledger's count. |
| `cmd/cache-ledger` | Serves `MatchAndTouch` over a store: in-memory, Redis, or Redis with a local cache. |
| Redis | Holds the per-tenant block hashes shared by all ledger replicas. Expiry uses Redis key TTLs. |

## Request flow

```mermaid
sequenceDiagram
    participant C as Client
    participant Co as Coordinator
    participant Rn as Renderer
    participant Lg as Ledger
    participant Rd as Redis
    participant W as Workers

    C->>Co: POST /v1/chat/completions (x-llm-d-tenant: t1)
    Co->>Rn: render
    Rn-->>Co: token_ids, mm_hashes
    Note over Co: hash full 16-token blocks
    Co->>Lg: MatchAndTouch(t1, [h0..h137], ttl)
    Lg->>Lg: local cache: leading live blocks = k
    alt k < number of blocks
        Lg->>Rd: script over blocks k..137
        Rd-->>Lg: matched m
    end
    Lg-->>Co: matched_blocks = k + m
    Lg-)Rd: refresh TTL of blocks 0..k-1 (batched, async)
    Co->>W: prefill, then decode
    W-->>Co: response, usage.cached_tokens = engine count
    Co-->>C: response, usage.cached_tokens = matched_blocks x 16
```

If the request has no tenant header, render produced no token IDs, or the
ledger call fails or exceeds its timeout, the step leaves the count unset and
the client receives the engine's count unchanged. A ledger outage never fails
a request.

## Hashing

The ledger never sees tokens. The coordinator step hashes the rendered prompt
and sends only the hashes.

### Inputs

| Input | Source | Effect |
| :---- | :---- | :---- |
| Token IDs | `render` step output (chat template applied) | The prefix being billed. |
| Model name | request `model` field | Separates models and LoRA adapters. |
| `cache_salt` | request body, optional | Lets a client partition its own entries. |
| Media hashes | renderer `mm_hashes` plus placeholder offsets | Separates images whose placeholder tokens are identical. |
| Tenant | `x-llm-d-tenant` header | Not hashed. It is the namespace the hashes are stored under. |

### Chained block hashes

The prompt is split into blocks of `block_size` tokens (default 16). Each
block's hash covers its own tokens and the previous block's hash, so a block
hash identifies the entire prefix ending at that block. A trailing partial
block is not hashed and never billed as cached.

```
 tokens:   | t0 .. t15 | t16 .. t31 | t32 .. t47 | ... | t2192 .. t2207 | t2208 .. t2211 |
           +-----------+------------+------------+-----+----------------+----------------+
 content:      c0           c1           c2                  c137         (partial block,
                |            |            |                   |             not hashed)
                v            v            v                   v
 seed -----> [ h0 ] -----> [ h1 ] -----> [ h2 ] --> ... --> [ h137 ]

 seed   = xxh64( len(model) | model | len(salt) | salt )
 c[i]   = xxh64( le32(token) for each token in block i
                 | len(mm_hash) | mm_hash   for each media item overlapping block i )
 h[i]   = xxh64( le64(c[i]) | le64(h[i-1]) )        with h[-1] = seed
```

Two prompts that differ at token 500 share `h0 .. h30` and nothing after:

```
 prompt A:  [h0][h1] ... [h30][h31a][h32a] ...
 prompt B:  [h0][h1] ... [h30][h31b][h32b] ...
                              ^
                              first differing block: every later hash differs
```

Every client of one ledger must hash identically. The scheme is specified in the
comment on `cacheledger.BlockHashes` so that a non-Go client (for example a
Python renderer) can reproduce it.

## Matching

`MatchAndTouch(tenant, hashes, ttl)` does two things atomically per tenant:

1. **Match.** Count the hashes from the start of the list that are still within
   their TTL, stopping at the first miss. A retained hash after a miss does not
   count, because its prefix was not retained.
2. **Touch.** Extend every hash's expiry to at least `now + ttl`. Expiry only
   moves later; a request with a shorter TTL never cuts short a longer
   retention already promised.

The count reflects the state before this call's writes. This is prefix
caching: every prefix the tenant sent counts, as on OpenAI models before
GPT-5.6. Requests to the Anthropic Messages API, and by default to the OpenAI
chat completions and Responses APIs, use
[breakpoint matching](#breakpoint-matching) instead.

```
 time --->

 t=0s    t1 sends prompt P1          stored:  h0 .. h137            expire at 600s
         matched 0                   billed cached_tokens = 0

 t=30s   t1 sends P2 (same system    stored:  h0 .. h136            refreshed to 630s
         prompt, new question)                h137' (new)           expires at 630s
         matched 137                 billed cached_tokens = 137 x 16 = 2192

 t=40s   t2 sends P2                 namespace t2 is empty
         matched 0                   billed cached_tokens = 0

 t=700s  t1 sends P2                 h0 .. h136 expired at 630s
         matched 0                   billed cached_tokens = 0
```

### Breakpoint matching

The Anthropic Messages API and current OpenAI models cache only at
breakpoints, and a later request reads only a prefix an earlier one cached at a
breakpoint. The [API compatibility](#api-compatibility) section lists where
each API puts its breakpoints. A request carrying breakpoints `(blocks, ttl)`
gets:

1. **Match.** The longest leading run of live hashes `k`, then the largest
   `j <= k` at which an earlier request marked a breakpoint. `j` is the read.
   Two prompts sharing a system prompt that neither marked read nothing, even
   though its blocks are live.
2. **Touch.** Hashes after the last breakpoint are not recorded. Each recorded
   hash lives as long as the longest breakpoint at or after it, since a marker
   is only usable while every hash before it is live. A marker is recorded at
   each breakpoint and refreshed at `j`.

```
 request 1:  [ tools | system ]^1h [ user 1 ]^5m
              h0 ............. h40  h41 ... h60
              read 0              write 1h: h0..h40   write 5m: h41..h60
              markers at h40 (1h) and h60 (5m)

 request 2:  [ tools | system ]^1h [ user 1 | asst 1 | user 2 ]^5m
              h0 ............. h40  h41 ... h60  h61 ......... h95
              live run k = 61 (h0..h60), largest marker <= k is h60
              read 61 blocks      write 5m: h61..h95
```

Markers are stored apart from the blocks, so a prefix recorded by an implicit
request is never read as a breakpoint.

## Stores

```
                   +------------------------------------------------+
  MatchAndTouch -->|  CachedStore (one per ledger replica)          |
                   |                                                |
                   |   local cache: tenant -> hash -> expiry        |
                   |   +------------------------------------------+ |
                   |   | h0 h1 h2 ... h136 | h137'  (miss)        | |
                   |   +------------------------------------------+ |
                   |     leading local hits = k     tail (k..n)     |
                   |              |                      |          |
                   |   refresh queue (async,             | sync     |
                   |   coalesced, every                  | Lua      |
                   |   flush-interval)                   | script   |
                   +--------------|----------------------|----------+
                                  v                      v
                   +------------------------------------------------+
                   |  Redis                                         |
                   |  llm-d:cache-ledger:{t1}:00ab..   PX 600000    |
                   |  llm-d:cache-ledger:{t1}:91fe..   PX 600000    |
                   |  llm-d:cache-ledger:{t2}:00ab..   PX 600000    |
                   +------------------------------------------------+
```

| Store | Flag | Properties |
| :---- | :---- | :---- |
| `MemoryStore` | `--store=memory` | One process. Sharded maps with per-shard locks. Lost on restart. |
| `RedisStore` | `--store=redis --local-cache-ttl=0` | Shared by replicas. One Lua script per call does the match and the writes. |
| `CachedStore` | `--store=redis` (default `--local-cache-ttl=1m`) | `RedisStore` with a per-replica local cache in front. |

### Redis layout

One key per (tenant, block hash), with the tenant in a hash tag:

```
llm-d:cache-ledger:{<tenant>}:<16 hex digits>
```

A breakpoint marker is a second key on the same hash,
`llm-d:cache-ledger:{<tenant>}:bp:<16 hex digits>`.

The hash tag keeps all of a tenant's keys in one Redis Cluster slot, which a
multi-key script requires. The hash has a fixed width, so two tenants cannot
produce the same key. Values are a constant; the information is in the key and
its TTL. Redis must run with `maxmemory-policy noeviction`, because an evicted
key is a hit the ledger owes and no longer reports.

### Local cache

A replica answers hits on blocks it recorded itself without calling Redis.
Expiry only moves later, so a block this replica knows is live stays live at
least until the local expiry.

- **Leading local hits** are answered from memory. Their TTL refresh is queued
  and written to Redis in batches every `--flush-interval` (default 200ms),
  coalesced across requests.
- **The tail** after the first local miss goes to Redis synchronously, since
  another replica may have recorded those blocks.
- **`--local-cache-ttl`** caps how long a block stays in the local cache, which
  bounds memory. A shorter value only sends more lookups to Redis.

Other replicas see a refresh up to one flush interval late, and refreshes queued
when a replica crashes are lost. Either can only cause another replica to
under-report a hit near the end of a TTL.

Breakpoint matching does not use the local cache: markers live only in Redis, so
every Messages request with a breakpoint goes to Redis.

## API

```protobuf
service CacheLedger {
  rpc MatchAndTouch(MatchAndTouchRequest) returns (MatchAndTouchResponse);
}

message MatchAndTouchRequest {
  string tenant = 1;
  repeated fixed64 block_hashes = 2;     // chained, in prompt order
  uint32 ttl_seconds = 3;                // 0 selects the server default
  repeated Breakpoint breakpoints = 4;   // empty: implicit caching
}

message Breakpoint {
  uint32 blocks = 1;       // leading hashes the cached prefix covers
  uint32 ttl_seconds = 2;  // defaulted and clamped as ttl_seconds is
}

message MatchAndTouchResponse {
  uint32 matched_blocks = 1;
}
```

The server rejects an empty tenant, more than `--max-blocks` hashes, or a
breakpoint outside the hashes with `InvalidArgument`, clamps the TTL to `--max-ttl`, and returns `Unavailable` when
the store fails. It also serves the standard gRPC health service.

## Configuration

Coordinator step (`config/coordinator/coordinator.yaml`):

```yaml
steps:
  - type: render
    params:
      address: "http://renderer:8000"
  - type: cache-ledger
    params:
      address: "cache-ledger:9500"   # required
      block_size: 16                 # billing granularity in tokens
      timeout: 100ms
      min_cacheable_tokens: 1024     # shorter breakpoints and prefix hits are not cached
      # Breakpoints before the end of the prompt are located by rendering:
      render_address: "http://renderer:8000"
      render_timeout: 5s
      render_cache_size: 4096        # prefixes whose position is remembered
      # OpenAI chat completions and Responses: breakpoints (current models)
      # or prefix (models before GPT-5.6).
      openai_cache_mode: breakpoints
      # Prefix mode, and the other APIs:
      ttl: 5m                        # omitted: ledger --default-ttl
      cached_tokens_increment: 128   # hits round down to a multiple
      # Monitoring without billing:
      cache_mode: api                # prefix: every prefix on every API, ignoring breakpoints
      report_only: false             # true: metrics only, clients see the engine's counts
      tenant_header: x-llm-d-tenant
      default_tenant: ""             # tenant for requests without the header; empty skips them
  - type: prefill
  - type: decode
```

The pipeline is rejected at startup if `cache-ledger` does not follow `render`.

Ledger flags:

| Flag | Default | Meaning |
| :---- | :---- | :---- |
| `--grpc-addr` | `:9500` | gRPC listen address. |
| `--metrics-port` | `9090` | Prometheus `/metrics`; non-positive disables it. |
| `--store` | `memory` | `memory` or `redis`. |
| `--redis-url` | | For example `redis://redis:6379/0`. |
| `--default-ttl` | `5m` | TTL when a request names none. |
| `--max-ttl` | `24h` | Upper bound on a requested TTL. The default admits OpenAI's `24h` retention. |
| `--max-blocks` | `65536` | Maximum hashes in one request. |
| `--local-cache-ttl` | `1m` | Local cache lifetime with `--store=redis`; `0` disables the local cache. |
| `--flush-interval` | `200ms` | How often queued refreshes are written to Redis. |
| `--sweep-interval` | `30s` | How often expired in-process entries are dropped. |
| `--max-entries` | `0` | With `--store=memory`, the most block hashes and markers held (70-80 bytes of heap each); past it each new entry evicts the least recently used block hash (the earliest expiry of 8 sampled, as Redis approximates LRU), so the oldest prefixes stop counting instead of the process running out of memory. `0` is unbounded. |

### Monitoring only

To measure retention-based hit rates before billing on them, run one ledger
replica with `--store=memory` and set `report_only: true`: clients keep the
engine's counts, and `llm_d_coordinator_cache_ledger_read_tokens_total` over
`prompt_tokens_total` is the hit rate the ledger would bill. Without a gateway
that sets the tenant, `default_tenant` puts every request in one namespace,
which is the sharing an engine's prefix cache allows; `cache_mode: prefix`
counts every retained prefix, which is that cache with unlimited memory and a
`ttl` expiry. The coordinator image also carries the ledger binary
(`/cache-ledger`).

## Observability

Both components serve Prometheus metrics on `--metrics-port` (default 9090).
The coordinator's answer what clients are billed and how it compares with the
engine; the ledger's answer how the store behaves.

### Coordinator: `llm_d_coordinator_cache_ledger_*`

| Metric | Labels | Meaning |
| :---- | :---- | :---- |
| `requests_total` | `route`, `result` | Requests the step handled: `answered`, `rejected` (a 400), `no_tenant`, `no_tokens`, `ledger_error`. Every result but `answered` leaves the engine's counts in the response. |
| `prompt_tokens_total` | `model_name`, `route` | Prompt tokens of answered requests. |
| `read_tokens_total` | `model_name`, `route` | Cache reads reported to clients: the billed hits. |
| `write_tokens_total` | `model_name`, `route`, `ttl` | Cache writes reported to clients, by TTL (`5m`, `1h`, `30m`, `12h`). |
| `compared_tokens_total` | `model_name`, `route`, `source` | Over answered requests whose engine reported a cache count: their `prompt` tokens, the `ledger`'s reads, and the `engine`'s. |
| `hit_gap_ratio` | `route` | Per compared request, (ledger reads - engine reads) / prompt. Positive is a hit billed that the engine missed. |
| `breakpoints_total` | `route`, `result` | Breakpoints by how they were located (`end`, `remembered`, `rendered`) or dropped (`too_short`, `unlocatable`). |
| `phase_duration_seconds` | `phase` | Step latency: `locate` (breakpoint renders), `ledger` (the gRPC call), `total`. Buckets from 100us. |

The engine's count is the prefill worker's on a disaggregated request, since
the decode worker's includes the KV transferred to it, and the decode worker's
otherwise. vLLM reports it only with `--enable-prompt-tokens-details`; without
it every engine read counts as zero.

The ledger call and breakpoint renders also appear in
`llm_d_coordinator_upstream_request_total` and
`llm_d_coordinator_upstream_request_duration_seconds` as `cache-ledger` and
`cache-ledger-render`. The step's span carries
`llm_d.coordinator.cache_ledger.{result,read_tokens,write_tokens,breakpoints}`.

### Ledger: `llm_d_cache_ledger_*`

| Metric | Labels | Meaning |
| :---- | :---- | :---- |
| `requests_total` | `mode`, `result` | Calls by `mode` (`prefix`, `breakpoints`) and `result` (`ok`, `error`, `invalid`). |
| `blocks_total`, `matched_blocks_total` | `mode` | Hashes matched against the store, and those reported as cached. |
| `request_blocks` | `mode` | Hashes per call. |
| `store_duration_seconds` | `mode` | Store latency per call. Buckets from 100us. |
| `requested_ttl_seconds` | `mode` | TTL requested after defaulting and clamping: one per prefix-mode call, one per breakpoint. |
| `hit_remaining_ttl_seconds` | `mode` | On a hit, how long the entry it ended on had left. Hits near zero would be lost to a shorter TTL. |
| `local_blocks_total`, `remote_blocks_total` | | Prefix-mode hashes answered from the local cache, and looked up in Redis. |
| `local_entries`, `pending_refreshes` | | Local cache size, and refreshes queued for the next flush. |
| `flush_duration_seconds`, `flushed_entries_total`, `flush_errors_total` | | Flushes of queued refreshes to Redis. A failed batch is lost. |
| `memory_entries`, `memory_breakpoints` | | Size of the in-memory store. |
| `redis_up`, `redis_keys`, `redis_used_memory_bytes`, `redis_maxmemory_bytes` | | Read from Redis at scrape time. |
| `redis_evicted_keys_total`, `redis_expired_keys_total` | | Redis's own counters. An evicted key is a hit the ledger owed and lost; alert on any increase. |
| `redis_pool_events_total`, `redis_pool_connections` | `event`, `state` | The Redis client's connection pool. |

### Queries

```promql
# Hit rate clients are billed for, by route
sum by (route) (rate(llm_d_coordinator_cache_ledger_read_tokens_total[5m]))
  / sum by (route) (rate(llm_d_coordinator_cache_ledger_prompt_tokens_total[5m]))

# Billed vs realized hit rate over the same requests
sum by (route, source) (rate(llm_d_coordinator_cache_ledger_compared_tokens_total{source!="prompt"}[5m]))
  / ignoring(source) group_left
  sum by (route) (rate(llm_d_coordinator_cache_ledger_compared_tokens_total{source="prompt"}[5m]))

# Share of requests the ledger did not answer
1 - sum(rate(llm_d_coordinator_cache_ledger_requests_total{result="answered"}[5m]))
  / sum(rate(llm_d_coordinator_cache_ledger_requests_total[5m]))

# Write tokens by TTL
sum by (ttl) (rate(llm_d_coordinator_cache_ledger_write_tokens_total[5m]))

# Average requested TTL, and remaining TTL at a hit
sum(rate(llm_d_cache_ledger_requested_ttl_seconds_sum[5m])) / sum(rate(llm_d_cache_ledger_requested_ttl_seconds_count[5m]))
sum(rate(llm_d_cache_ledger_hit_remaining_ttl_seconds_sum[5m])) / sum(rate(llm_d_cache_ledger_hit_remaining_ttl_seconds_count[5m]))

# Local cache share of prefix-mode lookups
sum(rate(llm_d_cache_ledger_local_blocks_total[5m]))
  / (sum(rate(llm_d_cache_ledger_local_blocks_total[5m])) + sum(rate(llm_d_cache_ledger_remote_blocks_total[5m])))

# Step latency p99 by phase
histogram_quantile(0.99, sum by (le, phase) (rate(llm_d_coordinator_cache_ledger_phase_duration_seconds_bucket[5m])))

# Requests per ledger replica, which shows pick_first pinning a coordinator to one
sum by (pod) (rate(llm_d_cache_ledger_requests_total[5m]))
```

## Tokenization

The ledger bills on rendered tokens, which is what the engine can reuse.

| Request | Token IDs come from |
| :---- | :---- |
| `/v1/chat/completions`, `/v1/responses`, `/v1/messages` | The vLLM renderer, with the model's chat template. |
| `/v1/completions` with a text prompt | The vLLM renderer, without a chat template. |
| `/v1/completions` with a token array, `/inference/v1/generate` | The client, used as sent. |

- The renderer and the workers must run the same model revision, tokenizer, and
  chat template. If they differ, the billed hits no longer correspond to what
  the engine could reuse.
- A tokenizer or chat template change produces new hashes for every prompt, so
  every tenant starts from zero hits for one TTL window. The engine cache is
  invalidated by the same change.
- Chat templates that rewrite earlier turns (stripping reasoning content,
  inserting the current date) change earlier tokens, which breaks the prefix in
  the ledger and in the engine alike. Mistral-7B-Instruct-v0.3's template
  renders the system prompt inside the last user turn, so no turn is a prefix
  of the next and a conversation never reads its earlier turns.
- With `use_openai_format: true`, the render call exists only for the ledger
  and adds its latency to every request.

## API compatibility

| API | Caching | Usage fields rewritten |
| :---- | :---- | :---- |
| Anthropic Messages | Breakpoints from `cache_control` | `cache_read_input_tokens`, `cache_creation_input_tokens`, `cache_creation`, `input_tokens` |
| OpenAI Chat Completions | Breakpoints (default) or prefix | `prompt_tokens_details`: `cached_tokens`, `cache_write_tokens`, `cache_write_tokens_details` |
| OpenAI Responses | Breakpoints (default) or prefix | `input_tokens_details`: the same three |
| OpenAI Completions, vLLM and SGLang generate | Prefix | `cached_tokens` |

Every API reads a hit the same way: from the ledger's markers for the tenant.
A prompt that renders to the same tokens through two APIs shares its cache
entries, as it would in the engine.

The coordinator rejects with 400 what the API rejects: an unknown TTL, mode, or
`cache_control` type; more than 4 `cache_control` markers, or a `1h` marker
after a `5m` one; a `12h` TTL on chat completions; an unknown
`prompt_cache_retention`. The response carries the coordinator's generic
bad-request message, and the reason is logged.

### Locating breakpoints

Each breakpoint needs the token position where its prefix ends:

- A breakpoint at the end of the prompt ends before the generation prompt the
  chat template appends to open the reply. The next turn renders the reply in
  its place, often with different tokens (a reasoning model's opening think
  tag), so a breakpoint after it would not be a prefix of the next turn. The
  step learns each model's generation prompt once, by rendering a one-message
  chat with and without it.
- Any other costs one render of the request cut just after the breakpoint, run
  in parallel with the others. The prefix ends where that rendering first
  differs from the prompt, which excludes the turn-closing and
  generation-prompt tokens the cut adds. A cut in the tools, system prompt, or
  initial developer messages renders with a one-word user message in place of
  the conversation.
- The step remembers up to `render_cache_size` positions by the cut request's
  bytes, so a system prompt that many requests share is rendered once. A
  remembered position applies only to a prompt whose tokens up to it hash the
  same.
- A breakpoint that cannot be located, because a render fails or
  `render_address` is unset, is dropped and logged.

```
 prompt:       <sys> S S S </sys> <user> U U U </user> <asst>
 cut render:   <sys> S S S </sys> <user> .   </user> <asst>
                                         ^ first difference: system breakpoint
```

A cut request keeps every item and block it does not cut as the bytes the
client sent, since a template renders tool schemas verbatim.

### OpenAI

The step follows the caching of GPT-5.6 and later models:

- `prompt_cache_options.mode` is `implicit` (the default) or `explicit`, and
  `prompt_cache_options.ttl` is `30m` (the default) or `12h` (Responses API
  only).
- Every `prompt_cache_breakpoint` on a content part is a breakpoint, with its
  own optional `ttl`.
- In implicit mode two more are added: the end of the latest eligible item (a
  user message, or the last of a run of tool results), and the end of the
  initial developer or system messages, or of `instructions` on the Responses
  API. The second lets a new conversation with the same instructions read them.
- In explicit mode without a breakpoint, nothing is read or written.

The details object reports `cached_tokens` (reads), `cache_write_tokens`, and
`cache_write_tokens_details` with `ttl_30m_tokens` and `ttl_12h_tokens`.
`prompt_tokens` and `input_tokens` count both, unchanged. A streamed Responses
API terminal event carries its usage under `response`, which is rewritten too.

With `openai_cache_mode: prefix` the step follows earlier models: every prefix
is cached, `prompt_cache_retention: 24h` keeps it for 24 hours and
`in_memory` for `ttl`, hits round down to `cached_tokens_increment` (128), and
no writes are reported.

Differences from OpenAI:

| Behavior | OpenAI | Ledger |
| :---- | :---- | :---- |
| Lookup boundaries | The first 2 and latest 50 explicit breakpoints, the implicit one, up to 20 earlier eligible message endings, and the end of the developer messages. | Any earlier marker in the live prefix. |
| Writes per request | Up to 4. | Every breakpoint. |
| Developer-messages breakpoint | A lookup boundary; whether it is written is not documented. | Written, so that it can be read. |
| `prompt_cache_options.prewarm` | Writes without generating. | Ignored; the request generates. |
| `prompt_cache_key` | Routing hint, or separate cache accounting on GPT-5.6 and later. | Ignored. |
| Read granularity | Exact. | Rounded down to `block_size`; the remainder is reported as written. |

### Anthropic Messages

The step reads the request's `cache_control` markers: on tools, on system
blocks, on message content blocks, and the top-level field, which marks the
last block. `ttl` is `5m` (the default) or `1h`. A request without any marker
reads and writes nothing.

The usage block reports:

| Field | Value |
| :---- | :---- |
| `cache_read_input_tokens` | Matched blocks x `block_size`. |
| `cache_creation_input_tokens` | Prompt tokens from the read to the last breakpoint. |
| `cache_creation` | The same tokens split into `ephemeral_5m_input_tokens` and `ephemeral_1h_input_tokens` by the breakpoint that covers them. |
| `input_tokens` | The engine's prompt size minus the two above. |

Streaming rewrites the usage in `message_start` (under `message`) and
`message_delta`. Without a ledger, the decode step applies the same rewrite to
the prefill count, with the engine's write counts.

Differences from Anthropic:

| Behavior | Anthropic | Ledger |
| :---- | :---- | :---- |
| Read granularity | Exact token position of the earlier breakpoint. | Rounded down to `block_size`; the remainder is reported as written. |
| Lookback | A breakpoint finds an earlier entry at most 20 blocks back. | Any earlier marker in the live prefix. |
| Minimum length | Per model, 512 to 4096 tokens. | One `min_cacheable_tokens` per step. |
| Tools breakpoint | Covers the tool definitions. | Covers the tokens before the first difference; templates that render the system prompt ahead of the tools give a shorter prefix. |
| Error message | Names the problem. | The coordinator's generic bad-request message. |

## Scaling

```
                       +-------------+
  coordinator A ------>| ledger r1   |----+
                       +-------------+    |     +---------------+
  coordinator B ------>| ledger r2   |----+---->| Redis / Redis |
                       +-------------+    |     | Cluster       |
  coordinator C ------>| ledger r3   |----+     +---------------+
                       +-------------+
         client picks a replica by hash(tenant)
```

- **Ledger replicas** hold no state Redis does not also have, so they scale
  horizontally. The coordinator client uses gRPC's default `pick_first`
  policy, so through a ClusterIP Service each coordinator talks to one replica.
  Spreading load needs client-side balancing: round-robin over a headless
  Service, or a replica chosen by hashing the tenant. Hashing the tenant also
  keeps a tenant's prefixes in one replica's local cache.
- **Redis** runs each script to completion before the next, so one node bounds
  total throughput. Keys are laid out for Redis Cluster, but `RedisStore` uses a
  single-node client.
- **A single hot tenant** stays on one Redis slot and, with tenant-hashed
  routing, on one ledger replica.

## Failure modes

| Failure | Effect |
| :---- | :---- |
| Ledger unreachable or slow | The step times out (`timeout`, default 100ms) and the client receives the engine's count. |
| Redis down | Requests fully answered by a replica's local cache still succeed; others return `Unavailable` and fall back as above. |
| Ledger replica crash | Up to one flush interval of TTL refreshes is lost. Redis keeps all synchronously written entries. |
| Redis data loss | Every tenant starts from zero hits. |
| Missing `x-llm-d-tenant` | The ledger is skipped and the engine's count is reported. The gateway must set this header after authentication. |
| Breakpoint render fails, or no `render_address` | That breakpoint is dropped: its prefix is neither read nor written. |
| Hash collision | One block billed as cached that was not sent. Requires two distinct prefixes of one tenant to collide in 64 bits. |

## Open questions

- Should the hash scheme and usage semantics be agreed with vLLM, so its
  renderer and response path can call the ledger without the coordinator?
- Should the renderer report the token offset of each content block, so
  breakpoints cost no extra renders?
- A per-tenant cap on stored entries.
- Reporting the realized count alongside the billed one (a header or metering
  event), and a metric for the gap between them.
- A tokenizer and chat template fingerprint in the hash seed, so a change is an
  explicit reset rather than a silent one.
- Replicas that own tenants, so a local miss is authoritative and Redis leaves
  the request path except after failover.
