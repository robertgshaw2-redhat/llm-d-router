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

package steps

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	"github.com/llm-d/llm-d-router/pkg/cacheledger"
	"github.com/llm-d/llm-d-router/pkg/cacheledger/api/gen"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/common/usage"

	coordmetrics "github.com/llm-d/llm-d-router/pkg/coordinator/metrics"
	"github.com/llm-d/llm-d-router/pkg/coordinator/metrics/metricstest"
	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline"
)

type fakeLedgerClient struct {
	got     *gen.MatchAndTouchRequest
	matched uint32
	err     error
}

func (c *fakeLedgerClient) MatchAndTouch(_ context.Context, in *gen.MatchAndTouchRequest, _ ...grpc.CallOption) (*gen.MatchAndTouchResponse, error) {
	c.got = in
	if c.err != nil {
		return nil, c.err
	}
	return &gen.MatchAndTouchResponse{MatchedBlocks: c.matched}, nil
}

// ledgerRequestContext is a /v1/completions request, which caches every
// prefix, with a prompt of tokens token IDs 1, 2, 3, ...
func ledgerRequestContext(tenant string, tokens int) *pipeline.RequestContext {
	headers := http.Header{}
	if tenant != "" {
		headers.Set(reqcommon.TenantHeaderKey, tenant)
	}
	ids := make([]uint32, tokens)
	for i := range ids {
		ids[i] = uint32(i + 1)
	}
	return &pipeline.RequestContext{
		Model:           "m",
		OriginalPath:    reqcommon.PathCompletions,
		OriginalHeaders: headers,
		Body:            map[string]any{reqcommon.FieldCacheSalt: "salt"},
		TokenIDs:        ids,
	}
}

// smallBlocks makes a 13-token prompt span whole blocks and breakpoints.
var smallBlocks = map[string]any{"block_size": 4, "cached_tokens_increment": 4, "min_cacheable_tokens": 0}

func withParams(extra map[string]any) map[string]any {
	params := maps.Clone(smallBlocks)
	maps.Copy(params, extra)
	return params
}

func executeLedgerStep(t *testing.T, client gen.CacheLedgerClient, params map[string]any, reqCtx *pipeline.RequestContext) {
	t.Helper()
	step, err := newCacheLedgerStep(client, params)
	if err != nil {
		t.Fatalf("newCacheLedgerStep: %v", err)
	}
	if err := step.Execute(context.Background(), reqCtx); err != nil {
		t.Fatalf("Execute: %v", err)
	}
}

func assertCacheUsage(t *testing.T, got *usage.CacheUsage, read int, writes usage.CacheWrites) {
	t.Helper()
	if got == nil {
		t.Fatalf("LedgerCacheUsage = nil, want %d read and writes %v", read, writes)
	}
	if got.ReadTokens != read || !maps.Equal(got.Writes, writes) || (got.Writes == nil) != (writes == nil) {
		t.Errorf("LedgerCacheUsage = {read %d, writes %v}, want {read %d, writes %v}", got.ReadTokens, got.Writes, read, writes)
	}
}

func TestCacheLedgerStepReportsMatchedTokens(t *testing.T) {
	client := &fakeLedgerClient{matched: 2}
	reqCtx := ledgerRequestContext("team-a", 13)
	executeLedgerStep(t, client, withParams(map[string]any{"ttl": "1h"}), reqCtx)

	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 8, nil)
	if client.got.GetTenant() != "team-a" {
		t.Errorf("tenant = %q, want team-a", client.got.GetTenant())
	}
	if client.got.GetTtlSeconds() != 3600 {
		t.Errorf("ttl = %d, want 3600", client.got.GetTtlSeconds())
	}
	if len(client.got.GetBreakpoints()) != 0 {
		t.Errorf("breakpoints = %v, want none for a prefix-mode request", client.got.GetBreakpoints())
	}
	want := cacheledger.BlockHashes("m", "salt", reqCtx.TokenIDs, 4, nil)
	if !slices.Equal(client.got.GetBlockHashes(), want) {
		t.Errorf("hashes = %v, want %v", client.got.GetBlockHashes(), want)
	}
}

func TestCacheLedgerStepRoundsPrefixHitsLikeOpenAI(t *testing.T) {
	tests := []struct {
		name    string
		matched uint32
		want    int
	}{
		{name: "below the minimum", matched: 63, want: 0},
		{name: "rounded down to 128", matched: 75, want: 1152},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqCtx := ledgerRequestContext("team-a", 2000)
			executeLedgerStep(t, &fakeLedgerClient{matched: tt.matched}, nil, reqCtx)
			assertCacheUsage(t, reqCtx.LedgerCacheUsage, tt.want, nil)
		})
	}
}

func TestCacheLedgerStepLeavesTheEngineCountWhenItCannotAnswer(t *testing.T) {
	tests := []struct {
		name   string
		tenant string
		tokens int
		err    error
	}{
		{name: "no tenant", tokens: 32},
		{name: "no token IDs", tenant: "team-a"},
		{name: "ledger unavailable", tenant: "team-a", tokens: 32, err: errors.New("unavailable")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reqCtx := ledgerRequestContext(tt.tenant, tt.tokens)
			executeLedgerStep(t, &fakeLedgerClient{err: tt.err}, nil, reqCtx)
			if reqCtx.LedgerCacheUsage != nil {
				t.Errorf("LedgerCacheUsage = %+v, want nil", *reqCtx.LedgerCacheUsage)
			}
		})
	}
}

func TestCacheLedgerStepReportsZeroBelowOneBlock(t *testing.T) {
	client := &fakeLedgerClient{}
	reqCtx := ledgerRequestContext("team-a", defaultCacheLedgerBlockSize-1)
	executeLedgerStep(t, client, nil, reqCtx)
	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 0, nil)
	if client.got != nil {
		t.Error("ledger was called with no full block")
	}
}

func TestCacheLedgerStepRejectsInvalidParams(t *testing.T) {
	for name, params := range map[string]map[string]any{
		"zero block size":     {"block_size": 0},
		"sub-second ttl":      {"ttl": "500ms"},
		"zero timeout":        {"timeout": "0s"},
		"malformed ttl":       {"ttl": "1"},
		"non-numeric size":    {"block_size": "16"},
		"zero render timeout": {"render_timeout": "0s"},
		"negative min tokens": {"min_cacheable_tokens": -1},
		"zero increment":      {"cached_tokens_increment": 0},
		"unknown openai mode": {"openai_cache_mode": "always"},
		"zero render cache":   {"render_cache_size": 0},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := newCacheLedgerStep(&fakeLedgerClient{}, params); err == nil {
				t.Error("expected an error")
			}
		})
	}
	if _, err := NewCacheLedgerStep(nil, nil); err == nil {
		t.Error("expected an error without an address")
	}
}

// apiRequest is a 13-token request to path with body, whose fields are raw
// JSON as the server hands them to steps.
func apiRequest(path string, body map[string]any) *pipeline.RequestContext {
	reqCtx := ledgerRequestContext("team-a", 13)
	reqCtx.OriginalPath = path
	reqCtx.Body = make(map[string]any, len(body))
	for k, v := range body {
		raw, _ := json.Marshal(v)
		reqCtx.Body[k] = json.RawMessage(raw)
	}
	return reqCtx
}

func textBlock(text string, control map[string]any) map[string]any {
	block := map[string]any{"type": "text", "text": text}
	if control != nil {
		block[reqcommon.FieldCacheControl] = control
	}
	return block
}

// messagesBody has one system block and one user message.
func messagesBody(systemControl, topControl map[string]any) map[string]any {
	body := map[string]any{
		reqcommon.FieldModel:    "m",
		reqcommon.FieldSystem:   []any{textBlock("be brief", systemControl)},
		reqcommon.FieldMessages: []any{map[string]any{"role": "user", "content": []any{textBlock("hi", nil)}}},
	}
	if topControl != nil {
		body[reqcommon.FieldCacheControl] = topControl
	}
	return body
}

// prefixRenderer renders any request to the first tokens token IDs of an
// apiRequest prompt, then a token the prompt does not have. It records the
// last body it received and counts calls.
type prefixRenderer struct {
	*httptest.Server
	got   map[string]any
	path  string
	calls atomic.Int32
}

func newPrefixRenderer(t *testing.T, tokens int) *prefixRenderer {
	t.Helper()
	r := &prefixRenderer{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == reqcommon.PathChatCompletions+"/render" {
			// The generation-prompt probe: both renderings agree, so the
			// template appends nothing.
			_ = json.NewEncoder(w).Encode(map[string]any{"token_ids": []int{1}})
			return
		}
		r.calls.Add(1)
		r.path = req.URL.Path
		_ = json.NewDecoder(req.Body).Decode(&r.got)
		ids := make([]int, 0, tokens+1)
		for i := range tokens {
			ids = append(ids, i+1)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"token_ids": append(ids, 999)})
	}))
	t.Cleanup(r.Close)
	return r
}

var ephemeral = map[string]any{"type": "ephemeral"}

func TestCacheLedgerStepMessagesWithoutCacheControlCachesNothing(t *testing.T) {
	client := &fakeLedgerClient{matched: 3}
	reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(nil, nil))
	executeLedgerStep(t, client, smallBlocks, reqCtx)
	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 0, usage.CacheWrites{})
	if client.got != nil {
		t.Error("ledger was called for a request with no cache_control")
	}
}

func TestCacheLedgerStepMessagesReadsTheMarkedPrefixAndWritesTheRest(t *testing.T) {
	client := &fakeLedgerClient{matched: 2}
	reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(nil, ephemeral))
	executeLedgerStep(t, client, smallBlocks, reqCtx)

	bps := client.got.GetBreakpoints()
	if len(bps) != 1 || bps[0].GetBlocks() != 3 || bps[0].GetTtlSeconds() != 300 {
		t.Errorf("breakpoints = %v, want one at the 3 full blocks of the prompt with a 5m TTL", bps)
	}
	if len(client.got.GetBlockHashes()) != 3 {
		t.Errorf("sent %d hashes, want 3", len(client.got.GetBlockHashes()))
	}
	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 8, usage.CacheWrites{usage.MessagesShortTTL: 5})
}

func TestCacheLedgerStepMessagesLocatesAnEarlierBreakpointByRendering(t *testing.T) {
	renderer := newPrefixRenderer(t, 6)
	client := &fakeLedgerClient{}
	reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(map[string]any{"type": "ephemeral", "ttl": "1h"}, ephemeral))
	executeLedgerStep(t, client, withParams(map[string]any{"render_address": renderer.URL}), reqCtx)

	if renderer.path != reqcommon.PathMessages+"/render" {
		t.Errorf("render path = %s", renderer.path)
	}
	if messages, _ := renderer.got[reqcommon.FieldMessages].([]any); len(messages) != 1 ||
		messages[0].(map[string]any)["content"] != cacheLedgerPlaceholderContent {
		t.Errorf("rendered messages = %v, want the placeholder in place of the conversation", renderer.got[reqcommon.FieldMessages])
	}
	bps := client.got.GetBreakpoints()
	if len(bps) != 2 || bps[0].GetBlocks() != 1 || bps[0].GetTtlSeconds() != 3600 || bps[1].GetBlocks() != 3 || bps[1].GetTtlSeconds() != 300 {
		t.Errorf("breakpoints = %v, want 1 block for 1h, then 3 blocks for 5m", bps)
	}
	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 0, usage.CacheWrites{usage.MessagesLongTTL: 6, usage.MessagesShortTTL: 7})
}

func TestCacheLedgerStepRendersASharedPrefixOnce(t *testing.T) {
	renderer := newPrefixRenderer(t, 6)
	step, err := newCacheLedgerStep(&fakeLedgerClient{}, withParams(map[string]any{"render_address": renderer.URL}))
	if err != nil {
		t.Fatalf("newCacheLedgerStep: %v", err)
	}
	for range 2 {
		reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(ephemeral, ephemeral))
		if err := step.Execute(context.Background(), reqCtx); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		assertCacheUsage(t, reqCtx.LedgerCacheUsage, 0, usage.CacheWrites{usage.MessagesShortTTL: 13})
	}
	if calls := renderer.calls.Load(); calls != 1 {
		t.Errorf("renderer called %d times, want 1", calls)
	}
}

func TestCacheLedgerStepDropsBreakpointsItCannotUse(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]any
	}{
		{name: "below the minimum", params: map[string]any{"min_cacheable_tokens": 8}},
		{name: "no render_address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			renderer := newPrefixRenderer(t, 6)
			params := withParams(tt.params)
			if tt.params != nil {
				params["render_address"] = renderer.URL
			}
			client := &fakeLedgerClient{}
			reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(ephemeral, ephemeral))
			executeLedgerStep(t, client, params, reqCtx)
			if bps := client.got.GetBreakpoints(); len(bps) != 1 || bps[0].GetBlocks() != 3 {
				t.Errorf("breakpoints = %v, want only the one at the end of the prompt", bps)
			}
		})
	}
}

func TestCacheLedgerStepRejectsWhatTheAPIRejects(t *testing.T) {
	five := func() map[string]any {
		body := messagesBody(ephemeral, nil)
		content := make([]any, 0, 5)
		for range 5 {
			content = append(content, textBlock("x", ephemeral))
		}
		body[reqcommon.FieldMessages] = []any{map[string]any{"role": "user", "content": content}}
		return body
	}
	chat := func(options map[string]any) map[string]any {
		return map[string]any{
			reqcommon.FieldMessages:           []any{map[string]any{"role": "user", "content": "hi"}},
			reqcommon.FieldPromptCacheOptions: options,
		}
	}
	tests := []struct {
		name string
		path string
		body map[string]any
	}{
		{name: "messages ttl", path: reqcommon.PathMessages, body: messagesBody(nil, map[string]any{"type": "ephemeral", "ttl": "2h"})},
		{name: "messages type", path: reqcommon.PathMessages, body: messagesBody(nil, map[string]any{"type": "persistent"})},
		{name: "messages 1h after 5m", path: reqcommon.PathMessages, body: messagesBody(ephemeral, map[string]any{"type": "ephemeral", "ttl": "1h"})},
		{name: "messages five breakpoints", path: reqcommon.PathMessages, body: five()},
		{name: "openai mode", path: reqcommon.PathChatCompletions, body: chat(map[string]any{"mode": "always"})},
		{name: "openai ttl", path: reqcommon.PathChatCompletions, body: chat(map[string]any{"ttl": "1h"})},
		{name: "openai 12h on chat completions", path: reqcommon.PathChatCompletions, body: chat(map[string]any{"ttl": "12h"})},
		{name: "openai retention", path: reqcommon.PathChatCompletions, body: map[string]any{reqcommon.FieldPromptCacheRetention: "1w"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := smallBlocks
			if tt.name == "openai retention" {
				params = withParams(map[string]any{"openai_cache_mode": "prefix"})
			}
			step, err := newCacheLedgerStep(&fakeLedgerClient{}, params)
			if err != nil {
				t.Fatalf("newCacheLedgerStep: %v", err)
			}
			err = step.Execute(context.Background(), apiRequest(tt.path, tt.body))
			if !errors.Is(err, pipeline.ErrBadRequest) {
				t.Errorf("Execute error = %v, want a bad request", err)
			}
		})
	}
}

func TestMessagesBreakpointsCutsTheRequestAfterEachMarkedBlock(t *testing.T) {
	body := map[string]any{
		reqcommon.FieldTools: []any{map[string]any{"name": "t1", reqcommon.FieldCacheControl: ephemeral}, map[string]any{"name": "t2"}},
		reqcommon.FieldMessages: []any{
			map[string]any{"role": "user", "content": []any{textBlock("a", ephemeral), textBlock("b", nil)}},
			map[string]any{"role": "assistant", "content": "ok"},
		},
	}
	bps, err := messagesBreakpoints(body)
	if err != nil {
		t.Fatalf("messagesBreakpoints: %v", err)
	}
	if len(bps) != 2 {
		t.Fatalf("got %d breakpoints, want 2", len(bps))
	}
	if tools := rawArray(bps[0].prefix[reqcommon.FieldTools]); len(tools) != 1 {
		t.Errorf("tool breakpoint kept %d tools, want 1", len(tools))
	}
	messages := rawArray(bps[1].prefix[reqcommon.FieldMessages])
	if len(messages) != 1 || len(rawArray(rawObject(messages[0])["content"])) != 1 {
		t.Errorf("message breakpoint prefix = %s, want the first message cut after its first block", messages)
	}
	if len(body[reqcommon.FieldMessages].([]any)[0].(map[string]any)["content"].([]any)) != 2 {
		t.Error("cutting the prefix changed the request body")
	}
}

func TestOpenAIBreakpoints(t *testing.T) {
	msg := func(role string, content any) map[string]any {
		return map[string]any{"role": role, "content": content}
	}
	marked := []any{map[string]any{"type": "text", "text": "x", reqcommon.FieldPromptCacheBreakpoint: map[string]any{"ttl": "12h"}}}
	tests := []struct {
		name    string
		apiType reqcommon.APIType
		body    map[string]any
		// want is, per breakpoint, how many items its prefix keeps (-1 for
		// the whole prompt) and its TTL.
		want []struct {
			items int
			ttl   string
		}
	}{
		{
			name:    "implicit chat ending in a user message, with a system prompt",
			apiType: reqcommon.APITypeChatCompletions,
			body:    map[string]any{"messages": []any{msg("system", "s"), msg("user", "u")}},
			want: []struct {
				items int
				ttl   string
			}{{-1, "30m0s"}, {2, "30m0s"}},
		},
		{
			name:    "implicit chat ending in an assistant prefill",
			apiType: reqcommon.APITypeChatCompletions,
			body:    map[string]any{"messages": []any{msg("user", "u"), msg("assistant", "a")}},
			want: []struct {
				items int
				ttl   string
			}{{1, "30m0s"}},
		},
		{
			name:    "implicit chat ending in a run of tool results",
			apiType: reqcommon.APITypeChatCompletions,
			body:    map[string]any{"messages": []any{msg("user", "u"), msg("assistant", "a"), msg("tool", "1"), msg("tool", "2")}},
			want: []struct {
				items int
				ttl   string
			}{{-1, "30m0s"}},
		},
		{
			name:    "explicit mode keeps only the marked parts",
			apiType: reqcommon.APITypeResponses,
			body: map[string]any{
				"input":                []any{msg("developer", marked), msg("user", "u")},
				"prompt_cache_options": map[string]any{"mode": "explicit"},
			},
			want: []struct {
				items int
				ttl   string
			}{{1, "12h0m0s"}},
		},
		{
			name:    "responses string input with instructions",
			apiType: reqcommon.APITypeResponses,
			body:    map[string]any{"input": "u", "instructions": "s", "prompt_cache_options": map[string]any{"ttl": "12h"}},
			want: []struct {
				items int
				ttl   string
			}{{-1, "12h0m0s"}, {1, "12h0m0s"}},
		},
		{
			name:    "explicit mode without breakpoints caches nothing",
			apiType: reqcommon.APITypeChatCompletions,
			body:    map[string]any{"messages": []any{msg("user", "u")}, "prompt_cache_options": map[string]any{"mode": "explicit"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bps, err := openAIBreakpoints(tt.body, tt.apiType)
			if err != nil {
				t.Fatalf("openAIBreakpoints: %v", err)
			}
			if len(bps) != len(tt.want) {
				t.Fatalf("got %d breakpoints, want %d", len(bps), len(tt.want))
			}
			field := reqcommon.FieldMessages
			if tt.apiType == reqcommon.APITypeResponses {
				field = reqcommon.FieldInput
			}
			for i, want := range tt.want {
				items := -1
				if bps[i].prefix != nil {
					items = len(rawArray(bps[i].prefix[field]))
				}
				if items != want.items || bps[i].ttl.String() != want.ttl {
					t.Errorf("breakpoint %d keeps %d items for %s, want %d for %s", i, items, bps[i].ttl, want.items, want.ttl)
				}
			}
		})
	}
}

func TestCacheLedgerStepOpenAIReportsWrites(t *testing.T) {
	client := &fakeLedgerClient{matched: 1}
	body := map[string]any{reqcommon.FieldMessages: []any{map[string]any{"role": "user", "content": "hi"}}}
	reqCtx := apiRequest(reqcommon.PathChatCompletions, body)
	executeLedgerStep(t, client, smallBlocks, reqCtx)
	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 4, usage.CacheWrites{usage.OpenAIShortTTL: 9})
	if bps := client.got.GetBreakpoints(); len(bps) != 1 || bps[0].GetTtlSeconds() != 1800 {
		t.Errorf("breakpoints = %v, want one with a 30m TTL", bps)
	}
}

func TestCacheLedgerStepOpenAIPrefixModeUsesRetention(t *testing.T) {
	client := &fakeLedgerClient{}
	body := map[string]any{reqcommon.FieldPromptCacheRetention: "24h"}
	reqCtx := apiRequest(reqcommon.PathResponses, body)
	executeLedgerStep(t, client, withParams(map[string]any{"openai_cache_mode": "prefix"}), reqCtx)
	if client.got.GetTtlSeconds() != 86400 || len(client.got.GetBreakpoints()) != 0 {
		t.Errorf("request = %v, want every prefix kept for 24h", client.got)
	}
}

// The server hands steps most fields as raw JSON; a cut prefix must keep the
// bytes of what it does not cut, since a template renders tool schemas
// verbatim.
func TestMessagesBreakpointsKeepRawBytes(t *testing.T) {
	bps, err := messagesBreakpoints(map[string]any{
		reqcommon.FieldTools:    json.RawMessage(`[{"name":"t","input_schema":{"type":"object","properties":{"b":{},"a":{}}},"cache_control":{"type":"ephemeral"}}]`),
		reqcommon.FieldMessages: json.RawMessage(`[{"role":"user","content":"hi"}]`),
	})
	if err != nil {
		t.Fatalf("messagesBreakpoints: %v", err)
	}
	if len(bps) != 1 {
		t.Fatalf("got %d breakpoints, want 1", len(bps))
	}
	got, _ := json.Marshal(bps[0].prefix[reqcommon.FieldTools])
	if want := `[{"name":"t","input_schema":{"type":"object","properties":{"b":{},"a":{}}},"cache_control":{"type":"ephemeral"}}]`; string(got) != want {
		t.Errorf("tools = %s, want the client's bytes %s", got, want)
	}
}

func ledgerCounterValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
	metrics:
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && want != lp.GetValue() {
					continue metrics
				}
			}
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue()
			}
			return float64(m.GetHistogram().GetSampleCount())
		}
	}
	return 0
}

func TestCacheLedgerStepRecordsMetrics(t *testing.T) {
	reg := metricstest.NewRegistry(t, coordmetrics.Register, coordmetrics.Reset)
	messages := map[string]string{"route": coordmetrics.RouteMessages}
	with := func(k, v string) map[string]string {
		labels := maps.Clone(messages)
		labels[k] = v
		return labels
	}

	reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(nil, ephemeral))
	executeLedgerStep(t, &fakeLedgerClient{matched: 2}, smallBlocks, reqCtx)
	recordLedgerComparison(reqCtx, usage.EngineUsage{Reported: true, PromptTokens: 13, CachedTokens: 4})

	executeLedgerStep(t, &fakeLedgerClient{}, smallBlocks, func() *pipeline.RequestContext {
		r := apiRequest(reqcommon.PathMessages, messagesBody(nil, ephemeral))
		r.OriginalHeaders = http.Header{}
		return r
	}())
	step, err := newCacheLedgerStep(&fakeLedgerClient{}, smallBlocks)
	if err != nil {
		t.Fatal(err)
	}
	_ = step.Execute(context.Background(), apiRequest(reqcommon.PathMessages, messagesBody(nil, map[string]any{"type": "ephemeral", "ttl": "2h"})))

	for _, c := range []struct {
		name   string
		labels map[string]string
		want   float64
	}{
		{"llm_d_coordinator_cache_ledger_requests_total", with("result", coordmetrics.CacheLedgerAnswered), 1},
		{"llm_d_coordinator_cache_ledger_requests_total", with("result", coordmetrics.CacheLedgerNoTenant), 1},
		{"llm_d_coordinator_cache_ledger_requests_total", with("result", coordmetrics.CacheLedgerRejected), 1},
		{"llm_d_coordinator_cache_ledger_prompt_tokens_total", messages, 13},
		{"llm_d_coordinator_cache_ledger_read_tokens_total", messages, 8},
		{"llm_d_coordinator_cache_ledger_write_tokens_total", with("ttl", "5m"), 5},
		{"llm_d_coordinator_cache_ledger_breakpoints_total", with("result", coordmetrics.BreakpointAtEnd), 1},
		{"llm_d_coordinator_cache_ledger_compared_tokens_total", with("source", coordmetrics.ComparedLedger), 8},
		{"llm_d_coordinator_cache_ledger_compared_tokens_total", with("source", coordmetrics.ComparedEngine), 4},
		{"llm_d_coordinator_cache_ledger_hit_gap_ratio", messages, 1},
		{"llm_d_coordinator_upstream_request_total", map[string]string{"upstream": coordmetrics.UpstreamCacheLedger}, 1},
	} {
		if got := ledgerCounterValue(t, reg, c.name, c.labels); got != c.want {
			t.Errorf("%s%v = %v, want %v", c.name, c.labels, got, c.want)
		}
	}
	if got := metricstest.HistogramSum(t, reg, "llm_d_coordinator_cache_ledger_hit_gap_ratio", messages); got < 0.30 || got > 0.31 {
		t.Errorf("hit gap ratio sum = %v, want (8-4)/13", got)
	}
}

func TestRecordLedgerComparisonPrefersThePrefillCount(t *testing.T) {
	reg := metricstest.NewRegistry(t, coordmetrics.Register, coordmetrics.Reset)
	reqCtx := apiRequest(reqcommon.PathChatCompletions, nil)
	reqCtx.LedgerCacheUsage = &usage.CacheUsage{ReadTokens: 8}
	prefill := 3
	reqCtx.PrefillCachedTokens = &prefill
	recordLedgerComparison(reqCtx, usage.EngineUsage{Reported: true, PromptTokens: 13, CachedTokens: 12})
	engine := map[string]string{"source": coordmetrics.ComparedEngine}
	if got := ledgerCounterValue(t, reg, "llm_d_coordinator_cache_ledger_compared_tokens_total", engine); got != 3 {
		t.Errorf("engine tokens = %v, want the prefill worker's 3, not the decode worker's 12", got)
	}

	reqCtx.PrefillCachedTokens = nil
	recordLedgerComparison(reqCtx, usage.EngineUsage{})
	if got := ledgerCounterValue(t, reg, "llm_d_coordinator_cache_ledger_compared_tokens_total", engine); got != 3 {
		t.Errorf("engine tokens = %v after an unreported engine count, want 3", got)
	}
}

// FuzzCacheBreakpoints feeds request bodies, decoded the way the server hands
// them to steps, to every API's breakpoint parser. A parser must not panic,
// every prefix it cuts must still marshal, and every TTL must be one its API
// offers.
func FuzzCacheBreakpoints(f *testing.F) {
	for _, seed := range []string{
		`{}`,
		`{"messages":[{"role":"user","content":[{"type":"text","text":"a","cache_control":{"type":"ephemeral"}}]}],"cache_control":{"type":"ephemeral","ttl":"1h"}}`,
		`{"system":[{"type":"text","text":"s","cache_control":{"type":"ephemeral","ttl":"1h"}}],"tools":[{"name":"t","cache_control":null}],"messages":"x"}`,
		`{"messages":[{"role":"system","content":"s"},{"role":"user","content":[{"type":"text","prompt_cache_breakpoint":{"ttl":"30m"}}]},{"role":"tool","content":"r"}],"prompt_cache_options":{"mode":"implicit"}}`,
		`{"input":[{"type":"function_call_output"},{"role":"developer","content":[{"prompt_cache_breakpoint":{}}]}],"instructions":"i","prompt_cache_options":{"ttl":"12h","mode":"explicit"}}`,
		`{"input":"hi","prompt_cache_retention":"24h","prompt_cache_options":[]}`,
		`{"messages":[null,1,{"content":[null,{"cache_control":"x"}]}]}`,
	} {
		f.Add([]byte(seed))
	}
	allowed := map[reqcommon.APIType][]time.Duration{
		reqcommon.APITypeMessages:        {usage.MessagesShortTTL, usage.MessagesLongTTL},
		reqcommon.APITypeChatCompletions: {usage.OpenAIShortTTL},
		reqcommon.APITypeResponses:       {usage.OpenAIShortTTL, usage.OpenAILongTTL},
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var fields map[string]json.RawMessage
		if json.Unmarshal(data, &fields) != nil {
			return
		}
		body := make(map[string]any, len(fields))
		for k, v := range fields {
			body[k] = v
		}
		step, err := newCacheLedgerStep(&fakeLedgerClient{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		for apiType, ttls := range allowed {
			plan, err := step.plan(apiType, body)
			if err != nil {
				continue
			}
			if apiType == reqcommon.APITypeMessages && len(plan.breakpoints) > maxMessagesBreakpoints {
				t.Fatalf("%s: %d breakpoints passed the limit", apiType, len(plan.breakpoints))
			}
			for _, bp := range plan.breakpoints {
				if !slices.Contains(ttls, bp.ttl) {
					t.Fatalf("%s: breakpoint TTL %s is not one the API offers", apiType, bp.ttl)
				}
				if bp.prefix == nil {
					continue
				}
				if _, err := json.Marshal(bp.prefix); err != nil {
					t.Fatalf("%s: a cut prefix does not marshal: %v", apiType, err)
				}
			}
		}
	})
}

func TestCacheLedgerStepEndsTheConversationBeforeTheGenerationPrompt(t *testing.T) {
	var probes atomic.Int32
	renderer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		probes.Add(1)
		ids := []int{1, 2}
		if body[reqcommon.FieldAddGenerationPrompt] == true {
			ids = append(ids, 90, 91)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"token_ids": ids})
	}))
	t.Cleanup(renderer.Close)
	step, err := newCacheLedgerStep(&fakeLedgerClient{}, withParams(map[string]any{"render_address": renderer.URL}))
	if err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name  string
		tail  []uint32
		wantN int
	}{
		{name: "ends with the generation prompt", tail: []uint32{90, 91}, wantN: 10},
		{name: "ends otherwise, as with an assistant prefill", tail: []uint32{90, 7}, wantN: 12},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(nil, ephemeral))
			reqCtx.TokenIDs = append(reqCtx.TokenIDs[:10], tt.tail...)
			if err := step.Execute(context.Background(), reqCtx); err != nil {
				t.Fatalf("Execute: %v", err)
			}
			assertCacheUsage(t, reqCtx.LedgerCacheUsage, 0, usage.CacheWrites{usage.MessagesShortTTL: tt.wantN})
		})
	}
	if got := probes.Load(); got != 2 {
		t.Errorf("renderer probed %d times, want 2: once with and once without the generation prompt, for the model", got)
	}
}

func TestCacheLedgerStepTenant(t *testing.T) {
	tests := []struct {
		name    string
		params  map[string]any
		headers map[string]string
		want    string
	}{
		{name: "default tenant without a header", params: map[string]any{"default_tenant": "all"}, want: "all"},
		{name: "the header wins over the default", params: map[string]any{"default_tenant": "all"},
			headers: map[string]string{reqcommon.TenantHeaderKey: "team-a"}, want: "team-a"},
		{name: "a configured header", params: map[string]any{"tenant_header": "x-user"},
			headers: map[string]string{"x-user": "u1", reqcommon.TenantHeaderKey: "team-a"}, want: "u1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeLedgerClient{}
			reqCtx := ledgerRequestContext("", 13)
			for k, v := range tt.headers {
				reqCtx.OriginalHeaders.Set(k, v)
			}
			executeLedgerStep(t, client, withParams(tt.params), reqCtx)
			if got := client.got.GetTenant(); got != tt.want {
				t.Errorf("tenant = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCacheLedgerStepPrefixCacheModeIgnoresBreakpoints(t *testing.T) {
	client := &fakeLedgerClient{matched: 2}
	// No cache_control: in api mode a Messages request reads nothing.
	reqCtx := apiRequest(reqcommon.PathMessages, messagesBody(nil, nil))
	executeLedgerStep(t, client, withParams(map[string]any{"cache_mode": "prefix", "ttl": "10m"}), reqCtx)
	assertCacheUsage(t, reqCtx.LedgerCacheUsage, 8, nil)
	if len(client.got.GetBreakpoints()) != 0 || client.got.GetTtlSeconds() != 600 {
		t.Errorf("request = %v, want prefix mode with a 600 s TTL", client.got)
	}
}

func TestCacheLedgerStepReportOnlyKeepsTheEngineCounts(t *testing.T) {
	const body = `{"usage":{"prompt_tokens":13,"prompt_tokens_details":{"cached_tokens":3}}}`
	for _, reportOnly := range []bool{true, false} {
		t.Run(fmt.Sprintf("report_only=%v", reportOnly), func(t *testing.T) {
			reg := metricstest.NewRegistry(t, coordmetrics.Register, coordmetrics.Reset)
			reqCtx := apiRequest(reqcommon.PathChatCompletions, nil)
			executeLedgerStep(t, &fakeLedgerClient{matched: 2}, withParams(map[string]any{
				"openai_cache_mode": "prefix", "report_only": reportOnly,
			}), reqCtx)
			recorder := httptest.NewRecorder()
			reqCtx.ResponseWriter = recorder

			writer, finalize := parityResponseWriter(reqCtx, nil, false)
			if _, err := writer.Write([]byte(body)); err != nil {
				t.Fatal(err)
			}
			if err := finalize(); err != nil {
				t.Fatal(err)
			}

			want := `{"usage":{"prompt_tokens":13,"prompt_tokens_details":{"cached_tokens":8}}}`
			if reportOnly {
				want = body
			}
			if got := recorder.Body.String(); got != want {
				t.Errorf("body = %s, want %s", got, want)
			}
			for source, want := range map[string]float64{coordmetrics.ComparedLedger: 8, coordmetrics.ComparedEngine: 3, coordmetrics.ComparedPrompt: 13} {
				if got := ledgerCounterValue(t, reg, "llm_d_coordinator_cache_ledger_compared_tokens_total", map[string]string{"source": source}); got != want {
					t.Errorf("compared %s tokens = %v, want %v", source, got, want)
				}
			}
		})
	}
}
