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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/llm-d/llm-d-router/pkg/cacheledger/api/gen"
	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/common/usage"

	"github.com/llm-d/llm-d-router/pkg/coordinator/gateway"
	coordmetrics "github.com/llm-d/llm-d-router/pkg/coordinator/metrics"
	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline"
)

// Prompt-caching option values of the Anthropic Messages and OpenAI APIs.
const (
	cacheControlTypeEphemeral = "ephemeral"
	messagesTTLShort          = "5m"
	messagesTTLLong           = "1h"
	maxMessagesBreakpoints    = 4

	openAICacheModeImplicit = "implicit"
	openAICacheModeExplicit = "explicit"
	openAITTLShort          = "30m"
	openAITTLLong           = "12h"
	openAIRetentionInMemory = "in_memory"
	openAIRetentionExtended = "24h"

	roleDeveloper                 = "developer"
	roleTool                      = "tool"
	responsesItemFunctionCallOut  = "function_call_output"
	cacheLedgerPlaceholderContent = "."
)

// cachePlan is how one request asks to be cached.
type cachePlan struct {
	// prefix caches every prefix the tenant sends, for ttlSeconds.
	prefix     bool
	ttlSeconds uint32
	// breakpoints are the only prefixes cached when prefix is false. None
	// means the request reads and writes nothing.
	breakpoints []cacheBreakpoint
}

// cacheBreakpoint is one prefix a request asks to be cached.
type cacheBreakpoint struct {
	// prefix is the request cut just after the prefix, rendered to find where
	// it ends in the prompt. nil marks the whole prompt.
	prefix map[string]any
	ttl    time.Duration
	// tokens is how many prompt tokens the prefix covers; negative when it
	// could not be located.
	tokens int
	// located is how tokens was found, a cache_ledger_breakpoints_total
	// result.
	located string
}

// plan reads the caching fields of a request to apiType, following that API:
//   - Anthropic Messages caches the prefixes cache_control marks.
//   - The OpenAI chat completions and Responses APIs cache at breakpoints, set
//     by prompt_cache_options and prompt_cache_breakpoint, or with
//     openai_cache_mode: prefix, every prefix for prompt_cache_retention.
//   - Every other API caches every prefix.
//
// It returns an error for fields the API would reject.
func (s *CacheLedgerStep) plan(apiType reqcommon.APIType, body map[string]any) (cachePlan, error) {
	if s.allPrefix {
		return cachePlan{prefix: true, ttlSeconds: s.ttlSeconds}, nil
	}
	switch apiType {
	case reqcommon.APITypeMessages:
		bps, err := messagesBreakpoints(body)
		return cachePlan{breakpoints: bps}, err
	case reqcommon.APITypeChatCompletions, reqcommon.APITypeResponses:
		if s.openAIPrefix {
			ttl, err := s.retentionSeconds(body)
			return cachePlan{prefix: true, ttlSeconds: ttl}, err
		}
		bps, err := openAIBreakpoints(body, apiType)
		return cachePlan{breakpoints: bps}, err
	default:
		return cachePlan{prefix: true, ttlSeconds: s.ttlSeconds}, nil
	}
}

func (s *CacheLedgerStep) retentionSeconds(body map[string]any) (uint32, error) {
	retention := body[reqcommon.FieldPromptCacheRetention]
	if absent(retention) {
		return s.ttlSeconds, nil
	}
	switch retention := stringValue(retention); retention {
	case openAIRetentionInMemory:
		return s.ttlSeconds, nil
	case openAIRetentionExtended:
		return uint32((24 * time.Hour).Seconds()), nil
	default:
		return 0, fmt.Errorf("prompt_cache_retention must be %q or %q, got %q", openAIRetentionInMemory, openAIRetentionExtended, retention)
	}
}

// matchBreakpoints reports the longest prefix an earlier request cached at a
// breakpoint as read, and the tokens from there to each of this request's
// breakpoints as written with that breakpoint's TTL.
func (s *CacheLedgerStep) matchBreakpoints(
	ctx context.Context, reqCtx *pipeline.RequestContext, apiType reqcommon.APIType, tenant string, hashes []uint64, bps []cacheBreakpoint,
) (*usage.CacheUsage, error) {
	route := coordmetrics.InferenceRoute(reqCtx.OriginalPath)
	start := time.Now()
	s.locateBreakpoints(ctx, reqCtx, apiType, bps)
	coordmetrics.RecordCacheLedgerPhase(coordmetrics.CacheLedgerPhaseLocate, time.Since(start))

	// Sorted by position, keeping the longest TTL among breakpoints that end
	// together, and dropping those too short to cache.
	slices.SortFunc(bps, func(a, b cacheBreakpoint) int { return a.tokens - b.tokens })
	located := make([]cacheBreakpoint, 0, len(bps))
	for _, bp := range bps {
		if bp.tokens >= 0 && bp.tokens < max(s.minCacheableTokens, s.blockSize) {
			bp.located = coordmetrics.BreakpointTooShort
		}
		coordmetrics.IncCacheLedgerBreakpoints(route, bp.located)
		if bp.located == coordmetrics.BreakpointUnlocatable || bp.located == coordmetrics.BreakpointTooShort {
			continue
		}
		if n := len(located); n > 0 && located[n-1].tokens == bp.tokens {
			located[n-1].ttl = max(located[n-1].ttl, bp.ttl)
			continue
		}
		located = append(located, bp)
	}
	if len(located) == 0 {
		return &usage.CacheUsage{Writes: usage.CacheWrites{}}, nil
	}

	req := &gen.MatchAndTouchRequest{Tenant: tenant}
	for _, bp := range located {
		req.Breakpoints = append(req.Breakpoints, &gen.Breakpoint{
			Blocks:     uint32(bp.tokens / s.blockSize), //nolint:gosec // tokens <= len(TokenIDs)
			TtlSeconds: uint32(bp.ttl.Seconds()),
		})
	}
	req.BlockHashes = hashes[:req.Breakpoints[len(req.Breakpoints)-1].GetBlocks()]
	resp, err := s.call(ctx, req)
	if err != nil {
		return nil, err
	}

	read := int(resp.GetMatchedBlocks()) * s.blockSize
	writes := usage.CacheWrites{}
	cached := read
	for _, bp := range located {
		if bp.tokens > cached {
			writes[bp.ttl] += bp.tokens - cached
			cached = bp.tokens
		}
	}
	return &usage.CacheUsage{ReadTokens: read, Writes: writes}, nil
}

// renderedPrefix is where a request prefix ended in the prompt it was located
// in, and the hash of the prompt up to there, which a later prompt must share
// for the position to apply to it.
type renderedPrefix struct {
	tokens int
	sum    uint64
}

// locateBreakpoints sets each breakpoint's token count. A breakpoint before
// the end of the prompt costs one render of the request cut after it, unless
// an earlier request had the same prefix: the prefix ends where that rendering
// and the prompt first differ, which excludes the turn-closing and
// generation-prompt tokens the cut adds. A breakpoint that cannot be located
// is dropped.
func (s *CacheLedgerStep) locateBreakpoints(ctx context.Context, reqCtx *pipeline.RequestContext, apiType reqcommon.APIType, bps []cacheBreakpoint) {
	logger := log.FromContext(ctx).WithName(CacheLedgerStepName)
	path := apiType.Path() + "/render"
	var wg sync.WaitGroup
	for i := range bps {
		bps[i].tokens, bps[i].located = -1, coordmetrics.BreakpointUnlocatable
		if bps[i].prefix == nil {
			bps[i].tokens, bps[i].located = s.conversationEnd(ctx, reqCtx), coordmetrics.BreakpointAtEnd
			continue
		}
		payload, err := json.Marshal(bps[i].prefix)
		if err != nil {
			logger.Error(err, "dropping a cache breakpoint: marshaling its prefix failed")
			continue
		}
		key := xxhash.Sum64String(path + string(payload))
		if known, ok := s.rendered.Get(key); ok && known.tokens <= len(reqCtx.TokenIDs) && tokenSum(reqCtx.TokenIDs[:known.tokens]) == known.sum {
			bps[i].tokens, bps[i].located = known.tokens, coordmetrics.BreakpointRemembered
			continue
		}
		if s.renderAddress == "" {
			logger.V(logutil.DEBUG).Info("dropping a cache breakpoint before the end of the prompt: render_address is not set")
			continue
		}
		wg.Go(func() {
			tokens, err := s.render(ctx, reqCtx, path, payload)
			if err != nil {
				logger.Error(err, "dropping a cache breakpoint: rendering its prefix failed")
				return
			}
			n := commonPrefixLen(tokens, reqCtx.TokenIDs)
			s.rendered.Add(key, renderedPrefix{tokens: n, sum: tokenSum(reqCtx.TokenIDs[:n])})
			bps[i].tokens, bps[i].located = n, coordmetrics.BreakpointRendered
		})
	}
	wg.Wait()
}

// conversationEnd returns where the conversation ends in the prompt: before
// the generation prompt the chat template appends to open the reply. The next
// turn renders the reply in its place, often with different tokens (a
// reasoning model's opening think tag, for one), so a breakpoint after the
// generation prompt would not be a prefix of the next turn.
func (s *CacheLedgerStep) conversationEnd(ctx context.Context, reqCtx *pipeline.RequestContext) int {
	prompt := reqCtx.TokenIDs
	suffix := s.generationPrompt(ctx, reqCtx)
	if len(suffix) > 0 && len(suffix) < len(prompt) && slices.Equal(prompt[len(prompt)-len(suffix):], suffix) {
		return len(prompt) - len(suffix)
	}
	return len(prompt)
}

// generationPrompt returns the tokens the model's chat template appends to
// open the reply, learned once per model by rendering a one-message chat with
// and without it. It is empty when the renderer cannot say.
func (s *CacheLedgerStep) generationPrompt(ctx context.Context, reqCtx *pipeline.RequestContext) []uint32 {
	if suffix, ok := s.generationPrompts.Get(reqCtx.Model); ok {
		return suffix
	}
	if s.renderAddress == "" {
		return nil
	}
	probe := func(add bool) ([]uint32, error) {
		payload, err := json.Marshal(map[string]any{
			reqcommon.FieldModel:               reqCtx.Model,
			reqcommon.FieldMessages:            []any{placeholderTurn()},
			reqcommon.FieldAddGenerationPrompt: add,
		})
		if err != nil {
			return nil, err
		}
		return s.render(ctx, reqCtx, reqcommon.PathChatCompletions+"/render", payload)
	}
	with, err := probe(true)
	var without []uint32
	if err == nil {
		without, err = probe(false)
	}
	if err != nil {
		log.FromContext(ctx).WithName(CacheLedgerStepName).Error(err, "learning the generation prompt failed; end-of-prompt breakpoints include it", "model", reqCtx.Model)
		return nil
	}
	suffix := slices.Clone(with[commonPrefixLen(with, without):])
	s.generationPrompts.Add(reqCtx.Model, suffix)
	return suffix
}

func (s *CacheLedgerStep) render(ctx context.Context, reqCtx *pipeline.RequestContext, path string, payload []byte) ([]uint32, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.renderAddress+path, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("creating breakpoint render request: %w", err)
	}
	req.Header.Set(gateway.ContentTypeHeader, reqcommon.ContentTypeJSON)
	for k, v := range reqCtx.ForwardedHeaders() {
		req.Header.Set(k, v)
	}
	call := coordmetrics.StartUpstreamCall(coordmetrics.UpstreamCacheLedgerRender)
	resp, err := s.renderClient.Do(req)
	call.Done(ctx)
	if err != nil {
		return nil, fmt.Errorf("breakpoint render failed: %w", err)
	}
	defer resp.Body.Close()
	if err := checkStatus(CacheLedgerStepName, resp); err != nil {
		return nil, err
	}
	var out renderResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decoding breakpoint render response: %w", err)
	}
	return out.TokenIDs, nil
}

func commonPrefixLen(a, b []uint32) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

func tokenSum(tokens []uint32) uint64 {
	d := xxhash.New()
	var buf [4]byte
	for _, t := range tokens {
		binary.LittleEndian.PutUint32(buf[:], uint32(t)) //nolint:gosec // token IDs fit in 32 bits
		_, _ = d.Write(buf[:])
	}
	return d.Sum64()
}

// The server keeps most request fields as json.RawMessage, so that key order
// inside them, which a chat template may render verbatim, survives
// re-marshaling (see inspectedRequestFields); tests pass Go values. The
// helpers below read either, and a prefix cut from a request keeps every item
// and block it does not cut as the raw bytes the client sent.

// absent reports whether a request value is missing or null.
func absent(v any) bool {
	switch t := v.(type) {
	case nil:
		return true
	case json.RawMessage:
		trimmed := bytes.TrimSpace(t)
		return len(trimmed) == 0 || string(trimmed) == "null"
	default:
		return false
	}
}

// decodeValue decodes a request value into out, reporting whether it holds
// that type.
func decodeValue(v, out any) bool {
	if absent(v) {
		return false
	}
	raw, ok := v.(json.RawMessage)
	if !ok {
		var err error
		if raw, err = json.Marshal(v); err != nil {
			return false
		}
	}
	return json.Unmarshal(raw, out) == nil
}

func rawArray(v any) []json.RawMessage {
	var out []json.RawMessage
	decodeValue(v, &out)
	return out
}

func rawObject(v any) map[string]json.RawMessage {
	var out map[string]json.RawMessage
	decodeValue(v, &out)
	return out
}

func stringValue(v any) string {
	var out string
	decodeValue(v, &out)
	return out
}

// objectValue decodes a request value that must be an object when present.
func objectValue(name string, v any) (map[string]any, bool, error) {
	if absent(v) {
		return nil, false, nil
	}
	var out map[string]any
	if !decodeValue(v, &out) {
		return nil, false, fmt.Errorf("%s must be an object", name)
	}
	return out, true, nil
}

// placeholderTurn stands in for the conversation after a cut in the tools,
// system prompt, or initial developer messages, since a chat template may
// refuse a request without a user turn. The rendering then agrees with the
// prompt up to that turn's text.
func placeholderTurn() any {
	return map[string]any{reqcommon.FieldRole: reqcommon.RoleUser, reqcommon.FieldContent: cacheLedgerPlaceholderContent}
}

// cutAfter returns body with its field holding items up to and including item
// i, cut after content part j when j is not negative, followed by tail.
func cutAfter(body map[string]any, field string, items []json.RawMessage, i, j int, tail ...any) map[string]any {
	kept := make([]any, 0, i+1+len(tail))
	for _, item := range items[:i] {
		kept = append(kept, item)
	}
	var last any = items[i]
	if j >= 0 {
		item := rawObject(items[i])
		content, _ := json.Marshal(rawArray(item[reqcommon.FieldContent])[:j+1])
		item[reqcommon.FieldContent] = content
		last = item
	}
	prefix := maps.Clone(body)
	prefix[field] = append(append(kept, last), tail...)
	return prefix
}

// messagesBreakpoints returns the cache_control markers of a Messages request
// in the order the API renders them: tools, system, then messages. A
// top-level cache_control marks the last block.
func messagesBreakpoints(body map[string]any) ([]cacheBreakpoint, error) {
	var bps []cacheBreakpoint
	add := func(control any, prefix map[string]any) error {
		controlMap, present, err := objectValue(reqcommon.FieldCacheControl, control)
		if err != nil || !present {
			return err
		}
		ttl, err := cacheControlTTL(controlMap)
		if err != nil {
			return err
		}
		if n := len(bps); n > 0 && bps[n-1].ttl < ttl {
			return fmt.Errorf("a cache_control with ttl %s must come before any with a shorter ttl", ttl)
		}
		bps = append(bps, cacheBreakpoint{prefix: prefix, ttl: ttl})
		return nil
	}

	tools := rawArray(body[reqcommon.FieldTools])
	for i, tool := range tools {
		prefix := maps.Clone(body)
		prefix[reqcommon.FieldTools] = tools[:i+1]
		delete(prefix, reqcommon.FieldSystem)
		prefix[reqcommon.FieldMessages] = []any{placeholderTurn()}
		if err := add(rawObject(tool)[reqcommon.FieldCacheControl], prefix); err != nil {
			return nil, err
		}
	}

	system := rawArray(body[reqcommon.FieldSystem])
	for i, block := range system {
		prefix := maps.Clone(body)
		prefix[reqcommon.FieldSystem] = system[:i+1]
		prefix[reqcommon.FieldMessages] = []any{placeholderTurn()}
		if err := add(rawObject(block)[reqcommon.FieldCacheControl], prefix); err != nil {
			return nil, err
		}
	}

	messages := rawArray(body[reqcommon.FieldMessages])
	for i, message := range messages {
		content := rawArray(rawObject(message)[reqcommon.FieldContent])
		for j, block := range content {
			var prefix map[string]any
			if i < len(messages)-1 || j < len(content)-1 {
				prefix = cutAfter(body, reqcommon.FieldMessages, messages, i, j)
			}
			if err := add(rawObject(block)[reqcommon.FieldCacheControl], prefix); err != nil {
				return nil, err
			}
		}
	}

	if err := add(body[reqcommon.FieldCacheControl], nil); err != nil {
		return nil, err
	}
	if len(bps) > maxMessagesBreakpoints {
		return nil, fmt.Errorf("a maximum of %d blocks with cache_control may be provided, found %d", maxMessagesBreakpoints, len(bps))
	}
	return bps, nil
}

func cacheControlTTL(control map[string]any) (time.Duration, error) {
	if kind, _ := control[reqcommon.FieldType].(string); kind != cacheControlTypeEphemeral {
		return 0, fmt.Errorf("cache_control type must be %q, got %q", cacheControlTypeEphemeral, kind)
	}
	switch ttl, _ := control[reqcommon.FieldTTL].(string); ttl {
	case "", messagesTTLShort:
		return usage.MessagesShortTTL, nil
	case messagesTTLLong:
		return usage.MessagesLongTTL, nil
	default:
		return 0, fmt.Errorf("cache_control ttl must be %q or %q, got %q", messagesTTLShort, messagesTTLLong, ttl)
	}
}

// openAIBreakpoints returns the breakpoints of an OpenAI chat completions or
// Responses request. Every prompt_cache_breakpoint on a content part is one.
// In implicit mode, the default, so is the end of the latest eligible item (a
// user message, or the last of a run of tool results), and the end of the
// initial developer or system messages, which a later request with the same
// instructions and a new conversation reads.
func openAIBreakpoints(body map[string]any, apiType reqcommon.APIType) ([]cacheBreakpoint, error) {
	mode, ttl, err := openAICacheOptions(body, apiType)
	if err != nil {
		return nil, err
	}
	field := reqcommon.FieldMessages
	if apiType == reqcommon.APITypeResponses {
		field = reqcommon.FieldInput
	}
	items := rawArray(body[field])

	var bps []cacheBreakpoint
	roles := make([]string, len(items))
	for i, item := range items {
		itemMap := rawObject(item)
		roles[i] = stringValue(itemMap[reqcommon.FieldRole])
		if stringValue(itemMap[reqcommon.FieldType]) == responsesItemFunctionCallOut {
			roles[i] = roleTool
		}
		content := rawArray(itemMap[reqcommon.FieldContent])
		for j, part := range content {
			control, present, err := objectValue(reqcommon.FieldPromptCacheBreakpoint, rawObject(part)[reqcommon.FieldPromptCacheBreakpoint])
			if err != nil {
				return nil, err
			}
			if !present {
				continue
			}
			partTTL, err := openAITTL(control[reqcommon.FieldTTL], ttl, apiType)
			if err != nil {
				return nil, err
			}
			var prefix map[string]any
			if i < len(items)-1 || j < len(content)-1 {
				prefix = cutAfter(body, field, items, i, j)
			}
			bps = append(bps, cacheBreakpoint{prefix: prefix, ttl: partTTL})
		}
	}
	if mode == openAICacheModeExplicit {
		return bps, nil
	}

	latest := -1
	for i, role := range roles {
		lastOfTools := role == roleTool && (i == len(roles)-1 || roles[i+1] != roleTool)
		if role == reqcommon.RoleUser || lastOfTools {
			latest = i
		}
	}
	switch {
	case latest == len(items)-1 || len(items) == 0:
		// A Responses string input is one user message.
		bps = append(bps, cacheBreakpoint{ttl: ttl})
	case latest >= 0:
		bps = append(bps, cacheBreakpoint{prefix: cutAfter(body, field, items, latest, -1), ttl: ttl})
	}

	developers := 0
	for developers < len(roles) && (roles[developers] == roleDeveloper || roles[developers] == reqcommon.RoleSystem) {
		developers++
	}
	switch {
	case developers > 0 && developers < len(items):
		bps = append(bps, cacheBreakpoint{prefix: cutAfter(body, field, items, developers-1, -1, placeholderTurn()), ttl: ttl})
	case developers == 0 && apiType == reqcommon.APITypeResponses && stringValue(body[reqcommon.FieldInstructions]) != "":
		prefix := maps.Clone(body)
		prefix[field] = []any{placeholderTurn()}
		bps = append(bps, cacheBreakpoint{prefix: prefix, ttl: ttl})
	}
	return bps, nil
}

// openAICacheOptions returns the request's prompt_cache_options mode and TTL,
// defaulting to implicit and 30 minutes.
func openAICacheOptions(body map[string]any, apiType reqcommon.APIType) (string, time.Duration, error) {
	options, present, err := objectValue(reqcommon.FieldPromptCacheOptions, body[reqcommon.FieldPromptCacheOptions])
	if err != nil || !present {
		return openAICacheModeImplicit, usage.OpenAIShortTTL, err
	}
	mode := openAICacheModeImplicit
	if v, present := options[reqcommon.FieldMode]; present && v != nil {
		mode, _ = v.(string)
		if mode != openAICacheModeImplicit && mode != openAICacheModeExplicit {
			return "", 0, fmt.Errorf("prompt_cache_options.mode must be %q or %q, got %v", openAICacheModeImplicit, openAICacheModeExplicit, v)
		}
	}
	ttl, err := openAITTL(options[reqcommon.FieldTTL], usage.OpenAIShortTTL, apiType)
	return mode, ttl, err
}

// openAITTL parses an OpenAI cache TTL. 12 hours is offered on the Responses
// API only.
func openAITTL(raw any, fallback time.Duration, apiType reqcommon.APIType) (time.Duration, error) {
	switch raw {
	case nil:
		return fallback, nil
	case openAITTLShort:
		return usage.OpenAIShortTTL, nil
	case openAITTLLong:
		if apiType != reqcommon.APITypeResponses {
			return 0, fmt.Errorf("a ttl of %q is supported on the Responses API only", openAITTLLong)
		}
		return usage.OpenAILongTTL, nil
	default:
		return 0, fmt.Errorf("ttl must be %q or %q, got %v", openAITTLShort, openAITTLLong, raw)
	}
}
