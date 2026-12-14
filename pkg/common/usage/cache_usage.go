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

package usage

import (
	"math"
	"net/http"
	"time"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
)

// The cache TTLs each API reports writes under.
const (
	MessagesShortTTL = 5 * time.Minute
	MessagesLongTTL  = time.Hour
	OpenAIShortTTL   = 30 * time.Minute
	OpenAILongTTL    = 12 * time.Hour
)

// CacheUsage is the prompt-cache accounting a response reports in place of
// the engine's.
type CacheUsage struct {
	// ReadTokens is the prompt tokens reported as read from the cache.
	ReadTokens int
	// Writes replaces the block's cache-write counts. nil keeps the block's
	// own; an empty map reports that nothing was written.
	Writes CacheWrites
}

// CacheWrites is the prompt tokens written to the cache, keyed by the TTL
// they were written with. A usage block reports only its API's two TTLs.
type CacheWrites map[time.Duration]int

// EngineUsage is what the engine's own usage block reported, read before any
// rewrite. A response with several usage blocks leaves the last one's.
type EngineUsage struct {
	// Reported is false until a usage block with a prompt count passed through.
	Reported bool
	// PromptTokens is the whole prompt, cached or not.
	PromptTokens int
	// CachedTokens is the prompt tokens the engine read from its cache. An
	// engine that omits its count, as vLLM does without
	// --enable-prompt-tokens-details, reports zero.
	CachedTokens int
}

// ObserveEngineUsage returns an Options.OnUsage observer that records an
// apiType usage block's counts into engine.
func ObserveEngineUsage(apiType reqcommon.APIType, engine *EngineUsage) func(block map[string]any) {
	return func(block map[string]any) {
		prompt, ok := PromptTokens(block)
		if !ok {
			return
		}
		var cached int
		if apiType == reqcommon.APITypeMessages {
			cached, _ = Count(block[reqcommon.FieldCacheReadInputTokens])
		} else {
			cached, _ = CachedTokens(block)
		}
		*engine = EngineUsage{Reported: true, PromptTokens: prompt, CachedTokens: cached}
	}
}

// setOpenAIUsage sets cached_tokens and, with writes, cache_write_tokens and
// its TTL split, in the details object; prompt_tokens and input_tokens already
// count both. Counts beyond the prompt are cut to fit.
func setOpenAIUsage(block map[string]any, cache CacheUsage, apiType reqcommon.APIType) bool {
	changed := setTokenCount(block, reqcommon.FieldCachedTokens, reqcommon.FieldCachedTokens, cache.ReadTokens)
	if !changed && apiType == reqcommon.APITypeResponses {
		// A Responses block with input_tokens and no details object.
		if _, ok := tokenDetails(block); !ok {
			if _, documented := block[reqcommon.FieldInputTokens]; documented {
				block[reqcommon.FieldInputTokensDetails] = map[string]any{reqcommon.FieldCachedTokens: cache.ReadTokens}
				changed = true
			}
		}
	}
	if cache.Writes == nil {
		return changed
	}
	details, ok := tokenDetails(block)
	if !ok {
		return changed
	}
	room := math.MaxInt
	if prompt, ok := Count(block[reqcommon.FieldPromptTokens]); ok {
		room = prompt - cache.ReadTokens
	} else if prompt, ok := Count(block[reqcommon.FieldInputTokens]); ok {
		room = prompt - cache.ReadTokens
	}
	room = max(room, 0)
	long := min(cache.Writes[OpenAILongTTL], room)
	short := min(cache.Writes[OpenAIShortTTL], room-long)
	details[reqcommon.FieldCacheWriteTokens] = long + short
	details[reqcommon.FieldCacheWriteTokensDetails] = map[string]any{
		reqcommon.FieldTTL30mTokens: short,
		reqcommon.FieldTTL12hTokens: long,
	}
	return true
}

// setMessagesUsage rewrites an Anthropic Messages usage block to report cache.
// The prompt is input_tokens + cache_read_input_tokens +
// cache_creation_input_tokens, and the rewrite keeps that sum.
func setMessagesUsage(block map[string]any, cache CacheUsage) bool {
	input, ok := Count(block[reqcommon.FieldInputTokens])
	if !ok {
		return false
	}
	read, _ := Count(block[reqcommon.FieldCacheReadInputTokens])
	written, _ := Count(block[reqcommon.FieldCacheCreationInputTokens])
	prompt := input + read + written

	newRead := min(cache.ReadTokens, prompt)
	newWritten := min(written, prompt-newRead)
	if cache.Writes != nil {
		oneHour := min(cache.Writes[MessagesLongTTL], prompt-newRead)
		fiveMinute := min(cache.Writes[MessagesShortTTL], prompt-newRead-oneHour)
		newWritten = oneHour + fiveMinute
		block[reqcommon.FieldCacheCreation] = map[string]any{
			reqcommon.FieldEphemeral5mInputTokens: fiveMinute,
			reqcommon.FieldEphemeral1hInputTokens: oneHour,
		}
	} else if newWritten != written {
		// The block's own split no longer sums to the cut write count.
		delete(block, reqcommon.FieldCacheCreation)
	}
	block[reqcommon.FieldCacheReadInputTokens] = newRead
	block[reqcommon.FieldCacheCreationInputTokens] = newWritten
	block[reqcommon.FieldInputTokens] = prompt - newRead - newWritten
	return true
}

// NewCacheUsageResponseWriter wraps w so that every usage block reports cache
// in the schema of apiType. When engine is not nil it receives the counts the
// engine reported, read before the rewrite; they are complete once the
// returned function has run.
func NewCacheUsageResponseWriter(
	w http.ResponseWriter, cache CacheUsage, apiType reqcommon.APIType, streaming bool, engine *EngineUsage,
) (http.ResponseWriter, func() error) {
	opts := Options{Cache: &cache, APIType: apiType}
	if engine != nil {
		opts.OnUsage = ObserveEngineUsage(apiType, engine)
	}
	return NewResponseWriter(w, opts, streaming)
}
