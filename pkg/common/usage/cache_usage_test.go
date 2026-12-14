/*
Copyright 2025 The llm-d Authors.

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
	"encoding/json"
	"net/http/httptest"
	"testing"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
)

// rewriteDocument applies a cache-ledger rewrite to a complete body.
func rewriteDocument(body []byte, cache CacheUsage, apiType reqcommon.APIType) []byte {
	return (&cachedTokensUsageRewriter{cache: &cache, apiType: apiType}).process(body)
}

func TestMessagesUsageRewrite(t *testing.T) {
	tests := []struct {
		name  string
		cache CacheUsage
		body  string
		want  string
	}{
		{
			name:  "engine reported no cache fields",
			cache: CacheUsage{ReadTokens: 48},
			body:  `{"usage":{"input_tokens":64,"output_tokens":4}}`,
			want:  `{"usage":{"cache_creation_input_tokens":0,"cache_read_input_tokens":48,"input_tokens":16,"output_tokens":4}}`,
		},
		{
			name:  "engine counts are replaced and the prompt is kept",
			cache: CacheUsage{ReadTokens: 48},
			body:  `{"usage":{"cache_creation_input_tokens":4,"cache_read_input_tokens":10,"input_tokens":50,"output_tokens":4}}`,
			want:  `{"usage":{"cache_creation_input_tokens":4,"cache_read_input_tokens":48,"input_tokens":12,"output_tokens":4}}`,
		},
		{
			name:  "writes set the creation counts and their split",
			cache: CacheUsage{ReadTokens: 32, Writes: CacheWrites{MessagesShortTTL: 16, MessagesLongTTL: 8}},
			body:  `{"usage":{"cache_read_input_tokens":60,"input_tokens":40,"output_tokens":4}}`,
			want: `{"usage":{"cache_creation":{"ephemeral_1h_input_tokens":8,"ephemeral_5m_input_tokens":16},` +
				`"cache_creation_input_tokens":24,"cache_read_input_tokens":32,"input_tokens":44,"output_tokens":4}}`,
		},
		{
			name:  "counts beyond the prompt are cut to fit",
			cache: CacheUsage{ReadTokens: 50, Writes: CacheWrites{MessagesShortTTL: 30, MessagesLongTTL: 10}},
			body:  `{"usage":{"input_tokens":64,"output_tokens":4}}`,
			want: `{"usage":{"cache_creation":{"ephemeral_1h_input_tokens":10,"ephemeral_5m_input_tokens":4},` +
				`"cache_creation_input_tokens":14,"cache_read_input_tokens":50,"input_tokens":0,"output_tokens":4}}`,
		},
		{
			name:  "a cut engine write count drops its stale split",
			cache: CacheUsage{ReadTokens: 60},
			body:  `{"usage":{"cache_creation":{"ephemeral_5m_input_tokens":20},"cache_creation_input_tokens":20,"input_tokens":44}}`,
			want:  `{"usage":{"cache_creation_input_tokens":4,"cache_read_input_tokens":60,"input_tokens":0}}`,
		},
		{
			name:  "message_start carries its usage under message",
			cache: CacheUsage{ReadTokens: 48},
			body:  `{"message":{"usage":{"input_tokens":64,"output_tokens":1}},"type":"message_start"}`,
			want:  `{"message":{"usage":{"cache_creation_input_tokens":0,"cache_read_input_tokens":48,"input_tokens":16,"output_tokens":1}},"type":"message_start"}`,
		},
		{
			name:  "an OpenAI-shaped block is left alone",
			cache: CacheUsage{ReadTokens: 48},
			body:  `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cached_tokens":49}}}`,
			want:  `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cached_tokens":49}}}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := string(rewriteDocument([]byte(test.body), test.cache, reqcommon.APITypeMessages))
			if got != test.want {
				t.Errorf("got  %s\nwant %s", got, test.want)
			}
		})
	}
}

func TestCacheUsageResponseWriter_RewritesStreamedMessagesEvents(t *testing.T) {
	var engine EngineUsage
	recorder := httptest.NewRecorder()
	recorder.Header().Set("Content-Type", "text/event-stream")
	writer, finalize := NewCacheUsageResponseWriter(recorder, CacheUsage{ReadTokens: 48}, reqcommon.APITypeMessages, true, &engine)

	writeChunk(t, writer, "event: message_start\n"+
		`data: {"type":"message_start","message":{"usage":{"input_tokens":64,"output_tokens":1}}}`+"\n\n"+
		"event: content_block_delta\n"+
		`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}`+"\n\n"+
		"event: message_delta\n"+
		`data: {"type":"message_delta","usage":{"input_tokens":64,"output_tokens":4}}`+"\n\n")
	if err := finalize(); err != nil {
		t.Fatal(err)
	}

	want := "event: message_start\n" +
		`data: {"message":{"usage":{"cache_creation_input_tokens":0,"cache_read_input_tokens":48,"input_tokens":16,"output_tokens":1}},"type":"message_start"}` + "\n\n" +
		"event: content_block_delta\n" +
		`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}` + "\n\n" +
		"event: message_delta\n" +
		`data: {"type":"message_delta","usage":{"cache_creation_input_tokens":0,"cache_read_input_tokens":48,"input_tokens":16,"output_tokens":4}}` + "\n\n"
	if got := recorder.Body.String(); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if want := (EngineUsage{Reported: true, PromptTokens: 64}); engine != want {
		t.Errorf("engine usage = %+v, want %+v", engine, want)
	}
}

func TestCacheUsageResponseWriter_ObservesTheEngineCountsBeforeTheRewrite(t *testing.T) {
	tests := []struct {
		name    string
		apiType reqcommon.APIType
		body    string
		want    EngineUsage
	}{
		{
			name:    "chat completions",
			apiType: reqcommon.APITypeChatCompletions,
			body:    `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cached_tokens":49}}}`,
			want:    EngineUsage{Reported: true, PromptTokens: 64, CachedTokens: 49},
		},
		{
			name:    "chat completions without details",
			apiType: reqcommon.APITypeChatCompletions,
			body:    `{"usage":{"prompt_tokens":64,"prompt_tokens_details":null}}`,
			want:    EngineUsage{Reported: true, PromptTokens: 64},
		},
		{
			name:    "messages",
			apiType: reqcommon.APITypeMessages,
			body:    `{"usage":{"cache_creation_input_tokens":4,"cache_read_input_tokens":40,"input_tokens":20}}`,
			want:    EngineUsage{Reported: true, PromptTokens: 64, CachedTokens: 40},
		},
		{
			name:    "no usage",
			apiType: reqcommon.APITypeChatCompletions,
			body:    `{"choices":[]}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var engine EngineUsage
			writer, finalize := NewCacheUsageResponseWriter(httptest.NewRecorder(), CacheUsage{ReadTokens: 7}, tt.apiType, false, &engine)
			writeChunk(t, writer, tt.body)
			if err := finalize(); err != nil {
				t.Fatal(err)
			}
			if engine != tt.want {
				t.Errorf("engine usage = %+v, want %+v", engine, tt.want)
			}
		})
	}
}

func TestOpenAIUsageRewrite(t *testing.T) {
	writes := CacheWrites{OpenAIShortTTL: 16, OpenAILongTTL: 8}
	tests := []struct {
		name    string
		apiType reqcommon.APIType
		cache   CacheUsage
		body    string
		want    string
	}{
		{
			name:    "chat completions writes",
			apiType: reqcommon.APITypeChatCompletions,
			cache:   CacheUsage{ReadTokens: 32, Writes: writes},
			body:    `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cached_tokens":49}}}`,
			want: `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cache_write_tokens":24,` +
				`"cache_write_tokens_details":{"ttl_12h_tokens":8,"ttl_30m_tokens":16},"cached_tokens":32}}}`,
		},
		{
			name:    "an empty write map reports no writes",
			apiType: reqcommon.APITypeChatCompletions,
			cache:   CacheUsage{ReadTokens: 0, Writes: CacheWrites{}},
			body:    `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cached_tokens":49}}}`,
			want: `{"usage":{"prompt_tokens":64,"prompt_tokens_details":{"cache_write_tokens":0,` +
				`"cache_write_tokens_details":{"ttl_12h_tokens":0,"ttl_30m_tokens":0},"cached_tokens":0}}}`,
		},
		{
			name:    "writes beyond the prompt are cut to fit",
			apiType: reqcommon.APITypeResponses,
			cache:   CacheUsage{ReadTokens: 50, Writes: writes},
			body:    `{"usage":{"input_tokens":64,"input_tokens_details":{"cached_tokens":0}}}`,
			want: `{"usage":{"input_tokens":64,"input_tokens_details":{"cache_write_tokens":14,` +
				`"cache_write_tokens_details":{"ttl_12h_tokens":8,"ttl_30m_tokens":6},"cached_tokens":50}}}`,
		},
		{
			name:    "responses usage without details gets input_tokens_details",
			apiType: reqcommon.APITypeResponses,
			cache:   CacheUsage{ReadTokens: 32},
			body:    `{"usage":{"input_tokens":64,"input_tokens_details":null}}`,
			want:    `{"usage":{"input_tokens":64,"input_tokens_details":{"cached_tokens":32}}}`,
		},
		{
			name:    "streamed responses terminal event",
			apiType: reqcommon.APITypeResponses,
			cache:   CacheUsage{ReadTokens: 32},
			body:    `{"response":{"usage":{"input_tokens":64,"input_tokens_details":{"cached_tokens":16}}},"type":"response.completed"}`,
			want:    `{"response":{"usage":{"input_tokens":64,"input_tokens_details":{"cached_tokens":32}}},"type":"response.completed"}`,
		},
		{
			name:    "chat completions usage without details is not given input_tokens_details",
			apiType: reqcommon.APITypeChatCompletions,
			cache:   CacheUsage{ReadTokens: 32},
			body:    `{"usage":{"input_tokens":64}}`,
			want:    `{"usage":{"input_tokens":64}}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := string(rewriteDocument([]byte(test.body), test.cache, test.apiType))
			if got != test.want {
				t.Errorf("got  %s\nwant %s", got, test.want)
			}
		})
	}
}

// FuzzUsageRewrite rewrites arbitrary response documents. The rewrite must not
// panic, must keep a JSON document JSON, and on the Messages API must keep a
// usage block's prompt total and never report more cached than that prompt.
func FuzzUsageRewrite(f *testing.F) {
	for _, seed := range []string{
		`{"usage":{"input_tokens":64,"output_tokens":4}}`,
		`{"usage":{"cache_creation_input_tokens":4,"cache_read_input_tokens":10,"input_tokens":50}}`,
		`{"message":{"usage":{"input_tokens":64}},"type":"message_start"}`,
		`{"usage":{"prompt_tokens":64,"prompt_tokens_details":null}}`,
		`{"response":{"usage":{"input_tokens":-3,"input_tokens_details":{"cached_tokens":1e30}}}}`,
		`{"usage":{"input_tokens":"x","cache_read_input_tokens":[]}}`,
		"data: {\"usage\":{\"input_tokens\":5}}\n\ndata: [DONE]\n",
	} {
		f.Add([]byte(seed), 48, 16, 8)
	}
	f.Fuzz(func(t *testing.T, body []byte, read, short, long int) {
		cache := CacheUsage{ReadTokens: read, Writes: CacheWrites{MessagesShortTTL: short, MessagesLongTTL: long, OpenAIShortTTL: short, OpenAILongTTL: long}}
		for _, apiType := range []reqcommon.APIType{reqcommon.APITypeMessages, reqcommon.APITypeChatCompletions, reqcommon.APITypeResponses} {
			got := rewriteDocument(body, cache, apiType)
			if json.Valid(body) && !json.Valid(got) {
				t.Fatalf("%s: rewrite of a JSON document is not JSON: %s", apiType, got)
			}
			if apiType != reqcommon.APITypeMessages || read < 0 || short < 0 || long < 0 {
				continue
			}
			var before, after map[string]any
			if json.Unmarshal(body, &before) != nil || json.Unmarshal(got, &after) != nil {
				continue
			}
			in, ok := before[reqcommon.FieldUsage].(map[string]any)
			if !ok {
				continue
			}
			out, _ := after[reqcommon.FieldUsage].(map[string]any)
			sum := func(b map[string]any) (total, cached int, ok bool) {
				input, ok := Count(b[reqcommon.FieldInputTokens])
				r, _ := Count(b[reqcommon.FieldCacheReadInputTokens])
				w, _ := Count(b[reqcommon.FieldCacheCreationInputTokens])
				return input + r + w, r, ok
			}
			prompt, _, ok := sum(in)
			if !ok || prompt < 0 {
				continue
			}
			total, cached, _ := sum(out)
			if total != prompt || cached > prompt {
				t.Fatalf("prompt %d became %d with %d cached: %s -> %s", prompt, total, cached, body, got)
			}
		}
	})
}
