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
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/llm-d/llm-d-router/pkg/cacheledger"
	"github.com/llm-d/llm-d-router/pkg/cacheledger/api/gen"
	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/common/usage"

	"github.com/llm-d/llm-d-router/pkg/coordinator/gateway"
	coordmetrics "github.com/llm-d/llm-d-router/pkg/coordinator/metrics"
	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline"
)

const CacheLedgerStepName = "cache-ledger"

const (
	defaultCacheLedgerBlockSize          = 16
	defaultCacheLedgerTimeout            = 100 * time.Millisecond
	defaultCacheLedgerRenderTimeout      = 5 * time.Second
	defaultCacheLedgerRenderCacheSize    = 4096
	defaultCacheLedgerMinCacheableTokens = 1024
	defaultCacheLedgerTokensIncrement    = 128
	// maxGenerationPromptModels bounds the models whose generation prompt
	// is remembered, since the model name comes from the request.
	maxGenerationPromptModels = 256
)

// OpenAI caching modes the step can follow. Breakpoints is the current
// OpenAI behavior; prefix is that of models that cache every prefix.
const (
	openAICacheModeBreakpoints = "breakpoints"
	openAICacheModePrefix      = "prefix"
)

// Caching modes for every API. api follows each API's own rules; prefix
// caches every prefix whatever the API, as an engine's prefix cache does.
const (
	cacheModeAPI    = "api"
	cacheModePrefix = "prefix"
)

func init() {
	pipeline.Register(CacheLedgerStepName, NewCacheLedgerStep)
}

// CacheLedgerStep asks the cache ledger how much of the prompt the tenant sent
// within the retention window and records the answer for the decode step to
// report as the prompt-cache usage. It follows the caching rules of the API
// the request was sent to: see plan.
type CacheLedgerStep struct {
	client    gen.CacheLedgerClient
	blockSize int
	timeout   time.Duration
	// ttlSeconds is the prefix-mode retention. Zero selects the ledger's
	// default.
	ttlSeconds uint32
	// openAIPrefix caches every prefix of an OpenAI request instead of
	// following its breakpoints.
	openAIPrefix bool
	// allPrefix caches every prefix on every API, ignoring breakpoints.
	allPrefix bool
	// reportOnly records the ledger's answer in metrics without reporting it
	// to the client.
	reportOnly bool
	// tenantHeader names the request header the tenant is read from.
	tenantHeader string
	// defaultTenant accounts requests without a tenant header. Empty skips
	// them.
	defaultTenant string
	// tokensIncrement rounds a prefix-mode hit down to a multiple of itself.
	tokensIncrement int
	// minCacheableTokens drops shorter breakpoints, and prefix-mode hits.
	minCacheableTokens int
	// renderAddress is the renderer a breakpoint before the end of the prompt
	// is located with. Empty drops such breakpoints.
	renderAddress string
	renderClient  *http.Client
	// rendered remembers where a request prefix ended, so a prefix many
	// requests share, such as a system prompt, is rendered once.
	rendered *lru.Cache[uint64, renderedPrefix]
	// generationPrompts holds, by model, the tokens its chat template
	// appends to open the reply.
	generationPrompts *lru.Cache[string, []uint32]
}

func NewCacheLedgerStep(_ *gateway.Client, params map[string]any) (pipeline.Step, error) {
	address, err := paramString(params, "address")
	if err != nil {
		return nil, fmt.Errorf("%s: %w", CacheLedgerStepName, err)
	}
	if address == "" {
		return nil, fmt.Errorf("%s: address is required", CacheLedgerStepName)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", CacheLedgerStepName, err)
	}
	return newCacheLedgerStep(gen.NewCacheLedgerClient(conn), params)
}

func newCacheLedgerStep(client gen.CacheLedgerClient, params map[string]any) (*CacheLedgerStep, error) {
	s := &CacheLedgerStep{
		client:             client,
		blockSize:          defaultCacheLedgerBlockSize,
		timeout:            defaultCacheLedgerTimeout,
		tokensIncrement:    defaultCacheLedgerTokensIncrement,
		minCacheableTokens: defaultCacheLedgerMinCacheableTokens,
		renderClient:       &http.Client{Timeout: defaultCacheLedgerRenderTimeout},
		tenantHeader:       reqcommon.TenantHeaderKey,
	}
	if err := s.applyParams(params); err != nil {
		return nil, fmt.Errorf("%s: %w", CacheLedgerStepName, err)
	}
	return s, nil
}

func (s *CacheLedgerStep) applyParams(params map[string]any) error {
	positive := func(key string, dst *int) error {
		v, ok, err := paramInt(params, key)
		if err != nil {
			return err
		}
		if ok {
			if v <= 0 {
				return fmt.Errorf("%s must be positive, got %d", key, v)
			}
			*dst = v
		}
		return nil
	}
	positiveDuration := func(key string, dst *time.Duration) error {
		v, ok, err := paramDuration(params, key)
		if err != nil {
			return err
		}
		if ok {
			if v <= 0 {
				return fmt.Errorf("%s must be positive, got %s", key, v)
			}
			*dst = v
		}
		return nil
	}

	if err := positive("block_size", &s.blockSize); err != nil {
		return err
	}
	if err := positive("cached_tokens_increment", &s.tokensIncrement); err != nil {
		return err
	}
	if err := positiveDuration("timeout", &s.timeout); err != nil {
		return err
	}
	if err := positiveDuration("render_timeout", &s.renderClient.Timeout); err != nil {
		return err
	}
	if v, ok, err := paramDuration(params, "ttl"); err != nil {
		return err
	} else if ok {
		if v < time.Second || v.Seconds() > math.MaxUint32 {
			return fmt.Errorf("ttl must be between 1s and %ds, got %s", uint32(math.MaxUint32), v)
		}
		s.ttlSeconds = uint32(v.Seconds())
	}
	if v, ok, err := paramInt(params, "min_cacheable_tokens"); err != nil {
		return err
	} else if ok {
		if v < 0 {
			return fmt.Errorf("min_cacheable_tokens must be non-negative, got %d", v)
		}
		s.minCacheableTokens = v
	}
	mode, err := paramString(params, "openai_cache_mode")
	if err != nil {
		return err
	}
	switch mode {
	case "", openAICacheModeBreakpoints:
	case openAICacheModePrefix:
		s.openAIPrefix = true
	default:
		return fmt.Errorf("openai_cache_mode must be %q or %q, got %q", openAICacheModeBreakpoints, openAICacheModePrefix, mode)
	}
	cacheMode, err := paramString(params, "cache_mode")
	if err != nil {
		return err
	}
	switch cacheMode {
	case "", cacheModeAPI:
	case cacheModePrefix:
		s.allPrefix = true
	default:
		return fmt.Errorf("cache_mode must be %q or %q, got %q", cacheModeAPI, cacheModePrefix, cacheMode)
	}
	if v, ok, err := paramBool(params, "report_only"); err != nil {
		return err
	} else if ok {
		s.reportOnly = v
	}
	if v, err := paramString(params, "tenant_header"); err != nil {
		return err
	} else if v != "" {
		s.tenantHeader = v
	}
	if s.defaultTenant, err = paramString(params, "default_tenant"); err != nil {
		return err
	}
	if s.renderAddress, err = paramString(params, "render_address"); err != nil {
		return err
	}
	cacheSize := defaultCacheLedgerRenderCacheSize
	if err := positive("render_cache_size", &cacheSize); err != nil {
		return err
	}
	if s.rendered, err = lru.New[uint64, renderedPrefix](cacheSize); err != nil {
		return err
	}
	s.generationPrompts, err = lru.New[string, []uint32](maxGenerationPromptModels)
	return err
}

func (s *CacheLedgerStep) Name() string { return CacheLedgerStepName }

// Execute rejects a request whose caching fields its API would reject, and
// otherwise fails only when the client has gone. Without a tenant, tokens, or
// a ledger answer it leaves LedgerCacheUsage nil, and the client sees the
// cache counts the engine reported.
func (s *CacheLedgerStep) Execute(ctx context.Context, reqCtx *pipeline.RequestContext) error {
	logger := log.FromContext(ctx).WithName(CacheLedgerStepName)
	span := trace.SpanFromContext(ctx)
	route := coordmetrics.InferenceRoute(reqCtx.OriginalPath)
	result := func(r string) {
		coordmetrics.IncCacheLedgerRequests(route, r)
		span.SetAttributes(semconv.LLMDCoordinatorCacheLedgerResult(r))
	}

	apiType := reqcommon.DetectAPIType(reqCtx.OriginalPath)
	plan, err := s.plan(apiType, reqCtx.Body)
	if err != nil {
		result(coordmetrics.CacheLedgerRejected)
		return fmt.Errorf("%s: %w: %w", CacheLedgerStepName, err, pipeline.ErrBadRequest)
	}

	tenant := reqCtx.OriginalHeaders.Get(s.tenantHeader)
	if tenant == "" {
		tenant = s.defaultTenant
	}
	if tenant == "" {
		result(coordmetrics.CacheLedgerNoTenant)
		logger.V(logutil.DEBUG).Info("no tenant header, skipping")
		return nil
	}
	if len(reqCtx.TokenIDs) == 0 {
		result(coordmetrics.CacheLedgerNoTokens)
		logger.V(logutil.DEBUG).Info("no token IDs, skipping")
		return nil
	}

	start := time.Now()
	defer func() { coordmetrics.RecordCacheLedgerPhase(coordmetrics.CacheLedgerPhaseTotal, time.Since(start)) }()
	salt := stringValue(reqCtx.Body[reqcommon.FieldCacheSalt])
	media := make([]cacheledger.Media, 0, len(reqCtx.MultimodalEntries))
	for _, e := range reqCtx.MultimodalEntries {
		media = append(media, cacheledger.Media{Hash: e.Hash, Offset: e.Placeholder.Offset, Length: e.Placeholder.Length})
	}
	hashes := cacheledger.BlockHashes(reqCtx.Model, salt, reqCtx.TokenIDs, s.blockSize, media)

	var cache *usage.CacheUsage
	if plan.prefix {
		cache, err = s.matchPrefix(ctx, tenant, hashes, plan.ttlSeconds)
	} else {
		span.SetAttributes(semconv.LLMDCoordinatorCacheLedgerBreakpoints(len(plan.breakpoints)))
		cache, err = s.matchBreakpoints(ctx, reqCtx, apiType, tenant, hashes, plan.breakpoints)
	}
	if err != nil {
		result(coordmetrics.CacheLedgerLedgerError)
		if errors.Is(ctx.Err(), context.Canceled) {
			return fmt.Errorf("%s: %w", CacheLedgerStepName, ctx.Err())
		}
		logger.Error(err, "cache ledger call failed, reporting the engine's cache counts")
		return nil
	}
	reqCtx.LedgerCacheUsage = cache
	reqCtx.LedgerReportOnly = s.reportOnly

	result(coordmetrics.CacheLedgerAnswered)
	written := 0
	writes := make(map[string]int, len(cache.Writes))
	for ttl, n := range cache.Writes {
		writes[ttlLabel(ttl)] += n
		written += n
	}
	coordmetrics.RecordCacheLedgerTokens(reqCtx.Model, route, len(reqCtx.TokenIDs), cache.ReadTokens, writes)
	span.SetAttributes(semconv.LLMDCoordinatorCacheLedgerReadTokens(cache.ReadTokens), semconv.LLMDCoordinatorCacheLedgerWriteTokens(written))
	logger.V(logutil.DEBUG).Info("ledger answered", "blocks", len(hashes), "cacheReadTokens", cache.ReadTokens, "cacheWrites", writes)
	return nil
}

// ttlLabel formats a cache TTL as the APIs name it: 5m, 1h, 30m, 12h.
func ttlLabel(ttl time.Duration) string {
	if ttl%time.Hour == 0 {
		return fmt.Sprintf("%dh", ttl/time.Hour)
	}
	if ttl%time.Minute == 0 {
		return fmt.Sprintf("%dm", ttl/time.Minute)
	}
	return ttl.String()
}

// recordLedgerComparison records the ledger's and the engine's cache reads
// for a request the ledger answered, once its response is complete. On a
// disaggregated request the prefill worker's count is the engine's, since the
// decode worker's includes the KV transferred to it.
func recordLedgerComparison(reqCtx *pipeline.RequestContext, decode usage.EngineUsage) {
	if reqCtx.LedgerCacheUsage == nil {
		return
	}
	engine, reported := decode.CachedTokens, decode.Reported
	if reqCtx.PrefillCachedTokens != nil {
		engine, reported = *reqCtx.PrefillCachedTokens, true
	}
	if !reported {
		return
	}
	coordmetrics.RecordCacheLedgerComparison(reqCtx.Model, coordmetrics.InferenceRoute(reqCtx.OriginalPath),
		len(reqCtx.TokenIDs), reqCtx.LedgerCacheUsage.ReadTokens, engine)
}

// matchPrefix reports every retained prefix as cached, rounded down to
// tokensIncrement, and nothing below minCacheableTokens.
func (s *CacheLedgerStep) matchPrefix(ctx context.Context, tenant string, hashes []uint64, ttlSeconds uint32) (*usage.CacheUsage, error) {
	if len(hashes) == 0 {
		return &usage.CacheUsage{}, nil
	}
	resp, err := s.call(ctx, &gen.MatchAndTouchRequest{Tenant: tenant, BlockHashes: hashes, TtlSeconds: ttlSeconds})
	if err != nil {
		return nil, err
	}
	read := int(resp.GetMatchedBlocks()) * s.blockSize
	read -= read % s.tokensIncrement
	if read < s.minCacheableTokens {
		read = 0
	}
	return &usage.CacheUsage{ReadTokens: read}, nil
}

func (s *CacheLedgerStep) call(ctx context.Context, req *gen.MatchAndTouchRequest) (*gen.MatchAndTouchResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	call := coordmetrics.StartUpstreamCall(coordmetrics.UpstreamCacheLedger)
	defer func() {
		call.Done(ctx)
		coordmetrics.RecordCacheLedgerPhase(coordmetrics.CacheLedgerPhaseLedger, time.Since(start))
	}()
	return s.client.MatchAndTouch(callCtx, req)
}
