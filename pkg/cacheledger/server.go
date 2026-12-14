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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/llm-d/llm-d-router/pkg/cacheledger/api/gen"
)

// ServerConfig bounds what a client may ask of the ledger.
type ServerConfig struct {
	// DefaultTTL applies when a request names no TTL.
	DefaultTTL time.Duration
	// MaxTTL caps a requested TTL.
	MaxTTL time.Duration
	// MaxBlocks rejects requests carrying more hashes, bounding the work one
	// request can cause.
	MaxBlocks int
}

// Server implements the CacheLedger gRPC service over a Store.
type Server struct {
	gen.UnimplementedCacheLedgerServer
	store   Store
	cfg     ServerConfig
	metrics *serverMetrics
}

type serverMetrics struct {
	requests     *prometheus.CounterVec
	blocks       *prometheus.CounterVec
	matched      *prometheus.CounterVec
	latency      *prometheus.HistogramVec
	requestSize  *prometheus.HistogramVec
	requestedTTL *prometheus.HistogramVec
	hitRemaining *prometheus.HistogramVec
}

// Values of the result and mode labels. A request with breakpoints is matched
// in breakpoints mode, any other in prefix mode.
const (
	resultOK      = "ok"
	resultError   = "error"
	resultInvalid = "invalid"

	modePrefix      = "prefix"
	modeBreakpoints = "breakpoints"
)

// latencyBuckets spans 100us to about 0.8s, the range of a Redis round trip
// with its script.
var latencyBuckets = prometheus.ExponentialBuckets(0.0001, 2, 14)

// ttlBuckets spans the TTLs the OpenAI and Anthropic APIs offer, in seconds.
var ttlBuckets = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 43200, 86400}

// NewServer returns a Server over store whose metrics are registered on reg.
func NewServer(store Store, cfg ServerConfig, reg prometheus.Registerer) *Server {
	mode := []string{"mode"}
	m := &serverMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_d_cache_ledger_requests_total",
			Help: "MatchAndTouch calls by mode and result: ok, error (the store failed), or invalid (rejected before the store).",
		}, []string{"mode", "result"}),
		blocks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_d_cache_ledger_blocks_total",
			Help: "Block hashes matched against the store, after hashes past the last breakpoint are cut.",
		}, mode),
		matched: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_d_cache_ledger_matched_blocks_total",
			Help: "Block hashes reported as cached. Divided by blocks_total, the ledger's block hit rate.",
		}, mode),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "llm_d_cache_ledger_store_duration_seconds",
			Help:    "Store latency of one MatchAndTouch call.",
			Buckets: latencyBuckets,
		}, mode),
		requestSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "llm_d_cache_ledger_request_blocks",
			Help:    "Block hashes per MatchAndTouch call.",
			Buckets: prometheus.ExponentialBuckets(1, 4, 9),
		}, mode),
		requestedTTL: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "llm_d_cache_ledger_requested_ttl_seconds",
			Help:    "Retention requested, after defaulting and clamping: one observation per prefix-mode call, one per breakpoint.",
			Buckets: ttlBuckets,
		}, mode),
		hitRemaining: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "llm_d_cache_ledger_hit_remaining_ttl_seconds",
			Help:    "On a hit, how long the entry it ended on had left before the call refreshed it. Hits near zero would be lost to a shorter TTL.",
			Buckets: ttlBuckets,
		}, mode),
	}
	reg.MustRegister(m.requests, m.blocks, m.matched, m.latency, m.requestSize, m.requestedTTL, m.hitRemaining)
	return &Server{store: store, cfg: cfg, metrics: m}
}

// MatchAndTouch implements gen.CacheLedgerServer.
func (s *Server) MatchAndTouch(ctx context.Context, req *gen.MatchAndTouchRequest) (*gen.MatchAndTouchResponse, error) {
	mode := modePrefix
	if len(req.GetBreakpoints()) > 0 {
		mode = modeBreakpoints
	}
	resp, err := s.matchAndTouch(ctx, req, mode)
	if status.Code(err) == codes.InvalidArgument {
		s.metrics.requests.WithLabelValues(mode, resultInvalid).Inc()
	}
	return resp, err
}

func (s *Server) matchAndTouch(ctx context.Context, req *gen.MatchAndTouchRequest, mode string) (*gen.MatchAndTouchResponse, error) {
	if req.GetTenant() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant is required")
	}
	hashes := req.GetBlockHashes()
	if len(hashes) > s.cfg.MaxBlocks {
		return nil, status.Errorf(codes.InvalidArgument, "%d block hashes exceed the limit of %d", len(hashes), s.cfg.MaxBlocks)
	}

	bps, err := s.breakpoints(req.GetBreakpoints(), len(hashes))
	if err != nil {
		return nil, err
	}

	start := time.Now()
	var matched Match
	if len(bps) == 0 {
		ttl := s.ttl(req.GetTtlSeconds())
		s.metrics.requestedTTL.WithLabelValues(mode).Observe(ttl.Seconds())
		matched, err = s.store.MatchAndTouch(ctx, req.GetTenant(), hashes, ttl)
	} else {
		for _, bp := range bps {
			s.metrics.requestedTTL.WithLabelValues(mode).Observe(bp.TTL.Seconds())
		}
		hashes = hashes[:bps[len(bps)-1].Blocks]
		matched, err = s.store.MatchBreakpoints(ctx, req.GetTenant(), hashes, bps)
	}
	s.metrics.latency.WithLabelValues(mode).Observe(time.Since(start).Seconds())
	if err != nil {
		s.metrics.requests.WithLabelValues(mode, resultError).Inc()
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	s.metrics.requests.WithLabelValues(mode, resultOK).Inc()
	s.metrics.blocks.WithLabelValues(mode).Add(float64(len(hashes)))
	s.metrics.matched.WithLabelValues(mode).Add(float64(matched.Blocks))
	s.metrics.requestSize.WithLabelValues(mode).Observe(float64(len(hashes)))
	if matched.Blocks > 0 {
		s.metrics.hitRemaining.WithLabelValues(mode).Observe(matched.Remaining.Seconds())
	}
	return &gen.MatchAndTouchResponse{MatchedBlocks: uint32(matched.Blocks)}, nil //nolint:gosec // matched <= len(hashes) <= MaxBlocks
}

func (s *Server) ttl(seconds uint32) time.Duration {
	ttl := time.Duration(seconds) * time.Second
	if ttl == 0 {
		ttl = s.cfg.DefaultTTL
	}
	return min(ttl, s.cfg.MaxTTL)
}

// breakpoints validates the request's breakpoints and returns them sorted.
func (s *Server) breakpoints(in []*gen.Breakpoint, hashes int) ([]Breakpoint, error) {
	bps := make([]Breakpoint, 0, len(in))
	for _, bp := range in {
		blocks := int(bp.GetBlocks())
		if blocks < 1 || blocks > hashes {
			return nil, status.Errorf(codes.InvalidArgument, "breakpoint at %d blocks is outside the %d block hashes", blocks, hashes)
		}
		bps = append(bps, Breakpoint{Blocks: blocks, TTL: s.ttl(bp.GetTtlSeconds())})
	}
	slices.SortFunc(bps, func(a, b Breakpoint) int { return a.Blocks - b.Blocks })
	return bps, nil
}
