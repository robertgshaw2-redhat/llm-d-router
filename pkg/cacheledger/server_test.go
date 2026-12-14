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
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/llm-d/llm-d-router/pkg/cacheledger/api/gen"
)

type recordingStore struct {
	gotTTL    time.Duration
	gotHashes []uint64
	gotBPs    []Breakpoint
	matched   Match
	err       error
}

func (s *recordingStore) MatchAndTouch(_ context.Context, _ string, _ []uint64, ttl time.Duration) (Match, error) {
	s.gotTTL = ttl
	return s.matched, s.err
}

func (s *recordingStore) MatchBreakpoints(_ context.Context, _ string, hashes []uint64, bps []Breakpoint) (Match, error) {
	s.gotHashes, s.gotBPs = hashes, bps
	return s.matched, s.err
}

var testServerConfig = ServerConfig{DefaultTTL: 5 * time.Minute, MaxTTL: time.Hour, MaxBlocks: 4}

func TestServerResolvesTTL(t *testing.T) {
	tests := []struct {
		name       string
		ttlSeconds uint32
		want       time.Duration
	}{
		{name: "unset uses the default", ttlSeconds: 0, want: 5 * time.Minute},
		{name: "within bounds is kept", ttlSeconds: 600, want: 10 * time.Minute},
		{name: "above the maximum is clamped", ttlSeconds: 7200, want: time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &recordingStore{}
			srv := NewServer(store, testServerConfig, prometheus.NewRegistry())
			if _, err := srv.MatchAndTouch(context.Background(), &gen.MatchAndTouchRequest{
				Tenant: "a", BlockHashes: []uint64{1}, TtlSeconds: tt.ttlSeconds,
			}); err != nil {
				t.Fatalf("MatchAndTouch: %v", err)
			}
			if store.gotTTL != tt.want {
				t.Errorf("store TTL = %s, want %s", store.gotTTL, tt.want)
			}
		})
	}
}

func TestServerRejectsInvalidRequests(t *testing.T) {
	tests := []struct {
		name string
		req  *gen.MatchAndTouchRequest
	}{
		{name: "no tenant", req: &gen.MatchAndTouchRequest{BlockHashes: []uint64{1}}},
		{name: "too many blocks", req: &gen.MatchAndTouchRequest{Tenant: "a", BlockHashes: []uint64{1, 2, 3, 4, 5}}},
		{name: "breakpoint before the first block", req: &gen.MatchAndTouchRequest{
			Tenant: "a", BlockHashes: []uint64{1}, Breakpoints: []*gen.Breakpoint{{Blocks: 0}},
		}},
		{name: "breakpoint past the last block", req: &gen.MatchAndTouchRequest{
			Tenant: "a", BlockHashes: []uint64{1}, Breakpoints: []*gen.Breakpoint{{Blocks: 2}},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := NewServer(&recordingStore{}, testServerConfig, prometheus.NewRegistry())
			_, err := srv.MatchAndTouch(context.Background(), tt.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("error = %v, want InvalidArgument", err)
			}
		})
	}
}

func TestServerReportsStoreResults(t *testing.T) {
	store := &recordingStore{matched: Match{Blocks: 2, Remaining: 90 * time.Second}}
	srv := NewServer(store, testServerConfig, prometheus.NewRegistry())
	resp, err := srv.MatchAndTouch(context.Background(), &gen.MatchAndTouchRequest{Tenant: "a", BlockHashes: []uint64{1, 2, 3}})
	if err != nil {
		t.Fatalf("MatchAndTouch: %v", err)
	}
	if resp.GetMatchedBlocks() != 2 {
		t.Errorf("matched blocks = %d, want 2", resp.GetMatchedBlocks())
	}
	if got := testutil.ToFloat64(srv.metrics.blocks.WithLabelValues(modePrefix)); got != 3 {
		t.Errorf("blocks metric = %v, want 3", got)
	}
	if got := testutil.ToFloat64(srv.metrics.matched.WithLabelValues(modePrefix)); got != 2 {
		t.Errorf("matched metric = %v, want 2", got)
	}
	if got := histogramSum(t, srv.metrics.hitRemaining.WithLabelValues(modePrefix)); got != 90 {
		t.Errorf("hit remaining TTL sum = %v, want 90", got)
	}
	if got := histogramSum(t, srv.metrics.requestedTTL.WithLabelValues(modePrefix)); got != 300 {
		t.Errorf("requested TTL sum = %v, want the 300s default", got)
	}

	store.err = errors.New("redis down")
	if _, err := srv.MatchAndTouch(context.Background(), &gen.MatchAndTouchRequest{Tenant: "a", BlockHashes: []uint64{1}}); status.Code(err) != codes.Unavailable {
		t.Errorf("store failure returned %v, want Unavailable", err)
	}
	if got := testutil.ToFloat64(srv.metrics.requests.WithLabelValues(modePrefix, resultError)); got != 1 {
		t.Errorf("error requests metric = %v, want 1", got)
	}
	if _, err := srv.MatchAndTouch(context.Background(), &gen.MatchAndTouchRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("request without a tenant returned %v, want InvalidArgument", err)
	}
	if got := testutil.ToFloat64(srv.metrics.requests.WithLabelValues(modePrefix, resultInvalid)); got != 1 {
		t.Errorf("invalid requests metric = %v, want 1", got)
	}
}

func TestServerObservesEachBreakpointTTL(t *testing.T) {
	srv := NewServer(&recordingStore{}, testServerConfig, prometheus.NewRegistry())
	if _, err := srv.MatchAndTouch(context.Background(), &gen.MatchAndTouchRequest{
		Tenant:      "a",
		BlockHashes: []uint64{1, 2},
		Breakpoints: []*gen.Breakpoint{{Blocks: 1, TtlSeconds: 3600}, {Blocks: 2, TtlSeconds: 300}},
	}); err != nil {
		t.Fatalf("MatchAndTouch: %v", err)
	}
	if got := histogramSum(t, srv.metrics.requestedTTL.WithLabelValues(modeBreakpoints)); got != 3900 {
		t.Errorf("requested TTL sum = %v, want 3900", got)
	}
}

func histogramSum(t *testing.T, o prometheus.Observer) float64 {
	t.Helper()
	var m dto.Metric
	if err := o.(prometheus.Metric).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleSum()
}

func TestServerPassesBreakpointsSortedAndTruncatesHashes(t *testing.T) {
	store := &recordingStore{}
	srv := NewServer(store, testServerConfig, prometheus.NewRegistry())
	if _, err := srv.MatchAndTouch(context.Background(), &gen.MatchAndTouchRequest{
		Tenant:      "a",
		BlockHashes: []uint64{1, 2, 3, 4},
		Breakpoints: []*gen.Breakpoint{{Blocks: 3}, {Blocks: 1, TtlSeconds: 7200}},
	}); err != nil {
		t.Fatalf("MatchAndTouch: %v", err)
	}
	if want := []uint64{1, 2, 3}; !slices.Equal(store.gotHashes, want) {
		t.Errorf("store hashes = %v, want %v: hashes after the last breakpoint must not be recorded", store.gotHashes, want)
	}
	want := []Breakpoint{{Blocks: 1, TTL: time.Hour}, {Blocks: 3, TTL: 5 * time.Minute}}
	if !slices.Equal(store.gotBPs, want) {
		t.Errorf("store breakpoints = %v, want %v", store.gotBPs, want)
	}
}
