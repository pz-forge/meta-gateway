package proxy

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

// A client that cycles through made-up model names on a route without an
// upstream mapping used to grow the error/latency EWMA tables forever: the
// model key is the raw request string. The tables must stay bounded.
func TestObserveErrorAndLatencyBoundTrackedModels(t *testing.T) {
	s := &Service{now: time.Now}
	total := maxChannelModelStats * 3
	for i := 0; i < total; i++ {
		model := fmt.Sprintf("made-up-model-%d", i)
		s.observeError(1, model)
		s.observeLatency(1, model, 100)
	}
	if got := len(s.errorEMA); got > maxChannelModelStats {
		t.Fatalf("errorEMA grew to %d entries, want <= %d", got, maxChannelModelStats)
	}
	if got := len(s.latencyEMA); got > maxChannelModelStats {
		t.Fatalf("latencyEMA grew to %d entries, want <= %d", got, maxChannelModelStats)
	}
	// Trimming forgets old samples but must never swallow a fresh observation.
	s.observeError(1, "kept-model")
	if _, ok := s.ChannelErrorRate(1, "kept-model"); !ok {
		t.Fatal("fresh error observation missing after trim")
	}
	s.observeLatency(1, "kept-model", 42)
	if _, ok := s.ChannelLatency(1, "kept-model"); !ok {
		t.Fatal("fresh latency observation missing after trim")
	}
}

func TestObserveRateLimitHeadersBoundsSnapshots(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}
	header := http.Header{
		"X-Ratelimit-Limit-Requests":     []string{"60"},
		"X-Ratelimit-Remaining-Requests": []string{"59"},
	}
	for i := 0; i < maxRateLimitSnapshots*3; i++ {
		s.observeRateLimitHeaders(1, fmt.Sprintf("made-up-model-%d", i), header)
	}
	if got := len(s.rateLimits); got > maxRateLimitSnapshots {
		t.Fatalf("rateLimits grew to %d entries, want <= %d", got, maxRateLimitSnapshots)
	}
	s.observeRateLimitHeaders(1, "kept-model", header)
	if _, ok := s.rateLimits[channelModel{channelID: 1, model: normalizeCooldownModel("kept-model")}]; !ok {
		t.Fatal("fresh rate-limit snapshot missing after trim")
	}
}

func TestRateLimitSnapshotsDropStaleObservations(t *testing.T) {
	clock := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return clock }}
	header := http.Header{"X-Ratelimit-Limit-Requests": []string{"60"}}
	for i := 0; i < maxRateLimitSnapshots; i++ {
		s.observeRateLimitHeaders(1, fmt.Sprintf("stale-model-%d", i), header)
	}
	clock = clock.Add(rateLimitSnapshotTTL + time.Hour)
	s.observeRateLimitHeaders(1, "fresh-model", header)
	if got := len(s.rateLimits); got != 1 {
		t.Fatalf("rateLimits kept %d entries after TTL trim, want 1", got)
	}
	if _, ok := s.rateLimits[channelModel{channelID: 1, model: normalizeCooldownModel("fresh-model")}]; !ok {
		t.Fatal("fresh snapshot missing after TTL trim")
	}
}
