package proxy

import (
	"net/http"
	"sort"
	"strings"
	"time"
)

const (
	// maxRateLimitSnapshots bounds the observation-only rate-limit table. Each
	// snapshot keeps the raw header map, so one row costs far more than a plain
	// EWMA sample; a lower cap than maxChannelModelStats keeps the table small.
	maxRateLimitSnapshots = 1024
	// rateLimitSnapshotTTL is how long an untouched snapshot stays useful.
	rateLimitSnapshotTTL = 24 * time.Hour
)

// RateLimitSnapshot is the last observed upstream rate-limit telemetry for one
// (channel, model) pair. It is observation only: the relay never throttles
// requests from these values, it just keeps them visible to operators.
type RateLimitSnapshot struct {
	ChannelID         int64             `json:"channel_id"`
	Model             string            `json:"model"`
	ObservedAt        time.Time         `json:"observed_at"`
	LimitRequests     string            `json:"limit_requests,omitempty"`
	RemainingRequests string            `json:"remaining_requests,omitempty"`
	ResetRequests     string            `json:"reset_requests,omitempty"`
	LimitTokens       string            `json:"limit_tokens,omitempty"`
	RemainingTokens   string            `json:"remaining_tokens,omitempty"`
	ResetTokens       string            `json:"reset_tokens,omitempty"`
	RetryAfter        string            `json:"retry_after,omitempty"`
	Headers           map[string]string `json:"headers,omitempty"`
}

// observeRateLimitHeaders records any rate-limit telemetry on an upstream
// response. A response without such headers is ignored (the previous snapshot
// is kept, so "last seen" never gets blanked by an upstream that omits them).
func (s *Service) observeRateLimitHeaders(channelID int64, model string, header http.Header) {
	if channelID <= 0 || header == nil {
		return
	}
	collected := make(map[string]string)
	for name, values := range header {
		lower := strings.ToLower(name)
		if !strings.Contains(lower, "ratelimit") && lower != "retry-after" {
			continue
		}
		if len(values) == 0 || strings.TrimSpace(values[0]) == "" {
			continue
		}
		collected[lower] = strings.TrimSpace(values[0])
	}
	if len(collected) == 0 {
		return
	}
	pick := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := collected[k]; ok && v != "" {
				return v
			}
		}
		return ""
	}
	snap := RateLimitSnapshot{
		ChannelID:         channelID,
		Model:             strings.TrimSpace(model),
		ObservedAt:        s.now().UTC(),
		LimitRequests:     pick("x-ratelimit-limit-requests", "anthropic-ratelimit-requests-limit", "x-ratelimit-limit"),
		RemainingRequests: pick("x-ratelimit-remaining-requests", "anthropic-ratelimit-requests-remaining", "x-ratelimit-remaining"),
		ResetRequests:     pick("x-ratelimit-reset-requests", "anthropic-ratelimit-requests-reset", "x-ratelimit-reset-requests-ms"),
		LimitTokens:       pick("x-ratelimit-limit-tokens", "anthropic-ratelimit-tokens-limit", "anthropic-ratelimit-input-tokens-limit", "anthropic-ratelimit-output-tokens-limit"),
		RemainingTokens:   pick("x-ratelimit-remaining-tokens", "anthropic-ratelimit-tokens-remaining", "anthropic-ratelimit-input-tokens-remaining", "anthropic-ratelimit-output-tokens-remaining"),
		ResetTokens:       pick("x-ratelimit-reset-tokens", "anthropic-ratelimit-tokens-reset", "anthropic-ratelimit-input-tokens-reset", "anthropic-ratelimit-output-tokens-reset"),
		RetryAfter:        pick("retry-after"),
		Headers:           collected,
	}
	key := channelModel{channelID: channelID, model: normalizeCooldownModel(model)}
	s.rateLimitMu.Lock()
	if s.rateLimits == nil {
		s.rateLimits = make(map[channelModel]RateLimitSnapshot)
	}
	s.rateLimits[key] = snap
	s.trimRateLimitsLocked(snap.ObservedAt)
	s.rateLimitMu.Unlock()
}

// trimRateLimitsLocked keeps the observation-only snapshot table bounded. It
// first drops snapshots older than rateLimitSnapshotTTL, then halves whatever is
// left when the table is still above maxRateLimitSnapshots. The model key comes
// from the client when a route has no upstream mapping, so without this the
// table would grow for the life of the process. Caller must hold rateLimitMu.
func (s *Service) trimRateLimitsLocked(now time.Time) {
	if len(s.rateLimits) <= maxRateLimitSnapshots {
		return
	}
	for key, snap := range s.rateLimits {
		if now.Sub(snap.ObservedAt) > rateLimitSnapshotTTL {
			delete(s.rateLimits, key)
		}
	}
	for key := range s.rateLimits {
		if len(s.rateLimits) <= maxRateLimitSnapshots/2 {
			break
		}
		delete(s.rateLimits, key)
	}
}

// RateLimitSnapshots returns the latest observed rate-limit telemetry for every
// (channel, model), newest observation first.
func (s *Service) RateLimitSnapshots() []RateLimitSnapshot {
	s.rateLimitMu.Lock()
	out := make([]RateLimitSnapshot, 0, len(s.rateLimits))
	for _, snap := range s.rateLimits {
		out = append(out, snap)
	}
	s.rateLimitMu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].ObservedAt.Equal(out[j].ObservedAt) {
			if out[i].ChannelID == out[j].ChannelID {
				return out[i].Model < out[j].Model
			}
			return out[i].ChannelID < out[j].ChannelID
		}
		return out[i].ObservedAt.After(out[j].ObservedAt)
	})
	return out
}
