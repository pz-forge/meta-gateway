package proxy

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// TimeoutRule overrides one or more attempt timeouts. Zero fields inherit the
// next layer (model rule → default rule → channels.non_stream_timeout_seconds
// → process default).
type TimeoutRule struct {
	FirstByteSeconds int `json:"first_byte_seconds,omitempty"`
	IdleSeconds      int `json:"idle_seconds,omitempty"`
	TotalSeconds     int `json:"total_seconds,omitempty"`
}

// TimeoutPolicy is a channel's per-model timeout configuration (borrowed from
// uni-api's timeout_policy):
//
//	{
//	  "default": {"first_byte_seconds": 90, "idle_seconds": 300, "total_seconds": 600},
//	  "models": {"claude-opus-*": {"first_byte_seconds": 180, "idle_seconds": 600}}
//	}
type TimeoutPolicy struct {
	Default *TimeoutRule           `json:"default,omitempty"`
	Models  map[string]TimeoutRule `json:"models,omitempty"`
}

// AttemptTimeouts is the resolved timeout set for one upstream attempt.
type AttemptTimeouts struct {
	FirstByte time.Duration
	Idle      time.Duration
	Total     time.Duration // 0 = no non-stream budget override
}

// ParseTimeoutPolicy decodes a channel's timeout_policy value. Empty, "{}" and
// "null" mean "no policy".
func ParseTimeoutPolicy(raw string) (*TimeoutPolicy, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return nil, nil
	}
	var policy TimeoutPolicy
	if err := json.Unmarshal([]byte(trimmed), &policy); err != nil {
		return nil, fmt.Errorf("timeout_policy must be a JSON object: %w", err)
	}
	return &policy, nil
}

// ValidateTimeoutPolicy checks a channel's timeout_policy value.
func ValidateTimeoutPolicy(raw string) error {
	policy, err := ParseTimeoutPolicy(raw)
	if err != nil || policy == nil {
		return err
	}
	if policy.Default != nil {
		if err := validateTimeoutRule(*policy.Default); err != nil {
			return fmt.Errorf("timeout_policy.default: %w", err)
		}
	}
	for pattern, rule := range policy.Models {
		if strings.TrimSpace(pattern) == "" {
			return fmt.Errorf("timeout_policy.models: empty model pattern")
		}
		if err := validateTimeoutRule(rule); err != nil {
			return fmt.Errorf("timeout_policy.models[%q]: %w", pattern, err)
		}
	}
	return nil
}

func validateTimeoutRule(rule TimeoutRule) error {
	if rule.FirstByteSeconds < 0 {
		return fmt.Errorf("first_byte_seconds must be >= 0")
	}
	if rule.IdleSeconds < 0 {
		return fmt.Errorf("idle_seconds must be >= 0")
	}
	if rule.TotalSeconds < 0 {
		return fmt.Errorf("total_seconds must be >= 0")
	}
	return nil
}

// ResolveAttemptTimeouts layers a channel's timeout_policy over the channel's
// non_stream_timeout_seconds and the process defaults. Model patterns use the
// payload_rules glob language; the longest matching pattern wins, and a rule is
// matched against the upstream model first and the client-facing model name
// second, so both aliases and real model names work.
func ResolveAttemptTimeouts(ch *domain.Channel, effectiveModel, requestModel string) AttemptTimeouts {
	out := AttemptTimeouts{
		FirstByte: streamFirstByteTimeout,
		Idle:      streamIdleTimeout,
	}
	if ch == nil {
		return out
	}
	if ch.NonStreamTimeoutSeconds > 0 {
		out.Total = time.Duration(ch.NonStreamTimeoutSeconds) * time.Second
	}
	policy, err := ParseTimeoutPolicy(ch.TimeoutPolicy)
	if err != nil || policy == nil {
		return out
	}
	apply := func(rule TimeoutRule) {
		if rule.FirstByteSeconds > 0 {
			out.FirstByte = time.Duration(rule.FirstByteSeconds) * time.Second
		}
		if rule.IdleSeconds > 0 {
			out.Idle = time.Duration(rule.IdleSeconds) * time.Second
		}
		if rule.TotalSeconds > 0 {
			out.Total = time.Duration(rule.TotalSeconds) * time.Second
		}
	}
	if policy.Default != nil {
		apply(*policy.Default)
	}
	if len(policy.Models) > 0 {
		patterns := make([]string, 0, len(policy.Models))
		for pattern := range policy.Models {
			patterns = append(patterns, pattern)
		}
		sort.Strings(patterns)
		bestPattern := ""
		var bestRule TimeoutRule
		for _, pattern := range patterns {
			if !globMatch(pattern, effectiveModel) && !globMatch(pattern, requestModel) {
				continue
			}
			// Longest match = most specific rule; ties keep the first in lexical
			// order so resolution is deterministic.
			if len(pattern) > len(bestPattern) {
				bestPattern = pattern
				bestRule = policy.Models[pattern]
			}
		}
		if bestPattern != "" {
			apply(bestRule)
		}
	}
	return out
}

// RelaxFirstByteForReasoning multiplies the resolved first-byte timeout for
// reasoning requests (reasoning_effort / thinking) so long thinking pauses do
// not trip the 30s default. An explicit timeout_policy first_byte_seconds
// already changed out.FirstByte away from the process default and is left
// untouched — operator intent wins. multiplier <= 1 disables relaxation.
func RelaxFirstByteForReasoning(t AttemptTimeouts, multiplier int) AttemptTimeouts {
	if multiplier <= 1 || t.FirstByte != streamFirstByteTimeout {
		return t
	}
	t.FirstByte = time.Duration(multiplier) * t.FirstByte
	return t
}
