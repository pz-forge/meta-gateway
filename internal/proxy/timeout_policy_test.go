package proxy

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestResolveAttemptTimeouts(t *testing.T) {
	// No policy: process defaults, channel non-stream timeout applies.
	ch := &domain.Channel{NonStreamTimeoutSeconds: 45}
	got := ResolveAttemptTimeouts(ch, "gpt-4o", "gpt-4o")
	if got.FirstByte != streamFirstByteTimeout || got.Idle != streamIdleTimeout {
		t.Fatalf("defaults: first=%v idle=%v", got.FirstByte, got.Idle)
	}
	if got.Total != 45*time.Second {
		t.Fatalf("total = %v, want 45s", got.Total)
	}

	// Default rule overrides, then the most specific matching model rule wins.
	ch.TimeoutPolicy = `{
		"default": {"first_byte_seconds": 90, "idle_seconds": 300},
		"models": {
			"claude-*": {"first_byte_seconds": 120},
			"claude-opus-*": {"first_byte_seconds": 180, "idle_seconds": 600, "total_seconds": 900}
		}
	}`
	got = ResolveAttemptTimeouts(ch, "claude-opus-4", "claude-opus-4")
	if got.FirstByte != 180*time.Second || got.Idle != 600*time.Second || got.Total != 900*time.Second {
		t.Fatalf("model rule: %+v", got)
	}
	// A less specific model still matches the broader glob and inherits the
	// default's idle timeout.
	got = ResolveAttemptTimeouts(ch, "claude-haiku-4", "claude-haiku-4")
	if got.FirstByte != 120*time.Second || got.Idle != 300*time.Second || got.Total != 45*time.Second {
		t.Fatalf("glob rule: %+v", got)
	}
	// Unmatched model keeps the default rule only.
	got = ResolveAttemptTimeouts(ch, "gpt-4o", "gpt-4o")
	if got.FirstByte != 90*time.Second || got.Idle != 300*time.Second {
		t.Fatalf("default rule: %+v", got)
	}

	// The rule can match either the upstream model or the client-facing alias.
	ch.TimeoutPolicy = `{"models": {"my-alias": {"total_seconds": 600}}}`
	got = ResolveAttemptTimeouts(ch, "deepseek-r1", "my-alias")
	if got.Total != 600*time.Second {
		t.Fatalf("alias match: %+v", got)
	}

	// Malformed JSON is ignored (validation rejects it at write time).
	ch.TimeoutPolicy = `{broken`
	got = ResolveAttemptTimeouts(ch, "gpt-4o", "gpt-4o")
	if got.Total != 45*time.Second {
		t.Fatalf("broken policy changed total: %v", got.Total)
	}
}

func TestValidateTimeoutPolicy(t *testing.T) {
	ok := []string{
		"",
		"{}",
		`{"default":{"first_byte_seconds":90}}`,
		`{"models":{"claude-opus-*":{"idle_seconds":600,"total_seconds":900}}}`,
	}
	for _, raw := range ok {
		if err := ValidateTimeoutPolicy(raw); err != nil {
			t.Fatalf("%q: %v", raw, err)
		}
	}
	bad := []string{
		`[]`,
		`{"default":{"first_byte_seconds":-1}}`,
		`{"models":{"":{"total_seconds":1}}}`,
		`{"models":{"x":{"idle_seconds":-5}}}`,
	}
	for _, raw := range bad {
		if err := ValidateTimeoutPolicy(raw); err == nil {
			t.Fatalf("%q: want validation error", raw)
		}
	}
}
