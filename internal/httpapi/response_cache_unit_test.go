package httpapi

import (
	"net/http"
	"testing"
	"time"
)

func TestResponseCacheTTL(t *testing.T) {
	cases := []struct {
		name       string
		header     string
		path       string
		body       string
		stream     bool
		defaultTTL time.Duration
		want       time.Duration
	}{
		{"chat default", "", "chat/completions", `{"temperature":0}`, false, 30 * time.Second, 30 * time.Second},
		{"absent temperature", "", "chat/completions", `{"messages":[]}`, false, 30 * time.Second, 30 * time.Second},
		{"sampled", "", "chat/completions", `{"temperature":0.5}`, false, 30 * time.Second, 0},
		{"stream", "", "chat/completions", `{"temperature":0}`, true, 30 * time.Second, 30 * time.Second},
		{"image surface", "", "images/generations", `{"temperature":0}`, false, 30 * time.Second, 0},
		{"count_tokens", "", "messages/count_tokens", `{"temperature":0}`, false, 30 * time.Second, 0},
		{"no-store", "no-store", "chat/completions", `{"temperature":0}`, false, 30 * time.Second, 0},
		{"header override", "90", "chat/completions", `{"temperature":0}`, false, 30 * time.Second, 90 * time.Second},
		{"bad header", "soon", "chat/completions", `{"temperature":0}`, false, 30 * time.Second, 0},
		{"default off", "", "chat/completions", `{"temperature":0}`, false, 0, 0},
		{"embeddings", "", "embeddings", `{"input":"x"}`, false, 10 * time.Second, 10 * time.Second},
		{"broken body", "", "chat/completions", `not json`, false, 30 * time.Second, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			if tc.header != "" {
				h.Set("X-Meta-Cache-Control", tc.header)
			}
			got := responseCacheTTL(h, tc.path, []byte(tc.body), tc.defaultTTL)
			if got != tc.want {
				t.Fatalf("responseCacheTTL = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestResponseCacheExpiresAndEvicts(t *testing.T) {
	now := time.Unix(1000, 0)
	c := newResponseCache(time.Minute, 2, 1024)
	c.now = func() time.Time { return now }

	c.put("a", 200, "application/json", []byte("A"), nil, time.Minute)
	c.put("b", 200, "application/json", []byte("B"), nil, time.Minute)
	if _, ok := c.get("a"); !ok {
		t.Fatal("a should be present")
	}
	// "a" was just touched, so adding "c" must evict "b" (LRU).
	c.put("c", 200, "application/json", []byte("C"), nil, time.Minute)
	if _, ok := c.get("b"); ok {
		t.Fatal("b should have been evicted as least-recently-used")
	}
	if _, ok := c.get("a"); !ok {
		t.Fatal("a should still be present")
	}
	// Advance past the TTL: entries expire on access.
	now = now.Add(2 * time.Minute)
	if _, ok := c.get("c"); ok {
		t.Fatal("c should have expired")
	}

	// Oversized bodies are never stored.
	c.put("big", 200, "application/json", make([]byte, 2048), nil, time.Minute)
	if _, ok := c.get("big"); ok {
		t.Fatal("oversized body should not be cached")
	}
}

func TestResponseCacheKeyDependsOnBodyAndPath(t *testing.T) {
	k1 := responseCacheKey("chat/completions", []byte(`{"model":"a"}`), "")
	k2 := responseCacheKey("chat/completions", []byte(`{"model":"a"}`), "")
	k3 := responseCacheKey("chat/completions", []byte(`{"model":"b"}`), "")
	k4 := responseCacheKey("responses", []byte(`{"model":"a"}`), "")
	if k1 != k2 {
		t.Fatal("identical requests must hash to the same key")
	}
	if k1 == k3 {
		t.Fatal("different bodies must hash differently")
	}
	if k1 == k4 {
		t.Fatal("different surfaces must hash differently")
	}
}

func TestResponseCacheKeyDependsOnAuthorizationScope(t *testing.T) {
	body := []byte(`{"model":"m","messages":[]}`)
	scoped := responseCacheKey("chat/completions", body, responseCacheScope(1, "", nil, nil))
	otherKey := responseCacheKey("chat/completions", body, responseCacheScope(2, "", nil, nil))
	if scoped == otherKey {
		t.Fatal("different downstream keys must not share a cache entry")
	}
	allowed := responseCacheKey("chat/completions", body, responseCacheScope(1, "", []string{"m"}, nil))
	if allowed == scoped {
		t.Fatal("a key with a model allowlist must not share the unrestricted entry")
	}
	grouped := responseCacheKey("chat/completions", body, responseCacheScope(1, "team", nil, nil))
	if grouped == scoped {
		t.Fatal("different route groups must not share a cache entry")
	}
	// Same policy renders the same scope regardless of how it is rebuilt.
	s1 := responseCacheScope(1, "", []string{"a", "b"}, []string{"z"})
	s2 := responseCacheScope(1, "", []string{"a", "b"}, []string{"z"})
	if s1 != s2 {
		t.Fatal("identical scopes must be stable")
	}
}

func TestResponseCacheDecisionReasons(t *testing.T) {
	cases := []struct {
		name       string
		header     string
		path       string
		body       string
		allow      bool
		defaultTTL time.Duration
		wantTTL    time.Duration
		wantReason string
	}{
		{"ok", "", "chat/completions", `{"messages":[]}`, false, 30 * time.Second, 30 * time.Second, ""},
		{"path", "", "images/generations", `{}`, false, 30 * time.Second, 0, responseCacheSkipPath},
		{"sampling", "", "chat/completions", `{"temperature":0.7}`, false, 30 * time.Second, 0, responseCacheSkipSampling},
		{"sampling allowed", "", "chat/completions", `{"temperature":0.7}`, true, 30 * time.Second, 30 * time.Second, ""},
		{"top_p sampling", "", "chat/completions", `{"top_p":0.9}`, false, 30 * time.Second, 0, responseCacheSkipSampling},
		{"top_p full", "", "chat/completions", `{"top_p":1}`, false, 30 * time.Second, 30 * time.Second, ""},
		{"top_k sampling", "", "chat/completions", `{"top_k":40}`, false, 30 * time.Second, 0, responseCacheSkipSampling},
		{"top_k off", "", "chat/completions", `{"top_k":0}`, false, 30 * time.Second, 30 * time.Second, ""},
		{"temperature zero", "", "chat/completions", `{"temperature":0}`, false, 30 * time.Second, 30 * time.Second, ""},
		{"nested text is not a knob", "", "chat/completions", `{"messages":[{"role":"user","content":"{\"top_p\":0.5}"}]}`, false, 30 * time.Second, 30 * time.Second, ""},
		{"invalid body", "", "chat/completions", `not json`, false, 30 * time.Second, 0, responseCacheSkipInvalid},
		{"no-store", "no-store", "chat/completions", `{}`, false, 30 * time.Second, 0, responseCacheSkipNoStore},
		{"bad header", "soon", "chat/completions", `{}`, false, 30 * time.Second, 0, responseCacheSkipInvalid},
		{"default off", "", "chat/completions", `{}`, false, 0, 0, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			if tc.header != "" {
				h.Set("X-Meta-Cache-Control", tc.header)
			}
			ttl, reason := responseCacheDecision(h, tc.path, []byte(tc.body), tc.defaultTTL, tc.allow)
			if ttl != tc.wantTTL || reason != tc.wantReason {
				t.Fatalf("got ttl=%v reason=%q, want ttl=%v reason=%q", ttl, reason, tc.wantTTL, tc.wantReason)
			}
		})
	}
}

func TestResponseCacheSkipCounters(t *testing.T) {
	c := newResponseCache(time.Minute, 4, 1024)
	c.allowSampling = false
	c.recordSkip(responseCacheSkipSampling)
	c.recordSkip(responseCacheSkipSampling)
	c.recordSkip(responseCacheSkipNoStore)
	c.recordSkip(responseCacheSkipPath)
	c.recordSkip(responseCacheSkipInvalid)
	c.recordSkip("")
	stats := c.snapshot()
	if stats.SkippedSampling != 2 || stats.SkippedNoStore != 1 || stats.SkippedPath != 1 || stats.SkippedInvalid != 1 || stats.SkippedTotal != 5 {
		t.Fatalf("unexpected skip counters: %+v", stats)
	}
	if stats.AllowSampling {
		t.Fatal("allow_sampling should be false")
	}
	if stats.StartedAt == "" {
		t.Fatal("started_at should be set")
	}
}
