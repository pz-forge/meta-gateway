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

	c.put("a", 200, "application/json", []byte("A"), time.Minute)
	c.put("b", 200, "application/json", []byte("B"), time.Minute)
	if _, ok := c.get("a"); !ok {
		t.Fatal("a should be present")
	}
	// "a" was just touched, so adding "c" must evict "b" (LRU).
	c.put("c", 200, "application/json", []byte("C"), time.Minute)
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
	c.put("big", 200, "application/json", make([]byte, 2048), time.Minute)
	if _, ok := c.get("big"); ok {
		t.Fatal("oversized body should not be cached")
	}
}

func TestResponseCacheKeyDependsOnBodyAndPath(t *testing.T) {
	k1 := responseCacheKey("chat/completions", []byte(`{"model":"a"}`))
	k2 := responseCacheKey("chat/completions", []byte(`{"model":"a"}`))
	k3 := responseCacheKey("chat/completions", []byte(`{"model":"b"}`))
	k4 := responseCacheKey("responses", []byte(`{"model":"a"}`))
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
