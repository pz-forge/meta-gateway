package httpapi_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRelayAcceptsGzippedRequestBody(t *testing.T) {
	var gotBody string
	var gotEncoding string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		gotEncoding = r.Header.Get("Content-Encoding")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`)
	}))
	t.Cleanup(upstream.Close)
	base, token, _ := setupServer(t, upstream.URL)

	payload := `{"model":"gpt-test","messages":[{"role":"user","content":"` + strings.Repeat("compressed prompt ", 200) + `"}]}`
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", &compressed)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, gotBody)
	}
	if gotEncoding != "" {
		t.Fatalf("upstream still saw Content-Encoding: %q", gotEncoding)
	}
	if !strings.Contains(gotBody, `"gpt-test"`) || !strings.Contains(gotBody, "compressed prompt") {
		t.Fatalf("upstream body is not the decoded payload: %.120s", gotBody)
	}
}

func TestRelayRejectsUnsupportedContentEncoding(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("upstream must not be called for an undecodable body")
	}))
	t.Cleanup(upstream.Close)
	base, token, _ := setupServer(t, upstream.URL)

	req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader("{\"model\":\"gpt-test\"}"))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "br")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "content-encoding") {
		t.Fatalf("error body should name the problem: %s", body)
	}
}

func TestRelayBillsEstimatedUsageWhenUpstreamOmitsUsage(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// No usage block at all: the call used to meter zero tokens.
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"`+strings.Repeat("answer ", 100)+`"}}]}`)
	}))
	t.Cleanup(upstream.Close)
	base, token, db := setupServer(t, upstream.URL)

	req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","messages":[{"role":"user","content":"`+strings.Repeat("question ", 100)+`"}]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}

	var tokens int
	var status string
	deadline := time.Now().Add(2 * time.Second)
	var errScan error
	for {
		errScan = db.QueryRow("SELECT total_tokens, billing_status FROM usage_records ORDER BY id DESC LIMIT 1").Scan(&tokens, &status)
		if errScan == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if errScan != nil {
		t.Fatalf("usage not recorded: %v", errScan)
	}
	if tokens <= 0 {
		t.Fatal("call without upstream usage still metered zero tokens")
	}
	// "unpriced" is fine too (no price metadata in the test DB); what must never
	// happen is zero tokens for a 2xx.
	if status == "usage_missing" || status == "" {
		t.Fatalf("billing_status=%q: the estimate should replace a missing usage block", status)
	}
}
