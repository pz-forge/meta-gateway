package proxy

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
)

// chunkReader hands out its data in fixed-size pieces so markers can be forced
// across Read boundaries.
type chunkReader struct {
	data []byte
	size int
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := r.size
	if n > len(p) {
		n = len(p)
	}
	if n > len(r.data) {
		n = len(r.data)
	}
	copy(p, r.data[:n])
	r.data = r.data[n:]
	return n, nil
}

func (r *chunkReader) Close() error { return nil }

func drainTruncationBody(t *testing.T, body io.ReadCloser) {
	t.Helper()
	if _, err := io.Copy(io.Discard, body); err != nil {
		t.Fatalf("drain body: %v", err)
	}
	if err := body.Close(); err != nil {
		t.Fatalf("close body: %v", err)
	}
}

func TestPrematureTruncationUncappedClient(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{\"content\":\"1 2 3\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":909}}\n\n" +
		"data: [DONE]\n\n"
	var got []int
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 0, func(n int) {
		got = append(got, n)
	})
	drainTruncationBody(t, body)
	if len(got) != 1 || got[0] != 909 {
		t.Fatalf("expected one premature truncation report with 909 tokens, got %v", got)
	}
}

func TestPrematureTruncationBelowClientCap(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":909}}\n\ndata: [DONE]\n\n"
	var got []int
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 4096, func(n int) {
		got = append(got, n)
	})
	drainTruncationBody(t, body)
	if len(got) != 1 || got[0] != 909 {
		t.Fatalf("expected premature truncation below requested cap, got %v", got)
	}
}

func TestPrematureTruncationHonouredClientCap(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":1000}}\n\ndata: [DONE]\n\n"
	called := false
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 1000, func(int) {
		called = true
	})
	drainTruncationBody(t, body)
	if called {
		t.Fatal("a length stop at the client's own cap must not cool the member")
	}
}

func TestPrematureTruncationWithoutUsageIsConservative(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n"
	called := false
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 4096, func(int) {
		called = true
	})
	drainTruncationBody(t, body)
	if called {
		t.Fatal("without usage the gateway cannot tell a cap from the client's limit")
	}
}

func TestPrematureTruncationNormalStopIgnored(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":120}}\n\ndata: [DONE]\n\n"
	called := false
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 0, func(int) {
		called = true
	})
	drainTruncationBody(t, body)
	if called {
		t.Fatal("normal stop must not trigger")
	}
}

func TestPrematureTruncationSplitMarker(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":777}}\n\ndata: [DONE]\n\n"
	var got []int
	// 3-byte reads slice every marker across Read calls.
	body := newPrematureTruncationBody(&chunkReader{data: []byte(stream), size: 3}, 0, func(n int) {
		got = append(got, n)
	})
	drainTruncationBody(t, body)
	if len(got) != 1 {
		t.Fatalf("expected split marker to be detected once, got %v", got)
	}
}

func TestPrematureTruncationAnthropicStopReason(t *testing.T) {
	stream := "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"},\"usage\":{\"output_tokens\":300}}\n\n"
	var got []int
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 8192, func(n int) {
		got = append(got, n)
	})
	drainTruncationBody(t, body)
	if len(got) != 1 || got[0] != 300 {
		t.Fatalf("expected anthropic max_tokens stop to report 300, got %v", got)
	}
}

func TestPrematureTruncationResponsesIncomplete(t *testing.T) {
	stream := "event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"output_tokens\":512}}}\n\n"
	var got []int
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 0, func(n int) {
		got = append(got, n)
	})
	drainTruncationBody(t, body)
	if len(got) != 1 || got[0] != 512 {
		t.Fatalf("expected responses incomplete to report 512, got %v", got)
	}
}

func TestPrematureTruncationNonStreamJSON(t *testing.T) {
	bodyJSON := `{"id":"chatcmpl-1","choices":[{"index":0,"message":{"role":"assistant","content":"1 2 3"},"finish_reason":"length"}],"usage":{"prompt_tokens":12,"completion_tokens":909,"total_tokens":921}}`
	var got []int
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(bodyJSON)), 0, func(n int) {
		got = append(got, n)
	})
	drainTruncationBody(t, body)
	if len(got) != 1 || got[0] != 909 {
		t.Fatalf("expected non-stream length stop to report 909, got %v", got)
	}
}

func TestPrematureTruncationCloseWithoutEOF(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n"
	var got []int
	body := newPrematureTruncationBody(&chunkReader{data: []byte(stream), size: len(stream)}, 0, func(n int) {
		got = append(got, n)
	})
	buf := make([]byte, len(stream))
	if _, err := body.Read(buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("close before EOF must still evaluate exactly once, got %v", got)
	}
	if err := body.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("callback must fire at most once, got %v", got)
	}
}

func TestPrematureTruncationCoolsServingMember(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{\"content\":\"1 2 3\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":909}}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, stream)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-premature",
		Model:     "model",
		Stream:    true,
		Body:      []byte(`{"model":"model","stream":true,"messages":[{"role":"user","content":"hi"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	drainTruncationBody(t, result.Body)

	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	if member.LastError != "premature_truncation" {
		t.Fatalf("serving member last_error = %q, want premature_truncation", member.LastError)
	}
	if member.CooldownUntil == nil {
		t.Fatal("serving member must be cooled after a premature truncation")
	}
}

func TestNormalStopDoesNotCoolServingMember(t *testing.T) {
	stream := "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":120}}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, stream)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-normal",
		Model:     "model",
		Stream:    true,
		Body:      []byte(`{"model":"model","stream":true,"messages":[{"role":"user","content":"hi"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	drainTruncationBody(t, result.Body)

	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	if member.LastError == "premature_truncation" || member.CooldownUntil != nil {
		t.Fatalf("normal stop must not cool the member: last_error=%q cooldown=%v", member.LastError, member.CooldownUntil)
	}
}

func TestPrematureTruncationIgnoresEscapedContent(t *testing.T) {
	// A model that prints JSON in its visible answer must not be mistaken for
	// an output-limit stop: escaped quotes never satisfy the field matcher.
	stream := "data: {\"choices\":[{\"delta\":{\"content\":\"{\\\"finish_reason\\\":\\\"length\\\"}\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	called := false
	body := newPrematureTruncationBody(io.NopCloser(strings.NewReader(stream)), 0, func(int) {
		called = true
	})
	drainTruncationBody(t, body)
	if called {
		t.Fatal("escaped JSON inside content must not trigger")
	}
}
