package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/relay"
)

func dupGuardStream(t *testing.T, frames ...string) string {
	t.Helper()
	return strings.Join(frames, "")
}

func TestDuplicateReasoningGuardTruncatesCopiedFinalAnswer(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"role": "assistant"}, nil),
		dsmlChunk(t, map[string]any{"reasoning_content": "Let me append the test."}, nil),
		dsmlChunk(t, map[string]any{"content": "Let me append "}, nil),
		dsmlChunk(t, map[string]any{"content": "the test."}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 1 {
		t.Fatalf("anomaly callbacks = %d, want 1", anomalies)
	}
	body := string(out)
	if strings.Contains(body, `"content"`) {
		t.Fatalf("fake content leaked to client: %q", body)
	}
	if strings.Contains(body, `"finish_reason":"stop"`) || strings.Contains(body, "[DONE]") {
		t.Fatalf("terminal event leaked to client: %q", body)
	}
	if !strings.Contains(body, "reasoning_content") {
		t.Fatalf("thinking deltas should still stream live: %q", body)
	}
	if !strings.Contains(body, "duplicate reasoning content without tool calls") {
		t.Fatalf("diagnostic SSE comment missing: %q", body)
	}
}

// The guard buffers content frames while they still look like a copy of the
// reasoning. That buffer must not grow with the whole answer: past the cap the
// guard gives up and passes the stream through byte for byte.
func TestDuplicateReasoningGuardHoldLimitPassesThrough(t *testing.T) {
	reasoning := strings.Repeat("x", 512<<10)
	frames := []string{
		dsmlChunk(t, map[string]any{"role": "assistant"}, nil),
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
	}
	piece := strings.Repeat("x", 8<<10)
	for i := 0; i < 64; i++ { // the full 512 KiB, i.e. a verbatim copy
		frames = append(frames, dsmlChunk(t, map[string]any{"content": piece}, nil))
	}
	frames = append(frames, dsmlChunk(t, map[string]any{}, "stop"), "data: [DONE]\n\n")
	sse := dupGuardStream(t, frames...)

	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 {
		t.Fatalf("anomaly callbacks = %d, want 0 once the guard gave up", anomalies)
	}
	if string(out) != sse {
		t.Fatalf("stream was altered after the hold limit: got %d bytes want %d", len(out), len(sse))
	}
}

// An upstream that never terminates an event must not be able to make the guard
// buffer without limit either: it has to emit well before the event ends.
func TestDuplicateReasoningGuardUnterminatedEventBounded(t *testing.T) {
	sse := "data: {\"choices\":[{\"delta\":{\"content\":\"" + strings.Repeat("y", 400<<10) + "\"}}]}\n\n"
	src := &countingReadCloser{r: io.NopCloser(strings.NewReader(sse))}
	anomalies := 0
	g := newDuplicateReasoningGuard(src, func() { anomalies++ })

	buf := make([]byte, 64<<10)
	n, err := g.Read(buf)
	if err != nil || n == 0 {
		t.Fatalf("first read = %d, %v", n, err)
	}
	if src.read >= len(sse) {
		t.Fatalf("guard drained the whole %d-byte event before emitting anything", len(sse))
	}
	out := append([]byte{}, buf[:n]...)
	rest, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	out = append(out, rest...)
	if anomalies != 0 {
		t.Fatalf("anomaly callbacks = %d, want 0", anomalies)
	}
	if string(out) != sse {
		t.Fatalf("oversized event was mangled: got %d bytes want %d", len(out), len(sse))
	}
}

type countingReadCloser struct {
	r    io.ReadCloser
	read int
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read += n
	return n, err
}

func (c *countingReadCloser) Close() error { return c.r.Close() }

// A usage-only chunk that arrives while content frames are still held must not
// jump ahead of them: clients commonly treat choices:[] as the end of the turn,
// which would drop the answer the guard releases afterwards.
func TestDuplicateReasoningGuardKeepsUsageChunkAfterHeldContent(t *testing.T) {
	reasoning := strings.Repeat("r", 500)
	frames := []string{
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning[:200]}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning[200:400]}, nil),
		"data: {\"choices\":[],\"usage\":{\"total_tokens\":9}}\n\n",
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	}
	sse := dupGuardStream(t, frames...)

	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 {
		t.Fatalf("anomaly callbacks = %d, want 0", anomalies)
	}
	if string(out) != sse {
		t.Fatalf("frame order changed by the guard: got %d bytes want %d", len(out), len(sse))
	}
	usageAt := strings.Index(string(out), "\"choices\":[]")
	contentAt := strings.LastIndex(string(out), "content")
	if usageAt < 0 || contentAt < 0 || usageAt < contentAt {
		t.Fatalf("usage chunk emitted before the content it followed (usage=%d content=%d)", usageAt, contentAt)
	}
}

// An event the guard cannot interpret, arriving while it still holds frames, must
// release the held frames first: emitting it ahead of the answer text would break
// the byte-for-byte ordering the relay promises.
func TestDuplicateReasoningGuardReleasesOnUninterpretableEvent(t *testing.T) {
	reasoning := strings.Repeat("r", 500)
	frames := []string{
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning[:400]}, nil),
		"event: vendor\n data: not-json-at-all\n\n",
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	}
	sse := dupGuardStream(t, frames...)

	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 {
		t.Fatalf("anomaly callbacks = %d, want 0", anomalies)
	}
	if string(out) != sse {
		t.Fatalf("uninterpretable event reordered the stream: got %d bytes want %d", len(out), len(sse))
	}
}

// A comment/heartbeat event carries nothing a client can see, so it must not make
// the guard give up: the duplicate detection still has to fire afterwards.
func TestDuplicateReasoningGuardSurvivesHeartbeatComment(t *testing.T) {
	reasoning := strings.Repeat("h", 400)
	frames := []string{
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning}, nil),
		": keep-alive\n\n",
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	}
	sse := dupGuardStream(t, frames...)

	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	if _, err := io.ReadAll(g); err != nil {
		t.Fatal(err)
	}
	if anomalies != 1 {
		t.Fatalf("anomaly callbacks = %d, want 1 (a heartbeat must not disarm the guard)", anomalies)
	}
}

func TestDuplicateReasoningGuardKeepsToolCallTurn(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "Edit the file."}, nil),
		dsmlChunk(t, map[string]any{"content": "Edit "}, nil),
		dsmlChunk(t, map[string]any{"content": "the file."}, nil),
		dsmlChunk(t, map[string]any{"tool_calls": []any{map[string]any{
			"index": 0, "id": "call_1", "type": "function",
			"function": map[string]any{"name": "Edit", "arguments": `{"path":"a"}`},
		}}}, nil),
		dsmlChunk(t, map[string]any{}, "tool_calls"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 {
		t.Fatalf("anomaly callbacks = %d, want 0", anomalies)
	}
	if string(out) != sse {
		t.Fatalf("tool-call turn was altered:\n got %q\nwant %q", out, sse)
	}
	iContent := strings.Index(string(out), `"content":"the file."`)
	iTool := strings.Index(string(out), `"tool_calls"`)
	if iContent < 0 || iTool < 0 || iContent > iTool {
		t.Fatalf("held content must be flushed before the tool_calls frame: %q", out)
	}
}

func TestDuplicateReasoningGuardPassesDivergentContent(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "alpha beta"}, nil),
		dsmlChunk(t, map[string]any{"content": "gamma delta"}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || string(out) != sse {
		t.Fatalf("divergent content should pass untouched (callbacks=%d): %q", anomalies, out)
	}
}

func TestDuplicateReasoningGuardFlushesHeldPrefixWhenContentDiverges(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "alpha beta"}, nil),
		dsmlChunk(t, map[string]any{"content": "alpha "}, nil),
		dsmlChunk(t, map[string]any{"content": "beta"}, nil),
		dsmlChunk(t, map[string]any{"content": " gamma"}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || string(out) != sse {
		t.Fatalf("held prefix must be flushed in order on divergence (callbacks=%d):\n got %q\nwant %q", anomalies, out, sse)
	}
}

func TestDuplicateReasoningGuardAnomalyOnEOFWithoutFinish(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "same text"}, nil),
		dsmlChunk(t, map[string]any{"content": "same text"}, nil),
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 1 {
		t.Fatalf("anomaly callbacks = %d, want 1", anomalies)
	}
	if strings.Contains(string(out), `"content"`) {
		t.Fatalf("fake content leaked on EOF: %q", out)
	}
}

func TestDuplicateReasoningGuardLengthFinishIsNotAnomaly(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "same text"}, nil),
		dsmlChunk(t, map[string]any{"content": "same text"}, nil),
		dsmlChunk(t, map[string]any{}, "length"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || string(out) != sse {
		t.Fatalf("finish_reason=length must not be treated as duplicate reasoning (callbacks=%d): %q", anomalies, out)
	}
}

func TestDuplicateReasoningGuardTrimsWhitespace(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "  same plan\n"}, nil),
		dsmlChunk(t, map[string]any{"content": "same plan  "}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 1 || strings.Contains(string(out), `"content"`) {
		t.Fatalf("trimmed-equal content should be an anomaly (callbacks=%d): %q", anomalies, out)
	}
}

func TestDuplicateReasoningGuardNoReasoningPassesThrough(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"content": "hello"}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || string(out) != sse {
		t.Fatalf("non-reasoning stream must pass untouched (callbacks=%d): %q", anomalies, out)
	}
}

func TestDuplicateReasoningGuardKeepsUsageChunkAfterNormalFinish(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": "think"}, nil),
		dsmlChunk(t, map[string]any{"content": "answer"}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2}}\n\n",
		"data: [DONE]\n\n",
	)
	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || string(out) != sse {
		t.Fatalf("normal stream with usage chunk was altered (callbacks=%d): %q", anomalies, out)
	}
}

func TestIsDuplicateReasoningCompletion(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{
			name: "duplicate without tool calls",
			body: `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","reasoning_content":"plan it","content":"plan it"}}]}`,
			want: true,
		},
		{
			name: "duplicate with whitespace",
			body: `{"choices":[{"finish_reason":"stop","message":{"reasoning_content":" plan it\n","content":"plan it "}}]}`,
			want: true,
		},
		{
			name: "reasoning field alias",
			body: `{"choices":[{"finish_reason":"stop","message":{"reasoning":"plan it","content":"plan it"}}]}`,
			want: true,
		},
		{
			name: "has tool calls",
			body: `{"choices":[{"finish_reason":"tool_calls","message":{"reasoning_content":"plan it","content":"plan it","tool_calls":[{"id":"c1","type":"function","function":{"name":"Edit","arguments":"{}"}}]}}]}`,
			want: false,
		},
		{
			name: "content differs",
			body: `{"choices":[{"finish_reason":"stop","message":{"reasoning_content":"plan it","content":"done"}}]}`,
			want: false,
		},
		{
			name: "length finish",
			body: `{"choices":[{"finish_reason":"length","message":{"reasoning_content":"plan it","content":"plan it"}}]}`,
			want: false,
		},
		{
			name: "empty content",
			body: `{"choices":[{"finish_reason":"stop","message":{"reasoning_content":"plan it","content":""}}]}`,
			want: false,
		},
		{
			name: "no reasoning",
			body: `{"choices":[{"finish_reason":"stop","message":{"content":"plan it"}}]}`,
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDuplicateReasoningCompletion([]byte(tc.body)); got != tc.want {
				t.Fatalf("isDuplicateReasoningCompletion = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestStreamingDuplicateReasoningTruncatesAndCoolsMember proves the full
// streaming path: the fake content never reaches the client, no terminal event
// is produced (so aionrs retries), thinking still streams, and the faulty
// route member is cooled so the client's retry lands elsewhere.
func TestStreamingDuplicateReasoningTruncatesAndCoolsMember(t *testing.T) {
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"role": "assistant"}, nil),
		dsmlChunk(t, map[string]any{"reasoning_content": "Let me append the test."}, nil),
		dsmlChunk(t, map[string]any{"content": "Let me append "}, nil),
		dsmlChunk(t, map[string]any{"content": "the test."}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range strings.SplitAfter(sse, "\n\n") {
			_, _ = io.WriteString(w, part)
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(server.Close)

	service, db, high, _ := setupProxy(t, relay.NewWithClient(server.Client()))
	service.SetAdapterRegistry(adapters.NewRegistry(nil))
	pointChannelAt(t, db, channelOfMember(t, db, high), server.URL+"/v1")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID:      "dup-stream",
		Model:          "model",
		Body:           []byte(`{"model":"model","messages":[{"role":"user","content":"go"}],"stream":true}`),
		Stream:         true,
		PreferMemberID: high,
	})
	if result.Err != nil {
		t.Fatalf("unexpected error: %v", result.Err)
	}
	if result.Body == nil {
		t.Fatal("stream body is nil")
	}
	out, err := io.ReadAll(result.Body)
	_ = result.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	body := string(out)
	if !result.StreamAnomaly {
		t.Fatal("result.StreamAnomaly = false, want true")
	}
	if strings.Contains(body, `"content"`) || strings.Contains(body, "[DONE]") ||
		strings.Contains(body, `"finish_reason":"stop"`) {
		t.Fatalf("fake content or terminal event leaked to client: %q", body)
	}
	if !strings.Contains(body, "reasoning_content") {
		t.Fatalf("thinking deltas should stream live: %q", body)
	}
	member, err := db.RouteMember.GetByID(high)
	if err != nil {
		t.Fatal(err)
	}
	if member == nil || member.CooldownUntil == nil || member.FailCount == 0 {
		t.Fatalf("member was not cooled after duplicate reasoning: %+v", member)
	}
}

// TestNonStreamDuplicateReasoningFailsOverToNextMember proves the
// non-streaming path treats the duplicate as a retryable member failure and
// walks to the next candidate inside the same request.
func TestNonStreamDuplicateReasoningFailsOverToNextMember(t *testing.T) {
	dup := `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","reasoning_content":"plan it","content":"plan it"}}]}`
	good := `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"all done"}}]}`
	r := &queuedRelay{results: []*relay.Result{
		{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(dup))},
		{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(good))},
	}}
	service, _, high, _ := setupProxy(t, r)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID:      "dup-nonstream",
		Model:          "model",
		Body:           []byte(`{"model":"model","messages":[{"role":"user","content":"go"}]}`),
		PreferMemberID: high,
	})
	if result.Err != nil {
		t.Fatalf("unexpected error after failover: %v", result.Err)
	}
	body, _ := io.ReadAll(result.Body)
	if !strings.Contains(string(body), "all done") {
		t.Fatalf("expected failover answer, got %q", body)
	}
	if len(r.calls) != 2 {
		t.Fatalf("relay calls = %d, want 2 (duplicate then healthy member)", len(r.calls))
	}
}

// The Responses API path pivots a Responses client onto a chat/completions
// upstream through a Translation. The same chat-stream guards must run before
// the translator: duplicate reasoning must not be accepted (the translated
// stream must fail instead of completing with the copied text).
func TestStreamingDuplicateReasoningCoveredOnResponsesTranslationPath(t *testing.T) {
	registry := adapters.NewTranslationRegistry()
	tr, ok := registry.Lookup("responses", "openai")
	if !ok {
		t.Fatal("responses→openai translation missing")
	}
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"role": "assistant"}, nil),
		dsmlChunk(t, map[string]any{"reasoning_content": "plan it"}, nil),
		dsmlChunk(t, map[string]any{"content": "plan it"}, nil),
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	)
	anomalies := 0
	result := &relay.Result{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sse))}
	converted := convertSuccessBody(result, convertInput{
		effectivePath:        "chat/completions",
		translation:          &tr,
		clientStream:         true,
		onDuplicateReasoning: func() { anomalies++ },
	})
	out, err := io.ReadAll(converted.Body)
	_ = converted.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 1 || !converted.StreamAnomaly {
		t.Fatalf("translation path guard anomalies=%d StreamAnomaly=%v, want 1/true", anomalies, converted.StreamAnomaly)
	}
	events := string(out)
	if strings.Contains(events, "event: response.completed") {
		t.Fatalf("duplicate reasoning must not translate into response.completed:\n%s", events)
	}
	if !strings.Contains(events, "event: response.failed") {
		t.Fatalf("expected response.failed after guard truncation:\n%s", events)
	}
	if strings.Contains(events, "output_text") {
		t.Fatalf("copied fake text leaked into Responses output:\n%s", events)
	}
}

func TestNonStreamDuplicateReasoningCoveredOnResponsesTranslationPath(t *testing.T) {
	registry := adapters.NewTranslationRegistry()
	tr, ok := registry.Lookup("responses", "openai")
	if !ok {
		t.Fatal("responses→openai translation missing")
	}
	raw := `{"id":"cmpl-1","model":"m","choices":[{"finish_reason":"stop","message":{"role":"assistant","reasoning_content":"plan it","content":"plan it"}}]}`
	result := &relay.Result{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(raw))}
	converted := convertSuccessBody(result, convertInput{
		effectivePath: "chat/completions",
		translation:   &tr,
	})
	if !errors.Is(converted.Err, ErrDuplicateReasoning) {
		t.Fatalf("converted.Err = %v, want ErrDuplicateReasoning", converted.Err)
	}
}

// A single data line that is valid SSE but not a chat chunk the guard can model
// (here a JSON object whose choices is not an array) must not be emitted ahead
// of the content frames it still holds.
func TestDuplicateReasoningGuardReleasesOnUnparsableDataPayload(t *testing.T) {
	reasoning := strings.Repeat("r", 500)
	frames := []string{
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning[:400]}, nil),
		"data: {\"choices\":\"oops\"}\n\n",
		dsmlChunk(t, map[string]any{}, "stop"),
		"data: [DONE]\n\n",
	}
	sse := dupGuardStream(t, frames...)

	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 {
		t.Fatalf("anomaly callbacks = %d, want 0", anomalies)
	}
	if string(out) != sse {
		t.Fatalf("unparsable data payload reordered the stream: got %d bytes want %d", len(out), len(sse))
	}
}

// Some relays pad the terminal marker ("data: [DONE] "). It must still be
// recognised as the terminator; treating it as an unknown payload used to pass
// the duplicate-reasoning stream through as a clean, empty success.
func TestDuplicateReasoningGuardRecognizesPaddedDone(t *testing.T) {
	reasoning := "dup answer"
	frames := []string{
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning}, nil),
		"data: [DONE] \n\n",
	}
	sse := dupGuardStream(t, frames...)

	anomalies := 0
	g := newDuplicateReasoningGuard(io.NopCloser(strings.NewReader(sse)), func() { anomalies++ })
	out, err := io.ReadAll(g)
	if err != nil {
		t.Fatal(err)
	}
	if anomalies != 1 {
		t.Fatalf("anomaly callbacks = %d, want 1", anomalies)
	}
	body := string(out)
	if strings.Contains(body, "[DONE]") || strings.Contains(body, `"content"`) {
		t.Fatalf("padded [DONE] let a copied answer through: %q", body)
	}
	if !strings.Contains(body, "duplicate reasoning content without tool calls") {
		t.Fatalf("diagnostic SSE comment missing: %q", body)
	}
}

// bodyThenError hands out body in pieces, then fails the way a reset upstream
// connection does. The guard reads 32KB at a time, so the copy loop matters.
type bodyThenError struct {
	body []byte
	err  error
}

func (b *bodyThenError) Read(p []byte) (int, error) {
	if len(b.body) > 0 {
		n := copy(p, b.body)
		b.body = b.body[n:]
		return n, nil
	}
	return 0, b.err
}

func (b *bodyThenError) Close() error { return nil }

// An upstream failure mid-answer must not swallow what already arrived. The
// guard holds content frames while it checks whether they merely copy the
// reasoning; on a read error it used to return the error straight away, so up
// to duplicateReasoningHoldLimit of real answer text never reached the client.
func TestDuplicateReasoningGuardFlushesHeldContentOnUpstreamError(t *testing.T) {
	reasoning := strings.Repeat("r", 400)
	sse := dupGuardStream(t,
		dsmlChunk(t, map[string]any{"reasoning_content": reasoning}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning[:200]}, nil),
		dsmlChunk(t, map[string]any{"content": reasoning[200:]}, nil),
	)
	sentinel := errors.New("upstream connection reset")
	g := newDuplicateReasoningGuard(&bodyThenError{body: []byte(sse), err: sentinel}, func() {
		t.Error("anomaly callback fired on a truncated stream")
	})

	out, err := io.ReadAll(g)
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the upstream error", err)
	}
	if string(out) != sse {
		t.Fatalf("delivered %d bytes, want all %d received bytes:\n got %q\nwant %q", len(out), len(sse), out, sse)
	}
}
