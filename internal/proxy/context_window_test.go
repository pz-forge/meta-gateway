package proxy

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

func TestEstimatePromptTokens(t *testing.T) {
	if got := EstimatePromptTokens([]byte("not json")); got != 0 {
		t.Fatalf("non-JSON body estimate = %d, want 0 (guard disabled)", got)
	}
	if got := EstimatePromptTokens([]byte(`{"model":"m","messages":[]}`)); got < 32 {
		t.Fatalf("tiny JSON body estimate = %d, want >= 32", got)
	}

	small := EstimatePromptTokens([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	big := EstimatePromptTokens([]byte(`{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("word ", 4000) + `"}]}`))
	if big <= small*10 {
		t.Fatalf("longer body should estimate much larger: small=%d big=%d", small, big)
	}

	// CJK costs about one token per rune, not four bytes per token.
	cjk := EstimatePromptTokens([]byte(`{"content":"` + strings.Repeat("你好", 100) + `"}`))
	if cjk < 200 {
		t.Fatalf("CJK estimate = %d, want >= 200", cjk)
	}

	// Inline base64 payloads must not count as prompt tokens.
	img := `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + strings.Repeat("A", 200000) + `"}}]}]}`
	if got := EstimatePromptTokens([]byte(img)); got > 500 {
		t.Fatalf("data URI counted as tokens: %d", got)
	}
	// ;BASE64 is matched case-insensitively and URL-safe payloads count too: a
	// missed match would count 200k characters as prompt tokens.
	imgUpper := `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;BASE64,` + strings.Repeat("A", 200000) + `"}}]}]}`
	if got := EstimatePromptTokens([]byte(imgUpper)); got > 500 {
		t.Fatalf("uppercase data URI counted as tokens: %d", got)
	}
	imgURLSafe := `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + strings.Repeat("-", 200000) + `"}}]}]}`
	if got := EstimatePromptTokens([]byte(imgURLSafe)); got > 500 {
		t.Fatalf("URL-safe data URI counted as tokens: %d", got)
	}

	// max_tokens shares the context window with the prompt.
	withMax := EstimatePromptTokens([]byte(`{"model":"m","max_tokens":64000,"messages":[]}`))
	if withMax < 64000 {
		t.Fatalf("max_tokens not included: %d", withMax)
	}
}

func TestContextWindowSkipsSmallModelMember(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, lowMemberID := setupProxy(t, upstream)

	// High-priority channel maps the alias to a tiny-window model, low-priority
	// channel to a large-window one.
	high, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	high.MappingJSON = `{"real":"tiny-model"}`
	if err := db.RouteMember.Update(high); err != nil {
		t.Fatal(err)
	}
	low, err := db.RouteMember.GetByID(lowMemberID)
	if err != nil {
		t.Fatal(err)
	}
	low.MappingJSON = `{"real":"big-model"}`
	if err := db.RouteMember.Update(low); err != nil {
		t.Fatal(err)
	}
	if err := db.ModelMetadata.Upsert(&domain.ModelMetadata{ModelName: "tiny-model", ContextWindow: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.ModelMetadata.Upsert(&domain.ModelMetadata{ModelName: "big-model", ContextWindow: 200000}); err != nil {
		t.Fatal(err)
	}

	long := strings.Repeat("word ", 800) // ~800+ tokens, over tiny-model's 200
	body := `{"model":"model","messages":[{"role":"user","content":"` + long + `"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("long request failed: %#v", result)
	}
	if len(upstream.calls) != 1 || !strings.HasPrefix(upstream.calls[0], "https://low.example") {
		t.Fatalf("long request went to %v, want the large-window low channel", upstream.calls)
	}
}

func TestContextWindowExhaustedReturnsBadRequest(t *testing.T) {
	upstream := &queuedRelay{}
	service, db, highMemberID, lowMemberID := setupProxy(t, upstream)
	for _, id := range []int64{highMemberID, lowMemberID} {
		member, err := db.RouteMember.GetByID(id)
		if err != nil {
			t.Fatal(err)
		}
		member.MappingJSON = `{"real":"tiny-model"}`
		if err := db.RouteMember.Update(member); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.ModelMetadata.Upsert(&domain.ModelMetadata{ModelName: "tiny-model", ContextWindow: 200}); err != nil {
		t.Fatal(err)
	}

	long := strings.Repeat("word ", 800)
	body := `{"model":"model","messages":[{"role":"user","content":"` + long + `"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusBadRequest {
		t.Fatalf("result = %#v, want 400 context window error", result)
	}
	if len(upstream.calls) != 0 {
		t.Fatalf("upstream called %v, want none", upstream.calls)
	}
}

func TestContextWindowUnknownMetadataDoesNotSkip(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, _, _, _ := setupProxy(t, upstream)
	long := strings.Repeat("word ", 20000)
	body := `{"model":"model","messages":[{"role":"user","content":"` + long + `"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("request without metadata failed: %#v", result)
	}
	if len(upstream.calls) != 1 || !strings.HasPrefix(upstream.calls[0], "https://high.example") {
		t.Fatalf("request went to %v, want high channel (no metadata = no guard)", upstream.calls)
	}
}
