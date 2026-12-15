package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

func TestRequestTypes(t *testing.T) {
	image := `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi"},{"type":"image_url","image_url":{"url":"https://x/y.png"}}]}]}`
	types := RequestTypes([]byte(image))
	if _, ok := types[RequestTypeImage]; !ok {
		t.Fatalf("image request types = %v, want image", types)
	}
	if _, ok := types[RequestTypeTools]; ok {
		t.Fatalf("image request should not carry tools: %v", types)
	}

	tools := `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}],"stream":true}`
	types = RequestTypes([]byte(tools))
	for _, label := range []string{RequestTypeTools, RequestTypeStream} {
		if _, ok := types[label]; !ok {
			t.Fatalf("tools request missing %s: %v", label, types)
		}
	}

	// Property names inside a tool schema are user JSON, not multimodal input.
	schema := `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"image":{"type":"string"},"file_id":{"type":"string"}}}}}]}`
	types = RequestTypes([]byte(schema))
	if _, ok := types[RequestTypeImage]; ok {
		t.Fatalf("tool schema property must not count as image: %v", types)
	}
	if _, ok := types[RequestTypeFile]; ok {
		t.Fatalf("tool schema property must not count as file: %v", types)
	}

	// Anthropic-style image block inside messages.
	anthropic := `{"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","data":"x"}}]}]}`
	if _, ok := RequestTypes([]byte(anthropic))[RequestTypeImage]; !ok {
		t.Fatalf("anthropic image block not detected")
	}
}

func TestApplyPostBodyOverrides(t *testing.T) {
	body := []byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	out, err := ApplyPostBodyOverrides(body, `{"stream_options.include_usage":true,"temperature":0.2}`)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatal(err)
	}
	opts, ok := doc["stream_options"].(map[string]any)
	if !ok || opts["include_usage"] != true {
		t.Fatalf("stream_options = %#v, want include_usage=true", doc["stream_options"])
	}
	if doc["temperature"] != 0.2 {
		t.Fatalf("temperature = %#v, want 0.2", doc["temperature"])
	}

	// Whole object written in one key (the case scalar payload_rules values
	// could not express).
	out, err = ApplyPostBodyOverrides([]byte(`{"model":"m"}`), `{"stream_options":{"include_usage":true}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"stream_options":{"include_usage":true}`) {
		t.Fatalf("object override not applied: %s", out)
	}

	// No-op cases keep the body byte-for-byte.
	for _, raw := range []string{"", "{}", "null"} {
		got, err := ApplyPostBodyOverrides(body, raw)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(body) {
			t.Fatalf("empty override %q rewrote body: %s", raw, got)
		}
	}
	nonJSON := []byte("not json")
	got, err := ApplyPostBodyOverrides(nonJSON, `{"stream_options.include_usage":true}`)
	if err != nil || string(got) != string(nonJSON) {
		t.Fatalf("non-JSON body changed: %q, %v", got, err)
	}
}

func TestValidatePostBodyOverridesAndExcludeRules(t *testing.T) {
	if err := ValidatePostBodyOverrides(`{"stream_options.include_usage":true}`); err != nil {
		t.Fatal(err)
	}
	if err := ValidatePostBodyOverrides(`[]`); err == nil {
		t.Fatal("array post_body_overrides should be rejected")
	}
	if err := ValidateExcludeRequestTypes(`["image","audio"]`); err != nil {
		t.Fatal(err)
	}
	if err := ValidateExcludeRequestTypes(`["imgae"]`); err == nil {
		t.Fatal("unknown request type should be rejected")
	}
	if err := ValidateExcludeRequestRules(`[{"name":"no-tools","match":{"payload":{"tools":{"exists":true}}}}]`); err != nil {
		t.Fatal(err)
	}
	if err := ValidateExcludeRequestRules(`[{"match":{"payload":{"tools":{}}}}]`); err == nil {
		t.Fatal("rule without exists/eq/neq should be rejected")
	}
}

func TestChannelRequestExcludeReason(t *testing.T) {
	imageBody := []byte(`{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"u"}}]}]}`)
	textBody := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)

	f := store.RequestFilter{ExcludeRequestTypes: `["image"]`}
	if reason := ChannelRequestExcludeReason(f, imageBody, "m", "openai", nil); reason == "" {
		t.Fatal("image request should be excluded")
	}
	if reason := ChannelRequestExcludeReason(f, textBody, "m", "openai", nil); reason != "" {
		t.Fatalf("text request should pass, got %q", reason)
	}

	f = store.RequestFilter{ExcludeRequestRules: `[{"name":"no-tools","match":{"payload":{"tools":{"exists":true}}}}]`}
	toolsBody := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`)
	if reason := ChannelRequestExcludeReason(f, toolsBody, "m", "openai", nil); reason != "exclude rule no-tools" {
		t.Fatalf("tools request reason = %q", reason)
	}
	if reason := ChannelRequestExcludeReason(f, textBody, "m", "openai", nil); reason != "" {
		t.Fatalf("text request should pass, got %q", reason)
	}

	f = store.RequestFilter{MaxRequestBodyBytes: 16}
	if reason := ChannelRequestExcludeReason(f, textBody, "m", "openai", nil); reason == "" {
		t.Fatal("oversized body should be excluded")
	}
}

func TestExcludeRequestTypesSkipsChannelBeforeAttempt(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, `{"ok":true}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.GetByID(member.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	ch.ExcludeRequestTypes = `["image"]`
	if err := db.Channel.Update(ch); err != nil {
		t.Fatal(err)
	}

	text := `{"model":"model","messages":[{"role":"user","content":"hi"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(text)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("text request failed: %#v", result)
	}
	if len(upstream.calls) != 1 || !strings.HasPrefix(upstream.calls[0], "https://high.example") {
		t.Fatalf("text request went to %v, want high channel", upstream.calls)
	}

	image := `{"model":"model","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://x/y.png"}}]}]}`
	result, _ = service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(image)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("image request failed: %#v", result)
	}
	if len(upstream.calls) != 2 || !strings.HasPrefix(upstream.calls[1], "https://low.example") {
		t.Fatalf("image request went to %v, want low channel", upstream.calls)
	}
}

func TestPostBodyOverridesAppliedToForwardedBody(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.GetByID(member.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	ch.PostBodyOverrides = `{"stream_options.include_usage":true}`
	if err := db.Channel.Update(ch); err != nil {
		t.Fatal(err)
	}

	body := `{"model":"model","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("request failed: %#v", result)
	}
	if len(upstream.bodies) == 0 || !strings.Contains(string(upstream.bodies[0]), `"include_usage":true`) {
		t.Fatalf("forwarded body missing injected field: %s", upstream.bodies)
	}
}
