package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/relay"
)

func TestParsePromptCachePolicy(t *testing.T) {
	policy, err := parsePromptCachePolicy(`{"enabled":true,"min_bytes":4096,"targets":["system","message"]}`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !policy.Enabled || policy.MinBytes != 4096 {
		t.Fatalf("policy = %+v", policy)
	}
	if policy.Targets[promptCacheTargetTools] {
		t.Fatalf("tools target should be off: %+v", policy.Targets)
	}

	// Defaults: on, 1 KB floor, all three breakpoints.
	policy, err = parsePromptCachePolicy(`{"enabled":true}`)
	if err != nil {
		t.Fatalf("parse defaults: %v", err)
	}
	if policy.MinBytes != defaultPromptCacheMinBytes || len(policy.Targets) != 3 {
		t.Fatalf("defaults = %+v", policy)
	}

	if _, err := parsePromptCachePolicy(`{"enabled":true,"targets":["nope"]}`); err == nil {
		t.Fatal("unknown target accepted")
	}
	if _, err := parsePromptCachePolicy(`{"enabled":true,"min_bytes":-1}`); err == nil {
		t.Fatal("negative min_bytes accepted")
	}
	if err := ValidatePromptCachePolicy(`not json`); err == nil {
		t.Fatal("garbage accepted")
	}
	if err := ValidatePromptCachePolicy(`{}`); err != nil {
		t.Fatalf("empty object rejected: %v", err)
	}
}

func TestApplyPromptCacheWritesAllTargets(t *testing.T) {
	policy, _ := parsePromptCachePolicy(`{"enabled":true,"min_bytes":0}`)
	body := []byte(`{
		"model":"claude-sonnet-4",
		"system":"you are a helpful agent",
		"tools":[{"name":"read","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"first"},
			{"role":"assistant","content":"ok"},
			{"role":"user","content":"second"}
		]
	}`)
	out, changed := ApplyPromptCache(body, policy)
	if !changed {
		t.Fatal("no breakpoint written")
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	system, ok := doc["system"].([]any)
	if !ok || len(system) != 1 {
		t.Fatalf("system should be lifted into a block list: %#v", doc["system"])
	}
	if ctrl := system[0].(map[string]any)["cache_control"]; ctrl == nil {
		t.Fatalf("system block has no cache_control: %#v", system[0])
	}
	tools := doc["tools"].([]any)
	if tools[0].(map[string]any)["cache_control"] == nil {
		t.Fatalf("last tool has no cache_control: %#v", tools[0])
	}
	messages := doc["messages"].([]any)
	last := messages[2].(map[string]any)
	blocks, ok := last["content"].([]any)
	if !ok || len(blocks) != 1 {
		t.Fatalf("last user message should be a block list: %#v", last["content"])
	}
	if blocks[0].(map[string]any)["cache_control"] == nil {
		t.Fatalf("last user block has no cache_control: %#v", blocks[0])
	}
	// Earlier turns must stay untouched.
	if _, converted := messages[0].(map[string]any)["content"].([]any); converted {
		t.Fatalf("first message was rewritten: %#v", messages[0])
	}
}

func TestApplyPromptCacheRespectsFloorAndNonAnthropicBodies(t *testing.T) {
	policy, _ := parsePromptCachePolicy(`{"enabled":true}`)
	small := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if _, changed := ApplyPromptCache(small, policy); changed {
		t.Fatal("tiny prompt got a breakpoint; the cache write surcharge is not worth it")
	}

	policy.MinBytes = 0
	if _, changed := ApplyPromptCache([]byte(`not json at all`), policy); changed {
		t.Fatal("non-JSON body was touched")
	}
	// Already fully marked up: no second breakpoint on the same block.
	marked := []byte(`{"model":"m","system":[{"type":"text","text":"s","cache_control":{"type":"ephemeral"}}],"messages":[]}`)
	if _, changed := ApplyPromptCache(marked, policy); changed {
		t.Fatalf("existing breakpoint duplicated: %s", marked)
	}
}

// TestApplyPromptCacheSharesBreakpointBudgetWithClient pins Anthropic's hard
// limit of four cache_control blocks per request: when the client already
// placed breakpoints, the injected targets must stop instead of pushing the
// request to 5+ breakpoints (which Anthropic rejects with a 400).
func TestApplyPromptCacheSharesBreakpointBudgetWithClient(t *testing.T) {
	policy, _ := parsePromptCachePolicy(`{"enabled":true,"min_bytes":0}`)
	body := []byte(`{
		"model":"claude-sonnet-4",
		"system":"you are a helpful agent",
		"tools":[{"name":"read","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":[
				{"type":"text","text":"a","cache_control":{"type":"ephemeral","ttl":"1h"}},
				{"type":"text","text":"b","cache_control":{"type":"ephemeral"}}
			]},
			{"role":"assistant","content":"ok"},
			{"role":"user","content":"second"}
		]
	}`)
	out, changed := ApplyPromptCache(body, policy)
	if !changed {
		t.Fatal("expected system/tools breakpoints to be injected")
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if got := countCacheBreakpoints(doc); got != maxPromptCacheBreakpoints {
		t.Fatalf("breakpoints = %d, want exactly %d", got, maxPromptCacheBreakpoints)
	}
	// The client's own blocks and their ttl survive untouched.
	msgs := doc["messages"].([]any)
	blocks := msgs[0].(map[string]any)["content"].([]any)
	ctrl := blocks[0].(map[string]any)["cache_control"].(map[string]any)
	if ctrl["ttl"] != "1h" {
		t.Fatalf("client cache_control rewritten: %#v", ctrl)
	}
	// The budget was spent before the message target, so the last user turn
	// stays a plain string instead of gaining a fifth breakpoint.
	last := msgs[2].(map[string]any)
	if content, ok := last["content"].(string); !ok || content != "second" {
		t.Fatalf("last user turn should be untouched once the budget is spent: %#v", last["content"])
	}

	// A client that already used all four breakpoints gets the body untouched.
	full := []byte(`{
		"model":"claude-sonnet-4",
		"system":"s","tools":[{"name":"t","input_schema":{}}],
		"messages":[
			{"role":"user","content":[{"type":"text","text":"a","cache_control":{"type":"ephemeral"}},{"type":"text","text":"b","cache_control":{"type":"ephemeral"}}]},
			{"role":"assistant","content":[{"type":"text","text":"c","cache_control":{"type":"ephemeral"}}]},
			{"role":"user","content":[{"type":"text","text":"d","cache_control":{"type":"ephemeral"}}]}
		]
	}`)
	if _, changed := ApplyPromptCache(full, policy); changed {
		t.Fatal("a body with four client breakpoints must not be touched")
	}
}

const anthropicReply = `{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"hi"}],"model":"claude-sonnet-4","stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`

func TestAutoPromptCacheEndToEndOnAnthropicChannel(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, anthropicReply),
		response(http.StatusOK, anthropicReply),
	}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	service.SetAdapterRegistry(adapters.NewRegistry(http.DefaultClient))

	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.GetByID(member.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	channel.TypeHint = "anthropic"
	channel.AutoPromptCache = `{"enabled":true,"min_bytes":0}`
	if err := db.Channel.Update(channel); err != nil {
		t.Fatal(err)
	}

	body := `{"model":"model","system":"you are an agent","messages":[{"role":"user","content":"hello"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("result = %#v", result)
	}
	if len(upstream.bodies) != 1 || !strings.Contains(string(upstream.bodies[0]), `"cache_control"`) {
		t.Fatalf("upstream body has no cache_control: %s", upstream.bodies)
	}
}

func TestAutoPromptCacheIgnoredForOpenAIChannel(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	member, _ := db.RouteMember.GetByID(highMemberID)
	channel, _ := db.Channel.GetByID(member.ChannelID)
	channel.AutoPromptCache = `{"enabled":true,"min_bytes":0}`
	if err := db.Channel.Update(channel); err != nil {
		t.Fatal(err)
	}

	body := `{"model":"model","messages":[{"role":"user","content":"hello"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("result = %#v", result)
	}
	if strings.Contains(string(upstream.bodies[0]), `"cache_control"`) {
		t.Fatalf("OpenAI channel got an Anthropic-only field: %s", upstream.bodies[0])
	}
}

func TestApplyPromptCacheKeyStableAndNonOverriding(t *testing.T) {
	a := `{"model":"gpt-4o","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hi"}]}`
	b := `{"model":"gpt-4o","messages":[{"role":"system","content":"sys"},{"role":"user","content":"something else"}]}`
	ka, ok := ApplyPromptCacheKey([]byte(a))
	if !ok {
		t.Fatal("expected a prompt_cache_key to be injected")
	}
	kb, ok := ApplyPromptCacheKey([]byte(b))
	if !ok {
		t.Fatal("expected a prompt_cache_key to be injected")
	}
	if keyOf(t, ka) != keyOf(t, kb) {
		t.Fatal("same static prefix should yield the same prompt_cache_key")
	}

	c := `{"model":"gpt-4o","messages":[{"role":"system","content":"another system"},{"role":"user","content":"hi"}]}`
	kc, _ := ApplyPromptCacheKey([]byte(c))
	if keyOf(t, ka) == keyOf(t, kc) {
		t.Fatal("different static prefix should yield a different prompt_cache_key")
	}

	withKey := `{"model":"gpt-4o","prompt_cache_key":"client-key","messages":[{"role":"user","content":"hi"}]}`
	if out, changed := ApplyPromptCacheKey([]byte(withKey)); changed || string(out) != withKey {
		t.Fatalf("client-supplied key was overridden: %s", out)
	}
	if _, changed := ApplyPromptCacheKey([]byte("not json")); changed {
		t.Fatal("non-JSON body was modified")
	}
}

func keyOf(t *testing.T, body []byte) string {
	t.Helper()
	var doc struct {
		PromptCacheKey string `json:"prompt_cache_key"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("decode keyed body: %v", err)
	}
	if doc.PromptCacheKey == "" {
		t.Fatalf("no prompt_cache_key in body: %s", body)
	}
	return doc.PromptCacheKey
}

func TestAutoPromptCacheKeyInjectedOnOpenAIChannel(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	member, _ := db.RouteMember.GetByID(highMemberID)
	channel, _ := db.Channel.GetByID(member.ChannelID)
	channel.AutoPromptCache = `{"enabled":true,"prompt_cache_key":true}`
	if err := db.Channel.Update(channel); err != nil {
		t.Fatal(err)
	}

	body := `{"model":"model","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("result = %#v", result)
	}
	if len(upstream.bodies) != 1 || !strings.Contains(string(upstream.bodies[0]), `"prompt_cache_key"`) {
		t.Fatalf("upstream body has no prompt_cache_key: %s", upstream.bodies)
	}
	if strings.Contains(string(upstream.bodies[0]), `"cache_control"`) {
		t.Fatalf("OpenAI channel got an Anthropic-only field: %s", upstream.bodies[0])
	}
}

func TestAutoPromptCacheKeyNotInjectedWithoutOptIn(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	member, _ := db.RouteMember.GetByID(highMemberID)
	channel, _ := db.Channel.GetByID(member.ChannelID)
	channel.AutoPromptCache = `{"enabled":true}`
	if err := db.Channel.Update(channel); err != nil {
		t.Fatal(err)
	}

	body := `{"model":"model","messages":[{"role":"user","content":"hello"}]}`
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(body)})
	if result == nil || result.StatusCode != http.StatusOK {
		t.Fatalf("result = %#v", result)
	}
	if strings.Contains(string(upstream.bodies[0]), `"prompt_cache_key"`) {
		t.Fatalf("prompt_cache_key injected without the opt-in: %s", upstream.bodies[0])
	}
}
