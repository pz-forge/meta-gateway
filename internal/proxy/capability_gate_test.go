package proxy

import (
	"context"
	"net/http"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

func TestCapabilityGateReasons(t *testing.T) {
	textOnly := &domain.Capability{
		InputModalities: []string{"text"},
		Source:          domain.CapabilitySourceManual,
	}
	if reasons := capabilityGateReasons(textOnly, map[string]struct{}{RequestTypeImage: {}}); len(reasons) != 1 || reasons[0] != "image" {
		t.Fatalf("reasons = %v", reasons)
	}
	if reasons := capabilityGateReasons(textOnly, map[string]struct{}{RequestTypeTools: {}}); len(reasons) != 0 {
		t.Fatalf("tools must not gate: %v", reasons)
	}
	vision := &domain.Capability{InputModalities: []string{"text", "image"}, Source: domain.CapabilitySourceManual}
	if reasons := capabilityGateReasons(vision, map[string]struct{}{RequestTypeImage: {}}); len(reasons) != 0 {
		t.Fatalf("vision model gated: %v", reasons)
	}
	// A row that never enumerated modalities is not a statement that the model
	// refuses everything.
	blank := &domain.Capability{Source: domain.CapabilitySourceManual}
	if reasons := capabilityGateReasons(blank, map[string]struct{}{RequestTypeImage: {}}); len(reasons) != 0 {
		t.Fatalf("blank modalities gated: %v", reasons)
	}
	if reasons := capabilityGateReasons(nil, map[string]struct{}{RequestTypeImage: {}}); len(reasons) != 0 {
		t.Fatalf("nil capability gated: %v", reasons)
	}
}

func imageBody() []byte {
	return []byte(`{"model":"model","messages":[{"role":"user","content":[{"type":"text","text":"what is this"},{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]}]}`)
}

func textBody() []byte {
	return []byte(`{"model":"model","messages":[{"role":"user","content":"plain text"}]}`)
}

func TestCapabilityGateSkipsAnnotatedTextOnlyModel(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, `{"ok":true}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, lowMemberID := setupProxy(t, upstream)

	// Only the preferred member is annotated text-only: it maps the route's
	// "model" onto an upstream model with a curated capability row.
	highMember, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	highMember.MappingJSON = `{"real":"text-only-model"}`
	if err := db.RouteMember.Update(highMember); err != nil {
		t.Fatal(err)
	}
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model:           "text-only-model",
		InputModalities: []string{"text"},
		Source:          domain.CapabilitySourceManual,
	}); err != nil {
		t.Fatal(err)
	}

	_, meta := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: imageBody()})
	if meta == nil {
		t.Fatal("no attempt meta")
	}
	if meta.MemberID == highMemberID {
		t.Fatalf("image request still went to the text-only member (high=%d)", highMemberID)
	}
	if meta.MemberID != lowMemberID {
		t.Fatalf("image request landed on member %d, want low=%d", meta.MemberID, lowMemberID)
	}
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1 (the skipped member must not be called)", len(upstream.bodies))
	}

	// Plain text still takes the preferred member: the gate only removes
	// members for the modality the request actually carries.
	_, meta = service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: textBody()})
	if meta == nil || meta.MemberID != highMemberID {
		t.Fatalf("text request meta = %#v, want high=%d", meta, highMemberID)
	}
}

func TestCapabilityGateIgnoresClassifierRows(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, `{"ok":true}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	// Discovery rows are what auto-tagging writes: "text only" there means
	// "nobody annotated this model", not "this model cannot see".
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model:           "model",
		InputModalities: []string{"text"},
		Source:          domain.CapabilitySourceDiscovery,
	}); err != nil {
		t.Fatal(err)
	}

	_, meta := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: imageBody()})
	if meta == nil || meta.MemberID != highMemberID {
		t.Fatalf("discovery row gated a request: meta=%#v want high=%d", meta, highMemberID)
	}
	// Second call hits the memo: it must agree with the first one.
	_, meta = service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: imageBody()})
	if meta == nil || meta.MemberID != highMemberID {
		t.Fatalf("cached discovery row gated a request: meta=%#v want high=%d", meta, highMemberID)
	}
}

func TestCapabilityGateReturns400WhenEveryMemberIsTextOnly(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{}}
	service, db, _, _ := setupProxy(t, upstream)

	// Both members serve "model" through the same route, so one curated row
	// gates the whole route.
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model:           "model",
		InputModalities: []string{"text"},
		Source:          domain.CapabilitySourceManual,
	}); err != nil {
		t.Fatal(err)
	}

	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: imageBody()})
	if result == nil || result.StatusCode != http.StatusBadRequest {
		t.Fatalf("result = %#v, want 400", result)
	}
	if len(upstream.bodies) != 0 {
		t.Fatalf("upstream was called %d times, want 0", len(upstream.bodies))
	}
}

func TestTextOnlyRejectionLearnsCapability(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusBadRequest, `{"error":{"message":"该模型不支持图片/音频/文件输入 (model model is text-only)"}}`),
	}}
	service, db, _, lowMemberID := setupProxy(t, upstream)
	low, err := db.RouteMember.GetByID(lowMemberID)
	if err != nil {
		t.Fatal(err)
	}
	low.Enabled = false
	if err := db.RouteMember.Update(low); err != nil {
		t.Fatal(err)
	}

	first := service.ChatCompletions(context.Background(), Request{Model: "model", Body: imageBody()})
	if first == nil || (first.StatusCode != http.StatusBadRequest && first.Err == nil) {
		t.Fatalf("expected the upstream 400 to surface, got %#v", first)
	}
	if len(upstream.calls) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.calls))
	}

	capability, err := db.ModelCapability.Get("model")
	if err != nil {
		t.Fatal(err)
	}
	if capability == nil {
		t.Fatal("text-only rejection did not create a capability row")
	}
	if domain.NormalizeCapabilitySource(capability.Source) != domain.CapabilitySourceLearned {
		t.Fatalf("source = %q, want learned", capability.Source)
	}
	if len(capability.InputModalities) != 1 || capability.InputModalities[0] != "text" {
		t.Fatalf("input modalities = %v, want [text]", capability.InputModalities)
	}

	// The learned row is effective immediately: a second image request is gated
	// before reaching upstream.
	second := service.ChatCompletions(context.Background(), Request{Model: "model", Body: imageBody()})
	if second == nil || second.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected the second image request to be gated with 400, got %#v", second)
	}
	if len(upstream.calls) != 1 {
		t.Fatalf("upstream calls after gated request = %d, want 1", len(upstream.calls))
	}
}

func TestCapabilityGateUsesKnownFamiliesWithoutAnnotations(t *testing.T) {
	service := &Service{}
	image := map[string]struct{}{RequestTypeImage: {}}
	if reasons := service.capabilityGateReasonsFor("deepseek-chat", "", image); len(reasons) != 1 || reasons[0] != "image" {
		t.Fatalf("deepseek-chat reasons=%v, want [image]", reasons)
	}
	if reasons := service.capabilityGateReasonsFor("gpt-4o", "", image); len(reasons) != 0 {
		t.Fatalf("gpt-4o gated: %v", reasons)
	}
	if reasons := service.capabilityGateReasonsFor("my-company-model", "", image); len(reasons) != 0 {
		t.Fatalf("unknown family gated: %v", reasons)
	}
}

func TestCapabilityGateSkipsKnownTextOnlyFamilyEndToEnd(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, lowMemberID := setupProxy(t, upstream)

	highMember, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	highMember.MappingJSON = `{"real":"deepseek-chat"}`
	if err := db.RouteMember.Update(highMember); err != nil {
		t.Fatal(err)
	}

	_, meta := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: imageBody()})
	if meta == nil || meta.MemberID == highMemberID {
		t.Fatalf("image request went to the text-only family member: meta=%#v", meta)
	}
	if meta.MemberID != lowMemberID {
		t.Fatalf("landed on member %d, want low=%d", meta.MemberID, lowMemberID)
	}
}
