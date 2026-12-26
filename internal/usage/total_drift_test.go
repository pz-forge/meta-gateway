package usage

import "testing"

// Some OpenAI-compatible relays answer with a prompt/completion split that does
// not add up to their own total_tokens: production saw channels 32/33 report
// prompt 34373 + completion 46 against total 34412, always exactly 7 tokens low.
// The stored counts stay as reported (a prior decision: the gateway does not
// invent replacements for upstream figures), but the drift must be visible,
// otherwise a lying relay silently skews reconciliation forever.

func TestTotalDriftReportsRelayShortfall(t *testing.T) {
	tokens := Tokens{PromptTokens: 34373, CompletionTokens: 46, TotalTokens: 34412}
	if got := tokens.TotalDrift(); got != 7 {
		t.Fatalf("drift = %d, want 7", got)
	}
}

func TestTotalDriftSilentWhenNumbersAgree(t *testing.T) {
	if got := (Tokens{PromptTokens: 1000, CompletionTokens: 10, TotalTokens: 1010}).TotalDrift(); got != 0 {
		t.Fatalf("drift = %d, want 0", got)
	}
}

// A total that legitimately carries cache or reasoning detail is larger than
// prompt+completion by design; that is not a drift.
func TestTotalDriftIgnoresCacheAndReasoningDetail(t *testing.T) {
	cases := map[string]Tokens{
		"cache read":     {PromptTokens: 1000, CompletionTokens: 10, TotalTokens: 1600, CacheReadTokens: 700},
		"cache creation": {PromptTokens: 1000, CompletionTokens: 10, TotalTokens: 1300, CacheCreationTokens: 290},
		"reasoning":      {PromptTokens: 1000, CompletionTokens: 10, TotalTokens: 1050, ReasoningTokens: 40},
		"missing prompt": {CompletionTokens: 10, TotalTokens: 1010},
		"missing output": {PromptTokens: 1000, TotalTokens: 1010},
		"missing total":  {PromptTokens: 1000, CompletionTokens: 10},
		"nothing at all": {},
	}
	for name, tokens := range cases {
		if got := tokens.TotalDrift(); got != 0 {
			t.Fatalf("%s: drift = %d, want 0", name, got)
		}
	}
}

// The drift is a report, not a repair: normalizing must leave a contradictory
// pair exactly as the relay sent it.
func TestTotalDriftDoesNotRewriteReportedCounts(t *testing.T) {
	tokens := Tokens{PromptTokens: 34373, CompletionTokens: 46, TotalTokens: 34412}
	got := tokens.Normalize()
	if got.TotalTokens != 34412 || got.PromptTokens != 34373 || got.CompletionTokens != 46 {
		t.Fatalf("counts rewritten: %+v", got)
	}
	if got.TotalDrift() != 7 {
		t.Fatalf("drift lost after normalize: %+v", got)
	}
}

func TestExtractFromJSONBodyKeepsRelayTotalAndReportsDrift(t *testing.T) {
	body := []byte(`{"usage":{"prompt_tokens":24891,"completion_tokens":40,"total_tokens":24924}}`)
	tokens := ExtractFromJSONBody(body)
	if tokens.PromptTokens != 24891 || tokens.CompletionTokens != 40 || tokens.TotalTokens != 24924 {
		t.Fatalf("counts: %+v", tokens)
	}
	if got := tokens.TotalDrift(); got != 7 {
		t.Fatalf("drift = %d, want 7", got)
	}
}
