package httpapi

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestEnsureStreamUsageOptionPreservesLargeIntegers(t *testing.T) {
	body := []byte(`{"model":"m","stream":true,"seed":9007199254740993,"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"big":{"type":"integer","default":1234567890123456789}}}}}],"messages":[]}`)
	out := ensureStreamUsageOption(body)
	if !json.Valid(out) {
		t.Fatalf("invalid json: %s", out)
	}
	if !bytes.Contains(out, []byte(`"seed":9007199254740993`)) || !bytes.Contains(out, []byte(`"default":1234567890123456789`)) {
		t.Fatalf("large integers lost precision: %s", out)
	}
	if !bytes.Contains(out, []byte(`"stream_options":{"include_usage":true}`)) {
		t.Fatalf("include_usage missing: %s", out)
	}

	withOptions := ensureStreamUsageOption([]byte(`{"model":"m","stream":true,"stream_options":{"trace":{"id":9007199254740993}},"seed":9007199254740993}`))
	if !bytes.Contains(withOptions, []byte(`"id":9007199254740993`)) || !bytes.Contains(withOptions, []byte(`"include_usage":true`)) || !bytes.Contains(withOptions, []byte(`"seed":9007199254740993`)) {
		t.Fatalf("existing stream_options or numbers not preserved: %s", withOptions)
	}

	orig := []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"seed":9007199254740993}`)
	if got := ensureStreamUsageOption(orig); !bytes.Equal(got, orig) {
		t.Fatalf("body rewritten unnecessarily: %s", got)
	}

	nullOptions := ensureStreamUsageOption([]byte(`{"model":"m","stream":true,"stream_options":null,"seed":9007199254740993}`))
	if !bytes.Contains(nullOptions, []byte(`"include_usage":true`)) || !bytes.Contains(nullOptions, []byte(`"seed":9007199254740993`)) {
		t.Fatalf("null stream_options not replaced cleanly: %s", nullOptions)
	}

	garbage := []byte("not-json")
	if got := ensureStreamUsageOption(garbage); !bytes.Equal(got, garbage) {
		t.Fatalf("invalid body must pass through unchanged: %s", got)
	}
}
