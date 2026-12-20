package proxy

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestAggregateChatStreamZeroPlaceholderUsage pins the rule that a zeroed
// placeholder usage frame (seen from some OpenAI-compatible upstreams) can
// never erase real token counts aggregated from the same stream, regardless
// of whether it arrives before or after the real usage frame.
func TestAggregateChatStreamZeroPlaceholderUsage(t *testing.T) {
	realFrame := `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`
	zeroFrame := `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`
	done := `data: [DONE]`

	cases := []struct {
		name  string
		parts []string
	}{
		{"placeholder after real", []string{realFrame, zeroFrame, done}},
		{"placeholder before real", []string{zeroFrame, realFrame, done}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := aggregateChatStream(strings.NewReader(strings.Join(tc.parts, "\n\n") + "\n\n"))
			if err != nil {
				t.Fatalf("aggregate: %v", err)
			}
			var parsed struct {
				Usage map[string]float64 `json:"usage"`
			}
			if err := json.Unmarshal(out, &parsed); err != nil {
				t.Fatalf("decode: %v %s", err, out)
			}
			if parsed.Usage["prompt_tokens"] != 10 || parsed.Usage["completion_tokens"] != 5 || parsed.Usage["total_tokens"] != 15 {
				t.Fatalf("usage = %v, want real counts", parsed.Usage)
			}
		})
	}
}
