package adapters

import (
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"testing"
)

func TestChatToGeminiBasic(t *testing.T) {
	body := []byte(`{
		"model": "gemini-2.5-flash",
		"messages": [
			{"role": "system", "content": "You are helpful."},
			{"role": "user", "content": "Hello"},
			{"role": "assistant", "content": "Hi there"},
			{"role": "user", "content": "How are you?"}
		],
		"temperature": 0.5,
		"max_tokens": 128
	}`)
	path, converted, err := chatToGemini(body)
	if err != nil {
		t.Fatalf("chatToGemini: %v", err)
	}
	if path != "models/gemini-2.5-flash:generateContent" {
		t.Fatalf("path = %q", path)
	}
	var request geminiGenerateRequest
	if err := json.Unmarshal(converted, &request); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(request.Contents) != 3 {
		t.Fatalf("contents = %d, want 3 (system extracted)", len(request.Contents))
	}
	if request.Contents[0].Role != "user" || request.Contents[0].Parts[0].Text != "Hello" {
		t.Fatalf("contents[0] = %+v", request.Contents[0])
	}
	if request.Contents[1].Role != "model" || request.Contents[1].Parts[0].Text != "Hi there" {
		t.Fatalf("contents[1] = %+v", request.Contents[1])
	}
	if request.SystemInstruction == nil || request.SystemInstruction.Parts[0].Text != "You are helpful." {
		t.Fatalf("systemInstruction = %+v", request.SystemInstruction)
	}
	if request.GenerationConfig == nil || request.GenerationConfig.Temperature == nil ||
		*request.GenerationConfig.Temperature != 0.5 {
		t.Fatalf("generationConfig = %+v", request.GenerationConfig)
	}
	if request.GenerationConfig.MaxOutputTokens == nil || *request.GenerationConfig.MaxOutputTokens != 128 {
		t.Fatalf("maxOutputTokens = %+v", request.GenerationConfig.MaxOutputTokens)
	}
}

func TestChatToGeminiDeveloperRoleMapsToSystemInstruction(t *testing.T) {
	body := []byte(`{
		"model": "gemini-2.5-flash",
		"messages": [
			{"role": "developer", "content": "Follow these rules."},
			{"role": "user", "content": "Hello"}
		]
	}`)
	_, converted, err := chatToGemini(body)
	if err != nil {
		t.Fatalf("chatToGemini: %v", err)
	}
	var request geminiGenerateRequest
	if err := json.Unmarshal(converted, &request); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if request.SystemInstruction == nil || request.SystemInstruction.Parts[0].Text != "Follow these rules." {
		t.Fatalf("systemInstruction = %+v, want developer text hoisted to systemInstruction", request.SystemInstruction)
	}
	if len(request.Contents) != 1 || request.Contents[0].Role != "user" {
		t.Fatalf("contents = %+v, want only the user message (developer must not become a user turn)", request.Contents)
	}
}

func TestGeminiBuildUpstreamURLPreservesStreamQuery(t *testing.T) {
	adapter := GeminiForwardAdapter{}
	got, err := adapter.BuildUpstreamURL("https://generativelanguage.googleapis.com/v1beta", "models/gemini-2.5-pro:streamGenerateContent?alt=sse")
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(got)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Path != "/v1beta/models/gemini-2.5-pro:streamGenerateContent" {
		t.Fatalf("path = %q", parsed.Path)
	}
	if parsed.Query().Get("alt") != "sse" {
		t.Fatalf("query = %q", parsed.RawQuery)
	}
}

func TestChatToGeminiRejectsTools(t *testing.T) {
	_, _, err := chatToGemini([]byte(`{"model":"gemini-2.5-flash","tools":[{}],"messages":[{"role":"user","content":"hi"}]}`))
	if !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatalf("error = %v, want ErrUnsupportedFeature", err)
	}
}

func TestChatToGeminiStreamingPath(t *testing.T) {
	body := []byte(`{"model":"gemini-2.5-pro","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	path, _, err := chatToGemini(body)
	if err != nil {
		t.Fatalf("chatToGemini: %v", err)
	}
	if !strings.HasPrefix(path, "models/gemini-2.5-pro:streamGenerateContent") {
		t.Fatalf("path = %q, want streamGenerateContent", path)
	}
}

func TestGeminiToOpenAIStreamContentBlockReturnsLocalError(t *testing.T) {
	upstream := strings.NewReader(`data: {"promptFeedback":{"blockReason":"SAFETY"}}

`)
	stream := NewGeminiToOpenAIStream(io.NopCloser(upstream))
	_, err := io.ReadAll(stream)
	if !errors.Is(err, ErrContentBlocked) {
		t.Fatalf("error = %v, want ErrContentBlocked", err)
	}
}

func TestGeminiToOpenAIStreamUsageOnlyStartsWithRole(t *testing.T) {
	upstream := strings.NewReader(`data: {"candidates":[],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":1}}

`)
	stream := NewGeminiToOpenAIStream(io.NopCloser(upstream))
	raw, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, `"delta":{"role":"assistant"}`) {
		t.Fatalf("missing role chunk: %s", text)
	}
	if !strings.Contains(text, `"choices":[]`) || !strings.Contains(text, `"total_tokens":3`) {
		t.Fatalf("invalid usage-only chunk: %s", text)
	}
}

func TestGeminiToChatResponse(t *testing.T) {
	body := []byte(`{
		"candidates": [{
			"content": {"role": "model", "parts": [{"text": "Hello!"}]},
			"finishReason": "STOP"
		}],
		"usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2, "totalTokenCount": 9},
		"modelVersion": "gemini-2.5-flash"
	}`)
	converted, err := geminiToChat(body)
	if err != nil {
		t.Fatalf("geminiToChat: %v", err)
	}
	var outbound struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converted, &outbound); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if outbound.Object != "chat.completion" {
		t.Fatalf("object = %q", outbound.Object)
	}
	if outbound.ID == "" {
		t.Fatal("response id must not be empty")
	}
	if len(outbound.Choices) != 1 {
		t.Fatalf("choices = %d", len(outbound.Choices))
	}
	if outbound.Choices[0].Message.Content != "Hello!" {
		t.Fatalf("content = %q", outbound.Choices[0].Message.Content)
	}
	if outbound.Choices[0].FinishReason != "stop" {
		t.Fatalf("finish_reason = %q", outbound.Choices[0].FinishReason)
	}
	if outbound.Usage.PromptTokens != 7 || outbound.Usage.CompletionTokens != 2 || outbound.Usage.TotalTokens != 9 {
		t.Fatalf("usage = %+v", outbound.Usage)
	}
}

func TestGeminiToChatContentFilter(t *testing.T) {
	body := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"SAFETY"}]}`)
	converted, err := geminiToChat(body)
	if err != nil {
		t.Fatalf("geminiToChat: %v", err)
	}
	var outbound struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(converted, &outbound); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if outbound.Choices[0].FinishReason != "content_filter" {
		t.Fatalf("finish_reason = %q, want content_filter", outbound.Choices[0].FinishReason)
	}
}

func TestGeminiEmbeddingsConversion(t *testing.T) {
	body := []byte(`{"model":"text-embedding-004","input":["hello","world"]}`)
	path, converted, err := embeddingsToGemini(body)
	if err != nil {
		t.Fatalf("embeddingsToGemini: %v", err)
	}
	if path != "models/text-embedding-004:batchEmbedContents" {
		t.Fatalf("path = %q", path)
	}
	var request geminiBatchEmbedRequest
	if err := json.Unmarshal(converted, &request); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(request.Requests) != 2 {
		t.Fatalf("requests = %d", len(request.Requests))
	}

	response := []byte(`{"embeddings":[{"values":[0.1,0.2]},{"values":[0.3,0.4]}]}`)
	convertedResp, err := geminiToEmbeddings(response)
	if err != nil {
		t.Fatalf("geminiToEmbeddings: %v", err)
	}
	var outbound struct {
		Object string `json:"object"`
		Data   []struct {
			Object    string    `json:"object"`
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(convertedResp, &outbound); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if outbound.Object != "list" || len(outbound.Data) != 2 {
		t.Fatalf("outbound = %+v", outbound)
	}
	if outbound.Data[1].Index != 1 || len(outbound.Data[1].Embedding) != 2 {
		t.Fatalf("data[1] = %+v", outbound.Data[1])
	}
}

func TestGeminiToOpenAIStream(t *testing.T) {
	// Two SSE events: one text delta, then a final event with usage + finish.
	upstream := strings.NewReader(
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n" +
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":2,\"totalTokenCount\":5}}\n\n",
	)
	stream := NewGeminiToOpenAIStream(io.NopCloser(upstream))
	raw, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"delta":{"role":"assistant"}`) {
		t.Fatalf("missing role chunk: %s", text)
	}
	if !strings.Contains(text, `"delta":{"content":"Hel"}`) || !strings.Contains(text, `"delta":{"content":"lo"}`) {
		t.Fatalf("missing content deltas: %s", text)
	}
	if !strings.Contains(text, `"finish_reason":"stop"`) {
		t.Fatalf("missing finish_reason: %s", text)
	}
	if !strings.Contains(text, `"prompt_tokens":3`) || !strings.Contains(text, `"completion_tokens":2`) {
		t.Fatalf("missing usage: %s", text)
	}
	if !strings.Contains(text, "data: [DONE]") {
		t.Fatalf("missing [DONE]: %s", text)
	}
}

func TestGeminiToOpenAIStreamTruncatedOmitsDone(t *testing.T) {
	// A cut-off stream (EOF without finishReason or [DONE]) must not be turned
	// into a completed chat stream by a synthetic [DONE]; the delivery layer
	// then appends its stream_interrupted frame and the client can retry.
	upstream := strings.NewReader(
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hal\"}]}}]}\n\n",
	)
	stream := NewGeminiToOpenAIStream(io.NopCloser(upstream))
	raw, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"content":"Hal"`) {
		t.Fatalf("missing content delta: %s", text)
	}
	if strings.Contains(text, "[DONE]") {
		t.Fatalf("truncated stream must not emit [DONE]: %s", text)
	}
	if strings.Contains(text, "finish_reason") {
		t.Fatalf("truncated stream must not fabricate finish_reason: %s", text)
	}
}

func TestChatToGeminiHonorsMaxCompletionTokens(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want int
	}{
		{
			name: "max_completion_tokens",
			body: `{"model":"gemini-2.5-pro","messages":[{"role":"user","content":"hi"}],"max_completion_tokens":8192}`,
			want: 8192,
		},
		{
			name: "max_output_tokens",
			body: `{"model":"gemini-2.5-pro","messages":[{"role":"user","content":"hi"}],"max_output_tokens":2048}`,
			want: 2048,
		},
		{
			name: "max_tokens wins over aliases",
			body: `{"model":"gemini-2.5-pro","messages":[{"role":"user","content":"hi"}],"max_tokens":512,"max_completion_tokens":8192}`,
			want: 512,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, converted, err := chatToGemini([]byte(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			var req struct {
				GenerationConfig struct {
					MaxOutputTokens int `json:"maxOutputTokens"`
				} `json:"generationConfig"`
			}
			if err := json.Unmarshal(converted, &req); err != nil {
				t.Fatalf("decode converted: %v (%s)", err, converted)
			}
			if req.GenerationConfig.MaxOutputTokens != tc.want {
				t.Fatalf("maxOutputTokens=%d want %d (%s)", req.GenerationConfig.MaxOutputTokens, tc.want, converted)
			}
		})
	}
}

func TestChatToGeminiForwardsImages(t *testing.T) {
	_, converted, err := chatToGemini([]byte(`{
		"model":"gemini-2.5-pro",
		"messages":[{"role":"user","content":[
			{"type":"text","text":"describe"},
			{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}},
			{"type":"image_url","image_url":{"url":"https://example.com/pic.webp?x=1"}}
		]}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	var req struct {
		Contents []struct {
			Role  string `json:"role"`
			Parts []struct {
				Text       string `json:"text"`
				InlineData *struct {
					MimeType string `json:"mimeType"`
					Data     string `json:"data"`
				} `json:"inlineData"`
				FileData *struct {
					MimeType string `json:"mimeType"`
					FileURI  string `json:"fileUri"`
				} `json:"fileData"`
			} `json:"parts"`
		} `json:"contents"`
	}
	if err := json.Unmarshal(converted, &req); err != nil {
		t.Fatalf("decode converted: %v (%s)", err, converted)
	}
	if len(req.Contents) != 1 || len(req.Contents[0].Parts) != 3 {
		t.Fatalf("want text + 2 image parts, got %s", converted)
	}
	parts := req.Contents[0].Parts
	if parts[0].Text != "describe" {
		t.Fatalf("text part wrong: %+v", parts[0])
	}
	if parts[1].InlineData == nil || parts[1].InlineData.MimeType != "image/png" || parts[1].InlineData.Data != "AAAA" {
		t.Fatalf("inlineData part wrong: %+v", parts[1])
	}
	if parts[2].FileData == nil || parts[2].FileData.FileURI != "https://example.com/pic.webp?x=1" || parts[2].FileData.MimeType != "image/webp" {
		t.Fatalf("fileData part wrong: %+v", parts[2])
	}
}
