// Gemini adapter: translates between the OpenAI wire contract and the native
// Google Gemini API (generativelanguage.googleapis.com).
package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/usage"
)

// DefaultGeminiBaseURL is the AI Studio (developer API) endpoint.
const DefaultGeminiBaseURL = "https://generativelanguage.googleapis.com/v1beta"

// GeminiGenerateContentPath builds the per-model endpoint used for both
// generateContent and streamGenerateContent.
func GeminiGenerateContentPath(model string) string {
	return "models/" + url.PathEscape(model) + ":generateContent"
}

func geminiStreamGenerateContentPath(model string) string {
	return "models/" + url.PathEscape(model) + ":streamGenerateContent?alt=sse"
}

// GeminiForwardAdapter translates OpenAI requests to the native Gemini API.
type GeminiForwardAdapter struct{}

func (GeminiForwardAdapter) Name() string { return "gemini" }

func (GeminiForwardAdapter) IsFor(typeHint, platform string) bool {
	return CanonicalType(firstNonEmpty(typeHint, platform)) == "gemini"
}

func parseGeminiBaseURL(baseURL string) (*url.URL, error) {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		base = DefaultGeminiBaseURL
	}
	parsed, err := url.Parse(base)
	if err != nil || !parsed.IsAbs() || parsed.Host == "" || parsed.User != nil ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("invalid base URL")
	}
	return parsed, nil
}

func (GeminiForwardAdapter) BuildUpstreamURL(baseURL, upstreamPath string) (string, error) {
	parsed, err := parseGeminiBaseURL(baseURL)
	if err != nil {
		return "", err
	}
	rel := strings.Trim(strings.TrimSpace(upstreamPath), "/")
	if rel == "" {
		return "", errors.New("invalid upstream path")
	}
	pathPart, rawQuery, _ := strings.Cut(rel, "?")
	if pathPart == "" {
		return "", errors.New("invalid upstream path")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/" + pathPart
	parsed.RawQuery = rawQuery
	parsed.Fragment = ""
	return parsed.String(), nil
}

func (GeminiForwardAdapter) AuthHeaders(apiKey string) http.Header {
	headers := http.Header{}
	headers.Set("x-goog-api-key", apiKey)
	headers.Set("Content-Type", "application/json")
	return headers
}

func (GeminiForwardAdapter) TransformRequest(openAIPath string, body []byte) (string, []byte, error) {
	switch openAIPath {
	case "", "chat/completions":
		return chatToGemini(body)
	case "embeddings":
		return embeddingsToGemini(body)
	default:
		return "", nil, ErrUnsupportedPath
	}
}

func (GeminiForwardAdapter) TransformResponse(openAIPath string, body []byte) ([]byte, error) {
	switch openAIPath {
	case "", "chat/completions":
		return geminiToChat(body)
	case "embeddings":
		return geminiToEmbeddings(body)
	default:
		return nil, ErrUnsupportedPath
	}
}

func (GeminiForwardAdapter) WrapStream(openAIPath string, source io.ReadCloser) (io.ReadCloser, error) {
	if openAIPath != "" && openAIPath != "chat/completions" {
		return nil, ErrUnsupportedPath
	}
	return NewGeminiToOpenAIStream(source), nil
}

func (GeminiForwardAdapter) ExtractUsage(_ string, body []byte) (usage.Tokens, bool) {
	tokens := usage.ExtractFromJSONBody(body)
	return tokens, tokens.Valid()
}

var _ ForwardAdapter = GeminiForwardAdapter{}

// ---- request conversion ----

type geminiInlineData struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

type geminiFileData struct {
	MimeType string `json:"mimeType,omitempty"`
	FileURI  string `json:"fileUri"`
}

type geminiContentPart struct {
	Text       string            `json:"text,omitempty"`
	InlineData *geminiInlineData `json:"inlineData,omitempty"`
	FileData   *geminiFileData   `json:"fileData,omitempty"`
}

type geminiContent struct {
	Role  string              `json:"role,omitempty"`
	Parts []geminiContentPart `json:"parts"`
}

type geminiGenerationConfig struct {
	Temperature     *float64 `json:"temperature,omitempty"`
	TopP            *float64 `json:"topP,omitempty"`
	MaxOutputTokens *int     `json:"maxOutputTokens,omitempty"`
	StopSequences   []string `json:"stopSequences,omitempty"`
}

type geminiGenerateRequest struct {
	Contents          []geminiContent         `json:"contents"`
	SystemInstruction *geminiContent          `json:"systemInstruction,omitempty"`
	GenerationConfig  *geminiGenerationConfig `json:"generationConfig,omitempty"`
}

type openAIChatPayload struct {
	Model               string            `json:"model"`
	Stream              bool              `json:"stream"`
	Tools               []json.RawMessage `json:"tools"`
	Temperature         *float64          `json:"temperature"`
	TopP                *float64          `json:"top_p"`
	MaxTokens           *int              `json:"max_tokens"`
	MaxCompletionTokens *int              `json:"max_completion_tokens"`
	MaxOutputTokens     *int              `json:"max_output_tokens"`
	Stop                any               `json:"stop"`
	Messages            []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
}

// chatToGemini converts an OpenAI chat/completions body into a Gemini
// generateContent request, returning the upstream path and converted body.
func chatToGemini(body []byte) (string, []byte, error) {
	var payload openAIChatPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", nil, fmt.Errorf("gemini: decode chat request: %w", err)
	}
	model := strings.TrimSpace(payload.Model)
	if model == "" {
		return "", nil, errors.New("gemini: model is required")
	}
	if len(payload.Tools) > 0 {
		return "", nil, fmt.Errorf("%w: tools are not supported", ErrUnsupportedFeature)
	}

	req := geminiGenerateRequest{Contents: []geminiContent{}}
	var systemParts []geminiContentPart
	for _, message := range payload.Messages {
		role := strings.ToLower(strings.TrimSpace(message.Role))
		text := contentToText(message.Content)
		switch role {
		case "system", "developer":
			if text != "" {
				systemParts = append(systemParts, geminiContentPart{Text: text})
			}
		case "assistant":
			if text != "" {
				req.Contents = append(req.Contents, geminiContent{Role: "model", Parts: []geminiContentPart{{Text: text}}})
			}
		case "tool":
			return "", nil, fmt.Errorf("%w: tool messages are not supported", ErrUnsupportedFeature)
		default: // user
			if parts := contentToGeminiParts(message.Content); len(parts) > 0 {
				req.Contents = append(req.Contents, geminiContent{Role: "user", Parts: parts})
			}
		}
	}
	if len(systemParts) > 0 {
		req.SystemInstruction = &geminiContent{Parts: systemParts}
	}

	config := &geminiGenerationConfig{}
	hasConfig := false
	if payload.Temperature != nil {
		config.Temperature = payload.Temperature
		hasConfig = true
	}
	if payload.TopP != nil {
		config.TopP = payload.TopP
		hasConfig = true
	}
	if limit := effectiveMaxTokens(payload.MaxTokens, payload.MaxCompletionTokens, payload.MaxOutputTokens); limit != nil {
		config.MaxOutputTokens = limit
		hasConfig = true
	}
	if stops, ok := openAIStops(payload.Stop); ok && len(stops) > 0 {
		config.StopSequences = stops
		hasConfig = true
	}
	if hasConfig {
		req.GenerationConfig = config
	}

	converted, err := json.Marshal(req)
	if err != nil {
		return "", nil, fmt.Errorf("gemini: encode request: %w", err)
	}
	path := GeminiGenerateContentPath(model)
	if payload.Stream {
		path = geminiStreamGenerateContentPath(model)
	}
	return path, converted, nil
}

// contentToText flattens OpenAI message content (string or parts array) to text.
func contentToText(content any) string {
	switch value := content.(type) {
	case string:
		return value
	case []any:
		var builder strings.Builder
		for _, part := range value {
			if object, ok := part.(map[string]any); ok {
				if text, ok := object["text"].(string); ok {
					builder.WriteString(text)
				}
			}
		}
		return builder.String()
	case nil:
		return ""
	default:
		return ""
	}
}

// contentToGeminiParts converts OpenAI user content into Gemini parts. Text
// parts become text parts and image_url parts become inlineData (base64 data
// URLs) or fileData (http/https URLs); unsupported parts are skipped.
func contentToGeminiParts(content any) []geminiContentPart {
	switch value := content.(type) {
	case string:
		if value == "" {
			return nil
		}
		return []geminiContentPart{{Text: value}}
	case []any:
		parts := make([]geminiContentPart, 0, len(value))
		for _, entry := range value {
			object, ok := entry.(map[string]any)
			if !ok {
				continue
			}
			if text, ok := object["text"].(string); ok && text != "" {
				parts = append(parts, geminiContentPart{Text: text})
				continue
			}
			if typ, _ := object["type"].(string); typ == "image_url" {
				if part, ok := geminiImagePart(object["image_url"]); ok {
					parts = append(parts, part)
				}
			}
		}
		return parts
	case nil:
		return nil
	default:
		return nil
	}
}

func geminiImagePart(raw any) (geminiContentPart, bool) {
	object, ok := raw.(map[string]any)
	if !ok {
		return geminiContentPart{}, false
	}
	url, _ := object["url"].(string)
	url = strings.TrimSpace(url)
	if url == "" {
		return geminiContentPart{}, false
	}
	lower := strings.ToLower(url)
	if strings.HasPrefix(lower, "data:") {
		mediaType, data, ok := parseImageDataURL(url)
		if !ok {
			return geminiContentPart{}, false
		}
		return geminiContentPart{InlineData: &geminiInlineData{MimeType: mediaType, Data: data}}, true
	}
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return geminiContentPart{FileData: &geminiFileData{FileURI: url, MimeType: imageMimeFromURL(url)}}, true
	}
	return geminiContentPart{}, false
}

// imageMimeFromURL guesses the media type from a URL's extension so Gemini's
// fileData carries a mimeType when one is obvious.
func imageMimeFromURL(rawURL string) string {
	path := rawURL
	if cut, _, found := strings.Cut(path, "?"); found {
		path = cut
	}
	lower := strings.ToLower(path)
	switch {
	case strings.HasSuffix(lower, ".png"):
		return "image/png"
	case strings.HasSuffix(lower, ".jpg"), strings.HasSuffix(lower, ".jpeg"):
		return "image/jpeg"
	case strings.HasSuffix(lower, ".gif"):
		return "image/gif"
	case strings.HasSuffix(lower, ".webp"):
		return "image/webp"
	default:
		return ""
	}
}

func openAIStops(value any) ([]string, bool) {
	switch typed := value.(type) {
	case string:
		return []string{typed}, true
	case []any:
		stops := make([]string, 0, len(typed))
		for _, entry := range typed {
			if text, ok := entry.(string); ok && text != "" {
				stops = append(stops, text)
			}
		}
		return stops, len(stops) > 0
	default:
		return nil, false
	}
}

// ---- response conversion ----

type geminiGenerateResponse struct {
	ID             string `json:"id"`
	PromptFeedback *struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	Candidates []struct {
		Content      geminiContent `json:"content"`
		FinishReason string        `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *struct {
		PromptTokenCount        int `json:"promptTokenCount"`
		CandidatesTokenCount    int `json:"candidatesTokenCount"`
		ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
		TotalTokenCount         int `json:"totalTokenCount"`
		CachedContentTokenCount int `json:"cachedContentTokenCount"`
	} `json:"usageMetadata"`
	ModelVersion string `json:"modelVersion"`
}

// geminiToChat converts a Gemini generateContent response into OpenAI
// chat.completion format.
func geminiToChat(body []byte) ([]byte, error) {
	var response geminiGenerateResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("gemini: decode response: %w", err)
	}
	if response.PromptFeedback != nil && strings.TrimSpace(response.PromptFeedback.BlockReason) != "" {
		return nil, fmt.Errorf("%w: %s", ErrContentBlocked, response.PromptFeedback.BlockReason)
	}
	choices := make([]map[string]any, 0, len(response.Candidates))
	for _, candidate := range response.Candidates {
		var text strings.Builder
		for _, part := range candidate.Content.Parts {
			if part.Text != "" {
				text.WriteString(part.Text)
			}
		}
		choices = append(choices, map[string]any{
			"index": 0,
			"message": map[string]any{
				"role":    "assistant",
				"content": text.String(),
			},
			"finish_reason": mapGeminiFinishReason(candidate.FinishReason),
		})
	}
	responseID := strings.TrimSpace(response.ID)
	if responseID == "" {
		responseID = fmt.Sprintf("chatcmpl-gemini-%d", nowUnix())
	}
	model := strings.TrimSpace(response.ModelVersion)
	if model == "" {
		model = "gemini"
	}
	outbound := map[string]any{
		"id":      responseID,
		"object":  "chat.completion",
		"created": nowUnix(),
		"model":   model,
		"choices": choices,
	}
	if response.UsageMetadata != nil {
		outbound["usage"] = geminiUsage(
			response.UsageMetadata.PromptTokenCount,
			response.UsageMetadata.CandidatesTokenCount,
			response.UsageMetadata.ThoughtsTokenCount,
			response.UsageMetadata.TotalTokenCount,
			response.UsageMetadata.CachedContentTokenCount,
		)
	}
	return json.Marshal(outbound)
}

// geminiUsage builds the OpenAI usage block for a Gemini usageMetadata.
//
// Gemini's promptTokenCount already includes cached content, and its thinking
// tokens arrive separately from candidatesTokenCount. Downstream OpenAI clients
// (new-api, LiteLLM, the Responses pivot) only price a cache hit or a reasoning
// token when it shows up in the standard prompt_tokens_details /
// completion_tokens_details blocks, so both are emitted. The internal
// cache_read_tokens alias stays because the usage Tee meters converted bodies
// through it.
func geminiUsage(prompt, candidates, thoughts, total, cached int) map[string]any {
	// Thinking tokens are billed output: fold them into completion_tokens and
	// keep total_tokens = prompt + completion.
	completion := candidates + thoughts
	if total < prompt+completion {
		total = prompt + completion
	}
	usage := map[string]any{
		"prompt_tokens":     prompt,
		"completion_tokens": completion,
		"total_tokens":      total,
	}
	if cached > 0 {
		usage["cache_read_tokens"] = cached
		usage["prompt_tokens_details"] = map[string]any{"cached_tokens": cached}
	}
	if thoughts > 0 {
		usage["completion_tokens_details"] = map[string]any{"reasoning_tokens": thoughts}
	}
	return usage
}

func mapGeminiFinishReason(reason string) string {
	switch strings.ToUpper(strings.TrimSpace(reason)) {
	case "STOP":
		return "stop"
	case "MAX_TOKENS":
		return "length"
	case "SAFETY", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "RECITATION", "OTHER":
		return "content_filter"
	default:
		return ""
	}
}

func nowUnix() int64 {
	return time.Now().Unix()
}

// ---- embeddings conversion ----

type geminiEmbeddingRequestItem struct {
	Content geminiContent `json:"content"`
}

type geminiBatchEmbedRequest struct {
	Requests []geminiEmbeddingRequestItem `json:"requests"`
}

type openAIEmbeddingsPayload struct {
	Model string `json:"model"`
	Input any    `json:"input"`
}

// embeddingsToGemini converts an OpenAI embeddings body into a Gemini
// batchEmbedContents request.
func embeddingsToGemini(body []byte) (string, []byte, error) {
	var payload openAIEmbeddingsPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", nil, fmt.Errorf("gemini: decode embeddings request: %w", err)
	}
	model := strings.TrimSpace(payload.Model)
	if model == "" {
		return "", nil, errors.New("gemini: model is required")
	}
	inputs := openAIEmbeddingInputs(payload.Input)
	if len(inputs) == 0 {
		return "", nil, errors.New("gemini: input is required")
	}
	requests := make([]geminiEmbeddingRequestItem, 0, len(inputs))
	for _, text := range inputs {
		requests = append(requests, geminiEmbeddingRequestItem{
			Content: geminiContent{Role: "user", Parts: []geminiContentPart{{Text: text}}},
		})
	}
	converted, err := json.Marshal(geminiBatchEmbedRequest{Requests: requests})
	if err != nil {
		return "", nil, fmt.Errorf("gemini: encode embeddings request: %w", err)
	}
	return "models/" + url.PathEscape(model) + ":batchEmbedContents", converted, nil
}

// openAIEmbeddingInputs normalizes OpenAI embedding input (string or array) to a
// list of strings.
func openAIEmbeddingInputs(input any) []string {
	switch typed := input.(type) {
	case string:
		if strings.TrimSpace(typed) != "" {
			return []string{typed}
		}
	case []any:
		inputs := make([]string, 0, len(typed))
		for _, entry := range typed {
			if text, ok := entry.(string); ok && strings.TrimSpace(text) != "" {
				inputs = append(inputs, text)
			}
		}
		return inputs
	}
	return nil
}

// geminiToEmbeddings converts a Gemini batchEmbedContents response into OpenAI
// embeddings format.
func geminiToEmbeddings(body []byte) ([]byte, error) {
	var response struct {
		Embeddings []struct {
			Values []float64 `json:"values"`
		} `json:"embeddings"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("gemini: decode embeddings response: %w", err)
	}
	data := make([]map[string]any, 0, len(response.Embeddings))
	for index, embedding := range response.Embeddings {
		data = append(data, map[string]any{
			"object":    "embedding",
			"index":     index,
			"embedding": embedding.Values,
		})
	}
	outbound := map[string]any{
		"object": "list",
		"data":   data,
		"model":  "gemini-embedding",
	}
	return json.Marshal(outbound)
}

// GeminiModelAdapter lists models from the Gemini API (GET /v1beta/models).
type GeminiModelAdapter struct {
	name   string
	client *http.Client
}

func NewGeminiModelAdapter(name string, client *http.Client) *GeminiModelAdapter {
	if client == nil {
		client = &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 15 * time.Second}}
	}
	return &GeminiModelAdapter{name: name, client: client}
}

func (a *GeminiModelAdapter) Name() string { return a.name }

func geminiModelEndpoint(baseURL string) (string, error) {
	parsed, err := parseGeminiBaseURL(baseURL)
	if err != nil {
		return "", err
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/models"
	return parsed.String(), nil
}

func (a *GeminiModelAdapter) ListModels(ctx context.Context, baseURL, apiKey string) ([]string, error) {
	endpoint, err := geminiModelEndpoint(baseURL)
	if err != nil {
		return nil, &Error{Kind: ErrorInvalidURL}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, &Error{Kind: ErrorInvalidURL}
	}
	req.Header.Set("x-goog-api-key", apiKey)
	req.Header.Set("Accept", "application/json")
	ApplyHeaderOverride(ctx, req)
	resp, err := a.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, &Error{Kind: ErrorTransport}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &Error{Kind: ErrorStatus, Status: resp.StatusCode, RetryAfter: retryAfterFromHeader(resp.Header)}
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxModelResponseBytes+1))
	if readErr != nil {
		return nil, &Error{Kind: ErrorTransport}
	}
	if len(body) > maxModelResponseBytes {
		return nil, &Error{Kind: ErrorTooLarge}
	}
	var payload struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, &Error{Kind: ErrorPayload}
	}
	unique := make(map[string]struct{}, len(payload.Models))
	for _, model := range payload.Models {
		name := strings.TrimSpace(strings.TrimPrefix(model.Name, "models/"))
		if name != "" {
			unique[name] = struct{}{}
		}
	}
	models := make([]string, 0, len(unique))
	for name := range unique {
		models = append(models, name)
	}
	sort.Strings(models)
	return models, nil
}
