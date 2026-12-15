package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"

	"github.com/lan/meta-gateway/internal/store"
)

// Request-content channel filters. Unlike payload_rules (which rewrite or
// reject a body once a channel has already been picked), these run before
// selection: a channel that cannot serve the request is removed from the
// candidate pool, so the gateway never spends an attempt, a key or a health
// signal on an upstream that was never going to answer.
//
// Three channel fields feed this:
//   - exclude_request_types   JSON array of labels derived from the body
//                             (image, audio, video, file, tools, tool_choice,
//                             stream, response_format)
//   - exclude_request_rules   JSON array of {name, match} rules using the
//                             payload_rules match language (model / protocol /
//                             headers / payload conditions)
//   - max_request_body_bytes  skip the channel when the body is larger

// Request type labels accepted by exclude_request_types.
const (
	RequestTypeImage          = "image"
	RequestTypeAudio          = "audio"
	RequestTypeVideo          = "video"
	RequestTypeFile           = "file"
	RequestTypeTools          = "tools"
	RequestTypeToolChoice     = "tool_choice"
	RequestTypeStream         = "stream"
	RequestTypeResponseFormat = "response_format"
)

// RequestTypeLabels is the closed set exclude_request_types accepts.
var RequestTypeLabels = []string{
	RequestTypeImage,
	RequestTypeAudio,
	RequestTypeVideo,
	RequestTypeFile,
	RequestTypeTools,
	RequestTypeToolChoice,
	RequestTypeStream,
	RequestTypeResponseFormat,
}

// RequestTypes reports which capability labels a request body carries. Only
// the conversation payload (messages / input / content) is inspected: tool
// schemas and response_format carry arbitrary user JSON whose property names
// ("file", "image") must not be mistaken for real multimodal input.
func RequestTypes(body []byte) map[string]struct{} {
	types := map[string]struct{}{}
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return types
	}
	for _, key := range []string{"messages", "input", "content"} {
		if v, ok := doc[key]; ok {
			collectNodeTypes(v, types)
		}
	}
	if hasNonEmptyList(doc["tools"]) || hasNonEmptyList(doc["functions"]) {
		types[RequestTypeTools] = struct{}{}
	}
	if v, ok := doc["tool_choice"]; ok && v != nil {
		types[RequestTypeToolChoice] = struct{}{}
	}
	if v, ok := doc["stream"].(bool); ok && v {
		types[RequestTypeStream] = struct{}{}
	}
	if v, ok := doc["response_format"]; ok && v != nil {
		types[RequestTypeResponseFormat] = struct{}{}
	}
	return types
}

func hasNonEmptyList(v any) bool {
	list, ok := v.([]any)
	return ok && len(list) > 0
}

func collectNodeTypes(node any, types map[string]struct{}) {
	switch v := node.(type) {
	case map[string]any:
		if s, ok := v["type"].(string); ok {
			markTypeLabel(strings.ToLower(s), types)
		}
		for key, child := range v {
			switch strings.ToLower(key) {
			case "image_url":
				types[RequestTypeImage] = struct{}{}
			case "input_audio":
				types[RequestTypeAudio] = struct{}{}
			case "video_url":
				types[RequestTypeVideo] = struct{}{}
			case "file_id":
				types[RequestTypeFile] = struct{}{}
			}
			collectNodeTypes(child, types)
		}
	case []any:
		for _, child := range v {
			collectNodeTypes(child, types)
		}
	}
}

func markTypeLabel(label string, types map[string]struct{}) {
	switch label {
	case "image_url", "image", "input_image":
		types[RequestTypeImage] = struct{}{}
	case "input_audio", "audio":
		types[RequestTypeAudio] = struct{}{}
	case "video_url", "video":
		types[RequestTypeVideo] = struct{}{}
	case "file", "input_file", "file_id":
		types[RequestTypeFile] = struct{}{}
	}
}

// RequestExcludeRule is one entry of a channel's exclude_request_rules. When
// Match holds for the incoming request, the channel is skipped.
type RequestExcludeRule struct {
	Name  string       `json:"name,omitempty"`
	Match PayloadMatch `json:"match"`
}

func parseRequestTypeList(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	var labels []string
	if err := json.Unmarshal([]byte(trimmed), &labels); err != nil {
		return nil, fmt.Errorf("exclude_request_types must be a JSON array of strings: %w", err)
	}
	seen := make(map[string]struct{}, len(labels))
	out := make([]string, 0, len(labels))
	for _, label := range labels {
		norm := strings.ToLower(strings.TrimSpace(label))
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out, nil
}

func parseRequestExcludeRules(raw string) ([]RequestExcludeRule, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	var rules []RequestExcludeRule
	if err := json.Unmarshal([]byte(trimmed), &rules); err != nil {
		return nil, fmt.Errorf("exclude_request_rules must be a JSON array of {name, match}: %w", err)
	}
	return rules, nil
}

// ValidateExcludeRequestTypes checks a channel's exclude_request_types value
// against the closed label set, so a typo is rejected instead of silently
// never matching.
func ValidateExcludeRequestTypes(raw string) error {
	labels, err := parseRequestTypeList(raw)
	if err != nil {
		return err
	}
	known := make(map[string]struct{}, len(RequestTypeLabels))
	for _, label := range RequestTypeLabels {
		known[label] = struct{}{}
	}
	for _, label := range labels {
		if _, ok := known[label]; !ok {
			return fmt.Errorf("exclude_request_types: unknown type %q (known: %s)", label, strings.Join(RequestTypeLabels, ", "))
		}
	}
	return nil
}

// ValidateExcludeRequestRules checks a channel's exclude_request_rules value.
func ValidateExcludeRequestRules(raw string) error {
	rules, err := parseRequestExcludeRules(raw)
	if err != nil {
		return err
	}
	for i, rule := range rules {
		for path, cond := range rule.Match.Payload {
			if err := ValidateJSONPath(path); err != nil {
				return fmt.Errorf("exclude_request_rules[%d]: payload %q: %w", i, path, err)
			}
			if cond.Exists == nil && cond.Eq == nil && cond.Neq == nil {
				return fmt.Errorf("exclude_request_rules[%d]: payload %q needs exists, eq or neq", i, path)
			}
		}
	}
	return nil
}

// ValidatePostBodyOverrides checks a channel's post_body_overrides value: a
// JSON object of JSON-path → arbitrary JSON value.
func ValidatePostBodyOverrides(raw string) error {
	_, err := parsePostBodyOverrides(raw)
	return err
}

func parsePostBodyOverrides(raw string) (map[string]json.RawMessage, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" || trimmed == "{}" {
		return nil, nil
	}
	var overrides map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &overrides); err != nil {
		return nil, fmt.Errorf("post_body_overrides must be a JSON object of path → value: %w", err)
	}
	for path := range overrides {
		if err := ValidateJSONPath(path); err != nil {
			return nil, fmt.Errorf("post_body_overrides: %w", err)
		}
	}
	return overrides, nil
}

// ApplyPostBodyOverrides injects a channel's post_body_overrides into a request
// body. overridesJSON is a JSON object of JSON-path → arbitrary JSON value, e.g.
// {"stream_options.include_usage": true} or {"stream_options": {"json": {...}}}.
// Values may be objects, arrays or scalars, so a whole nested object can be
// written in one key. An empty value is a no-op; a body that is not a JSON
// object is returned untouched (the override cannot apply).
func ApplyPostBodyOverrides(body []byte, overridesJSON string) ([]byte, error) {
	overrides, err := parsePostBodyOverrides(overridesJSON)
	if err != nil {
		return nil, err
	}
	if len(overrides) == 0 {
		return body, nil
	}
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil || doc == nil {
		return body, nil
	}
	// Deterministic order: a parent path and its child ("stream_options" and
	// "stream_options.include_usage") always land in the same sequence.
	paths := make([]string, 0, len(overrides))
	for path := range overrides {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		valDec := json.NewDecoder(bytes.NewReader(overrides[path]))
		valDec.UseNumber()
		var val any
		if err := valDec.Decode(&val); err != nil {
			return nil, fmt.Errorf("post_body_overrides %q: %w", path, err)
		}
		if err := jsonPathSet(doc, path, val); err != nil {
			return nil, fmt.Errorf("post_body_overrides %q: %w", path, err)
		}
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("post_body_overrides: %w", err)
	}
	return out, nil
}

// ChannelRequestExcludeReason reports why a channel's request-content filters
// reject this request ("" when the channel may serve it). The reason is for
// logs and the admin test endpoint; the caller only cares about the emptiness.
func ChannelRequestExcludeReason(f store.RequestFilter, body []byte, model, protocol string, headers map[string]string) string {
	if f.MaxRequestBodyBytes > 0 && int64(len(body)) > f.MaxRequestBodyBytes {
		return fmt.Sprintf("request body is %d bytes, channel limit is %d", len(body), f.MaxRequestBodyBytes)
	}
	if labels, err := parseRequestTypeList(f.ExcludeRequestTypes); err == nil && len(labels) > 0 {
		present := RequestTypes(body)
		for _, label := range labels {
			if _, ok := present[label]; ok {
				return "request carries type " + label
			}
		}
	}
	if rules, err := parseRequestExcludeRules(f.ExcludeRequestRules); err == nil && len(rules) > 0 {
		var doc map[string]any
		decoded := false
		decodeDoc := func() (map[string]any, error) {
			if decoded {
				return doc, nil
			}
			decoded = true
			dec := json.NewDecoder(bytes.NewReader(body))
			dec.UseNumber()
			if err := dec.Decode(&doc); err != nil {
				return nil, err
			}
			return doc, nil
		}
		for _, rule := range rules {
			if matchPayloadRule(rule.Match, model, protocol, headers, decodeDoc) {
				if rule.Name != "" {
					return "exclude rule " + rule.Name
				}
				return "exclude rule"
			}
		}
	}
	return ""
}

// requestContentExcludes returns the channels whose request-content filters
// reject this request. Called once per request so the filters never cost an
// attempt: excluded channels are handed to the selector as if they were
// unhealthy, and it simply picks the next one.
func (s *Service) requestContentExcludes(req *Request) map[int64]struct{} {
	out := map[int64]struct{}{}
	filters, err := s.db.Channel.ListRequestFilters()
	if err != nil {
		log.Printf("proxy: load channel request filters: %v", err)
		return out
	}
	for _, f := range filters {
		if reason := ChannelRequestExcludeReason(f, req.Body, req.Model, req.DownstreamProtocol, req.Headers); reason != "" {
			out[f.ChannelID] = struct{}{}
			log.Printf("proxy: channel=%d skipped for model=%s: %s", f.ChannelID, req.Model, reason)
		}
	}
	return out
}
