package proxy

import (
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// Capability-aware routing (bifrost's model capabilities, LiteLLM's model_info
// filtering): when a request carries an image / audio / video / file input and
// the model is known not to take that modality, skip the member before an
// attempt is spent on it, so the fallback walk lands on a model that can.
//
// Two sources of truth, in order:
//
//  1. A curated capability row (operator-authored or catalog). Authoritative.
//  2. The builtin family table (domain.ClassifyModalities) — applied only when
//     the family is recognised, so an unknown model name is never gated.
//
// Rows written by discovery are just the classifier's output stored in the
// database, so they are ignored here rather than trusted twice.
//
// Tools are deliberately absent from the gate: a missing supports_tools flag is
// far more often "nobody set it" than "the model cannot call tools".

// requestModalities maps the request-type labels onto capability modalities.
var requestModalities = map[string]string{
	RequestTypeImage: "image",
	RequestTypeAudio: "audio",
	RequestTypeVideo: "video",
	RequestTypeFile:  "file",
}

const capabilityCacheTTL = time.Minute

type capabilityCacheEntry struct {
	capability *domain.Capability
	expires    time.Time
}

// capabilityGateReasons lists the modalities this request needs but the
// capability row forbids. Empty means "let it through".
func capabilityGateReasons(capability *domain.Capability, types map[string]struct{}) []string {
	if capability == nil {
		return nil
	}
	// A row that never enumerated modalities is not a statement that the model
	// refuses everything.
	if len(capability.InputModalities) == 0 {
		return nil
	}
	return modalityGateReasons(capability.InputModalities, types)
}

// modalityGateReasons is the actual comparison: which of the request's
// modalities are missing from the model's declared input modalities.
func modalityGateReasons(modalities []string, types map[string]struct{}) []string {
	if len(types) == 0 || len(modalities) == 0 {
		return nil
	}
	var carried []string
	for label := range types {
		if modality, ok := requestModalities[label]; ok {
			carried = append(carried, modality)
		}
	}
	if len(carried) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(modalities))
	for _, modality := range modalities {
		allowed[strings.ToLower(strings.TrimSpace(modality))] = struct{}{}
	}
	sort.Strings(carried)
	var reasons []string
	for _, modality := range carried {
		if _, ok := allowed[modality]; !ok {
			reasons = append(reasons, modality)
		}
	}
	return reasons
}

// capabilityGateReasonsFor decides whether a candidate may take a request.
func (s *Service) capabilityGateReasonsFor(effectiveModel, requestedModel string, types map[string]struct{}) []string {
	if capability := s.curatedCapability(effectiveModel, requestedModel); capability != nil {
		return capabilityGateReasons(capability, types)
	}
	for _, name := range []string{effectiveModel, requestedModel} {
		if modalities, known := domain.ClassifyModalities(name); known {
			return modalityGateReasons(modalities, types)
		}
	}
	return nil
}

// curatedCapability returns the operator-maintained capability row for a model,
// trying the upstream name first and the client-facing name second. Classifier
// rows and misses both return nil (no curated gate).
func (s *Service) curatedCapability(names ...string) *domain.Capability {
	if s.db == nil || s.db.ModelCapability == nil {
		return nil
	}
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if capability := s.cachedCapability(name); capability != nil {
			return capability
		}
	}
	return nil
}

func (s *Service) cachedCapability(name string) *domain.Capability {
	s.capabilityMu.Lock()
	entry, ok := s.capabilityCache[name]
	s.capabilityMu.Unlock()
	if ok && time.Now().Before(entry.expires) {
		return entry.capability
	}
	capability, err := s.db.ModelCapability.Get(name)
	if err != nil {
		log.Printf("proxy: capability lookup %q: %v", name, err)
		capability = nil
	}
	// Cache the already-filtered result: a classifier-owned row is "no curated
	// gate", and letting the raw row through on a cache hit would flip the
	// decision between the first and second request for the same model.
	if capability != nil && domain.ClassifierOwned(capability.Source) {
		capability = nil
	}
	s.capabilityMu.Lock()
	if s.capabilityCache == nil {
		s.capabilityCache = map[string]capabilityCacheEntry{}
	}
	s.capabilityCache[name] = capabilityCacheEntry{
		capability: capability,
		expires:    time.Now().Add(capabilityCacheTTL),
	}
	s.capabilityMu.Unlock()
	return capability
}

// capabilityMismatch builds the 400 that surfaces when every candidate was
// skipped by the gate.
func capabilityMismatch(model string, reasons []string) error {
	return fmt.Errorf("%w: %s does not accept %s input", ErrCapabilityMismatch, model, strings.Join(reasons, ", "))
}

// modalityKeywords maps a capability modality to the words an upstream error
// message may use for it.
var modalityKeywords = []struct {
	modality string
	words    []string
}{
	{"image", []string{"image", "vision", "image_url", "图片", "图像", "视觉"}},
	{"audio", []string{"audio", "speech", "input_audio", "音频", "语音"}},
	{"video", []string{"video", "video_url", "视频"}},
	{"file", []string{"file", "pdf", "文件", "文档"}},
}

var modalityRejectionWords = []string{
	"not supported", "unsupported", "does not support", "doesn't support",
	"not allowed", "cannot process", "不支持", "暂不支持", "无法支持", "无法处理",
}

var modalityInputWords = []string{"input", "输入"}
var modalityOutputWords = []string{"output", "输出"}

type modalityRejectionInfo struct {
	generic   bool
	input     []string
	output    []string
	ambiguous []string
}

// parseModalityRejection extracts the input/output modalities an upstream
// error says are unsupported. A message like "unsupported input or output
// modalities" carries no specific modality and is reported as generic so the
// caller can infer the rejected side from the request itself.
func parseModalityRejection(text string) modalityRejectionInfo {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" || !containsAnyString(lower, modalityRejectionWords) {
		return modalityRejectionInfo{}
	}
	info := modalityRejectionInfo{}
	info.generic = strings.Contains(lower, "modalit") || strings.Contains(lower, "模态")
	inputMention := containsAnyString(lower, modalityInputWords)
	outputMention := containsAnyString(lower, modalityOutputWords)
	for _, keyword := range modalityKeywords {
		if !containsAnyString(lower, keyword.words) {
			continue
		}
		switch {
		case inputMention && !outputMention:
			info.input = appendUniqueModality(info.input, keyword.modality)
		case outputMention && !inputMention:
			info.output = appendUniqueModality(info.output, keyword.modality)
		default:
			info.ambiguous = appendUniqueModality(info.ambiguous, keyword.modality)
		}
	}
	return info
}

func containsAnyString(haystack string, needles []string) bool {
	for _, needle := range needles {
		if strings.Contains(haystack, needle) {
			return true
		}
	}
	return false
}

func appendUniqueModality(list []string, modality string) []string {
	for _, item := range list {
		if item == modality {
			return list
		}
	}
	return append(list, modality)
}

func removeModalities(base, rejected []string) []string {
	if len(rejected) == 0 {
		return base
	}
	drop := make(map[string]struct{}, len(rejected))
	for _, modality := range rejected {
		drop[strings.ToLower(strings.TrimSpace(modality))] = struct{}{}
	}
	out := make([]string, 0, len(base))
	seen := map[string]struct{}{}
	for _, modality := range base {
		norm := strings.ToLower(strings.TrimSpace(modality))
		if norm == "" {
			continue
		}
		if _, gone := drop[norm]; gone {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out
}

// requestedOutputModalities inspects the request top-level fields that ask for
// non-text output (modalities / response_modalities arrays, or an audio output
// spec on chat completions).
func requestedOutputModalities(body []byte) []string {
	if len(body) == 0 {
		return nil
	}
	var doc struct {
		Modalities         []string        `json:"modalities"`
		ResponseModalities []string        `json:"response_modalities"`
		Audio              json.RawMessage `json:"audio"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil
	}
	var out []string
	collect := func(values []string) {
		for _, value := range values {
			norm := strings.ToLower(strings.TrimSpace(value))
			if norm == "" || norm == "text" {
				continue
			}
			out = appendUniqueModality(out, norm)
		}
	}
	collect(doc.Modalities)
	collect(doc.ResponseModalities)
	if trimmed := strings.TrimSpace(string(doc.Audio)); trimmed != "" && trimmed != "null" && trimmed != "{}" {
		out = appendUniqueModality(out, "audio")
	}
	return out
}

// learnRejectedModalities records learned capability narrowing after an
// upstream rejects the request's input/output modalities. A manual row wins
// (the operator may know better). For a specific rejection ("image input is
// not supported") only that modality is removed; for the generic "unsupported
// input or output modalities" the modalities actually carried by the request
// are inferred and narrowed. The row is tagged as learned so the cache is
// invalidated and the gate applies immediately.
func (s *Service) learnRejectedModalities(effectiveModel, requestedModel, errorText string, requestBody []byte, types map[string]struct{}) {
	if s.db == nil || s.db.ModelCapability == nil {
		return
	}
	textOnly := isTextOnlyRejection(errorText)
	info := parseModalityRejection(errorText)
	if !textOnly && !info.generic && len(info.input) == 0 && len(info.output) == 0 && len(info.ambiguous) == 0 {
		return
	}
	carriedInput := make([]string, 0, len(types))
	for label := range types {
		if modality, ok := requestModalities[label]; ok {
			carriedInput = appendUniqueModality(carriedInput, modality)
		}
	}
	carriedOutput := requestedOutputModalities(requestBody)
	if info.generic {
		for _, modality := range carriedInput {
			info.input = appendUniqueModality(info.input, modality)
		}
		for _, modality := range carriedOutput {
			info.output = appendUniqueModality(info.output, modality)
		}
		// A generic modality rejection with a concrete carried modality is
		// narrowed on that modality; only when nothing identifies the side do
		// we fall back to the text-only interpretation.
		if textOnly && (len(carriedInput) > 0 || len(carriedOutput) > 0) {
			textOnly = false
		}
	}
	// Side-less specific rejections ("unsupported modality: image") are routed
	// by what the request actually carried.
	for _, modality := range info.ambiguous {
		inCarried := containsModality(carriedInput, modality)
		outCarried := containsModality(carriedOutput, modality)
		switch {
		case inCarried && !outCarried:
			info.input = appendUniqueModality(info.input, modality)
		case outCarried && !inCarried:
			info.output = appendUniqueModality(info.output, modality)
		default:
			info.input = appendUniqueModality(info.input, modality)
		}
	}
	if textOnly {
		info.input = []string{"text"}
		info.output = nil
	}
	if len(info.input) == 0 && len(info.output) == 0 {
		return
	}
	name := strings.TrimSpace(effectiveModel)
	if name == "" {
		name = strings.TrimSpace(requestedModel)
	}
	if name == "" {
		return
	}
	existing, err := s.db.ModelCapability.Get(name)
	if err != nil {
		log.Printf("proxy: capability lookup before learning %q: %v", name, err)
		return
	}
	if existing != nil && domain.NormalizeCapabilitySource(existing.Source) == domain.CapabilitySourceManual {
		return
	}
	var capability domain.Capability
	if existing != nil {
		capability = *existing
	} else {
		capability = domain.ClassifyModel(name)
	}
	capability.Model = name
	if textOnly {
		capability.InputModalities = []string{"text"}
	} else {
		base := capability.InputModalities
		if len(base) == 0 {
			base = []string{"text"}
		}
		next := removeModalities(base, info.input)
		if len(next) == 0 {
			next = []string{"text"}
		}
		if len(info.input) > 0 {
			capability.InputModalities = next
		}
		if len(info.output) > 0 {
			capability.OutputModalities = removeModalities(capability.OutputModalities, info.output)
		}
	}
	capability.Source = domain.CapabilitySourceLearned
	if strings.TrimSpace(capability.Notes) == "" {
		capability.Notes = "auto-learned: upstream rejected requested modalities"
	}
	if err := s.db.ModelCapability.Upsert(&capability); err != nil {
		log.Printf("proxy: learn capability %q: %v", name, err)
		return
	}
	s.capabilityMu.Lock()
	delete(s.capabilityCache, name)
	s.capabilityMu.Unlock()
	log.Printf("proxy: learned capability for %q: rejected input=%v output=%v text_only=%v", name, info.input, info.output, textOnly)
}

func containsModality(list []string, modality string) bool {
	for _, item := range list {
		if strings.EqualFold(item, modality) {
			return true
		}
	}
	return false
}
