package proxy

import (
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

// learnTextOnlyCapability records a "text-only" capability row after an upstream
// explicitly rejected a multimodal request for this model. A manual row wins
// (the operator may know better); otherwise we preserve the existing row's
// protocol fields and only narrow the input modalities, tagging the row as
// learned so the cache can be invalidated and the gate applies immediately.
func (s *Service) learnTextOnlyCapability(effectiveModel, requestedModel, errorText string) {
	if s.db == nil || s.db.ModelCapability == nil {
		return
	}
	if !isTextOnlyRejection(errorText) {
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
	if existing != nil {
		if domain.NormalizeCapabilitySource(existing.Source) == domain.CapabilitySourceManual {
			return
		}
		if !domain.ClassifierOwned(existing.Source) &&
			len(existing.InputModalities) == 1 &&
			strings.EqualFold(strings.TrimSpace(existing.InputModalities[0]), "text") {
			return
		}
	}
	var capability domain.Capability
	if existing != nil {
		capability = *existing
	} else {
		capability = domain.ClassifyModel(name)
	}
	capability.Model = name
	capability.InputModalities = []string{"text"}
	capability.Source = domain.CapabilitySourceLearned
	if strings.TrimSpace(capability.Notes) == "" {
		capability.Notes = "auto-learned: upstream rejected multimodal input"
	}
	if err := s.db.ModelCapability.Upsert(&capability); err != nil {
		log.Printf("proxy: learn text-only capability %q: %v", name, err)
		return
	}
	s.capabilityMu.Lock()
	delete(s.capabilityCache, name)
	s.capabilityMu.Unlock()
	log.Printf("proxy: learned capability for %q: text-only (upstream rejected multimodal input)", name)
}
