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
// the operator has explicitly told us a model cannot take that modality, skip
// that member before an attempt is spent on it, so the fallback walk lands on a
// model that can.
//
// Only operator-curated rows are trusted. Rows written by the builtin
// classifier or by discovery are ignored on purpose: the classifier labels every
// unknown chat model as "text only", so honouring it would quietly drop every
// vision model nobody annotated (gpt-4o included). The gate therefore has to be
// opt-in per model — annotate it in Model Capabilities and routing obeys.

// requestModalities maps the request-type labels onto capability modalities.
// Tools are deliberately absent: a missing supports_tools flag is far more
// often "nobody set it" than "the model cannot call tools".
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
// curated capability row forbids. Empty means "let it through".
func capabilityGateReasons(capability *domain.Capability, types map[string]struct{}) []string {
	if capability == nil || len(types) == 0 {
		return nil
	}
	modalities := capability.InputModalities
	var carried []string
	for label := range types {
		if modality, ok := requestModalities[label]; ok {
			carried = append(carried, modality)
		}
	}
	if len(carried) == 0 {
		return nil
	}
	// "text" is implied by every chat capability row, so an empty list is a
	// row that only states the endpoint, not a model that refuses everything.
	if len(modalities) == 0 {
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

// curatedCapability returns the operator-maintained capability row for a model,
// trying the upstream name first and the client-facing name second. Classifier
// rows and misses both return nil (no gate).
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
	// Cache the already-filtered result: a classifier-owned row is "no gate",
	// and letting the raw row through on a cache hit would flip the decision
	// between the first and second request for the same model.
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
