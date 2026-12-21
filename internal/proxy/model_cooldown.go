package proxy

import (
	"log"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// memberModel scopes a cooldown to one route member's one upstream model, so a
// model-specific outage (upstream says "no available channel for model X")
// does not park the whole channel for the route's other models.
type memberModel struct {
	MemberID int64
	Model    string
}

func normalizeCooldownModel(model string) string {
	return strings.ToLower(strings.TrimSpace(model))
}

// isModelScopedUnavailable recognizes upstream rejections that only mean "this
// model is unavailable right now", not "this channel/key is broken".
func isModelScopedUnavailable(status int, text string) bool {
	if status < 400 {
		return false
	}
	// Account/auth/transport problems are channel-wide, never model-scoped.
	if isAccountLevelError(status, text) || status == 401 || status == 402 || status == 403 {
		return false
	}
	lower := strings.ToLower(text)
	markers := []string{
		"无可用渠道",
		"没有可用渠道",
		"暂无可用渠道",
		"无可用上游",
		"无可用节点",
		"no available channel",
		"no available channels",
		"no available provider",
		"no available providers",
		"no available deployment",
		"no available upstream",
		"no healthy upstream for this model",
		"暂时没有可用的渠道",
	}
	for _, m := range markers {
		if strings.Contains(lower, m) {
			return true
		}
	}
	// "当前分组 default 下对于模型 X 无可用渠道" variants where wording differs
	// slightly still mention both a group and an unavailable model.
	if (strings.Contains(lower, "当前分组") || strings.Contains(lower, "the group")) &&
		(strings.Contains(lower, "对于模型") || strings.Contains(lower, "for model")) &&
		strings.Contains(lower, "可用") {
		return true
	}
	return false
}

func (s *Service) recordModelCooldown(memberID int64, model string, penalty time.Duration) {
	if memberID <= 0 || penalty <= 0 {
		return
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	if key.Model == "" {
		return
	}
	now := s.now()
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	if s.modelCooldowns == nil {
		s.modelCooldowns = make(map[memberModel]time.Time)
	}
	// Opportunistic sweep so the map does not grow without bound.
	if len(s.modelCooldowns) > 256 {
		for k, until := range s.modelCooldowns {
			if !until.After(now) {
				delete(s.modelCooldowns, k)
			}
		}
	}
	until := now.Add(penalty)
	if prev, ok := s.modelCooldowns[key]; ok && prev.After(until) {
		return
	}
	s.modelCooldowns[key] = until
}

func (s *Service) isModelCooling(memberID int64, model string) bool {
	if memberID <= 0 {
		return false
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	now := s.now()
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	until, ok := s.modelCooldowns[key]
	if !ok {
		return false
	}
	if !until.After(now) {
		delete(s.modelCooldowns, key)
		return false
	}
	return true
}

func (s *Service) clearModelCooldown(memberID int64, model string) {
	if memberID <= 0 {
		return
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	delete(s.modelCooldowns, key)
}

// clearMemberModelCooldowns drops every model-scoped cooldown held for a member.
func (s *Service) clearMemberModelCooldowns(memberID int64) {
	if memberID <= 0 {
		return
	}
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	for key := range s.modelCooldowns {
		if key.MemberID == memberID {
			delete(s.modelCooldowns, key)
		}
	}
}

// maxOutputTokensFor returns the learned output-token ceiling for a model (0 =
// unknown).
func (s *Service) maxOutputTokensFor(model string) int {
	key := normalizeCooldownModel(model)
	if key == "" {
		return 0
	}
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	return s.maxOutputTokens[key]
}

// learnMaxOutputTokens remembers and persists an output-token ceiling learned
// from an upstream rejection, so later requests are clamped before they are
// sent. Manual capability rows keep their source; the numeric ceiling is
// stored as learned metadata.
func (s *Service) learnMaxOutputTokens(effectiveModel, requestedModel string, limit int) {
	if limit <= 0 {
		return
	}
	name := strings.TrimSpace(effectiveModel)
	if name == "" {
		name = strings.TrimSpace(requestedModel)
	}
	if name == "" {
		return
	}
	key := normalizeCooldownModel(name)
	changed := false
	s.paramMu.Lock()
	if s.maxOutputTokens == nil {
		s.maxOutputTokens = make(map[string]int)
	}
	if s.maxOutputTokens[key] != limit {
		s.maxOutputTokens[key] = limit
		changed = true
	}
	s.paramMu.Unlock()
	if !changed || s.db == nil || s.db.ModelCapability == nil {
		return
	}
	existing, err := s.db.ModelCapability.Get(name)
	if err != nil {
		log.Printf("proxy: capability lookup before learning max tokens %q: %v", name, err)
		return
	}
	var capability domain.Capability
	if existing != nil {
		capability = *existing
	} else {
		capability = domain.ClassifyModel(name)
	}
	capability.Model = name
	capability.MaxOutputTokens = limit
	if existing == nil || domain.NormalizeCapabilitySource(existing.Source) != domain.CapabilitySourceManual {
		capability.Source = domain.CapabilitySourceLearned
	}
	if strings.TrimSpace(capability.Notes) == "" {
		capability.Notes = "auto-learned: upstream max_tokens ceiling"
	}
	if err := s.db.ModelCapability.Upsert(&capability); err != nil {
		log.Printf("proxy: learn max output tokens %q: %v", name, err)
		return
	}
	s.capabilityMu.Lock()
	delete(s.capabilityCache, name)
	s.capabilityMu.Unlock()
}
