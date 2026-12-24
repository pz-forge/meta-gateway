package proxy

import (
	"log"
	"math"
	"sort"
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
		// Traditional-Chinese variants. A zh-TW new-api relay (production
		// channel 24, "靴貓公益站") reports a model-scoped gap in Traditional
		// Chinese. Without these markers the same outage that the simplified
		// strings already recognize fell through to the channel-wide branch:
		// the whole member was cooled and the channel consecutive-failure
		// counter was bumped, risking auto-disable of a channel that only one
		// model was missing on. "這個模型的上游暫時無法使用（已試過其他渠道）"
		// is new-api saying "this model's upstream is temporarily unavailable
		// (other channels already tried)" — strictly model-scoped.
		"無可用渠道",
		"沒有可用渠道",
		"暫無可用渠道",
		"沒有可用的渠道",
		"暫無可用的渠道",
		"無可用上游",
		"無可用節點",
		"模型的上游暫時無法使用",
		"模型的上游暂时无法使用",
		"已試過其他渠道",
		"已试过其他渠道",
	}
	for _, m := range markers {
		if strings.Contains(lower, m) {
			return true
		}
	}
	// "当前分组 default 下对于模型 X 无可用渠道" variants where wording differs
	// slightly still mention both a group and an unavailable model. Match both
	// the simplified and Traditional spellings of "current group" / "for model"
	// so a zh-TW relay lands here too.
	if (strings.Contains(lower, "当前分组") || strings.Contains(lower, "當前分組") || strings.Contains(lower, "the group")) &&
		(strings.Contains(lower, "对于模型") || strings.Contains(lower, "對於模型") || strings.Contains(lower, "for model")) &&
		strings.Contains(lower, "可用") {
		return true
	}
	return false
}

// modelScopedMaxCooldown caps the escalating cooldown for a model-scoped
// outage ("No available channel for model X under group Y").
const modelScopedMaxCooldown = 30 * time.Minute

// modelScopedFailureWindow is how long a model-scoped failure stays part of
// the pair's streak even when a later request succeeds. A member×model pair
// can be flaky rather than dead: in production channel 33 member 1370 hit 65
// "No available channel ... (retry)" error frames in 24h with 51 of the 64
// gaps under 10 minutes, yet most of its requests still succeeded. Clearing
// the streak on the first success reset escalation to the 30s base every
// time, so each burst kept burning one upstream attempt per minute; keeping
// the streak for this window lets a burst escalate (base → 2x → … → 30m) and
// expire on its own once the pair has been quiet that long.
const modelScopedFailureWindow = 30 * time.Minute

// modelScopedPenalty advances the (member, model) model-scoped failure streak
// and returns the cooldown to apply for this failure: the first hit keeps the
// base cooldown, every repeat inside modelScopedFailureWindow doubles it up to
// modelScopedMaxCooldown. A group-level gap usually outlives the 30s base
// cooldown — in production channel 33 × deepseek-v4.1-flash failed this way for
// days — so a fixed window re-picked the pair every 30 seconds and burned an
// upstream attempt per request. The streak expires after
// modelScopedFailureWindow without another failure, and operator resets
// (ClearModelCooldown / clearMemberModelCooldowns) drop it immediately.
func (s *Service) modelScopedPenalty(memberID int64, model string, base time.Duration) time.Duration {
	if memberID <= 0 || base <= 0 {
		return base
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	if key.Model == "" {
		return base
	}
	now := s.now()
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	if s.modelScopedFails == nil {
		s.modelScopedFails = make(map[memberModel]int)
	}
	if s.modelScopedLastFailure == nil {
		s.modelScopedLastFailure = make(map[memberModel]time.Time)
	}
	// Opportunistic sweep so the streak map does not grow without bound: drop
	// streaks that are past their window and hold no active cooldown (and are
	// not the pair that is failing right now).
	if len(s.modelScopedFails) > 256 {
		for k := range s.modelScopedFails {
			if k == key {
				continue
			}
			if last, ok := s.modelScopedLastFailure[k]; ok && now.Sub(last) <= modelScopedFailureWindow {
				continue
			}
			if until, ok := s.modelCooldowns[k]; !ok || !until.After(now) {
				delete(s.modelScopedFails, k)
				delete(s.modelScopedLastFailure, k)
			}
		}
	}
	if last, ok := s.modelScopedLastFailure[key]; !ok || now.Sub(last) > modelScopedFailureWindow {
		s.modelScopedFails[key] = 1
	} else {
		s.modelScopedFails[key]++
	}
	s.modelScopedLastFailure[key] = now
	n := s.modelScopedFails[key]
	penalty := base
	for i := 1; i < n && penalty < modelScopedMaxCooldown; i++ {
		penalty *= 2
		if penalty > modelScopedMaxCooldown {
			penalty = modelScopedMaxCooldown
		}
	}
	return penalty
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

// releaseModelCooldown drops the active cooldown for a pair after a successful
// relay but keeps its failure streak: a flaky pair that succeeds once and then
// fails again inside modelScopedFailureWindow must continue escalating instead
// of restarting at the base window. The streak expires on its own once the pair
// has been quiet that long (see modelScopedPenalty).
func (s *Service) releaseModelCooldown(memberID int64, model string) {
	if memberID <= 0 {
		return
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	delete(s.modelCooldowns, key)
}

// clearModelCooldown drops the cooldown and the failure streak for a pair, so
// the next failure starts again at the base window.
func (s *Service) clearModelCooldown(memberID int64, model string) {
	if memberID <= 0 {
		return
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	delete(s.modelCooldowns, key)
	delete(s.modelScopedFails, key)
	delete(s.modelScopedLastFailure, key)
}

// ClearModelCooldown releases one member×model cooldown and resets its failure
// streak. Operators need this after fixing the upstream mapping: the escalated
// penalty can park the pair for up to 30 minutes, and the only other way to
// release it was clearing the whole member's runtime state (which also resets
// cooldowns for models that are actually healthy). It reports whether anything
// was held for the pair.
func (s *Service) ClearModelCooldown(memberID int64, model string) bool {
	if s == nil || memberID <= 0 {
		return false
	}
	key := memberModel{MemberID: memberID, Model: normalizeCooldownModel(model)}
	if key.Model == "" {
		return false
	}
	s.paramMu.Lock()
	defer s.paramMu.Unlock()
	_, cooled := s.modelCooldowns[key]
	_, streak := s.modelScopedFails[key]
	delete(s.modelCooldowns, key)
	delete(s.modelScopedFails, key)
	delete(s.modelScopedLastFailure, key)
	return cooled || streak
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
	for key := range s.modelScopedFails {
		if key.MemberID == memberID {
			delete(s.modelScopedFails, key)
		}
	}
	for key := range s.modelScopedLastFailure {
		if key.MemberID == memberID {
			delete(s.modelScopedLastFailure, key)
		}
	}
}

// ModelCooldownSnapshot is one model-scoped cooldown that is still active.
type ModelCooldownSnapshot struct {
	MemberID         int64     `json:"member_id"`
	Model            string    `json:"model"`
	Until            time.Time `json:"until"`
	RemainingSeconds int       `json:"remaining_seconds"`
	// Streak is the number of consecutive model-scoped failures recorded for
	// this member×model pair. It explains why a cooldown is 30m instead of the
	// base window (each repeat doubles it) and tells an operator whether the
	// pair is a persistent upstream misconfiguration or a transient blip.
	Streak int `json:"streak"`
}

// ModelCooldowns returns the model-scoped cooldowns that are still active at
// "now", longest remaining first. A model outage parks only the failing
// member×model pair, and until now that parking was visible only in relay logs:
// the console showed the member as healthy while requests kept skipping it for
// that model. Expired entries are dropped on the way out.
func (s *Service) ModelCooldowns() []ModelCooldownSnapshot {
	if s == nil {
		return []ModelCooldownSnapshot{}
	}
	now := s.now()
	s.paramMu.Lock()
	out := make([]ModelCooldownSnapshot, 0, len(s.modelCooldowns))
	for key, until := range s.modelCooldowns {
		remaining := until.Sub(now)
		if remaining <= 0 {
			delete(s.modelCooldowns, key)
			continue
		}
		out = append(out, ModelCooldownSnapshot{
			MemberID:         key.MemberID,
			Model:            key.Model,
			Until:            until.UTC(),
			RemainingSeconds: int(math.Ceil(remaining.Seconds())),
			Streak:           s.modelScopedFails[key],
		})
	}
	s.paramMu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].RemainingSeconds != out[j].RemainingSeconds {
			return out[i].RemainingSeconds > out[j].RemainingSeconds
		}
		if out[i].MemberID != out[j].MemberID {
			return out[i].MemberID < out[j].MemberID
		}
		return out[i].Model < out[j].Model
	})
	return out
}

// maxOutputTokensFor returns the learned output-token ceiling for a model (0 =
// unknown).
func (s *Service) maxOutputTokensFor(model string) int {
	key := normalizeCooldownModel(model)
	if key == "" {
		return 0
	}
	s.paramMu.Lock()
	limit := s.maxOutputTokens[key]
	s.paramMu.Unlock()
	if limit > 0 {
		return limit
	}
	return s.hydrateMaxOutputTokens(model, key)
}

// hydrateMaxOutputTokens restores a persisted output-token ceiling after a
// restart. learnMaxOutputTokens writes the ceiling to
// model_capabilities.max_output_tokens, but the in-memory map starts empty in
// every new process, so without this the learned limit was forgotten on each
// deploy and the next oversized request paid another 400 plus retries. Only
// learned (upstream rejection) and manual (operator) rows are trusted: catalog
// limits are not a direct agreement with this upstream. Resolved values are
// cached in the in-memory map like locally learned ones.
func (s *Service) hydrateMaxOutputTokens(model, key string) int {
	if s.db == nil || s.db.ModelCapability == nil {
		return 0
	}
	name := strings.TrimSpace(model)
	if name == "" {
		return 0
	}
	capability := s.cachedCapability(name)
	if capability == nil || capability.MaxOutputTokens <= 0 {
		return 0
	}
	switch domain.NormalizeCapabilitySource(capability.Source) {
	case domain.CapabilitySourceLearned, domain.CapabilitySourceManual:
	default:
		return 0
	}
	limit := capability.MaxOutputTokens
	s.paramMu.Lock()
	if s.maxOutputTokens == nil {
		s.maxOutputTokens = make(map[string]int)
	}
	if s.maxOutputTokens[key] == 0 {
		s.maxOutputTokens[key] = limit
	}
	s.paramMu.Unlock()
	return limit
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
