package proxy

import (
	"log"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/routing"
)

// learnedOutputCapTTL bounds how long a learned silent output ceiling is
// trusted. Once the observation is stale the cap is ignored so a member whose
// upstream raised its limit is retried instead of being excluded forever; if
// it still clips output, the fresh observation re-arms the cap.
const learnedOutputCapTTL = 24 * time.Hour

// learnedOutputCap returns the silent output ceiling recorded for a
// (channel, upstream model) pair, or 0 when none is known or the observation
// has expired.
func (s *Service) learnedOutputCap(channelID int64, model string) int {
	if s.db == nil || s.db.ChannelOutputCap == nil || channelID <= 0 || model == "" {
		return 0
	}
	entry, err := s.db.ChannelOutputCap.Get(channelID, model)
	if err != nil || entry == nil || entry.CapTokens <= 0 {
		return 0
	}
	if seen, perr := time.Parse(time.RFC3339, entry.LastSeen); perr == nil && time.Since(seen) > learnedOutputCapTTL {
		return 0
	}
	return entry.CapTokens
}

// learnChannelOutputCap persists a silent output ceiling observed on a
// channel/model pair (source "relay" when a stream clipped mid-conversation,
// "probe" when the long-output acceptance caught it up front).
func (s *Service) learnChannelOutputCap(channelID int64, model string, tokens int, source string) {
	if s.db == nil || s.db.ChannelOutputCap == nil || channelID <= 0 || model == "" || tokens <= 0 {
		return
	}
	if err := s.db.ChannelOutputCap.Record(channelID, model, tokens, source); err != nil {
		log.Printf("proxy: record output cap channel=%d model=%s tokens=%d: %v", channelID, model, tokens, err)
	}
}

// hasUncappedAlternative reports whether any other eligible candidate could
// serve this request without exceeding its learned output cap. The cap gate
// only skips a capped member when this is true, so a route whose every member
// is capped still serves (and keeps the pre-existing cooldown behaviour)
// rather than hard-failing.
func (s *Service) hasUncappedAlternative(decision routing.Decision, currentMemberID int64, requestedMax int, excluded map[int64]struct{}) bool {
	for _, ev := range decision.Explanation.Candidates {
		if !ev.Eligible || ev.Candidate.Member.ID == currentMemberID {
			continue
		}
		if _, skipped := excluded[ev.Candidate.Member.ID]; skipped {
			continue
		}
		upstream := domain.UpstreamModelName(ev.Candidate)
		if s.isModelCooling(ev.Candidate.Member.ID, upstream) {
			continue
		}
		if capTokens := s.learnedOutputCap(ev.Candidate.Channel.ID, upstream); capTokens > 0 && (requestedMax <= 0 || requestedMax > capTokens) {
			continue
		}
		return true
	}
	return false
}
