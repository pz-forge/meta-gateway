package proxy

import (
	"encoding/json"
	"log"

	"github.com/lan/meta-gateway/internal/routing"
)

// decision_snapshot.go persists the explanation behind one selection round.

// insertDecisionSnapshot records the full explanation for an attempt: the
// candidates, their scores, the reasons rows were skipped, and the sticky /
// stable-first state. It survives even when the request later fails or the
// console is long gone, which is what makes "why did this go to that channel?"
// answerable after the fact. Errors carry whatever partial explanation the
// selector produced.
//
// Plugin decisions ride along in the same payload: a model rewritten by a hook
// is the reason this selection happened at all, and splitting the two across
// tables would leave the snapshot unable to explain itself. The extra key is
// additive, so older readers keep working.
//
// round is 1-based and matches the proxy_logs row this selection produces, so
// the log UI can show the decision behind EACH attempt.
// snapshotCandidate keeps only the fields the console reads from a candidate.
// The live routing candidate embeds the full channel and member structs (model
// CSV, timeouts, post-body overrides, ...); copying them into every snapshot
// inflated a single payload to ~70KB. Recording a projection keeps snapshots
// small without changing what the decision view needs.
type snapshotChannel struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type snapshotCandidate struct {
	UpstreamModel string          `json:"upstream_model,omitempty"`
	MemberID      int64           `json:"member_id,omitempty"`
	Channel       snapshotChannel `json:"channel"`
}

type snapshotEvaluation struct {
	Candidate snapshotCandidate `json:"candidate"`
	Eligible  bool              `json:"eligible"`
	Reasons   []routing.Reason  `json:"reasons"`
	Score     float64           `json:"score,omitempty"`
}

// snapshotExplanation mirrors routing.Explanation but swaps in the slim
// candidate projection. The shallow Candidates field shadows the embedded one
// during JSON marshaling.
type snapshotExplanation struct {
	routing.Explanation
	Candidates []snapshotEvaluation `json:"candidates"`
}

func slimExplanation(exp routing.Explanation) snapshotExplanation {
	out := snapshotExplanation{Explanation: exp}
	if len(exp.Candidates) > 0 {
		out.Candidates = make([]snapshotEvaluation, 0, len(exp.Candidates))
		for _, ev := range exp.Candidates {
			out.Candidates = append(out.Candidates, snapshotEvaluation{
				Candidate: snapshotCandidate{
					UpstreamModel: ev.Candidate.UpstreamModel,
					MemberID:      ev.Candidate.Member.ID,
					Channel:       snapshotChannel{ID: ev.Candidate.Channel.ID, Name: ev.Candidate.Channel.Name},
				},
				Eligible: ev.Eligible,
				Reasons:  ev.Reasons,
				Score:    ev.Score,
			})
		}
	}
	return out
}

func (s *Service) insertDecisionSnapshot(req Request, decision routing.Decision, round int) {
	snapshot := struct {
		snapshotExplanation
		HookDecisions []HookDecision `json:"hook_decisions,omitempty"`
	}{snapshotExplanation: slimExplanation(decision.Explanation)}
	if len(req.HookDecisions) > 0 {
		snapshot.HookDecisions = req.HookDecisions
	}
	payload, err := json.Marshal(snapshot)
	if err != nil || len(payload) == 0 {
		return
	}
	selectedID := int64(0)
	if decision.Selected.Channel.ID > 0 {
		selectedID = decision.Selected.Channel.ID
	}
	if err := s.db.InsertDecisionSnapshot(req.RequestID, req.Model, decision.RouteID, selectedID, round, payload, s.now()); err != nil {
		log.Printf("proxy: decision snapshot request_id=%s: %v", req.RequestID, err)
	}
}
