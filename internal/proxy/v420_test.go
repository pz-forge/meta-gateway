package proxy

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/routing"
)

func TestSlimExplanationSnapshot(t *testing.T) {
	bigModels := strings.Repeat("model-", 400)
	exp := routing.Explanation{
		Model:       "deepseek-v4.1-flash",
		RoutingMode: "latency",
		EvaluatedAt: time.Date(2026, 12, 16, 3, 0, 0, 0, time.UTC),
		Candidates: []routing.Evaluation{{
			Candidate: domain.RoutingCandidate{
				UpstreamModel: "deepseek-v4.1-flash",
				Member:        domain.RouteMember{ID: 42, RouteID: 7, ChannelID: 9, Priority: 1},
				Channel: domain.Channel{
					ID: 9, Name: "薄荷 API", BaseURL: "https://upstream.example",
					ModelsCSV: bigModels, Status: domain.StatusEnabled,
					PayloadRules: `[{"name":"x"}]`, PostBodyOverrides: `{"temperature":0.2}`,
				},
			},
			Eligible: true,
			Reasons:  []routing.Reason{"priority_tier"},
			Score:    0.75,
		}},
	}

	full, err := json.Marshal(exp)
	if err != nil {
		t.Fatal(err)
	}
	slim, err := json.Marshal(slimExplanation(exp))
	if err != nil {
		t.Fatal(err)
	}
	if len(slim) > len(full)/4 {
		t.Fatalf("slim payload = %d bytes, full = %d; expected a large reduction", len(slim), len(full))
	}
	if strings.Contains(string(slim), "models_csv") || strings.Contains(string(slim), "post_body_overrides") {
		t.Fatalf("slim payload leaked channel metadata: %s", slim)
	}

	var decoded struct {
		Model       string `json:"model"`
		RoutingMode string `json:"routing_mode"`
		Candidates  []struct {
			Candidate struct {
				UpstreamModel string `json:"upstream_model"`
				Channel       struct {
					ID   int64  `json:"id"`
					Name string `json:"name"`
				} `json:"channel"`
			} `json:"candidate"`
			Eligible bool             `json:"eligible"`
			Reasons  []routing.Reason `json:"reasons"`
			Score    float64          `json:"score"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(slim, &decoded); err != nil {
		t.Fatalf("unmarshal slim payload: %v", err)
	}
	if decoded.Model != exp.Model || decoded.RoutingMode != exp.RoutingMode {
		t.Fatalf("top-level fields lost: %+v", decoded)
	}
	if len(decoded.Candidates) != 1 {
		t.Fatalf("candidates = %d, want 1", len(decoded.Candidates))
	}
	c := decoded.Candidates[0]
	if c.Candidate.Channel.ID != 9 || c.Candidate.Channel.Name != "薄荷 API" {
		t.Fatalf("channel projection = %+v", c.Candidate.Channel)
	}
	if c.Candidate.UpstreamModel != "deepseek-v4.1-flash" || !c.Eligible || c.Score != 0.75 || len(c.Reasons) != 1 {
		t.Fatalf("candidate projection lost fields: %+v", c)
	}
}
