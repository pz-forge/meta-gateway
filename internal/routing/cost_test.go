package routing

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func costCandidates() []domain.RoutingCandidate {
	return []domain.RoutingCandidate{
		{
			Member:           domain.RouteMember{ID: 1, Priority: 10, Weight: 100, Enabled: true},
			CredentialUsable: true,
			Channel:          domain.Channel{ID: 1, Name: "cheap", Status: domain.StatusEnabled},
			UpstreamModel:    "claude-sonnet-4",
		},
		{
			Member:           domain.RouteMember{ID: 2, Priority: 10, Weight: 100, Enabled: true},
			CredentialUsable: true,
			Channel:          domain.Channel{ID: 2, Name: "pricey", Status: domain.StatusEnabled},
			UpstreamModel:    "claude-sonnet-4",
		},
	}
}

func costRoute() *domain.Route {
	return &domain.Route{ID: 1, ModelPattern: "claude-sonnet-4", RoutingMode: domain.RoutingModeCost, Enabled: true}
}

func TestCostWeightsPreferCheaperMember(t *testing.T) {
	selector := New(fakeRepo{route: costRoute(), candidates: costCandidates()})
	selector.SetPriceProvider(func(memberID int64, _ string) (float64, float64, bool) {
		if memberID == 1 {
			return 1, 3, true // per 1k: cheap
		}
		return 3, 9, true // 3× the price
	})
	weights, ok := selector.costWeights(costCandidates(), costEstimate{promptTokens: 1000, outputTokens: 500})
	if !ok || len(weights) != 2 {
		t.Fatalf("weights = %v ok=%v", weights, ok)
	}
	if weights[0] <= weights[1]*2.5 {
		t.Fatalf("cheap member weight %.2f vs pricey %.2f: expected the cheap one to dominate", weights[0], weights[1])
	}
}

func TestCostWeightsDoNotStarveUnknownPrices(t *testing.T) {
	selector := New(fakeRepo{route: costRoute(), candidates: costCandidates()})
	selector.SetPriceProvider(func(memberID int64, _ string) (float64, float64, bool) {
		if memberID == 1 {
			return 1, 3, true
		}
		return 0, 0, false // no price on record
	})
	weights, ok := selector.costWeights(costCandidates(), costEstimate{promptTokens: 1000, outputTokens: 500})
	if !ok {
		t.Fatal("no weights")
	}
	if weights[1] <= 0 {
		t.Fatalf("unknown-priced member was starved: %v", weights)
	}
	if weights[0] <= weights[1] {
		t.Fatalf("known-cheap member %.2f should outrank unknown %.2f", weights[0], weights[1])
	}
}

func TestCostWeightsFallBackWhenNoPriceIsKnown(t *testing.T) {
	selector := New(fakeRepo{route: costRoute(), candidates: costCandidates()})
	selector.SetPriceProvider(func(int64, string) (float64, float64, bool) { return 0, 0, false })
	if _, ok := selector.costWeights(costCandidates(), costEstimate{promptTokens: 1000, outputTokens: 500}); ok {
		t.Fatal("cost weights computed without a single price")
	}
	// pickCost degrades to the weighted pick instead of the zero candidate.
	picked := selector.pick(costCandidates(), domain.RoutingModeCost, costEstimate{promptTokens: 1000, outputTokens: 500})
	if picked.Member.ID == 0 {
		t.Fatal("cost mode picked an empty candidate when no price is known")
	}
}

func TestCostModeSelectAlwaysTakesTheCheapestWithZeroRandom(t *testing.T) {
	selector := NewWithDependencies(fakeRepo{route: costRoute(), candidates: costCandidates()}, fakeClock{}, &fakeRandom{values: make([]int, 100)})
	selector.SetPriceProvider(func(memberID int64, _ string) (float64, float64, bool) {
		if memberID == 1 {
			return 1, 3, true
		}
		return 3, 9, true
	})
	decision, err := selector.Select(context.Background(), "claude-sonnet-4", nil, &SelectionConstraint{PromptTokens: 1000, OutputTokens: 500})
	if err != nil {
		t.Fatal(err)
	}
	if decision.Selected.Member.ID != 1 {
		t.Fatalf("cost mode picked member %d, want the cheapest (1)", decision.Selected.Member.ID)
	}
	if decision.Explanation.RoutingMode != domain.RoutingModeCost {
		t.Fatalf("routing mode = %q", decision.Explanation.RoutingMode)
	}
	// The explanation carries cost-derived scores, not the latency ones.
	for _, evaluation := range decision.Explanation.Candidates {
		if evaluation.Score <= 0 {
			t.Fatalf("candidate %d has no cost score: %+v", evaluation.Candidate.Member.ID, evaluation)
		}
	}
}

var _ = time.Now
