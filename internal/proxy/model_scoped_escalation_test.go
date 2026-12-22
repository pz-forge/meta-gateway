package proxy

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

// A model-scoped outage ("No available channel for model X under group Y")
// usually outlives the 30s base cooldown: in production channel 33 ×
// deepseek-v4.1-flash kept failing this way for days, so a fixed window picked
// the pair again every 30 seconds and burned one upstream attempt per request.
// Repeated failures of the same (member, model) must therefore escalate the
// cooldown (base → 2x → 4x … capped at 30m). A single success releases the
// active cooldown but keeps the recent-failure streak (flaky pairs fail again
// inside the window), the streak expires after modelScopedFailureWindow of
// quiet, and an operator reset clears it immediately.
func TestModelScopedCooldownEscalatesAcrossRepeatedOutages(t *testing.T) {
	errFrame := "data: " + `{"error":{"message":"No available channel for model model under group Rice (retry)","type":"new_api_error","code":"get_channel_failed"}}` + "\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame), response(http.StatusOK, okStream),
		response(http.StatusOK, errFrame), response(http.StatusOK, okStream),
		response(http.StatusOK, errFrame), response(http.StatusOK, okStream),
	}}
	service, _, highMember, _ := setupProxy(t, upstream)
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	service.now = func() time.Time { return now }
	send := func(id string) {
		t.Helper()
		result := service.ChatCompletions(context.Background(), Request{RequestID: id, Model: "model",
			Body: []byte(`{"model":"model","stream":true}`), Stream: true})
		if result.Err != nil || result.StatusCode != http.StatusOK {
			t.Fatalf("%s: unexpected result: %+v", id, result)
		}
		_ = result.Body.Close()
	}
	// setupProxy builds the service with a 1 minute base cooldown.
	for i, want := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
		send(fmt.Sprintf("req-escalate-%d", i))
		var until time.Time
		streak := 0
		for _, snap := range service.ModelCooldowns() {
			if snap.MemberID == highMember && snap.Model == "model" {
				until = snap.Until
				streak = snap.Streak
			}
		}
		if !until.Equal(now.Add(want)) {
			t.Fatalf("hit %d: cooling until %v, want %v", i+1, until, now.Add(want))
		}
		if streak != i+1 {
			t.Fatalf("hit %d: streak = %d, want %d", i+1, streak, i+1)
		}
		// The failed high member plus one successful failover to the low member.
		if len(upstream.calls) != 2*(i+1) {
			t.Fatalf("hit %d: %d upstream calls, want %d", i+1, len(upstream.calls), 2*(i+1))
		}
		now = now.Add(want + time.Second)
	}
}

func TestModelScopedPenaltyEscalatesAndResets(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	service := &Service{now: func() time.Time { return now }}
	base := 30 * time.Second
	want := []time.Duration{
		30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute,
		8 * time.Minute, 16 * time.Minute, 30 * time.Minute, 30 * time.Minute,
	}
	for i, w := range want {
		if got := service.modelScopedPenalty(7, "m", base); got != w {
			t.Fatalf("hit %d = %s, want %s", i+1, got, w)
		}
	}
	// A different model on the same member has its own streak.
	if got := service.modelScopedPenalty(7, "other", base); got != base {
		t.Fatalf("other model = %s, want base %s", got, base)
	}
	// A successful relay releases the active cooldown but keeps the streak, so
	// a flaky pair that fails again inside the window keeps escalating.
	service.recordModelCooldown(7, "m", time.Minute)
	service.releaseModelCooldown(7, "m")
	if service.isModelCooling(7, "m") {
		t.Fatalf("releaseModelCooldown left the pair cooling")
	}
	if got := service.modelScopedPenalty(7, "m", base); got != modelScopedMaxCooldown {
		t.Fatalf("failure after success inside window = %s, want %s", got, modelScopedMaxCooldown)
	}
	// Once the pair has been quiet beyond the window, the streak expires.
	now = now.Add(modelScopedFailureWindow + time.Second)
	if got := service.modelScopedPenalty(7, "m", base); got != base {
		t.Fatalf("after quiet window = %s, want base %s", got, base)
	}
	// An explicit reset drops the streak immediately.
	service.modelScopedPenalty(7, "m", base)
	service.clearModelCooldown(7, "m")
	if got := service.modelScopedPenalty(7, "m", base); got != base {
		t.Fatalf("after clear = %s, want base %s", got, base)
	}
	// Clearing the member runtime resets every streak for that member.
	service.modelScopedPenalty(7, "m", base)
	service.modelScopedPenalty(7, "other", base)
	service.clearMemberModelCooldowns(7)
	if got := service.modelScopedPenalty(7, "m", base); got != base {
		t.Fatalf("after member clear = %s, want base %s", got, base)
	}
}

// The console list now exposes each pair's failure streak, and an operator can
// release a single escalated cooldown after fixing the upstream mapping
// without resetting every other model held for the same member.
func TestClearModelCooldownReleasesOnePairOnly(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	service := &Service{now: func() time.Time { return now }}
	base := 30 * time.Second
	for i := 0; i < 3; i++ {
		service.recordModelCooldown(7, "Model", service.modelScopedPenalty(7, "Model", base))
	}
	service.recordModelCooldown(7, "other", service.modelScopedPenalty(7, "other", base))
	service.recordModelCooldown(8, "model", service.modelScopedPenalty(8, "model", base))

	snaps := service.ModelCooldowns()
	if len(snaps) != 3 {
		t.Fatalf("before clear: %d cooldowns, want 3", len(snaps))
	}
	for _, snap := range snaps {
		if snap.MemberID == 7 && snap.Model == "model" && snap.Streak != 3 {
			t.Fatalf("member 7 model streak = %d, want 3", snap.Streak)
		}
	}

	if !service.ClearModelCooldown(7, " MODEL ") {
		t.Fatalf("ClearModelCooldown reported nothing cleared")
	}
	if service.ClearModelCooldown(7, "model") {
		t.Fatalf("second ClearModelCooldown reported cleared")
	}
	// The cleared pair starts over at the base penalty...
	if got := service.modelScopedPenalty(7, "model", base); got != base {
		t.Fatalf("after clear = %s, want base %s", got, base)
	}
	// ...while sibling pairs keep their state.
	if got := service.modelScopedPenalty(7, "other", base); got != 2*base {
		t.Fatalf("other model = %s, want %s", got, 2*base)
	}
	if got := service.modelScopedPenalty(8, "model", base); got != 2*base {
		t.Fatalf("other member = %s, want %s", got, 2*base)
	}
	for _, snap := range service.ModelCooldowns() {
		if snap.MemberID == 7 && snap.Model == "model" {
			t.Fatalf("cleared pair still cooling: %+v", snap)
		}
	}
	if service.ClearModelCooldown(0, "model") || service.ClearModelCooldown(7, "  ") {
		t.Fatalf("invalid inputs should report nothing cleared")
	}
}
