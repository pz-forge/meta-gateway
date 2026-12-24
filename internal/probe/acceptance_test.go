package probe

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// acceptanceRelay returns a canned upstream answer and records how it was
// called, so the tests can assert on the verdict, the persisted cap and the
// request shape in one pass.
type acceptanceRelay struct {
	status int
	body   string
	err    error
	meta   *proxy.AttemptMeta

	calls   int
	lastReq proxy.Request
}

func (f *acceptanceRelay) ChatCompletionsWithMeta(_ context.Context, req proxy.Request) (*relay.Result, *proxy.AttemptMeta) {
	f.calls++
	f.lastReq = req
	return &relay.Result{
		StatusCode: f.status,
		Body:       io.NopCloser(strings.NewReader(f.body)),
		Err:        f.err,
	}, f.meta
}

func TestReadAcceptanceSignals(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		wantLimit  bool
		wantTokens int
	}{
		{
			name:       "openai length",
			body:       `{"choices":[{"message":{"content":"partial"},"finish_reason":"length"}],"usage":{"completion_tokens":909,"prompt_tokens":12}}`,
			wantLimit:  true,
			wantTokens: 909,
		},
		{
			name:       "openai stop",
			body:       `{"choices":[{"message":{"content":"done"},"finish_reason":"stop"}],"usage":{"completion_tokens":120}}`,
			wantTokens: 120,
		},
		{
			name:       "anthropic max_tokens",
			body:       `{"stop_reason":"max_tokens","usage":{"input_tokens":10,"output_tokens":777}}`,
			wantLimit:  true,
			wantTokens: 777,
		},
		{
			name:       "responses incomplete",
			body:       `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"output_tokens":555}}`,
			wantLimit:  true,
			wantTokens: 555,
		},
		{
			name:       "gemini finishReason",
			body:       `{"candidates":[{"finishReason":"MAX_TOKENS"}],"usageMetadata":{"candidatesTokenCount":30}}`,
			wantLimit:  true,
			wantTokens: 30,
		},
		{
			name:       "length only in content string",
			body:       `{"choices":[{"message":{"content":"the key finish_reason is set to length here"},"finish_reason":"stop"}],"usage":{"completion_tokens":42}}`,
			wantTokens: 42,
		},
		{
			name: "not json",
			body: "OOM",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sig := readAcceptanceSignals([]byte(tc.body))
			if sig.limit != tc.wantLimit || sig.completion != tc.wantTokens {
				t.Fatalf("signals = %+v, want limit=%v tokens=%d", sig, tc.wantLimit, tc.wantTokens)
			}
		})
	}
}

func TestAcceptanceVerdict(t *testing.T) {
	cases := []struct {
		name      string
		sig       acceptanceSignals
		requested int
		wantOK    bool
		wantCap   int
	}{
		{"normal stop", acceptanceSignals{limit: false, completion: 300}, 2048, true, 0},
		{"budget spent", acceptanceSignals{limit: true, completion: 2048}, 2048, true, 0},
		{"budget almost spent", acceptanceSignals{limit: true, completion: 1900}, 2048, true, 0},
		{"silent cap", acceptanceSignals{limit: true, completion: 909}, 2048, false, 909},
		{"just below margin", acceptanceSignals{limit: true, completion: 1800}, 2048, false, 1800},
		{"length without usage", acceptanceSignals{limit: true, completion: 0}, 2048, false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, capTokens, detail := acceptanceVerdict(tc.sig, tc.requested)
			if ok != tc.wantOK || capTokens != tc.wantCap {
				t.Fatalf("verdict = (ok=%v cap=%d detail=%q), want ok=%v cap=%d", ok, capTokens, detail, tc.wantOK, tc.wantCap)
			}
			if detail == "" {
				t.Fatal("empty detail")
			}
		})
	}
}

// acceptanceFixture wires a site, channel, route and one enabled member, with
// the legacy backfill rows cleared so the member is pending.
func acceptanceFixture(t *testing.T) (*store.DB, store.PendingAcceptanceMember) {
	t.Helper()
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`DELETE FROM member_output_acceptance`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "acc-site", BaseURL: "http://example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{
		SiteID: &site, Name: "acc-ch", BaseURL: "http://acc.example.com",
		TypeHint: "openai-compatible", Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "acc-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	memberID, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: ch, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].MemberID != memberID {
		t.Fatalf("pending = %+v, want member %d", pending, memberID)
	}
	return db, pending[0]
}

// TestAcceptanceServiceLearnsSilentCap is the core scenario: a newly added
// member answers HTTP 200 but cuts off at 909 tokens with finish_reason=length.
// Acceptance must flag the member, persist the 909-token ceiling under the
// upstream model the gate looks up, and never re-check it.
func TestAcceptanceServiceLearnsSilentCap(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{
		status: 200,
		body:   `{"choices":[{"message":{"content":"partial essay"},"finish_reason":"length"}],"usage":{"completion_tokens":909,"prompt_tokens":20}}`,
		meta:   &proxy.AttemptMeta{ChannelID: pending.ChannelID, MemberID: pending.MemberID, UpstreamModel: "deepseek-v4.1-flash"},
	}
	svc := NewAcceptanceService(db, relayFake, nil)

	if n := svc.RunPending(context.Background(), 10); n != 1 {
		t.Fatalf("checked = %d, want 1", n)
	}
	if relayFake.calls != 1 {
		t.Fatalf("relay calls = %d, want 1", relayFake.calls)
	}
	req := relayFake.lastReq
	if !req.Probe || req.Stream {
		t.Fatalf("acceptance must be a non-stream probe: %+v", req)
	}
	if req.PreferMemberID != pending.MemberID || req.PreferChannelID != pending.ChannelID || req.Model != pending.Model {
		t.Fatalf("request not pinned to the member: %+v", req)
	}

	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil {
		t.Fatal("missing acceptance verdict")
	}
	if verdict.OK || verdict.CapTokens != 909 || verdict.CompletionTokens != 909 {
		t.Fatalf("verdict = %+v, want ok=false cap=909", verdict)
	}
	if verdict.UpstreamModel != "deepseek-v4.1-flash" {
		t.Fatalf("upstream model = %q, want deepseek-v4.1-flash", verdict.UpstreamModel)
	}
	if !strings.Contains(verdict.Detail, "909") {
		t.Fatalf("detail = %q, want the ceiling explained", verdict.Detail)
	}

	capRow, err := db.ChannelOutputCap.Get(pending.ChannelID, "deepseek-v4.1-flash")
	if err != nil {
		t.Fatal(err)
	}
	if capRow == nil || capRow.CapTokens != 909 || capRow.Source != "probe" || capRow.Observations != 1 {
		t.Fatalf("learned cap = %+v, want 909 from probe", capRow)
	}

	// The verdict is final: nothing pending, no second call.
	again, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 0 {
		t.Fatalf("pending after verdict = %+v", again)
	}
	if n := svc.RunPending(context.Background(), 10); n != 0 {
		t.Fatalf("second sweep checked = %d, want 0", n)
	}
	if relayFake.calls != 1 {
		t.Fatalf("relay calls after second sweep = %d, want 1", relayFake.calls)
	}
}

// TestAcceptanceServiceStopPassesAndNoCap: a member whose model simply finishes
// its answer passes and records no ceiling.
func TestAcceptanceServiceStopPassesAndNoCap(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{
		status: 200,
		body:   `{"choices":[{"message":{"content":"whole essay"},"finish_reason":"stop"}],"usage":{"completion_tokens":640}}`,
		meta:   &proxy.AttemptMeta{ChannelID: pending.ChannelID, MemberID: pending.MemberID, UpstreamModel: "glm-5.3"},
	}
	svc := NewAcceptanceService(db, relayFake, nil)
	svc.RunPending(context.Background(), 10)

	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || !verdict.OK || verdict.CapTokens != 0 || verdict.CompletionTokens != 640 {
		t.Fatalf("verdict = %+v, want ok=true cap=0 completion=640", verdict)
	}
	capRow, err := db.ChannelOutputCap.Get(pending.ChannelID, "glm-5.3")
	if err != nil {
		t.Fatal(err)
	}
	if capRow != nil {
		t.Fatalf("unexpected learned cap: %+v", capRow)
	}
}

// TestAcceptanceServiceFailureRecordsNoCap: an unreachable member is recorded
// as failed so it does not spin in the sweep forever, but no ceiling is
// invented from an error.
func TestAcceptanceServiceFailureRecordsNoCap(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{status: 502, body: `{"error":"bad gateway"}`}
	svc := NewAcceptanceService(db, relayFake, nil)
	svc.RunPending(context.Background(), 10)

	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || verdict.OK || verdict.CapTokens != 0 || !strings.Contains(verdict.Detail, "502") {
		t.Fatalf("verdict = %+v, want ok=false cap=0 with status detail", verdict)
	}
	caps, err := db.ChannelOutputCap.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(caps) != 0 {
		t.Fatalf("error must not learn a cap: %+v", caps)
	}
	pendingAfter, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pendingAfter) != 0 {
		t.Fatalf("failed member still pending: %+v", pendingAfter)
	}
}

// TestAcceptanceServiceSkipsUnrunnableMembers: a member the pin refused to
// call (cooling down, switched off, no credential) or a call cut by our own
// deadline says nothing about its output ceiling. No verdict may be stored and
// the member must stay pending so the next sweep retries, instead of being
// written off forever as "upstream error: pinned_upstream_cooling_down".
func TestAcceptanceServiceSkipsUnrunnableMembers(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"cooling down", &proxy.PinFailure{Code: "pinned_upstream_cooling_down"}},
		{"channel disabled", &proxy.PinFailure{Code: "pinned_upstream_channel_disabled"}},
		{"no credential", &proxy.PinFailure{Code: "pinned_upstream_no_credential"}},
		{"deadline", context.DeadlineExceeded},
		{"canceled", context.Canceled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, pending := acceptanceFixture(t)
			relayFake := &acceptanceRelay{err: tc.err}
			svc := NewAcceptanceService(db, relayFake, nil)

			if n := svc.RunPending(context.Background(), 10); n != 0 {
				t.Fatalf("checked = %d, want 0 verdicts recorded", n)
			}
			if relayFake.calls != 1 {
				t.Fatalf("relay calls = %d, want 1", relayFake.calls)
			}
			verdict, err := db.OutputAcceptance.Get(pending.MemberID)
			if err != nil {
				t.Fatal(err)
			}
			if verdict != nil {
				t.Fatalf("unrunnable member recorded verdict %+v, want none", verdict)
			}
			rows, err := db.OutputAcceptance.Pending(10)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].MemberID != pending.MemberID {
				t.Fatalf("pending after skip = %+v, want member %d still pending", rows, pending.MemberID)
			}
		})
	}
}

// TestAcceptanceServiceSkipsWildcardModel: a wildcard route ("acc-*") has no
// concrete model to probe; checkOne must refuse to send the literal pattern
// upstream and must not leave a failed verdict behind.
func TestAcceptanceServiceSkipsWildcardModel(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{status: 200, body: `{"choices":[{"finish_reason":"stop"}],"usage":{"completion_tokens":12}}`}
	svc := NewAcceptanceService(db, relayFake, nil)

	pending.Model = "acc-*"
	if recorded := svc.checkOne(context.Background(), pending); recorded {
		t.Fatal("wildcard model recorded a verdict, want skip")
	}
	if relayFake.calls != 0 {
		t.Fatalf("relay calls = %d, want 0", relayFake.calls)
	}
	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict != nil {
		t.Fatalf("wildcard model stored verdict %+v, want none", verdict)
	}
}

// TestAcceptanceServiceRunStopsOnCancel ensures the background loop returns
// promptly when the app shuts down.
func TestAcceptanceServiceRunStopsOnCancel(t *testing.T) {
	db, _ := acceptanceFixture(t)
	relayFake := &acceptanceRelay{status: 200, body: `{"choices":[],"usage":{}}`}
	svc := NewAcceptanceService(db, relayFake, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		svc.Run(ctx)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}
