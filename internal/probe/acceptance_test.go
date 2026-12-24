package probe

import (
	"context"
	"errors"
	"fmt"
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

// TestAcceptanceServicePermanentStatusSettlesFailure: a deterministic upstream
// rejection (403 model_access_denied) says nothing about the output ceiling,
// and retrying it is pointless. The verdict settles as failed, no ceiling is
// invented from the error, and the member leaves the sweep.
func TestAcceptanceServicePermanentStatusSettlesFailure(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{
		status: 403,
		body:   `{"error":{"code":"model_access_denied","message":"not allowed"}}`,
	}
	svc := NewAcceptanceService(db, relayFake, nil)
	if n := svc.RunPending(context.Background(), 10); n != 1 {
		t.Fatalf("checked = %d, want 1", n)
	}

	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || verdict.OK || verdict.CapTokens != 0 || !strings.Contains(verdict.Detail, "403") {
		t.Fatalf("verdict = %+v, want ok=false cap=0 with status detail", verdict)
	}
	if verdict.NextRetryAt != "" {
		t.Fatalf("permanent failure must not schedule a retry: %+v", verdict)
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
		t.Fatalf("permanently failed member still pending: %+v", pendingAfter)
	}
}

// TestAcceptanceServiceTransientStatusRetries: a 429 or a 5xx is a transient
// upstream condition, not a statement about the member's output ceiling. The
// attempt is recorded with a backoff deadline and the member re-enters Pending
// once the deadline passes -- one blip must never pin a permanent failed
// verdict (prod: members 927/928 on channel 32 were poisoned by a single
// "500 Model service temporarily unavailable").
func TestAcceptanceServiceTransientStatusRetries(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"rate limited", 429, `{"error":"too many requests"}`},
		{"upstream 500", 500, `{"error":"Model service temporarily unavailable"}`},
		{"bad gateway", 502, `{"error":"bad gateway"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, pending := acceptanceFixture(t)
			relayFake := &acceptanceRelay{status: tc.status, body: tc.body}
			svc := NewAcceptanceService(db, relayFake, nil)
			if n := svc.RunPending(context.Background(), 10); n != 1 {
				t.Fatalf("checked = %d, want 1", n)
			}

			verdict, err := db.OutputAcceptance.Get(pending.MemberID)
			if err != nil {
				t.Fatal(err)
			}
			if verdict == nil || verdict.OK {
				t.Fatalf("verdict = %+v, want a failed attempt", verdict)
			}
			if verdict.Attempts != 1 {
				t.Fatalf("attempts = %d, want 1", verdict.Attempts)
			}
			if verdict.NextRetryAt == "" {
				t.Fatal("transient failure must schedule a retry")
			}
			deadline, err := time.Parse(time.RFC3339, verdict.NextRetryAt)
			if err != nil {
				t.Fatalf("retry deadline %q: %v", verdict.NextRetryAt, err)
			}
			if !deadline.After(time.Now().UTC()) {
				t.Fatalf("retry deadline %s is not in the future", verdict.NextRetryAt)
			}
			if !strings.Contains(verdict.Detail, "transient") {
				t.Fatalf("detail = %q, want the transient nature spelled out", verdict.Detail)
			}
			caps, err := db.ChannelOutputCap.List()
			if err != nil {
				t.Fatal(err)
			}
			if len(caps) != 0 {
				t.Fatalf("transient error must not learn a cap: %+v", caps)
			}

			// Inside the backoff window the member is not queued again.
			rows, err := db.OutputAcceptance.Pending(10)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 {
				t.Fatalf("member retried before its deadline: %+v", rows)
			}

			// Once the deadline passes the member is queued again, carrying
			// the attempt count so the next failure backs off further.
			if _, err := db.Exec(`UPDATE member_output_acceptance SET next_retry_at = ? WHERE member_id = ?`,
				time.Now().UTC().Add(-time.Minute).Format(time.RFC3339), pending.MemberID); err != nil {
				t.Fatal(err)
			}
			rows, err = db.OutputAcceptance.Pending(10)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].MemberID != pending.MemberID || rows[0].Attempts != 1 {
				t.Fatalf("pending after backoff = %+v, want member %d with 1 attempt", rows, pending.MemberID)
			}

			// A healthy answer on the retry settles the verdict for good.
			relayFake.status = 200
			relayFake.body = `{"choices":[{"message":{"content":"whole essay"},"finish_reason":"stop"}],"usage":{"completion_tokens":700}}`
			if n := svc.RunPending(context.Background(), 10); n != 1 {
				t.Fatalf("retry sweep checked = %d, want 1", n)
			}
			verdict, err = db.OutputAcceptance.Get(pending.MemberID)
			if err != nil {
				t.Fatal(err)
			}
			if verdict == nil || !verdict.OK || verdict.NextRetryAt != "" {
				t.Fatalf("verdict after retry = %+v, want ok=true with no retry pending", verdict)
			}
			if rows, err := db.OutputAcceptance.Pending(10); err != nil {
				t.Fatal(err)
			} else if len(rows) != 0 {
				t.Fatalf("member still pending after passing retry: %+v", rows)
			}
		})
	}
}

// TestAcceptanceServiceNetworkErrorRetries: a transport error (connection
// refused, EOF after retries) is transient too. It must schedule a retry
// instead of writing a permanent verdict.
func TestAcceptanceServiceNetworkErrorRetries(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{err: errors.New("dial tcp 10.0.0.7:443: connect: connection refused")}
	svc := NewAcceptanceService(db, relayFake, nil)
	if n := svc.RunPending(context.Background(), 10); n != 1 {
		t.Fatalf("checked = %d, want 1", n)
	}
	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || verdict.OK || verdict.Attempts != 1 || verdict.NextRetryAt == "" {
		t.Fatalf("verdict = %+v, want a scheduled retry after a network error", verdict)
	}
	if rows, err := db.OutputAcceptance.Pending(10); err != nil {
		t.Fatal(err)
	} else if len(rows) != 0 {
		t.Fatalf("member retried before its deadline: %+v", rows)
	}
}

// TestAcceptanceServiceTimeoutCountsAsTransientFailure: a call that hangs
// until AcceptanceTimeout says more than "we did not look" — the upstream was
// asked and answered nothing for minutes. It used to fall into the
// unverifiable bucket, which stored no verdict and no deadline, so Pending
// (ORDER BY rm.id, limit 2, sweep every 30s) picked the same hung member again
// on the very next pass and burned a whole AcceptanceTimeout slot forever.
func TestAcceptanceServiceTimeoutCountsAsTransientFailure(t *testing.T) {
	db, pending := acceptanceFixture(t)
	relayFake := &acceptanceRelay{err: fmt.Errorf("relay: %w", context.DeadlineExceeded)}
	svc := NewAcceptanceService(db, relayFake, nil)
	if n := svc.RunPending(context.Background(), 10); n != 1 {
		t.Fatalf("checked = %d, want 1", n)
	}
	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || verdict.OK || verdict.Attempts != 1 || verdict.NextRetryAt == "" {
		t.Fatalf("verdict = %+v, want a scheduled transient retry after a hang", verdict)
	}
	if !strings.Contains(verdict.Detail, "timed out after") || !strings.Contains(verdict.Detail, "transient") {
		t.Fatalf("detail = %q, want the timeout and the retry explained", verdict.Detail)
	}
	retryAt, err := time.Parse(time.RFC3339, verdict.NextRetryAt)
	if err != nil {
		t.Fatalf("next_retry_at = %q: %v", verdict.NextRetryAt, err)
	}
	if until := time.Until(retryAt); until < AcceptanceRetryBase-time.Minute || until > AcceptanceRetryBase+time.Minute {
		t.Fatalf("retry in %s, want about %s", until, AcceptanceRetryBase)
	}
	if rows, err := db.OutputAcceptance.Pending(10); err != nil {
		t.Fatal(err)
	} else if len(rows) != 0 {
		t.Fatalf("hung member retried before its backoff: %+v", rows)
	}
}

func TestAcceptanceUnverifiableClassification(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"pin failure", &proxy.PinFailure{Code: "pinned_upstream_cooling_down"}, true},
		{"canceled", context.Canceled, true},
		{"wrapped canceled", fmt.Errorf("sweep: %w", context.Canceled), true},
		{"deadline exceeded", context.DeadlineExceeded, false},
		{"wrapped deadline exceeded", fmt.Errorf("relay: %w", context.DeadlineExceeded), false},
		{"network error", errors.New("dial tcp: connection refused"), false},
	}
	for _, tc := range cases {
		if got := acceptanceUnverifiable(tc.err); got != tc.want {
			t.Errorf("%s: acceptanceUnverifiable = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestAcceptanceServiceGivesUpAfterRetryBudget: the retry budget is bounded, so
// an upstream that stays broken stops consuming sweep slots — but the member is
// only parked for a cooldown, not buried for good: an outage that outlasts the
// ~2h20m retry window must still get the member re-verified later.
func TestAcceptanceServiceGivesUpAfterRetryBudget(t *testing.T) {
	db, pending := acceptanceFixture(t)
	if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
		MemberID:    pending.MemberID,
		ChannelID:   pending.ChannelID,
		RouteID:     pending.RouteID,
		Model:       pending.Model,
		OK:          false,
		Detail:      "upstream status 502: bad gateway (transient, retry 4/5 in 54m0s)",
		Attempts:    AcceptanceMaxAttempts - 1,
		NextRetryAt: time.Now().UTC().Add(-time.Minute).Format(time.RFC3339),
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Attempts != AcceptanceMaxAttempts-1 {
		t.Fatalf("pending = %+v, want member %d with %d attempts", rows, pending.MemberID, AcceptanceMaxAttempts-1)
	}

	relayFake := &acceptanceRelay{status: 503, body: `{"error":"unavailable"}`}
	svc := NewAcceptanceService(db, relayFake, nil)
	if n := svc.RunPending(context.Background(), 10); n != 1 {
		t.Fatalf("checked = %d, want 1", n)
	}

	verdict, err := db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || verdict.OK {
		t.Fatalf("verdict = %+v, want failed", verdict)
	}
	if verdict.Attempts != 0 {
		t.Fatalf("attempts = %d, want the budget reset for the next recheck", verdict.Attempts)
	}
	if verdict.NextRetryAt == "" {
		t.Fatalf("retry budget spent and no recheck scheduled: %+v", verdict)
	}
	recheck, err := time.Parse(time.RFC3339, verdict.NextRetryAt)
	if err != nil {
		t.Fatalf("next_retry_at = %q: %v", verdict.NextRetryAt, err)
	}
	if until := time.Until(recheck); until < AcceptanceRecheckInterval-time.Minute || until > AcceptanceRecheckInterval+time.Minute {
		t.Fatalf("recheck in %s, want about %s", until, AcceptanceRecheckInterval)
	}
	if !strings.Contains(verdict.Detail, "gave up") {
		t.Fatalf("detail = %q, want the exhausted budget explained", verdict.Detail)
	}
	if rows, err := db.OutputAcceptance.Pending(10); err != nil {
		t.Fatal(err)
	} else if len(rows) != 0 {
		t.Fatalf("member still pending during the cooldown: %+v", rows)
	}

	// Once the cooldown is over the member is back in the sweep with a fresh
	// budget, and a healthy upstream settles it as passed.
	if _, err := db.Exec("UPDATE member_output_acceptance SET next_retry_at = ? WHERE member_id = ?",
		time.Now().UTC().Add(-time.Minute).Format(time.RFC3339), pending.MemberID); err != nil {
		t.Fatal(err)
	}
	rows, err = db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Attempts != 0 {
		t.Fatalf("pending after cooldown = %+v, want member %d with a fresh budget", rows, pending.MemberID)
	}
	relayFake.status = 200
	relayFake.body = `{"choices":[{"message":{"content":"whole essay"},"finish_reason":"stop"}],"usage":{"completion_tokens":640}}`
	if n := svc.RunPending(context.Background(), 10); n != 1 {
		t.Fatalf("recheck sweep checked = %d, want 1", n)
	}
	verdict, err = db.OutputAcceptance.Get(pending.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if verdict == nil || !verdict.OK || verdict.NextRetryAt != "" {
		t.Fatalf("verdict after recheck = %+v, want ok with no further retry", verdict)
	}
}

func TestAcceptanceRetryBackoff(t *testing.T) {
	cases := []struct {
		attempts int
		want     time.Duration
	}{
		{0, 2 * time.Minute},
		{1, 2 * time.Minute},
		{2, 6 * time.Minute},
		{3, 18 * time.Minute},
		{4, 54 * time.Minute},
		{5, time.Hour},
		{9, time.Hour},
	}
	for _, tc := range cases {
		if got := acceptanceRetryDelay(tc.attempts); got != tc.want {
			t.Fatalf("acceptanceRetryDelay(%d) = %s, want %s", tc.attempts, got, tc.want)
		}
	}
	for _, code := range []int{408, 409, 425, 429, 500, 502, 503, 599} {
		if !acceptanceRetryableStatus(code) {
			t.Fatalf("status %d should be retryable", code)
		}
	}
	for _, code := range []int{200, 400, 401, 403, 404, 422} {
		if acceptanceRetryableStatus(code) {
			t.Fatalf("status %d should settle immediately", code)
		}
	}
}

// TestAcceptanceServiceSkipsUnrunnableMembers: a member the pin refused to
// call (cooling down, switched off, no credential) or a sweep that is shutting
// down says nothing about its output ceiling. No verdict may be stored and the
// member must stay pending so the next sweep retries, instead of being written
// off forever as "upstream error: pinned_upstream_cooling_down".
func TestAcceptanceServiceSkipsUnrunnableMembers(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"cooling down", &proxy.PinFailure{Code: "pinned_upstream_cooling_down"}},
		{"channel disabled", &proxy.PinFailure{Code: "pinned_upstream_channel_disabled"}},
		{"no credential", &proxy.PinFailure{Code: "pinned_upstream_no_credential"}},
		{"canceled", context.Canceled},
		{"wrapped canceled", fmt.Errorf("acceptance sweep: %w", context.Canceled)},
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
