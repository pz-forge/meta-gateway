package httpapi_test

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestAdminChannelOutputCapsListAndDelete covers the ops surface for the
// learned silent ceilings: list what the gateway believes, and forget one so
// the next request retries that channel without waiting for the 24h TTL.
func TestAdminChannelOutputCapsListAndDelete(t *testing.T) {
	base, _, db := setupServer(t, "http://127.0.0.1:1")

	if err := db.ChannelOutputCap.Record(7, "deepseek-v4.1-flash", 909, "relay"); err != nil {
		t.Fatal(err)
	}
	if err := db.ChannelOutputCap.Record(7, "glm-5.3", 4000, "probe"); err != nil {
		t.Fatal(err)
	}

	status, payload := adminJSONBody(t, base, "admin-secret", http.MethodGet, "/admin/channel-output-caps", nil)
	if status != http.StatusOK {
		t.Fatalf("list status = %d body %s", status, payload)
	}
	var list struct {
		Items []store.ChannelOutputCap `json:"items"`
		Count int                      `json:"count"`
	}
	if err := json.Unmarshal(payload, &list); err != nil {
		t.Fatalf("decode list: %v (%s)", err, payload)
	}
	if list.Count != 2 || len(list.Items) != 2 {
		t.Fatalf("count = %d items = %d, want 2", list.Count, len(list.Items))
	}

	// Missing params must be a 400, not a silent full-table wipe.
	for _, path := range []string{
		"/admin/channel-output-caps",
		"/admin/channel-output-caps?channel_id=7",
		"/admin/channel-output-caps?model=deepseek-v4.1-flash",
		"/admin/channel-output-caps?channel_id=0&model=x",
	} {
		status, payload := adminJSONBody(t, base, "admin-secret", http.MethodDelete, path, nil)
		if status != http.StatusBadRequest {
			t.Fatalf("DELETE %s status = %d body %s, want 400", path, status, payload)
		}
	}
	if n, _ := db.ChannelOutputCap.List(); len(n) != 2 {
		t.Fatalf("bad deletes removed rows: %+v", n)
	}

	// Model names with slashes survive as a query param (not a path segment).
	if err := db.ChannelOutputCap.Record(9, "meta-llama/Llama-3.3-70B", 500, "relay"); err != nil {
		t.Fatal(err)
	}
	status, payload = adminJSONBody(t, base, "admin-secret", http.MethodDelete,
		"/admin/channel-output-caps?channel_id=9&model=meta-llama%2FLlama-3.3-70B", nil)
	if status != http.StatusOK {
		t.Fatalf("delete status = %d body %s", status, payload)
	}
	if got, err := db.ChannelOutputCap.Get(9, "meta-llama/Llama-3.3-70B"); err != nil || got != nil {
		t.Fatalf("cap not deleted: got=%+v err=%v", got, err)
	}

	// And the original one stays until deleted.
	status, payload = adminJSONBody(t, base, "admin-secret", http.MethodDelete,
		"/admin/channel-output-caps?channel_id=7&model=deepseek-v4.1-flash", nil)
	if status != http.StatusOK {
		t.Fatalf("delete status = %d body %s", status, payload)
	}
	if got, _ := db.ChannelOutputCap.Get(7, "deepseek-v4.1-flash"); got != nil {
		t.Fatalf("cap still present: %+v", got)
	}
	if got, _ := db.ChannelOutputCap.Get(7, "glm-5.3"); got == nil {
		t.Fatal("unrelated cap was deleted")
	}
}

// TestAdminOutputAcceptanceListPendingAndRecheck covers the acceptance ops
// surface: inspect verdicts, see who is still pending, and forget one verdict
// so the sweep re-checks the member (what used to take a manual SQL DELETE).
func TestAdminOutputAcceptanceListPendingAndRecheck(t *testing.T) {
	base, _, db := setupServer(t, "http://127.0.0.1:1")

	// setupServer creates a route member after migrations, so it is pending.
	status, payload := adminJSONBody(t, base, "admin-secret", http.MethodGet, "/admin/output-acceptance?pending=1", nil)
	if status != http.StatusOK {
		t.Fatalf("pending status = %d body %s", status, payload)
	}
	var pending struct {
		Pending []store.PendingAcceptanceMember `json:"pending"`
		Count   int                             `json:"count"`
	}
	if err := json.Unmarshal(payload, &pending); err != nil {
		t.Fatalf("decode pending: %v (%s)", err, payload)
	}
	if pending.Count == 0 || len(pending.Pending) == 0 {
		t.Fatalf("expected the setup member to be pending, got %+v", pending)
	}
	memberID := pending.Pending[0].MemberID

	// Record a failing verdict, then check the list view and its failed count.
	if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
		MemberID: memberID, ChannelID: pending.Pending[0].ChannelID, RouteID: pending.Pending[0].RouteID,
		Model: pending.Pending[0].Model, OK: false, CompletionTokens: 909, CapTokens: 909,
		Detail: "silent output cap",
	}); err != nil {
		t.Fatal(err)
	}
	status, payload = adminJSONBody(t, base, "admin-secret", http.MethodGet, "/admin/output-acceptance", nil)
	if status != http.StatusOK {
		t.Fatalf("list status = %d body %s", status, payload)
	}
	var list struct {
		Items  []store.MemberOutputAcceptance `json:"items"`
		Count  int                            `json:"count"`
		Failed int                            `json:"failed"`
	}
	if err := json.Unmarshal(payload, &list); err != nil {
		t.Fatalf("decode list: %v (%s)", err, payload)
	}
	if list.Count != 1 || list.Failed != 1 || list.Items[0].MemberID != memberID || list.Items[0].CapTokens != 909 {
		t.Fatalf("unexpected list: %+v", list)
	}

	// Missing member_id is a 400 and changes nothing.
	status, payload = adminJSONBody(t, base, "admin-secret", http.MethodDelete, "/admin/output-acceptance", nil)
	if status != http.StatusBadRequest {
		t.Fatalf("delete without id status = %d body %s", status, payload)
	}
	if got, _ := db.OutputAcceptance.Get(memberID); got == nil {
		t.Fatal("bad delete wiped the verdict")
	}

	// A valid delete forgets the verdict so the sweep can pick the member up.
	status, payload = adminJSONBody(t, base, "admin-secret", http.MethodDelete, "/admin/output-acceptance?member_id="+strconv.FormatInt(memberID, 10), nil)
	if status != http.StatusOK {
		t.Fatalf("delete status = %d body %s", status, payload)
	}
	if got, err := db.OutputAcceptance.Get(memberID); err != nil || got != nil {
		t.Fatalf("verdict not deleted: got=%+v err=%v", got, err)
	}
	stillPending, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, p := range stillPending {
		if p.MemberID == memberID {
			found = true
		}
	}
	if !found {
		t.Fatalf("member %d not pending after verdict delete: %+v", memberID, stillPending)
	}
}

// TestAdminOutputAcceptanceFilterAndLimit covers the console panel's narrow
// query: ?ok=0&limit=20 asks the server for only the failing tail instead of
// shipping every verdict (1k+ members ≈ 280KB per poll). count/failed stay
// global totals so the summary line does not change with the filter, and
// malformed params are a 400 rather than silently ignored.
func TestAdminOutputAcceptanceFilterAndLimit(t *testing.T) {
	base, _, db := setupServer(t, "http://127.0.0.1:1")
	ch, err := db.Channel.Create(&domain.Channel{Name: "acc-filter-ch", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	route, err := db.Route.Create(&domain.Route{ModelPattern: "acc-filter-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	var members []int64
	for i := 0; i < 3; i++ {
		m, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: ch, GroupName: "g" + strconv.Itoa(i), Weight: 10, Priority: 5, Enabled: true})
		if err != nil {
			t.Fatal(err)
		}
		members = append(members, m)
	}
	record := func(member int64, ok bool, detail string) {
		t.Helper()
		if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
			MemberID: member, ChannelID: ch, RouteID: route, Model: "acc-filter-model",
			OK: ok, CompletionTokens: 2048, Detail: detail,
		}); err != nil {
			t.Fatal(err)
		}
	}
	record(members[0], false, "silent output cap")
	record(members[1], true, "budget spent")
	record(members[2], true, "budget spent")

	type listBody struct {
		Items        []store.MemberOutputAcceptance  `json:"items"`
		Count        int                             `json:"count"`
		Failed       int                             `json:"failed"`
		Pending      int                             `json:"pending"`
		PendingItems []store.PendingAcceptanceMember `json:"pending_items"`
	}
	get := func(path string) (int, listBody) {
		t.Helper()
		status, payload := adminJSONBody(t, base, "admin-secret", http.MethodGet, path, nil)
		var body listBody
		if status == http.StatusOK {
			if err := json.Unmarshal(payload, &body); err != nil {
				t.Fatalf("decode %s: %v (%s)", path, err, payload)
			}
		}
		return status, body
	}

	// Panel query: one failing row, global totals intact.
	status, body := get("/admin/output-acceptance?ok=0&limit=20")
	if status != http.StatusOK {
		t.Fatalf("filtered status = %d", status)
	}
	if body.Count != 3 || body.Failed != 1 || len(body.Items) != 1 || body.Items[0].MemberID != members[0] {
		t.Fatalf("failing filter = %+v, want 1 row member %d with count=3 failed=1", body, members[0])
	}
	if body.Items[0].ChannelName != "acc-filter-ch" {
		t.Fatalf("channel_name = %q, want acc-filter-ch", body.Items[0].ChannelName)
	}
	// setupServer leaves one baseline member without a verdict, so pending is
	// the live queue size (>=1) and must match the store.
	wantPending, err := db.OutputAcceptance.PendingCount()
	if err != nil {
		t.Fatal(err)
	}
	if wantPending < 1 || body.Pending != wantPending {
		t.Fatalf("pending = %d, want %d (seeded baseline member is queued)", body.Pending, wantPending)
	}
	wantQueue, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(body.PendingItems) != len(wantQueue) || len(body.PendingItems) == 0 || body.PendingItems[0].MemberID != wantQueue[0].MemberID {
		t.Fatalf("pending_items = %+v, want head %d from %+v", body.PendingItems, wantQueue[0].MemberID, wantQueue)
	}

	// Passing filter honours limit and newest-first ordering (member 3 ties on
	// checked_at, so the member_id DESC tiebreak keeps it deterministic).
	status, body = get("/admin/output-acceptance?ok=1&limit=1")
	if status != http.StatusOK || body.Count != 3 || body.Failed != 1 || len(body.Items) != 1 || body.Items[0].MemberID != members[2] {
		t.Fatalf("passing filter+limit = status %d body %+v, want member %d only", status, body, members[2])
	}
	if status, body = get("/admin/output-acceptance?ok=true"); status != http.StatusOK || len(body.Items) != 2 {
		t.Fatalf("ok=true = status %d items %d, want 2", status, len(body.Items))
	}

	// No params keeps the old full-list response for existing scripts.
	if status, body = get("/admin/output-acceptance"); status != http.StatusOK || len(body.Items) != 3 {
		t.Fatalf("unfiltered = status %d items %d, want 3", status, len(body.Items))
	}
	// Over-large limit is capped, not rejected.
	if status, body = get("/admin/output-acceptance?limit=9999"); status != http.StatusOK || len(body.Items) != 3 {
		t.Fatalf("capped limit = status %d items %d, want 3", status, len(body.Items))
	}

	// Losing a verdict puts the member back in the queue, so pending grows 1:1
	// with the sweep's real backlog.
	if err := db.OutputAcceptance.Delete(members[1]); err != nil {
		t.Fatal(err)
	}
	if status, body = get("/admin/output-acceptance?ok=0&limit=20"); status != http.StatusOK || body.Pending != wantPending+1 {
		t.Fatalf("pending after verdict delete = status %d pending %d, want %d", status, body.Pending, wantPending+1)
	}

	// The inline queue preview is bounded: a large backlog names the first 20
	// queued members while pending still reports the full count, and each row
	// carries the channel name so the operator knows where it lives.
	for i := 0; i < 25; i++ {
		if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: ch, GroupName: "q" + strconv.Itoa(i), Weight: 10, Priority: 5, Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	status, body = get("/admin/output-acceptance?ok=0&limit=20")
	if status != http.StatusOK || body.Pending != wantPending+26 || len(body.PendingItems) != 20 {
		t.Fatalf("pending preview = status %d pending %d items %d, want %d and 20", status, body.Pending, len(body.PendingItems), wantPending+26)
	}
	named := false
	for _, p := range body.PendingItems {
		if p.ChannelName == "acc-filter-ch" && p.Model == "acc-filter-model" {
			named = true
		}
	}
	if !named {
		t.Fatalf("pending preview rows missing channel name/model: %+v", body.PendingItems)
	}

	for _, path := range []string{
		"/admin/output-acceptance?ok=maybe",
		"/admin/output-acceptance?limit=-1",
		"/admin/output-acceptance?limit=abc",
	} {
		if status, payload := adminJSONBody(t, base, "admin-secret", http.MethodGet, path, nil); status != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d body %s, want 400", path, status, payload)
		}
	}
}

// TestMemberReenableOrRemapInvalidatesAcceptance: a member that comes back from
// disabled, or whose upstream mapping now points somewhere else, is effectively
// a new member — its old long-output verdict must not keep it out of the sweep.
func TestMemberReenableOrRemapInvalidatesAcceptance(t *testing.T) {
	srv, db, _ := revealTestServer(t)
	ch, err := db.Channel.Create(&domain.Channel{Name: "acc-ch", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	route, err := db.Route.Create(&domain.Route{ModelPattern: "acc-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	member, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: ch, Weight: 10, Priority: 5, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	record := func() {
		t.Helper()
		if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
			MemberID: member, ChannelID: ch, RouteID: route, Model: "acc-model",
			OK: true, CompletionTokens: 2048, Detail: "budget spent",
		}); err != nil {
			t.Fatal(err)
		}
	}
	path := "/admin/route-members/" + strconv.FormatInt(member, 10)

	// A harmless edit must keep the verdict.
	record()
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"priority": 6}); status != http.StatusOK {
		t.Fatalf("priority update status=%d %s", status, raw)
	}
	if got, _ := db.OutputAcceptance.Get(member); got == nil {
		t.Fatal("unrelated edit dropped the acceptance verdict")
	}

	// Disabling is not re-enabling: the verdict stays while the member sits out.
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"enabled": false}); status != http.StatusOK {
		t.Fatalf("disable status=%d %s", status, raw)
	}
	if got, _ := db.OutputAcceptance.Get(member); got == nil {
		t.Fatal("disabling already dropped the verdict")
	}

	// Enabling it again makes it pending for a fresh long-output check.
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"enabled": true}); status != http.StatusOK {
		t.Fatalf("re-enable status=%d %s", status, raw)
	}
	if got, _ := db.OutputAcceptance.Get(member); got != nil {
		t.Fatalf("re-enabled member kept its stale verdict: %+v", got)
	}
	if pending, _ := db.OutputAcceptance.Pending(10); len(pending) != 1 || pending[0].MemberID != member {
		t.Fatalf("re-enabled member not pending: %+v", pending)
	}

	// Re-pointing the member at a different upstream model invalidates too.
	record()
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"mapping_json": `{"real":"acc-model-v2"}`}); status != http.StatusOK {
		t.Fatalf("mapping update status=%d %s", status, raw)
	}
	if got, _ := db.OutputAcceptance.Get(member); got != nil {
		t.Fatalf("remapped member kept its stale verdict: %+v", got)
	}

	// Re-writing the same mapping value is not a change.
	record()
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"mapping_json": `{"real":"acc-model-v2"}`}); status != http.StatusOK {
		t.Fatalf("same-mapping update status=%d %s", status, raw)
	}
	if got, _ := db.OutputAcceptance.Get(member); got == nil {
		t.Fatal("identical mapping dropped the verdict")
	}
}

// TestChannelUpstreamChangeInvalidatesOutputObservations: learned token
// ceilings and long-output verdicts are measured against the upstream behind a
// channel. Re-pointing the channel (new base URL, credential, rewrite, ...)
// makes them stale, so they must be dropped and the members re-verified —
// otherwise fixing a capped channel would keep it skipped for up to 24h and
// its members would stay marked failed forever. A cosmetic edit (rename) must
// not throw the observations away, and deleting a channel must not leak them.
func TestChannelUpstreamChangeInvalidatesOutputObservations(t *testing.T) {
	srv, db, _ := revealTestServer(t)
	site, err := db.Site.Create(&domain.Site{Name: "obs-site", BaseURL: "https://old.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	cred, err := db.Credential.Create(&domain.Credential{SiteID: site, Kind: "api_key", SecretEnc: []byte("sk-obs"), Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{Name: "obs-ch", SiteID: &site, CredentialID: &cred, BaseURL: "https://old.example.com", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	route, err := db.Route.Create(&domain.Route{ModelPattern: "obs-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	member, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: ch, Weight: 10, Priority: 5, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	seed := func() {
		t.Helper()
		if err := db.ChannelOutputCap.Record(ch, "obs-model", 900, "relay"); err != nil {
			t.Fatal(err)
		}
		if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
			MemberID: member, ChannelID: ch, RouteID: route, Model: "obs-model",
			OK: false, CompletionTokens: 900, CapTokens: 900, Detail: "silent output cap",
		}); err != nil {
			t.Fatal(err)
		}
	}
	path := "/admin/channels/" + strconv.FormatInt(ch, 10)

	// A cosmetic rename changes nothing about what the upstream answers.
	seed()
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"name": "obs-ch-renamed"}); status != http.StatusOK {
		t.Fatalf("rename status=%d %s", status, raw)
	}
	if got, _ := db.ChannelOutputCap.Get(ch, "obs-model"); got == nil {
		t.Fatal("rename dropped the learned ceiling")
	}
	if got, _ := db.OutputAcceptance.Get(member); got == nil {
		t.Fatal("rename dropped the acceptance verdict")
	}

	// Pointing the channel at a different upstream invalidates both.
	if status, _, raw := adminCall(t, srv.URL, http.MethodPut, path, map[string]any{"base_url": "https://new.example.com"}); status != http.StatusOK {
		t.Fatalf("base_url update status=%d %s", status, raw)
	}
	if got, _ := db.ChannelOutputCap.Get(ch, "obs-model"); got != nil {
		t.Fatalf("stale ceiling survived the upstream change: %+v", got)
	}
	if got, _ := db.OutputAcceptance.Get(member); got != nil {
		t.Fatalf("stale verdict survived the upstream change: %+v", got)
	}
	pending, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, p := range pending {
		if p.MemberID == member {
			found = true
		}
	}
	if !found {
		t.Fatalf("member %d not pending after upstream change: %+v", member, pending)
	}

	// Deleting the channel purges the rows that have no FK to cascade.
	seed()
	if status, _, raw := adminCall(t, srv.URL, http.MethodDelete, path, nil); status != http.StatusOK {
		t.Fatalf("delete status=%d %s", status, raw)
	}
	if got, _ := db.ChannelOutputCap.List(); len(got) != 0 {
		t.Fatalf("learned ceilings left behind after channel delete: %+v", got)
	}
	if got, _ := db.OutputAcceptance.Get(member); got != nil {
		t.Fatalf("verdict left behind after channel delete: %+v", got)
	}
}

// TestDeletingRoutesPurgesAcceptanceVerdicts: member_output_acceptance has no
// foreign key to route_members, so deleting a member or a whole route used to
// leave its verdict behind forever. Deletion must clear it without touching
// other members' verdicts.
func TestDeletingRoutesPurgesAcceptanceVerdicts(t *testing.T) {
	srv, db, _ := revealTestServer(t)
	site, err := db.Site.Create(&domain.Site{Name: "purge-site", BaseURL: "https://purge.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	cred, err := db.Credential.Create(&domain.Credential{SiteID: site, Kind: "api_key", SecretEnc: []byte("sk-purge"), Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{Name: "purge-ch", SiteID: &site, CredentialID: &cred, BaseURL: "https://purge.example.com", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	route, err := db.Route.Create(&domain.Route{ModelPattern: "purge-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	m1, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: ch, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	m2, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: ch, GroupName: "backup", Priority: 2, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	record := func(member int64) {
		t.Helper()
		if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
			MemberID: member, ChannelID: ch, RouteID: route, Model: "purge-model",
			OK: true, CompletionTokens: 2048, Detail: "budget spent",
		}); err != nil {
			t.Fatal(err)
		}
	}
	record(m1)
	record(m2)

	if status, _, raw := adminCall(t, srv.URL, http.MethodDelete, "/admin/route-members/"+strconv.FormatInt(m1, 10), nil); status != http.StatusOK {
		t.Fatalf("delete member status=%d %s", status, raw)
	}
	if got, err := db.OutputAcceptance.Get(m1); err != nil || got != nil {
		t.Fatalf("verdict for deleted member survived: %+v, %v", got, err)
	}
	if got, err := db.OutputAcceptance.Get(m2); err != nil || got == nil {
		t.Fatalf("other member's verdict was dropped: %+v, %v", got, err)
	}

	if status, _, raw := adminCall(t, srv.URL, http.MethodDelete, "/admin/routes/"+strconv.FormatInt(route, 10), nil); status != http.StatusOK {
		t.Fatalf("delete route status=%d %s", status, raw)
	}
	if got, err := db.OutputAcceptance.Get(m2); err != nil || got != nil {
		t.Fatalf("verdict for member of deleted route survived: %+v, %v", got, err)
	}
}
