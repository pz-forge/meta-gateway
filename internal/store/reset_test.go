package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestFactoryResetWipesBusinessKeepsConfig(t *testing.T) {
	db := openTestDB(t)
	site, err := db.Site.Create(&domain.Site{Name: "s", BaseURL: "http://x", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Channel.Create(&domain.Channel{SiteID: &site, Name: "ch", BaseURL: "http://x", TypeHint: "openai-compatible", Status: domain.StatusEnabled}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DownstreamKey.Create(&domain.DownstreamKey{Name: "k", Scopes: "relay", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "r1", Model: "m", ChannelID: 1, Status: 200, CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	// Runtime settings override must survive.
	if err := db.RuntimeSettings.Save(&store.RuntimeSettingsRow{HasOverride: true, CheckinCron: "0 8 * * *", CheckinEnabled: true}); err != nil {
		t.Fatal(err)
	}

	deleted, err := db.FactoryReset()
	if err != nil {
		t.Fatal(err)
	}
	if deleted["channels"] != 1 || deleted["downstream_keys"] != 1 || deleted["proxy_logs"] != 1 {
		t.Fatalf("unexpected deleted counts: %v", deleted)
	}

	channels, _ := db.Channel.List()
	if len(channels) != 0 {
		t.Fatalf("channels not wiped: %d", len(channels))
	}
	keys, _ := db.DownstreamKey.List()
	if len(keys) != 0 {
		t.Fatalf("keys not wiped: %d", len(keys))
	}
	// Sites survive.
	sites, _ := db.Site.List()
	if len(sites) != 1 {
		t.Fatalf("sites must survive reset: %d", len(sites))
	}
	// Settings survive.
	settings, _ := db.RuntimeSettings.Get()
	if settings.CheckinCron != "0 8 * * *" {
		t.Fatalf("settings not preserved: %+v", settings)
	}
}

// TestFactoryResetWipesDerivedTablesAddedLater guards the tables that were
// introduced after FactoryReset was first written (bodies, alert history,
// model health, probe history, routing outcomes, ...). All of them describe
// channels, models, routes or logs that the reset removes, so leaving rows
// behind kept stale dashboards and captured request bodies alive.
func TestFactoryResetWipesDerivedTablesAddedLater(t *testing.T) {
	db := openTestDB(t)
	site, err := db.Site.Create(&domain.Site{Name: "s", BaseURL: "http://x", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	cred, err := db.Credential.Create(&domain.Credential{SiteID: site, Kind: "api_key", SecretEnc: []byte("enc"), Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.Create(&domain.Channel{SiteID: &site, Name: "ch", BaseURL: "http://x", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}

	seeds := []struct {
		table string
		sql   string
		args  []any
	}{
		{"proxy_log_bodies", `INSERT INTO proxy_log_bodies (log_id, request_id, request_body, response_body) VALUES (1, 'r1', '{}', '{}')`, nil},
		{"alert_events", `INSERT INTO alert_events (rule_id, rule_name, metric, value, threshold, fired_at) VALUES (1, 'r', 'fail_rate', 1, 0.5, '2026-12-20T00:00:00Z')`, nil},
		{"route_request_outcomes", `INSERT INTO route_request_outcomes (request_id, route_id, model, outcome, status) VALUES ('r1', 1, 'm', 'ok', 200)`, nil},
		{"model_health", `INSERT INTO model_health (channel_id, model, ok, probed_at) VALUES (?, 'm', 1, '2026-12-20T00:00:00Z')`, []any{channel}},
		{"model_capabilities", `INSERT INTO model_capabilities (model, updated_at) VALUES ('m', '2026-12-20T00:00:00Z')`, nil},
		{"probe_tasks", `INSERT INTO probe_tasks (id, status, total, max_tokens, concurrency, started_at) VALUES (1, 'done', 1, 8, 1, '2026-12-20T00:00:00Z')`, nil},
		{"probe_results", `INSERT INTO probe_results (id, task_id, channel_id, model, ok, probed_at) VALUES (1, 1, ?, 'm', 1, '2026-12-20T00:00:00Z')`, []any{channel}},
		{"keepalive_events", `INSERT INTO keepalive_events (channel_id, model) VALUES (?, 'm')`, []any{channel}},
		{"finance_snapshots", `INSERT INTO finance_snapshots (channel_id, observed_at, payload) VALUES (?, '2026-12-20T00:00:00Z', '{}')`, []any{channel}},
		{"price_quotes", `INSERT INTO price_quotes (scope_key, source, purpose, model, observed_at, payload) VALUES ('s', 'site', 'billing', 'm', '2026-12-20T00:00:00Z', '{}')`, nil},
		{"site_announcements", `INSERT INTO site_announcements (site_id, upstream_id, content, published_at, first_seen_at, fetched_at) VALUES (?, 'u1', 'hi', '2026-12-20T00:00:00Z', '2026-12-20T00:00:00Z', '2026-12-20T00:00:00Z')`, []any{site}},
		{"site_probe_runs", `INSERT INTO site_probe_runs (id, site_id, started_at, status) VALUES (1, ?, '2026-12-20T00:00:00Z', 'ok')`, []any{site}},
		{"site_probe_samples", `INSERT INTO site_probe_samples (id, run_id, site_id, monitor_name, raw_model, observed_at) VALUES (1, 1, ?, 'mon', 'm', '2026-12-20T00:00:00Z')`, []any{site}},
		{"site_probe_external", `INSERT INTO site_probe_external (id, source, site_id, raw_model) VALUES (1, 'src', ?, 'm')`, []any{site}},
		{"site_probe_external_history", `INSERT INTO site_probe_external_history (id, site_id, raw_model, bucket_at) VALUES (1, ?, 'm', '2026-12-20T00:00:00Z')`, []any{site}},
		{"site_probe_heartbeats", `INSERT INTO site_probe_heartbeats (site_id, source_key, monitor_id, raw_model, probed_at, status) VALUES (?, 'k', 'mon', 'm', '2026-12-20T00:00:00Z', 1)`, []any{site}},
		{"console_pins", `INSERT INTO console_pins (kind, ref) VALUES ('channels', '1')`, nil},
		{"model_aggregates", `INSERT INTO model_aggregates (name) VALUES ('agg')`, nil},
		{"model_unify_batches", `INSERT INTO model_unify_batches (canonical, route_id) VALUES ('c', 1)`, nil},
		{"model_unify_ops", `INSERT INTO model_unify_ops (batch_id, seq, op, route_id) VALUES (1, 1, 'archive', 1)`, nil},
		{"discovery_snapshots", `INSERT INTO discovery_snapshots (channel_id, revision) VALUES (?, 1)`, []any{channel}},
		{"credential_models", `INSERT INTO credential_models (credential_id, model_name) VALUES (?, 'm')`, []any{cred}},
		{"model_changes", `INSERT INTO model_changes (channel_id, model_name, kind, detected_at) VALUES (?, 'm', 'added', '2026-12-20T00:00:00Z')`, []any{channel}},
		{"channel_output_caps", `INSERT INTO channel_output_caps (channel_id, model, cap_tokens) VALUES (?, 'm', 900)`, []any{channel}},
		{"member_output_acceptance", `INSERT INTO member_output_acceptance (member_id, channel_id, route_id, model, ok) VALUES (1, ?, 1, 'm', 0)`, []any{channel}},
		{"discovery_shrink_streaks", `INSERT INTO discovery_shrink_streaks (channel_id, streak) VALUES (?, 2)`, []any{channel}},
	}
	for _, seed := range seeds {
		if _, err := db.Exec(seed.sql, seed.args...); err != nil {
			t.Fatalf("seed %s: %v", seed.table, err)
		}
	}

	if _, err := db.FactoryReset(); err != nil {
		t.Fatal(err)
	}
	for _, seed := range seeds {
		var count int
		if err := db.QueryRow(`SELECT COUNT(*) FROM ` + seed.table).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", seed.table, err)
		}
		if count != 0 {
			t.Errorf("%s still has %d rows after reset", seed.table, count)
		}
	}
}

// TestFactoryResetClearsOutputObservationsKeyedById: learned output ceilings and
// acceptance verdicts are keyed by channel/member id and the reset restarts ids
// from 1. Left behind, a stale ceiling steered long requests away from a fresh
// channel and an old verdict made a brand-new member look already verified.
func TestFactoryResetClearsOutputObservationsKeyedById(t *testing.T) {
	db := openTestDB(t)
	site, err := db.Site.Create(&domain.Site{Name: "obs", BaseURL: "http://x", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.Create(&domain.Channel{SiteID: &site, Name: "ch", BaseURL: "http://x", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	route, err := db.Route.Create(&domain.Route{ModelPattern: "m", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	member, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: channel, Priority: 1, Weight: 10, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ChannelOutputCap.Record(channel, "m", 900, "relay"); err != nil {
		t.Fatal(err)
	}
	if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
		MemberID: member, ChannelID: channel, RouteID: route, Model: "m",
		OK: false, CompletionTokens: 900, CapTokens: 900, Detail: "silent output cap",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := db.FactoryReset(); err != nil {
		t.Fatal(err)
	}

	route2, err := db.Route.Create(&domain.Route{ModelPattern: "m", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	channel2, err := db.Channel.Create(&domain.Channel{SiteID: &site, Name: "ch", BaseURL: "http://x", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	member2, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route2, ChannelID: channel2, Priority: 1, Weight: 10, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if route2 != route || channel2 != channel || member2 != member {
		t.Fatalf("ids after reset = route %d channel %d member %d, want %d/%d/%d reused", route2, channel2, member2, route, channel, member)
	}
	pending, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].MemberID != member2 {
		t.Fatalf("pending after reset = %+v, want member %d", pending, member2)
	}
	if got, err := db.ChannelOutputCap.Get(channel2, "m"); err != nil || got != nil {
		t.Fatalf("stale ceiling survived reset: %+v, %v", got, err)
	}
}
