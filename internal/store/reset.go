package store

import (
	"fmt"
)

// businessTables are wiped by FactoryReset. Configuration (sites, runtime
// settings, TOTP state, webdav/plugin state) and backup history survive; the
// reset returns the gateway to a clean slate: no channels, keys, routes,
// models, logs, quotas, histories or rules.
var businessTables = []string{
	"credentials",
	"credential_models",
	"channels",
	// Per-channel discovery snapshots, per-model health and change history all
	// describe credentials/channels that the reset removes.
	"discovery_snapshots",
	"model_changes",
	"routes",
	"route_members",
	// Learned silent output ceilings and long-output acceptance verdicts are
	// keyed by channel/member id. Ids restart from 1 after the reset, so a stale
	// ceiling would steer brand-new channels and an old verdict would make a new
	// member look already verified (Pending joins on member_id).
	"channel_output_caps",
	"member_output_acceptance",
	// The discovery shrink guard is keyed by channel id too.
	"discovery_shrink_streaks",
	"model_change_remaps",
	"aggregate_auto_skips",
	"model_aggregates",
	"model_unify_ops",
	"model_unify_batches",
	"downstream_keys",
	"proxy_logs",
	// Captured request/response bodies belong to the proxy logs wiped above;
	// leaving them behind keeps sensitive payloads after a "clean slate" reset.
	"proxy_log_bodies",
	"discovered_models",
	"model_health",
	"model_capabilities",
	"probe_tasks",
	"probe_results",
	"checkin_logs",
	"checkin_batch_state",
	"keepalive_events",
	"finance_snapshots",
	"usage_records",
	"model_ratios",
	"key_groups",
	"balance_history",
	"decision_snapshots",
	"channel_model_blocks",
	"redemption_codes",
	"model_metadata",
	// The catalog sync board describes rows in the tables above, so it is
	// derived state — a stale "12 prices filled" after a reset would be a lie.
	"model_catalog_sync",
	"price_quotes",
	"error_passthrough_rules",
	"channel_health_history",
	"alert_rules",
	// Alert history names rules that the reset removes, so it goes too.
	"alert_events",
	"prompt_guard_rules",
	"audit_events",
	"job_runs",
	"route_request_outcomes",
	"site_probe_runs",
	"site_probe_samples",
	"site_probe_external",
	"site_probe_external_history",
	"site_probe_heartbeats",
	"site_announcements",
	// Pins reference row ids that restart from 1 after the reset; keeping them
	// would silently pin unrelated new rows.
	"console_pins",
	"team_route_plans",
	"team_requests",
	// Redemptions reference a code and an account, so they go before neither:
	// the table is wiped outright and the codes are revoked below.
	"team_code_redemptions",
}

// FactoryReset wipes every business table in one transaction (configuration
// tables are intentionally left untouched). It returns the per-table deleted
// counts for confirmation UI.
func (db *DB) FactoryReset() (map[string]int64, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, fmt.Errorf("factory reset begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	deleted := make(map[string]int64, len(businessTables))
	for _, table := range businessTables {
		res, err := tx.Exec(`DELETE FROM ` + table)
		if err != nil {
			return nil, fmt.Errorf("factory reset %s: %w", table, err)
		}
		n, _ := res.RowsAffected()
		deleted[table] = n
	}
	// Member ids are reused after reset. Retaining numeric grants would grant
	// access to unrelated channels subsequently assigned those ids.
	if _, err := tx.Exec(`UPDATE team_policies SET members_json='[]',models_json='[]',all_models=0;
		DELETE FROM team_sessions;
		UPDATE team_invites SET revoked=1;
		UPDATE team_users SET quota_used_tokens=0`); err != nil {
		return nil, fmt.Errorf("factory reset team authorization: %w", err)
	}
	// Reset AUTOINCREMENT counters so fresh ids start at 1.
	if _, err := tx.Exec(`DELETE FROM sqlite_sequence WHERE name IN (` + sequenceList() + `)`); err != nil {
		return nil, fmt.Errorf("factory reset sequence: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("factory reset commit: %w", err)
	}
	// The reset bypasses repository write paths, so invalidate every process
	// cache only after the transaction is durable. Clearing the site cache too
	// is intentional: sites survive the reset, but callers must observe the
	// post-reset database state rather than an object retained before it.
	db.Site.ClearCache()
	db.Credential.ClearCache()
	db.DownstreamKey.ClearCache()
	db.Group.ClearCache()
	db.ModelRatio.ClearCache()
	return deleted, nil
}

func sequenceList() string {
	out := ""
	for i, table := range businessTables {
		if i > 0 {
			out += ","
		}
		out += "'" + table + "'"
	}
	return out
}
