package store

import (
	"fmt"
	"time"
)

// GCResult reports what a maintenance pass deleted and whether VACUUM ran.
type GCResult struct {
	RouteMembers               int64 `json:"route_members"`
	ProxyLogs                  int64 `json:"proxy_logs"`
	ProxyLogBodies             int64 `json:"proxy_log_bodies"`
	ProxyLogMergeRepairs       int64 `json:"proxy_log_merge_repairs"`
	ProxyLogDeliveryRecoveries int64 `json:"proxy_log_delivery_recoveries"`
	Discovered                 int64 `json:"discovered_models"`
	CheckinLogs                int64 `json:"checkin_logs"`
	BalanceHistory             int64 `json:"balance_history"`
	DecisionSnaps              int64 `json:"decision_snapshots"`
	DecisionSnapsCompressed    int64 `json:"decision_snapshots_compressed"`
	DecisionSnapsSlimmed       int64 `json:"decision_snapshots_slimmed"`
	ModelChangesIgnored        int64 `json:"model_change_flapping_ignored"`
	ExpiredPriceQuotes         int64 `json:"expired_price_quotes"`
	StaleSiteAnnouncements     int64 `json:"stale_site_announcements"`
	HealthHistory              int64 `json:"channel_health_history"`
	HealthFalseFailures        int64 `json:"channel_health_false_failures"`
	ModelBlocks                int64 `json:"channel_model_blocks"`
	Redemptions                int64 `json:"redemption_codes"`
	ErrorRules                 int64 `json:"error_passthrough_rules"`
	SiteHeartbeats             int64 `json:"site_probe_heartbeats"`
	RouteOutcomes              int64 `json:"route_request_outcomes"`
	ModelHealth                int64 `json:"model_health"`
	ProbeResults               int64 `json:"probe_results"`
	KeepaliveEvents            int64 `json:"keepalive_events"`
	FinanceSnapshots           int64 `json:"finance_snapshots"`
	SiteProbeExternal          int64 `json:"site_probe_external"`
	SiteProbeExternalHist      int64 `json:"site_probe_external_history"`
	OrphanSiteAnnouncements    int64 `json:"orphan_site_announcements"`
	OrphanPriceQuotes          int64 `json:"orphan_price_quotes"`
	TeamRequests               int64 `json:"team_requests"`
	SiteProbeRuns              int64 `json:"site_probe_runs"`
	SiteProbeSamples           int64 `json:"site_probe_samples"`
	ChannelOutputCaps          int64 `json:"channel_output_caps"`
	MemberOutputAcceptance     int64 `json:"member_output_acceptance"`
	ShrinkStreaks              int64 `json:"discovery_shrink_streaks"`
	FreelistPages              int64 `json:"freelist_pages"`
	PageSize                   int64 `json:"page_size"`
	VacuumFreedBytes           int64 `json:"vacuum_freed_bytes"`
	Vacuumed                   bool  `json:"vacuumed"`
}

// vacuumFreeListPages is the freelist threshold (in pages) above which a
// maintenance pass runs VACUUM. Smaller freelists are left alone — rebuilding
// the file for a few wasted pages costs more than it saves.
const vacuumFreeListPages = 256

func (db *DB) execRows(query string) (int64, error) {
	result, err := db.Exec(query)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// GC deletes orphaned rows (children whose parent channel/route/credential/
// key was deleted) and, when the database has accumulated enough free pages,
// runs VACUUM to reclaim the space. It returns per-table deletion counts.
// usage_records is excluded on purpose: it is the billing ledger, so a deleted
// key or channel must not erase its cost history.
func (db *DB) GC() (*GCResult, error) {
	res := &GCResult{}
	tx, err := db.Begin()
	if err != nil {
		return nil, fmt.Errorf("gc begin: %w", err)
	}
	//nolint:errcheck
	defer tx.Rollback()

	type job struct {
		name  string
		sql   string
		field *int64
	}
	jobs := []job{
		{"site_probe_heartbeats", `DELETE FROM site_probe_heartbeats WHERE site_id NOT IN (SELECT id FROM sites)`, &res.SiteHeartbeats},
		{"route_request_outcomes", `DELETE FROM route_request_outcomes WHERE route_id NOT IN (SELECT id FROM routes) OR (channel_id != 0 AND channel_id NOT IN (SELECT id FROM channels))`, &res.RouteOutcomes},
		// Derived tables added without ON DELETE CASCADE keep pointing at a
		// channel/site/credential/user/key after it is deleted. The console
		// never joins them back, so the rows are invisible yet still take
		// space (and skew raw per-channel aggregations). Drop them in the same
		// pass as the tables that do cascade.
		{"model_health", `DELETE FROM model_health WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.ModelHealth},
		{"probe_results", `DELETE FROM probe_results WHERE channel_id NOT IN (SELECT id FROM channels) OR task_id NOT IN (SELECT id FROM probe_tasks)`, &res.ProbeResults},
		{"keepalive_events", `DELETE FROM keepalive_events WHERE (credential_id != 0 AND credential_id NOT IN (SELECT id FROM credentials)) OR (site_id != 0 AND site_id NOT IN (SELECT id FROM sites)) OR (channel_id != 0 AND channel_id NOT IN (SELECT id FROM channels))`, &res.KeepaliveEvents},
		{"finance_snapshots", `DELETE FROM finance_snapshots WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.FinanceSnapshots},
		{"site_probe_external", `DELETE FROM site_probe_external WHERE site_id != 0 AND site_id NOT IN (SELECT id FROM sites)`, &res.SiteProbeExternal},
		{"site_probe_external_history", `DELETE FROM site_probe_external_history WHERE site_id != 0 AND site_id NOT IN (SELECT id FROM sites)`, &res.SiteProbeExternalHist},
		{"team_requests", `DELETE FROM team_requests WHERE user_id NOT IN (SELECT id FROM team_users) OR (key_id != 0 AND key_id NOT IN (SELECT id FROM downstream_keys))`, &res.TeamRequests},
		{"route_members", `DELETE FROM route_members WHERE route_id NOT IN (SELECT id FROM routes) OR channel_id NOT IN (SELECT id FROM channels)`, &res.RouteMembers},
		// Learned output ceilings, long-output acceptance verdicts and the
		// discovery shrink counter are keyed by channel/member id and never
		// cascade with the row they describe. Bulk delete paths (site delete,
		// exchange import, model-alias rewrite) drop routes and members with
		// plain SQL and never reach the admin handlers that purge these, so the
		// rows outlive what they describe. That matters beyond wasted space:
		// SQLite reuses the highest free rowid, so a new channel can inherit a
		// deleted channel's cap and a new member can inherit a verdict that
		// says it was already acceptance-checked. These jobs run after
		// route_members above so a member removed in this same pass takes its
		// verdict with it.
		{"channel_output_caps", `DELETE FROM channel_output_caps WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.ChannelOutputCaps},
		{"member_output_acceptance", `DELETE FROM member_output_acceptance WHERE member_id NOT IN (SELECT id FROM route_members) OR channel_id NOT IN (SELECT id FROM channels)`, &res.MemberOutputAcceptance},
		{"discovery_shrink_streaks", `DELETE FROM discovery_shrink_streaks WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.ShrinkStreaks},
		{"proxy_logs", `DELETE FROM proxy_logs WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.ProxyLogs},
		// Deleting a channel can remove the surviving row of a request's
		// failover chain (the last attempt to land). The remaining attempts are
		// all marked merged-away, so the console — which lists only survivors —
		// silently drops the request and its merged_into pointers dangle. Promote
		// the highest-id remaining attempt back to survivor and re-point the rest.
		{"proxy_log_merge_repairs", `UPDATE proxy_logs
			SET merged_into = CASE
				WHEN id = (SELECT MAX(x.id) FROM proxy_logs x WHERE x.request_id = proxy_logs.request_id) THEN NULL
				ELSE (SELECT MAX(y.id) FROM proxy_logs y WHERE y.request_id = proxy_logs.request_id)
			END
			WHERE request_id <> ''
			  AND request_id IN (
				SELECT request_id FROM proxy_logs WHERE request_id <> ''
				GROUP BY request_id
				HAVING SUM(CASE WHEN merged_into IS NULL THEN 1 ELSE 0 END) <> 1
				UNION
				SELECT a.request_id FROM proxy_logs a
				WHERE a.request_id <> '' AND a.merged_into IS NOT NULL
				  AND NOT EXISTS (SELECT 1 FROM proxy_logs t WHERE t.id = a.merged_into)
			  )`, &res.ProxyLogMergeRepairs},
		// The repair above rescues a request whose surviving attempt was on
		// the deleted channel, but the row it promotes is the last attempt that
		// failed — so a request that was actually delivered gets counted as an
		// outage for a channel that has nothing to do with it. usage_records is
		// the billing ledger and survives the deletion (see the note below), so
		// it can still say how the request ended: delivered, and by a channel
		// other than the one this row names. Flag the promoted row instead of
		// rewriting its attempt data — its own status, latency and tokens stay
		// true — and let the health predicates skip 'delivered_elsewhere' the
		// same way they skip client-canceled requests.
		{"proxy_log_delivery_recoveries", `UPDATE proxy_logs
			SET completion_outcome = 'delivered_elsewhere'
			WHERE merged_into IS NULL
			  AND status >= 400
			  AND request_id <> ''
			  AND COALESCE(completion_outcome, '') NOT IN ('delivered_elsewhere', 'canceled')
			  AND EXISTS (SELECT 1 FROM usage_records u
						  WHERE u.request_id = proxy_logs.request_id
							AND u.status >= 200 AND u.status < 300
							AND COALESCE(u.completion_outcome, '') <> 'failed'
							AND COALESCE(u.channel_id, 0) <> COALESCE(proxy_logs.channel_id, 0))`, &res.ProxyLogDeliveryRecoveries},
		// Captured bodies are keyed by log_id. When a channel is deleted GC
		// drops that channel's proxy_logs rows (just above), but the bodies
		// stayed until their own retention cutoff — invisible to every
		// console view yet still holding request/response payloads. Drop
		// bodies whose log row is gone; log_id = 0 is a pre-routing capture
		// that never had a log row and is left to the time-based prune.
		{"proxy_log_bodies", `DELETE FROM proxy_log_bodies WHERE log_id <> 0 AND log_id NOT IN (SELECT id FROM proxy_logs)`, &res.ProxyLogBodies},
		{"discovered_models", `DELETE FROM discovered_models WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.Discovered},
		{"checkin_logs", `DELETE FROM checkin_logs WHERE credential_id NOT IN (SELECT id FROM credentials)`, &res.CheckinLogs},
		// usage_records is the billing ledger and is deliberately NOT pruned
		// here. Deleting a channel or a downstream key must not rewrite
		// history: cost totals and spend reports stay accurate after a key is
		// rotated out, while per-key views simply ignore ids that no longer
		// resolve (they never JOIN the key table). Dropping these rows used to
		// make a deleted key's past spend vanish from the billing summary even
		// though its proxy_logs rows survived.
		{"balance_history", `DELETE FROM balance_history WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.BalanceHistory},
		{"decision_snapshots", `DELETE FROM decision_snapshots WHERE route_id NOT IN (SELECT id FROM routes)`, &res.DecisionSnaps},
		{"channel_health_history", `DELETE FROM channel_health_history WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.HealthHistory},
		// Config-state verdicts recorded while a channel was disabled/deleted are
		// not outages; older builds wrote them as failed probes. Drop the legacy
		// rows so they stop showing up in per-channel history and diagnostics.
		{"channel_health_false_failures", `DELETE FROM channel_health_history WHERE verdict IN ('channel_disabled', 'channel_not_found')`, &res.HealthFalseFailures},
		{"channel_model_blocks", `DELETE FROM channel_model_blocks WHERE channel_id NOT IN (SELECT id FROM channels)`, &res.ModelBlocks},
		{"redemption_codes", `DELETE FROM redemption_codes WHERE redeemed_by_key_id != 0 AND redeemed_by_key_id NOT IN (SELECT id FROM downstream_keys)`, &res.Redemptions},
		{"error_passthrough_rules", `DELETE FROM error_passthrough_rules WHERE channel_id != 0 AND channel_id NOT IN (SELECT id FROM channels)`, &res.ErrorRules},
		// Probe samples first: they point at a run, and a sample whose round is
		// gone can neither be shown nor attributed.
		{"site_probe_samples", `DELETE FROM site_probe_samples WHERE run_id NOT IN (SELECT id FROM site_probe_runs) OR site_id NOT IN (SELECT id FROM sites)`, &res.SiteProbeSamples},
		{"site_probe_runs", `DELETE FROM site_probe_runs WHERE site_id NOT IN (SELECT id FROM sites)`, &res.SiteProbeRuns},
	}
	for _, j := range jobs {
		result, err := tx.Exec(j.sql)
		if err != nil {
			return nil, fmt.Errorf("gc %s: %w", j.name, err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("gc %s rows: %w", j.name, err)
		}
		*j.field = n
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("gc commit: %w", err)
	}
	// Rewrite legacy uncompressed decision snapshots before the freelist check
	// so the pages they free are reclaimed by the same VACUUM pass. A failure
	// here is reported but does not abort the rest of the GC result.
	if compressed, err := db.CompressLegacyDecisionSnapshots(); err != nil {
		return nil, fmt.Errorf("gc compress decision snapshots: %w", err)
	} else {
		res.DecisionSnapsCompressed = compressed
	}
	// Project legacy full-channel snapshots onto the slim shape; runs after
	// compression so the rewritten rows are compacted in the same pass.
	if slimmed, err := db.SlimLegacyDecisionSnapshots(); err != nil {
		return nil, fmt.Errorf("gc slim decision snapshots: %w", err)
	} else {
		res.DecisionSnapsSlimmed = slimmed
	}
	// Retire pending removals that have already flapped past the suppress
	// threshold; fresh quakes are recorded as ignored directly elsewhere.
	if ignored, err := db.IgnoreFlappingModelChanges(); err != nil {
		return nil, fmt.Errorf("gc ignore flapping model changes: %w", err)
	} else {
		res.ModelChangesIgnored = ignored
	}
	now := time.Now().UTC()
	if expired, err := db.PruneExpiredPriceQuotes(now); err != nil {
		return nil, fmt.Errorf("gc prune expired price quotes: %w", err)
	} else {
		res.ExpiredPriceQuotes = expired
	}
	if stale, err := db.PruneSiteAnnouncements(now.Add(-siteAnnouncementRetention)); err != nil {
		return nil, fmt.Errorf("gc prune stale site announcements: %w", err)
	} else {
		res.StaleSiteAnnouncements = stale
	}
	// Orphan announcements/quotes whose site was deleted run after the
	// time-based prunes above so a row that is both stale and orphaned is
	// counted once (as stale), keeping the reported numbers additive.
	if n, err := db.execRows(`DELETE FROM site_announcements WHERE site_id NOT IN (SELECT id FROM sites)`); err != nil {
		return nil, fmt.Errorf("gc orphan site announcements: %w", err)
	} else {
		res.OrphanSiteAnnouncements = n
	}
	if n, err := db.execRows(`DELETE FROM price_quotes WHERE site_id != 0 AND site_id NOT IN (SELECT id FROM sites)`); err != nil {
		return nil, fmt.Errorf("gc orphan price quotes: %w", err)
	} else {
		res.OrphanPriceQuotes = n
	}

	// VACUUM cannot run inside a transaction; the cleanup above is already
	// committed, so check the freelist and compact when worthwhile.
	res.PageSize = db.pageSize()
	res.FreelistPages = db.freelistPages()
	if res.FreelistPages >= vacuumFreeListPages {
		if _, err := db.Exec(`VACUUM`); err != nil {
			return nil, fmt.Errorf("gc vacuum: %w", err)
		}
		after := db.freelistPages()
		res.Vacuumed = true
		res.VacuumFreedBytes = (res.FreelistPages - after) * res.PageSize
		if res.VacuumFreedBytes < 0 {
			res.VacuumFreedBytes = 0
		}
		res.FreelistPages = after
	}
	return res, nil
}

func (db *DB) pageSize() int64 {
	var size int64
	_ = db.QueryRow(`PRAGMA page_size`).Scan(&size)
	if size <= 0 {
		size = 4096
	}
	return size
}

func (db *DB) freelistPages() int64 {
	var pages int64
	_ = db.QueryRow(`PRAGMA freelist_count`).Scan(&pages)
	return pages
}
