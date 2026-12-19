import type { DBGCResult, JobRun } from "../api/types";

/** Numeric deletion counters reported by a GC pass, in `store.GCResult`. */
const GC_DELETION_FIELDS = [
  "route_members",
  "proxy_logs",
  "proxy_log_bodies",
  "discovered_models",
  "checkin_logs",
  "usage_records",
  "balance_history",
  "decision_snapshots",
  "decision_snapshots_compressed",
  "decision_snapshots_slimmed",
  "model_change_flapping_ignored",
  "expired_price_quotes",
  "stale_site_announcements",
  "channel_health_history",
  "channel_health_false_failures",
  "channel_model_blocks",
  "redemption_codes",
  "error_passthrough_rules",
  "site_probe_heartbeats",
  "route_request_outcomes",
  "site_probe_runs",
  "site_probe_samples",
] as const;

/**
 * Total rows deleted by a GC pass. GC keeps growing counters, and this is the
 * single place that knows the full list — the maintenance panel used to sum a
 * stale subset and under-report the total.
 */
export function gcDeletedTotal(result: DBGCResult): number {
  let total = 0;
  for (const field of GC_DELETION_FIELDS) {
    const value = (result as unknown as Record<string, unknown>)[field];
    if (typeof value === "number" && Number.isFinite(value)) total += value;
  }
  return total;
}

function num(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}

function fallbackSummary(summary: Record<string, unknown> | undefined): string {
  if (!summary) return "—";
  const parts = Object.entries(summary)
    .slice(0, 4)
    .map(([key, value]) => `${key}=${String(value)}`);
  return parts.length > 0 ? parts.join(" · ") : "—";
}

/**
 * A short, human-readable summary for a job run, tailored to each job's known
 * payload shape. Unknown jobs fall back to a compact key=value dump.
 */
export function formatJobSummary(
  run: JobRun,
  t: (key: string, vars?: Record<string, string | number>) => string,
): string {
  const summary = run.summary ?? {};
  switch (run.job) {
    case "db_gc": {
      const total = gcDeletedTotal(summary as unknown as DBGCResult);
      const repairs = num(summary.proxy_log_merge_repairs);
      const base = t("ops.jobs.summary.gc", { n: total });
      // Surface failover chains GC had to repair so a channel delete that broke
      // proxy_logs chains is not silent.
      return repairs > 0 ? `${base} · ${t("ops.jobs.summary.gcRepairs", { n: repairs })}` : base;
    }
    case "discovery_refresh":
      return t("ops.jobs.summary.discovery", {
        success: num(summary.success),
        failure: num(summary.failure),
        skipped: num(summary.skipped),
      });
    case "health_sweep":
      return t("ops.jobs.summary.health", {
        probed: num(summary.probed),
        operational: num(summary.operational),
        error: num(summary.error),
      });
    case "model_catalog_sync":
      return t("ops.jobs.summary.catalog", {
        matched: num(summary.matched),
        prices: num(summary.prices),
      });
    case "site_probe":
      return t("ops.jobs.summary.site", {
        collected: num(summary.collected),
        failed: num(summary.failed),
      });
    case "backup_create":
      return typeof summary.name === "string" && summary.name
        ? t("ops.jobs.summary.backup", { name: summary.name })
        : "—";
    default:
      return fallbackSummary(summary);
  }
}

const KNOWN_JOBS = [
  "db_gc",
  "discovery_refresh",
  "health_sweep",
  "site_probe",
  "balance_sweep",
  "model_catalog_sync",
  "backup_create",
] as const;

export function jobLabel(job: string, t: (key: string) => string): string {
  if ((KNOWN_JOBS as readonly string[]).includes(job)) {
    return t(`ops.jobs.name.${job}`);
  }
  return job;
}
