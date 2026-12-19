import { describe, expect, it } from "vitest";
import type { DBGCResult, JobRun } from "../api/types";
import { formatJobSummary, gcDeletedTotal } from "./jobs";

describe("gcDeletedTotal", () => {
  it("sums every deletion counter, including fields added after the panel was written", () => {
    const result = {
      route_members: 1,
      proxy_logs: 2,
      proxy_log_bodies: 7,
      expired_price_quotes: 3,
      stale_site_announcements: 4,
      decision_snapshots_slimmed: 5,
      channel_health_false_failures: 6,
      // non-deletion / informational fields must not contribute
      freelist_pages: 99,
      page_size: 4096,
      vacuum_freed_bytes: 1000,
      vacuumed: true,
    } as unknown as DBGCResult;
    expect(gcDeletedTotal(result)).toBe(28);
  });

  it("ignores missing or non-numeric fields", () => {
    const result = { proxy_logs: 7 } as unknown as DBGCResult;
    expect(gcDeletedTotal(result)).toBe(7);
  });
});

describe("formatJobSummary for db_gc", () => {
  const t = (key: string, vars?: Record<string, string | number>) =>
    key === "ops.jobs.summary.gc" ? `清理 ${vars?.n} 行` : `修复 ${vars?.n} 条故障转移链路`;

  it("appends repaired failover chains when GC fixed any", () => {
    const summary = formatJobSummary(
      { job: "db_gc", summary: { proxy_logs: 2, proxy_log_merge_repairs: 3 } } as unknown as JobRun,
      t,
    );
    expect(summary).toBe("清理 2 行 · 修复 3 条故障转移链路");
  });

  it("leaves the summary unchanged when nothing needed repair", () => {
    const summary = formatJobSummary(
      { job: "db_gc", summary: { proxy_logs: 2 } } as unknown as JobRun,
      t,
    );
    expect(summary).toBe("清理 2 行");
  });
});
