import { describe, expect, it } from "vitest";
import type { DBGCResult } from "../api/types";
import { gcDeletedTotal } from "./jobs";

describe("gcDeletedTotal", () => {
  it("sums every deletion counter, including fields added after the panel was written", () => {
    const result = {
      route_members: 1,
      proxy_logs: 2,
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
    expect(gcDeletedTotal(result)).toBe(21);
  });

  it("ignores missing or non-numeric fields", () => {
    const result = { proxy_logs: 7 } as unknown as DBGCResult;
    expect(gcDeletedTotal(result)).toBe(7);
  });
});
