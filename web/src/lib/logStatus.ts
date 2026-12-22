/**
 * A 2xx response can still be a failed delivery: a stream that broke after
 * bytes went out (completion_outcome = "failed", status 200). Keep the badge,
 * row tint and failed counters aligned with the API's "failed" filter
 * (GET /admin/proxy-logs?status=failed) instead of checking status >= 400
 * alone, otherwise the worst failures look like green successes.
 */
export function isFailedLog(log: { status: number; completion_outcome?: string | null }): boolean {
  return log.status >= 400 || log.completion_outcome === "failed";
}
