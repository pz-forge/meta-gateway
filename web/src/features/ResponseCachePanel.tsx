import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Database, Trash2 } from "lucide-react";
import { useState } from "react";
import { api } from "../api/client";
import { Button, Panel } from "../components/ui";
import { useI18n } from "../i18n";
import { formatTokens } from "../lib/format";
import { useSession } from "../session";
import "./responseCache.css";

/**
 * Operator-only card for the exact-match response cache
 * (RELAY_RESPONSE_CACHE_SECONDS). It reads the in-memory hit/miss counters and
 * the estimated tokens saved by replaying from cache, and lets the operator
 * flush entries after an upstream or price change without reaching for curl.
 */
export function ResponseCachePanel() {
  const { client } = useSession();
  const { t } = useI18n();
  const service = api(client!);
  const queryClient = useQueryClient();
  const [notice, setNotice] = useState<{ tone: "ok" | "err"; text: string } | null>(null);

  const stats = useQuery({
    queryKey: ["response-cache-stats"],
    queryFn: ({ signal }) => service.responseCacheStats(signal),
    refetchInterval: 15_000,
  });

  const clear = useMutation({
    mutationFn: () => service.clearResponseCache(),
    onSuccess: (data) => {
      setNotice({ tone: "ok", text: t("cache.cleared", { count: data.cleared }) });
      void queryClient.invalidateQueries({ queryKey: ["response-cache-stats"] });
    },
    onError: (error) => {
      setNotice({ tone: "err", text: (error as Error)?.message ?? String(error) });
    },
  });

  const data = stats.data;
  const enabled = data?.enabled ?? false;
  const percent = data ? (data.hit_rate * 100).toFixed(1) : "0.0";

  return (
    <Panel
      className="cockpit-panel response-cache-panel"
      title={t("cache.title")}
      lede={t("cache.lede")}
      actions={
        <Button
          variant="secondary"
          onClick={() => {
            setNotice(null);
            clear.mutate();
          }}
          disabled={!enabled || clear.isPending}
          title={!enabled ? t("cache.disabled") : undefined}
        >
          <Trash2 size={13} /> {clear.isPending ? t("cache.clearing") : t("cache.clear")}
        </Button>
      }
    >
      {notice ? (
        <p
          className={notice.tone === "ok" ? "response-cache-notice" : "response-cache-notice error"}
        >
          {notice.text}
        </p>
      ) : null}
      {data && !enabled ? (
        <p className="muted">{t("cache.disabled")}</p>
      ) : (
        <div className="response-cache-grid">
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {percent}
              <span className="response-cache-unit">%</span>
            </span>
            <span className="response-cache-label">
              <Database size={12} /> {t("cache.hitRate")}
            </span>
            <span className="response-cache-hint">
              {t("cache.hitBreakdown", {
                hits: data?.hits ?? 0,
                misses: data?.misses ?? 0,
              })}
            </span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">{data?.coalesced ?? 0}</span>
            <span className="response-cache-label">{t("cache.coalesced")}</span>
            <span className="response-cache-hint">{t("cache.coalescedHint")}</span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {formatTokens(data?.saved_total_tokens ?? 0)}
            </span>
            <span className="response-cache-label">{t("cache.savedTokens")}</span>
            <span className="response-cache-hint">{t("cache.savedHint")}</span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {data?.entries ?? 0}
              <span className="response-cache-unit"> / {data?.max_entries ?? 0}</span>
            </span>
            <span className="response-cache-label">{t("cache.entries")}</span>
            <span className="response-cache-hint">{t("cache.entriesHint")}</span>
            <span className="response-cache-hint">
              {t("cache.memoryHint", {
                kb: Math.round((data?.bytes ?? 0) / 1024),
                cap: Math.round((data?.max_body_bytes ?? 0) / 1024),
              })}
            </span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">{data?.skipped_total ?? 0}</span>
            <span className="response-cache-label">{t("cache.skipped")}</span>
            <span className="response-cache-hint">
              {t("cache.skippedBreakdown", {
                sampling: data?.skipped_sampling ?? 0,
                noStore: data?.skipped_no_store ?? 0,
                path: data?.skipped_path ?? 0,
                invalid: data?.skipped_invalid ?? 0,
              })}
            </span>
            <span className="response-cache-hint">
              {data?.allow_sampling ? t("cache.allowSamplingOn") : t("cache.allowSamplingOff")}
            </span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">{data?.unstored_total ?? 0}</span>
            <span className="response-cache-label">{t("cache.unstored")}</span>
            <span className="response-cache-hint">
              {t("cache.unstoredBreakdown", {
                error: data?.unstored_error ?? 0,
                status: data?.unstored_status ?? 0,
                overflow: data?.unstored_overflow ?? 0,
                canceled: data?.unstored_canceled ?? 0,
                incomplete: data?.unstored_incomplete ?? 0,
              })}
            </span>
            <span className="response-cache-hint">{t("cache.unstoredHint")}</span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">{data?.stored ?? 0}</span>
            <span className="response-cache-label">{t("cache.churn")}</span>
            <span className="response-cache-hint">
              {t("cache.churnBreakdown", {
                stored: data?.stored ?? 0,
                replaced: data?.replaced ?? 0,
                expired: data?.evicted_expired ?? 0,
                capacity: data?.evicted_capacity ?? 0,
                cleared: data?.cleared ?? 0,
              })}
            </span>
            <span className="response-cache-hint">{t("cache.churnHint")}</span>
          </div>
        </div>
      )}
    </Panel>
  );
}
