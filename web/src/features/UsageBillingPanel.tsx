import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Calculator } from "lucide-react";
import { useState } from "react";
import { api } from "../api/client";
import { Button, Panel } from "../components/ui";
import { useI18n } from "../i18n";
import { formatCost } from "../lib/format";
import { useSession } from "../session";
import "./responseCache.css";

/**
 * Operator-only card summarizing how much recent usage actually carries a
 * price. Buckets come from GET /admin/usage/billing-summary: settled (real
 * charges), estimated (backfilled from catalog reference quotes), unpriced
 * (still missing a price) and cached/coalesced replays (zero cost by design).
 * The button backfills historical unpriced rows from the model catalog; it is
 * idempotent and never touches already-settled records or balances.
 */
export function UsageBillingPanel() {
  const { client } = useSession();
  const { t } = useI18n();
  const service = api(client!);
  const queryClient = useQueryClient();
  const [notice, setNotice] = useState<{ tone: "ok" | "err"; text: string } | null>(null);

  const summary = useQuery({
    queryKey: ["usage-billing-summary"],
    queryFn: ({ signal }) => service.usageBillingSummary(7, signal),
    refetchInterval: 60_000,
  });

  const backfill = useMutation({
    mutationFn: () => service.backfillUsageEstimates(90),
    onSuccess: (data) => {
      setNotice({
        tone: "ok",
        text: t("billingCoverage.backfillDone", {
          matched: data.matched,
          unmatched: data.unmatched,
          cost: formatCost(data.estimated_cost),
        }),
      });
      for (const queryKey of [
        ["usage-billing-summary"],
        ["usage-summary"],
        ["usage-top-models"],
        ["proxy-logs"],
      ]) {
        void queryClient.invalidateQueries({ queryKey });
      }
    },
    onError: (error) => {
      setNotice({ tone: "err", text: (error as Error)?.message ?? String(error) });
    },
  });

  const rows = summary.data?.rows ?? [];
  const statusOf = (status: string) => rows.find((row) => row.billing_status === status);
  const totalRecords = rows.reduce((sum, row) => sum + row.records, 0);
  const settled = statusOf("settled");
  const estimated = statusOf("estimated");
  const unpriced = statusOf("unpriced");
  const cached = statusOf("cached");
  const coveredCost = (settled?.cost ?? 0) + (estimated?.cost ?? 0);

  const share = (records: number) =>
    totalRecords > 0 ? ((records / totalRecords) * 100).toFixed(1) : "0.0";

  return (
    <Panel
      className="cockpit-panel response-cache-panel"
      title={t("billingCoverage.title")}
      lede={t("billingCoverage.lede")}
      actions={
        <Button
          variant="secondary"
          onClick={() => {
            setNotice(null);
            backfill.mutate();
          }}
          disabled={backfill.isPending}
          title={t("billingCoverage.backfillHint")}
        >
          <Calculator size={13} />{" "}
          {backfill.isPending ? t("billingCoverage.backfilling") : t("billingCoverage.backfill")}
        </Button>
      }
    >
      {notice ? (
        <div className={`response-cache-notice ${notice.tone === "err" ? "is-err" : "is-ok"}`}>
          {notice.text}
        </div>
      ) : null}
      {totalRecords === 0 ? (
        <div className="response-cache-empty">{t("billingCoverage.empty")}</div>
      ) : (
        <div className="response-cache-grid">
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {settled?.records ?? 0}{" "}
              <small className="muted">{share(settled?.records ?? 0)}%</small>
            </span>
            <span className="response-cache-label">{t("billingCoverage.settled")}</span>
            <span className="response-cache-hint">{formatCost(settled?.cost ?? 0)}</span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {estimated?.records ?? 0}{" "}
              <small className="muted">{share(estimated?.records ?? 0)}%</small>
            </span>
            <span className="response-cache-label">{t("billingCoverage.estimated")}</span>
            <span className="response-cache-hint">{formatCost(estimated?.cost ?? 0)}</span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {unpriced?.records ?? 0}{" "}
              <small className="muted">{share(unpriced?.records ?? 0)}%</small>
            </span>
            <span className="response-cache-label">{t("billingCoverage.unpriced")}</span>
            <span className="response-cache-hint">
              {(unpriced?.records ?? 0) > 0
                ? t("billingCoverage.unpricedHint")
                : t("billingCoverage.allPriced")}
            </span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">
              {cached?.records ?? 0} <small className="muted">{share(cached?.records ?? 0)}%</small>
            </span>
            <span className="response-cache-label">{t("billingCoverage.cached")}</span>
            <span className="response-cache-hint">{t("billingCoverage.cachedHint")}</span>
          </div>
          <div className="response-cache-stat">
            <span className="response-cache-value">{formatCost(coveredCost)}</span>
            <span className="response-cache-label">{t("billingCoverage.coveredCost")}</span>
            <span className="response-cache-hint">{t("billingCoverage.coveredCostHint")}</span>
          </div>
        </div>
      )}
    </Panel>
  );
}
