import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { RefreshCw } from "lucide-react";
import { useState } from "react";
import { api } from "../api/client";
import { Button, Panel } from "../components/ui";
import { useI18n } from "../i18n";
import { relativeTime } from "../lib/format";
import { useSession } from "../session";

const MAX_VISIBLE_FAILURES = 20;

/**
 * Operator-only card for long-output acceptance. The background sweep writes a
 * verdict per route member after asking it for a long answer; a failure means
 * the member was cut short (or errored) before the budget. Until now the sweep
 * was invisible from the console: the operator had to curl
 * /admin/output-acceptance to see why a member was being re-checked, and had
 * no way to force an immediate re-check after fixing the upstream. This card
 * lists the failing verdicts and lets the operator drop a verdict so the
 * sweep picks the member up again.
 */
export function OutputAcceptancePanel() {
  const { client } = useSession();
  const { t } = useI18n();
  const service = api(client!);
  const queryClient = useQueryClient();
  const [notice, setNotice] = useState<{ tone: "ok" | "err"; text: string } | null>(null);

  const verdicts = useQuery({
    queryKey: ["output-acceptance"],
    // Server-side filter + cap: with 1k+ members the full list is ~280KB and
    // was being re-fetched every 30s just to show the failing tail.
    queryFn: ({ signal }) =>
      service.outputAcceptance({ ok: false, limit: MAX_VISIBLE_FAILURES }, signal),
    refetchInterval: 30_000,
  });

  const recheck = useMutation({
    mutationFn: (memberId: number) => service.recheckOutputAcceptance(memberId),
    onSuccess: (_data, memberId) => {
      setNotice({ tone: "ok", text: t("acceptance.recheckQueued", { id: memberId }) });
      void queryClient.invalidateQueries({ queryKey: ["output-acceptance"] });
    },
    onError: (error) => {
      setNotice({
        tone: "err",
        text: t("acceptance.recheckFailed", {
          error: (error as Error)?.message ?? String(error),
        }),
      });
    },
  });

  const data = verdicts.data;
  const total = data?.count ?? 0;
  const failed = data?.failed ?? 0;
  const pending = data?.pending ?? 0;
  const failures = data?.items ?? [];

  return (
    <Panel
      className="cockpit-panel"
      title={t("acceptance.title")}
      lede={t("acceptance.lede")}
      actions={
        <Button
          variant="secondary"
          onClick={() => {
            setNotice(null);
            void verdicts.refetch();
          }}
          disabled={verdicts.isFetching}
          title={t("acceptance.refresh")}
        >
          <RefreshCw size={13} /> {t("acceptance.refresh")}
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
      {pending > 0 ? (
        <p className="muted small">{t("acceptance.pendingQueue", { count: pending })}</p>
      ) : null}
      {total === 0 ? (
        <p className="muted small">{t("acceptance.empty")}</p>
      ) : failures.length === 0 ? (
        <p className="muted small">{t("acceptance.allPassed")}</p>
      ) : (
        <>
          <p className="muted small">{t("acceptance.summary", { total, failed })}</p>
          <div className="channel-rate-limits-list">
            {failures.map((item) => (
              <div key={item.member_id} className="channel-rate-limit-row">
                <code>{item.model}</code>
                <span className="muted small">
                  → {item.upstream_model} ·{" "}
                  {item.channel_name
                    ? `${item.channel_name} (#${item.channel_id})`
                    : `channel #${item.channel_id}`}{" "}
                  · member #{item.member_id}
                </span>{" "}
                {item.detail ? (
                  <span className="muted small">
                    {t("acceptance.detail")}: {item.detail}
                  </span>
                ) : null}
                <span className="muted small">
                  {t("acceptance.progress", {
                    attempts: item.attempts,
                    when: relativeTime(item.checked_at, t),
                  })}
                  {item.next_retry_at
                    ? ` → ${item.next_retry_at.slice(0, 16).replace("T", " ")}`
                    : ""}
                </span>
                <Button
                  variant="secondary"
                  onClick={() => {
                    setNotice(null);
                    recheck.mutate(item.member_id);
                  }}
                  disabled={recheck.isPending}
                >
                  {t("acceptance.recheck")}
                </Button>
              </div>
            ))}
          </div>
        </>
      )}
    </Panel>
  );
}
