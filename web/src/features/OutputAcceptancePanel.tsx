import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { RefreshCw } from "lucide-react";
import { useState } from "react";
import { api } from "../api/client";
import { Button, Panel } from "../components/ui";
import { useI18n } from "../i18n";
import { relativeTime } from "../lib/format";
import { useSession } from "../session";

const MAX_VISIBLE_FAILURES = 20;
const MAX_VISIBLE_VERDICTS = 50;

function channelLabel(channelId: number, channelName?: string) {
  return channelName ? `${channelName} (#${channelId})` : `channel #${channelId}`;
}

/**
 * Operator-only card for long-output acceptance. The background sweep writes a
 * verdict per route member after asking it for a long answer; a failure means
 * the member was cut short (or errored) before the budget. This card lists the
 * failing verdicts (or all verdicts on demand), shows the head of the pending
 * queue so a stuck member is named instead of just counted, and lets the
 * operator drop a verdict so the sweep picks the member up again.
 */
export function OutputAcceptancePanel() {
  const { client } = useSession();
  const { t } = useI18n();
  const service = api(client!);
  const queryClient = useQueryClient();
  const [notice, setNotice] = useState<{ tone: "ok" | "err"; text: string } | null>(null);
  const [showAll, setShowAll] = useState(false);

  const verdicts = useQuery({
    queryKey: ["output-acceptance", showAll ? "all" : "failed"],
    // Server-side filter + cap: with 1k+ members the full list is ~280KB and
    // was being re-fetched every 30s just to show the failing tail.
    queryFn: ({ signal }) =>
      service.outputAcceptance(
        showAll ? { limit: MAX_VISIBLE_VERDICTS } : { ok: false, limit: MAX_VISIBLE_FAILURES },
        signal,
      ),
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
  const pendingItems = data?.pending_items ?? [];
  const rows = data?.items ?? [];
  // "Everything passed" is only true when nobody is still waiting for a run.
  const allPassed = total > 0 && failed === 0 && pending === 0;

  return (
    <Panel
      className="cockpit-panel"
      title={t("acceptance.title")}
      lede={t("acceptance.lede")}
      actions={
        <>
          <Button
            variant="secondary"
            onClick={() => {
              setNotice(null);
              setShowAll((value) => !value);
            }}
            aria-pressed={showAll}
            title={showAll ? t("acceptance.onlyFailed") : t("acceptance.showAll")}
          >
            {showAll ? t("acceptance.onlyFailed") : t("acceptance.showAll")}
          </Button>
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
        </>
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
        <>
          <p className="muted small">{t("acceptance.pendingQueue", { count: pending })}</p>
          {pendingItems.length > 0 ? (
            <div className="channel-rate-limits-list">
              {pendingItems.map((item) => (
                <div key={item.member_id} className="channel-rate-limit-row">
                  <code>{item.model}</code>
                  <span className="muted small">
                    {channelLabel(item.channel_id, item.channel_name)} · member #{item.member_id}
                    {item.attempts > 0
                      ? ` · ${t("acceptance.pendingRetries", { attempts: item.attempts })}`
                      : ""}
                  </span>
                </div>
              ))}
            </div>
          ) : null}
        </>
      ) : null}
      {total === 0 && pending === 0 ? (
        <p className="muted small">{t("acceptance.empty")}</p>
      ) : rows.length === 0 ? (
        allPassed ? (
          <p className="muted small">{t("acceptance.allPassed")}</p>
        ) : null
      ) : (
        <>
          <p className="muted small">{t("acceptance.summary", { total, failed })}</p>
          <div className="channel-rate-limits-list">
            {rows.map((item) => (
              <div key={item.member_id} className="channel-rate-limit-row">
                <code>{item.model}</code>
                <span className="muted small">
                  {item.ok ? t("acceptance.statusPass") : t("acceptance.statusFail")} ·{" "}
                  {item.upstream_model} · {channelLabel(item.channel_id, item.channel_name)} ·
                  member #{item.member_id}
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
                  {!item.ok && item.next_retry_at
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
