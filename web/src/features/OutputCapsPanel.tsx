import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { RefreshCw } from "lucide-react";
import { useState } from "react";
import { api } from "../api/client";
import { Button, Panel } from "../components/ui";
import { useI18n } from "../i18n";
import { relativeTime } from "../lib/format";
import { useSession } from "../session";

/**
 * Operator-only card for learned silent-output ceilings. When an upstream
 * returns finish_reason=length well below the requested budget the gateway
 * records the ceiling and steers routing away from that channel for up to 24h.
 * The list endpoint existed but the console had no way to show or clear a
 * ceiling: a stale/wrong one could only be removed by editing SQLite over SSH,
 * so a channel stayed avoided even after its upstream raised the limit. This
 * card lists every ceiling with how often it was observed and lets the
 * operator forget it with one click.
 */
export function OutputCapsPanel() {
  const { client } = useSession();
  const { t } = useI18n();
  const service = api(client!);
  const queryClient = useQueryClient();
  const [notice, setNotice] = useState<{ tone: "ok" | "err"; text: string } | null>(null);

  const caps = useQuery({
    queryKey: ["channel-output-caps"],
    queryFn: ({ signal }) => service.channelOutputCaps(signal),
    refetchInterval: 60_000,
  });

  const forget = useMutation({
    mutationFn: (v: { channelId: number; model: string }) =>
      service.forgetChannelOutputCap(v.channelId, v.model),
    onSuccess: (_data, v) => {
      setNotice({
        tone: "ok",
        text: t("outputCaps.forgotten", { channel: v.channelId, model: v.model }),
      });
      void queryClient.invalidateQueries({ queryKey: ["channel-output-caps"] });
    },
    onError: (error) => {
      setNotice({
        tone: "err",
        text: t("outputCaps.forgetFailed", {
          error: (error as Error)?.message ?? String(error),
        }),
      });
    },
  });

  const items = caps.data?.items ?? [];

  return (
    <Panel
      className="cockpit-panel"
      title={t("outputCaps.title")}
      lede={t("outputCaps.lede")}
      actions={
        <Button
          variant="secondary"
          onClick={() => {
            setNotice(null);
            void caps.refetch();
          }}
          disabled={caps.isFetching}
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
      {items.length === 0 ? (
        <p className="muted small">{t("outputCaps.empty")}</p>
      ) : (
        <>
          <p className="muted small">{t("outputCaps.summary", { count: items.length })}</p>
          <div className="channel-rate-limits-list">
            {items.map((item) => (
              <div key={`${item.channel_id}:${item.model}`} className="channel-rate-limit-row">
                <code>{item.model}</code>
                <span className="muted small">
                  ·{" "}
                  {item.channel_name
                    ? `${item.channel_name} (#${item.channel_id})`
                    : `channel #${item.channel_id}`}{" "}
                  · {t("outputCaps.capTokens", { tokens: item.cap_tokens })}
                </span>
                <span className="muted small">
                  {item.source} · {t("outputCaps.observations", { count: item.observations })} ·{" "}
                  {t("outputCaps.lastSeen", { when: relativeTime(item.last_seen, t) })}
                </span>
                <Button
                  variant="secondary"
                  onClick={() => {
                    setNotice(null);
                    forget.mutate({ channelId: item.channel_id, model: item.model });
                  }}
                  disabled={forget.isPending}
                >
                  {t("outputCaps.forget")}
                </Button>
              </div>
            ))}
          </div>
        </>
      )}
    </Panel>
  );
}
