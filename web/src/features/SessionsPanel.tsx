import { useEffect, useMemo, useState } from "react";
import { api } from "../api/client";
import type { ProxyLog, RateLimitSnapshot, SessionSummary } from "../api/types";
import { Button, ErrorState, Panel, formatDate } from "../components/ui";
import { useI18n } from "../i18n";
import { useSession } from "../session";

function formatTokens(n: number): string {
  if (!Number.isFinite(n)) return "0";
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k`;
  return String(n);
}

function chineseKey(key: string): string {
  const match = /^team:(\d+):key:(\d+):?(.*)$/.exec(key);
  if (match) {
    return `team ${match[1]} · key ${match[2]}${match[3] ? ` · ${match[3]}` : ""}`;
  }
  return key;
}

/** Conversation/thread-level view: rolls up proxy usage by session_key. */
export function SessionsPanel() {
  const { t } = useI18n();
  const { client } = useSession();
  const service = useMemo(() => api(client!), [client]);
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const limit = 25;
  const [items, setItems] = useState<SessionSummary[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<SessionSummary | null>(null);
  const [logs, setLogs] = useState<ProxyLog[]>([]);
  const [logsLoading, setLogsLoading] = useState(false);
  const [logsError, setLogsError] = useState<string | null>(null);
  const [captureMode, setCaptureMode] = useState<string>("off");
  const [captureMaxKB, setCaptureMaxKB] = useState<number>(0);
  const [captureDays, setCaptureDays] = useState<number>(0);

  useEffect(() => {
    if (!client) return;
    let alive = true;
    service
      .bodyCaptureConfig()
      .then((cfg) => {
        if (!alive) return;
        setCaptureMode(cfg.mode || "off");
        setCaptureMaxKB(Math.round((cfg.max_bytes || 0) / 1024));
        setCaptureDays(cfg.retention_days || 0);
      })
      .catch(() => {
        /* non-critical readout */
      });
    return () => {
      alive = false;
    };
  }, [client, service]);

  useEffect(() => {
    if (!client) return;
    let alive = true;
    setLoading(true);
    setError(null);
    service
      .sessions({ q: query.trim() || undefined, limit, offset })
      .then((res) => {
        if (!alive) return;
        setItems(res.items ?? []);
        setTotal(res.total ?? 0);
      })
      .catch((e) => {
        if (alive) setError(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [client, service, query, offset]);

  useEffect(() => {
    if (!client || !selected) return;
    let alive = true;
    setLogsLoading(true);
    setLogsError(null);
    service
      .proxyLogs({ session_key: selected.session_key, limit: 50 })
      .then((res) => {
        if (alive) setLogs(res ?? []);
      })
      .catch((e) => {
        if (alive) setLogsError(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (alive) setLogsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [client, service, selected]);

  const page = Math.floor(offset / limit) + 1;
  const pages = Math.max(1, Math.ceil(total / limit));

  return (
    <div className="sessions-panel">
      <div className="sessions-toolbar">
        <input
          type="search"
          className="input"
          placeholder={t("sessions.searchPlaceholder")}
          value={query}
          onChange={(e) => {
            setOffset(0);
            setQuery(e.target.value);
          }}
        />
        <span className="muted">
          {t("sessions.total")}: {total}
        </span>
      </div>
      <div className="sessions-capture-config">
        <span className="label">{t("bodyCapture.title")}</span>
        <code>{captureMode}</code>
        <span className="muted small">
          {t("bodyCapture.detail", { maxKB: captureMaxKB, days: captureDays })}
        </span>
      </div>
      {error ? <ErrorState error={error} /> : null}
      <Panel>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>{t("sessions.col.session")}</th>
                <th>{t("sessions.col.requests")}</th>
                <th>{t("sessions.col.tokens")}</th>
                <th>{t("sessions.col.cost")}</th>
                <th>{t("sessions.col.cache")}</th>
                <th>{t("sessions.col.range")}</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {items.map((item) => (
                <tr key={item.session_key}>
                  <td>
                    <code title={item.session_key}>{chineseKey(item.session_key)}</code>
                    {item.models.length ? (
                      <div className="muted small">{item.models.join(", ")}</div>
                    ) : null}
                  </td>
                  <td>
                    {item.request_count}
                    {item.error_count ? (
                      <span className="muted"> ({item.error_count} err)</span>
                    ) : null}
                  </td>
                  <td title={`${item.prompt_tokens} + ${item.completion_tokens}`}>
                    {formatTokens(item.total_tokens)}
                  </td>
                  <td>${item.cost.toFixed(4)}</td>
                  <td>{formatTokens(item.cache_read_tokens)}</td>
                  <td className="muted small">
                    {formatDate(item.first_at)}
                    <br />
                    {formatDate(item.last_at)}
                  </td>
                  <td>
                    <Button variant="quiet" onClick={() => setSelected(item)}>
                      {t("sessions.detail")}
                    </Button>
                  </td>
                </tr>
              ))}
              {!loading && items.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    {t("sessions.empty")}
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </div>
        <div className="sessions-pagination">
          <Button
            variant="secondary"
            disabled={offset <= 0}
            onClick={() => setOffset(Math.max(0, offset - limit))}
          >
            {t("sessions.prev")}
          </Button>
          <span className="muted">
            {page} / {pages}
          </span>
          <Button
            variant="secondary"
            disabled={offset + limit >= total}
            onClick={() => setOffset(offset + limit)}
          >
            {t("sessions.next")}
          </Button>
        </div>
      </Panel>
      {selected ? (
        <Panel>
          <div className="sessions-detail-head">
            <div>
              <strong>{t("sessions.detailTitle")}</strong> <code>{selected.session_key}</code>
            </div>
            <Button variant="quiet" onClick={() => setSelected(null)}>
              {t("sessions.close")}
            </Button>
          </div>
          {logsError ? <ErrorState error={logsError} /> : null}
          {logsLoading ? <span className="muted">{t("sessions.loading")}</span> : null}
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>{t("sessions.col.time")}</th>
                  <th>{t("sessions.col.model")}</th>
                  <th>{t("sessions.col.status")}</th>
                  <th>{t("sessions.col.tokens")}</th>
                  <th>{t("sessions.col.channel")}</th>
                  <th>{t("sessions.col.error")}</th>
                </tr>
              </thead>
              <tbody>
                {logs.map((log) => (
                  <tr key={log.id}>
                    <td className="muted small">{formatDate(log.created_at)}</td>
                    <td>{log.model}</td>
                    <td>{log.status}</td>
                    <td>{formatTokens(log.total_tokens ?? 0)}</td>
                    <td>{log.channel_id}</td>
                    <td className="muted small">{log.error_detail || log.error_brief || ""}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Panel>
      ) : null}
    </div>
  );
}

/** Last observed upstream rate-limit headers (observation only). */
export function RateLimitsPanel() {
  const { t } = useI18n();
  const { client } = useSession();
  const service = useMemo(() => api(client!), [client]);
  const [items, setItems] = useState<RateLimitSnapshot[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function load() {
    if (!client) return;
    setLoading(true);
    setError(null);
    try {
      const res = await service.rateLimits();
      setItems(res.items ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    void load();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client]);

  return (
    <div className="rate-limits-panel">
      <div className="sessions-toolbar">
        <span className="muted">{t("rateLimits.hint")}</span>
        <Button variant="secondary" onClick={() => void load()} disabled={loading}>
          {t("rateLimits.refresh")}
        </Button>
      </div>
      {error ? <ErrorState error={error} /> : null}
      <Panel>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>{t("rateLimits.col.channel")}</th>
                <th>{t("rateLimits.col.model")}</th>
                <th>{t("rateLimits.col.remainingRequests")}</th>
                <th>{t("rateLimits.col.resetRequests")}</th>
                <th>{t("rateLimits.col.remainingTokens")}</th>
                <th>{t("rateLimits.col.resetTokens")}</th>
                <th>{t("rateLimits.col.observedAt")}</th>
              </tr>
            </thead>
            <tbody>
              {items.map((item) => (
                <tr key={`${item.channel_id}-${item.model}`}>
                  <td>{item.channel_id}</td>
                  <td>{item.model}</td>
                  <td>{item.remaining_requests ?? "—"}</td>
                  <td>{item.reset_requests ?? "—"}</td>
                  <td>{item.remaining_tokens ?? "—"}</td>
                  <td>{item.reset_tokens ?? "—"}</td>
                  <td className="muted small">{formatDate(item.observed_at)}</td>
                </tr>
              ))}
              {!loading && items.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    {t("rateLimits.empty")}
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </div>
      </Panel>
    </div>
  );
}
