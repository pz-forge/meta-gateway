import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../../api/client";
import type { JobRun } from "../../api/types";
import {
  Button,
  DataTable,
  Empty,
  ErrorState,
  Loading,
  Panel,
  StatusBadge,
} from "../../components/ui";
import { useI18n } from "../../i18n";
import { relativeTime } from "../../lib/format";
import { formatJobSummary, jobLabel } from "../../lib/jobs";
import { useSession } from "../../session";

const KNOWN_JOBS = [
  "db_gc",
  "discovery_refresh",
  "health_sweep",
  "site_probe",
  "balance_sweep",
  "model_catalog_sync",
  "backup_create",
];

function JobRows({ runs }: { runs: JobRun[] }) {
  const { t } = useI18n();
  return (
    <DataTable
      headers={[
        t("common.name"),
        t("common.status"),
        t("ops.jobs.summaryHeader"),
        t("common.duration"),
        t("common.created"),
      ]}
      empty={runs.length === 0}
    >
      {runs.map((run) => (
        <tr key={run.id}>
          <td>
            <strong>{jobLabel(run.job, t)}</strong>
          </td>
          <td>
            <StatusBadge value={run.status} />
          </td>
          <td className="muted">
            {formatJobSummary(run, t)}
            {run.error ? <div className="error-text">{run.error}</div> : null}
          </td>
          <td>{t("common.ms", { n: run.duration_ms })}</td>
          <td title={new Date(run.started_at).toLocaleString()}>
            {relativeTime(run.started_at, t)}
          </td>
        </tr>
      ))}
    </DataTable>
  );
}

// Background job runs: latest row per job plus a filterable recent history.
// Backed by GET /admin/jobs (added in v4.24), which persists across restarts.
export function JobsPanel() {
  const { client } = useSession();
  const service = api(client!);
  const { t } = useI18n();
  const [job, setJob] = useState("");
  const [status, setStatus] = useState("");
  const { data, isPending, error, refetch, isFetching } = useQuery({
    queryKey: ["jobs", job, status],
    queryFn: ({ signal }) =>
      service.jobs({ job: job || undefined, status: status || undefined, limit: 50 }, signal),
    refetchInterval: 30_000,
  });

  const latest = data?.latest ?? [];
  const recent = data?.recent ?? [];

  return (
    <Panel
      title={t("ops.jobs.title")}
      lede={t("ops.jobs.lede")}
      actions={
        <>
          <select
            value={job}
            onChange={(e) => setJob(e.target.value)}
            aria-label={t("ops.jobs.jobFilter")}
          >
            <option value="">{t("ops.jobs.allJobs")}</option>
            {KNOWN_JOBS.map((name) => (
              <option key={name} value={name}>
                {t(`ops.jobs.name.${name}`)}
              </option>
            ))}
          </select>
          <select
            value={status}
            onChange={(e) => setStatus(e.target.value)}
            aria-label={t("ops.jobs.statusFilter")}
          >
            <option value="">{t("ops.jobs.allStatuses")}</option>
            <option value="ok">{t("status.ok")}</option>
            <option value="failed">{t("status.failed")}</option>
          </select>
          <Button variant="secondary" disabled={isFetching} onClick={() => refetch()}>
            {t("ops.jobs.refresh")}
          </Button>
        </>
      }
    >
      {error ? (
        <ErrorState error={error} retry={() => refetch()} />
      ) : isPending ? (
        <Loading />
      ) : latest.length === 0 && recent.length === 0 ? (
        <Empty>{t("ops.jobs.empty")}</Empty>
      ) : (
        <>
          <h4 className="section-label">{t("ops.jobs.latestTitle")}</h4>
          <JobRows runs={latest} />
          <h4 className="section-label">{t("ops.jobs.recentTitle")}</h4>
          <JobRows runs={recent} />
        </>
      )}
    </Panel>
  );
}
