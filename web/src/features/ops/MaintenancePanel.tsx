import { useQuery } from "@tanstack/react-query";
import { api } from "../../api/client";
import { useAdminMutation } from "../../hooks/useAdminMutation";
import { useI18n } from "../../i18n";
import { useSession } from "../../session";
import { Button, InfoTip, formatBytes } from "../../components/ui";
import { gcDeletedTotal } from "../../lib/jobs";

export // Database maintenance: scheduled orphan GC + VACUUM (cron) and a manual
// run button with the last pass summary.
function MaintenancePanel() {
  const { client } = useSession();
  const service = api(client!);
  const { t } = useI18n();
  const last = useQuery({
    queryKey: ["db-gc-last"],
    queryFn: ({ signal }) => service.lastDBGC(signal),
    refetchInterval: 60_000,
  });
  const run = useAdminMutation({
    mutationFn: () => service.runDBGC(),
    invalidateKeys: [["db-gc-last"]],
  });
  const res = last.data?.result;
  const total = res ? gcDeletedTotal(res) : 0;
  return (
    <section className="panel runtime-section runtime-tool-maintenance" id="runtime-db-maintenance">
      <div className="panel-header">
        <strong>{t("ops.maintenance.title")}</strong>
        <InfoTip label={t("ops.maintenance.hint")} />
        <span className="flex-spacer" />
        <Button variant="secondary" disabled={run.isPending} onClick={() => run.mutate()}>
          {run.isPending ? t("common.working") : t("ops.maintenance.run")}
        </Button>
      </div>
      <p className="muted panel-lede">{t("ops.maintenance.lede")}</p>
      {run.data ? (
        <p className="maintenance-result">
          {t("ops.maintenance.result", {
            total: gcDeletedTotal(run.data),
            vacuumed: run.data.vacuumed
              ? t("ops.maintenance.vacuumed", {
                  bytes: formatBytes(run.data.vacuum_freed_bytes),
                })
              : t("ops.maintenance.noVacuum"),
          })}
        </p>
      ) : res ? (
        <p className="muted panel-note">
          {t("ops.maintenance.lastRun", {
            total,
            at: last.data?.ran_at ? new Date(last.data.ran_at).toLocaleString() : "—",
          })}
        </p>
      ) : null}
    </section>
  );
}
