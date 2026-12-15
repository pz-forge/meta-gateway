import { useQuery } from "@tanstack/react-query";
import { api } from "../api/client";
import { Panel } from "../components/ui";
import { useI18n } from "../i18n";
import { useSession } from "../session";

/**
 * Operator-only card listing the busiest recent upstream models that still have
 * no catalog reference quote (even after exact/variant matching). Seeing them
 * here tells the operator which catalog entries to add so cost estimates cover
 * more of the traffic.
 */
export function CatalogUnmatchedPanel() {
  const { client } = useSession();
  const { t } = useI18n();
  const service = api(client!);
  const unmatched = useQuery({
    queryKey: ["catalog-unmatched-models"],
    queryFn: ({ signal }) => service.unmatchedCatalogModels(7, 10, signal),
    refetchInterval: 60_000,
  });
  const items = unmatched.data?.items ?? [];

  return (
    <Panel
      className="cockpit-panel"
      title={t("pricingUnmatched.title")}
      lede={t("pricingUnmatched.lede")}
    >
      {items.length === 0 ? (
        <p className="muted small">{t("pricingUnmatched.empty")}</p>
      ) : (
        <div className="channel-rate-limits-list">
          {items.map((item) => (
            <div key={item.model} className="channel-rate-limit-row">
              <code>{item.model}</code>
              {item.requested_models && item.requested_models.length > 0 ? (
                <span className="muted small">
                  {t("pricingUnmatched.requestedModels")}: {item.requested_models.join(" / ")}
                </span>
              ) : null}
              <span>
                {t("pricingUnmatched.requests")}: {item.requests}
              </span>
            </div>
          ))}
        </div>
      )}
    </Panel>
  );
}
