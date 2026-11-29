import { useId } from "react";
import "./funnel-breakdown.css";

const eventCount = new Intl.NumberFormat("en-US");
const relativeVolume = new Intl.NumberFormat("en-US", { style: "percent", maximumFractionDigits: 1 });
const nonStageKeys = new Set(["fb_spend", "fb_link_clicks", "reg_page_visits", "purchases", "total_purchases"]);

function stageTotal(rows, key) {
  let total = 0;
  for (const row of rows) {
    // Both purchase keys have been used for the daily total. Count it once.
    const raw = key === "total_purchases" ? row.total_purchases ?? row.purchases : row[key];
    if (raw == null || raw === "" || !Number.isFinite(Number(raw))) return null;
    total += Number(raw);
  }
  return total;
}

export default function FunnelBreakdown({ rows = [], events = [] }) {
  const titleId = useId();
  const labels = new Map();
  for (const event of events) {
    const key = event.column_name;
    if (key && !nonStageKeys.has(key) && !key.startsWith("purchases_")) {
      labels.set(key, event.display_label || key.replaceAll("_", " "));
    }
  }
  labels.set("total_purchases", "Purchases");
  const stages = [...labels].map(([key, label]) => ({ key, label, count: stageTotal(rows, key) }));
  const largestCount = Math.max(0, ...stages.map(stage => stage.count ?? 0));
  const hasMissingCount = stages.some(stage => stage.count === null);

  return (
    <section className="funnel-breakdown" aria-labelledby={titleId}>
      <header>
        <h2 id={titleId}>Funnel breakdown</h2>
        <p>Totals for the selected days. A person can appear in several stages.</p>
      </header>
      {rows.length === 0 ? (
        <p className="funnel-breakdown-empty">No daily records in this selection.</p>
      ) : (
        <>
          <table className="funnel-breakdown-table" aria-labelledby={titleId}>
            <thead>
              <tr><th scope="col">Stage</th><th scope="col">Events</th><th scope="col">% of largest</th></tr>
            </thead>
            <tbody>
              {stages.map(({ key, label, count }) => {
                const share = largestCount > 0 && count !== null ? count / largestCount : null;
                return (
                  <tr key={key}>
                    <th scope="row">
                      <span className="funnel-breakdown-label">{label}</span>
                      <span className="funnel-breakdown-track" aria-hidden="true">
                        <span style={{ width: `${100 * (share ?? 0)}%` }} />
                      </span>
                    </th>
                    <td>{count === null ? "—" : eventCount.format(count)}</td>
                    <td>{share === null ? "—" : relativeVolume.format(share)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {hasMissingCount && <p className="funnel-breakdown-note">An event total is unavailable when a selected day has no recorded count.</p>}
        </>
      )}
    </section>
  );
}
