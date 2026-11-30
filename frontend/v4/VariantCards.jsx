import { useId, useState } from "react";
import {
  ChartPie,
  ShoppingBag,
  UserRoundCheck,
  UserRoundPlus,
} from "lucide-react";
import { Card, CardContent, CardHeader } from "@/components/ui/card";
import { variantCardInsights } from "../variant-card-insights.js";
import "./variant-cards.css";

const number = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
function percent(value) {
  return Number.isFinite(value) ? number.format(value) + "%" : "—";
}
function gapText(gap) {
  if (gap === 0) return "0 pp";
  const magnitude = Math.abs(gap);
  return (
    (gap > 0 ? "+" : "−") +
    (magnitude < 0.01 ? "<0.01" : number.format(magnitude)) +
    " pp"
  );
}
function coverage(cell, expectedDays) {
  if (!cell?.days || cell.days >= expectedDays) return "";
  return `${cell.days}/${expectedDays} days`;
}
function VariantLabel({ row }) {
  return (
    <span className="vc-label">
      <i className="vc-marker" data-arm={row.id} aria-hidden="true" />
      {row.label}
    </span>
  );
}

function AllocationCard({ summary, expected }) {
  const heading = useId();
  const { total, rows, state, unit } = summary;
  const note = {
    missing: "Missing counts for displayed variants",
    unmatched: "Shares require matching reporting dates",
    empty: "No " + unit + " reported",
    measured: "Across displayed variants",
  }[state];
  return (
    <Card className="vc-card" role="region" aria-labelledby={heading}>
      <CardHeader className="vc-head">
        <h3 id={heading}>
          {summary.title}
          <ChartPie size={16} aria-hidden="true" />
        </h3>
        <div className="vc-head-number">
          {total == null ? "—" : number.format(total)} <small>{unit}</small>
        </div>
        <p>{note}</p>
      </CardHeader>
      <CardContent className="vc-body">
        {state === "measured" && (
          <div className="vc-split" aria-hidden="true">
            {rows
              .filter((r) => r.share > 0)
              .map((row) => (
                <span
                  key={row.id}
                  data-arm={row.id}
                  style={{ width: row.share + "%" }}
                />
              ))}
          </div>
        )}
        <ul className="vc-lines">
          {rows.map((row) => {
            const days = coverage(row.cell, expected);
            return (
              <li key={row.id}>
                <div className="vc-line-top">
                  <VariantLabel row={row} />
                  <span className="vc-amount">
                    {Number.isFinite(row.cell?.value)
                      ? number.format(row.cell.value)
                      : "No data"}
                  </span>
                  {row.share !== null && <strong>{percent(row.share)}</strong>}
                </div>
                {days && <small className="vc-detail">{days}</small>}
              </li>
            );
          })}
        </ul>
      </CardContent>
    </Card>
  );
}

function RateCard({ metric, reference, expected }) {
  const heading = useId();
  const Icon = {
    "registration-rate": UserRoundPlus,
    "attendance-rate": UserRoundCheck,
    "purchase-rate": ShoppingBag,
  }[metric.id];
  const baseline = metric.rows.find((row) => row.id === reference.id);
  const other = metric.rows.find((row) => row.comparison === "measured");
  const peak = Math.max(0, ...metric.rows.map((row) => row.cell?.value || 0));
  const unit = 10 ** Math.floor(Math.log10(peak || 1));
  const max = unit * [1, 2, 5, 10].find((step) => step * unit >= peak);
  return (
    <Card className="vc-card" role="region" aria-labelledby={heading}>
      <CardHeader className="vc-head">
        <h3 id={heading}>
          {metric.title}
          <Icon size={16} aria-hidden="true" />
        </h3>
        <div className="vc-head-number">
          {other ? gapText(other.gap) : percent(baseline?.cell?.value)}
        </div>
        <p>
          {other
            ? `${other.label} vs. ${reference.label} · percentage points`
            : `${reference.label} baseline rate`}
        </p>
      </CardHeader>
      <CardContent className="vc-body">
        <p className="vc-basis">
          <span>{metric.basis}</span>
          {peak > 0 && (
            <span aria-label={`Bar scale from zero to ${percent(max)}`}>
              0–{percent(max)}
            </span>
          )}
        </p>
        <ul className="vc-lines">
          {metric.rows.map((row) => {
            const { cell, comparison } = row;
            const measured = Number.isFinite(cell?.value);
            const days = coverage(cell, expected);
            const basis = cell?.days
              ? `${number.format(cell.numerator)} / ${number.format(cell.denominator)}`
              : "No data";
            const status = !measured
              ? cell?.denominator === 0
                ? metric.zeroBase
                : ""
              : comparison === "unmatched"
                ? "Dates differ"
                : comparison === "no-baseline"
                  ? "Baseline unavailable"
                  : comparison === "measured" && row.id !== other?.id
                    ? gapText(row.gap) + " vs. baseline"
                    : "";
            return (
              <li key={row.id}>
                <div className="vc-line-top">
                  <VariantLabel row={row} />
                  <span className="vc-amount">{basis}</span>
                  <strong>{percent(cell?.value)}</strong>
                </div>
                {measured && (
                  <div className="vc-rate-track" aria-hidden="true">
                    <i
                      data-arm={row.id}
                      style={{ width: (cell.value / max) * 100 + "%" }}
                    />
                  </div>
                )}
                {(status || days) && (
                  <small className="vc-detail">
                    {[status, days].filter(Boolean).join(" · ")}
                  </small>
                )}
              </li>
            );
          })}
        </ul>
      </CardContent>
    </Card>
  );
}

const shortNames = {
  allocation: "Split",
  "registration-rate": "Signups",
  "attendance-rate": "Attendance",
  "purchase-rate": "Purchases",
};

export function VariantCards({ data, variants, baselineId }) {
  const radioGroup = useId();
  const [selected, setSelected] = useState("allocation");
  const insights = variantCardInsights(data, variants, baselineId);
  if (!insights) return null;
  const cards = [
    ...(insights.allocation
      ? [
          {
            id: "allocation",
            content: (
              <AllocationCard
                summary={insights.allocation}
                expected={insights.expectedDays}
              />
            ),
          },
        ]
      : []),
    ...insights.rates.map((metric) => ({
      id: metric.id,
      content: (
        <RateCard
          metric={metric}
          reference={insights.reference}
          expected={insights.expectedDays}
        />
      ),
    })),
  ];
  const current = cards.some((card) => card.id === selected)
    ? selected
    : cards[0]?.id;
  return (
    <div
      className="variant-cards"
      role="group"
      aria-label="Variant comparison highlights"
    >
      {cards.length > 1 && (
        <fieldset className="vc-mobile-picker">
          <legend className="sr-only">Comparison highlight</legend>
          {cards.map(({ id }) => (
            <label key={id}>
              <input
                className="sr-only"
                type="radio"
                name={radioGroup}
                value={id}
                checked={current === id}
                onChange={() => setSelected(id)}
              />
              <span>{shortNames[id]}</span>
            </label>
          ))}
        </fieldset>
      )}
      {cards.map(({ id, content }) => (
        <div key={id} className="vc-panel" data-active={id === current}>
          {content}
        </div>
      ))}
    </div>
  );
}
export default VariantCards;
