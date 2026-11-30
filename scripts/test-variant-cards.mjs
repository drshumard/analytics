import assert from "node:assert/strict";
import test from "node:test";
import { variantCardInsights } from "../frontend/variant-card-insights.js";
import { buildVariantComparison } from "../frontend/variant-comparison-data.js";
import { reportingWindow } from "../frontend/reporting-period.js";

const baseMetrics = ["registrations", "attended", "total_purchases"].map(
  (key) => ({ key, label: key }),
);
const period = reportingWindow(
  "custom",
  [new Date(2026, 10, 1), new Date(2026, 10, 3)],
  "11/03/2026",
);
const sample = (registrations, reg_page_visits, attended, purchases) => ({
  registrations,
  reg_page_visits,
  attended,
  purchases,
});
function makeReport(days) {
  return buildVariantComparison({
    rows: days.map((variants, index) => ({
      date: `11/0${index + 1}/2026`,
      variants,
    })),
    baseMetrics,
    period,
  });
}
function summary(report, ids, baseline = ids[0]) {
  return variantCardInsights(
    report,
    report.variants.filter((v) => ids.includes(v.id)),
    baseline,
  );
}
function rate(summary, id, variant) {
  return summary.rates
    .find((m) => m.id === id)
    .rows.find((row) => row.id === variant);
}

test("allocates measured visitor-days only among displayed variants and preserves C and undetected", () => {
  const report = makeReport([
    {
      A: sample(3, 6, 1, 0),
      B: sample(1, 1, 0, 0),
      C: sample(4, 8, 0, 0),
      undetected: sample(1, 2, 0, 0),
    },
  ]);
  const { allocation, rates } = summary(report, ["A", "C", "undetected"], "C");
  assert.equal(allocation.total, 16);
  assert.deepEqual(
    allocation.rows.map((r) => [r.label, r.share]),
    [
      ["Variant A", 37.5],
      ["Variant C", 50],
      ["Undetected", 12.5],
    ],
  );
  assert.deepEqual(
    rates.map((m) => m.id),
    ["registration-rate", "attendance-rate", "purchase-rate"],
  );
  assert.equal(summary(report, ["B"]).allocation.total, 1);
});

test("subtracts weighted rates from the selected baseline, including a measured zero", () => {
  const report = makeReport([
    { A: sample(1, 2, 1, 1), B: sample(0, 1, 0, 0) },
    { A: sample(9, 98, 1, 0), B: sample(0, 1, 0, 0) },
  ]);
  const cards = summary(report, ["A", "B"], "B");
  const measured = rate(cards, "registration-rate", "A");
  assert.equal(measured.cell.numerator, 10);
  assert.equal(measured.cell.denominator, 100);
  assert.equal(measured.gap, 10);
  assert.equal(rate(cards, "registration-rate", "B").comparison, "baseline");
  assert.equal(rate(cards, "attendance-rate", "A").comparison, "no-baseline");
  assert.equal(rate(cards, "purchase-rate", "A").cell.value, 10);
});

test("withholds total shares and point differences across mismatched dates, including different single-day samples", () => {
  const report = makeReport([
    { A: sample(2, 4, 1, 1), B: sample(1, null, 1, 1) },
    { A: sample(1, null, 1, 1), B: sample(2, 4, 1, 1) },
  ]);
  const cards = summary(report, ["A", "B"]);
  assert.equal(cards.expectedDays, 3);
  assert.equal(cards.allocation.state, "unmatched");
  assert.equal(cards.allocation.total, null);
  assert.equal(cards.allocation.rows[0].share, null);
  assert.equal(rate(cards, "registration-rate", "B").comparison, "unmatched");
  assert.equal(rate(cards, "registration-rate", "B").gap, null);
  assert.equal(rate(cards, "attendance-rate", "B").gap, 0);
});

test("distinguishes zero allocation, missing variants, and zero denominators", () => {
  const report = makeReport([{ A: sample(0, 0, 0, 0), B: sample(0, 0, 0, 0) }]);
  const cards = summary(report, ["A", "B"]);
  assert.equal(cards.allocation.state, "empty");
  assert.equal(cards.allocation.total, 0);
  assert.equal(cards.allocation.rows[0].share, null);
  assert.equal(rate(cards, "registration-rate", "B").comparison, "unavailable");
  assert.equal(rate(cards, "registration-rate", "B").cell.denominator, 0);
  const missing = summary(report, ["A", "undetected"]);
  assert.equal(missing.allocation.state, "missing");
  assert.equal(missing.allocation.total, null);
  assert.equal(
    rate(missing, "attendance-rate", "undetected").cell.denominator,
    undefined,
  );
});

test("falls back to registrations only if tracked visitor counts are wholly missing", () => {
  const report = makeReport([
    { A: sample(2, null, 1, 1), B: sample(1, null, 0, 0) },
  ]);
  const cards = summary(report, ["A", "B"]);
  assert.equal(cards.allocation.unit, "registrations");
  assert.equal(cards.allocation.total, 3);
  assert.equal(variantCardInsights(report, [], "A"), null);
});
