import assert from "node:assert/strict";
import test from "node:test";
import { buildVariantComparison } from "../frontend/variant-comparison-data.js";
import { AD_LINK_CLICKS, TRACKED_VISITORS, trafficMetricLabel } from "../frontend/traffic-metrics.js";
import { reportingWindow } from "../frontend/reporting-period.js";

const dates = ["11/01/2026", "11/02/2026", "11/03/2026"];
const baseMetrics = [
  ["registrations", "Registrations"], ["attended", "Attended"], ["purchases", "Purchases"],
  ["total_purchases", "Total purchases (alt)"], ["fb_spend", "Spend"], ["fb_link_clicks", "Ad link clicks"],
].map(([key, label]) => ({ key, label, defaultFormat: key === "fb_spend" ? "currency" : "number" }));
const period = reportingWindow("custom", [new Date(2026, 10, 1), new Date(2026, 10, 3)], dates[2]);

function compare(rows, options = {}) {
  return buildVariantComparison({ rows, baseMetrics, period, ...options });
}
const metric = (report, id) => report.metrics.find(item => item.id === id);

test("a pair opened from Overview retains an explicitly selected C with no observations", () => {
  const rows = [{ date: dates[2], variants: { A: { registrations: 3 } } }];
  assert.equal(compare(rows).variants.some(arm => arm.id === "C"), false);
  const report = compare(rows, { includeVariants: ["C", "A"] });
  assert.ok(report.variants.some(arm => arm.id === "C"));
  assert.deepEqual([metric(report, "registrations").values.C.value, metric(report, "registrations").values.C.days], [null, 0]);
});

test("updates legacy traffic labels without renaming a custom card", () => {
  assert.equal(trafficMetricLabel("fb_link_clicks", "Reg. Page Visits"), AD_LINK_CLICKS);
  assert.equal(trafficMetricLabel("reg_page_visits", "Page Views"), TRACKED_VISITORS);
  assert.equal(trafficMetricLabel("fb_link_clicks", "Campaign traffic"), "Campaign traffic");
});

test("uses measured variant cells, weighted period rates, and equivalent purchase aliases", () => {
  const report = compare([
    { date: dates[0], registrations: 500, variants: { A: { registrations: 1, purchases: 1, fb_spend: 0, reg_page_visits: 10 }, B: { registrations: 0, purchases: 0 } } },
    { date: dates[1], registrations: 700, variants: { A: { registrations: 99, total_purchases: 9, reg_page_visits: null }, C: { registrations: 0, fb_spend: 0 } } },
    { date: dates[2], registrations: 50 },
  ]);
  assert.deepEqual(report.variants.map(v => v.id), ["A", "B", "C", "undetected"]);
  assert.equal(metric(report, "registrations").values.A.value, 100);
  assert.equal(metric(report, "registrations").values.A.days, 2);
  assert.equal(metric(report, "registrations").values.B.value, 0);
  assert.equal(metric(report, "registrations").values.undetected.value, null);
  assert.equal(report.metrics.filter(m => m.id === "total_purchases").length, 1);
  assert.equal(metric(report, "purchase-rate").values.A.value, 10);
  assert.equal(metric(report, "purchase-rate").values.A.numerator, 10);
  assert.equal(metric(report, "purchase-rate").values.A.denominator, 100);
  assert.equal(metric(report, "purchase-rate").values.B.value, null);
  assert.equal(metric(report, "purchase-rate").values.B.denominator, 0);
  assert.equal(metric(report, "purchase-rate").values.undetected.denominator, undefined);
  assert.equal(metric(report, "registration-rate").values.A.value, 10);
  assert.equal(metric(report, "registration-rate").values.A.days, 1);
  assert.equal(metric(report, "registration-rate").values.A.numerator, 1);
  assert.equal(metric(report, "registration-rate").values.A.denominator, 10);
  assert.equal(metric(report, "fb_spend").values.A.value, 0);
  assert.equal(metric(report, "fb_spend").values.B.value, null);
});

test("retains exact coverage for partial values on different days", () => {
  const report = compare([
    { date: dates[0], variants: { A: { fb_spend: 10 }, B: { fb_spend: null } } },
    { date: dates[1], variants: { A: { fb_spend: null }, B: { fb_spend: 12 } } },
  ]);
  const spend = metric(report, "fb_spend").values;
  assert.equal(spend.A.days, 1);
  assert.equal(spend.B.days, 1);
  assert.notEqual(spend.A.coverageKey, spend.B.coverageKey);
  assert.equal(report.expectedDays, 3);
  assert.equal(report.variants.some(v => v.id === "C"), false);
});

test("handles noncontiguous selected dates and the Pacific day of a split start", () => {
  const rows = dates.map((date, i) => ({ date, variants: { A: { purchases: i + 1 } } }));
  const report = compare(rows, {
    selectedDates: new Set([dates[0], dates[2]]),
    testStart: "2026-11-03T01:00:00Z", // Nov 2 locally, after the LA DST transition.
  });
  assert.equal(report.testStartLabel, "Nov 2, 2026");
  assert.equal(report.expectedDays, 1);
  assert.equal(report.excludedBeforeStart, 1);
  assert.equal(metric(report, "total_purchases").values.A.value, 3);
  const none = compare(rows, { testStart: "2026-11-04" });
  assert.equal(none.expectedDays, 0);
  assert.equal(none.excludedBeforeStart, 3);
  assert.equal(metric(none, "total_purchases").values.A.value, null);
});

test("requires measured raw fields and intermediate values for nested custom formulas", () => {
  const customs = [
    { id: 1, name: "Margin", format: "currency", formula: "purchases - fb_spend" },
    { id: 2, name: "Relative margin", format: "percent", formula: "Margin / registrations * 100" },
  ];
  // The existing formula engine inserts zero for missing raw inputs.
  const evaluateCustoms = (_defs, bucket) => {
    const margin = (bucket.purchases || 0) - (bucket.fb_spend || 0);
    return { Margin: margin, "Relative margin": bucket.registrations ? margin / bucket.registrations * 100 : null };
  };
  const report = compare([
    { date: dates[0], variants: { A: { purchases: 5, registrations: 10, fb_spend: 2 } } },
    { date: dates[1], variants: { A: { purchases: 9, registrations: 40, fb_spend: null } } },
    { date: dates[2], variants: { A: { purchases: 2, registrations: 0, fb_spend: 0 } } },
  ], { customs, evaluateCustoms });
  assert.equal(metric(report, "cm:1:avg").values.A.value, 2.5);
  assert.equal(metric(report, "cm:1:avg").values.A.days, 2);
  const nested = metric(report, "cm:2:avg");
  assert.equal(nested.format, "percent");
  assert.equal(nested.values.A.value, 30);
  assert.equal(nested.values.A.days, 1);
});
