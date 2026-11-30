import test from "node:test";
import assert from "node:assert/strict";
import { overviewCatalog, overviewSelection, overviewSummaries, projectVariantRows } from "../frontend/overview-cards.js";
import { reportingWindow } from "../frontend/reporting-period.js";

const fields = ["fb_spend", "fb_link_clicks", "reg_page_visits", "registrations", "attended", "purchases", "total_purchases"];
const events = [{ column_name: "registrations" }, { column_name: "attended" }];
const customs = [
  { id: "rate", name: "Attendance rate", formula: "attended / registrations * 100", format: "percent" },
  { id: "basis", name: "Matched expense", formula: "fb_spend / purchases", format: "currency" },
  { id: "nested", name: "Cost after fee", formula: "Matched expense * 1.1", format: "currency" },
];
function catalog(extra = []) {
  const metrics = [...customs, ...extra];
  const columns = [...fields.map(key => ({ key, label: key, type: "base" })),
    ...metrics.map(cm => ({ key: "cm:" + cm.id, type: "custom", cm }))];
  return overviewCatalog(columns, metrics, fields);
}
const find = key => catalog().find(card => card.key === key);

test("paired Overview metrics use independent buckets, weighted rates and the actual prior window", () => {
  const rows = [
    { date: "11/30/2026", registrations: 100, variants: {
      A: { registrations: 3, attended: 2, fb_spend: 0, purchases: 0 },
      B: { registrations: 9, attended: 8, purchases: 4 },
    } },
    { date: "11/29/2026", variants: {
      A: { registrations: 7, attended: 1, fb_spend: 10 },
      B: { registrations: 1, attended: 0 },
    } },
  ];
  const projected = projectVariantRows(rows, ["A", "B"], fields);
  assert.strictEqual(projectVariantRows(rows, [], fields), rows);
  assert.equal(projected[0].registrations, 12);
  assert.equal(projected[0].total_purchases, 4);
  assert.equal(projected[0].fb_spend, null);
  const day = reportingWindow("custom", [new Date(2026, 10, 30), new Date(2026, 10, 30)], "11/30/2026");
  const [spend] = overviewSummaries([find("fb_spend")], projected, day, true, ["A", "B"]);
  assert.deepEqual(spend.variantValues, [
    { id: "A", value: 0, previous: 10, reportedCount: 1 },
    { id: "B", value: null, previous: null, reportedCount: 0 },
  ]);
  const range = reportingWindow("custom", [new Date(2026, 10, 29), new Date(2026, 10, 30)], "11/30/2026");
  const [rate] = overviewSummaries([find("cm:rate")], projected, range, true, ["A", "B"]);
  assert.deepEqual(rate.variantValues.map(arm => arm.value), [30, 80]);
});

test("workspace defaults use configured funnel events and honor empty or reordered personal choices", () => {
  const options = catalog();
  assert.deepEqual(overviewSelection(options, events).map(c => c.key), ["registrations", "attended", "total_purchases", "fb_spend"]);
  assert.deepEqual(overviewSelection(options, events, []).map(c => c.key), []);
  assert.deepEqual(overviewSelection(options, events, ["purchases", "cm:rate", "total_purchases", "deleted"]).map(c => c.key), ["total_purchases", "cm:rate"]);
  assert.deepEqual(overviewSelection(options, [], undefined).map(c => c.key), ["total_purchases", "fb_spend", "reg_page_visits"]);
});

test("raw fields and aliases distinguish missing or invalid observations from a measured zero", () => {
  const metric = find("total_purchases");
  for (const bad of [null, undefined, " ", true, Infinity]) assert.equal(metric.getValue({ purchases: bad }), null);
  assert.equal(metric.getValue({ total_purchases: 0, purchases: 6 }), 0);
  assert.equal(metric.aggregate([{ purchases: "2" }, { purchases: "" }, { total_purchases: 3 }]), 5);
  assert.equal(metric.aggregate([]), null);
  assert.equal(find("fb_spend").formatValue(0), "$0.00");
  assert.equal(metric.formatValue(null), "—");
});

test("period ratios use complete same-day operands and apply dependency chains after totaling", () => {
  const rows = [
    { fb_spend: 50, purchases: 0, registrations: 10, attended: 5 },
    { fb_spend: 100, total_purchases: 2, registrations: 90, attended: 20 },
    { fb_spend: null, purchases: 80, registrations: 100, attended: null },
  ];
  const rate = find("cm:rate");
  assert.equal(rate.aggregate(rows), 25);
  assert.equal(rate.formatValue(25), "25%");
  assert.equal(find("derived:cpa").aggregate(rows), 75);
  const nested = find("cm:nested");
  assert.equal(nested.getValue(rows[0]), null);
  assert.equal(nested.getValue(rows[2]), null);
  assert.equal(nested.aggregate(rows), 82.5);
  assert.equal(nested.aggregate([{ fb_spend: 0, purchases: 2 }]), 0);
});

test("configured CPA keeps its formula and format, cycles stay unavailable, and raw field names take precedence", () => {
  const options = catalog([
    { id: "alt", name: "Cost per Acquisition", formula: "fb_link_clicks / purchases", format: "decimal" },
    { id: "a", name: "Loop A", formula: "Loop B + 1", format: "number" },
    { id: "b", name: "Loop B", formula: "Loop A + 1", format: "number" },
    { id: "self", name: "Registrations", formula: "registrations * 2", format: "number" },
  ]);
  assert.equal(options.some(c => c.key === "derived:cpa"), false);
  const configured = options.find(c => c.key === "cm:alt");
  assert.equal(configured.formatValue(configured.getValue({ fb_link_clicks: 5, purchases: 2 })), "2.50");
  assert.equal(options.find(c => c.key === "cm:a").aggregate([{ attended: 3 }]), null);
  assert.equal(options.find(c => c.key === "cm:self").getValue({registrations: 3}), 6);
});

test("period comparison uses weighted values, suppresses deltas with missing data, ignores records outside the windows", () => {
  const period = reportingWindow("custom", [new Date(2026, 10, 5), new Date(2026, 10, 6)], "11/07/2026");
  const rows = [
    { date: "11/02/2026", fb_spend: 1000, purchases: 4 },
    { date: "11/03/2026", fb_spend: 20, purchases: 1 },
    { date: "11/04/2026", fb_spend: 80, purchases: 3 },
    { date: "11/05/2026", fb_spend: 50, purchases: 0 },
    { date: "11/06/2026", fb_spend: 100, purchases: 2 },
  ];
  const summarize = observed => overviewSummaries([find("cm:basis")], observed, period, true)[0];
  const metric = summarize(rows);
  assert.deepEqual([metric.value, metric.priorTotal, metric.delta], ["$75.00", "$25.00", 200]);
  assert.deepEqual(metric.days.map(day => day.value), [null, 50]);
  assert.equal(metric.reportedCount, 2);
  const zeroBase = summarize(rows.map(row => ({ ...row, purchases: 0 })));
  assert.equal(zeroBase.value, "—");
  assert.equal(zeroBase.reportedCount, 2);
  assert.equal(zeroBase.comparisonNote, "Calculation unavailable for the reported inputs");
  const partial = summarize(rows.map(row => row.date === "11/04/2026" ? { ...row, fb_spend: null } : row));
  assert.deepEqual([partial.priorTotal, partial.delta, partial.comparisonNote], ["$20.00", null, "Prior period incomplete"]);
});

test("live-day rates never compare a partial day with a completed prior day", () => {
  const period = reportingWindow("custom", [new Date(2026, 10, 7), new Date(2026, 10, 7)], "11/07/2026");
  const [metric] = overviewSummaries([find("cm:rate")], [
    { date: "11/06/2026", attended: 2, registrations: 5 }, { date: "11/07/2026", attended: 1, registrations: 2 },
  ], period, false);
  assert.deepEqual([metric.value, metric.delta, metric.days[0].priorValue], ["50%", null, null]);
});
