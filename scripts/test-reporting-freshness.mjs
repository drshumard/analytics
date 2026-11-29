import assert from "node:assert/strict";
import test from "node:test";
import { dayKey, reportingDays, reportingWindow, summarizeMetricDays } from "../frontend/reporting-period.js";

const today = "11/29/2026";
test("All dates uses the extent of loaded records across the Pacific DST boundary", () => {
  const records = [{ date: "11/28/2026" }, { date: "10/31/2026" }];
  const period = reportingWindow("all", [], today, records);
  assert.equal(dayKey(period.start), "10/31/2026");
  assert.equal(dayKey(period.end), "11/28/2026");
  assert.equal(period.length, 29);
  assert.equal(dayKey(period.priorEnd), "10/30/2026");
  assert.equal(reportingWindow("all", [], today, []).length, 1);
});

function summary(entries, first, last, { selection = [], splitSpend = false } = {}) {
  const rows = entries.map(([day, value]) => ({ date: `11/${day}/2026`, value }));
  const selected = new Set(selection.map(day => `11/${day}/2026`));
  const period = reportingWindow("custom", [new Date(2026, 10, first), new Date(2026, 10, last)], today);
  const days = reportingDays(rows, selected, period).map(day => ({
    ...day, value: day.row?.value ?? null, priorValue: day.priorRow?.value ?? null,
  }));
  return { days, ...summarizeMetricDays(days, period, selected.size, "total", splitSpend) };
}

test("a measured zero today remains a partial day without a completed-day comparison", () => {
  const report = summary([[26, 2], [27, 3], [28, 6], [29, 0]], 28, 29);
  assert.equal(report.coverage, "Includes today so far · PT");
  assert.equal(report.total, 6);
  assert.equal(report.delta, null);
  assert.equal(report.days[0].priorValue, 2);
  assert.equal(report.days[1].priorValue, null);
  assert.equal(report.days[1].priorDate, null);
  assert.equal(summary([[29, 0]], 29, 29).coverage, "Today so far · PT");
});

test("an absent day and a null metric are distinct from a measured zero", () => {
  const rows = [[27, 12], [28, 0], [29, null]];
  assert.equal(summary(rows, 27, 29).coverage, "Reported through Nov 28 · PT");
  assert.equal(summary(rows, 29, 29).coverage, "No data reported for today · PT");
  assert.equal(summary([], 27, 28).coverage, "No data reported");
});

test("coverage includes missing internal dates, sparse selections, and split spend", () => {
  const rows = [[23, 5], [25, 10], [26, null]];
  assert.equal(summary(rows, 23, 26).coverage, "Reported through Nov 25 · PT · 2 of 4 days reported");
  assert.equal(summary(rows, 23, 26, { selection: [23, 26] }).coverage, "1 of 2 selected days reported");
  assert.equal(summary(rows, 23, 26, { selection: [23, 25] }).coverage, "2 selected days reported");
  assert.equal(summary(rows, 23, 26, { splitSpend: true }).coverage, "Reported through Nov 25 · PT · 2 of 4 days with split spend");
});

test("only comparable complete historical periods get a percentage change", () => {
  const report = summary([[23, 2], [24, 4], [25, 4], [26, 5]], 25, 26);
  assert.equal(report.delta, 50);
  assert.equal(report.coverage, "Reported through Nov 26 · PT");
  const gap = summary([[23, 2], [25, 4], [26, 5]], 25, 26);
  assert.equal(gap.delta, null);
  assert.equal(gap.comparisonNote, "Prior period incomplete");
});
