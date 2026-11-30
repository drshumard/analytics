import { createFormulaEvaluator, formulaReferences } from "./metric-formulas.js";
import { dayTime, periodLabel, reportingDays, summarizeMetricDays } from "./reporting-period.js";

const formatters = {
  number: new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 }),
  decimal: new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }),
  currency: new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }),
};

function number(value) {
  if (typeof value !== "number" && !(typeof value === "string" && value.trim())) return null;
  const result = Number(value);
  return Number.isFinite(result) ? result : null;
}

function field(row, key) {
  if (!row) return null;
  if (key === "purchases" || key === "total_purchases") return number(row.total_purchases ?? row.purchases);
  return number(row[key]);
}

// Keep the date, record metadata and individual buckets for chart drilldowns.
// A combined count is meaningful only when both selected arms measured it.
export function projectVariantRows(rows, variants, fields) {
  if (!variants.length) return rows;
  return rows.map(row => {
    const projected = { ...row };
    for (const key of fields) {
      const values = variants.map(id => field(row.variants?.[id], key));
      projected[key] = values.every(Number.isFinite) ? values.reduce((sum, value) => sum + value, 0) : null;
    }
    return projected;
  });
}

// Resolve each formula once. The same measured operands govern daily values,
// weighted period totals, and the chart's weekly/monthly buckets.
function formulaPlan(metric, customs, fields, evaluate) {
  // A field token takes precedence over a formula with the same display name.
  const rawNames = new Set(fields.map(key => key.toLowerCase()));
  const inputs = new Set();
  const visited = new Set();
  const visiting = new Set();
  const order = [];
  function visit(cm) {
    if (visited.has(cm)) return true;
    if (visiting.has(cm)) return false;
    visiting.add(cm);
    for (const key of fields) if (formulaReferences(cm.formula, key)) inputs.add(key);
    for (const other of customs) {
      if (!rawNames.has(other.name.toLowerCase()) && formulaReferences(cm.formula, other.name) && !visit(other)) return false;
    }
    visiting.delete(cm);
    visited.add(cm);
    order.push(cm);
    return true;
  }
  const valid = visit(metric);
  return {
    inputs: [...inputs],
    calculate(operands) {
      if (!valid) return null;
      const context = {};
      for (const cm of order) {
        const value = evaluate(cm.formula, operands, context);
        if (!Number.isFinite(value)) return null;
        context[cm.name] = value;
      }
      return context[metric.name];
    },
  };
}

function definition(key, label, format, agg, inputs, calculate) {
  const canRead = row => !!row && inputs.every(key => field(row, key) !== null);
  function aggregate(rows) {
    const totals = Object.fromEntries(inputs.map(key => [key, 0]));
    let count = 0;
    for (const row of rows) {
      if (!canRead(row)) continue;
      count++;
      for (const key of inputs) totals[key] += field(row, key);
    }
    return count ? number(calculate(totals)) : null;
  }
  return {
    id: key, key, label, format, agg, inputs, canRead, aggregate,
    getValue(row) {
      if (!canRead(row)) return null;
      return number(calculate(Object.fromEntries(inputs.map(key => [key, field(row, key)]))));
    },
    formatValue(value) {
      if (!Number.isFinite(value)) return "—";
      if (format === "percent") return formatters.number.format(value) + "%";
      return (formatters[format] || formatters.number).format(value);
    },
  };
}

export function overviewCatalog(columns, customs, fields) {
  const evaluate = createFormulaEvaluator(fields);
  const result = [];
  for (const column of columns) {
    if (column.key === "purchases") continue;
    if (column.type === "custom") {
      const cm = column.cm;
      const plan = formulaPlan(cm, customs, fields, evaluate);
      result.push(definition(column.key, cm.name, cm.format, "formula", plan.inputs, plan.calculate));
    } else {
      const { key } = column;
      const label = key === "total_purchases" ? "Purchases" : key === "fb_spend" ? "Ad spend" : column.label;
      result.push(definition(key, label, key === "fb_spend" ? "currency" : "number", "total", [key], totals => totals[key]));
    }
  }
  if (!customs.some(cm => /^(cpa|cost per acquisition)$/i.test(cm.name.trim()))) {
    result.push(definition("derived:cpa", "CPA", "currency", "formula", ["fb_spend", "total_purchases"],
      totals => totals.fb_spend >= 0 && totals.total_purchases > 0 ? totals.fb_spend / totals.total_purchases : null));
  }
  return result;
}

export function overviewSelection(catalog, events, saved) {
  const byKey = new Map(catalog.map(metric => [metric.key, metric]));
  let keys = saved;
  if (!Array.isArray(keys)) {
    const candidates = events.map(event => event.column_name).filter(key =>
      byKey.has(key) && !["purchases", "total_purchases", "fb_spend"].includes(key));
    const lead = candidates.find(key => /regist/i.test(key)) ?? candidates[0];
    const next = candidates.find(key => key !== lead && /attend/i.test(key)) ?? candidates.find(key => key !== lead);
    keys = [lead, next, "total_purchases", "fb_spend"].filter(key => byKey.has(key));
    if (keys.length < 4) keys.push("reg_page_visits");
  }
  return [...new Set(keys.map(key => key === "purchases" ? "total_purchases" : key))]
    .filter(key => byKey.has(key)).map(key => byKey.get(key));
}

export function overviewSummaries(metrics, rows, period, variant, variantIds = []) {
  if (!metrics.length) return [];
  const pairs = reportingDays(rows, new Set(), period);
  const currentRows = pairs.map(day => day.row).filter(Boolean);
  const priorRows = pairs.map(day => day.priorRow).filter(Boolean);
  // Each arm's "Prior" readout is the actual previous window. The delta
  // calculation below separately excludes days comparable only to a partial today.
  const priorWindow = variantIds.length ? rows.filter(row => {
    const time = dayTime(row.date);
    return time >= period.priorStart && time <= period.priorEnd;
  }) : [];
  const arms = variantIds.map(id => ({
    id,
    current: currentRows.map(row => row.variants?.[id]).filter(Boolean),
    prior: priorWindow.map(row => row.variants?.[id]).filter(Boolean),
  }));
  return metrics.map(metric => {
    const days = pairs.map(({time, date, isToday, priorDate, row, priorRow}) => ({
      time, date, isToday, priorDate, available: !!row,
      value: metric.getValue(row), priorValue: metric.getValue(priorRow),
    }));
    const total = metric.aggregate(currentRows);
    const previous = metric.aggregate(priorRows);
    // A measured day with no purchases still contributes its spend to a multi-day CPA.
    // Track operand coverage separately from the chart's undefined daily values.
    const observed = days.map((day, index) => ({
      ...day,
      value: metric.canRead(pairs[index].row) ? day.value ?? 0 : null,
      priorValue: metric.canRead(pairs[index].priorRow) ? day.priorValue ?? 0 : null,
    }));
    const { coverage } = summarizeMetricDays(observed, period, 0, "total", variant && metric.inputs.includes("fb_spend"));
    const reportedCount = observed.filter(d => d.value !== null).length;
    const complete = period.end < period.today && total !== null && reportedCount === period.length;
    const priorCount = observed.filter(d => d.priorValue !== null).length;
    const completePrior = previous !== null && priorCount === period.length;
    const delta = complete && completePrior && previous !== 0
      ? Math.round(1000 * (total - previous) / Math.abs(previous)) / 10 : null;
    let comparisonNote = "";
    if (total === null && reportedCount) comparisonNote = "Calculation unavailable for the reported inputs";
    else if (complete && !completePrior) {
      comparisonNote = priorCount === period.length ? "Prior calculation unavailable" : priorCount ? "Prior period incomplete" : "No prior data";
    } else if (complete && previous === 0) comparisonNote = "Prior value was zero";
    const variantValues = arms.map(({ id, current, prior }) => ({
      id,
      value: metric.aggregate(current),
      previous: metric.aggregate(prior),
      reportedCount: current.filter(metric.canRead).length,
    }));
    return { ...metric, days, total, previous, delta, coverage, reportedCount, comparisonNote, variantValues,
      value: metric.formatValue(total), priorTotal: metric.formatValue(previous),
      priorLabel: periodLabel(period.priorStart, period.priorEnd),
    };
  });
}
