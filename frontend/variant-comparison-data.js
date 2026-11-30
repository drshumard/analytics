import { DAY, dayTime } from "./reporting-period.js";
import { TRACKED_VISITORS, trafficMetricLabel } from "./traffic-metrics.js";

const pacific = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles", year: "numeric", month: "2-digit", day: "2-digit",
});
const cutoffLabel = new Intl.DateTimeFormat("en-US", {
  timeZone: "UTC", year: "numeric", month: "short", day: "numeric",
});

function experimentDay(start) {
  if (!start) return null;
  if (typeof start === "string" && /^\d{4}-\d{2}-\d{2}$/.test(start)) {
    return Date.parse(start + "T00:00:00Z");
  }
  const time = new Date(start);
  return Number.isFinite(time.getTime()) ? dayTime(pacific.format(time)) : null;
}

function number(value) {
  if (typeof value !== "number" && !(typeof value === "string" && value.trim())) return null;
  const result = Number(value);
  return Number.isFinite(result) ? result : null;
}

function canonical(key) {
  return key === "purchases" ? "total_purchases" : key;
}

function count(bucket, key) {
  if (canonical(key) === "total_purchases") return number(bucket.total_purchases ?? bucket.purchases);
  return number(bucket[key]);
}

function comparisonWindow(rows, period, selectedDates, testStart) {
  const cutoff = experimentDay(testStart);
  const picks = new Set(Array.from(selectedDates, dayTime));
  const expectedDays = picks.size
    ? [...picks].filter(time => cutoff === null || time >= cutoff).length
    : Math.max(0, (period.end - Math.max(period.start, cutoff ?? period.start)) / DAY + 1);
  const dates = new Map();
  for (const row of rows) {
    const time = dayTime(row.date);
    if (!Number.isFinite(time) || (cutoff !== null && time < cutoff)) continue;
    if (picks.size ? picks.has(time) : time >= period.start && time <= period.end) dates.set(time, row);
  }
  return {
    dates: [...dates].sort((a, b) => a[0] - b[0]),
    includesToday: dates.has(period.today),
    expectedDays,
    excludedBeforeStart: (picks.size || period.length) - expectedDays,
    testStartLabel: cutoff === null ? null : cutoffLabel.format(cutoff),
  };
}

// A and B are the two standard assignments. The API also emits empty C event
// counters before a funnel ever runs C; a mapped spend/click bucket can be a real zero.
function hasThirdAssignment(row) {
  const bucket = row.variants?.C;
  return bucket && Object.entries(bucket).some(([key, raw]) => {
    const value = number(raw);
    return value !== null && (value !== 0 || key === "fb_spend" || key === "fb_link_clicks");
  });
}

const rates = [
  {
    id: "registration-rate", label: "Registration rate",
    numerator: "registrations", denominator: "reg_page_visits",
    basis: "Registrations / tracked visitors", zeroBase: "No tracked visitors",
    description: "Registrations divided by tracked registration-page visitors on the same days. Each visitor counts once per Pacific day.",
  },
  {
    id: "attendance-rate", label: "Attendance rate",
    numerator: "attended", denominator: "registrations",
    basis: "Attendances / registrations", zeroBase: "No registrations",
    description: "Attendances divided by registrations on the same days.",
  },
  {
    id: "purchase-rate", label: "Purchase rate",
    numerator: "total_purchases", denominator: "registrations",
    basis: "Purchases / registrations", zeroBase: "No registrations",
    description: "Purchases divided by registrations on the same days.",
  },
];
const defaultOrder = ["registrations", "registration-rate", "attended", "total_purchases", "purchase-rate"];

function metricDefinitions(baseMetrics, cards, customs) {
  const base = new Map();
  for (const item of baseMetrics) {
    const key = canonical(item.key);
    if (!base.has(key)) base.set(key, { label: item.label, format: item.defaultFormat || "number" });
  }
  base.set("reg_page_visits", { label: TRACKED_VISITORS, format: "number" });
  const customByKey = new Map(customs.map(item => ["cm:" + item.id, item]));
  const metrics = new Map();
  function add(key, agg, label, format) {
    key = canonical(key);
    const custom = customByKey.get(key);
    if (!custom && !base.has(key)) return;
    const id = agg === "avg" ? key + ":avg" : key;
    if (metrics.has(id)) return;
    metrics.set(id, { id, key, label: trafficMetricLabel(key, label), format: custom?.format === "percent" ? "percent" : format, agg, custom });
  }
  for (const card of cards) add(card.key, card.agg === "avg" ? "avg" : "total", card.label, card.format);
  for (const [key, item] of base) add(key, "total", item.label, item.format);
  for (const [key, item] of customByKey) {
    if (!cards.some(card => card.key === key)) add(key, "avg", item.name, item.format);
  }
  for (const rate of rates) {
    if (base.has(rate.numerator) && base.has(rate.denominator)) {
      metrics.set(rate.id, { ...rate, format: "percent", agg: "ratio" });
    }
  }
  const ordered = [...new Set([...defaultOrder.filter(id => metrics.has(id)), ...metrics.keys()])];
  const defaultIds = ordered.filter(id => defaultOrder.includes(id));
  if (defaultIds.length < 3) {
    for (const [key] of base) {
      if (!defaultIds.includes(key) && key !== "fb_spend" && key !== "fb_link_clicks") defaultIds.push(key);
      if (defaultIds.length >= 4) break;
    }
  }
  return ordered.map(id => ({ ...metrics.get(id), defaultVisible: defaultIds.includes(id) }));
}

// The shared formula evaluator substitutes zero for missing inputs in ordinary
// records. For an experiment, invalidate that result if any input (including a
// nested custom metric) is unavailable for the variant on that specific day.
function customInputs(customs, baseMetrics) {
  const fields = new Set([...baseMetrics.map(metric => metric.key), "reg_page_visits", "purchases", "total_purchases"]);
  function reference(name) {
    const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    return new RegExp("\\b" + escaped + "\\b", "i");
  }
  const knownFields = [...fields].map(name => [name, reference(name)]);
  const knownCustoms = customs.map(cm => [cm.name, reference(cm.name)]);
  return new Map(customs.map(cm => [cm.name, {
    base: knownFields.filter(([, re]) => re.test(cm.formula)).map(([name]) => name),
    custom: knownCustoms.filter(([, re]) => re.test(cm.formula)).map(([name]) => name),
  }]));
}

function measuredCustoms(bucket, customs, inputs, evaluateCustoms) {
  const purchases = count(bucket, "total_purchases");
  const values = evaluateCustoms(customs, { ...bucket, purchases, total_purchases: purchases });
  const usable = new Map();
  function hasInputs(name) {
    if (usable.has(name)) return usable.get(name);
    usable.set(name, false); // A circular formula has no usable observation.
    const deps = inputs.get(name);
    const ready = number(values[name]) !== null && deps.base.every(key => count(bucket, key) !== null) &&
      deps.custom.every(hasInputs);
    usable.set(name, ready);
    return ready;
  }
  return Object.fromEntries(customs.map(cm => [cm.name, hasInputs(cm.name) ? number(values[cm.name]) : null]));
}

function aggregate(metric, observations) {
  let sum = 0;
  let denominator = 0;
  const dates = [];
  for (const [time, bucket, customValues] of observations) {
    if (metric.agg === "ratio") {
      const top = count(bucket, metric.numerator);
      const bottom = count(bucket, metric.denominator);
      if (top === null || bottom === null) continue;
      sum += top;
      denominator += bottom;
    } else {
      const value = metric.custom ? customValues[metric.custom.name] : count(bucket, metric.key);
      if (value == null) continue;
      sum += value;
    }
    dates.push(time);
  }
  let value = null;
  if (dates.length) {
    if (metric.agg === "ratio") value = denominator > 0 ? sum / denominator * 100 : null;
    else value = metric.agg === "avg" ? sum / dates.length : sum;
  }
  const cell = { value, days: dates.length, coverageKey: dates.join(",") };
  if (metric.agg === "ratio" && dates.length) {
    cell.numerator = sum;
    cell.denominator = denominator;
  }
  return cell;
}

export function buildVariantComparison({ rows, period, selectedDates = [], testStart = null, cards = [], baseMetrics, customs = [], evaluateCustoms, includeVariants }) {
  const { dates, ...scope } = comparisonWindow(rows, period, selectedDates, testStart);
  const variants = ["A", "B", ...(includeVariants?.includes("C") || rows.some(hasThirdAssignment) ? ["C"] : []), "undetected"]
    .map(id => ({ id, label: id === "undetected" ? "Undetected" : "Variant " + id }));
  const definitions = metricDefinitions(baseMetrics, cards, customs);
  const inputs = customInputs(customs, baseMetrics);
  const observations = new Map(variants.map(({ id }) => [id, []]));
  for (const [time, row] of dates) {
    for (const { id } of variants) {
      const bucket = row.variants?.[id];
      if (!bucket) continue;
      const values = customs.length ? measuredCustoms(bucket, customs, inputs, evaluateCustoms) : {};
      observations.get(id).push([time, bucket, values]);
    }
  }
  const metrics = definitions.map(metric => ({
    id: metric.id, label: metric.label, format: metric.format, agg: metric.agg,
    defaultVisible: metric.defaultVisible, description: metric.description, basis: metric.basis, zeroBase: metric.zeroBase,
    values: Object.fromEntries(variants.map(({ id }) => [id, aggregate(metric, observations.get(id))])),
  }));
  return { ...scope, variants, metrics };
}
