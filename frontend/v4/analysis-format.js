export const numbers = new Intl.NumberFormat("en-US", {
  maximumFractionDigits: 2,
});
const dollars = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
});
const decimals = new Intl.NumberFormat("en-US", {
  minimumFractionDigits: 2,
  maximumFractionDigits: 2,
});

export function metricLabel(metric) {
  return metric.label + (metric.agg === "avg" ? " (daily average)" : "");
}

export function display(value, format) {
  if (!Number.isFinite(value)) return "—";
  if (format === "currency") return dollars.format(value);
  if (format === "decimal") return decimals.format(value);
  return numbers.format(value) + (format === "percent" ? "%" : "");
}

export function signed(value) {
  return (value > 0 ? "+" : "") + numbers.format(value);
}
