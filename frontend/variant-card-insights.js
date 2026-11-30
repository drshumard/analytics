// A split can have populated counters on different dates. Equal day counts by
// themselves cannot establish a common denominator.
function matchedDays(a, b) {
  return Boolean(
    a?.days && b?.days && a.coverageKey && a.coverageKey === b.coverageKey,
  );
}

function allocation(data, variants) {
  const candidates = [
    ["reg_page_visits", "Traffic allocation", "tracked visitor-days"],
    ["registrations", "Registration allocation", "registrations"],
  ];
  const metrics = candidates.map(([key, title, unit]) => ({
    metric: data.metrics.find((m) => m.id === key),
    title,
    unit,
  }));
  const chosen =
    metrics.find(({ metric }) =>
      variants.some((v) => Number.isFinite(metric?.values[v.id]?.value)),
    ) || metrics.find(({ metric }) => metric);
  if (!chosen) return null;
  const rows = variants.map((v) => ({
    ...v,
    cell: chosen.metric.values[v.id],
  }));
  const complete = rows.every(({ cell }) => Number.isFinite(cell?.value));
  const aligned =
    complete && rows.every(({ cell }) => matchedDays(cell, rows[0].cell));
  const total = aligned
    ? rows.reduce((sum, { cell }) => sum + cell.value, 0)
    : null;
  return {
    title: chosen.title,
    unit: chosen.unit,
    total,
    state: !complete
      ? "missing"
      : !aligned
        ? "unmatched"
        : total === 0
          ? "empty"
          : "measured",
    rows: rows.map((row) => ({
      ...row,
      share: total > 0 ? (row.cell.value / total) * 100 : null,
    })),
  };
}

function rate(data, variants, reference, id, title, basis) {
  const metric = data.metrics.find((m) => m.id === id);
  if (!metric) return null;
  const base = metric.values[reference.id];
  const rows = variants.map((variant) => {
    const cell = metric.values[variant.id];
    let comparison = "baseline";
    let gap = null;
    if (variant.id !== reference.id) {
      if (!Number.isFinite(cell?.value)) comparison = "unavailable";
      else if (!Number.isFinite(base?.value)) comparison = "no-baseline";
      else if (!matchedDays(cell, base)) comparison = "unmatched";
      else {
        // Zero is a valid baseline rate when its denominator was observed.
        comparison = "measured";
        gap = cell.value - base.value;
      }
    }
    return { ...variant, cell, comparison, gap };
  });
  return { id, title, basis, zeroBase: metric.zeroBase, rows };
}

export function variantCardInsights(data, variants, baselineId) {
  if (!data || !variants?.length) return null;
  const reference = variants.find((v) => v.id === baselineId) || variants[0];
  return {
    reference,
    expectedDays: data.expectedDays,
    allocation: allocation(data, variants),
    rates: [
      rate(
        data,
        variants,
        reference,
        "registration-rate",
        "Registration efficiency",
        "Registrations / tracked visitors",
      ),
      rate(
        data,
        variants,
        reference,
        "attendance-rate",
        "Attendance rate",
        "Attendances / registrations",
      ),
      rate(
        data,
        variants,
        reference,
        "purchase-rate",
        "Purchase yield",
        "Purchases / registrations",
      ),
    ].filter(Boolean),
  };
}
