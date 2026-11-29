export const DAY = 86_400_000;

// Store reporting days as UTC calendar dates. This preserves LA day boundaries
// when comparing two windows across a daylight-saving change.
export function dayTime(date) {
  if (date instanceof Date) return Date.UTC(date.getFullYear(), date.getMonth(), date.getDate());
  const [month, day, year] = date.split("/").map(Number);
  return Date.UTC(year, month - 1, day);
}

export function dayKey(time) {
  const date = new Date(time);
  return [String(date.getUTCMonth() + 1).padStart(2, "0"), String(date.getUTCDate()).padStart(2, "0"), date.getUTCFullYear()].join("/");
}

const brief = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const full = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
export function periodLabel(start, end, year = false) {
  return (year ? full : brief).formatRange(new Date(start), new Date(end));
}

export function reportingWindow(filter, customRange, today) {
  let end = dayTime(today);
  let start = end;
  const date = new Date(end);
  const year = date.getUTCFullYear(), month = date.getUTCMonth();
  if (filter === "yesterday") start = end = end - DAY;
  if (filter === "7" || filter === "30") start -= (Number(filter) - 1) * DAY;
  if (filter === "mtd") start = Date.UTC(year, month, 1);
  if (filter === "qtd") start = Date.UTC(year, month - (month % 3), 1);
  if (filter === "ytd") start = Date.UTC(year, 0, 1);
  if (filter === "custom" && customRange[0] && customRange[1]) {
    start = dayTime(customRange[0]);
    end = dayTime(customRange[1]);
  }
  const duration = end - start + DAY;
  return { start, end, priorStart: start - duration, priorEnd: start - DAY, length: duration / DAY };
}

export function reportingDays(allRows, selected, period) {
  const rows = new Map(allRows.map(row => [dayTime(row.date), row]));
  const picked = selected.size > 0;
  const distance = period.length * DAY;
  const times = new Set();
  if (!picked) {
    times.add(period.start);
    times.add(period.end);
  }
  for (const [time, row] of rows) {
    if (picked) {
      if (selected.has(row.date)) times.add(time);
    } else if (time >= period.start && time <= period.end) {
      times.add(time);
    } else if (time >= period.priorStart && time <= period.priorEnd) {
      times.add(time + distance);
    }
  }
  return Array.from(times).sort((a, b) => a - b).map(time => ({
    time, date: rows.get(time)?.date ?? dayKey(time), row: rows.get(time),
    priorDate: picked ? null : (rows.get(time - distance)?.date ?? dayKey(time - distance)),
    priorRow: picked ? null : rows.get(time - distance),
  }));
}
