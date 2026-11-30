import { useId, useMemo, useState } from "react";
import { BarChart3 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DAY, dayKey, dayTime, periodLabel } from "../reporting-period";
import { display } from "./analysis-format";

const short = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  timeZone: "UTC",
});
const month = new Intl.DateTimeFormat("en-US", {
  month: "short",
  year: "2-digit",
  timeZone: "UTC",
});
const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
});
function nextBucket(start, unit) {
  const d = new Date(start);
  if (unit === "week") return start + (7 - ((d.getUTCDay() + 6) % 7)) * DAY;
  if (unit === "month")
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1);
  if (unit === "year") return Date.UTC(d.getUTCFullYear() + 1, 0, 1);
  return start + DAY;
}
function niceLimit(value) {
  if (value === 0) return 0;
  const magnitude = 10 ** Math.floor(Math.log10(value));
  return (
    ([1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find((n) => n * magnitude >= value) ||
      10) * magnitude
  );
}

export default function OverviewTrend({
  metric,
  rows,
  period,
  single,
  getCardValue,
  onOpenAnalysis,
}) {
  const chartId = useId();
  const [hovered, setHovered] = useState(null);
  const start = single ? period.end - 13 * DAY : period.start;
  const unit =
    single || period.length <= 31
      ? "day"
      : period.length <= 123
        ? "week"
        : period.length <= 1095
          ? "month"
          : "year";
  const buckets = useMemo(() => {
    const source = rows
      .map((row) => ({ row, time: dayTime(row.date) }))
      .filter((p) => p.time >= start && p.time <= period.end)
      .sort((a, b) => a.time - b.time);
    let index = 0;
    const buckets = [];
    for (let time = start; time <= period.end; ) {
      const next = nextBucket(time, unit);
      const end = Math.min(period.end, next - DAY);
      const points = [];
      while (index < source.length && source[index].time <= end)
        points.push(source[index++].row);
      const available = points.filter((row) =>
        metric.canRead
          ? metric.canRead(row)
          : Number.isFinite(getCardValue(metric, row)),
      );
      const value = !points.length
        ? null
        : unit === "day"
          ? getCardValue(metric, points[0])
          : metric.aggregate(points);
      buckets.push({
        time,
        end,
        value: Number.isFinite(value) ? value : null,
        days: available.length,
        expected: (end - time) / DAY + 1,
      });
      time = next;
    }
    return buckets;
  }, [rows, metric, unit, start, period.end, getCardValue]);
  const values = buckets.map((b) => b.value).filter(Number.isFinite);
  const low = -niceLimit(Math.abs(Math.min(0, ...values)));
  const high = niceLimit(Math.max(0, ...values)) || (low < 0 ? 0 : 2);
  const scale = 100 / (high - low);
  const active = Math.min(hovered ?? buckets.length - 1, buckets.length - 1);
  const focus = buckets[active];
  const format = (value) =>
    metric.formatValue
      ? metric.formatValue(value)
      : display(value, metric.format);
  const describe = (b) =>
    b.end === b.time ? short.format(b.time) : periodLabel(b.time, b.end);
  const axisValue = (v) =>
    (v < 0 ? "−" : "") +
    (metric.format === "currency" ? "$" : "") +
    compact.format(Math.abs(v)) +
    (metric.format === "percent" ? "%" : "");
  const indices = new Set([
    0,
    Math.round((buckets.length - 1) / 3),
    Math.round((2 * (buckets.length - 1)) / 3),
    buckets.length - 1,
  ]);
  return (
    <section className="db-panel db-trend" aria-labelledby={chartId}>
      <div className="db-panel-heading">
        <div>
          <h2 id={chartId}>{metric.label} trend</h2>
          <p>
            {single
              ? "14 days ending " + short.format(period.end)
              : periodLabel(period.start, period.end) +
                " · " +
                {
                  day: "Daily",
                  week: "Weekly",
                  month: "Monthly",
                  year: "Yearly",
                }[unit]}
          </p>
        </div>
        <Button
          variant="outline"
          size="sm"
          className="db-analysis-action"
          onClick={() =>
            onOpenAnalysis(
              metric.key,
              dayKey(period.end),
              single ? undefined : period,
            )
          }
        >
          <BarChart3 size={14} aria-hidden="true" /> Analysis
        </Button>
      </div>
      <span id={chartId + "-instructions"} className="sr-only">
        Use the left and right arrow keys to inspect values.
      </span>
      <div
        className="db-chart"
        role="group"
        aria-label={metric.label + " by " + unit}
        aria-describedby={chartId + "-instructions"}
        style={{ "--db-bin-count": buckets.length }}
      >
        <div className="db-chart-grid" aria-hidden="true">
          {[high, (high + low) / 2, low].map((v) => (
            <span key={v}>
              <b>{axisValue(v)}</b>
              <i />
            </span>
          ))}
        </div>
        <div
          className="db-bars"
          onMouseLeave={() => setHovered(null)}
          onKeyDown={(event) => {
            const bars = Array.from(event.currentTarget.children);
            const i = bars.indexOf(event.target);
            const target = {
              ArrowLeft: Math.max(0, i - 1),
              ArrowRight: Math.min(bars.length - 1, i + 1),
              Home: 0,
              End: bars.length - 1,
            }[event.key];
            if (i >= 0 && target !== undefined) {
              event.preventDefault();
              bars[target].focus();
            }
          }}
        >
          {buckets.map((b, i) => (
            <button
              type="button"
              key={b.time}
              aria-label={
                describe(b) +
                ", " +
                metric.label +
                ": " +
                (b.value === null ? "unavailable" : format(b.value))
              }
              tabIndex={i === active ? 0 : -1}
              data-active={i === active || undefined}
              onFocus={() => setHovered(i)}
              onBlur={() => setHovered(null)}
              onMouseEnter={() => setHovered(i)}
              onClick={() => setHovered(i)}
            >
              {b.value === null ? (
                <span
                  className="db-bar-gap"
                  style={{ bottom: -low * scale + "%" }}
                />
              ) : (
                <span
                  className="db-bar"
                  data-partial={
                    b.end === period.today || b.days < b.expected || undefined
                  }
                  style={{
                    bottom: (Math.min(0, b.value) - low) * scale + "%",
                    height: "max(2px, " + Math.abs(b.value) * scale + "%)",
                  }}
                />
              )}
            </button>
          ))}
        </div>
        <div className="db-x-axis" aria-hidden="true">
          {buckets.map((b, i) => (
            <span key={b.time}>
              {indices.has(i)
                ? unit === "year"
                  ? new Date(b.time).getUTCFullYear()
                  : unit === "month"
                    ? month.format(b.time)
                    : short.format(b.time)
                : ""}
            </span>
          ))}
        </div>
      </div>
      <div className="db-chart-foot" aria-live="polite">
        <span>
          <i aria-hidden="true" />
          {describe(focus)}
          {focus.end === period.today ? " so far" : ""}
          {focus.days > 0 && focus.days < focus.expected
            ? " · " + focus.days + " of " + focus.expected + " days"
            : ""}
        </span>
        <strong>
          {focus.value === null ? "No reported value" : format(focus.value)}
        </strong>
      </div>
    </section>
  );
}
