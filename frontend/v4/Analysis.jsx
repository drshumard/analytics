import { useEffect, useId, useRef, useState } from "react";
import {
  ArrowDownLeft,
  ArrowRight,
  ArrowUpRight,
  ChartNoAxesColumn,
  Check,
  ChevronLeft,
  ChevronRight,
  GitCompareArrows,
  SlidersHorizontal,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { DAY, dayTime, periodLabel } from "../reporting-period";
import "./analysis.css";

const weekday = new Intl.DateTimeFormat("en-US", {
  weekday: "short",
  month: "short",
  day: "numeric",
  timeZone: "UTC",
});
const fullWeekday = new Intl.DateTimeFormat("en-US", {
  weekday: "short",
  month: "short",
  day: "numeric",
  year: "numeric",
  timeZone: "UTC",
});
const axisDate = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  timeZone: "UTC",
});
const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumSignificantDigits: 3,
});
const numbers = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
const dollars = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
});
const decimals = new Intl.NumberFormat("en-US", {
  minimumFractionDigits: 2,
  maximumFractionDigits: 2,
});

function metricLabel(metric) {
  return metric.label + (metric.agg === "avg" ? " (daily average)" : "");
}

function display(value, format) {
  if (!Number.isFinite(value)) return "—";
  if (format === "currency") return dollars.format(value);
  if (format === "decimal") return decimals.format(value);
  return numbers.format(value) + (format === "percent" ? "%" : "");
}

function signed(value) {
  return (value > 0 ? "+" : "") + numbers.format(value);
}

function niceAxis(values) {
  const low = Math.min(0, ...values);
  const high = Math.max(0, ...values);
  const ideal = (high - low || 1) / 4;
  const magnitude = 10 ** Math.floor(Math.log10(ideal));
  let step = [1, 2, 2.5, 5, 10].find((n) => n * magnitude >= ideal) * magnitude;
  if (values.every(Number.isInteger)) step = Math.max(1, step);
  const first = Math.floor(low / step);
  const last = Math.max(first + 1, Math.ceil(high / step));
  return {
    min: first * step,
    max: last * step,
    ticks: Array.from(
      { length: last - first + 1 },
      (_, i) => (i + first) * step,
    ),
  };
}

function TrendChart({ metric, prior, index, onSelect }) {
  const area = useRef(null);
  const [width, setWidth] = useState(600);
  const [hover, setHover] = useState(null);
  const [focused, setFocused] = useState(false);
  const patternId = useId().replaceAll(":", "");
  const days = metric.days;
  const valid = days
    .flatMap((d) => (prior ? [d.value, d.priorValue] : [d.value]))
    .filter(Number.isFinite);
  const day = days[index];
  useEffect(() => {
    const root = area.current;
    if (!root) return;
    const resize = new ResizeObserver(([entry]) =>
      setWidth(Math.max(170, Math.floor(entry.contentRect.width))),
    );
    resize.observe(root);
    return () => resize.disconnect();
  }, []);
  if (!valid.length)
    return (
      <div ref={area} className="pa-chart-empty" role="status">
        No chart values in this period.
      </div>
    );

  const { min, max, ticks } = niceAxis(valid);
  const formatTick = (value) =>
    (value < 0 ? "−" : "") +
    (metric.format === "currency" ? "$" : "") +
    compact.format(Math.abs(value)) +
    (metric.format === "percent" ? "%" : "");
  const left =
    12 + Math.max(...ticks.map((tick) => formatTick(tick).length)) * 7;
  const right = width - 12;
  const height = width < 460 ? 192 : 218;
  const bottom = height - 27;
  const top = 10;
  const start = days[0].time;
  const span = Math.round((days.at(-1).time - start) / DAY) + 1;
  const slot = (right - left) / span;
  const bar = Math.max(0.55, Math.min(32, slot * 0.6));
  const x = (time) => left + slot * ((time - start) / DAY + 0.5);
  const y = (value) => bottom - ((bottom - top) * (value - min)) / (max - min);
  const zero = y(0);
  const tickCount = Math.min(
    span,
    Math.max(2, Math.floor((right - left) / 82)),
  );
  const labels = Array.from(
    { length: tickCount },
    (_, i) =>
      start + DAY * Math.round(((span - 1) * i) / Math.max(1, tickCount - 1)),
  );
  const hoverDay = days[hover ?? (focused ? index : -1)];
  function nearest(event) {
    const loc =
      event.clientX - event.currentTarget.getBoundingClientRect().left;
    return days.reduce(
      (best, d, i) =>
        Math.abs(x(d.time) - loc) < Math.abs(x(days[best].time) - loc)
          ? i
          : best,
      0,
    );
  }
  function key(event) {
    const next = {
      ArrowRight: index + 1,
      ArrowUp: index + 1,
      ArrowLeft: index - 1,
      ArrowDown: index - 1,
      Home: 0,
      End: days.length - 1,
    }[event.key];
    if (event.key === "Escape") {
      setHover(null);
      setFocused(false);
    }
    if (next === undefined) return;
    event.preventDefault();
    setHover(null);
    setFocused(true);
    onSelect(days[Math.max(0, Math.min(next, days.length - 1))].date);
  }
  return (
    <div
      className="pa-chart"
      ref={area}
      tabIndex={0}
      role="slider"
      aria-label={metric.label + " by day"}
      aria-valuemin={1}
      aria-valuemax={days.length}
      aria-valuenow={index + 1}
      aria-valuetext={
        day &&
        weekday.format(day.time) +
          ", " +
          (Number.isFinite(day.value)
            ? display(day.value, metric.format)
            : "No data") +
          (prior && day.priorDate
            ? ", previous period " +
              weekday.format(dayTime(day.priorDate)) +
              ", " +
              display(day.priorValue, metric.format)
            : "")
      }
      onKeyDown={key}
      onFocus={(e) => setFocused(e.currentTarget.matches(":focus-visible"))}
      onBlur={() => setFocused(false)}
      onPointerMove={(e) => {
        if (e.pointerType === "mouse") setHover(nearest(e));
      }}
      onPointerLeave={() => setHover(null)}
      onClick={(e) => {
        if (e.detail) onSelect(days[nearest(e)].date);
      }}
    >
      <svg viewBox={`0 0 ${width} ${height}`} aria-hidden="true">
        <defs>
          <pattern
            id={patternId}
            width="5"
            height="5"
            patternUnits="userSpaceOnUse"
          >
            <rect width="5" height="5" fill="#d5ddff" />
            <path
              d="M-1 1l2-2M0 5l5-5m-1 6 2-2"
              stroke="#526ee0"
              strokeWidth="1.5"
            />
          </pattern>
        </defs>
        {ticks.map((tick) => (
          <g key={tick}>
            <line
              x1={left}
              x2={right}
              y1={y(tick)}
              y2={y(tick)}
              stroke={tick === 0 ? "#b3bbc7" : "#e4e7ec"}
              strokeDasharray={tick === 0 ? undefined : "2 3"}
            />
            <text x={left - 8} y={y(tick) + 3} textAnchor="end">
              {formatTick(tick)}
            </text>
          </g>
        ))}
        {day && (
          <rect
            x={x(day.time) - Math.min(46, slot) / 2}
            y={top}
            width={Math.min(46, slot)}
            height={bottom - top}
            fill="#3155d9"
            opacity=".065"
          />
        )}
        {days.map((d, i) => {
          const cx = x(d.time);
          return (
            <g key={d.date}>
              {Number.isFinite(d.value) && (
                <rect
                  x={cx - bar / 2}
                  y={Math.min(zero, y(d.value)) - (d.value === 0 ? 1 : 0)}
                  width={bar}
                  height={Math.max(1.2, Math.abs(y(d.value) - zero))}
                  fill={
                    d.isToday
                      ? `url(#${patternId})`
                      : i === index
                        ? "#2344ba"
                        : "#5573e3"
                  }
                  rx={Math.min(2, bar / 5)}
                />
              )}
              {prior && Number.isFinite(d.priorValue) && (
                <line
                  x1={cx - Math.max(1, bar / 2)}
                  x2={cx + Math.max(1, bar / 2)}
                  y1={y(d.priorValue)}
                  y2={y(d.priorValue)}
                  stroke="#333c51"
                  strokeWidth="2.2"
                />
              )}
            </g>
          );
        })}
        {labels.map((time, i) => (
          <text
            key={time}
            x={x(time)}
            y={height - 6}
            textAnchor={
              labels.length === 1
                ? "middle"
                : i === 0
                  ? "start"
                  : i === labels.length - 1
                    ? "end"
                    : "middle"
            }
          >
            {axisDate.format(time)}
          </text>
        ))}
      </svg>
      {hoverDay && (
        <div
          className="pa-chart-tip"
          aria-hidden="true"
          style={{
            left: Math.max(
              0,
              Math.min(width - Math.min(width, 200), x(hoverDay.time) - 95),
            ),
          }}
        >
          <span>
            {weekday.format(hoverDay.time)}
            {hoverDay.isToday ? " · so far" : ""}
          </span>
          <strong>{display(hoverDay.value, metric.format)}</strong>
          {prior && hoverDay.priorDate && (
            <>
              <span>{weekday.format(dayTime(hoverDay.priorDate))}</span>
              <strong>{display(hoverDay.priorValue, metric.format)}</strong>
            </>
          )}
        </div>
      )}
    </div>
  );
}

function Change({ metric }) {
  if (metric.delta == null) return metric.comparisonNote || "—";
  const Icon =
    metric.delta < 0
      ? ArrowDownLeft
      : metric.delta > 0
        ? ArrowUpRight
        : ArrowRight;
  return (
    <span
      className="pa-change"
      title={metric.priorLabel + " · " + metric.priorTotal}
    >
      <Icon size={13} />
      {signed(metric.delta)}%
    </span>
  );
}

function DayDetail({
  metrics,
  active,
  dayIndex,
  onSelect,
  formatValue,
  onOpenDay,
}) {
  const days = active.days;
  const day = days[dayIndex];
  if (!day) return null;
  const dateFormat =
    new Date(days[0].time).getUTCFullYear() ===
    new Date(days.at(-1).time).getUTCFullYear()
      ? weekday
      : fullWeekday;
  return (
    <aside className="pa-day" aria-label="Reporting day">
      <div className="pa-day-head">
        <h3>Reporting day</h3>
        <div className="pa-arrows">
          <Button
            size="icon"
            variant="outline"
            aria-label="Inspect previous day"
            disabled={dayIndex < 1}
            onClick={() => onSelect(days[dayIndex - 1].date)}
          >
            <ChevronLeft />
          </Button>
          <Button
            size="icon"
            variant="outline"
            aria-label="Inspect next day"
            disabled={dayIndex >= days.length - 1}
            onClick={() => onSelect(days[dayIndex + 1].date)}
          >
            <ChevronRight />
          </Button>
        </div>
      </div>
      <Select value={day.date} onValueChange={onSelect}>
        <SelectTrigger
          className="pa-day-select"
          aria-label="Inspect a reporting day"
        >
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          {[...days].reverse().map((d) => (
            <SelectItem value={d.date} key={d.date}>
              {dateFormat.format(d.time)}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      <p className="pa-day-meta">
        {!day.available
          ? "No daily record"
          : day.isToday
            ? "Today so far · Pacific time"
            : "Reported · Pacific time"}
      </p>
      <dl>
        {metrics.map((metric) => {
          const value = metric.days[dayIndex]?.value;
          return (
            <div key={metric.id}>
              <dt>{metric.label}</dt>
              <dd>{value == null ? "—" : formatValue(value, metric.format)}</dd>
            </div>
          );
        })}
      </dl>
      <Button
        variant="outline"
        className="pa-open-day"
        disabled={!day.available}
        onClick={(event) => {
          event.currentTarget.focus({ preventScroll: true });
          onOpenDay(day.date, {
            key: active.key,
            label: metricLabel(active),
            value:
              day.value == null ? "—" : formatValue(day.value, active.format),
          });
        }}
      >
        Open full record <ArrowRight />
      </Button>
    </aside>
  );
}

const otherColumns = new Set([
  "fb_spend",
  "fb_link_clicks",
  "reg_page_visits",
  "purchases",
  "total_purchases",
]);
function EventBreakdown({ rows, events }) {
  const labels = new Map();
  for (const e of events) {
    if (
      e.column_name &&
      !otherColumns.has(e.column_name) &&
      !e.column_name.startsWith("purchases_")
    ) {
      labels.set(
        e.column_name,
        e.display_label || e.column_name.replaceAll("_", " "),
      );
    }
  }
  labels.set("total_purchases", "Purchases");
  const stages = [...labels].map(([key, label]) => {
    const values = rows.map((row) =>
      key === "total_purchases"
        ? (row.total_purchases ?? row.purchases)
        : row[key],
    );
    const valid =
      values.length &&
      values.every((v) => v != null && v !== "" && Number.isFinite(Number(v)));
    return {
      key,
      label,
      total: valid ? values.reduce((n, v) => n + Number(v), 0) : null,
    };
  });
  const peak = Math.max(0, ...stages.map((s) => s.total ?? 0));
  return (
    <section className="pa-panel pa-breakdown">
      <div className="pa-panel-head">
        <div>
          <h2>Funnel breakdown</h2>
          <p>Stage totals across reported days</p>
        </div>
      </div>
      {rows.length ? (
        <>
          <div className="pa-stage-heading" aria-hidden="true">
            <span>Stage</span>
            <span>Events</span>
            <span>% of largest</span>
          </div>
          <dl className="pa-stages">
            {stages.map((s) => (
              <div key={s.key}>
                <dt>
                  {s.label}
                  <i aria-hidden="true">
                    <b
                      style={{
                        width:
                          (peak && s.total != null
                            ? (s.total / peak) * 100
                            : 0) + "%",
                      }}
                    />
                  </i>
                </dt>
                <dd aria-label="Events">{display(s.total)}</dd>
                <dd aria-label="Percent of largest">
                  {peak && s.total != null
                    ? numbers.format((100 * s.total) / peak) + "%"
                    : "—"}
                </dd>
              </div>
            ))}
          </dl>
          <p className="pa-footnote">
            A person can appear in several stages.
            {stages.some((s) => s.total == null)
              ? " A dash indicates a missing count on a reported day."
              : ""}
          </p>
        </>
      ) : (
        <p className="pa-empty">No records in this period.</p>
      )}
    </section>
  );
}

function canonicalMetricKey(key) {
  return key === "purchases" ? "total_purchases" : key;
}

function Trends({
  metrics,
  rows,
  events,
  period,
  selection,
  formatValue,
  onEdit,
  onOpenDay,
  initialMetricKey,
}) {
  const [metricId, setMetricId] = useState(initialMetricKey);
  const [date, setDate] = useState(null);
  const [compare, setCompare] = useState(true);
  const active =
    metrics.find((m) => m.id === metricId) ??
    metrics.find(
      (m) =>
        metricId && canonicalMetricKey(m.key) === canonicalMetricKey(metricId),
    ) ??
    metrics[0];
  if (!active)
    return (
      <>
        <div className="pa-panel pa-blank">
          <ChartNoAxesColumn />
          <h2>No metrics configured</h2>
          <Button variant="outline" onClick={onEdit}>
            Choose metrics
          </Button>
        </div>
        <div className="pa-summaries">
          <EventBreakdown rows={rows} events={events} />
        </div>
      </>
    );
  const days = active.days;
  const inspected = days.findIndex((d) => d.date === date);
  const lastReported = days.findLastIndex(
    (d) => d.available && d.value != null,
  );
  const dayIndex =
    inspected >= 0
      ? inspected
      : lastReported >= 0
        ? lastReported
        : Math.max(
            0,
            days.findLastIndex((d) => d.available),
          );
  const canCompare = !selection && days.some((d) => d.priorValue != null);
  const priorEnd = Math.min(
    period.priorEnd,
    period.today - (period.length + 1) * DAY,
  );
  return (
    <>
      <section className="pa-panel pa-workspace" aria-label="Metric trends">
        <div className="pa-plot-section">
          <div className="pa-trend-head">
            <div>
              <Select value={active.id} onValueChange={setMetricId}>
                <SelectTrigger
                  className="pa-metric-select"
                  aria-label="Choose chart metric"
                >
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {metrics.map((m) => (
                    <SelectItem value={m.id} key={m.id}>
                      {metricLabel(m)}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              <strong className="pa-total">{active.value}</strong>
            </div>
            {canCompare && (
              <Button
                type="button"
                className="pa-prior-toggle"
                size="sm"
                variant="outline"
                aria-pressed={compare}
                onClick={() => setCompare(!compare)}
              >
                <span className="pa-check" aria-hidden="true">
                  {compare && <Check size={11} />}
                </span>
                Prior period
              </Button>
            )}
          </div>
          <p className="pa-coverage">{active.coverage}</p>
          <div className="pa-legend">
            <span>
              <i className="pa-current-mark" />
              {selection
                ? "Selected days"
                : periodLabel(period.start, period.end)}
            </span>
            {canCompare && compare && (
              <span>
                <i className="pa-prior-mark" />
                {periodLabel(period.priorStart, priorEnd)}
              </span>
            )}
          </div>
          <TrendChart
            key={active.id}
            metric={active}
            index={dayIndex}
            prior={canCompare && compare}
            onSelect={setDate}
          />
        </div>
        <DayDetail
          active={active}
          metrics={metrics}
          dayIndex={dayIndex}
          onSelect={setDate}
          formatValue={formatValue}
          onOpenDay={onOpenDay}
        />
      </section>
      <div className="pa-summaries">
        <section className="pa-panel pa-metrics">
          <div className="pa-panel-head">
            <div>
              <h2>Metric totals</h2>
              <p>
                {selection
                  ? "Selected days"
                  : periodLabel(period.start, period.end, true)}
              </p>
            </div>
            <Button
              size="icon"
              variant="outline"
              aria-label="Configure metrics"
              title="Configure metrics"
              onClick={onEdit}
            >
              <SlidersHorizontal />
            </Button>
          </div>
          <Table aria-label="Metric totals by period">
            <TableHeader>
              <TableRow>
                <TableHead>Metric</TableHead>
                <TableHead>Current</TableHead>
                {!selection && <TableHead>vs. prior</TableHead>}
              </TableRow>
            </TableHeader>
            <TableBody>
              {metrics.map((m) => (
                <TableRow key={m.id} data-picked={m.id === active.id}>
                  <TableCell>
                    <button
                      type="button"
                      aria-pressed={m.id === active.id}
                      onClick={() => setMetricId(m.id)}
                    >
                      {metricLabel(m)}
                    </button>
                  </TableCell>
                  <TableCell>{m.value}</TableCell>
                  {!selection && (
                    <TableCell>
                      <Change metric={m} />
                    </TableCell>
                  )}
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </section>
        <EventBreakdown rows={rows} events={events} />
      </div>
    </>
  );
}

function initialMetrics(metrics) {
  const recommended = metrics.filter((m) => m.defaultVisible);
  return (recommended.length ? recommended : metrics.slice(0, 5)).map(
    (m) => m.id,
  );
}

function MetricPicker({ metrics, selected, onApply }) {
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState([]);
  const [query, setQuery] = useState("");
  const visible = metrics.filter((m) =>
    m.label.toLowerCase().includes(query.trim().toLowerCase()),
  );
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (next) {
          setDraft(selected);
          setQuery("");
        }
        setOpen(next);
      }}
    >
      <DialogTrigger asChild>
        <Button variant="outline">
          <SlidersHorizontal />
          Metrics <span className="pa-count">{selected.length}</span>
        </Button>
      </DialogTrigger>
      <DialogContent className="pa-picker">
        <DialogHeader>
          <DialogTitle>Comparison metrics</DialogTitle>
          <DialogDescription>
            Choose the measures to compare across variants.
          </DialogDescription>
        </DialogHeader>
        <Input
          type="search"
          aria-label="Search comparison metrics"
          placeholder="Find a metric…"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
        <div className="pa-bulk">
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setDraft(metrics.map((m) => m.id))}
          >
            Select all
          </Button>
          <Button size="sm" variant="ghost" onClick={() => setDraft([])}>
            Clear
          </Button>
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setDraft(initialMetrics(metrics))}
          >
            Restore defaults
          </Button>
        </div>
        <div className="pa-picker-list">
          {visible.map((m) => (
            <label key={m.id}>
              <Checkbox
                checked={draft.includes(m.id)}
                onCheckedChange={(checked) =>
                  setDraft(
                    checked
                      ? [...draft, m.id]
                      : draft.filter((id) => id !== m.id),
                  )
                }
              />
              <span>
                {metricLabel(m)}
                {m.description && <small>{m.description}</small>}
              </span>
            </label>
          ))}
          {!visible.length && <p className="pa-empty">No matching metrics.</p>}
        </div>
        <DialogFooter className="pa-picker-foot">
          <span aria-live="polite">{draft.length} selected</span>
          <Button
            disabled={!draft.length}
            onClick={() => {
              onApply(draft);
              setOpen(false);
            }}
          >
            Apply metrics
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function cellChange(cell, baseline, format) {
  if (!Number.isFinite(cell?.value) || !Number.isFinite(baseline?.value))
    return "";
  if (cell.coverageKey !== baseline.coverageKey)
    return "Different reporting days";
  const difference = cell.value - baseline.value;
  if (format === "percent") return signed(difference) + " pp";
  if (baseline.value === 0) return "Zero baseline";
  return (
    signed(Math.round((difference / Math.abs(baseline.value)) * 1000) / 10) +
    "%"
  );
}

function Variants({ data }) {
  const [reference, setReference] = useState("A");
  const [picked, setPicked] = useState(null);
  const [pickedMetrics, setPickedMetrics] = useState(null);
  if (!data)
    return (
      <p className="pa-empty" role="status">
        Loading comparison…
      </p>
    );
  const { variants, metrics, expectedDays } = data;
  const visible = variants.filter((v) =>
    picked ? picked.includes(v.id) : v.id === "A" || v.id === "B",
  );
  const baseline = visible.find((v) => v.id === reference) || visible[0];
  const ordered = baseline
    ? [baseline, ...visible.filter((v) => v.id !== baseline.id)]
    : [];
  const ids = pickedMetrics ?? initialMetrics(metrics);
  const shown = metrics.filter((m) => ids.includes(m.id));
  const hasData = shown.some((m) =>
    visible.some((v) => m.values[v.id]?.days > 0),
  );
  return (
    <section className="pa-panel pa-comparison" aria-label="Variant comparison">
      <header className="pa-panel-head">
        <div>
          <h2>Variant comparison</h2>
          <p>
            {expectedDays} eligible {expectedDays === 1 ? "day" : "days"}
            {data.includesToday && " · Includes today so far · PT"}
            {data.excludedBeforeStart > 0 &&
              data.testStartLabel &&
              " · Test started " + data.testStartLabel}
          </p>
        </div>
        {metrics.length > 0 && (
          <MetricPicker
            metrics={metrics}
            selected={shown.map((m) => m.id)}
            onApply={setPickedMetrics}
          />
        )}
      </header>
      <div className="pa-compare-controls">
        <div
          className="pa-variant-choices"
          role="group"
          aria-label="Variants to compare"
        >
          {variants.map((v) => {
            const included = visible.includes(v);
            return (
              <Button
                key={v.id}
                size="sm"
                variant="outline"
                aria-pressed={included}
                aria-label={v.label}
                disabled={included && visible.length === 1}
                onClick={() =>
                  setPicked(
                    included
                      ? visible.filter((a) => a.id !== v.id).map((a) => a.id)
                      : [...visible.map((a) => a.id), v.id],
                  )
                }
              >
                <span className="pa-check" aria-hidden="true">
                  {included && <Check size={11} />}
                </span>
                {v.label}
              </Button>
            );
          })}
        </div>
        {baseline && (
          <div className="pa-baseline">
            <span>Baseline</span>
            <Select
              value={baseline.id}
              onValueChange={setReference}
              disabled={visible.length === 1}
            >
              <SelectTrigger aria-label="Baseline variant">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {visible.map((v) => (
                  <SelectItem value={v.id} key={v.id}>
                    {v.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        )}
      </div>
      {hasData ? (
        <>
          <div
            className="pa-matrix"
            style={{ "--pa-arm-count": ordered.length }}
            role="region"
            tabIndex={0}
            aria-label="Metrics by variant"
          >
            <Table aria-label="Metrics by variant">
              <TableHeader>
                <TableRow>
                  <TableHead>Metric</TableHead>
                  {ordered.map((v, i) => (
                    <TableHead key={v.id}>
                      <strong>{v.label}</strong>
                      <small>{i ? "vs. " + baseline.label : "Baseline"}</small>
                    </TableHead>
                  ))}
                </TableRow>
              </TableHeader>
              <TableBody>
                {shown.map((m) => (
                  <TableRow key={m.id}>
                    <th scope="row">
                      <strong>{m.label}</strong>
                      {m.basis && <small>{m.basis}</small>}
                      {m.agg === "avg" && <small>Daily average</small>}
                    </th>
                    {ordered.map((v, i) => {
                      const cell = m.values[v.id];
                      const difference = i
                        ? cellChange(cell, m.values[baseline.id], m.format)
                        : "";
                      return (
                        <TableCell key={v.id}>
                          <strong>{display(cell?.value, m.format)}</strong>
                          {difference && (
                            <span className="pa-difference">{difference}</span>
                          )}
                          {!Number.isFinite(cell?.value) && (
                            <small>
                              {m.agg === "ratio" && cell?.days
                                ? m.zeroBase
                                : "No data"}
                            </small>
                          )}
                          {m.basis && cell?.days > 0 && (
                            <small>
                              {numbers.format(cell.numerator)} /{" "}
                              {numbers.format(cell.denominator)}
                            </small>
                          )}
                          {cell?.days > 0 && cell.days < expectedDays && (
                            <small>
                              {cell.days} of {expectedDays} days
                            </small>
                          )}
                        </TableCell>
                      );
                    })}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
          <p className="pa-footnote">
            {visible.length === 1
              ? "Select another variant to compare."
              : "Changes compare matching reporting days."}
            {visible.length > 1 &&
              shown.some((m) => m.format === "percent") &&
              " Rate differences use percentage points (pp)."}
          </p>
        </>
      ) : (
        <div className="pa-blank" role="status">
          <GitCompareArrows />
          <h3>
            {data.excludedBeforeStart && !expectedDays
              ? "This period predates the split test"
              : "No comparison data for these metrics"}
          </h3>
        </div>
      )}
    </section>
  );
}

export default function Analysis({
  metrics = [],
  rows = [],
  events = [],
  period,
  selection,
  formatValue,
  onEdit,
  onOpenDay,
  compareData,
  mode,
  onMode,
  splitOn,
  controls,
  onClearSelection,
  initialMetricKey,
}) {
  const selected = selection instanceof Set ? selection.size : selection;
  const showVariants = splitOn && mode === "variants";
  const trends = (
    <Trends
      metrics={metrics}
      rows={rows}
      events={events}
      period={period}
      selection={!!selected}
      formatValue={formatValue}
      onEdit={onEdit}
      onOpenDay={onOpenDay}
      initialMetricKey={initialMetricKey}
    />
  );
  return (
    <section className="pa-analysis" aria-label="Period analysis">
      <header className="pa-mast">
        <div>
          <h1>Period analysis</h1>
          <p>
            {selected
              ? "Selected daily records"
              : periodLabel(period.start, period.end, true)}{" "}
            <span aria-hidden="true">·</span> Pacific time
          </p>
        </div>
        <div className="pa-scope">{controls}</div>
      </header>
      {selected ? (
        <div className="pa-selection">
          <span>
            {typeof selected === "number"
              ? selected + " selected " + (selected === 1 ? "day" : "days")
              : "Showing selected days"}
          </span>
          <Button size="sm" variant="ghost" onClick={onClearSelection}>
            Clear selection
          </Button>
        </div>
      ) : null}
      {splitOn ? (
        <Tabs
          value={showVariants ? "variants" : "trends"}
          onValueChange={onMode}
          className="pa-tabs"
        >
          <TabsList aria-label="Analysis mode">
            <TabsTrigger value="trends">
              <ChartNoAxesColumn /> Metric trends
            </TabsTrigger>
            <TabsTrigger value="variants">
              <GitCompareArrows /> Compare variants
            </TabsTrigger>
          </TabsList>
          <TabsContent forceMount value="trends">
            {trends}
          </TabsContent>
          <TabsContent forceMount value="variants">
            <Variants data={compareData} />
          </TabsContent>
        </Tabs>
      ) : (
        trends
      )}
    </section>
  );
}
