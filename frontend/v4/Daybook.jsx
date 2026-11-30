import { useEffect, useId, useMemo, useState } from "react";
import {
  Activity,
  ArrowDownRight,
  ArrowUpRight,
  BarChart3,
  CalendarDays,
  ChevronLeft,
  ChevronRight,
  CircleDollarSign,
  GitCompareArrows,
  LayoutGrid,
  UserRoundCheck,
  Clock3,
  FileText,
  MousePointer2,
  Pencil,
  ShoppingBag,
  UsersRound,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import VariantComparison from "./VariantComparison";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Calendar } from "@/components/ui/calendar";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover";
import { DAY, dayKey, dayTime } from "../reporting-period";
import "./daybook.css";

const dateFormat = (options) =>
  new Intl.DateTimeFormat("en-US", { timeZone: "UTC", ...options });
const longDate = dateFormat({
  weekday: "long",
  month: "long",
  day: "numeric",
  year: "numeric",
});
const phoneDate = dateFormat({
  weekday: "short",
  month: "short",
  day: "numeric",
  year: "numeric",
});
const shortDate = dateFormat({ month: "short", day: "numeric" });
const weekDay = dateFormat({ weekday: "short" });
const countFormat = new Intl.NumberFormat("en-US", {
  maximumFractionDigits: 2,
});
const currencyFormat = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
});
const compactCount = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
});

function localDate(utcTime) {
  const day = new Date(utcTime);
  return new Date(
    day.getUTCFullYear(),
    day.getUTCMonth(),
    day.getUTCDate(),
    12,
  );
}

function numericValue(row, key) {
  if (!row) return null;
  const value =
    key === "total_purchases"
      ? (row.total_purchases ?? row.purchases)
      : row[key];
  if (value == null || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

function formatValue(value, key) {
  if (value == null) return "—";
  return (key === "fb_spend" ? currencyFormat : countFormat).format(value);
}

function getHeadlineMetrics(events, columns) {
  const funnelEvents = events.filter(
    (event) =>
      event.column_name &&
      !["purchases", "total_purchases", "fb_spend"].includes(event.column_name),
  );
  const lead =
    funnelEvents.find((event) => /regist/i.test(event.column_name)) ??
    funnelEvents[0];
  const next =
    funnelEvents.find(
      (event) => event !== lead && /attend/i.test(event.column_name),
    ) ?? funnelEvents.find((event) => event !== lead);
  const definitions = [];
  if (lead)
    definitions.push({
      key: lead.column_name,
      label: lead.display_label,
      Icon: UsersRound,
    });
  if (next)
    definitions.push({
      key: next.column_name,
      label: next.display_label,
      Icon: /attend/i.test(next.column_name) ? UserRoundCheck : Activity,
    });
  definitions.push({
    key: "total_purchases",
    label: "Purchases",
    Icon: ShoppingBag,
  });
  if (columns.some((column) => column.key === "fb_spend"))
    definitions.push({
      key: "fb_spend",
      label: "Ad spend",
      Icon: CircleDollarSign,
    });
  if (
    definitions.length < 4 &&
    columns.some((column) => column.key === "reg_page_visits")
  ) {
    definitions.push({
      key: "reg_page_visits",
      label: "Registration-page visitors",
      Icon: MousePointer2,
    });
  }
  return definitions;
}

function usePhoneLayout() {
  const query = "(max-width: 735px)";
  const [phone, setPhone] = useState(() => window.matchMedia(query).matches);
  useEffect(() => {
    const media = window.matchMedia(query);
    const update = () => setPhone(media.matches);
    update();
    media.addEventListener("change", update);
    return () => media.removeEventListener("change", update);
  }, []);
  return phone;
}

function DateNavigation({
  selected,
  todayTime,
  firstTime,
  onSelect,
  variantControl,
  phone,
  status,
}) {
  const [calendarOpen, setCalendarOpen] = useState(false);
  const dateId = useId();
  const pageSize = 7;
  // Page the strip backwards from today's business date.
  // Stepping a single day keeps the remaining targets stationary within the page.
  const pageEnd =
    todayTime -
    Math.floor((todayTime - selected) / DAY / pageSize) * pageSize * DAY;
  const days = Array.from(
    { length: pageSize },
    (_, i) => pageEnd - (pageSize - 1 - i) * DAY,
  );
  const datePicker = (
    <Popover open={calendarOpen} onOpenChange={setCalendarOpen}>
      <PopoverTrigger asChild>
        <Button
          variant="outline"
          className="db-jump"
          aria-label="Jump to date"
          aria-describedby={phone ? dateId : undefined}
        >
          <CalendarDays size={16} aria-hidden="true" />
          {phone ? (
            <span
              className="db-jump-copy"
              id={dateId}
              aria-live="polite"
              aria-atomic="true"
            >
              <time
                dateTime={new Date(selected).toISOString().slice(0, 10)}
                aria-current="date"
                aria-label={longDate.format(selected)}
              >
                {phoneDate.format(selected)}
              </time>
              <span className="db-jump-meta">
                {status}
                <span>Pacific time</span>
              </span>
            </span>
          ) : (
            <span>Jump to date</span>
          )}
        </Button>
      </PopoverTrigger>
      <PopoverContent align="end" className="db-calendar-pop">
        <Calendar
          mode="single"
          selected={localDate(selected)}
          defaultMonth={localDate(selected)}
          today={localDate(todayTime)}
          startMonth={localDate(firstTime)}
          endMonth={localDate(todayTime)}
          disabled={{
            before: localDate(firstTime),
            after: localDate(todayTime),
          }}
          autoFocus
          onSelect={(date) => {
            if (date) {
              onSelect(dayTime(date));
              setCalendarOpen(false);
            }
          }}
        />
        <div className="db-calendar-foot">
          <Button
            size="sm"
            variant="ghost"
            onClick={() => {
              onSelect(todayTime);
              setCalendarOpen(false);
            }}
          >
            Go to today
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
  return (
    <>
      <header className="db-mast">
        <div>
          <h1>Daily brief</h1>
          {!phone && (
            <div className="db-dateline" aria-live="polite" aria-atomic="true">
              <span>{longDate.format(selected)}</span>
              <span className="db-zone">Pacific time</span>
            </div>
          )}
        </div>
        <div className="db-mast-tools">
          {variantControl}
          {!phone && datePicker}
        </div>
      </header>
      <nav className="db-days" aria-label="Browse daily briefs">
        <Button
          variant="ghost"
          className="db-step"
          aria-label="Previous day"
          disabled={selected <= firstTime}
          onClick={() => onSelect(selected - DAY)}
        >
          <ChevronLeft aria-hidden="true" />
        </Button>
        {phone ? (
          datePicker
        ) : (
          <div className="db-day-list" style={{ "--db-page-size": pageSize }}>
            {days.map((time) => (
              <button
                className="db-date"
                type="button"
                key={time}
                aria-label={longDate.format(time)}
                aria-current={time === selected ? "date" : undefined}
                disabled={time < firstTime}
                onClick={() => onSelect(time)}
              >
                <span className="db-dow">{weekDay.format(time)}</span>
                <span className="db-day-number">
                  {new Date(time).getUTCDate()}
                </span>
                {time === todayTime && (
                  <span className="db-today" aria-label="Today">
                    Today
                  </span>
                )}
              </button>
            ))}
          </div>
        )}
        <Button
          variant="ghost"
          className="db-step"
          aria-label="Next day"
          disabled={selected >= todayTime}
          onClick={() => onSelect(selected + DAY)}
        >
          <ChevronRight aria-hidden="true" />
        </Button>
      </nav>
    </>
  );
}

function MiniSeries({ values }) {
  const max = Math.max(1, ...values.filter((value) => value !== null));
  return (
    <span className="db-mini" aria-hidden="true">
      {values.map((value, i) => (
        <span
          key={i}
          data-missing={value === null || undefined}
          style={{
            height: value == null ? 0 : `max(2px, ${(value / max) * 100}%)`,
          }}
        />
      ))}
    </span>
  );
}

function HeadlineMetric({
  metric,
  row,
  previousRow,
  isToday,
  series,
  active,
  onClick,
}) {
  const number = numericValue(row, metric.key);
  const prev = numericValue(previousRow, metric.key);
  const hasChange = !isToday && number !== null && prev !== null && prev !== 0;
  const delta = hasChange ? (100 * (number - prev)) / Math.abs(prev) : null;
  const trendIcon =
    delta > 0 ? <ArrowUpRight /> : delta < 0 ? <ArrowDownRight /> : null;
  return (
    <button
      type="button"
      className="db-kpi"
      aria-pressed={active}
      aria-label={`Show ${metric.label} trend, ${formatValue(number, metric.key)}`}
      onClick={onClick}
    >
      <span className="db-kpi-label">
        <metric.Icon aria-hidden="true" size={15} />
        {metric.label}
      </span>
      <span className="db-kpi-main">
        <strong>{formatValue(number, metric.key)}</strong>
        <MiniSeries values={series} />
      </span>
      <span className="db-kpi-note">
        {hasChange ? (
          <>
            {trendIcon}
            {Math.abs(delta).toLocaleString("en-US", {
              maximumFractionDigits: 1,
            })}
            % {delta === 0 ? "change" : delta > 0 ? "higher" : "lower"} vs prior
            day
          </>
        ) : (
          <>
            Prior day <b>{formatValue(prev, metric.key)}</b>
          </>
        )}
      </span>
    </button>
  );
}

function niceLimit(max) {
  if (max <= 2) return 2;
  const magnitude = 10 ** Math.floor(Math.log10(max));
  return (
    ([1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find(
      (step) => max <= step * magnitude,
    ) ?? 10) * magnitude
  );
}

function DailyTrend({ metric, history, selected, todayTime, onOpenAnalysis }) {
  const chartId = useId();
  const [hovered, setHovered] = useState(null);
  const observed = history.map((point) => numericValue(point.row, metric.key));
  const maximum = niceLimit(Math.max(0, ...observed.filter((v) => v !== null)));
  const focusIndex = hovered === null ? history.length - 1 : hovered;
  const focusDay = history[focusIndex];
  const axisLabel = (n) =>
    (metric.key === "fb_spend" ? "$" : "") + compactCount.format(n);
  return (
    <section className="db-panel db-trend" aria-labelledby={chartId}>
      <div className="db-panel-heading">
        <div>
          <h2 id={chartId}>{metric.label} trend</h2>
          <p>14 days ending {shortDate.format(selected)}</p>
        </div>
        <Button
          variant="outline"
          size="sm"
          className="db-analysis-action"
          onClick={() => onOpenAnalysis(metric.key, dayKey(selected))}
        >
          <BarChart3 size={14} aria-hidden="true" />
          Analysis
        </Button>
      </div>
      <span id={chartId + "-instructions"} className="sr-only">
        Use the left and right arrow keys to inspect the daily values.
      </span>
      <div
        className="db-chart"
        role="group"
        aria-label={`${metric.label} by day`}
        aria-describedby={chartId + "-instructions"}
      >
        <div className="db-chart-grid" aria-hidden="true">
          {[maximum, maximum / 2, 0].map((value) => (
            <span key={value}>
              <b>{axisLabel(value)}</b>
              <i />
            </span>
          ))}
        </div>
        <div
          className="db-bars"
          onMouseLeave={() => setHovered(null)}
          onKeyDown={(event) => {
            const bars = Array.from(event.currentTarget.children);
            const index = bars.indexOf(event.target);
            const target = {
              ArrowLeft: Math.max(0, index - 1),
              ArrowRight: Math.min(bars.length - 1, index + 1),
              Home: 0,
              End: bars.length - 1,
            }[event.key];
            if (target === undefined || index < 0) return;
            event.preventDefault();
            bars[target].focus();
          }}
        >
          {history.map(({ time }, i) => {
            const value = observed[i];
            return (
              <button
                key={time}
                type="button"
                aria-label={`${shortDate.format(time)}, ${metric.label}: ${value === null ? "unavailable" : formatValue(value, metric.key)}`}
                tabIndex={i === focusIndex ? 0 : -1}
                aria-describedby={
                  hovered === i ? chartId + "-value" : undefined
                }
                data-active={i === focusIndex || undefined}
                onFocus={() => setHovered(i)}
                onBlur={() => setHovered(null)}
                onMouseEnter={() => setHovered(i)}
                onClick={() => setHovered(i)}
              >
                {value === null ? (
                  <span className="db-bar-gap" />
                ) : (
                  <span
                    className="db-bar"
                    data-partial={time === todayTime || undefined}
                    style={{
                      height: `max(${value === 0 ? 2 : 3}px, ${Math.min(100, (value / maximum) * 100)}%)`,
                    }}
                  />
                )}
              </button>
            );
          })}
        </div>
        <div className="db-x-axis" aria-hidden="true">
          {history.map((p, i) => (
            <span key={p.time}>
              {[0, 4, 9, 13].includes(i) ? shortDate.format(p.time) : ""}
            </span>
          ))}
        </div>
      </div>
      <div className="db-chart-foot" id={chartId + "-value"} aria-live="polite">
        <span>
          <i aria-hidden="true" />
          {shortDate.format(focusDay.time)}
          {focusDay.time === todayTime ? " so far" : ""}
        </span>
        <strong>
          {observed[focusIndex] === null
            ? "No reported value"
            : formatValue(observed[focusIndex], metric.key)}
        </strong>
      </div>
    </section>
  );
}

function EventVolume({ events, row }) {
  const titleId = useId();
  const byKey = new Map(
    events
      .filter(
        (e) =>
          e.column_name !== "purchases" && e.column_name !== "total_purchases",
      )
      .map((e) => [e.column_name, e.display_label || e.column_name]),
  );
  byKey.set("total_purchases", "Purchases");
  const stages = [...byKey].map(([key, label]) => ({
    key,
    label,
    value: numericValue(row, key),
  }));
  const max = Math.max(1, ...stages.map((event) => event.value ?? 0));
  return (
    <section className="db-panel db-volume" aria-labelledby={titleId}>
      <div className="db-panel-heading">
        <div>
          <h2 id={titleId}>Event volume</h2>
          <p>People per event on this day</p>
        </div>
      </div>
      <dl>
        {stages.map(({ key, label, value }) => (
          <div key={key} className="db-stage">
            <dt>{label}</dt>
            <dd>
              {formatValue(value, key)}
              <span className="db-track" aria-hidden="true">
                <span style={{ width: `${(100 * (value ?? 0)) / max}%` }} />
              </span>
            </dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

function DayDetail({
  row,
  columns,
  getValues,
  isAdmin,
  onEditDay,
  onOpenRecords,
  leadingKey,
  leadingLabel,
}) {
  const [expanded, setExpanded] = useState(!!(leadingKey || leadingLabel));
  const regionId = useId();
  const decorated = columns.filter(
    (column) =>
      column.key !== "purchases" ||
      !columns.some((other) => other.key === "total_purchases"),
  );
  const leading = decorated.find((column) =>
    leadingKey
      ? column.key === leadingKey
      : leadingLabel && column.label === leadingLabel,
  );
  const ordered = leading
    ? [leading, ...decorated.filter((column) => column !== leading)]
    : decorated;
  const values = row ? getValues(row, decorated) : {};
  return (
    <section className="db-details">
      <div className="db-detail-head">
        <button
          type="button"
          className="db-detail-toggle"
          aria-expanded={expanded}
          aria-controls={regionId}
          onClick={() => setExpanded(!expanded)}
        >
          <span className="db-detail-symbol">
            <FileText size={19} aria-hidden="true" />
          </span>
          <span>
            <strong>Daily record</strong>
            <small>{decorated.length} metrics</small>
          </span>
          <ChevronRight
            className="db-detail-chevron"
            aria-hidden="true"
            size={16}
          />
        </button>
        <div className="db-record-tools">
          {isAdmin && row && (
            <Button
              className="db-foot-button"
              size="sm"
              variant="ghost"
              onClick={() => onEditDay(row)}
            >
              <Pencil size={14} />
              Edit entry
            </Button>
          )}
          <Button
            className="db-foot-button"
            size="sm"
            variant="outline"
            onClick={onOpenRecords}
          >
            All records
          </Button>
        </div>
      </div>
      {expanded && (
        <div id={regionId} className="db-detail-body">
          {ordered.length ? (
            <dl>
              {ordered.map((column) => (
                <div
                  key={column.key}
                  className={
                    column === leading
                      ? "col-span-full rounded-md bg-indigo-50 px-2"
                      : undefined
                  }
                >
                  <dt>
                    {column.key === "fb_spend" ? "Ad spend" : column.label}
                    {column === leading && (
                      <span className="ml-2 text-xs text-indigo-800">
                        From analysis
                      </span>
                    )}
                  </dt>
                  <dd>
                    {column.type !== "custom" &&
                    numericValue(row, column.key) === null
                      ? "—"
                      : values[column.key]}
                  </dd>
                </div>
              ))}
            </dl>
          ) : (
            <p>No metrics are visible for this lens.</p>
          )}
        </div>
      )}
    </section>
  );
}

export default function Daybook({
  rows = [],
  today,
  columns = [],
  getValues,
  events = [],
  onOpenRecords,
  onOpenAnalysis,
  onEditDay,
  isAdmin,
  variantControl,
  selectedDay,
  onSelectDay,
  initialMetricKey,
  leadingMetric,
  mode,
  onMode,
  comparePeriod,
}) {
  const phone = usePhoneLayout();
  const todayTime = dayTime(today);
  const firstTime = rows.length
    ? Math.min(todayTime, dayTime(rows.at(-1).date))
    : todayTime;
  const selected = Math.max(
    firstTime,
    Math.min(todayTime, dayTime(selectedDay || today)),
  );
  const records = useMemo(
    () => new Map(rows.map((row) => [dayTime(row.date), row])),
    [rows],
  );
  const metrics = getHeadlineMetrics(events, columns);
  const incomingKey = initialMetricKey ?? leadingMetric?.key;
  const requestedKey =
    incomingKey === "purchases" ? "total_purchases" : incomingKey;
  const headline = metrics.find((item) =>
    requestedKey
      ? item.key === requestedKey
      : leadingMetric?.label === item.label,
  );
  const [activeMetric, setActiveMetric] = useState(headline?.key);
  useEffect(() => {
    setActiveMetric(headline?.key);
  }, [headline?.key]);
  const metric = metrics.find((m) => m.key === activeMetric) || metrics[0];
  const leadDetail = !headline && !!(requestedKey || leadingMetric?.label);
  const history = Array.from({ length: 14 }, (_, index) => {
    const time = selected - (13 - index) * DAY;
    return { time, row: records.get(time) };
  });
  const row = records.get(selected);
  const dayDetail = row && (
    <DayDetail
      key={selected + (requestedKey ?? leadingMetric?.label ?? "")}
      row={row}
      columns={columns}
      getValues={getValues}
      isAdmin={isAdmin}
      onEditDay={onEditDay}
      onOpenRecords={onOpenRecords}
      leadingKey={leadDetail ? requestedKey : undefined}
      leadingLabel={leadDetail ? leadingMetric?.label : undefined}
    />
  );
  const comparison = useMemo(
    () =>
      mode === "variants" && comparePeriod
        ? comparePeriod({
            start: selected,
            end: selected,
            length: 1,
            today: todayTime,
          })
        : null,
    [comparePeriod, mode, selected, todayTime],
  );
  const status = selected === todayTime && row && (
    <span className="db-progress">
      <span aria-hidden="true" />
      Day in progress
    </span>
  );
  const overview = row ? (
    <>
      <div
        className="db-metrics"
        style={{ "--db-metric-count": metrics.length }}
        role="group"
        aria-label="Daily metrics, select a metric to chart"
      >
        {metrics.map((item) => (
          <HeadlineMetric
            key={item.key}
            metric={item}
            row={row}
            previousRow={records.get(selected - DAY)}
            isToday={selected === todayTime}
            active={metric.key === item.key}
            onClick={() => setActiveMetric(item.key)}
            series={history
              .slice(-10)
              .map((point) => numericValue(point.row, item.key))}
          />
        ))}
      </div>
      {leadDetail && dayDetail}
      <div className="db-panels">
        <EventVolume events={events} row={row} />
        <DailyTrend
          key={metric.key + selected}
          metric={metric}
          history={history}
          selected={selected}
          todayTime={todayTime}
          onOpenAnalysis={onOpenAnalysis}
        />
      </div>
      {!leadDetail && dayDetail}
    </>
  ) : (
    <div className="db-empty" role="status">
      <Clock3 aria-hidden="true" size={23} />
      <h2>No report for {shortDate.format(selected)}</h2>
      <p>
        {rows.length
          ? "Choose another date to see its daily metrics."
          : "Daily records will appear here as data arrives."}
      </p>
      {rows.length > 0 && (
        <Button variant="outline" onClick={() => onSelectDay(rows[0].date)}>
          Latest reported day
        </Button>
      )}
    </div>
  );
  return (
    <article className="daybook">
      <DateNavigation
        phone={phone}
        status={status}
        selected={selected}
        todayTime={todayTime}
        firstTime={firstTime}
        variantControl={comparison ? null : variantControl}
        onSelect={(time) => onSelectDay(dayKey(time))}
      />
      {comparePeriod ? (
        <Tabs className="db-mode" value={mode} onValueChange={onMode}>
          <div className="db-sectionline">
            <TabsList aria-label="Daily brief view">
              <TabsTrigger value="overview">
                <LayoutGrid />
                Day at a glance
              </TabsTrigger>
              <TabsTrigger value="variants">
                <GitCompareArrows />
                Compare variants
              </TabsTrigger>
            </TabsList>
            {!phone && mode === "overview" && status}
          </div>
          <TabsContent value="overview">{overview}</TabsContent>
          <TabsContent value="variants" className="pa-analysis">
            <VariantComparison
              data={comparison}
              dayLabel={shortDate.format(selected)}
            />
          </TabsContent>
        </Tabs>
      ) : (
        <>
          <div className="db-sectionline">
            <h2>Day at a glance</h2>
            {!phone && status}
          </div>
          {overview}
        </>
      )}
    </article>
  );
}
