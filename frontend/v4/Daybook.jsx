import { useEffect, useId, useMemo, useState } from "react";
import {
  Activity,
  ArrowDownRight,
  ArrowUpRight,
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
  SlidersHorizontal,
  Pencil,
  ShoppingBag,
  UsersRound,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import VariantComparison from "./VariantComparison";
import OverviewPeriods from "./OverviewPeriods";
import OverviewTrend from "./OverviewTrend";
import { display } from "./analysis-format";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Calendar } from "@/components/ui/calendar";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover";
import { DAY, dayKey, dayTime, periodLabel } from "../reporting-period";
import "./daybook.css";
import "./overview-card-pairs.css";
import "./overview-rail.css";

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

function cardIcon(key) {
  if (/regist|enroll/i.test(key)) return UsersRound;
  if (/attend/i.test(key)) return UserRoundCheck;
  if (/spend|cost/i.test(key)) return CircleDollarSign;
  if (/purchase|sale/i.test(key)) return ShoppingBag;
  if (/visit|click/i.test(key)) return MousePointer2;
  return Activity;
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

const overviewArms = [
  ["all", "ALL", "All variants"],
  ["A", "A", "Variant A"],
  ["B", "B", "Variant B"],
  ["C", "C", "Variant C"],
  ["undetected", "U", "Undetected"],
];

function OverviewVariantRail({ selected, onToggle }) {
  const hintId = useId();
  return (
    <div className="db-arm-rail" role="group" aria-label="Overview variants" aria-describedby={hintId}>
      <span className="sr-only" id={hintId}>Choose up to two variants to compare their metrics. All shows the funnel totals.</span>
      {overviewArms.map(([id, short, name]) => (
        <button key={id} type="button" data-arm={id} aria-label={name} title={name}
          aria-pressed={id === "all" ? selected.length === 0 : selected.includes(id)}
          onClick={() => onToggle(id)}>
          {short}
        </button>
      ))}
    </div>
  );
}

function DateNavigation({
  selected,
  todayTime,
  firstTime,
  onSelect,
  selectedVariants,
  onToggleVariant,
  showVariantRail,
  phone,
  period,
  filter,
  onPeriodChange,
}) {
  const single = filter === "day";
  const [calendarOpen, setCalendarOpen] = useState(false);
  const dateId = useId();
  const pageSize = 3;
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
    <Popover open={single && calendarOpen} onOpenChange={setCalendarOpen}>
      <PopoverTrigger asChild>
        <Button
          variant="outline"
          className="db-jump"
          aria-label="Jump to date"
          aria-describedby={phone ? dateId : undefined}
        >
          <CalendarDays size={16} aria-hidden="true" />
          {phone ? (
            <time className="db-jump-date" id={dateId} dateTime={new Date(selected).toISOString().slice(0, 10)}
              aria-label={longDate.format(selected) + ", Pacific time"} aria-live="polite">
              {shortDate.format(selected)} <small aria-hidden="true">PT</small>
            </time>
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
  const previous = (
    <Button variant="ghost" className="db-step" aria-label="Previous day"
      disabled={selected <= firstTime} onClick={() => onSelect(selected - DAY)}>
      <ChevronLeft aria-hidden="true" />
    </Button>
  );
  const next = (
    <Button variant="ghost" className="db-step" aria-label="Next day"
      disabled={selected >= todayTime} onClick={() => onSelect(selected + DAY)}>
      <ChevronRight aria-hidden="true" />
    </Button>
  );
  return (
    <>
      <header className="db-mast">
        <div>
          <h1>Overview</h1>
          {!phone && single && (
            <div className="db-dateline" aria-live="polite" aria-atomic="true">
              <span>{longDate.format(selected)}</span>
              <span className="db-zone">Pacific time</span>
            </div>
          )}
        </div>
        <OverviewPeriods filter={filter} period={period} onChange={onPeriodChange} />
        {single && <div className="db-mast-tools db-mast-date">
          {phone && previous}
          {datePicker}
          {phone && next}
        </div>}
      </header>
      <div className="db-overview-rail" data-paired={showVariantRail || undefined}>
        <div className="db-rail-dates">
          <div className="db-date-track" data-open={single} aria-hidden={!single || undefined} inert={!single}>
            <div className="db-date-clip">
              <nav className="db-days" aria-label="Browse overview days">
                {!phone && previous}
                <div className="db-day-list" style={{ "--db-page-size": pageSize }}>
                  {days.map(time => (
                    <button className="db-date" type="button" key={time}
                      aria-label={longDate.format(time)}
                      aria-current={time === selected ? "date" : undefined}
                      disabled={time < firstTime} onClick={() => onSelect(time)}>
                      <span className="db-dow">{time === todayTime ? "Today" : weekDay.format(time)}</span>
                      <span className="db-day-number">{new Date(time).getUTCDate()}</span>
                    </button>
                  ))}
                </div>
                {!phone && next}
              </nav>
            </div>
          </div>
          <div className="db-date-track" data-open={!single} aria-hidden={single || undefined} inert={single}>
            <div className="db-date-clip">
              <div className="db-range-span" aria-live="polite">
                <CalendarDays size={15} aria-hidden="true" />
                <span>{periodLabel(period.start, period.end, true)}</span>
                <small>Pacific time</small>
              </div>
            </div>
          </div>
        </div>
        {showVariantRail && <OverviewVariantRail selected={selectedVariants} onToggle={onToggleVariant} />}
      </div>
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

const compactArmNumber = new Intl.NumberFormat("en-US", {
  notation: "compact", maximumSignificantDigits: 3,
});
const compactArmCurrency = new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", notation: "compact", maximumSignificantDigits: 3,
});

function OverviewArmValues({ arms, format }) {
  return (
    <span className="db-arm-values" style={{ "--arm-count": arms.length }}>
      {arms.map(({ id, value, formatted, label, prior, coverage }) => {
        const compact = Number.isFinite(value) && Math.abs(value) >= 1000 && formatted.length > 7
          ? (format === "currency" ? compactArmCurrency : compactArmNumber).format(value) + (format === "percent" ? "%" : "")
          : null;
        return (
          <span key={id} className="db-arm-cell" data-variant={id} title={[label, prior, coverage].filter(Boolean).join(" · ")}>
            <span className="db-arm-label">{id === "undetected" ? "U" : id}</span>
            <strong className="db-arm-value" title={formatted} style={{ "--digits": formatted.length || 1 }}>
              <span className="db-arm-exact">{formatted}</span>
              {compact && <span className="db-arm-compact" aria-hidden="true" style={{ "--digits": compact.length }}>{compact}</span>}
            </strong>
            {(coverage || arms.length === 1) && <small className="db-arm-note">{coverage || prior}</small>}
          </span>
        );
      })}
    </span>
  );
}

function HeadlineMetric({
  metric,
  period,
  single,
  priorDay,
  series,
  active,
  onClick,
}) {
  const Icon = cardIcon(metric.key);
  const format =
    metric.formatValue || ((value) => display(value, metric.format));
  const priorLabel = single ? "Prior day" : "Prior period";
  const arms = metric.variantValues?.map(arm => ({
    ...arm,
    label: arm.id === "undetected" ? "Undetected" : "Variant " + arm.id,
    formatted: format(arm.value),
    prior: priorLabel + " " + format(arm.previous),
    coverage: !single && Number.isFinite(arm.reportedCount) && arm.reportedCount < period.length
      ? arm.reportedCount + "/" + period.length + " days" : null,
  }));
  const hasArms = !!arms?.length;
  const delta = metric.delta;
  const trendIcon =
    delta > 0 ? <ArrowUpRight /> : delta < 0 ? <ArrowDownRight /> : null;

  let comparison;
  if (Number.isFinite(delta)) {
    comparison = (
      <>
        {trendIcon}
        {delta.toLocaleString("en-US", {
          maximumFractionDigits: 1,
          signDisplay: "exceptZero",
        })}
        % vs prior {single ? "day" : "period"}
      </>
    );
  } else if (single) {
    comparison = (
      <>
        Prior day <b>{format(priorDay)}</b>
      </>
    );
  } else if (metric.reportedCount < period.length) {
    comparison = (
      <>
        {metric.reportedCount} of {period.length} days reported
      </>
    );
  } else if (period.end === period.today) {
    comparison = "Includes today so far";
  } else {
    comparison = metric.comparisonNote || (
      <>
        Prior period <b>{metric.priorTotal || "—"}</b>
      </>
    );
  }
  return (
    <button
      type="button"
      className="db-kpi"
      aria-pressed={active}
      aria-label={`Show ${metric.label} trend, ${hasArms ? arms.map(arm => arm.label + " " + arm.formatted).join(", ") : metric.value}`}
      aria-description={hasArms ? arms.map(arm => [arm.label, arm.prior, arm.coverage].filter(Boolean).join(", ")).join(". ") : undefined}
      onClick={onClick}
    >
      <span className="db-kpi-label">
        <Icon aria-hidden="true" size={15} />
        {metric.label}
      </span>
      {hasArms ? (
        <OverviewArmValues arms={arms} format={metric.format} />
      ) : (
        <>
          <span className="db-kpi-main">
            <strong style={{ "--value-length": String(metric.value).length }}>
              {metric.value}
            </strong>
            {!series.some((value) => value < 0) && <MiniSeries values={series} />}
          </span>
          <span className="db-kpi-note">{comparison}</span>
        </>
      )}
    </button>
  );
}

function EventVolume({ events, rows, single, combinedLabel }) {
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
  const stages = [...byKey].map(([key, label]) => {
    const observed = rows
      .map((row) => numericValue(row, key))
      .filter(Number.isFinite);
    return {
      key,
      label,
      value: observed.length
        ? observed.reduce((sum, value) => sum + value, 0)
        : null,
    };
  });
  const max = Math.max(1, ...stages.map((event) => event.value ?? 0));
  return (
    <section className="db-panel db-volume" aria-labelledby={titleId}>
      <div className="db-panel-heading">
        <div>
          <h2 id={titleId}>Event volume</h2>
          <p>
            {single
              ? "People per event on this day"
              : `Totals from ${rows.length} reported ${rows.length === 1 ? "day" : "days"}`}
            {combinedLabel && " · " + combinedLabel}
          </p>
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
  combinedLabel,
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
              className="db-foot-button db-edit-entry"
              size="sm"
              variant="ghost"
              aria-label="Edit entry"
              title="Edit entry"
              onClick={() => onEditDay(row)}
            >
              <Pencil size={14} />
              <span>Edit entry</span>
            </Button>
          )}
          <Button
            className="db-foot-button"
            size="sm"
            variant="outline"
            onClick={() => onOpenRecords()}
          >
            All records
          </Button>
        </div>
      </div>
      {expanded && (
        <div id={regionId} className="db-detail-body">
          {combinedLabel && <p className="db-detail-scope">{combinedLabel}</p>}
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

function PeriodRecords({
  rows,
  combinedLabel,
  period,
  metric,
  onSelect,
  getCardValue,
  onOpenRecords,
}) {
  const [expanded, setExpanded] = useState(false);
  const regionId = useId();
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
            <strong>Daily records</strong>
            <small>
              {rows.length} of {period.length} days reported
            </small>
          </span>
          <ChevronRight
            className="db-detail-chevron"
            aria-hidden="true"
            size={16}
          />
        </button>
        <Button
          variant="outline"
          size="sm"
          className="db-foot-button"
          onClick={onOpenRecords}
        >
          All records
        </Button>
      </div>
      {expanded && (
        <div id={regionId} className="db-period-records">
          {combinedLabel && <p className="db-detail-scope">{combinedLabel}</p>}
          <div className="db-period-record-head">
            <span>Reporting day</span>
            <span>{metric?.label}</span>
          </div>
          {rows.map((row) => (
            <button
              key={row.date}
              type="button"
              onClick={() => onSelect(row.date)}
            >
              <span>{phoneDate.format(dayTime(row.date))}</span>
              <span>
                {metric && metric.formatValue(getCardValue(metric, row))}
                <ChevronRight size={14} aria-hidden="true" />
              </span>
            </button>
          ))}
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
  selectedVariants = [],
  onToggleVariant,
  selectedDay,
  onSelectDay,
  initialMetricKey,
  leadingMetric,
  mode,
  onMode,
  comparePeriod,
  metricPreference,
  variantPreference,
  period: providedPeriod,
  periodFilter = "day",
  onPeriodChange,
  headlineCards = [],
  onEditCards,
  getCardValue,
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
  const single = periodFilter === "day";
  const period = providedPeriod ?? {
    start: selected,
    end: selected,
    length: 1,
    today: todayTime,
  };
  const records = useMemo(
    () => new Map(rows.map((row) => [dayTime(row.date), row])),
    [rows],
  );
  const inRange = rows.filter((row) => {
    const time = dayTime(row.date);
    return time >= period.start && time <= period.end;
  });
  const canonical = (key) => (key === "purchases" ? "total_purchases" : key);
  const requestedKey = canonical(initialMetricKey ?? leadingMetric?.key);
  const requested = headlineCards.find((card) =>
    requestedKey
      ? canonical(card.key) === requestedKey
      : leadingMetric?.label === card.label,
  );
  const [activeKey, setActiveKey] = useState(requested?.key);
  useEffect(() => setActiveKey(requested?.key), [requested?.key]);
  const metric =
    headlineCards.find((card) => card.key === activeKey) ?? headlineCards[0];
  const leadDetail =
    single && !requested && !!(requestedKey || leadingMetric?.label);
  const row = records.get(period.end);
  const read = getCardValue ?? ((card, row) => numericValue(row, card.key));
  const priorRow = records.get(period.start - DAY);
  const miniLength = single ? 10 : Math.min(period.length, 10);
  const miniRows = Array.from({ length: miniLength }, (_, i) =>
    records.get(period.end - (miniLength - 1 - i) * DAY),
  );
  const selectRecord = (date) => {
    if (!single) onPeriodChange("day");
    onSelectDay(date);
  };
  const combinedLabel = selectedVariants.length === 2
    ? selectedVariants.map(id => id === "undetected" ? "U" : id).join(" + ") + " combined"
    : null;
  const details = single ? (
    row && (
      <DayDetail
        combinedLabel={combinedLabel}
        key={period.end + (requestedKey ?? leadingMetric?.label ?? "")}
        row={row}
        columns={columns}
        getValues={getValues}
        isAdmin={isAdmin}
        onEditDay={onEditDay}
        onOpenRecords={onOpenRecords}
        leadingKey={leadDetail ? requestedKey : undefined}
        leadingLabel={leadDetail ? leadingMetric?.label : undefined}
      />
    )
  ) : (
    <PeriodRecords
      combinedLabel={combinedLabel}
      key={period.start + "-" + period.end}
      rows={inRange}
      period={period}
      metric={metric}
      getCardValue={read}
      onSelect={selectRecord}
      onOpenRecords={() => onOpenRecords(period, periodFilter)}
    />
  );
  const comparison = useMemo(
    () => (mode === "variants" && comparePeriod ? comparePeriod(period) : null),
    [mode, comparePeriod, period.start, period.end, period.today],
  );
  const edit = (
    <Button
      variant="ghost"
      size="sm"
      className="db-edit-cards"
      aria-label="Edit cards"
      onClick={onEditCards}
    >
      <SlidersHorizontal aria-hidden="true" />
      <span>Edit cards</span>
    </Button>
  );
  const overview = inRange.length ? (
    <>
      {headlineCards.length ? (
        <div
          className="db-metrics"
          data-density={headlineCards.length > 6 ? "dense" : headlineCards.length > 4 ? "compact" : undefined}
          role="group"
          aria-label={
            (single ? "Daily" : "Period") + " metrics, select a metric to chart"
          }
        >
          {headlineCards.map((card) => (
            <HeadlineMetric
              key={card.key}
              metric={card}
              period={period}
              single={single}
              priorDay={priorRow ? read(card, priorRow) : null}
              series={miniRows.map((row) => (row ? read(card, row) : null))}
              active={metric === card}
              onClick={() => setActiveKey(card.key)}
            />
          ))}
        </div>
      ) : (
        <p className="db-no-cards">
          No metric cards selected. Choose cards with Edit cards.
        </p>
      )}
      {leadDetail && details}
      <div className={"db-panels" + (!metric ? " db-events-only" : "")}>
        <EventVolume events={events} rows={inRange} single={single} combinedLabel={combinedLabel} />
        {metric && (
          <OverviewTrend
            key={[metric.key, single, period.start, period.end].join("-")}
            metric={metric}
            rows={rows}
            period={period}
            single={single}
            getCardValue={read}
            onOpenAnalysis={onOpenAnalysis}
          />
        )}
      </div>
      {!leadDetail && details}
    </>
  ) : (
    <div className="db-empty" role="status">
      <Clock3 aria-hidden="true" size={23} />
      <h2>
        {single
          ? "No report for " + shortDate.format(period.end)
          : "No reports for " + periodLabel(period.start, period.end)}
      </h2>
      <p>
        {rows.length
          ? "Choose another reporting period to see its metrics."
          : "Daily records will appear here as data arrives."}
      </p>
      {rows.length > 0 && (
        <Button variant="outline" onClick={() => selectRecord(rows[0].date)}>
          Latest reported day
        </Button>
      )}
    </div>
  );
  return (
    <article className="daybook">
      <DateNavigation
        phone={phone}
        selected={period.end}
        todayTime={todayTime}
        firstTime={firstTime}
        filter={periodFilter}
        period={period}
        onPeriodChange={onPeriodChange}
        selectedVariants={selectedVariants}
        onToggleVariant={onToggleVariant}
        showVariantRail={!!comparePeriod && mode !== "variants"}
        onSelect={(time) => onSelectDay(dayKey(time))}
      />
      {comparePeriod ? (
        <Tabs className="db-mode" value={mode} onValueChange={onMode}>
          <div className="db-sectionline">
            <div className="db-view-pill">
              <TabsList aria-label="Overview view">
                <TabsTrigger
                  value="overview"
                  aria-label={single ? "Day at a glance" : "Period at a glance"}
                >
                  <LayoutGrid />
                  {phone
                    ? "At a glance"
                    : single
                      ? "Day at a glance"
                      : "Period at a glance"}
                </TabsTrigger>
                <TabsTrigger value="variants">
                  <GitCompareArrows />
                  Compare variants
                </TabsTrigger>
              </TabsList>
              {edit}
            </div>
          </div>
          <TabsContent value="overview">{overview}</TabsContent>
          <TabsContent value="variants" className="pa-analysis">
            <VariantComparison
              data={comparison}
              metricPreference={metricPreference}
              variantPreference={variantPreference}
              dayLabel={single ? shortDate.format(period.end) : undefined}
            />
          </TabsContent>
        </Tabs>
      ) : (
        <>
          <div className="db-sectionline">
            <h2>{single ? "Day at a glance" : "Period at a glance"}</h2>
            {edit}
          </div>
          {overview}
        </>
      )}
    </article>
  );
}
