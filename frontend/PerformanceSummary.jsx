import { useState } from "react";
import FunnelBreakdown from "./FunnelBreakdown.jsx";
import PeriodChart from "./PeriodChart.jsx";
import { DAY, periodLabel } from "./reporting-period.js";
import "./performance-summary.css";

const fullDay = new Intl.DateTimeFormat("en-US", { weekday: "short", month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
const shortDay = new Intl.DateTimeFormat("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });

function Chevron({ direction = "down" }) {
  const paths = { down: "m4 6 4 4 4-4", previous: "m10 3-5 5 5 5", next: "m6 3 5 5-5 5" };
  return <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true" fill="none" stroke="currentColor"
    strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round"><path d={paths[direction]} /></svg>;
}

function MetricChange({ metric }) {
  if (metric.delta == null) return metric.comparisonNote && <span className="trend-coverage">{metric.comparisonNote}</span>;
  return <span className="trend-change" title={metric.priorLabel + " · " + metric.priorTotal}>
    <b>{metric.delta > 0 ? "+" : ""}{metric.delta.toLocaleString("en-US", { maximumFractionDigits: 1 })}%</b> vs. prior
  </span>;
}

function metricName(metric) {
  return metric.agg === "avg" ? metric.label + " (avg)" : metric.label;
}

function MetricHeader({ metrics, active, onChange, selection, period, canCompare, showPrior, onTogglePrior }) {
  const hasStrip = metrics.length > 1 && metrics.length <= 5;
  const priorChartEnd = Math.min(period.priorEnd, period.today - (period.length + 1) * DAY);
  return <header className={"trend-heading" + (hasStrip ? " has-strip" : "")}>
    {hasStrip && <div className="trend-strip" role="group" aria-label="Choose a metric to analyze" style={{ "--metric-count": metrics.length }}>
      {metrics.map(metric => <button key={metric.id} type="button" aria-label={`Chart ${metricName(metric)}, ${metric.value}`}
        aria-pressed={metric.id === active.id} onClick={() => onChange(metric.id)}>
        <span className="trend-name">{metricName(metric)}</span>
        <strong>{metric.value}</strong>
        <MetricChange metric={metric} />
      </button>)}
    </div>}
    <div className="trend-choose">
      {metrics.length > 1 ? <label className="trend-select">
        <span aria-hidden="true">{metricName(active)}</span><Chevron />
        <select aria-label="Choose chart metric" value={active.id} onChange={event => onChange(event.target.value)}>
          {metrics.map(metric => <option key={metric.id} value={metric.id}>{metricName(metric)} · {metric.value}</option>)}
        </select>
      </label> : <span className="trend-single">{metricName(active)}</span>}
    </div>
    <div className="trend-total"><strong>{active.value}</strong><MetricChange metric={active} /></div>
    <p className="trend-freshness" aria-live="polite">{active.coverage}</p>
    <div className="trend-key">
      <span><i aria-hidden="true" />{selection ? "Selected days" : periodLabel(period.start, period.end)}</span>
      {canCompare && showPrior && <span><i className="trend-prior-line" aria-hidden="true" />{periodLabel(period.priorStart, priorChartEnd)}</span>}
    </div>
    {canCompare && <label className="trend-compare">
      <input type="checkbox" aria-label="Compare periods" checked={showPrior} onChange={event => onTogglePrior(event.target.checked)} />
      <span className="trend-switch" aria-hidden="true" /><span>Compare periods</span>
    </label>}
  </header>;
}

function DayInspector({ metrics, day, reported, formatValue, onSelect, onOpenDay }) {
  if (!day || !reported.length) return null;
  const descending = [...reported].reverse();
  const previous = descending.find(d => d.time < day.time);
  const next = reported.find(d => d.time > day.time);
  return <section className="day-inspector" aria-label="Day detail">
    <header className="inspect-bar">
      <h2>Day detail</h2>
      <div className="inspect-nav" role="group" aria-label="Change reporting day">
        <button type="button" className="inspect-step" aria-label="Inspect previous day" title="Previous reported day" disabled={!previous}
          onClick={() => onSelect(previous.date)}><Chevron direction="previous" /></button>
        <label className="inspect-date">
          <span className="inspect-date-caption" aria-hidden="true">{day.isToday && day.available ? "Today so far · PT" : "Day detail"}</span>
          <span className="inspect-date-value" aria-hidden="true"><time dateTime={new Date(day.time).toISOString().slice(0, 10)}>
            <span className="inspect-long">{fullDay.format(day.time)}</span><span className="inspect-short">{shortDay.format(day.time)}</span>
          </time><Chevron /></span>
          <select aria-label="Inspect a reporting day" value={day.date} onChange={event => onSelect(event.target.value)}>
            {!day.available && <option value={day.date}>{fullDay.format(day.time)} · no record</option>}
            {descending.map(d => <option key={d.date} value={d.date}>{fullDay.format(d.time)}{d.isToday ? " · Today so far · PT" : ""}</option>)}
          </select>
        </label>
        <button type="button" className="inspect-step" aria-label="Inspect next day" title="Next reported day" disabled={!next}
          onClick={() => onSelect(next.date)}><Chevron direction="next" /></button>
      </div>
      <button type="button" className="inspect-open" disabled={!day.available} aria-label="Open daily record" onClick={event => {
        // Touch browsers can activate a button without focusing it. Give the native dialog a return target.
        event.currentTarget.focus({ preventScroll: true });
        onOpenDay(day);
      }}>
        Full record <svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d="M2.5 8h10M8 3.5l4.5 4.5L8 12.5" /></svg>
      </button>
    </header>
    <table className="inspect-values" aria-label="Daily metric values" role="table">
      <tbody role="rowgroup">{metrics.map(metric => {
        const value = metric.days.find(d => d.date === day.date)?.value;
        return <tr key={metric.id} role="row"><th scope="row" role="rowheader">{metric.label}</th><td role="cell">{value == null ? "—" : formatValue(value, metric.format)}</td></tr>;
      })}</tbody>
    </table>
  </section>;
}

export default function PerformanceSummary({ metrics, rows, events, period, selection, formatValue, onOpenDay, onEdit }) {
  const [metricId, setMetricId] = useState("");
  const [inspected, setInspected] = useState(null);
  const [showPrior, setShowPrior] = useState(true);
  const active = metrics.find(metric => metric.id === metricId) || metrics[0];
  const reported = (active?.days || []).filter(day => day.available);
  const day = active?.days.find(item => item.date === inspected)
    || reported.filter(item => item.value != null).at(-1) || reported.at(-1);
  const canCompare = !selection && !!active?.days.some(item => item.priorValue != null);

  return <div className="analysis-workspace">
    <section className="timeline-panel" aria-label="Metric trend">
      {active ? <>
        <MetricHeader metrics={metrics} active={active} onChange={setMetricId} selection={selection} period={period}
          canCompare={canCompare} showPrior={showPrior} onTogglePrior={setShowPrior} />
        <div className="trend-plot"><PeriodChart days={active.days} selectedDate={day?.date || ""} onSelect={setInspected}
          formatValue={value => formatValue(value, active.format)} currency={active.format === "currency"} compare={canCompare && showPrior} label={active.label} /></div>
      </> : <div className="no-report-metrics"><p>No summary metrics are available for this selection.</p><button type="button" onClick={onEdit}>Configure metrics</button></div>}
    </section>
    <DayInspector day={day} reported={reported} metrics={metrics} formatValue={formatValue} onSelect={setInspected}
      onOpenDay={item => onOpenDay(item.date, { key: active.key, label: metricName(active), value: item.value == null ? "—" : formatValue(item.value, active.format) })} />
    <FunnelBreakdown rows={rows} events={events} />
  </div>;
}
