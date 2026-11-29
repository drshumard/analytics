import { useEffect, useId, useMemo, useRef, useState } from "react";
import "./period-chart.css";

const DAY = 86_400_000;
const fullDate = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", month: "short", day: "numeric", year: "numeric" });
const shortDate = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", month: "short", day: "numeric" });
const withYear = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", month: "short", day: "numeric", year: "2-digit" });
const axisNumber = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 3 });
const compactNumber = new Intl.NumberFormat("en-US", { notation: "compact", maximumSignificantDigits: 3 });

function priorDateText(date) {
  if (!date) return "";
  const [month, day, year] = date.split("/").map(Number);
  const time = Date.UTC(year, month - 1, day);
  return Number.isFinite(time) ? fullDate.format(time) : date;
}

function valueAxis(days, compare) {
  let min = 0;
  let max = 0;
  let wholeNumbers = true;
  for (const day of days) {
    for (const value of compare ? [day.value, day.priorValue] : [day.value]) {
      if (!Number.isFinite(value)) continue;
      min = Math.min(min, value);
      max = Math.max(max, value);
      if (!Number.isInteger(value)) wholeNumbers = false;
    }
  }
  const range = max - min || 1;
  const estimate = range / 4;
  const magnitude = 10 ** Math.floor(Math.log10(estimate));
  const multiple = [1, 2, 2.5, 5, 10].find(n => n * magnitude >= estimate) || 10;
  const step = Math.max(wholeNumbers ? 1 : 0, multiple * magnitude);
  const low = Math.floor(min / step);
  const high = Math.max(low + 1, Math.ceil(max / step));
  return { min: low * step, max: high * step, ticks: Array.from({ length: high - low + 1 }, (_, i) => (low + i) * step) };
}

function makeSeries(days, key, x, y, baseline) {
  const lines = [];
  const areas = [];
  const dots = [];
  let run = [];
  function finishRun() {
    if (run.length === 1 || days.length <= 10) dots.push(...run);
    if (run.length > 1) {
      const line = run.map((p, i) => (i === 0 ? "M" : "L") + p.x + "," + p.y).join(" ");
      lines.push(line);
      areas.push(line + " L" + run[run.length - 1].x + "," + baseline + " L" + run[0].x + "," + baseline + " Z");
    }
    run = [];
  }
  days.forEach((day, i) => {
    if (i && day.time - days[i - 1].time > DAY) finishRun();
    if (!Number.isFinite(day[key])) { finishRun(); return; }
    // Keep an in-progress day's total visible without drawing an apparent full-day rise or fall.
    if (key === "value" && day.isToday) {
      finishRun();
      dots.push({ x: x(day.time), y: y(day[key]) });
      return;
    }
    run.push({ x: x(day.time), y: y(day[key]) });
  });
  finishRun();
  return { line: lines.join(" "), area: areas.join(" "), dots };
}

function nearestDay(days, time) {
  let low = 0;
  let high = days.length - 1;
  while (low < high) {
    const mid = Math.floor((low + high) / 2);
    if (days[mid].time < time) low = mid + 1;
    else high = mid;
  }
  return low && time - days[low - 1].time <= days[low].time - time ? low - 1 : low;
}

export default function PeriodChart({ days, selectedDate, onSelect, formatValue, currency, compare, label }) {
  const wrapper = useRef(null);
  const fillId = useId().replaceAll(":", "");
  const [width, setWidth] = useState(640);
  const [hoveredDate, setHoveredDate] = useState(null);
  const [inspecting, setInspecting] = useState(false);
  const points = useMemo(() => days.filter(d => Number.isFinite(d.time)).sort((a, b) => a.time - b.time), [days]);
  const axis = useMemo(() => valueAxis(points, compare), [points, compare]);
  const selected = points.findIndex(d => d.date === selectedDate);
  const hovered = hoveredDate ? points.findIndex(d => d.date === hoveredDate) : -1;
  const index = hovered >= 0 ? hovered : selected >= 0 ? selected : points.length - 1;
  const active = points[index];

  useEffect(() => {
    const box = wrapper.current;
    if (!box) return;
    const measure = () => { if (box.clientWidth > 0) setWidth(box.clientWidth); };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(box);
    return () => observer.disconnect();
  }, []);
  const height = width < 420 ? 206 : 255;
  const hasData = points.some(d => Number.isFinite(d.value) || (compare && Number.isFinite(d.priorValue)));
  if (!hasData) return <div ref={wrapper} className="period-chart period-chart-empty">No chart data for this selection.</div>;

  const first = points[0].time;
  const last = points[points.length - 1].time;
  const percent = !currency && formatValue(1).includes("%");
  function formatTick(value) {
    const number = (Math.abs(value) >= 1000 ? compactNumber : axisNumber).format(Math.abs(value));
    return (value < 0 ? "−" : "") + (currency ? "$" : "") + number + (percent ? "%" : "");
  }
  const tickLength = Math.max(...axis.ticks.map(value => formatTick(value).length));
  const left = Math.max(32, tickLength * 6.8 + 12);
  const right = width - 13;
  const top = 14;
  const bottom = height - 29;
  const x = time => first === last ? (left + right) / 2 : left + (time - first) / (last - first) * (right - left);
  const y = value => bottom - (value - axis.min) / (axis.max - axis.min) * (bottom - top);
  const current = makeSeries(points, "value", x, y, y(0));
  const previous = compare ? makeSeries(points, "priorValue", x, y, y(0)) : null;
  const differentYears = new Date(first).getUTCFullYear() !== new Date(last).getUTCFullYear();
  const timeFormat = differentYears ? withYear : shortDate;
  const span = Math.round((last - first) / DAY);
  const tickCount = span ? Math.min(span + 1, 7, Math.max(2, Math.floor((right - left) / (differentYears ? 91 : 74)) + 1)) : 1;
  const times = Array.from({ length: tickCount }, (_, i) => first + Math.round(span * i / Math.max(1, tickCount - 1)) * DAY);
  const activeX = x(active.time);
  const showTooltip = inspecting || hovered >= 0;
  const tipWidth = Math.min(212, width - 12);
  const tipLeft = Math.max(6, Math.min(width - tipWidth - 6, activeX < width / 2 ? activeX + 11 : activeX - tipWidth - 11));
  const valueText = value => Number.isFinite(value) ? formatValue(value) : "No data";
  const priorText = priorDateText(active.priorDate);
  const activeDateText = fullDate.format(active.time) + (active.isToday && active.value != null ? " · Today so far · PT" : "");

  function pointerIndex(event) {
    const box = event.currentTarget.getBoundingClientRect();
    const position = (event.clientX - box.left - left) / Math.max(1, right - left);
    return nearestDay(points, first + Math.min(1, Math.max(0, position)) * (last - first));
  }
  function useKey(event) {
    const origin = selected >= 0 ? selected : index;
    const target = { ArrowLeft: origin - 1, ArrowDown: origin - 1, ArrowRight: origin + 1, ArrowUp: origin + 1, Home: 0, End: points.length - 1 }[event.key];
    if (event.key === "Escape") {
      setHoveredDate(null);
      setInspecting(false);
    }
    if (target == null) return;
    event.preventDefault();
    setHoveredDate(null);
    setInspecting(true);
    onSelect(points[Math.min(points.length - 1, Math.max(0, target))].date);
  }

  return (
    <div ref={wrapper} className="period-chart" role="slider" tabIndex={0}
      aria-label={label + " by day"} aria-valuemin={1} aria-valuemax={points.length} aria-valuenow={index + 1}
      aria-valuetext={activeDateText + ", " + valueText(active.value) + (compare && priorText ? ". Previous period " + priorText + ", " + valueText(active.priorValue) : "")}
      onKeyDown={useKey}
      onFocus={event => { if (event.currentTarget.matches(":focus-visible")) setInspecting(true); }}
      onBlur={() => { setHoveredDate(null); setInspecting(false); }}
      onPointerMove={event => { if (event.isPrimary) setHoveredDate(points[pointerIndex(event)].date); }}
      onPointerDown={event => { if (event.isPrimary && event.button === 0) setHoveredDate(points[pointerIndex(event)].date); }}
      onPointerUp={event => {
        if (!event.isPrimary || event.button !== 0) return;
        const day = points[pointerIndex(event)];
        onSelect(day.date);
        setHoveredDate(event.pointerType === "mouse" ? day.date : null);
        setInspecting(event.pointerType !== "mouse");
      }}
      onPointerLeave={() => setHoveredDate(null)}
      onPointerCancel={() => { setHoveredDate(null); setInspecting(false); }}
    >
      <svg className="period-chart-plot" viewBox={`0 0 ${width} ${height}`} aria-hidden="true">
        <defs><linearGradient id={fillId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor="#436de3" stopOpacity=".15" />
          <stop offset="100%" stopColor="#436de3" stopOpacity=".018" />
        </linearGradient></defs>
        {axis.ticks.map(value => (
          <g key={value}>
            <line className={value === 0 ? "pc-baseline" : "pc-grid"} x1={left} x2={right} y1={y(value)} y2={y(value)} />
            <text className="pc-axis" x={left - 8} y={y(value)} textAnchor="end" dominantBaseline="middle">{formatTick(value)}</text>
          </g>
        ))}
        {current.area && <path d={current.area} fill={`url(#${fillId})`} />}
        {compare && <path className="pc-prior" d={previous.line} />}
        {compare && previous.dots.map(p => <circle key={p.x} className="pc-prior-point" cx={p.x} cy={p.y} r="2.3" />)}
        <path className="pc-current" d={current.line} />
        {current.dots.map(p => <circle key={p.x} className="pc-current-point" cx={p.x} cy={p.y} r="2.6" />)}
        <line className="pc-cursor" x1={activeX} x2={activeX} y1={top} y2={bottom} />
        {compare && Number.isFinite(active.priorValue) && <circle className="pc-prior-selected" cx={activeX} cy={y(active.priorValue)} r="4" />}
        {Number.isFinite(active.value) && <circle className="pc-current-selected" cx={activeX} cy={y(active.value)} r="4.7" />}
        {times.map((time, i) => <text key={time} className="pc-axis" x={x(time)} y={height - 8}
          textAnchor={times.length === 1 ? "middle" : i === 0 ? "start" : i === times.length - 1 ? "end" : "middle"}>{timeFormat.format(time)}</text>)}
      </svg>
      {showTooltip && <div className="pc-tip" aria-hidden="true" style={{ left: tipLeft, width: tipWidth }}>
        <div><span className="pc-tip-series">{activeDateText}</span><strong>{valueText(active.value)}</strong></div>
        {compare && priorText && <div><span className="pc-tip-series pc-tip-prior">{priorText}</span><strong>{valueText(active.priorValue)}</strong></div>}
      </div>}
    </div>
  );
}
