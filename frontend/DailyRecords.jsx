import { Fragment, useEffect, useLayoutEffect, useRef, useState } from "react";

import RecordDetails from "./RecordDetails.jsx";

const dateLabel = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric" });
const fullDateLabel = new Intl.DateTimeFormat("en-US", { month: "long", day: "numeric", year: "numeric" });
const weekdayLabel = new Intl.DateTimeFormat("en-US", { weekday: "short" });

function dayDate(value) {
  const [month, day, year] = value.split("/").map(Number);
  return new Date(year, month - 1, day);
}

function Icon({ path, size = 16 }) {
  return <svg width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={path} /></svg>;
}

const shortLabels = {
  "FB Spend": "Ad spend",
  "Registrations": "Regs.",
  "Total Purchases": "Purchases",
  "Ad link clicks": "Ad clicks",
  "Tracked registration-page visitors": "Tracked visitors",
};

function metricGroupName(group) {
  if (group.length === 1) return group[0].label;
  const keys = group.map(column => column.key);
  if (keys.every(key => ["fb_spend", "registrations", "total_purchases", "attended"].includes(key))) return "Funnel overview";
  if (keys.every(key => key.startsWith("purchases_"))) return "Purchase sources";
  if (keys.every(key => key.startsWith("stayed_"))) return "Webinar milestones";
  if (keys.every(key => ["attended", "replays", "viewedcta", "clickedcta"].includes(key))) return "Webinar engagement";
  const first = group[0].label, last = group[group.length - 1].label;
  return `${shortLabels[first] || first} – ${shortLabels[last] || last}`;
}

function MetricGroupsNav({ columns, capacity, start, activeKey, onMetricChange }) {
  if (columns.length <= capacity) return null;
  const groups = Array.from({ length: Math.ceil(columns.length / capacity) }, (_, i) => columns.slice(i * capacity, (i + 1) * capacity));
  const group = groups[start / capacity];
  const end = start + group.length;
  const name = metricGroupName(group);
  return <nav className="record-metric-nav" aria-label="Metric groups">
    <button type="button" className="record-nav-arrow" aria-label="Previous metrics" disabled={!start}
      onClick={() => onMetricChange(columns[start - capacity].key)}><Icon size={18} path="m14.5 6-6 6 6 6" /></button>
    <label className="record-page-picker record-group-picker" title={name}>
      <span className="record-group-title" aria-hidden="true"><strong>{name}</strong><Icon size={12} path="m6 9 6 6 6-6" /></span>
      <small aria-hidden="true">Metrics {start + 1}–{end} of {columns.length}</small>
      <select aria-label="Jump to a metric" value={activeKey} onChange={event => onMetricChange(event.target.value)}>
        {groups.map((items, index) => <optgroup key={items[0].key} label={`${index + 1}. ${metricGroupName(items)}`}>
          {items.map(column => <option key={column.key} value={column.key}>{column.label}</option>)}
        </optgroup>)}
      </select>
    </label>
    <button type="button" className="record-nav-arrow" aria-label="Next metrics" disabled={end === columns.length}
      onClick={() => onMetricChange(columns[end].key)}><Icon size={18} path="m9.5 6 6 6-6 6" /></button>
    <span className="sr-only" role="status">{name}, metrics {start + 1} to {end} of {columns.length}</span>
  </nav>;
}

function RecordCheck({ date, checked, onSelect }) {
  return <button className="records-check" type="button" role="checkbox" aria-checked={checked}
    aria-label={`Select ${date} for analysis`} onClick={event => onSelect(date, event.shiftKey)}>
    <span>{checked && <Icon size={13} path="M5 12l4 4L19 6" />}</span>
  </button>;
}

export default function DailyRecords({
  rows, columns, compactColumns, viewMode, isMobile, dateRange, onClearRange, variant, spendStart, getValues, today,
  selectedDates, onSelect, onClearSelection, onAnalyzeSelection, isAdmin, onEdit, onDelete, onFinalize, onRecalculate,
}) {
  const [ascending, setAscending] = useState(false);
  const [selecting, setSelecting] = useState(false);
  const swipe = useRef(null);
  const suppressClickUntil = useRef(0);
  const [pageAnchor, setPageAnchor] = useState(null);
  const scrollAnchor = useRef(null);
  const [metricKey, setMetricKey] = useState("");
  const [capacity, setCapacity] = useState(4);
  const [detailDate, setDetailDate] = useState(null);
  const openerRef = useRef(null);
  const openedDateRef = useRef(null);
  const resultsRef = useRef(null);
  const ordered = ascending ? [...rows].reverse() : rows;
  const pageSize = viewMode === "board" ? 12 : 25;
  const pageCount = Math.ceil(ordered.length / pageSize);
  const anchorIndex = pageAnchor ? ordered.findIndex(row => row.date === pageAnchor) : 0;
  const currentPage = Math.floor(Math.max(0, anchorIndex) / pageSize);
  const start = currentPage * pageSize;
  const visible = isMobile ? ordered : ordered.slice(start, start + pageSize);

  const activeMetric = compactColumns.find(c => c.key === metricKey) || compactColumns[0];
  const metricStart = Math.floor(Math.max(0, compactColumns.indexOf(activeMetric)) / capacity) * capacity;
  const shownColumns = isMobile ? compactColumns.slice(metricStart, metricStart + capacity) : columns;
  const detail = detailDate ? rows.find(row => row.date === detailDate) : null;
  useLayoutEffect(() => {
    if (!isMobile) return;
    const results = resultsRef.current;
    const measure = () => {
      if (results.clientWidth) setCapacity(Math.max(1, Math.min(8, Math.floor((results.clientWidth - 80) / 62))));
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(results);
    return () => observer.disconnect();
  }, [isMobile]);

  // When a metric group changes, wrapping labels and board cards can change height.
  // Keep the first readable date at the same point on screen.
  function rememberDatePosition() {
    const results = resultsRef.current;
    const mastBottom = document.querySelector(".workspace-masthead")?.getBoundingClientRect().bottom || 0;
    const tableHeading = results.querySelector("thead")?.getBoundingClientRect().height || 0;
    const readingTop = mastBottom + tableHeading;
    if (results.getBoundingClientRect().top >= readingTop) return;
    const first = [...results.querySelectorAll("[data-anchor-date]")].find(node => node.getBoundingClientRect().bottom > readingTop);
    if (first) scrollAnchor.current = { node: first, top: first.getBoundingClientRect().top };
  }

  function changeMetric(key) {
    if (key === metricKey) return;
    rememberDatePosition();
    setMetricKey(key);
  }

  function changeSelecting(value) {
    if (isMobile && value !== selecting) rememberDatePosition();
    setSelecting(value);
  }

  useLayoutEffect(() => {
    const anchor = scrollAnchor.current;
    scrollAnchor.current = null;
    if (anchor?.node.isConnected) window.scrollBy(0, anchor.node.getBoundingClientRect().top - anchor.top);
  }, [metricKey, selecting]);

  useEffect(() => {
    setPageAnchor(null);
    setSelecting(false);
    swipe.current = null;
  }, [dateRange?.start, dateRange?.end, variant, viewMode, isMobile]);

  function changePage(next) {
    setPageAnchor(ordered[next * pageSize]?.date ?? null);
    requestAnimationFrame(() => {
      resultsRef.current?.querySelector(".records-scroll")?.scrollTo({ top: 0 });
      resultsRef.current?.focus({ preventScroll: true });
      resultsRef.current?.scrollIntoView({ block: "start" });
    });
  }

  function toggleSort() {
    setAscending(value => !value);
    setPageAnchor(null);
  }

  function openDetail(row, opener) {
    openerRef.current = opener;
    openedDateRef.current = row.date;
    setDetailDate(row.date);
  }

  function handleDetailClosed() {
    setDetailDate(null);
    const results = resultsRef.current;
    if (!results || document.activeElement?.closest('[aria-modal="true"], dialog[open]')) return;
    const rowButton = [...results.querySelectorAll("[data-record-date]")].find(button => button.dataset.recordDate === openedDateRef.current);
    const destination = openerRef.current?.isConnected ? openerRef.current
      : rowButton || results.closest(".daily-section")?.querySelector(".record-date-trigger") || results;
    destination.focus({ preventScroll: true });
    openerRef.current = null;
  }

  function swipeStart(event) {
    swipe.current = null;
    suppressClickUntil.current = 0;
    if (!isMobile || compactColumns.length <= capacity || !event.isPrimary || event.pointerType !== "touch") return;
    if (!event.target.closest(".records-scroll,.records-board") || event.target.closest("button,select,input,a,label")) return;
    swipe.current = { id: event.pointerId, x: event.clientX, y: event.clientY, time: event.timeStamp };
  }

  function swipeEnd(event) {
    const gesture = swipe.current;
    swipe.current = null;
    if (!gesture || gesture.id !== event.pointerId || event.timeStamp - gesture.time > 650) return;
    const dx = event.clientX - gesture.x;
    const dy = Math.abs(event.clientY - gesture.y);
    if (Math.abs(dx) < 45 || dy > 30 || Math.abs(dx) < dy * 2) return;
    suppressClickUntil.current = event.timeStamp + 350;
    const next = compactColumns[metricStart + (dx < 0 ? capacity : -capacity)];
    if (next) changeMetric(next.key);
  }

  function dayClick(row, event) {
    if (isMobile && selecting) {
      onSelect(row.date, event.shiftKey);
      return;
    }
    const opener = event.currentTarget.matches("button") ? event.currentTarget : event.currentTarget.querySelector("[data-record-date]");
    openDetail(row, opener);
  }

  function dayCellClick(row, event) {
    if (!isMobile || event.target.closest("button,a,input,select,label")) return;
    dayClick(row, event);
  }

  function dayButton(row) {
    const date = dayDate(row.date);
    const picking = isMobile && selecting;
    const checked = selectedDates.has(row.date);
    const isToday = row.date === today;
    return <button type="button" className={`records-open-day${picking ? " picking-day" : ""}${isToday ? " record-current-day" : ""}`} data-record-date={row.date}
      role={picking ? "checkbox" : undefined} aria-checked={picking ? checked : undefined} aria-haspopup={picking ? undefined : "dialog"}
      aria-label={picking ? `Select ${row.date} for analysis` : `View record for ${fullDateLabel.format(date)}${isToday ? ", today so far" : ""}`} onClick={event => dayClick(row, event)}>
      {picking && <span className="record-day-check" aria-hidden="true">{checked && <Icon size={12} path="M4 12l5 5L20 6" />}</span>}
      <strong>{dateLabel.format(date)}</strong><small>{isToday ? "Today so far" : weekdayLabel.format(date)}{!isMobile && !isToday && ` · ${date.getFullYear()}`}</small>
      {!picking && <Icon size={13} path="M9 5l7 7-7 7" />}
    </button>;
  }

  const sortButton = <button type="button" className="records-date-sort" onClick={toggleSort}
    title={ascending ? "Show newest first" : "Show oldest first"}
    aria-label={`Sort by date, ${ascending ? "currently oldest first" : "currently newest first"}`}>
    Date <Icon size={13} path={ascending ? "M12 19V5m-5 5 5-5 5 5" : "M12 5v14m-5-5 5 5 5-5"} />
  </button>;

  const selectionControls = <>
    <span role="status"><strong>{selectedDates.size}</strong> {isMobile ? "selected" : selectedDates.size === 1 ? "day selected" : "days selected"}</span>
    <button type="button" className="records-analyze" disabled={!selectedDates.size} aria-label="Analyze selection" onClick={onAnalyzeSelection}>{isMobile ? "Analyze" : "Analyze selection"}</button>
    <button type="button" className="records-clear" disabled={!selectedDates.size} onClick={() => {
      onClearSelection();
      changeSelecting(false);
      resultsRef.current?.querySelector(".record-select-mode")?.focus({ preventScroll: true });
    }}>Clear</button>
  </>;

  return <>
    {!isMobile && selectedDates.size > 0 && <div className="records-selection">{selectionControls}</div>}
    <div ref={resultsRef} tabIndex={-1} className="records-results" aria-label="Daily records"
      onPointerDown={swipeStart} onPointerUp={swipeEnd} onPointerCancel={() => { swipe.current = null; }}
      onClickCapture={event => {
        if (event.detail && event.timeStamp < suppressClickUntil.current) {
          event.preventDefault();
          event.stopPropagation();
        }
      }}>
      {rows.length === 0 ? <div className="records-empty">
        <h3>{dateRange ? "No records in this date range" : "No daily records yet"}</h3>
        {dateRange && <button type="button" onClick={onClearRange}>Show all dates</button>}
      </div> : viewMode === "board" ? <>
        <div className="records-board-order">{sortButton}<span>{ascending ? "Oldest first" : "Newest first"}</span></div>
        <div className="records-board">
          {visible.map(row => {
            const preview = isMobile ? shownColumns : columns.slice(0, 4);
            const values = getValues(row, preview);
            return <article key={row.date} data-anchor-date={row.date} className={selectedDates.has(row.date) ? "is-selected" : ""} onClick={event => dayCellClick(row, event)}>
              <header>{dayButton(row)}{!isMobile && <RecordCheck date={row.date} checked={selectedDates.has(row.date)} onSelect={onSelect} />}</header>
              {preview.length > 0 && <dl>{preview.map(c => <div key={c.key}><dt title={c.label}>{isMobile ? shortLabels[c.label] || c.label : c.label}</dt><dd>{values[c.key]}</dd></div>)}</dl>}
              {!isMobile && <button type="button" className="records-board-detail" aria-haspopup="dialog" aria-label={`View all details for ${row.date}`}
                onClick={event => openDetail(row, event.currentTarget)}>View details</button>}
            </article>;
          })}
        </div>
      </> : <div className="records-scroll" role="region" aria-label={isMobile ? "Daily metrics" : "Daily metrics, scroll to see more columns"} tabIndex={isMobile ? undefined : 0}>
        <table className={isMobile ? "records-table compact" : "records-table"} aria-label="Daily performance metrics">
          <thead><tr>
            <th scope="col" className="records-date-cell" aria-sort={ascending ? "ascending" : "descending"}>{sortButton}</th>
            {shownColumns.map(c => <th key={c.key} scope="col" aria-label={c.label} title={c.label}><span>{isMobile ? shortLabels[c.label] || c.label : c.label}</span></th>)}
          </tr></thead>
          <tbody>{visible.map(row => {
            const values = getValues(row, shownColumns);
            return <Fragment key={row.date}>
              <tr data-anchor-date={row.date} className={selectedDates.has(row.date) ? "is-selected" : undefined} onClick={event => dayCellClick(row, event)}>
                <th scope="row" className="records-date-cell"><div>
                  {!isMobile && <RecordCheck date={row.date} checked={selectedDates.has(row.date)} onSelect={onSelect} />}{dayButton(row)}
                </div></th>
                {shownColumns.map(column => <td key={column.key}>{values[column.key]}</td>)}
              </tr>
              {row.date === spendStart && row !== rows[rows.length - 1] &&
                <tr className="records-spend-note"><td colSpan={shownColumns.length + 1}><span>Variant {variant} has its own ad spend from {dateLabel.format(dayDate(row.date))}.</span></td></tr>}
            </Fragment>;
          })}</tbody>
        </table>
      </div>}
      {isMobile && rows.length > 0 && <div className="records-mobile-controls">
        <div className="records-navigation-row">
          {selecting ? <div className="records-selection">{selectionControls}</div>
            : <MetricGroupsNav columns={compactColumns} capacity={capacity} start={metricStart} activeKey={activeMetric?.key} onMetricChange={changeMetric} />}
          <button type="button" className="record-select-mode" aria-pressed={selecting} onClick={() => changeSelecting(!selecting)}>
            <Icon size={15} path={selecting ? "m4 12 5 5L20 6" : "M4 4h16v16H4zM7.5 11.5l3 3 6-6"} />
            {selecting ? "Done" : selectedDates.size ? `${selectedDates.size} selected` : "Select days"}
          </button>
        </div>
      </div>}
    </div>
    {!isMobile && rows.length > 0 && <footer className="records-paging">
      <span aria-live="polite">{start + 1}–{start + visible.length} of {rows.length.toLocaleString()} days</span>
      {pageCount > 1 && <div>
        <button type="button" disabled={currentPage === 0} onClick={() => changePage(currentPage - 1)}>Previous</button>
        <span>{currentPage + 1} / {pageCount}</span>
        <button type="button" disabled={currentPage + 1 >= pageCount} onClick={() => changePage(currentPage + 1)}>Next</button>
      </div>}
    </footer>}
    {detail && <RecordDetails row={detail} columns={columns} getValues={getValues} variant={variant} today={today}
      selectedDates={selectedDates} onSelect={(date, shiftKey) => {
        if (isMobile) changeSelecting(true);
        onSelect(date, shiftKey);
      }} isAdmin={isAdmin} onEdit={onEdit} onDelete={onDelete}
      onFinalize={onFinalize} onRecalculate={onRecalculate} onClose={handleDetailClosed} />}
  </>;
}
