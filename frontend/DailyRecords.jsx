import { Fragment, useEffect, useLayoutEffect, useRef, useState } from "react";

const dateLabel = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric" });
const fullDateLabel = new Intl.DateTimeFormat("en-US", { month: "long", day: "numeric", year: "numeric" });
const weekdayLabel = new Intl.DateTimeFormat("en-US", { weekday: "short" });
const fullWeekdayLabel = new Intl.DateTimeFormat("en-US", { weekday: "long" });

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
  "Total Reg. Page Visited": "Reg. visits",
};

function pageDateRange(rows, start, end, format) {
  const first = dayDate(rows[start].date);
  const last = dayDate(rows[end - 1].date);
  return first <= last ? format.formatRange(first, last) : format.formatRange(last, first);
}

// Heights are measured as dates are displayed. Unvisited dates initially use the
// height of an ordinary row; a wrapped value or spend note stays with its date.
function recordPageStarts(rows, fixedSize, layout) {
  if (!layout) return Array.from({ length: Math.max(1, Math.ceil(rows.length / fixedSize)) }, (_, page) => page * fixedSize);
  const starts = [0];
  let used = 0;
  rows.forEach((row, index) => {
    const height = layout.heights.get(row.date) ?? layout.rowHeight;
    if (used > 0 && used + height > layout.available) {
      starts.push(index);
      used = 0;
    }
    used += height;
  });
  return starts;
}

function readListGeometry(results, scope, range) {
  const body = results.querySelector(".records-table tbody");
  if (!body || !body.rows.length) return null;
  const rect = body.getBoundingClientRect();
  if (!rect.width) return null;
  const top = rect.top + window.scrollY;
  const resultsTop = Math.round(results.getBoundingClientRect().top + window.scrollY);
  const footer = results.querySelector(".record-metric-nav");
  const border = parseFloat(getComputedStyle(body.closest(".records-scroll")).borderBottomWidth) || 0;
  // The document position keeps ordinary page scrolling from resizing the list.
  // The footer measurement already includes any device safe-area inset.
  const viewport = window.visualViewport?.height ?? window.innerHeight;
  const available = Math.max(0, Math.floor(viewport - top - (footer?.getBoundingClientRect().height || 0) - border));
  const heights = new Map();
  let rowHeight = Infinity;
  for (const row of body.rows) {
    const height = row.getBoundingClientRect().height;
    if (!height) continue;
    const date = row.dataset.rowDate;
    heights.set(date, (heights.get(date) || 0) + height);
    if (!row.classList.contains("records-spend-note")) rowHeight = Math.min(rowHeight, height);
  }
  if (!Number.isFinite(rowHeight)) return null;
  return {
    scope: scope + "|" + window.innerWidth,
    frame: `${range}|${Math.round(viewport)}|${resultsTop}`,
    available, rowHeight, heights,
  };
}

function mergeListGeometry(previous, measured) {
  if (!previous || previous.scope !== measured.scope) return measured;
  // A longer date label can wrap only after the page expands. Within the same
  // viewport, anchor and toolbar position, keep the smaller of the two budgets.
  const available = previous.frame === measured.frame ? Math.min(previous.available, measured.available) : measured.available;
  const rowHeight = Math.min(previous.rowHeight, measured.rowHeight);
  const changed = [...measured.heights].some(([date, height]) => height !== previous.heights.get(date));
  if (!changed && previous.rowHeight === rowHeight && previous.available === available && previous.frame === measured.frame) return previous;
  return {
    ...measured, rowHeight, available,
    heights: changed ? new Map([...previous.heights, ...measured.heights]) : previous.heights,
  };
}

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

function RecordDatesNav({ ordered, page, starts, ascending, onPageChange, selecting, onSelectMode }) {
  const pageCount = starts.length;
  const older = page + (ascending ? -1 : 1);
  const newer = page + (ascending ? 1 : -1);
  const label = pageDateRange(ordered, starts[page], starts[page + 1] ?? ordered.length, dateLabel);
  return <div className="record-dates-bar">
    <nav className="record-dates-nav" aria-label="Record dates">
      {pageCount > 1 && <button type="button" className="record-nav-arrow" aria-label="Show older dates" disabled={older < 0 || older >= pageCount}
        onClick={() => onPageChange(older)}><Icon path="m14.5 6-6 6 6 6" /></button>}
      {pageCount > 1 ? <label className="record-page-picker">
        <span aria-hidden="true">{label}</span><Icon size={12} path="m6 9 6 6 6-6" />
        <select aria-label="Jump to a date range" value={page} onChange={event => onPageChange(Number(event.target.value))}>
          {starts.map((start, i) =>
            <option value={i} key={i}>{pageDateRange(ordered, start, starts[i + 1] ?? ordered.length, fullDateLabel)}</option>)}
        </select>
      </label> : <span className="record-single-range">{label}</span>}
      {pageCount > 1 && <button type="button" className="record-nav-arrow" aria-label="Show newer dates" disabled={newer < 0 || newer >= pageCount}
        onClick={() => onPageChange(newer)}><Icon path="m9.5 6 6 6-6 6" /></button>}
      <span className="sr-only" role="status">{label}, page {page + 1} of {pageCount}</span>
    </nav>
    <button type="button" className="record-select-mode" aria-label={selecting ? "Finish selecting days" : "Select days"} aria-pressed={selecting} onClick={onSelectMode}>
      <Icon size={15} path={selecting ? "m4 12 5 5L20 6" : "M4 4h16v16H4zM7.5 11.5l3 3 6-6"} />{selecting ? "Done" : "Select"}
    </button>
  </div>;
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
  rows, columns, compactColumns, viewMode, isMobile, dateRange, onClearRange, variant, spendStart, getValues, initialRecord,
  selectedDates, onSelect, onClearSelection, onAnalyzeSelection, isAdmin, onEdit, onDelete, onFinalize, onRecalculate,
}) {
  const [ascending, setAscending] = useState(false);
  const [selecting, setSelecting] = useState(false);
  const swipe = useRef(null);
  const suppressClickUntil = useRef(0);
  const [pageAnchor, setPageAnchor] = useState(null);
  const [listGeometry, setListGeometry] = useState(null);
  const measureListRef = useRef(null);
  const lastGeometryRef = useRef(null);
  const scheduleFitRef = useRef(null);
  const [metricKey, setMetricKey] = useState("");
  const [capacity, setCapacity] = useState(4);
  const [detailDate, setDetailDate] = useState(() => initialRecord?.date || null);
  const initialRecordRef = useRef(initialRecord);
  const openerRef = useRef(null);
  const openedDateRef = useRef(initialRecord?.date);
  const resultsRef = useRef(null);
  const dialogRef = useRef(null);
  const mobileList = isMobile && viewMode === "list";
  const ordered = ascending ? [...rows].reverse() : rows;
  const pageStarts = recordPageStarts(ordered, isMobile ? 8 : viewMode === "board" ? 12 : 25, mobileList ? listGeometry : null);
  const pageCount = pageStarts.length;
  const anchorIndex = pageAnchor ? ordered.findIndex(row => row.date === pageAnchor) : 0;
  const currentPage = pageStarts.findIndex((_, index) => anchorIndex < (pageStarts[index + 1] ?? Infinity));
  const start = pageStarts[currentPage];
  const visible = ordered.slice(start, pageStarts[currentPage + 1] ?? ordered.length);

  function goToPage(page) {
    setPageAnchor(ordered[pageStarts[page]]?.date ?? null);
  }
  const activeMetric = compactColumns.find(c => c.key === metricKey) || compactColumns[0];
  const metricStart = Math.floor(Math.max(0, compactColumns.indexOf(activeMetric)) / capacity) * capacity;
  const shownColumns = isMobile ? compactColumns.slice(metricStart, metricStart + capacity) : columns;
  const detail = detailDate ? rows.find(row => row.date === detailDate)
    || (initialRecordRef.current?.date === detailDate ? initialRecordRef.current : null) : null;
  const parsedDate = detail && dayDate(detail.date);
  const detailValues = detail && getValues(detail);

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

  useLayoutEffect(() => {
    if (!mobileList || !rows.length) {
      measureListRef.current = null;
      return;
    }
    const scope = JSON.stringify([variant, spendStart, selecting, shownColumns.map(column => [column.key, column.label])]);
    const range = JSON.stringify([pageAnchor, ascending, dateRange?.start, dateRange?.end]);
    measureListRef.current = () => {
      const measured = readListGeometry(resultsRef.current, scope, range);
      if (!measured) return;
      const next = mergeListGeometry(lastGeometryRef.current, measured);
      if (next === lastGeometryRef.current) return;
      lastGeometryRef.current = next;
      setListGeometry(next);
    };
    scheduleFitRef.current?.();
  });

  const hasRows = rows.length > 0;
  useLayoutEffect(() => {
    if (!mobileList || !hasRows) return;
    const results = resultsRef.current;
    let frame = null;
    const schedule = () => {
      if (frame !== null) return;
      frame = requestAnimationFrame(() => {
        frame = null;
        measureListRef.current?.();
      });
    };
    scheduleFitRef.current = schedule;
    const observer = new ResizeObserver(schedule);
    observer.observe(results);
    // Opening filters or selecting records can move the table without resizing
    // the viewport. Batch those observer events together with changes to rows.
    observer.observe(results.closest(".daily-section"));
    const main = results.closest("main");
    if (main) observer.observe(main);
    window.addEventListener("resize", schedule);
    window.visualViewport?.addEventListener("resize", schedule);
    schedule();
    return () => {
      scheduleFitRef.current = null;
      if (frame !== null) cancelAnimationFrame(frame);
      observer.disconnect();
      window.removeEventListener("resize", schedule);
      window.visualViewport?.removeEventListener("resize", schedule);
    };
  }, [mobileList, hasRows]);

  useEffect(() => {
    setPageAnchor(null);
    setSelecting(false);
    swipe.current = null;
  }, [dateRange?.start, dateRange?.end, variant, viewMode, isMobile]);

  useLayoutEffect(() => {
    const dialog = dialogRef.current;
    if (detail && !dialog.open) dialog.showModal();
    if (!detail && dialog.open) dialog.close();
  }, [detail?.date]);

  function changePage(next) {
    goToPage(next);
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
    initialRecordRef.current = null;
    const results = resultsRef.current;
    if (!results || document.activeElement?.closest('[aria-modal="true"], dialog[open]')) return;
    const rowButton = [...results.querySelectorAll("[data-record-date]")].find(button => button.dataset.recordDate === openedDateRef.current);
    const destination = openerRef.current?.isConnected ? openerRef.current
      : rowButton || results.closest(".daily-section")?.querySelector(".record-date-trigger") || results;
    destination.focus();
    openerRef.current = null;
  }

  function closeDetail() {
    setDetailDate(null);
    dialogRef.current.close();
  }

  function runAction(action) {
    const record = detail;
    closeDetail();
    action(record);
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
    if (next) setMetricKey(next.key);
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
    return <button type="button" className={`records-open-day${picking ? " picking-day" : ""}`} data-record-date={row.date}
      role={picking ? "checkbox" : undefined} aria-checked={picking ? checked : undefined} aria-haspopup={picking ? undefined : "dialog"}
      aria-label={picking ? `Select ${row.date} for analysis` : `View record for ${fullDateLabel.format(date)}`} onClick={event => dayClick(row, event)}>
      {picking && <span className="record-day-check" aria-hidden="true">{checked && <Icon size={12} path="M4 12l5 5L20 6" />}</span>}
      <strong>{dateLabel.format(date)}</strong><small>{weekdayLabel.format(date)}{!isMobile && ` · ${date.getFullYear()}`}</small>
      {!picking && <Icon size={13} path="M9 5l7 7-7 7" />}
    </button>;
  }

  const sortButton = <button type="button" className="records-date-sort" onClick={toggleSort}
    title={ascending ? "Show newest first" : "Show oldest first"}
    aria-label={`Sort by date, ${ascending ? "currently oldest first" : "currently newest first"}`}>
    Date <Icon size={13} path={ascending ? "M12 19V5m-5 5 5-5 5 5" : "M12 5v14m-5-5 5 5 5-5"} />
  </button>;

  return <>
    {(selectedDates.size > 0 || (isMobile && selecting)) && <div className="records-selection">
      <span role="status"><strong>{selectedDates.size}</strong> {selectedDates.size === 1 ? "day selected" : "days selected"}</span>
      <button type="button" className="records-analyze" disabled={!selectedDates.size} onClick={onAnalyzeSelection}>Analyze selection</button>
      <button type="button" className="records-clear" disabled={!selectedDates.size} onClick={() => {
        onClearSelection();
        setSelecting(false);
        if (isMobile) resultsRef.current?.querySelector(".record-select-mode")?.focus({ preventScroll: true });
      }}>Clear</button>
    </div>}
    <div ref={resultsRef} tabIndex={-1} className="records-results" aria-label="Daily records"
      onPointerDown={swipeStart} onPointerUp={swipeEnd} onPointerCancel={() => { swipe.current = null; }}
      onClickCapture={event => {
        if (event.detail && event.timeStamp < suppressClickUntil.current) {
          event.preventDefault();
          event.stopPropagation();
        }
      }}>
      {isMobile && rows.length > 0 && <RecordDatesNav ordered={ordered} page={currentPage} starts={pageStarts} ascending={ascending}
        onPageChange={goToPage} selecting={selecting} onSelectMode={() => setSelecting(value => !value)} />}
      {rows.length === 0 ? <div className="records-empty">
        <h3>{dateRange ? "No records in this date range" : "No daily records yet"}</h3>
        {dateRange && <button type="button" onClick={onClearRange}>Show all dates</button>}
      </div> : viewMode === "board" ? <>
        <div className="records-board-order">{sortButton}<span>{ascending ? "Oldest first" : "Newest first"}</span></div>
        <div className="records-board">
          {visible.map(row => {
            const preview = isMobile ? shownColumns : columns.slice(0, 4);
            const values = getValues(row, preview);
            return <article key={row.date} className={selectedDates.has(row.date) ? "is-selected" : ""} onClick={event => dayCellClick(row, event)}>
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
              <tr data-row-date={row.date} className={selectedDates.has(row.date) ? "is-selected" : undefined} onClick={event => dayCellClick(row, event)}>
                <th scope="row" className="records-date-cell"><div>
                  {!isMobile && <RecordCheck date={row.date} checked={selectedDates.has(row.date)} onSelect={onSelect} />}{dayButton(row)}
                </div></th>
                {shownColumns.map(column => <td key={column.key}>{values[column.key]}</td>)}
              </tr>
              {row.date === spendStart && row !== rows[rows.length - 1] &&
                <tr data-row-date={row.date} className="records-spend-note"><td colSpan={shownColumns.length + 1}><span>Variant {variant} has its own ad spend from {dateLabel.format(dayDate(row.date))}.</span></td></tr>}
            </Fragment>;
          })}</tbody>
        </table>
      </div>}
      {isMobile && rows.length > 0 && <MetricGroupsNav columns={compactColumns} capacity={capacity} start={metricStart}
        activeKey={activeMetric?.key} onMetricChange={setMetricKey} />}
    </div>
    {!isMobile && rows.length > 0 && <footer className="records-paging">
      <span aria-live="polite">{start + 1}–{start + visible.length} of {rows.length.toLocaleString()} days</span>
      {pageCount > 1 && <div>
        <button type="button" disabled={currentPage === 0} onClick={() => changePage(currentPage - 1)}>Previous</button>
        <span>{currentPage + 1} / {pageCount}</span>
        <button type="button" disabled={currentPage + 1 >= pageCount} onClick={() => changePage(currentPage + 1)}>Next</button>
      </div>}
    </footer>}
    <dialog className="records-inspector" ref={dialogRef} aria-labelledby="record-inspector-heading" onClose={handleDetailClosed}
      onCancel={event => {
        const actions = event.currentTarget.querySelector(".record-detail-actions[open]");
        if (actions) {
          event.preventDefault();
          actions.open = false;
          actions.querySelector("summary")?.focus();
        }
      }}
      onClick={event => {
        const dialog = event.currentTarget;
        const actions = dialog.querySelector(".record-detail-actions[open]");
        if (actions && !actions.contains(event.target)) actions.open = false;
        if (event.target !== dialog) return;
        const bounds = dialog.getBoundingClientRect();
        if (event.clientX < bounds.left || event.clientX > bounds.right || event.clientY < bounds.top || event.clientY > bounds.bottom) dialog.close();
      }}>
      {detail && <div className="record-detail-content">
        <header className="record-detail-header">
          <div>
            <h2 id="record-inspector-heading">{fullDateLabel.format(parsedDate)}</h2>
            <p>{fullWeekdayLabel.format(parsedDate)}{variant !== "all" && <><span aria-hidden="true"> · </span>{variant === "undetected" ? "Undetected variant" : `Variant ${variant}`}</>}</p>
          </div>
          <button type="button" className="record-close" aria-label="Close record details" onClick={closeDetail} autoFocus><Icon size={18} path="M6 6l12 12M18 6 6 18" /></button>
        </header>
        <section className="record-detail-body" aria-labelledby="record-metrics-heading" tabIndex={0}>
          <h3 id="record-metrics-heading">Metrics <span>{columns.length}</span></h3>
          {columns.length ? <dl className="record-detail-metrics">
            {columns.map(column => <div key={column.key}><dt>{column.label}</dt><dd>{detailValues[column.key]}</dd></div>)}
          </dl> : <p>No metrics are visible for this lens and variant.</p>}
          {variant !== "all" && detail.fb_spend == null && <p className="record-detail-coverage">Ad spend is unavailable for this variant on this day.</p>}
        </section>
        <footer className="record-detail-footer">
          <button type="button" className="record-detail-selection" aria-pressed={selectedDates.has(detail.date)}
            aria-label="Select day for analysis" onClick={event => onSelect(detail.date, event.shiftKey)}>
            <Icon size={15} path={selectedDates.has(detail.date) ? "M20 6 9 17l-5-5" : "M12 5v14M5 12h14"} />
            {selectedDates.has(detail.date) ? "Selected" : "Select for analysis"}
          </button>
          {isAdmin ? <>
            <button type="button" className="record-detail-edit" onClick={() => runAction(onEdit)}>Edit entry</button>
            <details className="record-detail-actions" onBlur={event => {
              if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false;
            }}>
              <summary aria-label="More record actions" title="More record actions"><Icon size={18} path="M4 12h.01M12 12h.01M20 12h.01" /></summary>
              <div role="group" aria-label="Record maintenance">
                <button type="button" onClick={() => runAction(row => onRecalculate(row.date))}>Recalculate spend</button>
                <button type="button" onClick={() => runAction(row => onFinalize(row.date))}>Finalize day</button>
                <button type="button" className="record-detail-danger" onClick={() => runAction(row => onDelete(row.date))}>Delete entry</button>
              </div>
            </details>
          </> : <button type="button" onClick={() => runAction(row => onRecalculate(row.date))}>Recalculate spend</button>}
        </footer>
      </div>}
    </dialog>
  </>;
}
