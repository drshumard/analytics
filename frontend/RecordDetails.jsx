import { useId, useLayoutEffect, useRef } from "react";

const fullDateLabel = new Intl.DateTimeFormat("en-US", { month: "long", day: "numeric", year: "numeric" });
const fullWeekdayLabel = new Intl.DateTimeFormat("en-US", { weekday: "long" });

function Icon({ path, size = 16 }) {
  return <svg width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={path} /></svg>;
}

export default function RecordDetails({
  row, columns, getValues, leadingMetric, today, variant = "all", selectedDates, onSelect,
  isAdmin, onEdit, onDelete, onFinalize, onRecalculate, onClose,
}) {
  const dialogRef = useRef(null);
  const headingId = useId();
  const metricsId = useId();
  const [month, day, year] = row.date.split("/").map(Number);
  const parsedDate = new Date(year, month - 1, day);
  const detailValues = getValues(row, columns);
  const leadingKey = leadingMetric?.key === "purchases" ? "total_purchases" : leadingMetric?.key;
  const remainingColumns = leadingMetric
    ? columns.filter(column => leadingKey ? column.key !== leadingKey : column.label !== leadingMetric.label)
    : columns;

  useLayoutEffect(() => {
    const dialog = dialogRef.current;
    dialog.showModal();
    return () => { if (dialog.open) dialog.close(); };
  }, []);

  function closeDetail() {
    dialogRef.current.close();
    onClose();
  }

  function runAction(action) {
    closeDetail();
    action();
  }

  return (
    <dialog className="records-inspector" ref={dialogRef} aria-labelledby={headingId}
      onCancel={event => {
        const actions = event.currentTarget.querySelector(".record-detail-actions[open]");
        event.preventDefault();
        if (actions) {
          actions.open = false;
          actions.querySelector("summary")?.focus();
        } else closeDetail();
      }}
      onClick={event => {
        const dialog = event.currentTarget;
        const actions = dialog.querySelector(".record-detail-actions[open]");
        if (actions && !actions.contains(event.target)) actions.open = false;
        if (event.target !== dialog) return;
        const bounds = dialog.getBoundingClientRect();
        if (event.clientX < bounds.left || event.clientX > bounds.right || event.clientY < bounds.top || event.clientY > bounds.bottom) closeDetail();
      }}>
      <div className="record-detail-content">
        <header className="record-detail-header">
          <div>
            <h2 id={headingId}>{fullDateLabel.format(parsedDate)}</h2>
            <p>{row.date === today ? "Today so far · PT" : fullWeekdayLabel.format(parsedDate)}{variant !== "all" && <><span aria-hidden="true"> · </span>{variant === "undetected" ? "Undetected variant" : `Variant ${variant}`}</>}</p>
          </div>
          <button type="button" className="record-close" aria-label="Close record details" onClick={closeDetail} autoFocus><Icon size={18} path="M6 6l12 12M18 6 6 18" /></button>
        </header>
        <section className="record-detail-body" aria-labelledby={metricsId} tabIndex={0}>
          {leadingMetric && <dl className="record-detail-leading"><div><dt>{leadingMetric.label}</dt><dd>{leadingMetric.value}</dd></div></dl>}
          <h3 id={metricsId}>Metrics <span>{remainingColumns.length}</span></h3>
          {remainingColumns.length ? <dl className="record-detail-metrics">
            {remainingColumns.map(column => <div key={column.key}><dt>{column.label}</dt><dd>{detailValues[column.key]}</dd></div>)}
          </dl> : <p>{leadingMetric ? "No additional metrics are visible for this lens and variant." : "No metrics are visible for this lens and variant."}</p>}
          {variant !== "all" && row.fb_spend == null && <p className="record-detail-coverage">Ad spend is unavailable for this variant on this day.</p>}
        </section>
        <footer className="record-detail-footer">
          <button type="button" className="record-detail-selection" aria-pressed={selectedDates.has(row.date)}
            aria-label="Select day for analysis" onClick={event => onSelect(row.date, event.shiftKey)}>
            <Icon size={15} path={selectedDates.has(row.date) ? "M20 6 9 17l-5-5" : "M12 5v14M5 12h14"} />
            {selectedDates.has(row.date) ? "Selected" : "Select for analysis"}
          </button>
          {isAdmin ? <>
            <button type="button" className="record-detail-edit" onClick={() => runAction(() => onEdit(row))}>Edit entry</button>
            <details className="record-detail-actions" onBlur={event => {
              if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false;
            }}>
              <summary aria-label="More record actions" title="More record actions"><Icon size={18} path="M4 12h.01M12 12h.01M20 12h.01" /></summary>
              <div role="group" aria-label="Record maintenance">
                <button type="button" onClick={() => runAction(() => onRecalculate(row.date))}>Recalculate spend</button>
                <button type="button" onClick={() => runAction(() => onFinalize(row.date))}>Finalize day</button>
                <button type="button" className="record-detail-danger" onClick={() => runAction(() => onDelete(row.date))}>Delete entry</button>
              </div>
            </details>
          </> : <button type="button" onClick={() => runAction(() => onRecalculate(row.date))}>Recalculate spend</button>}
        </footer>
      </div>
    </dialog>
  );
}
