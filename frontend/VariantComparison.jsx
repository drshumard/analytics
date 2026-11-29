import { useId, useRef, useState } from "react";
import "./variant-comparison.css";

const number = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
const currency = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const decimal = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const signed = new Intl.NumberFormat("en-US", { maximumFractionDigits: 1, signDisplay: "exceptZero" });
const signedPoints = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2, signDisplay: "exceptZero" });
const variantColors = { A: "#3654c9", B: "#148171", C: "#a75f20", undetected: "#626d80" };

function formatValue(value, format) {
  if (!Number.isFinite(value)) return "—";
  if (format === "percent") return number.format(value) + "%";
  if (format === "currency") return currency.format(value);
  if (format === "decimal") return decimal.format(value);
  return number.format(value);
}

function difference(cell, baseline, format) {
  if (!Number.isFinite(cell?.value) || !Number.isFinite(baseline?.value)) return null;
  if (cell.coverageKey !== baseline.coverageKey) return "Different days";
  const change = cell.value - baseline.value;
  if (format === "percent") return signedPoints.format(change) + " pp";
  if (baseline.value === 0) return "Zero baseline";
  return signed.format(100 * change / Math.abs(baseline.value)) + "%";
}

function defaultMetrics(metrics) {
  const defaults = metrics.filter(metric => metric.defaultVisible);
  return (defaults.length ? defaults : metrics.slice(0, 5)).map(metric => metric.id);
}

function MetricPicker({ metrics, selected, onApply }) {
  const dialog = useRef(null);
  const title = useRef(null);
  const [draft, setDraft] = useState([]);
  const [query, setQuery] = useState("");
  const id = useId();
  const matches = metrics.filter(metric => metric.label.toLowerCase().includes(query.trim().toLowerCase()));

  function open() {
    setDraft(selected);
    setQuery("");
    dialog.current.showModal();
    title.current.focus({ preventScroll: true });
  }

  return <>
    <button type="button" className="vc-metric-button" aria-haspopup="dialog" onClick={open}>
      <svg width="15" height="15" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" aria-hidden="true"><path d="M2 5h5m4 0h7M2 15h9m4 0h3M7 2v6m5 4v6" /></svg>
      Metrics <span>{selected.length}</span>
    </button>
    <dialog ref={dialog} className="vc-dialog" aria-labelledby={id} onClick={event => { if (event.target === dialog.current) dialog.current.close(); }}>
      <div className="vc-dialog-body">
        <header><h3 id={id} ref={title} tabIndex={-1}>Choose metrics</h3><button className="vc-close" type="button" aria-label="Close metric picker" onClick={() => dialog.current.close()}>×</button></header>
        {metrics.length > 8 && <input type="search" aria-label="Search comparison metrics" placeholder="Search metrics…" value={query} onChange={event => setQuery(event.target.value)} />}
        <div className="vc-bulk">
          <button type="button" onClick={() => setDraft(metrics.map(m => m.id))}>Select all</button>
          <button type="button" onClick={() => setDraft([])}>Clear all</button>
          <button type="button" onClick={() => setDraft(defaultMetrics(metrics))}>Restore defaults</button>
        </div>
        <div className="vc-options">
          {matches.map(metric => <label key={metric.id}>
            <input type="checkbox" checked={draft.includes(metric.id)} onChange={event =>
              setDraft(event.target.checked ? [...draft, metric.id] : draft.filter(id => id !== metric.id))} />
            <span>{metric.label}{metric.agg === "avg" && " (daily average)"}{metric.description && <small>{metric.description}</small>}</span>
          </label>)}
          {!matches.length && <p>No matching metrics.</p>}
        </div>
        <footer><span aria-live="polite">{draft.length} selected</span><button type="button" disabled={!draft.length} onClick={() => { onApply(draft); dialog.current.close(); }}>Apply metrics</button></footer>
      </div>
    </dialog>
  </>;
}

function ComparisonRow({ metric, variants, expectedDays }) {
  const baseline = metric.values[variants[0].id];
  const cells = variants.map(variant => metric.values[variant.id]);
  const sameDays = cells.every(cell => cell?.coverageKey && cell.coverageKey === baseline?.coverageKey);
  const canDraw = sameDays && cells.every(cell => Number.isFinite(cell?.value) && cell.value >= 0);
  const max = canDraw ? Math.max(...cells.map(cell => cell.value)) : 0;

  return <tr>
    <th scope="row">
      <span className="vc-metric-name">{metric.label}</span>
      {metric.basis && <small>{metric.basis}</small>}
      {metric.agg === "avg" && <small>Daily average</small>}
    </th>
    {variants.map((variant, index) => {
      const cell = cells[index];
      const value = cell?.value;
      const delta = index ? difference(cell, baseline, metric.format) : null;
      const partial = cell?.days > 0 && cell.days < expectedDays;
      const unavailable = metric.agg === "ratio" && cell?.days ? metric.zeroBase : "No data";
      return <td key={variant.id} style={{ "--vc-color": variantColors[variant.id] }}>
        <div className="vc-numbers"><strong>{formatValue(value, metric.format)}</strong>{!Number.isFinite(value) && <span className="vc-difference">{unavailable}</span>}
          {delta && <span className="vc-difference">{delta}</span>}</div>
        {metric.basis && cell?.days > 0 && <small className="vc-basis">{number.format(cell.numerator)} / {number.format(cell.denominator)}</small>}
        {!metric.basis && max > 0 && <div className="vc-track" aria-hidden="true"><i style={{ width: (value / max * 100) + "%" }} /></div>}
        {partial && <small className="vc-coverage">{cell.days}/{expectedDays} days</small>}
      </td>;
    })}
  </tr>;
}

export default function VariantComparison({ data }) {
  const [selection, setSelection] = useState(null);
  const [reference, setReference] = useState("A");
  const [metricSelection, setMetricSelection] = useState(null);
  const heading = useId();
  const note = useId();
  if (!data) return null;
  const { variants, metrics, expectedDays, excludedBeforeStart, testStartLabel } = data;

  const available = variants.filter(v => selection?.includes(v.id));
  const visible = available.length ? available : variants.filter(v => v.id !== "undetected").slice(0, 2);
  const baseline = visible.find(v => v.id === reference) || visible[0];
  const ordered = baseline ? [baseline, ...visible.filter(v => v.id !== baseline.id)] : [];
  const wanted = metrics.filter(m => metricSelection?.includes(m.id));
  const defaults = defaultMetrics(metrics);
  const shown = wanted.length ? wanted : metrics.filter(m => defaults.includes(m.id));
  const hasData = metrics.some(m => visible.some(v => Number.isFinite(m.values[v.id]?.value)));
  const hasRates = shown.some(m => m.format === "percent");
  const cohort = expectedDays === 1 ? "1 eligible day" : number.format(expectedDays) + " eligible days";

  function toggleVariant(variant) {
    const ids = visible.map(v => v.id);
    setSelection(ids.includes(variant) ? ids.filter(id => id !== variant) : [...ids, variant]);
  }

  return <section className="vc-panel" aria-labelledby={heading}>
    <header className="vc-head">
      <div><h2 id={heading}>Variant comparison</h2><p>{cohort}{data.includesToday && " · Includes today so far · PT"}{excludedBeforeStart > 0 && testStartLabel && " · Test started " + testStartLabel}</p></div>
      {metrics.length > 0 && <MetricPicker metrics={metrics} selected={shown.map(m => m.id)} onApply={setMetricSelection} />}
    </header>
    {variants.length > 0 && <div className="vc-controls">
      <div className="vc-variants" role="group" aria-label="Variants to compare">
        <span className="vc-control-label">Variants</span>
        {variants.map(variant => {
          const included = visible.some(v => v.id === variant.id);
          return <button key={variant.id} type="button" aria-label={variant.label} aria-pressed={included} disabled={included && visible.length === 1}
            style={{ "--vc-color": variantColors[variant.id] }} onClick={() => toggleVariant(variant.id)}>
            <i aria-hidden="true" />{variant.id === "undetected" ? variant.label : variant.id}
          </button>;
        })}
      </div>
    </div>}
    {!hasData || !shown.length ? <p className="vc-empty" role="status">{!expectedDays && excludedBeforeStart > 0
      ? "The selected dates fall before the split test started."
      : "No variant metrics were recorded for this selection."}</p> : <>
      <div className={'vc-matrix' + (ordered.length > 2 ? ' vc-many' : '')} style={{ "--vc-count": ordered.length }}>
        <table aria-label="Metrics by variant" aria-describedby={note}>
          <thead><tr><th scope="col">Metric</th>{ordered.map((variant, index) =>
            <th scope="col" key={index ? variant.id : "baseline"} aria-label={index ? variant.label : variant.label + ", baseline"}>
              {!index && ordered.length > 1 ? <label className="vc-baseline-picker">
                <span className="vc-arm" aria-hidden="true" style={{ "--vc-color": variantColors[variant.id] }}><i />{variant.label}
                  <svg viewBox="0 0 12 12" width="12" height="12" fill="none" stroke="currentColor" strokeWidth="1.5"><path d="m2 4 4 4 4-4" /></svg>
                </span>
                <small>Baseline</small>
                <select aria-label="Baseline" value={baseline.id} onChange={event => setReference(event.target.value)}>
                  {visible.map(v => <option key={v.id} value={v.id}>{v.label}</option>)}
                </select>
              </label> : <><span className="vc-arm" style={{ "--vc-color": variantColors[variant.id] }}><i aria-hidden="true" />{variant.label}</span>
                <small>{index ? "vs. " + baseline.label : "Baseline"}</small></>}
            </th>)}</tr></thead>
          <tbody>{shown.map(metric => <ComparisonRow key={metric.id} metric={metric} variants={ordered} expectedDays={expectedDays} />)}</tbody>
        </table>
      </div>
      <p id={note} className="vc-note">{visible.length === 1 ? "Select another variant to compare." : "Differences use matching reporting days."}
        {hasRates && visible.length > 1 ? " Rate differences are in percentage points (pp)." : ""}</p>
    </>}
  </section>;
}
