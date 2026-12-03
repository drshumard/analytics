import { Fragment, useMemo, useState } from "react";
import { ChevronRight, RefreshCw } from "lucide-react";
import { Button } from "@/components/ui/button";
import { ReportHeader, State } from "./Reports";

// Facebook ad report: people from the dashboard's own counts, credited to the
// campaign › ad set › ad of their last ad click before registering. Built by
// GET /api/reports/ads; this file only shapes and renders it.

const money = (n) => (n == null ? "—" : "$" + Number(n).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }));
const count = (n) => (n == null ? "—" : Number(n).toLocaleString("en-US"));
const ratio = (spend, n) => (!spend || !n ? null : spend / n);
const pct = (a, b) => (!b ? "—" : Math.round((a / b) * 1000) / 10 + "%");

const REASONS = {
  no_tracking: ["Not tracked", "No tracked visitor with this email (hand-entered days, or before tracking)."],
  no_click: ["No ad click", "Tracked, but no Facebook ad click in the 7 days before registering."],
  unresolved: ["Unknown ad", "Came from a Facebook link whose ad we couldn't identify."],
  partial: ["Unknown ad", "Came from a Facebook link whose ad we couldn't identify."],
  no_registration: ["No registration", "Counted in this range, but has no registration we could attribute."],
  no_email: ["No email", "Only a phone or name, so it can't be matched to a visitor."],
};

// Totals for one variant ("all" sums every variant) from { variant: { eventKey: n } }.
function tally(counts, variant, purchaseColumns) {
  const bags = variant === "all" ? Object.values(counts || {}) : [counts?.[variant] || {}];
  const t = { registrations: 0, attended: 0, clickedcta: 0, purchases: 0 };
  for (const bag of bags) {
    for (const [key, n] of Object.entries(bag)) {
      if (key in t) t[key] += n;
      else if (purchaseColumns.includes(key)) t.purchases += n;
    }
  }
  return t;
}

function addInto(target, source) {
  for (const key of ["registrations", "attended", "clickedcta", "purchases", "link_clicks"]) target[key] += source[key] || 0;
  if (source.spend != null) target.spend = (target.spend ?? 0) + source.spend;
}
const emptyNode = (id, level, name, status) => ({
  id, level, name, status, spend: null, link_clicks: 0,
  registrations: 0, attended: 0, clickedcta: 0, purchases: 0, children: new Map(),
});

// rows → campaign › ad set › ad tree, sorted by spend then registrations.
function buildTree(report, variant) {
  const names = report.names || {};
  const variantMap = report.campaign_variants?.map || {};
  const purchaseColumns = report.purchase_columns || [];
  const campaigns = new Map();
  for (const row of report.rows) {
    const t = tally(row.counts, variant, purchaseColumns);
    // In a variant view, spend shows only for campaigns mapped to that variant,
    // and only from the day the mapping started (mapped_spend).
    const all = variant === "all";
    const spendShown = all || variantMap[row.campaign_id] === variant;
    const leaf = {
      ...t,
      spend: !spendShown ? null : all ? row.spend : row.mapped_spend,
      link_clicks: !spendShown ? 0 : all ? row.link_clicks : row.mapped_link_clicks,
    };
    if (!leaf.registrations && !leaf.attended && !leaf.clickedcta && !leaf.purchases && !leaf.spend) continue;
    const cId = row.campaign_id || "unknown";
    const sId = row.adset_id || "unknown";
    const aId = row.ad_id || "unknown";
    if (!campaigns.has(cId)) campaigns.set(cId, emptyNode(cId, "campaign", names[cId]?.name || (row.campaign_id ? `Campaign ${cId}` : "Unknown campaign"), names[cId]?.status));
    const c = campaigns.get(cId);
    if (!c.children.has(sId)) c.children.set(sId, emptyNode(sId, "adset", names[sId]?.name || (row.adset_id ? `Ad set ${sId}` : "Unknown ad set"), names[sId]?.status));
    const s = c.children.get(sId);
    if (!s.children.has(aId)) s.children.set(aId, emptyNode(aId, "ad", names[aId]?.name || (row.ad_id ? `Ad ${aId}` : "Unknown ad"), names[aId]?.status));
    const a = s.children.get(aId);
    addInto(a, leaf); addInto(s, leaf); addInto(c, leaf);
  }
  const order = (map) => [...map.values()]
    .map(node => ({ ...node, children: order(node.children) }))
    .sort((x, y) => (y.spend ?? -1) - (x.spend ?? -1) || y.registrations - x.registrations);
  return order(campaigns);
}

function unattributedRows(report, variant) {
  const purchaseColumns = report.purchase_columns || [];
  const merged = new Map();
  for (const [reason, counts] of Object.entries(report.unattributed || {})) {
    const [label, help] = REASONS[reason] || [reason, ""];
    const t = tally(counts, variant, purchaseColumns);
    if (!merged.has(label)) merged.set(label, { id: label, label, help, ...t });
    else addInto(merged.get(label), t);
  }
  return [...merged.values()].filter(r => r.registrations || r.attended || r.clickedcta || r.purchases)
    .sort((a, b) => b.registrations - a.registrations);
}

const COLUMNS = [
  ["spend", "Spend", r => money(r.spend)],
  ["link_clicks", "Link clicks", r => (r.spend == null ? "—" : count(r.link_clicks))],
  ["registrations", "Registrations", r => count(r.registrations)],
  ["cpr", "Cost / reg", r => money(ratio(r.spend, r.registrations))],
  ["attended", "Attended", r => count(r.attended)],
  ["show", "Show rate", r => pct(r.attended, r.registrations)],
  ["clickedcta", "Clicked CTA", r => count(r.clickedcta)],
  ["purchases", "Purchases", r => count(r.purchases)],
  ["cpa", "Cost / purchase", r => money(ratio(r.spend, r.purchases))],
];

function Row({ node, depth, open, onToggle }) {
  const expandable = node.children?.length > 0;
  const isOpen = open.has(node.level + node.id);
  return (
    <>
      <tr className={`v4-ad-row v4-ad-${node.level}`}>
        <th scope="row" style={{ "--depth": depth }}>
          {expandable ? (
            <button type="button" aria-expanded={isOpen} onClick={() => onToggle(node.level + node.id)}>
              <ChevronRight size={15} aria-hidden="true" />
              <span>{node.name}</span>
            </button>
          ) : (
            <span className="v4-ad-leaf">{node.name}</span>
          )}
          {node.status && node.status !== "ACTIVE" && <small className="v4-ad-status">{node.status.toLowerCase().replaceAll("_", " ")}</small>}
        </th>
        {COLUMNS.map(([key, , render]) => <td key={key}>{render(node)}</td>)}
      </tr>
      {expandable && isOpen && node.children.map(child => (
        <Row key={child.level + child.id} node={child} depth={depth + 1} open={open} onToggle={onToggle} />
      ))}
    </>
  );
}

export function AdReport({ report, loading, error, onRefresh, variant, controls, periodLabel }) {
  const [open, setOpen] = useState(() => new Set());
  const tree = useMemo(() => (report ? buildTree(report, variant) : []), [report, variant]);
  const missing = useMemo(() => (report ? unattributedRows(report, variant) : []), [report, variant]);
  const totals = useMemo(() => {
    const t = { spend: null, link_clicks: 0, registrations: 0, attended: 0, clickedcta: 0, purchases: 0 };
    for (const c of tree) addInto(t, c);
    const attributed = t.registrations;
    for (const m of missing) addInto(t, { ...m, spend: null });
    return { ...t, attributed };
  }, [tree, missing]);
  const toggle = (key) => setOpen(prev => {
    const next = new Set(prev);
    next.has(key) ? next.delete(key) : next.add(key);
    return next;
  });
  const expandAll = () => setOpen(new Set(tree.flatMap(c => [c.level + c.id, ...c.children.map(s => s.level + s.id)])));
  const spendGap = report && report.spend_days < report.expected_days;

  return (
    <div className="v4-report v4-ad-report">
      <ReportHeader
        title="Reports"
        note="Facebook campaigns, ad sets and ads. Each person is credited to their last ad click in the 7 days before registering."
      >
        {controls}
        <Button variant="outline" onClick={onRefresh}>
          <RefreshCw />
          Refresh
        </Button>
      </ReportHeader>
      <dl className="v4-email-totals v4-ad-totals">
        {[
          ["Spend", money(totals.spend)],
          ["Registrations", count(totals.registrations)],
          ["Cost / reg", money(ratio(totals.spend, totals.registrations))],
          ["Purchases", count(totals.purchases)],
          ["Cost / purchase", money(ratio(totals.spend, totals.purchases))],
          ["Credited to an ad", pct(totals.attributed, totals.registrations)],
        ].map(([label, value]) => (
          <div key={label}><dt>{label}</dt><dd>{report ? value : "—"}</dd></div>
        ))}
      </dl>
      {loading || error || !report ? (
        <State loading={loading || !report} error={error} onRetry={onRefresh} />
      ) : (
        <>
          <div className="v4-ad-bar">
            <h2 className="v4-report-subhead">By campaign{periodLabel ? ` · ${periodLabel}` : ""}</h2>
            <div className="v4-report-tools">
              <Button variant="ghost" size="sm" onClick={expandAll}>Expand all</Button>
              <Button variant="ghost" size="sm" onClick={() => setOpen(new Set())}>Collapse</Button>
            </div>
          </div>
          <div className="v4-ad-scroll">
            <table className="v4-ad-table">
              <thead>
                <tr>
                  <th scope="col">Campaign › Ad set › Ad</th>
                  {COLUMNS.map(([key, label]) => <th scope="col" key={key}>{label}</th>)}
                </tr>
              </thead>
              <tbody>
                {tree.map(node => <Row key={node.id} node={node} depth={0} open={open} onToggle={toggle} />)}
                {!tree.length && (
                  <tr><td colSpan={COLUMNS.length + 1} className="v4-ad-empty">No ad activity in this range.</td></tr>
                )}
              </tbody>
              {missing.length > 0 && (
                <tbody className="v4-ad-missing">
                  <tr className="v4-ad-divider"><th scope="rowgroup" colSpan={COLUMNS.length + 1}>Not credited to an ad</th></tr>
                  {missing.map(m => (
                    <tr key={m.id} className="v4-ad-row">
                      <th scope="row"><span className="v4-ad-leaf" title={m.help}>{m.label}</span><small className="v4-ad-help">{m.help}</small></th>
                      {COLUMNS.map(([key, , render]) => <td key={key}>{["spend", "link_clicks", "cpr", "cpa"].includes(key) ? "" : render(m)}</td>)}
                    </tr>
                  ))}
                </tbody>
              )}
              <tfoot>
                <tr className="v4-ad-row v4-ad-total">
                  <th scope="row">Total</th>
                  {COLUMNS.map(([key, , render]) => <td key={key}>{render(totals)}</td>)}
                </tr>
              </tfoot>
            </table>
          </div>
          <p className="v4-ad-foot">
            {variant !== "all" && `In a variant view, spend shows only for campaigns mapped to that variant${report.campaign_variants?.since ? `, from ${new Date(report.campaign_variants.since + "T12:00:00Z").toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" })}` : ""}. `}
            {spendGap && `Per-ad spend is loaded for ${report.spend_days} of ${report.expected_days} days in this range. `}
            Counts match the dashboard: people per day, registrations on their webinar day.
          </p>
        </>
      )}
    </div>
  );
}
