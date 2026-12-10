import { useId, useMemo, useState } from "react";
import { RefreshCw, Settings2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { ReportHeader, State } from "./Reports";
import "./email-report.css";

// Email report: who opened email links, where they landed, and who bought after.
// Built by GET /api/crm/email-report; this file only shapes and renders it.

const count = (n) => (n == null ? "—" : Number(n).toLocaleString("en-US"));
const pctText = (n) => (n == null ? "—" : n + "%");
const share = (a, b) => (b ? Math.round((a / b) * 1000) / 10 : 0);
const pagePath = (url) => url.replace(/^https?:\/\/(www\.)?/, "");
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
const dayFmt = new Intl.DateTimeFormat("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });
const shortFmt = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const monthFmt = new Intl.DateTimeFormat("en-US", { month: "short", year: "numeric", timeZone: "UTC" });
const utc = (day) => new Date(day + "T12:00:00Z");

function niceMax(v) {
  if (v <= 4) return 4;
  const m = 10 ** Math.floor(Math.log10(v));
  return ([1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find((n) => n * m >= v) || 10) * m;
}

// Daily rows → day / week / month buckets depending on how long the range is.
function bucketize(days) {
  const asc = [...days].sort((a, b) => a.day.localeCompare(b.day));
  if (!asc.length) return { unit: "day", buckets: [] };
  const span = (utc(asc.at(-1).day) - utc(asc[0].day)) / 86_400_000 + 1;
  const unit = span <= 31 ? "day" : span <= 123 ? "week" : "month";
  const buckets = [];
  for (const d of asc) {
    const date = utc(d.day);
    let key = d.day;
    if (unit === "week") { date.setUTCDate(date.getUTCDate() - ((date.getUTCDay() + 6) % 7)); key = date.toISOString().slice(0, 10); }
    if (unit === "month") key = d.day.slice(0, 7);
    let b = buckets.at(-1);
    if (!b || b.key !== key) { b = { key, start: d.day, end: d.day, clicks: 0, buyers: 0 }; buckets.push(b); }
    b.end = d.day; b.clicks += d.clicks; b.buyers += d.buyers;
  }
  return { unit, buckets };
}
function bucketLabel(b, unit) {
  if (unit === "day") return dayFmt.format(utc(b.start));
  if (unit === "month") return monthFmt.format(utc(b.start));
  return shortFmt.formatRange(utc(b.start), utc(b.end));
}

function ClicksChart({ days }) {
  const id = useId();
  const [hovered, setHovered] = useState(null);
  const { unit, buckets } = useMemo(() => bucketize(days), [days]);
  if (!buckets.length) return null;
  const max = niceMax(Math.max(...buckets.map((b) => b.clicks)));
  const active = Math.min(hovered ?? buckets.length - 1, buckets.length - 1);
  const focus = buckets[active];
  const ticks = [...new Set([0, Math.round((buckets.length - 1) / 2), buckets.length - 1])];
  return (
    <section className="v4-em-panel v4-em-trend" aria-labelledby={id}>
      <div className="v4-em-panel-head">
        <h2 id={id}>Email clicks</h2>
        <p>{{ day: "Per day", week: "Per week", month: "Per month" }[unit]} · dark part = bought afterwards</p>
      </div>
      <div className="v4-em-chart" style={{ "--bins": buckets.length }}>
        <div className="v4-em-grid" aria-hidden="true">
          {[max, max / 2, 0].map((v) => <span key={v}><b>{compact.format(v)}</b><i /></span>)}
        </div>
        <div className="v4-em-bars" role="group" aria-label={`Email clicks per ${unit}`} onMouseLeave={() => setHovered(null)}>
          {buckets.map((b, i) => (
            <button
              type="button" key={b.key}
              data-active={i === active || undefined}
              tabIndex={i === active ? 0 : -1}
              aria-label={`${bucketLabel(b, unit)}: ${b.clicks} clicks, ${b.buyers} bought`}
              onMouseEnter={() => setHovered(i)} onFocus={() => setHovered(i)} onClick={() => setHovered(i)}
              onKeyDown={(e) => {
                const next = { ArrowLeft: i - 1, ArrowRight: i + 1 }[e.key];
                if (next >= 0 && next < buckets.length) { e.preventDefault(); e.currentTarget.parentElement.children[next].focus(); }
              }}
            >
              {b.clicks > 0 && (
                <span className="v4-em-bar" style={{ height: `max(2px, ${(b.clicks / max) * 100}%)` }}>
                  {b.buyers > 0 && <span className="v4-em-bar-buy" style={{ height: `max(2px, ${Math.min(100, (b.buyers / b.clicks) * 100)}%)` }} />}
                </span>
              )}
            </button>
          ))}
        </div>
        <div className="v4-em-x" aria-hidden="true">
          {ticks.map((i) => (
            <span key={i} style={{ gridColumn: i + 1 }}>{unit === "month" ? monthFmt.format(utc(buckets[i].start)) : shortFmt.format(utc(buckets[i].start))}</span>
          ))}
        </div>
      </div>
      <div className="v4-em-foot" aria-live="polite">
        <span>{bucketLabel(focus, unit)}</span>
        <span><strong>{count(focus.clicks)}</strong> clicks · <strong>{count(focus.buyers)}</strong> bought</span>
      </div>
    </section>
  );
}

function Funnel({ totals, hasCheckout }) {
  const id = useId();
  const base = totals.people;
  const steps = [
    ["Opened an email link", base],
    hasCheckout && ["Reached an email checkout", totals.reached_checkout],
    ["Bought afterwards", totals.buyers],
  ].filter(Boolean);
  return (
    <section className="v4-em-panel v4-em-funnel" aria-labelledby={id}>
      <div className="v4-em-panel-head">
        <h2 id={id}>From click to purchase</h2>
        <p>People in this range</p>
      </div>
      <ol>
        {steps.map(([label, n], i) => (
          <li key={label}>
            <div><span>{label}</span><strong>{count(n)}</strong></div>
            <span className="v4-em-track"><span style={{ width: `${base ? Math.max(n ? 1.5 : 0, (n / base) * 100) : 0}%` }} data-step={i} /></span>
            <small>{i === 0 ? "everyone who clicked" : `${share(n, base)}% of people who clicked`}</small>
          </li>
        ))}
      </ol>
      {!hasCheckout && <p className="v4-em-note">Add your email checkout pages to see how many reach checkout.</p>}
    </section>
  );
}

function Table({ label, columns, rows, rowKey, renderName, total, empty }) {
  return (
    <div className="v4-ad-scroll v4-email-scroll">
      <table className="v4-ad-table">
        <thead>
          <tr>
            <th scope="col">{label}</th>
            {columns.map(([key, name]) => <th scope="col" key={key}>{name}</th>)}
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={rowKey(r)} className="v4-ad-row">
              <th scope="row">{renderName(r)}</th>
              {columns.map(([key, , render]) => <td key={key}>{render(r)}</td>)}
            </tr>
          ))}
          {!rows.length && <tr><td colSpan={columns.length + 1} className="v4-ad-empty">{empty}</td></tr>}
        </tbody>
        {total && rows.length > 1 && (
          <tfoot>
            <tr className="v4-ad-row v4-ad-total">
              <th scope="row">Total</th>
              {columns.map(([key, , render]) => <td key={key}>{render(total)}</td>)}
            </tr>
          </tfoot>
        )}
      </table>
    </div>
  );
}

const CLICK_COLUMNS = [
  ["clicks", "Clicks", (r) => count(r.clicks)],
  ["people", "People", (r) => count(r.people)],
  ["buyers", "Bought", (r) => count(r.buyers)],
  ["conversion", "Conversion", (r) => pctText(r.conversion)],
];
const CHECKOUT_COLUMNS = [
  ["visitors", "Visitors", (r) => count(r.visitors)],
  ["visits", "Page views", (r) => count(r.visits)],
  ["buyers", "Bought", (r) => count(r.buyers)],
  ["conversion", "Conversion", (r) => pctText(r.conversion)],
];
const DAY_COLUMNS = [
  ["clicks", "Clicks", (r) => count(r.clicks)],
  ["people", "People", (r) => count(r.people)],
  ["buyers", "Bought", (r) => count(r.buyers)],
  ["checkout_visitors", "Checkout visitors", (r) => count(r.checkout_visitors)],
  ["checkout_buyers", "Checkout buyers", (r) => count(r.checkout_buyers)],
];

export function EmailReport({ report, loading, error, onRefresh, onOpen, controls, onConfigure }) {
  const t = report?.totals;
  const named = (report?.emails || []).filter((e) => e.named);
  const landing = report?.landing_pages || [];
  const topClicks = Math.max(1, ...landing.map((p) => p.clicks));
  const checkoutTotal = t && {
    visitors: t.checkout_visitors, visits: t.checkout_visits, buyers: t.checkout_buyers,
    conversion: share(t.checkout_buyers, t.checkout_visitors),
  };
  return (
    <div className="v4-report v4-ad-report v4-email-report">
      <ReportHeader title="Email report" note="Who opened your email links, where they landed, and who bought afterwards.">
        {controls}
        {onConfigure && (
          <Button variant="outline" onClick={onConfigure}><Settings2 />Checkout pages</Button>
        )}
        <Button variant="outline" onClick={onRefresh}><RefreshCw />Refresh</Button>
      </ReportHeader>
      <dl className="v4-email-totals v4-ad-totals">
        {[
          ["Email clicks", count(t?.clicks)],
          ["People", count(t?.people)],
          ["Bought afterwards", count(t?.buyers)],
          ["Conversion", t ? pctText(t.conversion) : "—"],
          ["Reached checkout", count(t?.reached_checkout)],
          ["Checkout visitors", count(t?.checkout_visitors)],
        ].map(([label, value]) => (
          <div key={label}><dt>{label}</dt><dd>{report ? value : "—"}</dd></div>
        ))}
      </dl>
      {loading || error || !report ? (
        <State loading={loading || !report} error={error} onRetry={onRefresh} />
      ) : (
        <>
          <div className="v4-em-panels">
            {report.days.length > 0 ? <ClicksChart days={report.days} /> : <section className="v4-em-panel" />}
            <Funnel totals={t} hasCheckout={report.checkout_pages.length > 0} />
          </div>

          <h2 className="v4-report-subhead">Where email clicks went</h2>
          <Table
            label="Landing page"
            columns={CLICK_COLUMNS}
            rows={landing}
            rowKey={(r) => r.page}
            total={t}
            empty="No email clicks in this range."
            renderName={(r) => (
              <button type="button" className="v4-em-name" onClick={() => onOpen({ page: r.page, title: pagePath(r.page), clicks: r.clicks, people: r.people, buyers: r.buyers })} title="See who clicked">
                <span className="v4-em-name-text">
                  <span>{pagePath(r.page)}</span>
                  {r.checkout && <small className="v4-em-badge">Email checkout</small>}
                </span>
                <span className="v4-em-share" aria-hidden="true"><span style={{ width: `${(r.clicks / topClicks) * 100}%` }} /></span>
              </button>
            )}
          />

          <div className="v4-ad-bar v4-email-section">
            <h2 className="v4-report-subhead">Named emails</h2>
          </div>
          {named.length > 0 && (
            <Table
              label="Email (campaign › email)"
              columns={CLICK_COLUMNS}
              rows={named}
              rowKey={(r) => r.label}
              renderName={(r) => (
                <button type="button" className="v4-em-name" onClick={() => onOpen({ label: r.label, title: r.label, clicks: r.clicks, people: r.people, buyers: r.buyers })} title="See who clicked">
                  <span className="v4-em-name-text"><span>{r.label}</span></span>
                </button>
              )}
            />
          )}
          <p className="v4-em-tip">
            {named.length ? "Only links that name their email show here. " : "None of the email links in this range name their email. "}
            To give every email its own row, add <code>utm_campaign</code> and <code>utm_content</code> to the GHL links. Add <code>he={"{{contact.email}}"}</code> too, so we know who clicked and can match their purchase (most clicks are anonymous without it). Example: <code>…?utm_source=email&utm_medium=email+marketing&utm_campaign=black_friday&utm_content=email2&he={"{{contact.email}}"}</code>
          </p>

          <div className="v4-ad-bar v4-email-section">
            <h2 className="v4-report-subhead">Email checkout pages</h2>
            {onConfigure && report.pages.length > 0 && (
              <div className="v4-report-tools"><Button variant="ghost" size="sm" onClick={onConfigure}>Edit pages</Button></div>
            )}
          </div>
          {report.pages.length ? (
            <Table
              label="Page"
              columns={CHECKOUT_COLUMNS}
              rows={report.pages}
              rowKey={(r) => r.url}
              total={checkoutTotal}
              renderName={(r) => <a className="v4-email-page" href={r.url} target="_blank" rel="noreferrer">{pagePath(r.url)}</a>}
            />
          ) : (
            <div className="v4-email-none">
              <p>No email checkout pages yet. Add the URLs of checkout pages that only email links point to, and every visit and purchase on them shows here.</p>
              {onConfigure && <Button variant="outline" onClick={onConfigure}>Add checkout pages</Button>}
            </div>
          )}

          <h2 className="v4-report-subhead v4-email-section">Day by day</h2>
          <Table
            label="Day"
            columns={DAY_COLUMNS}
            rows={report.days}
            rowKey={(r) => r.day}
            empty="No email activity in this range."
            renderName={(r) => dayFmt.format(utc(r.day))}
          />
          <p className="v4-ad-foot">
            An email click is someone opening an email link: GHL links (<code>utm_source=email</code>) or tracked links with <code>el=</code>. Opening the same page again that day counts once. Bought = any purchase after the click. Days are Pacific time.
          </p>
        </>
      )}
    </div>
  );
}
