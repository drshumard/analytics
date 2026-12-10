import { useMemo } from "react";
import {
  ChevronLeft,
  ChevronRight,
  Mail,
  Radio,
  RefreshCw,
  Search,
  Settings2,
  UserRound,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableHead,
  TableHeader,
  TableRow,
  TableCell,
} from "@/components/ui/table";
import {
  Accordion,
  AccordionContent,
  AccordionItem,
  AccordionTrigger,
} from "@/components/ui/accordion";
import { Choice } from "./Filters";
import "./reports.css";

const count = (n) => (n == null ? "—" : Number(n).toLocaleString("en-US"));
const stages = [
  ["", "All people", "total"],
  ["registration", "Registered", "registrations"],
  ["attended", "Attended", "attended"],
  ["replay", "Replay", "replays"],
  ["viewedcta", "Saw CTA", "viewedcta"],
  ["clickedcta", "Clicked CTA", "clickedcta"],
  ["purchase", "Purchased", "purchases"],
];
const eventDay = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles",
  weekday: "long",
  month: "short",
  day: "numeric",
  year: "numeric",
});
const time = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles",
  hour: "numeric",
  minute: "2-digit",
});
export function ReportHeader({ title, note, children }) {
  return (
    <header className="v4-report-head">
      <div>
        <h1>{title}</h1>
        {note && <p>{note}</p>}
      </div>
      <div className="v4-report-tools">{children}</div>
    </header>
  );
}
export function State({ loading, error, empty, onRetry }) {
  return (
    <div className="v4-report-state" role={error ? "alert" : "status"}>
      {loading ? "Loading…" : error || empty}
      {error && onRetry && (
        <Button variant="outline" size="sm" onClick={onRetry}>
          Retry
        </Button>
      )}
    </div>
  );
}
export function People({
  contacts,
  stats,
  total,
  offset,
  pageSize,
  setOffset,
  search,
  setSearch,
  stage,
  setStage,
  salesPage,
  setSalesPage,
  pages,
  onConfigure,
  onOpen,
  sourceLabel,
  relativeTime,
  loading,
  error,
  onRetry,
}) {
  const options = [
    ["", "All sales pages"],
    ...Array.from(new Set(Object.values(pages?.map || {})), (v) => [v, v]),
  ];
  return (
    <div className="v4-report">
      <ReportHeader
        title="People"
        note={
          total == null
            ? "Funnel contacts and their journeys."
            : `${count(total)} ${total === 1 ? "contact" : "contacts"} ${stage || search || salesPage ? "matching your filters" : "in this workspace"}`
        }
      >
        {onConfigure && (
          <Button variant="outline" onClick={onConfigure}>
            <Settings2 />
            Sales pages
          </Button>
        )}
      </ReportHeader>
      <div className="v4-directory">
        <aside className="v4-stage-list">
          <h2>Funnel stage</h2>
          {stages.map(([id, label, key]) => (
            <button
              key={key}
              aria-pressed={id === stage}
              onClick={() => setStage(id)}
            >
              {label}
              <span>{count(stats?.[key])}</span>
            </button>
          ))}
        </aside>
        <section className="v4-contact-results">
          <div className="v4-report-tools">
            <div className="v4-searchbox">
              <Search />
              <Input
                type="search"
                aria-label="Search people"
                placeholder="Search name, email or phone"
                value={search}
                onChange={(e) => setSearch(e.target.value)}
              />
            </div>
            {options.length > 1 && (
              <Choice
                label="Sales page"
                name={salesPage || "All sales pages"}
                options={options}
                value={salesPage}
                onChange={setSalesPage}
              />
            )}
          </div>
          {loading || error || !contacts.length ? (
            <State
              loading={loading}
              error={error}
              empty="No contacts found."
              onRetry={onRetry}
            />
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  {["Contact", "Stage", "Source / visits", "Last seen"].map(
                    (l, i) => (
                      <TableHead
                        key={l}
                        className={i > 1 ? "v4-wide-cell" : ""}
                      >
                        {l}
                      </TableHead>
                    ),
                  )}
                </TableRow>
              </TableHeader>
              <TableBody>
                {contacts.map((c, i) => (
                  <TableRow key={c.contact_id || c.email || i}>
                    <TableCell>
                      <button
                        className="v4-person-link"
                        onClick={() => onOpen(c)}
                      >
                        <span className="v4-person-icon">
                          <UserRound size={16} />
                        </span>
                        <span>
                          <strong>
                            {c.name || c.email || c.phone || "Unknown person"}
                          </strong>
                          <small>
                            {[c.email, c.phone].filter(Boolean).join(" · ")}
                          </small>
                          {(c.is_shared_ip ||
                            c.has_linked ||
                            c.sales_pages_hit?.length > 0) && (
                            <small>
                              {[
                                c.is_shared_ip && "Shared IP",
                                c.has_linked && "Linked identities",
                                ...(c.sales_pages_hit || []),
                              ]
                                .filter(Boolean)
                                .join(" · ")}
                            </small>
                          )}
                        </span>
                      </button>
                    </TableCell>
                    <TableCell>
                      <Badge variant="secondary">
                        {stages.find(([id]) => id === c.stage)?.[1] ||
                          c.stage ||
                          "Unknown"}
                      </Badge>
                    </TableCell>
                    <TableCell className="v4-wide-cell">
                      {sourceLabel(c.attribution) || "—"}
                      <small>
                        {c.is_tracked
                          ? `${count(c.visit_count)} visits`
                          : "Legacy contact"}
                      </small>
                    </TableCell>
                    <TableCell className="v4-wide-cell">
                      {c.last_activity ? relativeTime(c.last_activity) : "—"}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
          {total > pageSize && (
            <footer className="v4-directory-paging">
              <span>
                {offset + 1}–{Math.min(offset + pageSize, total)} of{" "}
                {count(total)}
              </span>
              <Button
                variant="outline"
                size="icon"
                disabled={!offset}
                aria-label="Previous page"
                onClick={() => setOffset(Math.max(0, offset - pageSize))}
              >
                <ChevronLeft />
              </Button>
              <Button
                variant="outline"
                size="icon"
                disabled={offset + pageSize >= total}
                aria-label="Next page"
                onClick={() => setOffset(offset + pageSize)}
              >
                <ChevronRight />
              </Button>
            </footer>
          )}
        </section>
      </div>
    </div>
  );
}
const pctText = (n) => (n == null ? "—" : n + "%");
const pagePath = (url) => url.replace(/^https?:\/\/(www\.)?/, "");
const shortDay = new Intl.DateTimeFormat("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });
const EMAIL_SOURCE_COLUMNS = [
  ["clicks", "Clicks", (r) => count(r.clicks)],
  ["people", "People", (r) => count(r.people)],
  ["reached_checkout", "Reached checkout", (r) => count(r.reached_checkout)],
  ["buyers", "Buyers", (r) => count(r.buyers)],
  ["conversion", "Conversion", (r) => pctText(r.conversion)],
];
const CHECKOUT_COLUMNS = [
  ["visitors", "Visitors", (r) => count(r.visitors)],
  ["visits", "Page views", (r) => count(r.visits)],
  ["buyers", "Buyers", (r) => count(r.buyers)],
  ["conversion", "Conversion", (r) => pctText(r.conversion)],
];
const DAY_COLUMNS = [
  ["clicks", "Clicks", (r) => count(r.clicks)],
  ["people", "People", (r) => count(r.people)],
  ["buyers", "Buyers", (r) => count(r.buyers)],
  ["checkout_visitors", "Checkout visitors", (r) => count(r.checkout_visitors)],
  ["checkout_buyers", "Checkout buyers", (r) => count(r.checkout_buyers)],
];

function EmailTable({ label, columns, rows, rowKey, renderName, total, empty }) {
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
          {!rows.length && (
            <tr><td colSpan={columns.length + 1} className="v4-ad-empty">{empty}</td></tr>
          )}
        </tbody>
        {total && rows.length > 0 && (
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

export function EmailReport({ report, loading, error, onRefresh, onOpen, controls, onConfigure }) {
  const t = report?.totals;
  const checkoutTotal = t && {
    visitors: t.checkout_visitors, visits: t.checkout_visits, buyers: t.checkout_buyers,
    conversion: t.checkout_visitors ? Math.round((t.checkout_buyers / t.checkout_visitors) * 1000) / 10 : 0,
  };
  return (
    <div className="v4-report v4-ad-report">
      <ReportHeader
        title="Email report"
        note={
          t?.window_days
            ? `Email clicks, checkout visits and purchases within ${t.window_days} days of a click.`
            : "Email clicks, checkout visits and the purchases that followed."
        }
      >
        {controls}
        {onConfigure && (
          <Button variant="outline" onClick={onConfigure}>
            <Settings2 />
            Checkout pages
          </Button>
        )}
        <Button variant="outline" onClick={onRefresh}>
          <RefreshCw />
          Refresh
        </Button>
      </ReportHeader>
      <dl className="v4-email-totals v4-ad-totals">
        {[
          ["Clicks", count(t?.clicks)],
          ["People", count(t?.people)],
          ["Reached checkout", count(t?.reached_checkout)],
          ["Buyers", count(t?.buyers)],
          ["Conversion", t ? pctText(t.conversion) : "—"],
          ["Checkout visitors", count(t?.checkout_visitors)],
        ].map(([label, value]) => (
          <div key={label}><dt>{label}</dt><dd>{report ? value : "—"}</dd></div>
        ))}
      </dl>
      {loading || error || !report ? (
        <State loading={loading || !report} error={error} onRetry={onRefresh} />
      ) : (
        <>
          <h2 className="v4-report-subhead">By email source</h2>
          <EmailTable
            label="Source"
            columns={EMAIL_SOURCE_COLUMNS}
            rows={report.sources}
            rowKey={(r) => r.source}
            total={t}
            empty="No email clicks in this range."
            renderName={(r) => (
              <button type="button" onClick={() => onOpen(r.source)} title="See every click">
                <Mail size={15} aria-hidden="true" />
                <span>{r.source === "(no source)" ? "Unspecified source" : r.source}</span>
              </button>
            )}
          />
          <div className="v4-ad-bar v4-email-section">
            <h2 className="v4-report-subhead">Email checkout pages</h2>
            {onConfigure && report.pages.length > 0 && (
              <div className="v4-report-tools">
                <Button variant="ghost" size="sm" onClick={onConfigure}>Edit pages</Button>
              </div>
            )}
          </div>
          {report.pages.length ? (
            <EmailTable
              label="Page"
              columns={CHECKOUT_COLUMNS}
              rows={report.pages}
              rowKey={(r) => r.url}
              total={report.pages.length > 1 ? checkoutTotal : null}
              renderName={(r) => <a className="v4-email-page" href={r.url} target="_blank" rel="noreferrer">{pagePath(r.url)}</a>}
            />
          ) : (
            <div className="v4-email-none">
              <p>No email checkout pages yet. Add the URLs of checkout pages that only email links point to, and every visit and purchase on them shows here.</p>
              {onConfigure && <Button variant="outline" onClick={onConfigure}>Add checkout pages</Button>}
            </div>
          )}
          <h2 className="v4-report-subhead v4-email-section">By day</h2>
          <EmailTable
            label="Day"
            columns={DAY_COLUMNS}
            rows={report.days}
            rowKey={(r) => r.day}
            empty="No email activity in this range."
            renderName={(r) => shortDay.format(new Date(r.day + "T12:00:00Z"))}
          />
          <p className="v4-ad-foot">
            A click is one opened email link; later page views by the same person aren't counted again. Before Dec 10, 2026 the tracker couldn't mark the click itself, so each person's first visit from an email source stands in for it. Buyers purchased after their click (or checkout visit), at any time. Days are Pacific time.
          </p>
        </>
      )}
    </div>
  );
}
export function Activity({ result, filter, types, onFilter }) {
  const groups = useMemo(() => {
    const byDay = new Map();
    for (const ev of result?.rows || []) {
      const key = eventDay.format(new Date(ev.event_time));
      if (!byDay.has(key)) byDay.set(key, []);
      byDay.get(key).push(ev);
    }
    return [...byDay];
  }, [result]);
  return (
    <div className="v4-report">
      <ReportHeader
        title="Activity"
        note="Recent funnel events in Pacific time."
      >
        <Choice
          label="Event type"
          name={types.get(filter) || "All events"}
          value={filter}
          onChange={onFilter}
          options={Array.from([["", "All events"], ...types])}
        />
      </ReportHeader>
      {!result || result.error || !groups.length ? (
        <State
          loading={!result}
          error={result?.error}
          empty="No events for this filter."
        />
      ) : (
        groups.map(([day, rows]) => (
          <section className="v4-timeline" key={day}>
            <h2>{day}</h2>
            <Accordion type="multiple">
              {rows.map((ev, i) => (
                <AccordionItem key={ev.id || i} value={String(ev.id || i)}>
                  <AccordionTrigger>
                    <time dateTime={ev.event_time}>
                      {time.format(new Date(ev.event_time))}
                    </time>
                    <span className="v4-event-icon">
                      <Radio size={16} />
                    </span>
                    <span>
                      <strong>
                        {types.get(ev.event_type) || ev.event_type}
                      </strong>
                      <small>
                        {ev.name ||
                          ev.email ||
                          ev.phone ||
                          "No contact details"}
                      </small>
                    </span>
                  </AccordionTrigger>
                  <AccordionContent>
                    <dl>
                      {[
                        ["Email", ev.email],
                        ["Phone", ev.phone],
                        ...Object.entries(ev.metadata || {}),
                      ]
                        .filter(([, v]) => v != null && v !== "")
                        .map(([k, v]) => (
                          <div key={k}>
                            <dt>{k.replaceAll("_", " ")}</dt>
                            <dd>
                              {typeof v === "object"
                                ? JSON.stringify(v)
                                : String(v)}
                            </dd>
                          </div>
                        ))}
                    </dl>
                    {!ev.email &&
                      !ev.phone &&
                      !Object.keys(ev.metadata || {}).length &&
                      "No additional details."}
                  </AccordionContent>
                </AccordionItem>
              ))}
            </Accordion>
          </section>
        ))
      )}
    </div>
  );
}
