import { useEffect, useId, useRef, useState } from "react";
import {
  ArrowDown,
  ArrowDownUp,
  ArrowUp,
  Calculator,
  Check,
  ChevronLeft,
  ChevronRight,
  Database,
  Download,
  ListFilter,
  Pencil,
  Play,
  Plus,
  Trash2,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Textarea } from "@/components/ui/textarea";
import { dayKey, dayTime } from "../reporting-period.js";
import "./admin.css";

const sources = [
  ["events", "Raw events"],
  ["daily_metrics", "Raw daily metrics"],
  ["dashboard", "Attributed dashboard events"],
];
const formats = [
  ["number", "Number"],
  ["percent", "Percent"],
  ["currency", "US dollars"],
];
const readable = new Intl.DateTimeFormat("en-US", {
  month: "long",
  day: "numeric",
  year: "numeric",
  timeZone: "UTC",
});
const numberFormat = new Intl.NumberFormat("en-US", {
  maximumFractionDigits: 2,
});
const dollars = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
});
const defaultFilters = {
  table: "events",
  dateFrom: "",
  dateTo: "",
  eventType: "",
  variant: "",
  search: "",
  limit: "500",
};
const anyOption = "__any";

function FieldSelect({ label, value, onChange, options, placeholder }) {
  const id = useId();
  return (
    <div className="ops-field">
      <Label htmlFor={id}>{label}</Label>
      <Select
        value={value || anyOption}
        onValueChange={(key) => onChange(key === anyOption ? "" : key)}
      >
        <SelectTrigger id={id} aria-label={label}>
          <SelectValue placeholder={placeholder} />
        </SelectTrigger>
        <SelectContent>
          {options.map(([key, text]) => (
            <SelectItem key={key} value={key || anyOption}>
              {text}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </div>
  );
}

function cellText(value) {
  if (value == null) return "";
  return typeof value === "object" ? JSON.stringify(value) : String(value);
}

function exportRows(results) {
  const columns = Object.keys(results.data[0]);
  const quote = (value) => '"' + cellText(value).replaceAll('"', '""') + '"';
  const csv = [
    columns.map(quote).join(","),
    ...results.data.map((row) => columns.map((c) => quote(row[c])).join(",")),
  ].join("\r\n");
  const url = URL.createObjectURL(
    new Blob([csv], { type: "text/csv;charset=utf-8" }),
  );
  const link = document.createElement("a");
  link.href = url;
  link.download = `${results.params.table}_export_${new Date().toISOString().slice(0, 10)}.csv`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 500);
}

function eventChoices(types) {
  const options =
    types instanceof Map
      ? new Map(types)
      : new Map(
          (types || []).map((item) =>
            typeof item === "string"
              ? [item, item]
              : [item.column_name, item.display_label],
          ),
        );
  options.set("purchases", options.get("purchases") || "Purchases");
  return [["", "All event types"], ...options];
}

export function NewQuery({ flash, getAuthHeaders, eventTypes, activeFunnel }) {
  const [filters, setFilters] = useState(defaultFilters);
  const [results, setResults] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [page, setPage] = useState(0);
  const requestRef = useRef(null);
  const formId = useId();
  const rawMetrics = filters.table === "daily_metrics";
  useEffect(() => {
    setFilters(defaultFilters);
    setLoading(false);
    setError("");
    setResults(null);
    return () => requestRef.current?.abort();
  }, [activeFunnel]);

  function change(name, value) {
    if (name === "table") {
      requestRef.current?.abort();
      setLoading(false);
      setResults(null);
      setError("");
      setFilters((previous) => ({
        ...previous,
        table: value,
        eventType: "",
        variant: "",
        search: "",
      }));
    } else {
      setFilters((previous) => ({ ...previous, [name]: value }));
    }
  }

  async function run(params) {
    requestRef.current?.abort();
    const controller = new AbortController();
    requestRef.current = controller;
    setLoading(true);
    setError("");
    try {
      const headers = await getAuthHeaders(activeFunnel);
      const response = await fetch("/api/admin/query", {
        method: "POST",
        headers,
        signal: controller.signal,
        body: JSON.stringify(params),
      });
      const body = await response.json();
      if (!response.ok)
        throw new Error(body.error || `Query failed (${response.status}).`);
      if (!controller.signal.aborted) {
        setResults({ ...body, params });
        setPage(0);
      }
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(err.message);
        flash?.(err.message, "err");
      }
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }

  function submit(event) {
    event.preventDefault();
    const params = {
      table: filters.table,
      limit: Number(filters.limit),
      sortDir: "desc",
    };
    for (const key of rawMetrics
      ? ["dateFrom", "dateTo"]
      : ["dateFrom", "dateTo", "search", "eventType", "variant"]) {
      if (filters[key]) params[key] = filters[key];
    }
    if (results?.params.sortBy)
      Object.assign(params, {
        sortBy: results.params.sortBy,
        sortDir: results.params.sortDir,
      });
    run(params);
  }

  const data = results?.data || [];
  const columns = data.length ? Object.keys(data[0]) : [];
  const pageSize = 40;
  const pageCount = Math.ceil(data.length / pageSize);
  return (
    <section className="ops-page">
      <header className="ops-title">
        <h1>Data explorer</h1>
      </header>
      <div className="ops-explorer">
        <form className="ops-query-form" onSubmit={submit}>
          <h2>
            <ListFilter size={16} aria-hidden="true" />
            Query filters
          </h2>
          <FieldSelect
            label="Data source"
            value={filters.table}
            onChange={(v) => change("table", v)}
            options={sources}
          />
          <div className="ops-dates">
            <div className="ops-field">
              <Label htmlFor={formId + "-from"}>From date</Label>
              <Input
                id={formId + "-from"}
                type="date"
                max={filters.dateTo || undefined}
                value={filters.dateFrom}
                onChange={(e) => change("dateFrom", e.target.value)}
              />
            </div>
            <div className="ops-field">
              <Label htmlFor={formId + "-to"}>To date</Label>
              <Input
                id={formId + "-to"}
                type="date"
                min={filters.dateFrom || undefined}
                value={filters.dateTo}
                onChange={(e) => change("dateTo", e.target.value)}
              />
            </div>
          </div>
          {!rawMetrics && (
            <>
              <FieldSelect
                label="Event type"
                value={filters.eventType}
                onChange={(v) => change("eventType", v)}
                options={eventChoices(eventTypes)}
              />
              <FieldSelect
                label={
                  filters.table === "dashboard"
                    ? "Attributed variant"
                    : "Event’s own variant"
                }
                value={filters.variant}
                onChange={(v) => change("variant", v)}
                options={[
                  ["", "All variants"],
                  ["A", "A"],
                  ["B", "B"],
                  ["C", "C"],
                  ["undetected", "Undetected"],
                ]}
              />
              <div className="ops-field">
                <Label htmlFor={formId + "-search"}>Name, email or phone</Label>
                <Input
                  id={formId + "-search"}
                  type="search"
                  value={filters.search}
                  onChange={(e) => change("search", e.target.value)}
                  placeholder="Search people"
                />
              </div>
            </>
          )}
          <FieldSelect
            label="Row limit"
            value={filters.limit}
            onChange={(v) => change("limit", v)}
            options={[100, 500, 1000, 5000].map((n) => [
              String(n),
              n.toLocaleString("en-US"),
            ])}
          />
          <Button type="submit" className="ops-primary" disabled={loading}>
            <Play size={15} />
            {loading ? "Running…" : "Run query"}
          </Button>
        </form>
        <section
          className="ops-query-results"
          aria-label="Query results"
          aria-busy={loading}
        >
          <header className="ops-result-head">
            <div>
              <h2>Results</h2>
              {results && (
                <p role="status">
                  {(results.count ?? data.length).toLocaleString()} matching
                  records
                  {data.length < results.count &&
                    ` · ${data.length.toLocaleString()} returned`}
                </p>
              )}
            </div>
            {data.length > 0 && (
              <Button
                variant="outline"
                size="sm"
                onClick={() => exportRows(results)}
              >
                <Download size={14} />
                Export CSV
              </Button>
            )}
          </header>
          {error && (
            <div className="ops-error" role="alert">
              {error}
            </div>
          )}
          {data.length === 0 ? (
            <div className="ops-idle">
              <Database size={25} strokeWidth={1.4} aria-hidden="true" />
              <h3>
                {loading
                  ? "Running query…"
                  : results
                    ? "No matching records"
                    : "No query yet"}
              </h3>
              <p>
                {results
                  ? "Adjust the filters and run the query again."
                  : "Choose a data source and run a query."}
              </p>
            </div>
          ) : (
            <>
              <div className="ops-table-frame">
                <Table aria-label="Query result records">
                  <TableHeader>
                    <TableRow>
                      {columns.map((column) => {
                        const current = results.params.sortBy === column;
                        const direction = results.params.sortDir;
                        const Icon = !current
                          ? ArrowDownUp
                          : direction === "asc"
                            ? ArrowUp
                            : ArrowDown;
                        return (
                          <TableHead
                            key={column}
                            aria-sort={
                              current
                                ? direction === "asc"
                                  ? "ascending"
                                  : "descending"
                                : "none"
                            }
                          >
                            <button
                              type="button"
                              disabled={loading}
                              onClick={() =>
                                run({
                                  ...results.params,
                                  sortBy: column,
                                  sortDir:
                                    current && direction === "desc"
                                      ? "asc"
                                      : "desc",
                                })
                              }
                            >
                              {column}
                              <Icon size={12} aria-hidden="true" />
                            </button>
                          </TableHead>
                        );
                      })}
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {data
                      .slice(page * pageSize, (page + 1) * pageSize)
                      .map((row, i) => (
                        <TableRow key={i}>
                          {columns.map((column) => (
                            <TableCell
                              key={column}
                              title={cellText(row[column])}
                            >
                              {row[column] == null ? (
                                <span className="ops-muted">—</span>
                              ) : (
                                cellText(row[column])
                              )}
                            </TableCell>
                          ))}
                        </TableRow>
                      ))}
                  </TableBody>
                </Table>
              </div>
              {pageCount > 1 && (
                <div className="ops-pager">
                  <span>
                    Page {page + 1} of {pageCount}
                  </span>
                  <Button
                    variant="outline"
                    size="icon"
                    disabled={page === 0}
                    aria-label="Previous results page"
                    onClick={() => setPage(page - 1)}
                  >
                    <ChevronLeft />
                  </Button>
                  <Button
                    variant="outline"
                    size="icon"
                    disabled={page + 1 >= pageCount}
                    aria-label="Next results page"
                    onClick={() => setPage(page + 1)}
                  >
                    <ChevronRight />
                  </Button>
                </div>
              )}
            </>
          )}
        </section>
      </div>
    </section>
  );
}

const trafficFields = [
  { column_name: "fb_spend", display_label: "Ad spend (USD)" },
  { column_name: "fb_link_clicks", display_label: "Ad link clicks" },
];
const retentionFields = [45, 60, 80].map((minutes) => ({
  column_name: `stayed_${minutes}`,
  display_label: `Stayed ${minutes} minutes`,
}));

export function EntryEditor({
  initial,
  onSubmit,
  onCancel,
  events,
  sources,
  milestones,
  today,
}) {
  const sections = [
    ["Traffic", trafficFields],
    ["Funnel events", events || []],
    ["Purchase sources", sources || []],
    ["Webinar retention", milestones ? retentionFields : []],
  ].filter(([, items]) => items.length);
  const [date, setDate] = useState(() =>
    new Date(dayTime(initial?.date || today)).toISOString().slice(0, 10),
  );
  const [draft, setDraft] = useState(() => (initial ? { ...initial } : {}));
  const [saving, setSaving] = useState(false);
  const formId = useId();

  async function save(event) {
    event.preventDefault();
    if (saving) return;
    const time = Date.parse(date + "T12:00:00Z");
    const entry = {
      date: dayKey(time),
      day: new Intl.DateTimeFormat("en-US", {
        weekday: "long",
        timeZone: "UTC",
      }).format(time),
    };
    for (const [, fields] of sections)
      for (const field of fields)
        entry[field.column_name] = Number(draft[field.column_name]) || 0;
    setSaving(true);
    try {
      await onSubmit(entry);
    } finally {
      setSaving(false);
    }
  }

  return (
    <section className="ops-page ops-editor-page">
      <header className="ops-title">
        <h1>{initial ? "Edit daily entry" : "New daily entry"}</h1>
        <p>Empty fields are saved as zero.</p>
      </header>
      <form className="ops-editor" onSubmit={save}>
        <div className="ops-form-row">
          <div>
            <h2>Reporting date</h2>
            <p>Pacific time</p>
          </div>
          <div className="ops-field">
            <Label className="sr-only" htmlFor={formId + "-date"}>
              Reporting date
            </Label>
            <Input
              type="date"
              id={formId + "-date"}
              required
              disabled={Boolean(initial)}
              value={date}
              onChange={(e) => setDate(e.target.value)}
            />
          </div>
        </div>
        {sections.map(([name, fields]) => (
          <fieldset className="ops-form-row" key={name}>
            <legend className="sr-only">{name}</legend>
            <h2 aria-hidden="true">{name}</h2>
            <div className="ops-fields-grid">
              {fields.map((field) => {
                const key = field.column_name;
                const currency = key === "fb_spend";
                return (
                  <div className="ops-field" key={key}>
                    <Label htmlFor={formId + key}>
                      {field.display_label || key}
                    </Label>
                    <Input
                      id={formId + key}
                      type="number"
                      min="0"
                      step={currency ? "0.01" : "1"}
                      inputMode={currency ? "decimal" : "numeric"}
                      value={draft[key] ?? ""}
                      placeholder={currency ? "0.00" : "0"}
                      onChange={(event) =>
                        setDraft({ ...draft, [key]: event.target.value })
                      }
                    />
                  </div>
                );
              })}
            </div>
          </fieldset>
        ))}
        <div className="ops-actions">
          <Button type="button" variant="outline" onClick={onCancel}>
            Cancel
          </Button>
          <Button type="submit" className="ops-primary" disabled={saving}>
            <Check size={15} />
            {saving ? "Saving…" : initial ? "Save changes" : "Add entry"}
          </Button>
        </div>
      </form>
    </section>
  );
}

export function MetricSettings({ customs, onAdd, onEdit, onDelete }) {
  return (
    <section className="ops-page">
      <header className="ops-title ops-toolbar-title">
        <div>
          <h1>Metric settings</h1>
          <p>Calculated measures used across this funnel.</p>
        </div>
        <Button className="ops-primary" onClick={onAdd}>
          <Plus size={15} />
          New metric
        </Button>
      </header>
      <section className="ops-metrics-panel">
        <header>
          <h2>Custom metrics</h2>
          <span>{customs.length}</span>
        </header>
        {customs.length ? (
          <div className="ops-metric-list">
            {customs.map((metric) => (
              <article key={metric.id} className="ops-metric-row">
                <div className="ops-metric-icon">
                  <Calculator size={17} aria-hidden="true" />
                </div>
                <div className="ops-metric-description">
                  <h3>{metric.name}</h3>
                  <code>{metric.formula}</code>
                </div>
                <span className="ops-format-label">
                  {formats.find(([key]) => key === metric.format)?.[1] ||
                    metric.format}
                </span>
                <div className="ops-metric-actions">
                  <Button
                    variant="ghost"
                    size="icon"
                    aria-label={`Edit ${metric.name}`}
                    onClick={() => onEdit(metric)}
                  >
                    <Pencil size={15} />
                  </Button>
                  <Button
                    variant="ghost"
                    size="icon"
                    aria-label={`Delete ${metric.name}`}
                    onClick={() => onDelete(metric.id)}
                  >
                    <Trash2 size={15} />
                  </Button>
                </div>
              </article>
            ))}
          </div>
        ) : (
          <div className="ops-idle">
            <Calculator size={24} aria-hidden="true" />
            <h3>No custom metrics yet</h3>
            <p>Create a metric to calculate a value from your funnel data.</p>
          </div>
        )}
      </section>
    </section>
  );
}

export function FormulaEditor({
  initial,
  onSubmit,
  onCancel,
  columns,
  customs,
  metrics,
  evaluate,
}) {
  const [draft, setDraft] = useState(() => ({
    id: initial?.id || "",
    name: initial?.name || "",
    formula: initial?.formula || "",
    format: initial?.format || "number",
  }));
  const [saving, setSaving] = useState(false);
  const formulaRef = useRef(null);
  const id = useId();
  const others = customs.filter(
    (m) => m.id !== initial?.id && m.name !== draft.name,
  );
  const variables = [
    ...new Set([
      ...columns.map((c) => (typeof c === "string" ? c : c.key)),
      ...others.map((m) => m.name),
    ]),
  ];
  const sample = metrics[0];
  const preview =
    sample && draft.formula ? evaluate(draft.formula, sample, others) : null;
  const formatted =
    preview == null
      ? "—"
      : draft.format === "currency"
        ? dollars.format(preview)
        : numberFormat.format(preview) +
          (draft.format === "percent" ? "%" : "");

  function insert(variable) {
    const field = formulaRef.current;
    const start = field.selectionStart ?? draft.formula.length;
    const end = field.selectionEnd ?? start;
    setDraft({
      ...draft,
      formula:
        draft.formula.slice(0, start) + variable + draft.formula.slice(end),
    });
    requestAnimationFrame(() => {
      field.focus();
      field.setSelectionRange(start + variable.length, start + variable.length);
    });
  }

  async function save(event) {
    event.preventDefault();
    if (saving || !draft.name.trim() || !draft.formula.trim()) return;
    setSaving(true);
    try {
      await onSubmit(draft);
    } finally {
      setSaving(false);
    }
  }
  return (
    <section className="ops-page ops-editor-page">
      <header className="ops-title">
        <h1>{initial ? "Edit custom metric" : "Create custom metric"}</h1>
      </header>
      <form className="ops-editor ops-formula" onSubmit={save}>
        <div className="ops-form-row">
          <h2>Metric</h2>
          <div className="ops-fields-grid">
            <div className="ops-field">
              <Label htmlFor={id + "name"}>Metric name</Label>
              <Input
                id={id + "name"}
                required
                value={draft.name}
                placeholder="e.g. Attendance rate"
                onChange={(e) => setDraft({ ...draft, name: e.target.value })}
              />
            </div>
            <FieldSelect
              label="Display format"
              options={formats}
              value={draft.format}
              onChange={(format) => setDraft({ ...draft, format })}
            />
          </div>
        </div>
        <div className="ops-form-row">
          <h2>Calculation</h2>
          <div className="ops-expression">
            <div className="ops-expression-head">
              <Label htmlFor={id + "formula"}>Formula</Label>
              <Select value="" onValueChange={insert}>
                <SelectTrigger
                  aria-label="Insert variable"
                  className="ops-variable-trigger"
                >
                  <SelectValue placeholder="Insert variable" />
                </SelectTrigger>
                <SelectContent onCloseAutoFocus={(e) => e.preventDefault()}>
                  {variables.map((v) => (
                    <SelectItem key={v} value={v}>
                      {v}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <Textarea
              ref={formulaRef}
              id={id + "formula"}
              required
              spellCheck={false}
              value={draft.formula}
              onChange={(e) => setDraft({ ...draft, formula: e.target.value })}
              placeholder="attended / registrations * 100"
            />
            <div className="ops-preview">
              <div>
                <h3>Preview</h3>
                <p>
                  {sample
                    ? readable.format(dayTime(sample.date))
                    : "No reported days"}
                </p>
              </div>
              <output aria-live="polite">{formatted}</output>
            </div>
          </div>
        </div>
        <div className="ops-actions">
          <Button type="button" variant="outline" onClick={onCancel}>
            Cancel
          </Button>
          <Button
            className="ops-primary"
            type="submit"
            disabled={saving || !draft.name.trim() || !draft.formula.trim()}
          >
            <Check size={15} />
            {saving ? "Saving…" : initial ? "Update metric" : "Create metric"}
          </Button>
        </div>
      </form>
    </section>
  );
}
