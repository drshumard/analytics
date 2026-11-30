import { useState } from "react";
import {
  Check,
  ChevronDown,
  GitCompareArrows,
  SlidersHorizontal,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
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
import VariantCards from "./VariantCards";
import { display, metricLabel, numbers, signed } from "./analysis-format";
import "./analysis.css";

function initialMetrics(metrics) {
  const recommended = metrics.filter((m) => m.defaultVisible);
  return (recommended.length ? recommended : metrics.slice(0, 5)).map(
    (m) => m.id,
  );
}

function MetricPicker({ metrics, selected, onApply }) {
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState([]);
  const [query, setQuery] = useState("");
  const visible = metrics.filter((m) =>
    m.label.toLowerCase().includes(query.trim().toLowerCase()),
  );
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (next) {
          setDraft(selected);
          setQuery("");
        }
        setOpen(next);
      }}
    >
      <DialogTrigger asChild>
        <Button variant="outline">
          <SlidersHorizontal />
          Metrics <span className="pa-count">{selected.length}</span>
        </Button>
      </DialogTrigger>
      <DialogContent className="pa-picker">
        <DialogHeader>
          <DialogTitle>Comparison metrics</DialogTitle>
          <DialogDescription>
            Choose the measures to compare across variants.
          </DialogDescription>
        </DialogHeader>
        <Input
          type="search"
          aria-label="Search comparison metrics"
          placeholder="Find a metric…"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
        <div className="pa-bulk">
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setDraft(metrics.map((m) => m.id))}
          >
            Select all
          </Button>
          <Button size="sm" variant="ghost" onClick={() => setDraft([])}>
            Clear
          </Button>
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setDraft(initialMetrics(metrics))}
          >
            Restore defaults
          </Button>
        </div>
        <div className="pa-picker-list">
          {visible.map((m) => (
            <label key={m.id}>
              <Checkbox
                checked={draft.includes(m.id)}
                onCheckedChange={(checked) =>
                  setDraft(
                    checked
                      ? [...draft, m.id]
                      : draft.filter((id) => id !== m.id),
                  )
                }
              />
              <span>
                {metricLabel(m)}
                {m.description && <small>{m.description}</small>}
              </span>
            </label>
          ))}
          {!visible.length && <p className="pa-empty">No matching metrics.</p>}
        </div>
        <DialogFooter className="pa-picker-foot">
          <span aria-live="polite">{draft.length} selected</span>
          <Button
            disabled={!draft.length}
            onClick={() => {
              onApply(draft);
              setOpen(false);
            }}
          >
            Apply metrics
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function cellChange(cell, baseline, format) {
  if (!Number.isFinite(cell?.value) || !Number.isFinite(baseline?.value))
    return "";
  if (cell.coverageKey !== baseline.coverageKey)
    return "Different reporting days";
  const difference = cell.value - baseline.value;
  if (format === "percent") return signed(difference) + " pp";
  if (baseline.value === 0) return "Zero baseline";
  return (
    signed(Math.round((difference / Math.abs(baseline.value)) * 1000) / 10) +
    "%"
  );
}

export default function VariantComparison({ data, dayLabel }) {
  const [reference, setReference] = useState("A");
  const [picked, setPicked] = useState(null);
  const [pickedMetrics, setPickedMetrics] = useState(null);
  if (!data)
    return (
      <p className="pa-empty" role="status">
        Loading comparison…
      </p>
    );
  const { variants, metrics, expectedDays } = data;
  const includedVariants = variants.filter((v) =>
    picked ? picked.includes(v.id) : v.id === "A" || v.id === "B",
  );
  const visible = includedVariants.length
    ? includedVariants
    : variants.slice(0, 2);
  const baseline = visible.find((v) => v.id === reference) || visible[0];
  const ordered = baseline
    ? [baseline, ...visible.filter((v) => v.id !== baseline.id)]
    : [];
  const ids = pickedMetrics ?? initialMetrics(metrics);
  const shown = metrics.filter((m) => ids.includes(m.id));
  const hasData = shown.some((m) =>
    visible.some((v) => m.values[v.id]?.days > 0),
  );
  function toggleVariant(id) {
    const ids = visible.map((variant) => variant.id);
    setPicked(
      ids.includes(id) ? ids.filter((item) => item !== id) : [...ids, id],
    );
  }
  return (
    <section className="pa-panel pa-comparison" aria-label="Variant comparison">
      <header className="pa-panel-head">
        <div>
          <h2>Variant comparison</h2>
          <p>
            {dayLabel ||
              `${expectedDays} eligible ${expectedDays === 1 ? "day" : "days"}`}
            {data.includesToday &&
              (dayLabel ? " · Today so far" : " · Includes today so far · PT")}
            {data.excludedBeforeStart > 0 &&
              data.testStartLabel &&
              " · Test started " + data.testStartLabel}
          </p>
        </div>
      </header>
      <div className="pa-compare-controls">
        <div
          className="pa-variant-choices"
          role="group"
          aria-label="Variants to compare"
        >
          {variants.map((v) => {
            const included = visible.includes(v);
            return (
              <Button
                key={v.id}
                size="sm"
                variant="outline"
                aria-pressed={included}
                aria-label={v.label}
                disabled={included && visible.length === 1}
                onClick={() => toggleVariant(v.id)}
              >
                <span className="pa-check" aria-hidden="true">
                  {included && <Check size={11} />}
                </span>
                {v.label}
              </Button>
            );
          })}
        </div>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button
              variant="outline"
              className="pa-arm-menu"
              aria-label={`Choose variants, ${visible.length} selected`}
            >
              Variants <span className="pa-count">{visible.length}</span>
              <ChevronDown />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="start" className="pa-arm-options">
            <DropdownMenuLabel>Variants to compare</DropdownMenuLabel>
            {variants.map((v) => (
              <DropdownMenuCheckboxItem
                key={v.id}
                checked={visible.includes(v)}
                disabled={visible.includes(v) && visible.length === 1}
                onSelect={(event) => event.preventDefault()}
                onCheckedChange={() => toggleVariant(v.id)}
              >
                {v.label}
              </DropdownMenuCheckboxItem>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>
        {baseline && (
          <div className="pa-baseline">
            <span>Baseline</span>
            <Select
              value={baseline.id}
              onValueChange={setReference}
              disabled={visible.length === 1}
            >
              <SelectTrigger aria-label="Baseline variant">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {visible.map((v) => (
                  <SelectItem value={v.id} key={v.id}>
                    {v.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        )}
      </div>
      {metrics.some((metric) =>
        visible.some((arm) => metric.values[arm.id]?.days > 0),
      ) && (
        <VariantCards data={data} variants={ordered} baselineId={baseline.id} />
      )}
      <div className="vc-table-heading">
        <h3>Metric breakdown</h3>
        {metrics.length > 0 && (
          <MetricPicker
            metrics={metrics}
            selected={shown.map((m) => m.id)}
            onApply={setPickedMetrics}
          />
        )}
      </div>
      {hasData ? (
        <>
          <div
            className="pa-matrix"
            style={{ "--pa-arm-count": ordered.length }}
            role="region"
            tabIndex={0}
            aria-label="Metrics by variant"
          >
            <Table aria-label="Metrics by variant">
              <TableHeader>
                <TableRow>
                  <TableHead>Metric</TableHead>
                  {ordered.map((v, i) => (
                    <TableHead key={v.id}>
                      <strong>{v.label}</strong>
                      <small>{i ? "vs. " + baseline.label : "Baseline"}</small>
                    </TableHead>
                  ))}
                </TableRow>
              </TableHeader>
              <TableBody>
                {shown.map((m) => (
                  <TableRow key={m.id}>
                    <th scope="row">
                      <strong>{m.label}</strong>
                      {m.basis && <small>{m.basis}</small>}
                      {m.agg === "avg" && <small>Daily average</small>}
                    </th>
                    {ordered.map((v, i) => {
                      const cell = m.values[v.id];
                      const difference = i
                        ? cellChange(cell, m.values[baseline.id], m.format)
                        : "";
                      return (
                        <TableCell key={v.id}>
                          <strong>{display(cell?.value, m.format)}</strong>
                          {difference && (
                            <span className="pa-difference">{difference}</span>
                          )}
                          {!Number.isFinite(cell?.value) && (
                            <small>
                              {m.agg === "ratio" && cell?.days
                                ? m.zeroBase
                                : "No data"}
                            </small>
                          )}
                          {m.basis && cell?.days > 0 && (
                            <small>
                              {numbers.format(cell.numerator)} /{" "}
                              {numbers.format(cell.denominator)}
                            </small>
                          )}
                          {cell?.days > 0 && cell.days < expectedDays && (
                            <small>
                              {cell.days} of {expectedDays} days
                            </small>
                          )}
                        </TableCell>
                      );
                    })}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
          <p className="pa-footnote">
            {visible.length === 1
              ? "Select another variant to compare."
              : "Changes compare matching reporting days."}
            {visible.length > 1 &&
              shown.some((m) => m.format === "percent") &&
              " Rate differences use percentage points (pp)."}
          </p>
        </>
      ) : (
        <div className="pa-blank" role="status">
          <GitCompareArrows />
          <h3>
            {data.excludedBeforeStart && !expectedDays
              ? dayLabel
                ? "This day predates the split test"
                : "This period predates the split test"
              : dayLabel
                ? "No comparison data for these metrics on this day"
                : "No comparison data for these metrics"}
          </h3>
          {dayLabel && !expectedDays && data.testStartLabel && (
            <p>The split test started {data.testStartLabel}.</p>
          )}
        </div>
      )}
    </section>
  );
}
