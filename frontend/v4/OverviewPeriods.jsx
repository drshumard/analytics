import { useState } from "react";
import { Check, ChevronDown } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover";

const common = [
  ["day", "Day"],
  ["7", "7 days"],
  ["30", "30 days"],
  ["month", "This month"],
];
const extra = [
  ["mtd", "Month to date", "MTD"],
  ["qtd", "Quarter to date", "QTD"],
  ["ytd", "Year to date", "YTD"],
];
const iso = (value) => new Date(value).toISOString().slice(0, 10);
function localDay(value) {
  const [year, month, day] = value.split("-").map(Number);
  return new Date(year, month - 1, day, 12);
}

export default function OverviewPeriods({ filter, period, onChange }) {
  const [open, setOpen] = useState(false);
  const [custom, setCustom] = useState(false);
  const [start, setStart] = useState("");
  const [end, setEnd] = useState("");
  const canonical = filter === "mtd" ? "month" : filter;
  const extraLabel =
    extra.find(([key]) => key === canonical)?.[2] ??
    (canonical === "custom" ? "Custom" : null);
  const latest = iso(period.today);
  function show(next) {
    if (next) {
      setCustom(canonical === "custom");
      setStart(iso(period.start));
      setEnd(iso(period.end));
    }
    setOpen(next);
  }
  function apply(key, range) {
    onChange(key, range);
    setOpen(false);
  }
  return (
    <div
      className="db-period-picker"
      role="group"
      aria-label="Reporting period"
    >
      {common.map(([key, label]) => (
        <Button
          key={key}
          size="sm"
          variant="ghost"
          aria-label={label}
          aria-pressed={canonical === key}
          onClick={() => apply(key)}
        >
          {key === "month" ? (
            <>
              <span className="db-period-month-long">This month</span>
              <span className="db-period-month-short">Month</span>
            </>
          ) : (
            label
          )}
        </Button>
      ))}
      <Popover open={open} onOpenChange={show}>
        <PopoverTrigger asChild>
          <Button
            size="sm"
            variant="ghost"
            aria-label="More periods"
            aria-pressed={!!extraLabel}
          >
            {extraLabel || "More"}{" "}
            {extraLabel !== "Custom" && <ChevronDown aria-hidden="true" />}
          </Button>
        </PopoverTrigger>
        <PopoverContent
          align="end"
          className="db-period-pop"
          aria-label="More reporting periods"
        >
          {extra.map(([key, label, short]) => {
            const active =
              key === canonical || (key === "mtd" && canonical === "month");
            return (
              <Button
                key={key}
                variant="ghost"
                aria-pressed={active}
                aria-label={label + " · " + short}
                onClick={() => apply(key)}
              >
                <span>{label}</span>
                <small>{short}</small>
                {active && <Check aria-hidden="true" />}
              </Button>
            );
          })}
          <Button
            variant="ghost"
            className="db-custom-trigger"
            aria-expanded={custom}
            onClick={() => setCustom(true)}
          >
            Custom range <ChevronDown aria-hidden="true" />
          </Button>
          {custom && (
            <form
              onSubmit={(event) => {
                event.preventDefault();
                if (start && end && start <= end && end <= latest)
                  apply("custom", [localDay(start), localDay(end)]);
              }}
            >
              <label>
                Start date
                <Input
                  type="date"
                  value={start}
                  max={latest}
                  required
                  onChange={(event) => setStart(event.target.value)}
                />
              </label>
              <label>
                End date
                <Input
                  type="date"
                  value={end}
                  min={start || undefined}
                  max={latest}
                  required
                  onChange={(event) => setEnd(event.target.value)}
                />
              </label>
              <Button
                type="submit"
                disabled={!start || !end || start > end || end > latest}
              >
                Apply range
              </Button>
            </form>
          )}
        </PopoverContent>
      </Popover>
    </div>
  );
}
