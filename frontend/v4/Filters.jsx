import { useState } from "react";
import {
  CalendarDays,
  Check,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  Columns3,
  Filter,
  ListFilter,
  Settings2,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Calendar } from "@/components/ui/calendar";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

const periods = [
  ["all", "All dates"],
  ["today", "Today"],
  ["yesterday", "Yesterday"],
  ["7", "Last 7 days"],
  ["30", "Last 30 days"],
  ["mtd", "Month to date"],
  ["qtd", "Quarter to date"],
  ["ytd", "Year to date"],
];
export function Choice({
  label,
  name,
  options,
  value,
  onChange,
  icon: Icon = Filter,
}) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" aria-label={`${label}: ${name}`}>
          <Icon />
          {name}
          <ChevronDown className="size-3" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start">
        <DropdownMenuLabel>{label}</DropdownMenuLabel>
        <DropdownMenuSeparator />
        {options.map(([id, text]) => (
          <DropdownMenuItem key={id} onSelect={() => onChange(id)}>
            {text}
            {id === value && <Check className="ml-auto" />}
          </DropdownMenuItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
export function PeriodControl({ value, range, onChange, selected }) {
  const [open, setOpen] = useState(false);
  const [custom, setCustom] = useState(false);
  const [draft, setDraft] = useState();
  const name = selected
    ? "Selected days"
    : periods.find(([id]) => id === value)?.[1] || "Custom range";
  return (
    <Popover
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (next) {
          setCustom(value === "custom");
          setDraft(range?.[0] ? { from: range[0], to: range[1] } : undefined);
        }
      }}
    >
      <PopoverTrigger asChild>
        <Button variant="outline">
          <CalendarDays />
          {name}
          <ChevronDown className="size-3" />
        </Button>
      </PopoverTrigger>
      <PopoverContent
        align="start"
        className="w-auto max-w-[calc(100vw-20px)] p-2"
        aria-label="Report period"
      >
        <div className="grid grid-cols-2 gap-1">
          {periods.map(([id, label]) => (
            <Button
              key={id}
              variant={value === id && !custom ? "secondary" : "ghost"}
              onClick={() => {
                onChange(id, [null, null]);
                setOpen(false);
              }}
            >
              {label}
            </Button>
          ))}
        </div>
        <Button
          className="mt-1 w-full"
          variant="outline"
          onClick={() => setCustom(true)}
        >
          Custom date range
        </Button>
        {custom && (
          <div className="mt-2 border-t pt-2">
            <Calendar
              mode="range"
              selected={draft}
              onSelect={setDraft}
              defaultMonth={draft?.from}
            />
            <Button
              className="w-full"
              disabled={!draft?.from || !draft?.to}
              onClick={() => {
                onChange("custom", [draft.from, draft.to]);
                setOpen(false);
              }}
            >
              Apply range
            </Button>
          </div>
        )}
      </PopoverContent>
    </Popover>
  );
}
export function LensControl({
  active,
  lenses,
  choose,
  isAdmin,
  onColumns,
  onCreate,
  onEdit,
  onDefault,
  onDelete,
  split,
}) {
  return (
    <>
      <Choice
        label="Metric lens"
        name={active.name}
        options={lenses.map((l) => [l.id, l.name])}
        icon={ListFilter}
        value={active.id}
        onChange={choose}
      />
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button variant="outline" size="icon" aria-label="Record settings">
            <Settings2 />
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end">
          <DropdownMenuItem onSelect={onColumns}>
            <Columns3 />
            Reorder columns
          </DropdownMenuItem>
          {isAdmin && (
            <>
              <DropdownMenuSeparator />
              <DropdownMenuLabel>Metric lenses</DropdownMenuLabel>
              <DropdownMenuItem onSelect={onCreate}>
                Create lens…
              </DropdownMenuItem>
              <DropdownMenuItem onSelect={onEdit}>
                Edit current lens…
              </DropdownMenuItem>
              <DropdownMenuItem onSelect={onDefault}>
                Use as default
              </DropdownMenuItem>
              {active.id !== "default-all" && (
                <DropdownMenuItem variant="destructive" onSelect={onDelete}>
                  Delete current lens…
                </DropdownMenuItem>
              )}
            </>
          )}
          {split && (
            <>
              <DropdownMenuSeparator />
              <DropdownMenuLabel>
                Split test{split.start ? " · active" : ""}
              </DropdownMenuLabel>
              <DropdownMenuItem onSelect={split.startNow}>
                Start test now…
              </DropdownMenuItem>
              {split.start && (
                <DropdownMenuItem onSelect={split.clear}>
                  Clear start date
                </DropdownMenuItem>
              )}
              <DropdownMenuItem onSelect={split.map}>
                Registration pages…
              </DropdownMenuItem>
            </>
          )}
        </DropdownMenuContent>
      </DropdownMenu>
    </>
  );
}

// Steps the selected range back or forward by its own length (forward stops at today).
export function PeriodStepper({ label, onStep, canNext }) {
  return (
    <div className="v4-period-stepper" role="group" aria-label="Change period">
      <Button variant="outline" size="icon" aria-label="Previous period" onClick={() => onStep(-1)}>
        <ChevronLeft />
      </Button>
      <span aria-live="polite">{label}</span>
      <Button variant="outline" size="icon" aria-label="Next period" disabled={!canNext} onClick={() => onStep(1)}>
        <ChevronRight />
      </Button>
    </div>
  );
}
