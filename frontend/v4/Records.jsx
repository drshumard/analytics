import { useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowDownWideNarrow,
  ArrowUpRight,
  ArrowUpWideNarrow,
  ChartNoAxesCombined,
  CheckCheck,
  ChevronLeft,
  ChevronRight,
  CircleCheck,
  Ellipsis,
  FileSearch,
  Grid2X2,
  List,
  Pencil,
  RotateCw,
  Search,
  SquareFunction,
  Trash2,
  X,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { dayTime } from "../reporting-period.js";
import "./records.css";

const shortDate = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  year: "numeric",
  timeZone: "UTC",
});
const monthDay = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  timeZone: "UTC",
});
const shortWeekday = new Intl.DateTimeFormat("en-US", {
  weekday: "short",
  timeZone: "UTC",
});
const longDate = new Intl.DateTimeFormat("en-US", {
  weekday: "long",
  month: "long",
  day: "numeric",
  year: "numeric",
  timeZone: "UTC",
});
const weekday = new Intl.DateTimeFormat("en-US", {
  weekday: "long",
  timeZone: "UTC",
});
const shortMetricNames = {
  fb_spend: "Ad spend",
  reg_page_visits: "Tracked visitors",
  fb_link_clicks: "Ad link clicks",
  total_purchases: "Purchases",
};

function labelFor(column) {
  return shortMetricNames[column.key] || column.label;
}

function isCalculated(column) {
  return column.type === "custom" || column.type === "derived";
}

function MetricHeader({ column, pin }) {
  const calculated = isCalculated(column);
  return (
    <TableHead
      scope="col"
      className="archive-metric-cell"
      data-pin={pin}
      data-calculated={calculated || undefined}
      title={calculated ? `Calculated metric · ${column.label}` : undefined}
    >
      <span className="archive-column-name">
        {calculated && <SquareFunction aria-hidden="true" />}
        {column.label}
      </span>
    </TableHead>
  );
}

function MetricCell({ column, value, pin }) {
  return (
    <TableCell
      className="archive-metric-cell"
      data-pin={pin}
      data-calculated={isCalculated(column) || undefined}
    >
      {value}
    </TableCell>
  );
}

function RecordActions({
  row,
  isAdmin,
  onOpenDay,
  onEdit,
  onFinalize,
  onDelete,
  onRecalculate,
}) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          className="archive-more"
          aria-label={`Actions for ${row.date}`}
        >
          <Ellipsis size={17} />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="archive-menu">
        <DropdownMenuItem onSelect={() => onOpenDay(row.date)}>
          <ArrowUpRight />
          Open day
        </DropdownMenuItem>
        {isAdmin && (
          <DropdownMenuItem onSelect={() => onEdit(row)}>
            <Pencil />
            Edit entry
          </DropdownMenuItem>
        )}
        <DropdownMenuItem onSelect={() => onRecalculate(row.date)}>
          <RotateCw />
          Recalculate spend
        </DropdownMenuItem>
        {isAdmin && (
          <>
            <DropdownMenuItem onSelect={() => onFinalize(row.date)}>
              <CircleCheck />
              Finalize day
            </DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuItem
              className="archive-danger"
              onSelect={() => onDelete(row.date)}
            >
              <Trash2 />
              Delete entry
            </DropdownMenuItem>
          </>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

function DayCheckbox({ row, checked, onSelect }) {
  return (
    <Checkbox
      className="archive-check"
      checked={checked}
      aria-label={`Select ${row.date} for analysis`}
      onKeyDown={(event) => {
        if (event.key === " " && event.shiftKey) {
          event.preventDefault();
          onSelect(row.date, true);
        }
      }}
      onClick={(event) => onSelect(row.date, event.shiftKey)}
    />
  );
}

function DateTitle({ row, onOpenDay, inTable = false }) {
  const day = dayTime(row.date);
  return (
    <button
      type="button"
      className="archive-date-link"
      onClick={() => onOpenDay(row.date)}
      aria-label={`Open ${longDate.format(day)}`}
    >
      <span className="archive-full-date">{shortDate.format(day)}</span>
      <small className="archive-full-date">{weekday.format(day)}</small>
      {inTable && (
        <>
          <span className="archive-short-date">{monthDay.format(day)}</span>
          <small className="archive-short-date">
            {shortWeekday.format(day)} · {new Date(day).getUTCFullYear()}
          </small>
        </>
      )}
    </button>
  );
}

export default function Records({
  rows,
  today,
  columns,
  pinnedColumns,
  getValues,
  selectedDates,
  onSelect,
  onClear,
  onAnalyze,
  onOpenDay,
  onEdit,
  onFinalize,
  onDelete,
  onRecalculate,
  isAdmin,
  controls,
  spendStart,
  archivePosition,
}) {
  const [view, setView] = useState(archivePosition?.current.view || "list");
  const [query, setQuery] = useState(archivePosition?.current.query || "");
  const [ascending, setAscending] = useState(
    archivePosition?.current.ascending ?? false,
  );
  const [pageAnchor, setPageAnchor] = useState(
    archivePosition?.current.pageAnchor ?? null,
  );
  useEffect(() => {
    if (archivePosition)
      archivePosition.current = { view, query, ascending, pageAnchor };
  }, [archivePosition, view, query, ascending, pageAnchor]);
  const resultsRef = useRef(null);
  const queryRef = useRef(null);

  const matchedRows = useMemo(() => {
    const words = query
      .trim()
      .toLowerCase()
      .split(/[\s,]+/)
      .filter(Boolean);
    const filtered = words.length
      ? rows.filter((row) => {
          const time = dayTime(row.date);
          const iso = new Date(time).toISOString().slice(0, 10);
          const haystack =
            `${longDate.format(time)} ${row.date} ${iso} ${row.date === today ? "today" : ""}`.toLowerCase();
          return words.every((word) => haystack.includes(word));
        })
      : rows;
    return ascending ? [...filtered].reverse() : filtered;
  }, [rows, query, ascending, today]);

  const pageSize = view === "board" ? 12 : 20;
  const pageCount = Math.ceil(matchedRows.length / pageSize);
  const anchorIndex = pageAnchor
    ? matchedRows.findIndex((row) => row.date === pageAnchor)
    : 0;
  const page = Math.floor(Math.max(0, anchorIndex) / pageSize);
  const start = page * pageSize;
  const currentRows = matchedRows.slice(start, start + pageSize);
  const pageSelected =
    currentRows.length > 0 &&
    currentRows.every((row) => selectedDates.has(row.date));
  const someSelected = currentRows.some((row) => selectedDates.has(row.date));
  // Lenses order the scrolling metrics. The two outcome columns keep the
  // same trailing positions in every lens, including older purchase aliases.
  const [purchases, cpa] = pinnedColumns;
  const scrollingColumns = columns.filter(
    (column) =>
      column.key !== "purchases" &&
      column.key !== purchases.key &&
      column.key !== cpa.key,
  );
  const listColumns = [...scrollingColumns, ...pinnedColumns];
  const recordActions = {
    isAdmin,
    onOpenDay,
    onEdit,
    onFinalize,
    onDelete,
    onRecalculate,
  };

  function selectDay(date, shift) {
    onSelect(date, shift, matchedRows);
  }

  function selectPage() {
    for (const row of currentRows) {
      if (selectedDates.has(row.date) === pageSelected)
        selectDay(row.date, false);
    }
  }

  function changePage(nextPage) {
    setPageAnchor(matchedRows[nextPage * pageSize]?.date ?? null);
    requestAnimationFrame(() => {
      resultsRef.current?.focus({ preventScroll: true });
      resultsRef.current?.scrollIntoView({ block: "start" });
    });
  }

  function updateQuery(value) {
    setQuery(value);
    setPageAnchor(null);
  }

  const empty = (
    <div className="archive-empty" role="status">
      <FileSearch size={23} strokeWidth={1.5} />
      <h2>{query.trim() ? "No matching days" : "No records in this period"}</h2>
      {query.trim() ? (
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            updateQuery("");
            queryRef.current?.focus();
          }}
        >
          Clear search
        </Button>
      ) : (
        <p>Choose another reporting period to see recorded days.</p>
      )}
    </div>
  );

  return (
    <section className="v4-archive" aria-labelledby="archive-title">
      <header className="archive-header">
        <div>
          <h1 id="archive-title">Daily records</h1>
          <p>
            {rows.length.toLocaleString()}{" "}
            {rows.length === 1 ? "recorded day" : "recorded days"}
            {rows.length > 0 && (
              <>
                {" "}
                · {shortDate.format(dayTime(rows.at(-1).date))} –{" "}
                {shortDate.format(dayTime(rows[0].date))}
              </>
            )}
          </p>
        </div>
        <div className="archive-controls">{controls}</div>
      </header>

      <Tabs
        value={view}
        onValueChange={(value) => {
          setView(value);
          setPageAnchor(null);
        }}
        className="archive-workspace"
      >
        <div className="archive-toolbar">
          <div className="archive-search">
            <Search size={16} aria-hidden="true" />
            <Input
              ref={queryRef}
              type="search"
              value={query}
              onChange={(event) => updateQuery(event.target.value)}
              aria-label="Search records by date or weekday"
              placeholder="Find a date or weekday"
            />
            {query && (
              <button
                type="button"
                className="archive-clear-search"
                aria-label="Clear date search"
                onClick={() => {
                  updateQuery("");
                  queryRef.current.focus();
                }}
              >
                <X size={14} />
              </button>
            )}
          </div>
          <div className="archive-layout-options">
            <Button
              variant="ghost"
              size="sm"
              className="archive-sort"
              title={ascending ? "Sort newest first" : "Sort oldest first"}
              aria-label={ascending ? "Sort newest first" : "Sort oldest first"}
              onClick={() => {
                setAscending(!ascending);
                setPageAnchor(null);
              }}
            >
              {ascending ? (
                <ArrowUpWideNarrow size={15} />
              ) : (
                <ArrowDownWideNarrow size={15} />
              )}
              <span>{ascending ? "Oldest first" : "Newest first"}</span>
            </Button>
            <TabsList className="archive-mode" aria-label="Records layout">
              <TabsTrigger value="list">
                <List size={15} />
                <span>List</span>
              </TabsTrigger>
              <TabsTrigger value="board">
                <Grid2X2 size={14} />
                <span>Board</span>
              </TabsTrigger>
            </TabsList>
          </div>
        </div>

        {selectedDates.size > 0 && (
          <div className="archive-selection">
            <span role="status">
              <CheckCheck size={16} />
              {selectedDates.size} {selectedDates.size === 1 ? "day" : "days"}{" "}
              selected
            </span>
            <Button variant="ghost" size="sm" onClick={onClear}>
              Clear
            </Button>
            <Button size="sm" className="archive-analyze" onClick={onAnalyze}>
              <ChartNoAxesCombined size={14} />
              Analyze selection
            </Button>
          </div>
        )}
        {spendStart && (
          <p className="archive-coverage">
            Variant spend is available from{" "}
            {shortDate.format(dayTime(spendStart))}.
          </p>
        )}

        <div className="archive-results" ref={resultsRef} tabIndex={-1}>
          <TabsContent value="list" className="archive-panel">
            {currentRows.length > 0 ? (
              <div
                className="archive-table-pane"
                role="region"
                aria-label="Daily records columns"
                tabIndex={0}
              >
                <Table
                  className="archive-table"
                  aria-label="Daily performance records"
                  style={{ "--archive-metric-count": scrollingColumns.length }}
                  data-only-outcomes={
                    scrollingColumns.length === 0 || undefined
                  }
                >
                  <colgroup>
                    <col className="archive-check-col" />
                    <col className="archive-date-col" />
                    {scrollingColumns.map((column, index) => (
                      <col
                        key={column.key}
                        className={
                          index === 0 ? "archive-first-metric-col" : undefined
                        }
                      />
                    ))}
                    <col className="archive-menu-col" />
                    <col className="archive-purchases-col" />
                    <col className="archive-cpa-col" />
                  </colgroup>
                  <TableHeader>
                    <TableRow>
                      <TableHead className="archive-check-cell">
                        <Checkbox
                          className="archive-check"
                          aria-label="Select days on this page"
                          checked={
                            pageSelected
                              ? true
                              : someSelected
                                ? "indeterminate"
                                : false
                          }
                          onCheckedChange={selectPage}
                        />
                      </TableHead>
                      <TableHead
                        scope="col"
                        className="archive-date-cell"
                        aria-sort={ascending ? "ascending" : "descending"}
                      >
                        Date
                      </TableHead>
                      {scrollingColumns.map((column) => (
                        <MetricHeader key={column.key} column={column} />
                      ))}
                      <TableHead className="archive-menu-cell">
                        <span className="sr-only">Actions</span>
                      </TableHead>
                      <MetricHeader column={purchases} pin="purchases" />
                      <MetricHeader column={cpa} pin="cpa" />
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {currentRows.map((row) => {
                      const values = getValues(row, listColumns);
                      return (
                        <TableRow
                          key={row.date}
                          data-state={
                            selectedDates.has(row.date) ? "selected" : undefined
                          }
                        >
                          <TableCell className="archive-check-cell">
                            <DayCheckbox
                              row={row}
                              checked={selectedDates.has(row.date)}
                              onSelect={selectDay}
                            />
                          </TableCell>
                          <TableCell className="archive-date-cell">
                            <DateTitle
                              row={row}
                              onOpenDay={onOpenDay}
                              inTable
                            />
                          </TableCell>
                          {scrollingColumns.map((column) => (
                            <MetricCell
                              key={column.key}
                              column={column}
                              value={values[column.key]}
                            />
                          ))}
                          <TableCell className="archive-menu-cell">
                            <RecordActions row={row} {...recordActions} />
                          </TableCell>
                          <MetricCell
                            column={purchases}
                            value={values[purchases.key]}
                            pin="purchases"
                          />
                          <MetricCell
                            column={cpa}
                            value={values[cpa.key]}
                            pin="cpa"
                          />
                        </TableRow>
                      );
                    })}
                  </TableBody>
                </Table>
              </div>
            ) : (
              empty
            )}
          </TabsContent>
          <TabsContent value="board" className="archive-panel">
            {currentRows.length > 0 ? (
              <div className="archive-board">
                {currentRows.map((row) => {
                  const boardColumns = columns.slice(0, 4);
                  const values = getValues(row, boardColumns);
                  return (
                    <article
                      className="archive-card"
                      key={row.date}
                      data-selected={selectedDates.has(row.date)}
                      aria-label={shortDate.format(dayTime(row.date))}
                    >
                      <div className="archive-card-heading">
                        <DayCheckbox
                          row={row}
                          checked={selectedDates.has(row.date)}
                          onSelect={selectDay}
                        />
                        <DateTitle row={row} onOpenDay={onOpenDay} />
                        <RecordActions row={row} {...recordActions} />
                      </div>
                      {boardColumns.length > 0 && (
                        <dl className="archive-card-metrics">
                          {boardColumns.map((column) => (
                            <div key={column.key}>
                              <dt>{labelFor(column)}</dt>
                              <dd>{values[column.key]}</dd>
                            </div>
                          ))}
                        </dl>
                      )}
                      <button
                        type="button"
                        className="archive-open-record"
                        onClick={() => onOpenDay(row.date)}
                      >
                        Open day <ArrowUpRight size={14} />
                      </button>
                    </article>
                  );
                })}
              </div>
            ) : (
              empty
            )}
          </TabsContent>
        </div>
        {pageCount > 0 && (
          <footer className="archive-footer">
            <span role="status">
              {start + 1}–{start + currentRows.length} of{" "}
              {matchedRows.length.toLocaleString()}{" "}
              {matchedRows.length === 1 ? "day" : "days"}
            </span>
            {pageCount > 1 && (
              <nav aria-label="Records pages" className="archive-pagination">
                <Button
                  variant="outline"
                  size="icon"
                  disabled={page === 0}
                  aria-label="Previous page of records"
                  onClick={() => changePage(page - 1)}
                >
                  <ChevronLeft size={16} />
                </Button>
                <span>
                  {page + 1} / {pageCount}
                </span>
                <Button
                  variant="outline"
                  size="icon"
                  disabled={page + 1 >= pageCount}
                  aria-label="Next page of records"
                  onClick={() => changePage(page + 1)}
                >
                  <ChevronRight size={16} />
                </Button>
              </nav>
            )}
          </footer>
        )}
      </Tabs>
    </section>
  );
}
