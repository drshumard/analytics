import { useId, useLayoutEffect, useRef, useState } from "react";
import DatePicker from "react-datepicker";
import { DAY, dayTime, periodLabel } from "./reporting-period.js";
import "./record-date-picker.css";

const monthLabel = new Intl.DateTimeFormat("en-US", { month: "long", year: "numeric" });
const quickRanges = [
  { days: 0, label: "All dates" },
  { days: 7, label: "Last 7 days" },
  { days: 30, label: "Last 30 days" },
];

// React DatePicker works in the browser's calendar. Reporting boundaries are UTC
// timestamps representing Pacific calendar days, independent of the user's zone.
function pickerDate(time) {
  if (time == null) return null;
  const date = new Date(time);
  return new Date(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate(), 12);
}

function labelFor(range) {
  return range ? periodLabel(range.start, range.end ?? range.start, true) : "All dates";
}

function monthNumber(date) {
  return date.getFullYear() * 12 + date.getMonth();
}

function Glyph({ path, size = 16 }) {
  return <svg aria-hidden="true" focusable="false" width={size} height={size} viewBox="0 0 24 24"
    fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round"><path d={path} /></svg>;
}

export default function RecordDatePicker({ range, onChange, today, firstDate, lastDate }) {
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState(null);
  const trigger = useRef(null);
  const dialog = useRef(null);
  const title = useRef(null);
  const id = useId();
  const currentDay = dayTime(today);
  const latest = lastDate ? dayTime(lastDate) : currentDay;
  const earliest = firstDate ? dayTime(firstDate) : null;
  const lastMonth = monthNumber(pickerDate(Math.max(latest, currentDay)));
  const firstMonth = earliest == null ? lastMonth - 11 : monthNumber(pickerDate(earliest));

  useLayoutEffect(() => {
    if (!open) return;
    const panel = dialog.current;
    if (!panel.open) panel.showModal();
    title.current.focus({ preventScroll: true });

    function position() {
      const bounds = trigger.current.getBoundingClientRect();
      const panelBounds = panel.getBoundingClientRect();
      const maxLeft = window.innerWidth - panelBounds.width - 12;
      const maxTop = window.innerHeight - panelBounds.height - 10;
      const above = bounds.top - panelBounds.height - 6;
      const below = bounds.bottom + 6;
      const top = below > maxTop && above >= 10 ? above : below;
      panel.style.setProperty("--record-date-left", Math.max(12, Math.min(bounds.left, maxLeft)) + "px");
      panel.style.setProperty("--record-date-top", Math.max(10, Math.min(top, maxTop)) + "px");
    }
    position();
    const observer = new ResizeObserver(position);
    observer.observe(panel);
    window.addEventListener("resize", position);
    window.addEventListener("scroll", position, true);
    return () => {
      observer.disconnect();
      window.removeEventListener("resize", position);
      window.removeEventListener("scroll", position, true);
    };
  }, [open]);

  function openPicker() {
    setDraft(range);
    setOpen(true);
  }

  function apply() {
    const applied = draft && { start: draft.start, end: draft.end ?? draft.start };
    onChange(applied);
    dialog.current.close();
  }

  return <div className="record-date-picker">
    <button type="button" className="record-date-trigger" ref={trigger} aria-haspopup="dialog"
      aria-expanded={open} aria-controls={open ? id : undefined} aria-label={"Record dates: " + labelFor(range)} onClick={openPicker}>
      <Glyph path="M7 3v4m10-4v4M4 10h16M6 5h12a2 2 0 012 2v12a2 2 0 01-2 2H6a2 2 0 01-2-2V7a2 2 0 012-2z" />
      <span>{labelFor(range)}</span><Glyph size={14} path="m6 9 6 6 6-6" />
    </button>
    {open && <dialog ref={dialog} id={id} className="record-date-dialog" aria-labelledby={id + "-heading"}
      onClose={() => { setOpen(false); trigger.current?.focus({ preventScroll: true }); }}
      onClick={event => {
        if (event.target !== dialog.current) return;
        const box = dialog.current.getBoundingClientRect();
        if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) dialog.current.close();
      }}>
      <div className="record-date-body">
        <header className="record-date-heading">
          <div><h2 id={id + "-heading"} tabIndex={-1} ref={title}>Record dates</h2><p>Pick one day, or two dates for a range.</p></div>
          <button type="button" className="record-date-icon" aria-label="Close date picker" onClick={() => dialog.current.close()}><Glyph path="m6 6 12 12M18 6 6 18" /></button>
        </header>
        <div className="record-date-presets" role="group" aria-label="Date shortcuts">
          {quickRanges.map(({ days, label }) => {
            const start = currentDay - (days - 1) * DAY;
            const active = days ? draft?.start === start && draft.end === currentDay : !draft;
            return <button key={label} type="button" aria-pressed={active}
              onClick={() => setDraft(days ? { start, end: currentDay } : null)}>{label}</button>;
          })}
        </div>
        <DatePicker inline selectsRange swapRange allowSameDay calendarStartDay={1}
          startDate={pickerDate(draft?.start)} endDate={pickerDate(draft?.end)}
          selected={pickerDate(draft?.start)} openToDate={pickerDate(Math.max(earliest ?? -Infinity, draft?.start ?? latest))}
          minDate={pickerDate(earliest)} maxDate={pickerDate(Math.max(latest, currentDay))}
          onChange={([start, end]) => setDraft(start ? { start: dayTime(start), end: end ? dayTime(end) : null } : null)}
          formatWeekDay={name => name.slice(0, 2)}
          dayClassName={date => dayTime(date) === currentDay ? "record-date-today" : undefined}
          renderCustomHeader={({ date, changeMonth, changeYear, decreaseMonth, increaseMonth, prevMonthButtonDisabled, nextMonthButtonDisabled }) =>
            <div className="record-calendar-heading">
              <label className="record-calendar-month">
                <span aria-hidden="true">{monthLabel.format(date)}</span><Glyph size={13} path="m6 9 6 6 6-6" />
                <select aria-label="Displayed month" value={monthNumber(date)} onChange={event => {
                  const value = Number(event.target.value);
                  changeYear(Math.floor(value / 12));
                  changeMonth(value % 12);
                }}>
                  {Array.from({ length: Math.max(lastMonth - firstMonth + 1, 1) }, (_, i) => {
                    const value = firstMonth + i;
                    return <option key={value} value={value}>{monthLabel.format(new Date(Math.floor(value / 12), value % 12, 1))}</option>;
                  })}
                </select>
              </label>
              <button className="record-date-icon" type="button" aria-label="Previous month" disabled={prevMonthButtonDisabled} onClick={decreaseMonth}><Glyph path="m14.5 6-6 6 6 6" /></button>
              <button className="record-date-icon" type="button" aria-label="Next month" disabled={nextMonthButtonDisabled} onClick={increaseMonth}><Glyph path="m9.5 6 6 6-6 6" /></button>
            </div>} />
        <footer className="record-date-footer">
          <span aria-live="polite">{labelFor(draft)}</span>
          <button className="record-date-cancel" type="button" onClick={() => dialog.current.close()}>Cancel</button>
          <button className="record-date-apply" type="button" onClick={apply}>Apply</button>
        </footer>
      </div>
    </dialog>}
  </div>;
}
