import { useId, useRef, useState } from "react";
import {
  ArrowLeft, ArrowRight, ArrowUpRight, CalendarDays, ChartNoAxesColumnIncreasing,
  Check, ChevronLeft, ChevronRight, Clock3, GitCompareArrows, MessageCircle, X,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogTitle } from "@/components/ui/dialog";
import brand from "../assets/viva-medical-symbol-primary.svg";
import "./whats-new.css";

// These previews are illustrations, so the guide works on a new or empty funnel too.
function PreviewHeader({ icon: Icon, title, children }) {
  return <div className="wn-preview-header"><span><Icon />{title}</span>{children}</div>;
}

function OverviewPreview() {
  return <>
    <PreviewHeader icon={CalendarDays} title="Overview">
      <span className="wn-date"><ChevronLeft /> Today <ChevronRight /></span>
    </PreviewHeader>
    <div className="wn-kpis">
      <div><span>Registrations</span><strong>128</strong></div>
      <div><span>Attended</span><strong>86</strong></div>
      <div><span>Purchases</span><strong>12</strong></div>
    </div>
  </>;
}

function VariantsPreview() {
  return <>
    <PreviewHeader icon={GitCompareArrows} title="Compare variants"><small>Attendance rate</small></PreviewHeader>
    <div className="wn-rates">
      <div><span>Variant A</span><i><b style={{ width: "64%" }} /></i><strong>64%</strong></div>
      <div><span>Variant B</span><i><b style={{ width: "72%" }} /></i><strong>72%</strong></div>
    </div>
  </>;
}

const bars = [28, 44, 36, 60, 48, 54, 43, 66, 59, 53, 78, 64, 70, 57, 82, 68, 76, 95];
function AnalysisPreview() {
  return <>
    <PreviewHeader icon={ChartNoAxesColumnIncreasing} title="Period analysis"><small>Last 30 days</small></PreviewHeader>
    <div className="wn-chart">
      {bars.map((height, i) => <i key={i} style={{ height: height + "%" }} />)}
    </div>
  </>;
}

function ChatPreview() {
  return <>
    <PreviewHeader icon={MessageCircle} title="Quick insights" />
    <div className="wn-bubble">How did attendance change?</div>
    <div className="wn-chat-link">Open in Chat <ArrowUpRight /></div>
  </>;
}

const steps = [
  { id: "overview", title: "Your day at a glance", Preview: OverviewPreview,
    text: <>Overview opens on today. Use the arrows to browse days, select a card to see its trend, or choose <strong>Edit cards</strong> to change your metrics.</> },
  { id: "variants", title: "Compare variants", Preview: VariantsPreview,
    text: <>In Overview, open <strong>Compare variants</strong> and pick your dates and baseline. Use <strong>Metrics</strong> to choose which results appear side by side.</> },
  { id: "analysis", title: "Explore metric trends", Preview: AnalysisPreview,
    text: <>Open <strong>Period analysis</strong> to compare your selected range with the previous period. Select a day on the chart to inspect its results.</> },
  { id: "chat", title: "Ask a follow-up in Chat", Preview: ChatPreview,
    text: <>Open <strong>Quick insights</strong> from the chat button at the bottom right. Choose <strong>Open in Chat</strong> to continue the thread or revisit a conversation in History.</> },
];

export default function WhatsNewTour({ open, onLater, onDismiss, onCloseReplay, replay, returnFocusRef,
  showVariants = true, initialStep = "overview" }) {
  const visibleSteps = showVariants ? steps : steps.filter(step => step.id !== "variants");
  const [stepId, setStepId] = useState(initialStep);
  // A reminder may be opened in a funnel without the saved comparison step.
  const applicableStep = stepId === "variants" && !showVariants ? "analysis" : stepId;
  const index = Math.max(0, visibleSteps.findIndex(step => step.id === applicableStep));
  const step = visibleSteps[index];
  const last = index === visibleSteps.length - 1;
  const [paused, setPaused] = useState(false);
  const [saving, setSaving] = useState(null);
  const [error, setError] = useState("");
  const writing = useRef(false);
  const title = useRef(null);
  const returnTarget = useRef(null);
  const headingId = useId();
  const count = `Step ${index + 1} of ${visibleSteps.length}`;
  const [wasOpen, setWasOpen] = useState(open);
  // Leave the current page in place while Radix plays its closing animation.
  // Start a fresh (or deferred) tour before the next dialog reaches the screen.
  if (open !== wasOpen) {
    setWasOpen(open);
    if (open) {
      setStepId(initialStep);
      setPaused(false);
      setError("");
    }
  }

  function requestClose() {
    if (writing.current) return;
    if (replay) { onCloseReplay(); return; }
    setPaused(!paused);
    setError("");
    title.current?.focus({ preventScroll: true });
  }

  async function save(action) {
    if (writing.current) return;
    writing.current = true;
    setSaving(action);
    setError("");
    try {
      if (action === "later") await onLater(step.id);
      else await onDismiss();
    } catch {
      setError("Your tour preference couldn’t be saved. Try again.");
    } finally {
      writing.current = false;
      setSaving(null);
    }
  }

  function changeStep(nextIndex) {
    setError("");
    setStepId(visibleSteps[nextIndex].id);
  }

  return <Dialog open={open} onOpenChange={next => { if (!next) requestClose(); }}>
    <DialogContent className="whats-new" showCloseButton={false}
      onOpenAutoFocus={event => {
        event.preventDefault();
        returnTarget.current = returnFocusRef?.current || document.activeElement;
        title.current?.focus({ preventScroll: true });
      }}
      onCloseAutoFocus={event => {
        event.preventDefault();
        const target = returnTarget.current;
        const canReturn = target?.isConnected && target !== document.body && !target.closest('[role="dialog"]');
        (canReturn ? target : document.getElementById("app-main"))?.focus({ preventScroll: true });
      }}>
      <header className="wn-head">
        <img src={brand} alt="" />
        <DialogTitle ref={title} tabIndex={-1} className="wn-title">
          {paused ? "Show this tour later?" : "What’s new in v4"}
        </DialogTitle>
        {!paused && <Button className="wn-close" type="button" variant="ghost" size="icon-sm"
          aria-label="Close tour" disabled={!!saving} onClick={requestClose}><X /></Button>}
      </header>

      {paused ? <>
        <div className="wn-pause">
          <DialogDescription>You can return to this step in 24 hours or turn off reminders for this tour.</DialogDescription>
          <div className="wn-choices">
            <Button type="button" variant="outline" disabled={!!saving} onClick={() => save("later")}>
              <Clock3 />{saving === "later" ? "Saving…" : "Show later"}
            </Button>
            <Button type="button" variant="outline" disabled={!!saving} onClick={() => save("dismiss")}>
              <Check />{saving === "dismiss" ? "Saving…" : "Don’t show again"}
            </Button>
          </div>
        </div>
        {error && <p className="wn-error" role="alert">{error}</p>}
        <footer className="wn-footer wn-pause-footer">
          <Button type="button" variant="ghost" disabled={!!saving} onClick={requestClose}><ArrowLeft /> Continue tour</Button>
        </footer>
      </> : <>
        <DialogDescription className="sr-only">A short guide to your reporting workspace.</DialogDescription>
        <section className="wn-step" aria-labelledby={headingId}>
          <div className="wn-stage" aria-hidden="true">
            <small className="wn-example">Example</small>
            <div key={step.id} className="wn-preview"><step.Preview /></div>
          </div>
          <div className="wn-step-copy" aria-live="polite" aria-atomic="true">
            <div className="wn-position">
              <span>{count}</span>
              <span className="wn-ticks" aria-hidden="true">
                {visibleSteps.map((item, i) => <i key={item.id} data-state={i <= index ? "filled" : undefined} />)}
              </span>
            </div>
            <h3 id={headingId}>{step.title}</h3>
            <p>{step.text}</p>
          </div>
        </section>
        {error && <p className="wn-error" role="alert">{error}</p>}
        <footer className="wn-footer">
          <Button type="button" className="wn-skip" variant="ghost" disabled={!!saving}
            title="Skip the remaining steps and turn off reminders for this tour"
            onClick={() => save("skip")}>{saving === "skip" ? "Saving…" : "Skip tour"}</Button>
          <div>
            {index > 0 && <Button type="button" variant="ghost" disabled={!!saving}
              onClick={() => changeStep(index - 1)}>Back</Button>}
            <Button type="button" className="wn-next" disabled={!!saving}
              onClick={() => last ? save("finish") : changeStep(index + 1)}>
              {last ? (saving === "finish" ? "Saving…" : "Got it") : "Next"}{last ? <Check /> : <ArrowRight />}
            </Button>
          </div>
        </footer>
      </>}
    </DialogContent>
  </Dialog>;
}
