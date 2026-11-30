import { useRef } from "react";
import { X } from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetTitle,
} from "@/components/ui/sheet";
import {
  Select,
  SelectContent,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import "./workflows.css";

// Menu actions can unmount the active menu item in the same render that opens a
// sheet. Remember the underlying workspace control for the return journey.
let lastWorkspaceControl;
function rememberControl(event) {
  const control = event.target.closest?.(
    "#root button, #root a, #root input, #root [tabindex='0']",
  );
  if (control) lastWorkspaceControl = control;
}
// Radix menus open on pointer-down before focus moves to their trigger.
document.addEventListener("pointerdown", rememberControl, true);
document.addEventListener("focusin", rememberControl);
if (import.meta.hot)
  import.meta.hot.dispose(() => {
    document.removeEventListener("pointerdown", rememberControl, true);
    document.removeEventListener("focusin", rememberControl);
  });

export function WorkflowPanel({
  title,
  description,
  dialog = false,
  wide = false,
  busy = false,
  explicitClose = false,
  alert = false,
  onDismiss,
  onSubmit,
  children,
}) {
  const returnTo = useRef(lastWorkspaceControl);
  const Root = dialog ? Dialog : Sheet;
  const Content = dialog ? DialogContent : SheetContent;
  const Title = dialog ? DialogTitle : SheetTitle;
  const Description = dialog ? DialogDescription : SheetDescription;
  const Body = onSubmit ? "form" : "div";
  const close = () => {
    if (!busy) onDismiss();
  };
  return (
    <Root
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <Content
        className={`wf-panel ${dialog ? "wf-dialog" : "wf-sheet"}${wide ? " wf-wide" : ""}`}
        role={alert ? "alertdialog" : "dialog"}
        showCloseButton={false}
        {...(!description ? { "aria-describedby": undefined } : {})}
        onOpenAutoFocus={(event) => {
          event.preventDefault();
          const el = event.currentTarget;
          (
            el.querySelector("[data-dialog-initial-focus]") ||
            el.querySelector("[data-wf-heading]")
          )?.focus({ preventScroll: true });
        }}
        onCloseAutoFocus={(event) => {
          event.preventDefault();
          if (document.querySelector(".wf-panel[data-state=open]")) return;
          const target = returnTo.current?.isConnected
            ? returnTo.current
            : document.querySelector("#app-main, .v4-access h1");
          target?.focus({ preventScroll: true });
        }}
        onPointerDownOutside={(event) => {
          if (busy || explicitClose) event.preventDefault();
        }}
        onEscapeKeyDown={(event) => {
          if (busy || explicitClose) event.preventDefault();
        }}
      >
        <header className="wf-header">
          <div>
            <Title data-wf-heading tabIndex={-1}>
              {title}
            </Title>
            {description && (
              <Description asChild>
                <div>{description}</div>
              </Description>
            )}
          </div>
          {!explicitClose && (
            <Button
              type="button"
              variant="ghost"
              size="icon"
              disabled={busy}
              aria-label="Close panel"
              onClick={close}
            >
              <X />
            </Button>
          )}
        </header>
        <Body className="wf-flow" onSubmit={onSubmit}>
          {children}
        </Body>
      </Content>
    </Root>
  );
}

export function WorkflowSelect({
  value,
  defaultValue,
  disabled,
  onValueChange,
  children,
  placeholder,
  ...triggerProps
}) {
  return (
    <Select
      value={value}
      defaultValue={defaultValue}
      onValueChange={onValueChange}
      disabled={disabled}
    >
      <SelectTrigger {...triggerProps}>
        <SelectValue placeholder={placeholder} />
      </SelectTrigger>
      <SelectContent position="popper">{children}</SelectContent>
    </Select>
  );
}
