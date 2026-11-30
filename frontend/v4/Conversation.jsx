import renderMd from "./message-content";
import { useState } from "react";
import {
  ArrowUp,
  ArrowUpRight,
  ChartNoAxesCombined,
  Clipboard,
  Clock3,
  Layers2,
  ListChecks,
  LoaderCircle,
  MessageSquare,
  Plus,
  Sparkles,
  SquarePen,
  Trash2,
  Wrench,
  X,
} from "lucide-react";
import { Popover as PopoverPrimitive } from "radix-ui";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Popover, PopoverTrigger } from "@/components/ui/popover";
import {
  Sheet,
  SheetContent,
  SheetHeader,
  SheetTitle,
  SheetTrigger,
} from "@/components/ui/sheet";
import { Textarea } from "@/components/ui/textarea";
import "./conversation.css";

const stamp = new Intl.DateTimeFormat("en-US", { dateStyle: "medium" });
const promptIcons = [Clock3, Layers2, ChartNoAxesCombined];
const workerIcons = [SquarePen, Wrench, ListChecks];

function PromptList({ prompts, onSend, busy, isWorker, compact }) {
  return (
    <div
      className={"con-prompts" + (compact ? " con-prompt-rows" : "")}
      role="group"
      aria-label="Saved prompts"
    >
      {prompts.map((p, index) => {
        const Icon =
          (isWorker ? workerIcons : promptIcons)[index] || MessageSquare;
        return (
          <button
            type="button"
            key={p.label}
            disabled={busy}
            title={p.prompt}
            onClick={() => onSend(p.prompt)}
          >
            <Icon aria-hidden="true" size={16} />
            <span>{p.label}</span>
            <ArrowUpRight aria-hidden="true" size={14} />
          </button>
        );
      })}
    </div>
  );
}

function History({
  history,
  historyLoading,
  activeId,
  openChat,
  deleteChat,
  prompts,
  onSend,
  busy,
  isWorker,
  close,
  compact,
}) {
  const [query, setQuery] = useState("");
  const [confirmId, setConfirmId] = useState(null);
  const matched = [...history]
    .sort((a, b) => Date.parse(b.updated_at) - Date.parse(a.updated_at))
    .filter((c) => c.title?.toLowerCase().includes(query.trim().toLowerCase()));
  const today = new Date();
  const yesterday = new Date(today);
  yesterday.setDate(yesterday.getDate() - 1);
  const groups = new Map();
  for (const chat of matched) {
    const d = new Date(chat.updated_at);
    const name =
      d.toDateString() === today.toDateString()
        ? "Today"
        : d.toDateString() === yesterday.toDateString()
          ? "Yesterday"
          : "Earlier";
    if (!groups.has(name)) groups.set(name, []);
    groups.get(name).push(chat);
  }
  return (
    <div className="con-history-contents">
      {compact && (
        <div className="con-history-bar">
          <h2>Conversation history</h2>
          <Button
            size="icon"
            variant="ghost"
            aria-label="Close conversation history"
            onClick={close}
          >
            <X />
          </Button>
        </div>
      )}
      <Input
        type="search"
        aria-label="Find a conversation"
        placeholder="Find a conversation…"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
      />
      <div className="con-history-scroll">
        {!query && (
          <section>
            <h3>Saved prompts</h3>
            <PromptList
              prompts={prompts}
              busy={busy}
              isWorker={isWorker}
              compact
              onSend={(text) => {
                close();
                onSend(text);
              }}
            />
          </section>
        )}
        {historyLoading && (
          <p role="status" className="con-subtle">
            Loading conversations…
          </p>
        )}
        {!historyLoading && !matched.length && (
          <p className="con-subtle">
            {query ? "No matching conversations." : "No conversations yet."}
          </p>
        )}
        {[...groups].map(([label, items]) => (
          <section key={label}>
            <h3>{label}</h3>
            {items.map((chat) => (
              <div
                key={chat.id}
                className="con-history-row"
                data-current={activeId === chat.id}
              >
                {confirmId === chat.id ? (
                  <div className="con-remove">
                    <span>Delete “{chat.title}”?</span>
                    <div>
                      <Button
                        size="sm"
                        variant="ghost"
                        onClick={() => setConfirmId(null)}
                      >
                        Cancel
                      </Button>
                      <Button
                        size="sm"
                        variant="destructive"
                        onClick={() => {
                          deleteChat(chat.id);
                          setConfirmId(null);
                        }}
                      >
                        Delete
                      </Button>
                    </div>
                  </div>
                ) : (
                  <>
                    <button
                      type="button"
                      className="con-history-item"
                      disabled={busy}
                      aria-current={activeId === chat.id ? "true" : undefined}
                      onClick={() => {
                        openChat(chat.id);
                        close();
                      }}
                    >
                      <span>{chat.title || "Untitled conversation"}</span>
                      {chat.updated_at &&
                        Number.isFinite(Date.parse(chat.updated_at)) && (
                          <small>
                            {stamp.format(new Date(chat.updated_at))}
                          </small>
                        )}
                    </button>
                    <Button
                      size="icon"
                      variant="ghost"
                      aria-label={"Delete " + chat.title}
                      disabled={busy}
                      onClick={() => setConfirmId(chat.id)}
                    >
                      <Trash2 size={15} />
                    </Button>
                  </>
                )}
              </div>
            ))}
          </section>
        ))}
      </div>
    </div>
  );
}

function HistoryControl({ compact, ...props }) {
  const [open, setOpen] = useState(false);
  const trigger = (
    <Button
      variant="outline"
      className="con-toolbar-btn"
      title="Conversation history"
      aria-label="Open conversation history"
    >
      <Clock3 />
      <span>History</span>
    </Button>
  );
  const contents = (
    <History {...props} compact={compact} close={() => setOpen(false)} />
  );
  if (compact)
    return (
      <Popover open={open} onOpenChange={setOpen}>
        <PopoverTrigger asChild>{trigger}</PopoverTrigger>
        <PopoverPrimitive.Content
          aria-label="Conversation history"
          className="con-compact-history"
          align="end"
          sideOffset={6}
          collisionPadding={8}
          onEscapeKeyDown={(e) => e.stopPropagation()}
        >
          {contents}
        </PopoverPrimitive.Content>
      </Popover>
    );
  return (
    <Sheet open={open} onOpenChange={setOpen}>
      <SheetTrigger asChild>{trigger}</SheetTrigger>
      <SheetContent
        side="right"
        className="con-history-sheet"
        aria-describedby={undefined}
      >
        <SheetHeader>
          <SheetTitle>Conversation history</SheetTitle>
        </SheetHeader>
        {contents}
      </SheetContent>
    </Sheet>
  );
}

export default function Conversation({
  brandLabel,
  isWorker,
  compact,
  sourceLabel,
  quickPrompts,
  history,
  historyLoading,
  activeId,
  openChat,
  deleteChat,
  newChat,
  shareChat,
  chatMsgs,
  chatLoading,
  chatInput,
  setChatInput,
  sendMessage,
  inputRef,
  chatEndRef,
  onClose,
}) {
  const empty = chatMsgs.length === 0 && !chatLoading;
  const chatTitle =
    history.find((item) => item.id === activeId)?.title ||
    chatMsgs.find((m) => m.role === "user")?.content;
  const Icon = isWorker ? Wrench : Sparkles;
  const title = isWorker ? "AI worker" : "AI insights";
  const composer = (
    <form
      className="con-composer"
      onSubmit={(e) => {
        e.preventDefault();
        if (!chatLoading && chatInput.trim()) sendMessage();
      }}
    >
      <Textarea
        rows={1}
        ref={inputRef}
        value={chatInput}
        onChange={(e) => setChatInput(e.target.value)}
        aria-label={"Message " + brandLabel}
        placeholder={
          isWorker ? "Describe the change you need…" : "Ask about this funnel…"
        }
        onKeyDown={(e) => {
          if (
            e.key === "Enter" &&
            !e.shiftKey &&
            !e.nativeEvent.isComposing &&
            e.nativeEvent.keyCode !== 229
          ) {
            e.preventDefault();
            if (!chatLoading && chatInput.trim()) sendMessage();
          }
        }}
      />
      <div className="con-composer-foot">
        <span title={"Active funnel: " + sourceLabel}>
          <Layers2 size={14} />
          {sourceLabel}
        </span>
        <Button
          type="submit"
          size="icon"
          aria-label="Send message"
          disabled={chatLoading || !chatInput.trim()}
        >
          <ArrowUp />
        </Button>
      </div>
    </form>
  );
  return (
    <section
      className={
        "con-room" +
        (compact ? " con-compact" : "") +
        (empty ? " con-empty" : "")
      }
      aria-label={compact ? "Quick insights conversation" : title}
    >
      <header className="con-header">
        <div className="con-identity">
          <span className="con-symbol">
            <Icon size={17} />
          </span>
          <div>
            <h1>{compact ? "Quick insights" : title}</h1>
            {!empty && chatTitle && <p title={chatTitle}>{chatTitle}</p>}
          </div>
        </div>
        <div className="con-toolbar">
          <HistoryControl
            compact={compact}
            history={history}
            historyLoading={historyLoading}
            activeId={activeId}
            openChat={openChat}
            deleteChat={deleteChat}
            prompts={quickPrompts}
            busy={chatLoading}
            onSend={sendMessage}
            isWorker={isWorker}
          />
          {!empty && (
            <Button
              variant="outline"
              className="con-toolbar-btn"
              onClick={shareChat}
              aria-label="Copy conversation"
              title="Copy conversation"
            >
              <Clipboard />
              <span>Copy</span>
            </Button>
          )}
          <Button
            variant={compact ? "ghost" : "default"}
            className="con-toolbar-btn"
            disabled={chatLoading}
            onClick={newChat}
            aria-label="Start a new chat"
            title="Start a new chat"
          >
            <Plus />
            <span>New chat</span>
          </Button>
          {compact && (
            <Button
              size="icon"
              variant="ghost"
              aria-label="Close AI insights"
              onClick={onClose}
            >
              <X />
            </Button>
          )}
        </div>
      </header>
      {empty ? (
        <div className="con-empty-scroll">
          <div className="con-start">
            <h2>
              {isWorker ? "What needs updating?" : "Explore your funnel."}
            </h2>
            <p>
              {isWorker
                ? "Record a sale, correct a day’s figures, or review recent changes."
                : "Ask about a day, compare periods, or investigate a change in performance."}
            </p>
            {composer}
            <PromptList
              prompts={quickPrompts}
              onSend={sendMessage}
              busy={chatLoading}
              compact={compact}
              isWorker={isWorker}
            />
          </div>
        </div>
      ) : (
        <>
          <div className="con-transcript">
            <div
              className="con-log"
              role="log"
              aria-label="Conversation"
              aria-live="polite"
              aria-relevant="additions"
            >
              {chatMsgs.map((message, i) => (
                <article
                  key={i}
                  className={message.role === "user" ? "con-user" : "con-reply"}
                >
                  <div className="con-author">
                    {message.role === "user" ? (
                      "You"
                    ) : (
                      <>
                        <Icon size={14} />
                        {brandLabel}
                      </>
                    )}
                  </div>
                  {message.role === "user" ? (
                    <p>{message.content}</p>
                  ) : (
                    <div className="con-md">{renderMd(message.content)}</div>
                  )}
                </article>
              ))}
              {chatLoading && (
                <div className="con-loading" role="status">
                  <LoaderCircle size={15} />
                  {isWorker ? "Working…" : "Analyzing…"}
                </div>
              )}
              <div ref={chatEndRef} />
            </div>
          </div>
          <div className="con-dock">{composer}</div>
        </>
      )}
      <footer className="con-footnote">
        {isWorker
          ? "Worker actions change funnel data and are recorded in the audit log."
          : "Verify important figures against your daily records."}
      </footer>
    </section>
  );
}
