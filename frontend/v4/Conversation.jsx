import renderMd from "./message-content";
import { useCallback, useRef, useState, useSyncExternalStore } from "react";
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
  PanelLeftOpen,
  Plus,
  MessageCircle,
  MessagesSquare,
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
const desktopQuery = "(min-width: 1024px)";
const isDesktop = () => window.matchMedia(desktopQuery).matches;
function subscribeDesktop(update) {
  const media = window.matchMedia(desktopQuery);
  media.addEventListener("change", update);
  return () => media.removeEventListener("change", update);
}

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
  historyError,
  retryHistory,
  activeId,
  openChat,
  deleteChat,
  prompts,
  onSend,
  busy,
  isWorker,
  close,
  compact,
  historyFirst,
}) {
  const [query, setQuery] = useState("");
  const [confirmId, setConfirmId] = useState(null);
  const searchRef = useRef(null);
  const contentsRef = useRef(null);
  function cancelDelete() {
    const id = confirmId;
    setConfirmId(null);
    requestAnimationFrame(() =>
      contentsRef.current
        ?.querySelector(`[data-delete-id="${CSS.escape(id)}"]`)
        ?.focus(),
    );
  }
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
  const suggestions = !query && prompts?.length > 0 && (
    <section>
      <h3>Saved prompts</h3>
      <PromptList
        prompts={prompts}
        busy={busy}
        isWorker={isWorker}
        compact
        onSend={(text) => {
          close?.();
          onSend(text);
        }}
      />
    </section>
  );
  return (
    <div ref={contentsRef} className="con-history-contents">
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
        ref={searchRef}
        type="search"
        aria-label="Find a conversation"
        placeholder="Find a conversation…"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
      />
      <div className="con-history-scroll">
        {!historyFirst && suggestions}
        {historyLoading && (
          <p role="status" className="con-subtle">
            Loading conversations…
          </p>
        )}
        {historyError && (
          <div className="con-history-error">
            <p role="alert">Conversation history could not be loaded</p>
            <Button variant="outline" size="sm" onClick={retryHistory}>
              Retry history
            </Button>
          </div>
        )}
        {!historyLoading && !historyError && !matched.length && (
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
                        autoFocus
                        onClick={cancelDelete}
                      >
                        Cancel
                      </Button>
                      <Button
                        size="sm"
                        variant="destructive"
                        onClick={() => {
                          deleteChat(chat.id);
                          setConfirmId(null);
                          searchRef.current?.focus();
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
                      title={chat.title || "Untitled conversation"}
                      disabled={busy}
                      aria-current={activeId === chat.id ? "true" : undefined}
                      onClick={() => {
                        openChat(chat.id);
                        close?.();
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
                      data-delete-id={chat.id}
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
        {historyFirst && suggestions}
      </div>
    </div>
  );
}

function HistoryControl({
  compact,
  fullChat,
  sidebarRef,
  triggerRef,
  ...props
}) {
  const [open, setOpen] = useState(false);
  const drawerTitleRef = useRef(null);
  const trigger = (
    <Button
      ref={triggerRef}
      variant="outline"
      className={
        fullChat
          ? "con-toolbar-btn con-chat-history-trigger"
          : "con-toolbar-btn"
      }
      title="Conversation history"
      aria-label="Open conversation history"
    >
      {fullChat ? <PanelLeftOpen /> : <Clock3 />}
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
        side={fullChat ? "left" : "right"}
        className={
          fullChat
            ? "con-history-sheet con-history-drawer"
            : "con-history-sheet"
        }
        onOpenAutoFocus={(event) => {
          if (fullChat) {
            event.preventDefault();
            drawerTitleRef.current?.focus();
          }
        }}
        onCloseAutoFocus={(event) => {
          if (fullChat && isDesktop()) {
            event.preventDefault();
            sidebarRef.current?.querySelector("input")?.focus();
          }
        }}
        aria-describedby={undefined}
      >
        <SheetHeader>
          <SheetTitle ref={drawerTitleRef} tabIndex={fullChat ? -1 : undefined}>
            Conversation history
          </SheetTitle>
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
  historyError,
  retryHistory,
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
  onExpand,
  threadPending,
  threadError,
  retryThread,
}) {
  const fullChat = !isWorker && !compact;
  const desktop = useSyncExternalStore(subscribeDesktop, isDesktop);
  const showSidebar = fullChat && desktop;
  const sidebarRef = useRef(null);
  const historyTriggerRef = useRef(null);
  const attachSidebar = useCallback((node) => {
    if (!node && sidebarRef.current?.contains(document.activeElement)) {
      requestAnimationFrame(() => historyTriggerRef.current?.focus());
    }
    sidebarRef.current = node;
  }, []);
  const threadUnavailable = threadPending || threadError;
  const empty = chatMsgs.length === 0 && !chatLoading;
  const chatTitle =
    history.find((item) => item.id === activeId)?.title ||
    chatMsgs.find((m) => m.role === "user")?.content;
  const Icon = isWorker ? Wrench : compact ? MessageCircle : MessagesSquare;
  const title = isWorker ? "AI worker" : "Chat";
  const historyProps = {
    history,
    historyLoading,
    historyError,
    retryHistory,
    activeId,
    openChat,
    deleteChat,
    prompts: fullChat && (empty || threadUnavailable) ? [] : quickPrompts,
    busy: chatLoading,
    onSend: sendMessage,
    isWorker,
    historyFirst: fullChat,
  };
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
  const room = (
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
            {!threadUnavailable && !empty && chatTitle && (
              <p title={chatTitle}>{chatTitle}</p>
            )}
          </div>
        </div>
        <div className="con-toolbar">
          {!showSidebar && (
            <HistoryControl
              {...historyProps}
              compact={compact}
              fullChat={fullChat}
              sidebarRef={sidebarRef}
              triggerRef={historyTriggerRef}
            />
          )}
          {!threadUnavailable && !empty && (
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
              aria-label="Close quick insights"
              onClick={onClose}
            >
              <X />
            </Button>
          )}
        </div>
      </header>
      {threadUnavailable ? (
        <div className="con-thread-state">
          {threadPending ? (
            <p role="status">
              <LoaderCircle size={16} aria-hidden="true" />
              Loading conversation…
            </p>
          ) : (
            <>
              <p role="alert">Conversation could not be loaded</p>
              <Button variant="outline" onClick={retryThread}>
                Try again
              </Button>
            </>
          )}
        </div>
      ) : empty ? (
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
        {compact ? (
          <Button
            variant="outline"
            className="v4-chat-expand"
            onClick={onExpand}
          >
            <MessagesSquare aria-hidden="true" />
            Open in Chat
          </Button>
        ) : isWorker ? (
          "Worker actions change funnel data and are recorded in the audit log."
        ) : (
          "Verify important figures against your daily records."
        )}
      </footer>
    </section>
  );
  if (!fullChat) return room;
  return (
    <div className="con-workspace">
      {showSidebar && (
        <aside
          className="con-history-sidebar"
          ref={attachSidebar}
          aria-label="Conversation history"
        >
          <h2>
            <Clock3 size={16} aria-hidden="true" />
            Conversation history
          </h2>
          <History {...historyProps} />
        </aside>
      )}
      {room}
    </div>
  );
}
