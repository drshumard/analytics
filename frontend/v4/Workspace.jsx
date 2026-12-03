import { Fragment } from "react";
import brandSymbol from "../assets/viva-medical-symbol-primary.svg";
import {
  Activity,
  CalendarDays,
  ChartNoAxesCombined,
  Check,
  ChevronsUpDown,
  ChevronDown,
  Database,
  Layers2,
  Mail,
  Megaphone,
  Menu,
  MessageCircle,
  MessagesSquare,
  Plus,
  RefreshCw,
  BookOpen,
  SlidersHorizontal,
  Table2,
  UsersRound,
  WandSparkles,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Avatar, AvatarFallback } from "@/components/ui/avatar";
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from "@/components/ui/tooltip";

const groups = [
  {
    title: "Pages",
    routes: [
      ["dash", "Overview", CalendarDays],
      ["records", "Daily records", Table2],
      ["analysis", "Period analysis", ChartNoAxesCombined],
      ["reports", "Reports", Megaphone],
      ["chat", "Chat", MessagesSquare],
    ],
  },
  {
    title: "Workspace",
    routes: [
      ["crm", "People", UsersRound],
      ["emailreport", "Email report", Mail],
      ["events", "Activity", Activity],
    ],
  },
  {
    title: "Administration",
    routes: [
      ["query", "Data explorer", Database],
      ["custom-list", "Metric settings", SlidersHorizontal],
      ["worker", "AI worker", WandSparkles],
    ],
  },
];
export const pageName = (id) =>
  groups.flatMap((g) => g.routes).find((r) => r[0] === id)?.[1] ||
  { entry: "Daily entry", custom: "Metric editor" }[id];
export function Brand() {
  return (
    <span className="v4-brand">
      <span className="v4-logomark">
        <img src={brandSymbol} alt="" width="36" height="26" />
      </span>
      <span>
        Shumard<small>Analytics</small>
      </span>
    </span>
  );
}
export function Workspace({
  view,
  onNavigate,
  options,
  funnel,
  onFunnel,
  isAdmin,
  account,
  actions,
  onQuick,
  quickOpen,
  onRefresh,
  onWhatsNew,
  accountMenuRef,
  children,
  mainRef,
}) {
  const workspace =
    options.find((option) => option.value === funnel)?.label || funnel;
  const current =
    view === "entry" ? "dash" : view === "custom" ? "custom-list" : view;
  const visibleGroups = isAdmin ? groups : groups.slice(0, 2);
  const showQuick = !["chat", "worker"].includes(view);
  const showEntry = isAdmin && ["dash", "records", "analysis"].includes(view);
  function routeItem([id, label, Icon]) {
    return (
      <DropdownMenuItem
        key={id}
        aria-current={current === id ? "page" : undefined}
        onSelect={() => onNavigate(id)}
      >
        <Icon />
        {label}
        {id === current && <Check className="ml-auto" />}
      </DropdownMenuItem>
    );
  }
  return (
    <TooltipProvider>
      <div className="v4-layout app-layout">
        <a className="v4-skip" href="#app-main">
          Skip to content
        </a>
        <header className="v4-navbar">
          <div className="v4-navbar-inner">
            <button
              type="button"
              className="v4-home"
              aria-label="Shumard Analytics home"
              onClick={() => onNavigate("dash")}
            >
              <Brand />
            </button>
            <div className="v4-workspace-picker">
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button
                    className="v4-switcher"
                    aria-label={`Switch workspace, current ${workspace}`}
                  >
                    <span>{workspace}</span>
                    <ChevronsUpDown size={13} />
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="start" className="min-w-48">
                  <DropdownMenuLabel>
                    {import.meta.env.VITE_SAMPLE_WORKSPACE
                      ? "Sample workspaces"
                      : "Workspaces"}
                  </DropdownMenuLabel>
                  <DropdownMenuSeparator />
                  {options.map((option) => (
                    <DropdownMenuItem
                      key={option.value}
                      onSelect={() => onFunnel(option.value)}
                    >
                      <Layers2 />
                      {option.label}
                      {option.value === funnel && <Check className="ml-auto" />}
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
            </div>
            <nav className="v4-navlinks" aria-label="Main navigation">
              {groups[0].routes.map(([id, label]) => (
                <button
                  type="button"
                  key={id}
                  className="v4-navlink"
                  aria-current={id === current ? "page" : undefined}
                  onClick={() => onNavigate(id)}
                >
                  {id === "chat" && (
                    <MessagesSquare size={15} aria-hidden="true" />
                  )}
                  {label}
                </button>
              ))}
              {visibleGroups.slice(1).map((group) => (
                <DropdownMenu key={group.title}>
                  <DropdownMenuTrigger asChild>
                    <button
                      className="v4-navlink"
                      data-section-active={
                        group.routes.some(([id]) => id === current) || undefined
                      }
                      aria-label={group.title}
                    >
                      {group.title === "Administration" ? "Admin" : group.title}
                      <ChevronDown size={13} />
                    </button>
                  </DropdownMenuTrigger>
                  <DropdownMenuContent align="start" className="min-w-44">
                    {group.routes.map(routeItem)}
                  </DropdownMenuContent>
                </DropdownMenu>
              ))}
            </nav>
            <div className="v4-utilities">
              {showEntry && (
                <Button
                  className="v4-entry"
                  size="sm"
                  aria-label="New entry"
                  onClick={() => onNavigate("entry")}
                >
                  <Plus />
                  <span>New entry</span>
                </Button>
              )}
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button
                    type="button"
                    className="v4-account"
                    ref={accountMenuRef}
                    aria-label="Account and settings"
                  >
                    <Avatar className="size-8">
                      <AvatarFallback>
                        {account.split("@")[0].slice(0, 2).toUpperCase()}
                      </AvatarFallback>
                    </Avatar>
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="min-w-52">
                  <DropdownMenuLabel>
                    {account}
                    <small className="v4-account-role">
                      {isAdmin ? "Administrator" : "Viewer"}
                    </small>
                  </DropdownMenuLabel>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem onSelect={onWhatsNew}>
                    <BookOpen />
                    Analytics tour
                  </DropdownMenuItem>
                  <DropdownMenuItem onSelect={onRefresh}>
                    <RefreshCw />
                    Refresh data
                  </DropdownMenuItem>
                  {actions.map((action) => (
                    <DropdownMenuItem
                      key={action.label}
                      disabled={action.disabled}
                      onSelect={action.run}
                    >
                      {action.label}
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
              <nav className="v4-compact-nav" aria-label="Main navigation">
                <DropdownMenu>
                  <DropdownMenuTrigger asChild>
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label="Open navigation"
                    >
                      <Menu />
                    </Button>
                  </DropdownMenuTrigger>
                  <DropdownMenuContent
                    align="end"
                    className="v4-nav-popup"
                    aria-label="Workspace navigation"
                  >
                    {visibleGroups.map((group, index) => (
                      <Fragment key={group.title}>
                        {index > 0 && <DropdownMenuSeparator />}
                        <DropdownMenuLabel>{group.title}</DropdownMenuLabel>
                        {group.routes.map(routeItem)}
                      </Fragment>
                    ))}
                    {showEntry && (
                      <>
                        <DropdownMenuSeparator />
                        <DropdownMenuItem onSelect={() => onNavigate("entry")}>
                          <Plus />
                          New entry
                        </DropdownMenuItem>
                      </>
                    )}
                  </DropdownMenuContent>
                </DropdownMenu>
              </nav>
            </div>
          </div>
        </header>
        <main
          id="app-main"
          ref={mainRef}
          tabIndex={-1}
          className={`v4-main ${showQuick ? "v4-main-with-quick" : "v4-conversation-main"}`}
        >
          {children}
        </main>
        {showQuick && (
          <Tooltip>
            <TooltipTrigger asChild>
              <Button
                type="button"
                size="icon"
                className="v4-quick-fab"
                aria-label="Quick insights"
                aria-haspopup="dialog"
                aria-expanded={quickOpen}
                hidden={quickOpen}
                onClick={onQuick}
              >
                <MessageCircle aria-hidden="true" />
              </Button>
            </TooltipTrigger>
            <TooltipContent side="left">Quick insights</TooltipContent>
          </Tooltip>
        )}
      </div>
    </TooltipProvider>
  );
}
