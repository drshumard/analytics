// ============================================================================
// Dr Shumard Analytics — Production Frontend (Redesigned)
// Connects to Express API. No window.storage.
// ============================================================================

import { useState, useEffect, useCallback, useMemo, useRef } from "react";
import { NewQuery, EntryEditor, FormulaEditor, MetricSettings } from "./v4/Admin";
import { lazy, Suspense } from "react";
const Conversation = lazy(() => import("./v4/Conversation"));
import Daybook from "./v4/Daybook";
import brandSymbol from "./assets/viva-medical-symbol-primary.svg";
import OverviewCardsEditor from "./v4/OverviewCardsEditor";
import { overviewCatalog, overviewSelection, overviewSummaries, projectVariantRows } from "./overview-cards.js";
import { createFormulaEvaluator, formulaReferences } from "./metric-formulas.js";
import Analysis from "./v4/Analysis";
import useVariantDefaults from "./v4/useVariantDefaults";
import WhatsNewTour from "./v4/WhatsNewTour";
import useWhatsNewTour from "./v4/useWhatsNewTour";
import Records from "./v4/Records";
import { Workspace, pageName } from "./v4/Workspace";
import { Activity, People } from "./v4/Reports";
import { EmailReport } from "./v4/EmailReport";
import { AdReport } from "./v4/AdReport";
import { Choice, PeriodControl, PeriodStepper, LensControl } from "./v4/Filters";
import { Access } from "./v4/Access";
import { Sheet, SheetContent, SheetTitle } from "@/components/ui/sheet";
import "./v4/theme.css";
import { buildVariantComparison } from "./variant-comparison-data.js";
import { AD_LINK_CLICKS, TRACKED_VISITORS, trafficMetricLabel } from "./traffic-metrics.js";
import { DAY, dayKey, dayTime, periodLabel, reportingDays, reportingWindow, summarizeMetricDays } from "./reporting-period.js";
import { Button as PanelButton } from "@/components/ui/button";
import { Input as PanelInput } from "@/components/ui/input";
import { Checkbox as PanelCheckbox } from "@/components/ui/checkbox";
import { SelectItem as PanelSelectItem } from "@/components/ui/select";
import { Tabs as PanelTabs, TabsContent as PanelTabsContent, TabsList as PanelTabsList, TabsTrigger as PanelTabsTrigger } from "@/components/ui/tabs";
import { WorkflowPanel, WorkflowSelect } from "./v4/WorkflowPanel";
import { createClient } from "@supabase/supabase-js";

// ─── Supabase Client ─────────────────────────────────────────────────────────
// Auth links (password recovery, magic links) land as hash params — either
// tokens (#access_token=…&type=recovery) or an error (#error_code=otp_expired
// when the one-time link was already consumed, e.g. by an email security
// scanner). Read the hash BEFORE createClient: detectSessionInUrl strips it.
const AUTH_HASH = new URLSearchParams(window.location.hash.replace(/^#/, ""));
const LANDED_FROM_INVITE = AUTH_HASH.get("type") === "invite"; // admin invite email → create a password
const LANDED_FROM_RECOVERY = AUTH_HASH.get("type") === "recovery" || LANDED_FROM_INVITE;
const AUTH_LINK_ERROR_MSG = (() => {
  if (!AUTH_HASH.get("error") && !AUTH_HASH.get("error_code")) return "";
  const code = AUTH_HASH.get("error_code") || "";
  const desc = AUTH_HASH.get("error_description") || "";
  if (code === "otp_expired" || /expired|invalid/i.test(desc))
    return "That link has expired or was already used — some email security scanners consume links before you click them. Use “Forgot password?” below to send a fresh one, and open it promptly.";
  return desc || "Sign-in link error — request a fresh link below.";
})();
if (AUTH_LINK_ERROR_MSG) window.history.replaceState(null, "", window.location.pathname + window.location.search);

const supabase = createClient(
  import.meta.env.VITE_SUPABASE_URL,
  import.meta.env.VITE_SUPABASE_ANON_KEY
);

// ─── API Client ──────────────────────────────────────────────────────────────
const API_BASE = window.location.origin;

// Active funnel (persisted to localStorage). Reads sync; writes go through
// setActiveFunnel so React state can re-render. Default 'analytics' preserves
// behavior for users with no native access.
const FUNNEL_LS_KEY = "dr-shumard-active-funnel";
const getActiveFunnel = () => {
  try { return localStorage.getItem(FUNNEL_LS_KEY) || "analytics"; }
  catch { return "analytics"; }
};
const setActiveFunnelLS = (f) => {
  try { localStorage.setItem(FUNNEL_LS_KEY, f); } catch {}
};
const readChatUiState = (...keys) => {
  try {
    const saved = keys.map(key => localStorage.getItem(key)).find(value => value !== null);
    const parsed = JSON.parse(saved || "{}");
    const activeId = typeof parsed.activeId === "string" ? parsed.activeId : null;
    const drafts = Object.fromEntries(Object.entries(parsed.drafts || {}).filter(([, value]) => typeof value === "string" && value));
    if (!parsed.drafts && typeof parsed.draft === "string" && parsed.draft) {
      drafts[activeId || "new"] = parsed.draft;
    }
    return { activeId, drafts };
  } catch { return { activeId: null, drafts: {} }; }
};

const getAuthHeaders = async (funnel = getActiveFunnel(), expectedUserId) => {
  const { data: { session } } = await supabase.auth.getSession();
  if (expectedUserId && session?.user?.id !== expectedUserId) throw new Error("Your signed-in account has changed. Please try again.");
  const headers = { "Content-Type": "application/json", "X-Funnel": funnel };
  if (session?.access_token) headers["Authorization"] = `Bearer ${session.access_token}`;
  return headers;
};

// For unauthenticated GETs that still need funnel scoping (metrics, events, etc.)
const getFunnelHeaders = () => ({ "X-Funnel": getActiveFunnel() });

// Parse MM/DD/YYYY → Date at midnight (component-based, no browser TZ dependency)

const api = {
  async getMyFunnels() {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/me/funnels`, { headers });
    if (!res.ok) throw new Error(`Failed to fetch funnels: ${res.status}`);
    return res.json();
  },
  async getMetrics(limit = 90, offset = 0) {
    // expand=variants embeds each day's A/B/undetected breakdown so the split-test
    // toggle switches client-side (no refetch). Fetched once per load.
    const url = `${API_BASE}/api/metrics?limit=${limit}&offset=${offset}&expand=variants`;
    const res = await fetch(url, { headers: getFunnelHeaders() });
    if (!res.ok) throw new Error(`Failed to fetch metrics: ${res.status}`);
    return res.json();
  },
  async getAbTestStart() {
    const res = await fetch(`${API_BASE}/api/ab-test/start`, { headers: getFunnelHeaders() });
    if (!res.ok) throw new Error(`Failed to fetch A/B start: ${res.status}`);
    return res.json();
  },
  async setAbTestStart(body) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/ab-test/start`, { method: "PUT", headers, body: JSON.stringify(body) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Failed: ${res.status}`); }
    return res.json();
  },
  async linkIdentity(body) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/crm/link`, { method: "POST", headers, body: JSON.stringify(body) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Failed: ${res.status}`); }
    return res.json();
  },
  async getRegPageVariants() {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/reg-page-variants`, { headers });
    if (!res.ok) throw new Error(`Failed: ${res.status}`);
    return res.json();
  },
  async setRegPageVariants(map) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/reg-page-variants`, { method: "PUT", headers, body: JSON.stringify({ map }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Failed: ${res.status}`); }
    return res.json();
  },
  async recountPageViews() {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/admin/backfill-reg-page-visits`, { method: "POST", headers, body: JSON.stringify({ recount: true }) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || data.detail || `Failed: ${res.status}`);
    return data;
  },
  async getSalesPages(funnel = getActiveFunnel(), signal) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/sales-pages`, { headers, signal });
    if (!res.ok) throw new Error(`Failed: ${res.status}`);
    return res.json();
  },
  async setSalesPages(map) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/sales-pages`, { method: "PUT", headers, body: JSON.stringify({ map }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Failed: ${res.status}`); }
    return res.json();
  },
  async upsertMetric(entry) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/metrics`, {
      method: "POST",
      headers,
      body: JSON.stringify(entry),
    });
    if (!res.ok) throw new Error(`Failed to save: ${res.status}`);
    return res.json();
  },
  async updateMetric(date, data) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/metrics/${encodeURIComponent(date)}`, {
      method: "PUT",
      headers,
      body: JSON.stringify(data),
    });
    if (!res.ok) throw new Error(`Failed to update: ${res.status}`);
    return res.json();
  },
  async deleteMetric(date) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/metrics/${encodeURIComponent(date)}`, { method: "DELETE", headers });
    if (!res.ok) throw new Error(`Failed to delete: ${res.status}`);
    return res.json();
  },
  async getCustomMetrics() {
    const res = await fetch(`${API_BASE}/api/custom-metrics`, { headers: getFunnelHeaders() });
    if (!res.ok) throw new Error(`Failed to fetch custom metrics: ${res.status}`);
    return res.json();
  },
  async saveCustomMetric(cm) {
    const method = cm.id ? "PUT" : "POST";
    const url = cm.id ? `${API_BASE}/api/custom-metrics/${cm.id}` : `${API_BASE}/api/custom-metrics`;
    const headers = await getAuthHeaders();
    const res = await fetch(url, { method, headers, body: JSON.stringify({ name: cm.name, formula: cm.formula, format: cm.format }) });
    if (!res.ok) throw new Error(`Failed to save custom metric: ${res.status}`);
    return res.json();
  },
  async deleteCustomMetric(id) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/custom-metrics/${id}`, { method: "DELETE", headers });
    if (!res.ok) throw new Error(`Failed to delete: ${res.status}`);
    return res.json();
  },
  async getEvents(funnel, type, signal) {
    const params = new URLSearchParams({ limit: "100" });
    if (type) params.set("type", type);
    const res = await fetch(`${API_BASE}/api/activity?${params}`, { headers: { "X-Funnel": funnel }, signal });
    if (!res.ok) throw new Error(`Failed to fetch events: ${res.status}`);
    return res.json();
  },
  async chat(messages, funnel, userId) {
    const headers = await getAuthHeaders(funnel, userId);
    const res = await fetch(`${API_BASE}/api/insights/chat`, { method: "POST", headers, body: JSON.stringify({ messages }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Chat failed: ${res.status}`); }
    return res.json();
  },
  async workerChat(messages, funnel, userId) {
    const headers = await getAuthHeaders(funnel, userId);
    const res = await fetch(`${API_BASE}/api/worker/chat`, { method: "POST", headers, body: JSON.stringify({ messages }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Worker chat failed: ${res.status}`); }
    return res.json();
  },
  async adminValidateFbAccount(id, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/fb-account?id=${encodeURIComponent(id)}`, { headers });
    return res.json();
  },
  async adminCreateFunnel(body, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/funnels`, { method: "POST", headers, body: JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminGetFunnel(funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/funnel`, { headers });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminUpdateFunnel(body, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/funnel`, { method: "PATCH", headers, body: JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminResyncFunnel(since, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/funnel/resync`, { method: "POST", headers, body: JSON.stringify({ since }) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminAddEventType(body, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/event-types`, { method: "POST", headers, body: JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminAddPurchaseSource(body, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/purchase-sources`, { method: "POST", headers, body: JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminFunnelUsers(funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/funnel-users`, { headers });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminSetFunnelUser(body, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/funnel-users`, { method: "POST", headers, body: JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminInviteUser(body, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/invite-user`, { method: "POST", headers, body: JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed: ${res.status}`);
    return data;
  },
  async adminResetLink(email, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/admin/reset-link`, { method: "POST", headers, body: JSON.stringify({ email }) });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.error || `Failed: ${res.status}`);
    return body;
  },
  async getConversations(funnel, userId) {
    const headers = await getAuthHeaders(funnel, userId);
    const res = await fetch(`${API_BASE}/api/insights/conversations`, { headers });
    if (!res.ok) throw new Error(`Failed to fetch conversations: ${res.status}`);
    return res.json();
  },
  async saveConversation(id, title, messages, funnel, userId) {
    const headers = await getAuthHeaders(funnel, userId);
    const res = await fetch(`${API_BASE}/api/insights/conversations/${id}`, { method: "PUT", headers, body: JSON.stringify({ title, messages }) });
    if (!res.ok) throw new Error(`Failed to save conversation: ${res.status}`);
    return res.json();
  },
  async deleteConversation(id, funnel, userId) {
    const headers = await getAuthHeaders(funnel, userId);
    const res = await fetch(`${API_BASE}/api/insights/conversations/${id}`, { method: "DELETE", headers });
    if (!res.ok) throw new Error(`Failed to delete conversation: ${res.status}`);
    return res.json();
  },
  async clearCache() {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/cache/clear`, { method: "POST", headers });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Cache clear failed: ${res.status}`); }
    return res.json();
  },
  async finalizePastDays() {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/admin/finalize-past-days`, { method: "POST", headers, body: JSON.stringify({}) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Finalize failed: ${res.status}`); }
    return res.json();
  },
  async finalizeDate(date) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/admin/finalize-date`, { method: "POST", headers, body: JSON.stringify({ date }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Finalize failed: ${res.status}`); }
    return res.json();
  },
  async getCrmContacts(funnel, search, stage, limit, offset, salesPage, signal) {
    const headers = await getAuthHeaders(funnel);
    const qs = new URLSearchParams({ limit, offset });
    if (search) qs.set("search", search);
    if (stage) qs.set("stage", stage);
    if (salesPage) qs.set("sales_page", salesPage);
    const res = await fetch(`${API_BASE}/api/crm/contacts?${qs}`, { headers, signal });
    if (!res.ok) throw new Error(`Failed to fetch contacts: ${res.status}`);
    return res.json();
  },
  async getCrmContact(id) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/crm/contacts/${encodeURIComponent(id)}`, { headers });
    if (!res.ok) throw new Error(`Failed to fetch contact: ${res.status}`);
    return res.json();
  },
  async getCrmStats(funnel, signal) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/crm/stats`, { headers, signal });
    if (!res.ok) throw new Error(`Failed to fetch CRM stats: ${res.status}`);
    return res.json();
  },
  async getEmailReport(funnel, from, to, signal) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/crm/email-report?from=${from}&to=${to}`, { headers, signal });
    if (!res.ok) throw new Error(`Failed to fetch email report: ${res.status}`);
    return res.json();
  },
  async getEmailCheckoutPages() {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/email-checkout-pages`, { headers });
    if (!res.ok) throw new Error(`Failed: ${res.status}`);
    return res.json();
  },
  async setEmailCheckoutPages(pages) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/email-checkout-pages`, { method: "PUT", headers, body: JSON.stringify({ pages }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Failed: ${res.status}`); }
    return res.json();
  },
  async getAdReport(funnel, from, to, signal) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/reports/ads?from=${from}&to=${to}`, { headers, signal });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.error || `Failed to fetch ad report: ${res.status}`);
    return body;
  },
  async getEmailReportClicks({ page, label }, from, to) {
    const headers = await getAuthHeaders();
    const q = new URLSearchParams({ ...(page ? { page } : { label }), from: from || "", to: to || "" });
    const res = await fetch(`${API_BASE}/api/crm/email-report/clicks?${q}`, { headers });
    if (!res.ok) throw new Error(`Failed to fetch clicks: ${res.status}`);
    return res.json();
  },
};

// ─── Date Helpers (LA timezone) ──────────────────────────────────────────────
const getLADate = () => new Date().toLocaleDateString("en-US", { timeZone: "America/Los_Angeles", year: "numeric", month: "2-digit", day: "2-digit" });
const fmtDateNice = (d) => { try { const [m, dy, y] = d.split("/").map(Number); return new Date(y, m - 1, dy).toLocaleDateString("en-US", { month: "short", day: "numeric" }); } catch { return d; } };

// ─── Formula Engine ──────────────────────────────────────────────────────────
// Purchase-source columns are funnel-specific — the server's /api/me/funnels
// meta carries each funnel's configured sources. MK and COL_LABELS are rebuilt
// IN PLACE by applyFunnelColumns so every consumer (formula variables, lens
// defaults, column pickers, editors) sees the active funnel's columns.
const DEFAULT_SOURCES = [
  { column_name: "purchases_fb", source_label: "Paid Ads", display_label: "FB Purchases" },
  { column_name: "purchases_native", source_label: "Native", display_label: "Native Ads" },
  { column_name: "purchases_youtube", source_label: "Youtube", display_label: "Youtube/Organic" },
  { column_name: "purchases_aibot", source_label: "AI Bot", display_label: "AI Chat Bot" },
  { column_name: "purchases_aibot_b", source_label: "AI Bot B", display_label: "AI Chat Bot B" },
  { column_name: "purchases_postwebinar", source_label: "Post Webinar", display_label: "Post Webinar" },
  { column_name: "purchases_cpa", source_label: "CPA Traffic", display_label: "CPA Traffic Funnel" },
  { column_name: "purchases_sales_a", source_label: "Sales A", display_label: "Sales A" },
  { column_name: "purchases_sales_b", source_label: "Sales B", display_label: "Sales B" },
  { column_name: "purchases_retargeting", source_label: "Retargeting", display_label: "Retargeting" },
  { column_name: "purchases_promo", source_label: "Promo", display_label: "Promo" },
];
const DEFAULT_EVENTS = [
  { column_name: "registrations", display_label: "Registrations" },
  { column_name: "attended", display_label: "Attended" },
  { column_name: "replays", display_label: "Replays" },
  { column_name: "viewedcta", display_label: "Viewed CTA" },
  { column_name: "clickedcta", display_label: "Clicked CTA" },
];
let FUNNEL_SOURCES = DEFAULT_SOURCES;
let FUNNEL_EVENTS = DEFAULT_EVENTS;
// Watch milestones of the active funnel: [{ unit: "min"|"pct", value, column }].
// Minutes → stayed_N ("45 min"), percent of the video → watched_Npct ("Watched 25%").
const LEGACY_MILESTONES = [45, 60, 80].map(value => ({ unit: "min", value, column: `stayed_${value}` }));
const MINUTE_MILESTONE_OPTIONS = [15, 30, 45, 60, 80, 90];
const PERCENT_MILESTONE_OPTIONS = [10, 20, 25, 50, 75, 100];
const milestoneLabel = m => m.unit === "pct" ? `Watched ${m.value}%` : `${m.value} min`;
let FUNNEL_MILESTONE_LIST = LEGACY_MILESTONES;
let FUNNEL_MILESTONES = true;
const FUNNEL_META = {}; // funnel key → { label, has_fb, sources, events, webinar_milestones, milestones } from /api/me/funnels
const MK_HEAD = ["fb_spend", "fb_link_clicks", "reg_page_visits"];
const STATIC_COL_LABELS = { fb_spend: "FB Spend", fb_link_clicks: AD_LINK_CLICKS, reg_page_visits: TRACKED_VISITORS, registrations: "Registrations", attended: "Attended", replays: "Replays", viewedcta: "Viewed CTA", clickedcta: "Clicked CTA", total_purchases: "Total Purchases" };
const MK = [];
const COL_LABELS = {};
function applyFunnelColumns(meta) {
  FUNNEL_SOURCES = meta?.sources ?? DEFAULT_SOURCES;
  FUNNEL_EVENTS = meta?.events ?? DEFAULT_EVENTS;
  FUNNEL_MILESTONE_LIST = meta?.milestones ?? ((meta?.webinar_milestones ?? true) ? LEGACY_MILESTONES : []);
  FUNNEL_MILESTONES = FUNNEL_MILESTONE_LIST.length > 0;
  MK.length = 0;
  MK.push(...MK_HEAD, ...FUNNEL_EVENTS.map(e => e.column_name), "purchases", ...FUNNEL_SOURCES.map(s => s.column_name), ...FUNNEL_MILESTONE_LIST.map(m => m.column), "total_purchases");
  Object.keys(COL_LABELS).forEach(k => delete COL_LABELS[k]);
  Object.assign(
    COL_LABELS,
    STATIC_COL_LABELS,
    Object.fromEntries(FUNNEL_EVENTS.map(e => [e.column_name, e.display_label])),
    Object.fromEntries(FUNNEL_SOURCES.map(s => [s.column_name, s.display_label])),
    Object.fromEntries(FUNNEL_MILESTONE_LIST.map(m => [m.column, milestoneLabel(m)]))
  );
}
applyFunnelColumns(null);

// Summary card defaults and metric options for the configurable summary strip
const DEFAULT_SUMMARY_CARDS = [
  { label: "Total Spend", key: "fb_spend", agg: "total", format: "currency" },
  { label: AD_LINK_CLICKS, key: "fb_link_clicks", agg: "total", format: "number" },
  { label: "Registrations", key: "registrations", agg: "total", format: "number" },
  { label: "Purchases", key: "purchases", agg: "total", format: "number" },
  { label: "Total Replays", key: "replays", agg: "total", format: "number" },
];

const summaryMetricOptions = () => [
  { key: "fb_spend", label: "FB Spend", defaultFormat: "currency" },
  { key: "fb_link_clicks", label: AD_LINK_CLICKS, defaultFormat: "number" },
  { key: "reg_page_visits", label: TRACKED_VISITORS, defaultFormat: "number" },
  ...FUNNEL_EVENTS.map(e => ({ key: e.column_name, label: e.display_label, defaultFormat: "number" })),
  { key: "purchases", label: "Total Purchases", defaultFormat: "number" },
  ...FUNNEL_SOURCES.map(s => ({ key: s.column_name, label: s.display_label, defaultFormat: "number" })),
  ...FUNNEL_MILESTONE_LIST.map(m => ({ key: m.column, label: milestoneLabel(m), defaultFormat: "number" })),
  { key: "total_purchases", label: "Total Purchases (alt)", defaultFormat: "number" },
];
const evalFormula = createFormulaEvaluator(MK);
const fmtVal = (v, fmt) => v == null ? "\u2014" : fmt === "percent" ? `${v}%` : fmt === "currency" ? `$${v.toLocaleString("en-US", { minimumFractionDigits: 2 })}` : v.toLocaleString("en-US", { maximumFractionDigits: 2 });

// Fields that have no A/B dimension \u2014 FB reports spend and reg-page link clicks
// at the account/day level, so they can't be attributed to a split-test variant.
// In a single-variant view (A/B/undetected) we hide these columns and any custom
// metric that depends on them, since a per-variant value would be misleading.
// CRM contacts list page size (server paginates via limit/offset).
const CRM_PAGE = 100;
const UNSPLITTABLE_FIELDS = ["fb_spend", "fb_link_clicks"];
const formulaUsesUnsplittable = (formula) =>
  UNSPLITTABLE_FIELDS.some(k => new RegExp(`\\b${k}\\b`, "i").test(formula || ""));

// Evaluate all custom metrics for a row in dependency order (topo-sort)
const evalAllCustoms = (customs, row) => {
  const ctx = {};
  // Build a name->formula+format map
  const byName = {};
  customs.forEach(cm => { byName[cm.name.toLowerCase()] = cm; });
  // Topo-sort: detect which customs reference other customs
  const resolved = new Set();
  const visiting = new Set();
  const order = [];
  const visit = (cm) => {
    const key = cm.name.toLowerCase();
    if (resolved.has(key)) return true;
    if (visiting.has(key)) return false; // circular
    visiting.add(key);
    // Check if this formula references other custom metric names
    for (const other of customs) {
      if (other.name === cm.name) continue;
      if (formulaReferences(cm.formula, other.name)) {
        if (!visit(other)) return false; // circular dep
      }
    }
    visiting.delete(key);
    resolved.add(key);
    order.push(cm);
    return true;
  };
  customs.forEach(cm => visit(cm));
  // Evaluate in order
  for (const cm of order) {
    ctx[cm.name] = evalFormula(cm.formula, row, ctx);
  }
  return ctx;
};

const I = ({ d, size = 16, stroke = "currentColor", sw = 1.8 }) => (<svg aria-hidden="true" focusable="false" width={size} height={size} viewBox="0 0 24 24" fill="none" stroke={stroke} strokeWidth={sw} strokeLinecap="round" strokeLinejoin="round"><path d={d} /></svg>);
const ConversationLoading = () => (
  <div className="brand-wait conversation-loading" role="status">
    <img width="38" height="28" src={brandSymbol} alt="" />
    <span>Loading conversation…</span>
    <span className="brand-wait-track" aria-hidden="true" />
  </div>
);
const mono = "'Geist Mono',ui-monospace,SFMono-Regular,Menlo,monospace";
const unavailableMetric = (
  <span className="unavailable-metric" title="Data unavailable for this day">
    <span aria-hidden="true">—</span><span className="sr-only">Data unavailable for this day</span>
  </span>
);
const getSummaryRowValue = (card, row, customs) => {
  if (String(card.key).startsWith("cm:")) {
    const metric = customs.find(custom => `cm:${custom.id}` === card.key);
    if (!metric) return null;
    return evalAllCustoms(customs, row)[metric.name] ?? null;
  }
  return row[card.key] == null ? null : Number(row[card.key]);
};

function useIsMobile(bp = 768) {
  const [m, setM] = useState(() => typeof window !== 'undefined' && window.innerWidth <= bp);
  useEffect(() => {
    const mq = window.matchMedia(`(max-width: ${bp}px)`);
    const h = (e) => setM(e.matches);
    setM(mq.matches);
    mq.addEventListener('change', h);
    return () => mq.removeEventListener('change', h);
  }, [bp]);
  return m;
}





function initialPage() {
  const requested = new URLSearchParams(location.search).get("view");
  if (requested === "insights") return "chat";
  return pageName(requested) && !["entry", "custom"].includes(requested) ? requested : "dash";
}
function initialComparisonMode(page, fallback) {
  return initialPage() === page && new URLSearchParams(location.search).get("compare") === "variants" ? "variants" : fallback;
}
function initialOverviewVariants() {
  if (initialPage() !== "dash") return [];
  const ids = new URLSearchParams(location.search).get("arms")?.split(",") ?? [];
  return [...new Set(ids.filter(id => ["A", "B", "C", "undetected"].includes(id)))].slice(0, 2);
}
function fromIsoDay(iso) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(iso || "")) return null;
  const [year, month, day] = iso.split("-").map(Number);
  const time = Date.UTC(year, month - 1, day);
  return new Date(time).toISOString().slice(0, 10) === iso ? time : null;
}

function pickerDay(time) {
  const day = new Date(time);
  return new Date(day.getUTCFullYear(), day.getUTCMonth(), day.getUTCDate(), 12);
}

function initialDay() {
  const time = fromIsoDay(new URLSearchParams(location.search).get("day"));
  return time === null ? null : dayKey(time);
}

function initialOverviewScope() {
  const query = new URLSearchParams(location.search);
  const filter = query.get("period");
  if (["7", "30", "month", "mtd", "qtd", "ytd"].includes(filter)) return { filter };
  if (filter === "custom") {
    const start = fromIsoDay(query.get("from")), end = fromIsoDay(query.get("to"));
    if (start !== null && end !== null && start <= end && end <= dayTime(getLADate())) {
      return { filter, range: [pickerDay(start), pickerDay(end)] };
    }
  }
  return { filter: "day" };
}

export default function App() {
  const isMobile = useIsMobile();
  const [quickInsightsOpen, setQuickInsightsOpen] = useState(false);
  const mainRef = useRef(null);
  const accountMenuRef = useRef(null);
  const quickChatTriggerRef = useRef(null);
  const [selectedDay, setSelectedDay] = useState(initialDay);
  const [briefMode, setBriefMode] = useState(() => initialComparisonMode("dash", "overview"));
  const [overviewScope, setOverviewScope] = useState(initialOverviewScope);
  const overviewFilter = overviewScope.filter;
  const [leadingMetric, setLeadingMetric] = useState(null);
  const [analysisMetricKey, setAnalysisMetricKey] = useState(null);
  const archivePosition = useRef({});
  const [dataError, setDataError] = useState(false);
  const [session, setSession] = useState(null);
  const [userRole, setUserRole] = useState(null);
  const roleRequestRef = useRef(0);
  const [activeFunnel, setActiveFunnelState] = useState(() => getActiveFunnel());
  const [allowedFunnels, setAllowedFunnels] = useState([activeFunnel]);
  const [selectedVariants, setSelectedVariants] = useState(initialOverviewVariants);
  const variantFilter = selectedVariants.length === 1 ? selectedVariants[0] : "all";
  const setVariantFilter = id => setSelectedVariants(id === "all" ? [] : [id]);
  function toggleOverviewVariant(id) {
    setSelectedVariants(current => {
      if (id === "all") return [];
      if (current.includes(id)) return current.filter(variant => variant !== id);
      return [...current.slice(-1), id];
    });
  }
  const [abTestStart, setAbTestStartState] = useState(null); // ISO string or null — variants only count from here
  const [regMapOpen, setRegMapOpen] = useState(false); // reg-page → variant map editor (admin)
  const [authLoading, setAuthLoading] = useState(true);
  const [authEmail, setAuthEmail] = useState("");
  const [authPass, setAuthPass] = useState("");
  const [authError, setAuthError] = useState("");
  const [authSubmitting, setAuthSubmitting] = useState(false);
  // Password-recovery flow: arriving via a reset link must show a set-new-password
  // screen before the dashboard — otherwise the person never gets to choose one.
  const [recoveryMode, setRecoveryMode] = useState(LANDED_FROM_RECOVERY);
  const tour = useWhatsNewTour(supabase.auth, recoveryMode ? null : session?.user);
  const [authNotice, setAuthNotice] = useState(AUTH_LINK_ERROR_MSG);
  const [newPass, setNewPass] = useState("");
  const [newPass2, setNewPass2] = useState("");
  const [pwError, setPwError] = useState("");
  const [pwSubmitting, setPwSubmitting] = useState(false);
  const [forgotOpen, setForgotOpen] = useState(false);
  const [resetLinkOpen, setResetLinkOpen] = useState(false);
  const [newFunnelOpen, setNewFunnelOpen] = useState(false);
  const [manageColsOpen, setManageColsOpen] = useState(false);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [accessOpen, setAccessOpen] = useState(false);
  const [metrics, setMetrics] = useState([]);
  const [customs, setCustoms] = useState([]);
  const [loading, setLoading] = useState(true);
  const [view, setView] = useState(initialPage);
  const previousView = useRef(view);
  const [reportScope, setReportScope] = useState(null);
  const [analysisMode, setAnalysisMode] = useState(() => initialComparisonMode("analysis", "trends"));
  const [analysisQuickPair, setAnalysisQuickPair] = useState(null);
  useEffect(() => {
    if (view !== "analysis" || analysisMode !== "variants") setAnalysisQuickPair(null);
  }, [view, analysisMode]);
  const [toast, setToast] = useState(null);
  const [editCM, setEditCM] = useState(null);
  const [delConfirm, setDelConfirm] = useState(null);
  const [delCM, setDelCM] = useState(null);
  const [editRow, setEditRow] = useState(null);
  const [activityResult, setActivityResult] = useState(null);
  const [evFilter, setEvFilter] = useState("");
  const activityConfig = FUNNEL_META[activeFunnel];
  const eventTypes = new Map((activityConfig?.events || DEFAULT_EVENTS).map(event => [event.column_name, event.display_label]));
  eventTypes.set("purchases", "Purchases");
  const activityMilestones = activityConfig?.milestones ?? ((activityConfig?.webinar_milestones ?? true) ? LEGACY_MILESTONES : []);
  if (activityMilestones.some(m => m.unit === "min")) eventTypes.set("stayeduntil", "Webinar milestones");
  if (activityMilestones.some(m => m.unit === "pct")) eventTypes.set("watched", "Video watched");
  const activityFilter = eventTypes.has(evFilter) ? evFilter : "";
  const currentActivity = activityResult?.funnel === activeFunnel && activityResult.type === activityFilter ? activityResult : null;
  const events = currentActivity?.rows || [];
  const reportDetailRequest = useRef(0);
  useEffect(() => {
    if (evFilter !== activityFilter) setEvFilter(activityFilter);
  }, [evFilter, activityFilter]);
  useEffect(() => {
    setActivityResult(null);
    if (!session || authLoading || view !== "events") return;
    const controller = new AbortController();
    api.getEvents(activeFunnel, activityFilter, controller.signal).then(response => {
      if (!controller.signal.aborted) setActivityResult({ funnel: activeFunnel, type: activityFilter, rows: response.data || [] });
    }).catch(() => {
      if (!controller.signal.aborted) setActivityResult({ funnel: activeFunnel, type: activityFilter, error: "Activity could not be loaded." });
    });
    return () => controller.abort();
  }, [session?.user?.id, authLoading, view, activeFunnel, activityFilter]);
  // CRM (people spine: tracking_contacts ⋈ events by email)
  const [crmContacts, setCrmContacts] = useState([]);
  const [crmStats, setCrmStats] = useState(null);
  const [crmTotal, setCrmTotal] = useState(null);
  const [crmOffset, setCrmOffset] = useState(0);
  const [crmSearch, setCrmSearch] = useState("");
  const [crmStage, setCrmStage] = useState("");
  const [crmSalesPage, setCrmSalesPage] = useState("");   // sales-page filter (label) or ""
  const [salesPages, setSalesPages] = useState(null);     // { map, isDefault, default } or null
  const [salesEditorOpen, setSalesEditorOpen] = useState(false);
  const [checkoutEditorOpen, setCheckoutEditorOpen] = useState(false);
  const [crmLoading, setCrmLoading] = useState(true);
  const [crmError, setCrmError] = useState("");
  const [crmRevision, setCrmRevision] = useState(0);
  const [crmContact, setCrmContact] = useState(null);
  const [crmContactTab, setCrmContactTab] = useState("journey");
  const [emailReport, setEmailReport] = useState(null);
  const [adReport, setAdReport] = useState(null);
  const [adReportLoading, setAdReportLoading] = useState(false);
  const [adReportError, setAdReportError] = useState("");
  const [adReportRevision, setAdReportRevision] = useState(0);
  const [emailReportLoading, setEmailReportLoading] = useState(true);
  const [emailReportError, setEmailReportError] = useState("");
  const [emailReportRevision, setEmailReportRevision] = useState(0);
  const [emailDrill, setEmailDrill] = useState(null);        // { source, ...clicks } or null
  const [emailDrillLoading, setEmailDrillLoading] = useState(false);
  const [lenses, setLenses] = useState([]);
  const [lensesLoaded, setLensesLoaded] = useState(false);
  const [activeLensId, setActiveLensId] = useState("default-all");
  const [lensEditing, setLensEditing] = useState(null); // null | { id?, name, metrics }
  const [preferencesByScope, setPreferencesByScope] = useState({});
  const [overviewEditorScope, setOverviewEditorScope] = useState(null);
  const [summaryEditorScope, setSummaryEditorScope] = useState(null);
  const preferenceSaveVersions = useRef(new Map());
  const preferenceWrites = useRef(new Map());
  const preferenceScope = JSON.stringify([session?.user?.id, activeFunnel]);
  const userPreferences = preferencesByScope[preferenceScope] ?? {};
  const summaryCards = userPreferences.summary_cards ?? DEFAULT_SUMMARY_CARDS;
  const activeLens = (() => {
    const found = lenses.find(l => l.id === activeLensId);
    if (found) return found;
    // Until lenses load, show NO metric columns rather than all of MK — otherwise
    // columns the active lens hides (e.g. stayed_45/60/80) flash in, then vanish.
    if (!lensesLoaded) return { id: activeLensId, name: "All Metrics", metrics: [] };
    return lenses[0] || { id: "default-all", name: "All Metrics", metrics: MK };
  })();
  const isColVisible = (col) => activeLens.metrics.includes(col);

  // In a single-variant view, spend and reg-page clicks (and any custom metric
  // built on them) have no A/B breakdown, so we drop them from the table/cards.
  const splitOn = !!FUNNEL_META[activeFunnel]?.split_test;
  useEffect(() => {
    if (!authLoading && !splitOn) setSelectedVariants(current => current.length ? [] : current);
  }, [activeFunnel, authLoading, splitOn]);
  const comparingVariants = splitOn && analysisMode === "variants";
  const inVariantView = variantFilter !== "all";
  // Exception: days where campaigns are mapped to variants carry that variant's own
  // spend (a variant row's fb_spend is null on every other day — e.g. while one
  // campaign fed both pages). Table columns show when any day has it ("—" on days
  // without, plus a divider row where it starts). Spend-based cards are computed
  // over the split days only and say so, so a total never mixes split and unsplit days.
  const noVariantSpend = (row) => inVariantView && row.fb_spend == null;
  const cardUsesSpend = (card) => String(card.key).startsWith("cm:")
    ? formulaUsesUnsplittable(customs.find(c => `cm:${c.id}` === card.key)?.formula)
    : UNSPLITTABLE_FIELDS.includes(card.key);
  // Rows a summary card is computed over.
  const cardRows = (card) => inVariantView && cardUsesSpend(card) ? effectiveRows.filter(r => r.fb_spend != null) : effectiveRows;
  const isHiddenInVariant = (col) => {
    if (!inVariantView || tableRows.some(r => r.fb_spend != null)) return false;
    if (col.type === "base") return UNSPLITTABLE_FIELDS.includes(col.key);
    if (col.type === "custom") return formulaUsesUnsplittable(col.cm?.formula);
    return false;
  };
  const cardHiddenInVariant = (card) => inVariantView && cardUsesSpend(card) && cardRows(card).length === 0;

  // ─── Column ordering ────────────────────────────────────────────
  const colOrder = userPreferences.col_order ?? null;
  const [colEditorOpen, setColEditorOpen] = useState(false);
  // Row selection: clicking rows scopes the summary cards to those rows.
  // Set semantics — non-contiguous selections aggregate only the picked days.
  const [selectedDates, setSelectedDates] = useState(() => new Set());
  // Anchor for shift-click range selection (last clicked row's date).
  const selectionAnchorRef = useRef(null);

  // Build the ordered list of column descriptors
  const buildColList = useCallback(() => {
    const baseCols = MK.filter(k => COL_LABELS[k]).map(k => ({ key: k, label: COL_LABELS[k], type: "base" }));
    const customCols = customs.map(cm => ({ key: `cm:${cm.id}`, label: cm.name, type: "custom", cm }));
    const all = [...baseCols, ...customCols];
    if (!colOrder) return all;
    // Sort by saved order, putting unknowns at the end
    const orderMap = {};
    colOrder.forEach((k, i) => { orderMap[k] = i; });
    const ordered = [...all].sort((a, b) => {
      const ai = orderMap[a.key] !== undefined ? orderMap[a.key] : 9999;
      const bi = orderMap[b.key] !== undefined ? orderMap[b.key] : 9999;
      return ai - bi;
    });
    return ordered;
  }, [customs, colOrder]);

  const orderedCols = buildColList();

  const saveColOrder = keys => saveUserPreference("col_order", keys);
  const lensRequestRef = useRef(null);
  const fetchLenses = async () => {
    const request = Symbol();
    lensRequestRef.current = request;
    try {
      const headers = await getAuthHeaders();
      const res = await fetch(`${API_BASE}/api/lenses`, { headers });
      const data = await res.json();
      if (lensRequestRef.current === request && res.ok) setLenses(data.data || []);
    } catch { /* Keep the current lenses on a failed refresh. */ }
    finally { if (lensRequestRef.current === request) setLensesLoaded(true); }
  };
  const saveLens = async (lens) => {
    try {
      const headers = await getAuthHeaders();
      const response = await fetch(API_BASE + "/api/lenses" + (lens.id ? "/" + encodeURIComponent(lens.id) : ""), {
        method: lens.id ? "PUT" : "POST", headers, body: JSON.stringify({ name: lens.name, metrics: lens.metrics })
      });
      if (!response.ok) throw new Error((await response.json()).error || "Could not save lens.");
      await fetchLenses();
      setLensEditing(null);
      flash(lens.id ? "Lens updated" : "Lens created");
    } catch (e) { flash(e.message, "err"); }
  };
  const deleteLens = async (id) => {
    try {
      const headers = await getAuthHeaders();
      const response = await fetch(`${API_BASE}/api/lenses/${id}`, { method: "DELETE", headers });
      if (!response.ok) throw new Error((await response.json()).error || "Could not delete lens.");
      if (activeLensId === id) setActiveLensId("default-all");
      await fetchLenses();
      flash("Lens deleted");
    } catch (e) { flash(e.message, "err"); }
  };
  const setDefaultLens = async (id) => {
    try {
      await saveUserPreference("default_lens_id", id);
      flash("Default lens set");
    } catch (error) { flash(error.message, "err"); }
  };
  useEffect(() => {
    if (view === previousView.current) return;
    previousView.current = view;
    setQuickInsightsOpen(false);
    mainRef.current?.focus({ preventScroll: true });
    window.scrollTo(0, 0);
  }, [view]);
  const tt = useRef(null);

  const flash = useCallback((msg, type = "ok") => { if (tt.current) clearTimeout(tt.current); setToast({ msg, type }); tt.current = setTimeout(() => setToast(null), 3000); }, []);

  const dataRequestRef = useRef(null);
  const historyPages = useRef(null);
  const loadData = useCallback(async (poll = false) => {
    if (poll && dataRequestRef.current) return;
    const request = Symbol();
    dataRequestRef.current = request;
    try {
      const pageSize = 400;
      const [mRes, cRes] = await Promise.all([api.getMetrics(pageSize, 0), api.getCustomMetrics()]);
      if (dataRequestRef.current !== request) return;
      const recent = mRes.data || [];
      const total = mRes.total ?? recent.length;
      const boundary = recent.at(-1)?.date;
      let older = [];
      if (poll && historyPages.current?.boundary === boundary && historyPages.current?.total === total) {
        older = historyPages.current.older;
      } else {
        for (let offset = recent.length; offset < total;) {
          const next = await api.getMetrics(pageSize, offset);
          if (dataRequestRef.current !== request) return;
          if (!next.data?.length) break;
          older.push(...next.data);
          offset += next.data.length;
        }
      }
      // A new day can arrive between page reads. Deduplicate and refresh the tail
      // on the next poll if the resulting snapshot has fewer distinct dates.
      const allDays = new Map([...recent, ...older].map(row => [row.date, row]));
      historyPages.current = allDays.size === total ? { boundary, total, older } : null;
      setDataError(false);
      setMetrics([...allDays.values()]);
      setCustoms(cRes.data || []);
    } catch (e) {
      if (dataRequestRef.current !== request) return;
      setDataError(true);
      console.error("Load error:", e);
      flash("Failed to load data", "err");
    } finally {
      if (dataRequestRef.current === request) {
        dataRequestRef.current = null;
        setLoading(false);
      }
    }
  }, [flash]);

  // ─── Auth ───────────────────────────────────────────────────────────────────
  useEffect(() => {
    supabase.auth.getSession().then(({ data: { session: s } }) => {
      setSession(s);
      if (s) fetchRole(s.access_token, s.user.id);
      else setAuthLoading(false);
    });
    const { data: { subscription } } = supabase.auth.onAuthStateChange((_event, s) => {
      if (_event === "PASSWORD_RECOVERY") setRecoveryMode(true);
      setSession(s);
      if (s) fetchRole(s.access_token, s.user.id);
      else { roleRequestRef.current += 1; setOverviewEditorScope(null); setSummaryEditorScope(null); setUserRole(null); setAuthLoading(false); }
    });
    return () => subscription.unsubscribe();
  }, []);

  const fetchRole = async (token, userId = session?.user?.id) => {
    const request = ++roleRequestRef.current;
    const superseded = () => request !== roleRequestRef.current;
    try {
      // ── Step 1: Discover allowed funnels ────────────────────────────
      // /api/me/funnels does NOT enforce funnel access (it's the bootstrap
      // endpoint). We must hit this FIRST so we know which funnel to send
      // on subsequent authenticated requests — otherwise a stale localStorage
      // funnel value can lock the user out of their own dashboard.
      let allowed = ["analytics"];
      try {
        const fr = await fetch(`${API_BASE}/api/me/funnels`, {
          headers: { Authorization: `Bearer ${token}` },
        });
        if (fr.ok) {
          const fd = await fr.json();
          if (Array.isArray(fd.funnels) && fd.funnels.length > 0) allowed = fd.funnels;
          if (Array.isArray(fd.meta)) for (const m of fd.meta) FUNNEL_META[m.key] = m;
        }
      } catch { /* fall back to analytics */ }
      if (superseded()) return;
      setAllowedFunnels(allowed);

      // Snap activeFunnel to a valid one before any other authenticated call
      let active = getActiveFunnel();
      if (!allowed.includes(active)) {
        active = allowed[0];
        setActiveFunnelLS(active);
        setActiveFunnelState(active);
      }
      applyFunnelColumns(FUNNEL_META[active]);
      const defaultCards = DEFAULT_SUMMARY_CARDS.filter(card => MK.includes(card.key));
      if (!defaultCards.some(card => FUNNEL_EVENTS.some(event => event.column_name === card.key))) {
        defaultCards.splice(2, 0, ...FUNNEL_EVENTS.slice(0, 2).map(event => ({
          key: event.column_name, label: event.display_label, agg: "total", format: "number"
        })));
      }


      // ── Step 2: Now safely call /api/me with a valid funnel ─────────
      const prefScope = JSON.stringify([userId, active]);
      const versionsAtRead = preferenceSaveVersions.current.get(prefScope);
      const res = await fetch(`${API_BASE}/api/me`, {
        cache: "no-store",
        headers: { Authorization: `Bearer ${token}`, "X-Funnel": active },
      });
      if (superseded()) return;
      if (res.ok) {
        const data = await res.json();
        if (superseded()) return;
        setUserRole(data.role || "viewer");
        const loaded = { ...data.preferences };
        if (!Array.isArray(loaded.col_order)) loaded.col_order = data.default_col_order ?? null;
        loaded.summary_cards = Array.isArray(loaded.summary_cards)
          ? loaded.summary_cards.filter(card => typeof card?.key === "string").map(card => ({ ...card, label: trafficMetricLabel(card.key, card.label) }))
          : defaultCards;
        setPreferencesByScope(previous => {
          const next = { ...loaded };
          // An auth refresh can return an older snapshot after a successful save.
          for (const [key, version] of Object.entries(preferenceSaveVersions.current.get(prefScope) || {})) {
            if (version !== versionsAtRead?.[key]) next[key] = previous[prefScope]?.[key];
          }
          return { ...previous, [prefScope]: next };
        });
        if (data.preferences?.default_lens_id) setActiveLensId(data.preferences.default_lens_id);
      } else {
        setUserRole("viewer");
      }
    } catch {
      if (superseded()) return;
      setUserRole("viewer");
    }
    setAuthLoading(false);
  };

  // Switch the active funnel: persist, update state, and refetch everything.
  const switchFunnel = useCallback((f) => {
    if (f === activeFunnel) return;
    if (!allowedFunnels.includes(f)) return;
    roleRequestRef.current += 1;
    dataRequestRef.current = null;
    historyPages.current = null;
    lensRequestRef.current = null;
    setLoading(true);
    setMetrics([]);
    setCustoms([]);
    setLenses([]);
    setLensesLoaded(false);
    setActiveLensId("default-all");
    setQuickInsightsOpen(false);
    setAbTestStartState(null);
    setUserRole(null);
    reportDetailRequest.current += 1;
    setCrmContact(null);
    setEmailDrill(null);
    setSalesEditorOpen(false);
    setCrmContacts([]);
    setCrmStats(null);
    setCrmTotal(null);
    setCrmOffset(0);
    setCrmSalesPage("");
    setSalesPages(null);
    setEmailReport(null);
    applyFunnelColumns(FUNNEL_META[f]);
    setActiveFunnelLS(f);
    setActiveFunnelState(f);
    setBriefMode("overview");
    setSelectedDay(null);
    setOverviewScope({ filter: "day" });
    setLeadingMetric(null);
    setAnalysisMetricKey(null);
    archivePosition.current = {};
    setAuthLoading(true);
    setSummaryEditorScope(null);
    setOverviewEditorScope(null);
  }, [activeFunnel, allowedFunnels]);

  const isAdmin = userRole === "admin";
  const variantPreference = useVariantDefaults({
    funnel: activeFunnel, userId: session?.user?.id, enabled: splitOn && !authLoading && !recoveryMode,
    isAdmin, getHeaders: getAuthHeaders, onSaved: () => flash("Workspace defaults saved."),
  });
  useEffect(() => {
    if (userRole === "viewer" && ["entry", "custom", "custom-list", "query", "worker"].includes(view)) setView("dash");
  }, [userRole, view]);

  // Debounce searches, and discard the previous workspace or filter's request.
  useEffect(() => {
    if (!session || authLoading || view !== "crm") return;
    const controller = new AbortController();
    setCrmLoading(true);
    setCrmError("");
    setCrmTotal(null);
    const timer = setTimeout(async () => {
      try {
        const result = await api.getCrmContacts(activeFunnel, crmSearch, crmStage, CRM_PAGE, crmOffset, crmSalesPage, controller.signal);
        if (controller.signal.aborted) return;
        setCrmContacts(result.data || []);
        setCrmTotal(result.total || 0);
      } catch {
        if (!controller.signal.aborted) { setCrmContacts([]); setCrmError("People could not be loaded for this workspace."); }
      } finally {
        if (!controller.signal.aborted) setCrmLoading(false);
      }
    }, 250);
    return () => { clearTimeout(timer); controller.abort(); };
  }, [session?.user?.id, authLoading, view, activeFunnel, crmSearch, crmStage, crmOffset, crmSalesPage, crmRevision]);

  useEffect(() => {
    if (!session || authLoading || view !== "crm") return;
    const controller = new AbortController();
    api.getCrmStats(activeFunnel, controller.signal).then(stats => {
      if (!controller.signal.aborted) setCrmStats(stats);
    }).catch(() => { if (!controller.signal.aborted) setCrmStats(null); });
    return () => controller.abort();
  }, [session?.user?.id, authLoading, view, activeFunnel, crmRevision]);
  useEffect(() => {
    if (!session || authLoading || view !== "crm" || salesPages) return;
    const controller = new AbortController();
    api.getSalesPages(activeFunnel, controller.signal).then(pages => {
      if (!controller.signal.aborted) setSalesPages(pages);
    }).catch(() => {});
    return () => controller.abort();
  }, [session?.user?.id, authLoading, view, activeFunnel, salesPages]);
  useEffect(() => { setCrmOffset(0); }, [crmSearch, crmStage, crmSalesPage]);
  const openCrmContact = async (row) => {
    const request = ++reportDetailRequest.current;
    try {
      const data = await api.getCrmContact(row.contact_id || row.email);
      if (request !== reportDetailRequest.current) return;
      setCrmContactTab("journey");
      setCrmContact(data);
    } catch (e) { if (request === reportDetailRequest.current) flash(e.message, "err"); }
  };
  const closeEmailDrill = () => {
    reportDetailRequest.current += 1;
    setEmailDrill(null);
  };
  // target = { page | label, title, clicks, people, buyers } from a report row.
  const openEmailDrill = async (target) => {
    const request = ++reportDetailRequest.current;
    setEmailDrillLoading(true);
    setEmailDrill({ ...target, clicks: [] });
    try {
      const result = await api.getEmailReportClicks(target, emailReport?.from, emailReport?.to);
      // The list stops at 500 clicks; the header shows the row's full totals.
      if (request === reportDetailRequest.current) setEmailDrill({ ...result, title: target.title,
        total_clicks: target.clicks ?? result.total_clicks, people: target.people ?? result.people, buyers: target.buyers ?? result.buyers });
    } catch (e) {
      if (request === reportDetailRequest.current) { flash(e.message, "err"); setEmailDrill(null); }
    } finally {
      if (request === reportDetailRequest.current) setEmailDrillLoading(false);
    }
  };

  const handleLogin = async (e) => {
    e.preventDefault();
    setAuthError("");
    setAuthSubmitting(true);
    try {
      const { error } = await supabase.auth.signInWithPassword({ email: authEmail, password: authPass });
      if (error) setAuthError(error.message);
    } finally {
      setAuthSubmitting(false);
    }
  };

  const handleLogout = async () => {
    await supabase.auth.signOut();
    setSession(null);
    setUserRole(null);
  };

  const handleSetPassword = async (e) => {
    e.preventDefault();
    setPwError("");
    if (newPass.length < 8) { setPwError("Use at least 8 characters."); return; }
    if (newPass !== newPass2) { setPwError("Passwords don't match."); return; }
    setPwSubmitting(true);
    try {
      const { error } = await supabase.auth.updateUser({ password: newPass });
      if (error) setPwError(error.message);
      else {
        setRecoveryMode(false);
        setNewPass(""); setNewPass2("");
        flash(LANDED_FROM_INVITE ? "Welcome — you're signed in" : "Password updated — you're signed in");
      }
    } finally {
      setPwSubmitting(false);
    }
  };

  useEffect(() => {
    if (!session?.user?.id || authLoading || recoveryMode) return;
    loadData();
    fetchLenses();
  }, [session?.user?.id, activeFunnel, authLoading, recoveryMode, loadData]);
  useEffect(() => {
    if (!session || authLoading || recoveryMode) return;
    const timer = setInterval(() => loadData(true), 30000);
    return () => clearInterval(timer);
  }, [session?.user?.id, authLoading, recoveryMode, loadData]);
  // A/B test start cutoff (per funnel) — refetch on mount + funnel switch.
  useEffect(() => {
    let cancelled = false;
    api.getAbTestStart().then(r => { if (!cancelled) setAbTestStartState(r.start || null); }).catch(() => {});
    return () => { cancelled = true; };
  }, [activeFunnel]);
  const startAbTestNow = async () => {
    if (!window.confirm("Start the A/B test now?\n\nVariant data collected before this moment (your test traffic) will be excluded from the A/B reports — totals are unaffected. You can change or clear this anytime.")) return;
    try { const r = await api.setAbTestStart({ now: true }); setAbTestStartState(r.start || null); await loadData(); flash("A/B test now counts from now"); }
    catch (e) { flash(e.message, "err"); }
  };
  const clearAbTest = async () => {
    try { const r = await api.setAbTestStart({ start: null }); setAbTestStartState(r.start || null); await loadData(); flash("Cleared — counting all variant data"); }
    catch (e) { flash(e.message, "err"); }
  };
  // Admin: link a sale/event (alias email) to its real registrant so it counts in the
  // correct variant. Recomputes the dashboard afterward.
  const linkSaleToRegistrant = async (aliasEmail, canonicalEmail) => {
    try {
      const r = await api.linkIdentity({ alias_email: aliasEmail, canonical_email: canonicalEmail });
      flash(`Linked ${aliasEmail} → ${canonicalEmail}${r.variant ? ` · counts as variant ${r.variant}` : " (registrant has no variant yet)"}`);
      loadData();
      if (view === "crm") setCrmRevision(value => value + 1);
    } catch (e) { flash(e.message, "err"); }
  };

  // When the active funnel changes (post-mount), refetch role + data + lenses.
  // The initial fetches above already run on mount with the persisted funnel.
  const previousFunnel = useRef(activeFunnel);
  useEffect(() => {
    if (previousFunnel.current === activeFunnel) return;
    previousFunnel.current = activeFunnel;
    setReportScope(null);
    setVariantFilter("all");
    setAnalysisMode("trends");
    if (session?.access_token) fetchRole(session.access_token);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeFunnel]);

  const refreshWebhook = useCallback(async () => {
    flash("Refreshing spend data…", "ok");
    try {
      const res = await fetch(`${API_BASE}/api/refresh`, { method: "POST", headers: getFunnelHeaders() });
      const body = await res.json().catch(() => ({}));
      if (!res.ok) {
        const msg = body.error || body.message || JSON.stringify(body);
        flash(msg, "err");
        return;
      }
      await loadData();
      flash(body.message || "Spend data refreshed", "ok");
    } catch (e) {
      flash(e.message || "Refresh failed", "err");
    }
  }, [loadData, flash]);

  const clearCache = useCallback(async () => {
    flash("Clearing server cache…", "ok");
    try {
      const body = await api.clearCache();
      await loadData();
      flash(body.message || "Cache cleared", "ok");
    } catch (e) {
      flash(e.message || "Cache clear failed", "err");
    }
  }, [loadData, flash]);

  const [finalizing, setFinalizing] = useState(false);
  const finalizePastDays = useCallback(async () => {
    if (finalizing) return;
    if (!window.confirm("Finalize all past days? This freezes their values from the events table. Safe to run multiple times — already-finalized days are skipped.")) return;
    setFinalizing(true);
    flash("Finalizing past days…", "ok");
    try {
      const body = await api.finalizePastDays();
      await loadData();
      const msg = body.total === 0
        ? "All past days are already finalized."
        : `Finalized ${body.finalized}/${body.total} past day${body.total === 1 ? "" : "s"}.`;
      flash(msg, "ok");
    } catch (e) {
      flash(e.message || "Finalize failed", "err");
    } finally {
      setFinalizing(false);
    }
  }, [finalizing, loadData, flash]);

  const finalizeDay = useCallback(async (dateRaw) => {
    const iso = dateRaw.includes('/') ? dateRaw.replace(/(\d{2})\/(\d{2})\/(\d{4})/, '$3-$1-$2') : dateRaw;
    if (!window.confirm(`Refinalize ${iso}? Recomputes deduped values from events and overwrites the canonical columns.`)) return;
    flash(`Finalizing ${iso}…`, "ok");
    try {
      const body = await api.finalizeDate(iso);
      await loadData();
      const fields = body.written ? Object.keys(body.written).length : 0;
      flash(fields > 0 ? `Finalized ${iso} (${fields} field${fields === 1 ? "" : "s"} updated)` : `Finalized ${iso} (no events found)`, "ok");
    } catch (e) {
      flash(e.message || "Finalize failed", "err");
    }
  }, [flash, loadData]);

  const recalcSpend = useCallback(async (dateRaw) => {
    const iso = dateRaw.includes('/') ? dateRaw.replace(/(\d{2})\/(\d{2})\/(\d{4})/, '$3-$1-$2') : dateRaw;
    flash(`Recalculating spend for ${iso}…`, "ok");
    try {
      const res = await fetch(`${API_BASE}/api/refresh-date`, { method: "POST", headers: await getAuthHeaders(), body: JSON.stringify({ date: iso }) });
      const body = await res.json().catch(() => ({}));
      if (!res.ok) { flash(body.error || "Recalculation failed", "err"); return; }
      await loadData();
      flash(body.message || "Spend updated", "ok");
    } catch (e) { flash(e.message || "Recalculation failed", "err"); }
  }, [loadData, flash]);

  const submitEntry = useCallback(async (entry) => {
    try {
      if (editRow) { await api.updateMetric(entry.date, entry); }
      else { await api.upsertMetric(entry); }
      await loadData();
      flash(editRow ? "Entry updated" : "Entry added");
      setView("dash"); setEditRow(null);
    } catch (e) { flash(e.message, "err"); }
  }, [editRow, loadData, flash]);

  const deleteEntry = useCallback(async (date) => {
    try { await api.deleteMetric(date); await loadData(); flash("Entry deleted"); setDelConfirm(null); }
    catch (e) { flash(e.message, "err"); }
  }, [loadData, flash]);

  const saveCM = useCallback(async (cm) => {
    try { await api.saveCustomMetric(cm); await loadData(); flash(cm.id ? "Metric updated" : "Custom metric created"); setView("dash"); setEditCM(null); }
    catch (e) { flash(e.message, "err"); }
  }, [loadData, flash]);

  const deleteCM = useCallback(async (id) => {
    try { await api.deleteCustomMetric(id); await loadData(); flash("Custom metric deleted"); setDelCM(null); }
    catch (e) { flash(e.message, "err"); }
  }, [loadData, flash]);

  // The expanded daily records already contain the attributed counts. Overview
  // can combine two arms for its event and record totals. Its cards and chart
  // read each original bucket independently, including formula operands.
  const viewMetrics = useMemo(() => projectVariantRows(metrics, variantFilter === "all" ? [] : [variantFilter], MK),
    [metrics, variantFilter, activeFunnel, FUNNEL_EVENTS, FUNNEL_SOURCES, FUNNEL_MILESTONE_LIST]);
  const overviewRows = useMemo(() => view === "dash" && splitOn && selectedVariants.length === 2
    ? projectVariantRows(metrics, selectedVariants, MK) : viewMetrics,
    [view, splitOn, selectedVariants, metrics, viewMetrics, activeFunnel, FUNNEL_EVENTS, FUNNEL_SOURCES, FUNNEL_MILESTONE_LIST]);

  const today = getLADate();
  const todayTime = dayTime(today);
  const firstDay = metrics.length ? Math.min(todayTime, dayTime(metrics.at(-1).date)) : todayTime;
  const visibleDay = Math.max(firstDay, Math.min(todayTime, dayTime(selectedDay || today)));
  const overviewPeriod = overviewFilter === "day"
    ? reportingWindow("custom", [pickerDay(visibleDay), pickerDay(visibleDay)], today)
    : reportingWindow(overviewFilter === "month" ? "mtd" : overviewFilter, overviewScope.range ?? [], today, metrics);
  // The opening views have their own defaults until someone chooses a period.
  const dateFilter = reportScope?.filter ?? "30";
  const dateRange = reportScope?.range ?? [null, null];
  const reportPeriod = reportingWindow(dateFilter, dateRange, today, metrics);
  const recordDateRange = reportScope && dateFilter !== "all" ? reportPeriod : null;
  const adFrom = view === "reports" ? new Date(reportPeriod.start).toISOString().slice(0, 10) : null;
  const adTo = view === "reports" ? new Date(reportPeriod.end).toISOString().slice(0, 10) : null;
  useEffect(() => {
    if (!session || authLoading || view !== "reports" || !adFrom) return;
    const controller = new AbortController();
    setAdReportLoading(true);
    setAdReportError("");
    api.getAdReport(activeFunnel, adFrom, adTo, controller.signal).then(report => {
      if (!controller.signal.aborted) setAdReport(report);
    }).catch(err => {
      if (!controller.signal.aborted) {
        setAdReport(null);
        setAdReportError(err.message || "The ad report could not be loaded.");
      }
    }).finally(() => { if (!controller.signal.aborted) setAdReportLoading(false); });
    return () => controller.abort();
  }, [session?.user?.id, authLoading, view, activeFunnel, adFrom, adTo, adReportRevision]);
  const emailFrom = view === "emailreport" ? new Date(reportPeriod.start).toISOString().slice(0, 10) : null;
  const emailTo = view === "emailreport" ? new Date(reportPeriod.end).toISOString().slice(0, 10) : null;
  useEffect(() => {
    if (!session || authLoading || view !== "emailreport") return;
    const controller = new AbortController();
    setEmailReportLoading(true);
    setEmailReportError("");
    api.getEmailReport(activeFunnel, emailFrom, emailTo, controller.signal).then(report => {
      if (!controller.signal.aborted) setEmailReport(report);
    }).catch(() => {
      if (!controller.signal.aborted) {
        setEmailReport(null);
        setEmailReportError("The email report could not be loaded for this workspace.");
      }
    }).finally(() => { if (!controller.signal.aborted) setEmailReportLoading(false); });
    return () => controller.abort();
  }, [session?.user?.id, authLoading, view, activeFunnel, emailFrom, emailTo, emailReportRevision]);
  const tableRows = recordDateRange ? viewMetrics.filter(row => {
    const time = dayTime(row.date);
    return time >= recordDateRange.start && time <= recordDateRange.end;
  }) : viewMetrics;
  // The spend boundary belongs to the full variant history.
  const spendStart = inVariantView ? [...viewMetrics].reverse().find(r => r.fb_spend != null)?.date : null;

  const showingComparison = view === "analysis" && comparingVariants;
  const showingTrends = view === "analysis" && !comparingVariants;
  const comparePeriod = useCallback((period, selectedDates = [], includeVariants) => buildVariantComparison({
    rows: metrics, period, selectedDates, testStart: abTestStart, cards: summaryCards, includeVariants,
    baseMetrics: summaryMetricOptions(), customs, evaluateCustoms: evalAllCustoms,
  }), [activeFunnel, metrics, abTestStart, summaryCards, customs]);
  const comparisonData = useMemo(() => showingComparison ? comparePeriod(reportPeriod, selectedDates, analysisQuickPair) : null,
    [showingComparison, comparePeriod, reportPeriod.start, reportPeriod.end, reportPeriod.today, selectedDates, analysisQuickPair]);
  const overviewOptions = useMemo(() => overviewCatalog(buildColList(), customs, MK),
    [buildColList, customs, activeFunnel, FUNNEL_EVENTS, FUNNEL_SOURCES, FUNNEL_MILESTONE_LIST]);
  const metricByKey = useMemo(() => new Map(overviewOptions.map(metric => [metric.key, metric])), [overviewOptions]);
  const chosenOverviewCards = useMemo(() => overviewSelection(overviewOptions, FUNNEL_EVENTS, userPreferences.overview_cards),
    [overviewOptions, FUNNEL_EVENTS, userPreferences.overview_cards]);
  const headlineCards = useMemo(() => view === "dash" && (!splitOn || briefMode === "overview")
    ? overviewSummaries(chosenOverviewCards, overviewRows, overviewPeriod, splitOn && selectedVariants.length > 0, splitOn ? selectedVariants : []) : [],
    [view, briefMode, splitOn, chosenOverviewCards, overviewRows, overviewPeriod.start, overviewPeriod.end, overviewPeriod.today, selectedVariants]);
  const dayPairs = showingTrends ? reportingDays(viewMetrics, selectedDates, reportPeriod) : [];
  const effectiveRows = dayPairs.filter(d => d.row).map(d => d.row).reverse();

  // Toggle/extend selection. Shift-click extends from the anchor row to the
  // clicked row across the currently visible rows; plain click toggles.
  const toggleRowSelection = useCallback((date, shiftKey, orderedRows = tableRows) => {
    const previousAnchor = selectionAnchorRef.current;
    selectionAnchorRef.current = date;
    const anchorIndex = shiftKey && previousAnchor !== date ? orderedRows.findIndex(row => row.date === previousAnchor) : -1;
    const dateIndex = anchorIndex === -1 ? -1 : orderedRows.findIndex(row => row.date === date);
    setSelectedDates(prev => {
      const next = new Set(prev);
      if (dateIndex !== -1) {
        const start = Math.min(anchorIndex, dateIndex);
        const end = Math.max(anchorIndex, dateIndex);
        for (let i = start; i <= end; i++) next.add(orderedRows[i].date);
      } else if (next.has(date)) next.delete(date);
      else next.add(date);
      return next;
    });
  }, [tableRows]);

  const clearSelection = useCallback(() => {
    setSelectedDates(new Set());
    selectionAnchorRef.current = null;
  }, []);

  function changeReportScope(filter, range) {
    setReportScope({ filter, range });
    clearSelection();
  }
  // Move the report window back/forward by its own length; never past today.
  function stepReportPeriod(dir) {
    const len = reportPeriod.length * DAY;
    const start = reportPeriod.start + dir * len;
    changeReportScope("custom", [pickerDay(start), pickerDay(Math.min(start + len - DAY, reportPeriod.today))]);
  }

  useEffect(() => { clearSelection(); }, [activeFunnel, clearSelection]);

  async function saveUserPreference(key, value) {
    const scope = preferenceScope;
    // The API merges a patch into one preferences document. Serialize local
    // writes for the same user and funnel so simultaneous edits compose.
    const prior = preferenceWrites.current.get(scope) ?? Promise.resolve();
    const write = prior.catch(() => {}).then(async () => {
      const headers = await getAuthHeaders(activeFunnel, session.user.id);
      const result = await fetch(`${API_BASE}/api/me/preferences`, {
        method: "PUT", headers, body: JSON.stringify({ preferences: { [key]: value } }),
      });
      if (!result.ok) throw new Error("Your preferences could not be saved. Try again.");
      const versions = preferenceSaveVersions.current.get(scope);
      preferenceSaveVersions.current.set(scope, { ...versions, [key]: (versions?.[key] ?? 0) + 1 });
      setPreferencesByScope(previous => ({
        ...previous, [scope]: { ...previous[scope], [key]: value },
      }));
    });
    preferenceWrites.current.set(scope, write);
    try { await write; }
    finally { if (preferenceWrites.current.get(scope) === write) preferenceWrites.current.delete(scope); }
  }

  const saveOverviewCards = async keys => {
    await saveUserPreference("overview_cards", keys);
    setOverviewEditorScope(current => current === preferenceScope ? null : current);
  };

  const saveSummaryCards = async cards => {
    await saveUserPreference("summary_cards", cards);
    setSummaryEditorScope(current => current === preferenceScope ? null : current);
    flash("Summary cards updated");
  };

  const comparisonMetricPreference = {
    value: userPreferences.comparison_metrics,
    save: ids => saveUserPreference("comparison_metrics", ids),
  };

  const formatSummaryVal = (val, format) => {
    if (format === "currency") return val.toLocaleString("en-US", { style: "currency", currency: "USD" });
    if (format === "percent") return fmtVal(val, "percent");
    if (format === "decimal") return val.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    return val.toLocaleString("en-US", { maximumFractionDigits: 1 });
  };

  const buildSummaryMetric = (card, index) => {
    const splitSpend = inVariantView && cardUsesSpend(card);
    const read = row => {
      if (!row || (splitSpend && noVariantSpend(row))) return null;
      const value = getSummaryRowValue(card, row, customs);
      return Number.isFinite(value) ? value : null;
    };
    const days = dayPairs.map(d => ({
      time: d.time, date: d.date, isToday: d.isToday, priorDate: d.priorDate, available: !!d.row,
      value: read(d.row), priorValue: read(d.priorRow),
    }));
    const { total, previous, delta, coverage, comparisonNote } =
      summarizeMetricDays(days, reportPeriod, selectedDates.size, card.agg, splitSpend);
    return {
      ...card, id: card.key + "-" + index, days, delta,
      value: total === null ? "—" : formatSummaryVal(total, card.format),
      priorTotal: previous === null ? "—" : formatSummaryVal(previous, card.format),
      priorLabel: periodLabel(reportPeriod.priorStart, reportPeriod.priorEnd),
      coverage, comparisonNote,
    };
  };

  useEffect(() => {
    const restore = () => {
      const page = initialPage();
      setView(page);
      setSelectedDay(initialDay());
      setBriefMode(initialComparisonMode("dash", "overview"));
      setAnalysisMode(initialComparisonMode("analysis", "trends"));
      setOverviewScope(initialOverviewScope());
      if (page === "dash") setSelectedVariants(initialOverviewVariants());
      setLeadingMetric(null);
    };
    window.addEventListener("popstate", restore);
    return () => window.removeEventListener("popstate", restore);
  }, []);
  useEffect(() => {
    if (!session || recoveryMode || authLoading) return;
    const url = new URL(location.href);
    const requested = pageName(view) ? view : "dash";
    const legacyChatLink = requested === "chat" && url.searchParams.get("view") === "insights";
    if (requested === "dash") url.searchParams.delete("view");
    else url.searchParams.set("view", requested);
    if ((view === "dash" && splitOn && briefMode === "variants") || (view === "analysis" && comparingVariants)) url.searchParams.set("compare", "variants");
    else url.searchParams.delete("compare");
    if (view === "dash" && overviewFilter !== "day") url.searchParams.set("period", overviewFilter);
    else url.searchParams.delete("period");
    if (view === "dash" && splitOn && selectedVariants.length) url.searchParams.set("arms", selectedVariants.join(","));
    else url.searchParams.delete("arms");
    for (const [index, key] of ["from", "to"].entries()) {
      if (view === "dash" && overviewFilter === "custom") {
        url.searchParams.set(key, new Date(dayTime(overviewScope.range[index])).toISOString().slice(0, 10));
      } else url.searchParams.delete(key);
    }
    if (selectedDay && view === "dash" && overviewFilter === "day") {
      const [m,d,y] = selectedDay.split("/");
      url.searchParams.set("day", y + "-" + m + "-" + d);
    } else url.searchParams.delete("day");
    if (url.href !== location.href) {
      if (legacyChatLink) history.replaceState(null, "", url);
      else history.pushState(null, "", url);
    }
    document.title = (pageName(view) || "Performance") + " · Shumard Analytics";
  }, [view, selectedDay, briefMode, comparingVariants, splitOn, selectedVariants, overviewScope, session, authLoading, recoveryMode]);
  if (authLoading || (session && loading && !recoveryMode)) return null; // The startup mark in index.html remains visible while #root is empty.
  if (!session || recoveryMode) return <>
    <Access recovery={!!session && recoveryMode} invite={LANDED_FROM_INVITE}
      email={session ? session.user.email : authEmail} setEmail={setAuthEmail}
      password={session ? newPass : authPass} setPassword={session ? setNewPass : setAuthPass}
      confirmation={newPass2} setConfirmation={setNewPass2}
      onSubmit={session ? handleSetPassword : handleLogin} busy={session ? pwSubmitting : authSubmitting}
      notice={authNotice} error={session ? pwError : authError}
      onForgot={() => {setAuthError("");setForgotOpen(true);}}
      onGoogle={() => supabase.auth.signInWithOAuth({provider:"google",options:{redirectTo:location.origin}})} />
    {forgotOpen && <ForgotPasswordModal initialEmail={authEmail} onCancel={() => setForgotOpen(false)} onSent={email => {setForgotOpen(false);setAuthNotice("Reset link sent to " + email + ".");}} />}
  </>;

  const visibleMetricColumns = orderedCols.filter(c => (c.type === "base" ? isColVisible(c.key) : true) && !isHiddenInVariant(c));
  const namedMetric = name => customs.find(metric => metric.name.trim().toLowerCase() === name);
  const cpaMetric = namedMetric("cpa") || namedMetric("cost per acquisition");
  const pinnedColumns = [
    { key: "total_purchases", label: "Total Purchases", type: "base" },
    cpaMetric ? { key: `cm:${cpaMetric.id}`, label: "CPA", type: "custom", cm: cpaMetric }
      : { key: "derived:cpa", label: "CPA", type: "derived" },
  ];
  const recordValues = (row, columns = visibleMetricColumns) => Object.fromEntries(columns.map(column => {
    const metric = metricByKey.get(column.key === "purchases" ? "total_purchases" : column.key);
    const value = metric?.getValue(row);
    return [column.key, value == null ? unavailableMetric : metric.formatValue(value)];
  }));

  const navigateTo = (id) => {
    reportDetailRequest.current += 1;
    setQuickInsightsOpen(false);
    if (view === id) window.scrollTo(0, 0);
    setView(id);
    setEditRow(null);
    if (id !== "custom") setEditCM(null);
  };

  const workspaceOptions = allowedFunnels.map(value => ({
    value,
    label: FUNNEL_META[value]?.label || (value === "analytics" ? "Main funnel" : value === "native" ? "Native funnel" : value),
  }));
  const accountActions = [
    { label: "Clear cache", icon: "M3 6h18M8 6V4h8v2m-9 0l1 15h8l1-15", run: clearCache },
    ...(isAdmin ? [
      { label: finalizing ? "Finalizing…" : "Finalize data", icon: "M12 3v12m0 0l4-4m-4 4l-4-4M5 21h14", run: finalizePastDays, disabled: finalizing },
      { label: "New funnel", icon: "M12 5v14M5 12h14", run: () => setNewFunnelOpen(true) },
      { label: "Funnel settings", icon: "M4 7h9m4 0h3M4 17h3m4 0h9M13 4v6M7 14v6", run: () => setSettingsOpen(true) },
      { label: "Columns", icon: "M3 4h18v16H3zM9 4v16m6-16v16", run: () => setManageColsOpen(true) },
      { label: "Funnel access", icon: "M15 21v-2a4 4 0 00-4-4H7a4 4 0 00-4 4v2M13 7a4 4 0 11-8 0 4 4 0 018 0m3 5 2 2 4-4", run: () => setAccessOpen(true) },
      { label: "Password reset link", icon: "M15 7a2 2 0 012 2m4 0a6 6 0 01-7.74 5.74L9 19H7v2H3v-4l7.26-7.26A6 6 0 0121 9z", run: () => setResetLinkOpen(true) },
    ] : []),
    { label: "Sign out", icon: "M9 21H5a2 2 0 01-2-2V5a2 2 0 012-2h4M16 17l5-5-5-5M21 12H9", run: handleLogout },
  ];

  const openDay = (date, metric = null) => {
    setBriefMode("overview");
    setSelectedDay(date);
    setOverviewScope({ filter: "day" });
    setLeadingMetric(metric);
    navigateTo("dash");
  };
  function changeOverviewPeriod(filter, range) {
    setOverviewScope({ filter, range });
    setLeadingMetric(null);
  }
  function analyzeTrend(key, date, period) {
    const end = period?.end ?? dayTime(date);
    changeReportScope("custom", [pickerDay(period?.start ?? end - 13 * DAY), pickerDay(end)]);
    const pair = splitOn && selectedVariants.length === 2 ? selectedVariants : null;
    setAnalysisQuickPair(pair);
    setAnalysisMode(pair ? "variants" : "trends");
    setAnalysisMetricKey(key === "total_purchases" ? "purchases" : key);
    navigateTo("analysis");
  }
  function openOverviewRecords(period) {
    if (Number.isFinite(period?.start) && Number.isFinite(period?.end)) {
      changeReportScope("custom", [pickerDay(period.start), pickerDay(period.end)]);
    }
    navigateTo("records");
  }

  const analysisMetrics = showingTrends
    ? summaryCards.filter(card => !cardHiddenInVariant(card)).map(buildSummaryMetric) : [];
  if (showingTrends && analysisMetricKey && !selectedDates.size) {
    const key = analysisMetricKey === "purchases" ? "total_purchases" : analysisMetricKey;
    const source = metricByKey.get(key);
    const index = analysisMetrics.findIndex(metric => metric.key === analysisMetricKey);
    if (source && (index < 0 || source.agg === "formula")) {
      const [metric] = overviewSummaries([source], viewMetrics, reportPeriod, inVariantView);
      if (index < 0) analysisMetrics.unshift(metric);
      else analysisMetrics[index] = metric;
    }
  }
  const editDay = row => { setEditRow(metrics.find(original => original.date === row.date) || row); setView("entry"); };
  const variants = ["all","A","B",...(metrics.some(row => row.variants?.C && Object.values(row.variants.C).some(n => Number(n) > 0)) ? ["C"] : []),"undetected"];
  const variantLabel = id => id === "all" ? "All variants" : id === "undetected" ? "Undetected" : "Variant " + id;
  const variantControl = splitOn && <Choice label="Variant" name={variantLabel(variantFilter)} value={variantFilter} onChange={setVariantFilter} options={variants.map(id => [id, variantLabel(id)])} />;
  const periodControl = <PeriodControl value={view === "records" && !reportScope ? "all" : dateFilter} range={dateRange} selected={view === "analysis" && selectedDates.size > 0} onChange={changeReportScope} />;
  const lensControl = <LensControl active={activeLens} lenses={lenses} choose={setActiveLensId} isAdmin={isAdmin}
    onColumns={() => setColEditorOpen(true)} onCreate={() => setLensEditing({name:"",metrics:MK.filter(k => COL_LABELS[k])})}
    onEdit={() => setLensEditing({...activeLens, metrics:[...activeLens.metrics]})}
    onDefault={() => setDefaultLens(activeLens.id)} onDelete={() => {if (window.confirm("Delete " + activeLens.name + "?")) deleteLens(activeLens.id);}}
    split={isAdmin && splitOn ? {start:abTestStart,startNow:startAbTestNow,clear:clearAbTest,map:()=>setRegMapOpen(true)} : null} />;
  const dayColumns = orderedCols.filter(c => c.type !== "base" || c.key !== "purchases");
  return <><Workspace mainRef={mainRef} view={view} onNavigate={navigateTo} options={workspaceOptions}
      onWhatsNew={tour.show} accountMenuRef={accountMenuRef}
      funnel={activeFunnel} onFunnel={switchFunnel} isAdmin={isAdmin} account={session.user.email || "Account"}
      actions={accountActions} quickOpen={quickInsightsOpen} onQuick={event => {quickChatTriggerRef.current=event.currentTarget;setQuickInsightsOpen(true);}} onRefresh={refreshWebhook}>
    {dataError && ["dash","records","analysis"].includes(view) && <div role="alert" className="v4-load-error">Daily metrics could not be refreshed. <button onClick={() => loadData()}>Try again</button></div>}
    {view === "dash" && <Daybook key={activeFunnel} rows={overviewRows} today={today} mode={briefMode} onMode={setBriefMode} metricPreference={comparisonMetricPreference} variantPreference={variantPreference} comparePeriod={splitOn ? comparePeriod : null} columns={dayColumns} getValues={recordValues}
      selectedVariants={selectedVariants} onToggleVariant={toggleOverviewVariant}
      period={overviewPeriod} periodFilter={overviewFilter} onPeriodChange={changeOverviewPeriod}
      headlineCards={headlineCards} getCardValue={(card, row) => card.getValue(row)} onEditCards={() => setOverviewEditorScope(preferenceScope)}
      events={FUNNEL_META[activeFunnel]?.events ?? FUNNEL_EVENTS} activeFunnel={activeFunnel} selectedDay={selectedDay} onSelectDay={date => { setSelectedDay(date); changeOverviewPeriod("day"); }} initialMetricKey={leadingMetric?.key} leadingMetric={leadingMetric}
      onOpenRecords={openOverviewRecords} onOpenAnalysis={analyzeTrend} onEditDay={editDay} isAdmin={isAdmin} />}
    {view === "records" && <Records archivePosition={archivePosition} rows={tableRows} today={today} columns={visibleMetricColumns} pinnedColumns={pinnedColumns} getValues={recordValues}
      selectedDates={selectedDates} onSelect={toggleRowSelection} onClear={clearSelection} onAnalyze={() => navigateTo("analysis")}
      onOpenDay={openDay} onEdit={editDay} onFinalize={finalizeDay} onDelete={setDelConfirm} onRecalculate={recalcSpend}
      isAdmin={isAdmin} spendStart={spendStart} controls={<>{periodControl}{variantControl}{lensControl}</>} />}
    {view === "analysis" && <Analysis key={activeFunnel} initialMetricKey={analysisMetricKey} metrics={analysisMetrics}
      rows={effectiveRows} events={FUNNEL_META[activeFunnel]?.events ?? FUNNEL_EVENTS} period={reportPeriod} selection={selectedDates.size}
      formatValue={formatSummaryVal} onEdit={() => setSummaryEditorScope(preferenceScope)} metricPreference={comparisonMetricPreference} variantPreference={variantPreference} onOpenDay={openDay} compareData={comparisonData}
      mode={comparingVariants ? "variants" : "trends"} onMode={setAnalysisMode} splitOn={splitOn}
      initialVariants={analysisQuickPair} controls={<>{periodControl}{!comparingVariants && variantControl}</>} onClearSelection={clearSelection} />}
    {view === "entry" && isAdmin && <EntryEditor key={activeFunnel + (editRow?.date || "new")} initial={editRow} onSubmit={submitEntry}
      onCancel={() => {setEditRow(null);setView("dash");}} events={FUNNEL_EVENTS} sources={FUNNEL_SOURCES} milestones={FUNNEL_MILESTONE_LIST.map(m => ({ column_name: m.column, display_label: m.unit === "pct" ? `Watched ${m.value}% of video` : `Stayed ${m.value} minutes` }))} today={today} />}
    {view === "custom-list" && isAdmin && <MetricSettings customs={customs} onAdd={() => {setEditCM(null);setView("custom");}}
      onEdit={metric => {setEditCM(metric);setView("custom");}} onDelete={setDelCM} />}
    {view === "custom" && isAdmin && <FormulaEditor key={activeFunnel + (editCM?.id || "new")} initial={editCM} onSubmit={saveCM}
      onCancel={() => {setEditCM(null);setView("custom-list");}} columns={orderedCols.filter(c => c.type === "base")}
      metrics={metrics} customs={customs} evaluate={(formula,row,others) => evalFormula(formula,row,evalAllCustoms(others,row))} />}
    {view === "events" && <Activity result={currentActivity} filter={activityFilter} types={eventTypes} onFilter={setEvFilter} />}
    {view === "crm" && <People contacts={crmContacts} stats={crmStats} total={crmTotal} offset={crmOffset} pageSize={CRM_PAGE} setOffset={setCrmOffset}
      search={crmSearch} setSearch={setCrmSearch} stage={crmStage} setStage={setCrmStage} salesPage={crmSalesPage} setSalesPage={setCrmSalesPage}
      pages={salesPages} onConfigure={isAdmin ? () => setSalesEditorOpen(true) : null} onOpen={openCrmContact} sourceLabel={crmSourceLabel}
      relativeTime={crmRelTime} loading={crmLoading} error={crmError} onRetry={() => setCrmRevision(v => v+1)} />}
    {view === "reports" && <AdReport report={adReport} loading={adReportLoading} error={adReportError} onRefresh={() => setAdReportRevision(v => v+1)}
      variant={variantFilter} controls={<>{periodControl}{variantControl}</>} />}
    {view === "emailreport" && <EmailReport report={emailReport} loading={emailReportLoading} error={emailReportError} onRefresh={() => setEmailReportRevision(v => v+1)} onOpen={openEmailDrill}
      controls={<>{periodControl}{dateFilter !== "all" && <PeriodStepper label={periodLabel(reportPeriod.start, reportPeriod.end, true)} canNext={reportPeriod.end < reportPeriod.today} onStep={stepReportPeriod} />}</>}
      onConfigure={isAdmin ? () => setCheckoutEditorOpen(true) : null} />}
    <AnalystChat key={session.user.id + ":" + activeFunnel} flash={flash} activeFunnel={activeFunnel}
      userId={session.user.id} fullPage={view === "chat"} quickOpen={quickInsightsOpen}
      onExpand={() => navigateTo("chat")} onClose={() => setQuickInsightsOpen(false)}
      onCloseAutoFocus={event => {
        event.preventDefault();
        const trigger = quickChatTriggerRef.current;
        (trigger?.isConnected && !trigger.hidden ? trigger : mainRef.current)?.focus({ preventScroll: true });
      }} />
    {view === "worker" && isAdmin && <InsightsChat key={session.user.id + ":" + activeFunnel + ":worker"} flash={flash} activeFunnel={activeFunnel} userId={session.user.id} mode="worker" />}
        {view === "query" && isAdmin && <NewQuery key={activeFunnel} flash={flash} getAuthHeaders={getAuthHeaders} eventTypes={eventTypes} activeFunnel={activeFunnel} />}
    </Workspace>
      <WhatsNewTour key={session.user.id} open={tour.open} showVariants={splitOn}
        initialStep={tour.initialStep} replay={tour.replay} returnFocusRef={tour.replay ? accountMenuRef : mainRef}
        onCloseReplay={tour.closeReplay} onDismiss={tour.dismiss} onLater={tour.later} />
      {resetLinkOpen && <ResetLinkModal funnel={activeFunnel} onCancel={() => setResetLinkOpen(false)} />}
      {accessOpen && <FunnelAccessModal funnel={activeFunnel} onCancel={() => setAccessOpen(false)} />}
      {newFunnelOpen && <NewFunnelModal funnel={activeFunnel} onCancel={() => setNewFunnelOpen(false)} onCreated={() => { if (session?.access_token) fetchRole(session.access_token); }} />}
      {settingsOpen && <FunnelSettingsModal funnel={activeFunnel} onCancel={() => setSettingsOpen(false)} onEditPages={() => { setSettingsOpen(false); setRegMapOpen(true); }} onChanged={() => { if (session?.access_token) fetchRole(session.access_token); loadData(); }} />}
      {manageColsOpen && <ManageColumnsModal funnel={activeFunnel} onCancel={() => setManageColsOpen(false)} onChanged={() => { if (session?.access_token) fetchRole(session.access_token); loadData(); }} />}
      {delConfirm && <Modal title="Delete entry" msg={`Remove the entry for ${fmtDateNice(delConfirm)}?`} onCancel={() => setDelConfirm(null)} onConfirm={() => deleteEntry(delConfirm)} />}
      {delCM && <Modal title="Delete custom metric" msg="This will remove the column from your table." onCancel={() => setDelCM(null)} onConfirm={() => deleteCM(delCM)} />}
      {lensEditing && <LensEditor lens={lensEditing} onSave={saveLens} onCancel={() => setLensEditing(null)} />}
      {regMapOpen && <RegPageMapModal flash={flash} onClose={() => setRegMapOpen(false)} onSaved={() => loadData()} />}
      {colEditorOpen && <ColumnEditor columns={orderedCols.filter(c => c.type !== "base" || isColVisible(c.key))} isAdmin={isAdmin} onSave={async (keys, close = true) => { await saveColOrder(keys); if (close) setColEditorOpen(false); }} onCancel={() => setColEditorOpen(false)} />}
      {crmContact && <CrmContactModal contact={crmContact} tab={crmContactTab} setTab={setCrmContactTab} onClose={() => setCrmContact(null)} isAdmin={isAdmin} onLink={linkSaleToRegistrant} />}
      {emailDrill && <EmailDrillModal drill={emailDrill} loading={emailDrillLoading} onClose={closeEmailDrill} onOpenContact={(idf) => { setEmailDrill(null); openCrmContact({ email: idf }); }} />}
      {overviewEditorScope === preferenceScope && <OverviewCardsEditor key={preferenceScope} catalog={overviewOptions} selected={chosenOverviewCards}
        onSave={saveOverviewCards} onCancel={() => setOverviewEditorScope(null)} />}
      {summaryEditorScope === preferenceScope && <SummaryEditor key={preferenceScope} cards={summaryCards} customs={customs} onSave={saveSummaryCards} onCancel={() => setSummaryEditorScope(null)} />}
      {checkoutEditorOpen && <CheckoutPagesModal flash={flash} onClose={() => setCheckoutEditorOpen(false)} onSaved={() => setEmailReportRevision(v => v+1)} />}
      {salesEditorOpen && <SalesPagesModal flash={flash} onClose={() => setSalesEditorOpen(false)} onSaved={() => { setSalesPages(null); setCrmSalesPage(""); }} />}
      {toast && (<div className="fi toast-el" role={toast.type === "ok" ? "status" : "alert"} aria-live="polite" style={{ ...S.toast, borderLeft: `3px solid ${toast.type === "ok" ? "#0A7F43" : "#B42318"}` }}><I d={toast.type === "ok" ? "M20 6L9 17l-5-5" : "M12 2a10 10 0 100 20 10 10 0 000-20zM12 8v4M12 16h.01"} size={16} stroke={toast.type === "ok" ? "#0A7F43" : "#B42318"} sw={2.2} />{toast.msg}</div>)}
    </>;
}

function SummaryEditor({ cards: initialCards, customs, onSave, onCancel }) {
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState("");
  const dismiss = () => { if (!saving) onCancel(); };

  const [cards, setCards] = useState(initialCards.map(c => ({ ...c })));
  const [addOpen, setAddOpen] = useState(false);

  const submit = async () => {
    if (saving) return;
    setSaving(true);
    setSaveError("");
    try { await onSave(cards); }
    catch (error) {
      setSaveError(error.message || "Couldn’t save your summary cards. Please try again.");
      setSaving(false);
    }
  };

  // Build full options list: base metrics + custom metrics
  const allOptions = [
    ...summaryMetricOptions(),
    ...(customs || []).map(cm => ({ key: `cm:${cm.id}`, label: cm.name, defaultFormat: cm.format === "currency" ? "currency" : cm.format === "percent" ? "decimal" : "number" })),
  ];

  const updateCard = (idx, field, val) => {
    setCards(prev => prev.map((c, i) => i === idx ? { ...c, [field]: val } : c));
  };
  const removeCard = (idx) => setCards(prev => prev.filter((_, i) => i !== idx));
  const moveCard = (idx, dir) => {
    setCards(prev => {
      const arr = [...prev];
      const target = idx + dir;
      if (target < 0 || target >= arr.length) return arr;
      [arr[idx], arr[target]] = [arr[target], arr[idx]];
      return arr;
    });
  };
  const addCard = (key) => {
    const opt = allOptions.find(o => o.key === key);
    if (!opt) return;
    setCards(prev => [...prev, { label: opt.label, key: opt.key, agg: "total", format: opt.defaultFormat }]);
    setAddOpen(false);
  };


  return (
    <WorkflowPanel title="Configure metrics" description="Choose the metrics, labels and aggregation shown in analysis." onDismiss={dismiss} busy={saving}>
      <div className="wf-body">

          {cards.length === 0 && (
            <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)", fontSize: 13 }}>No cards configured. Add one below.</div>
          )}
          {cards.map((card, idx) => (
            <div key={idx} className="summary-editor-card">
              <div style={{ display: "flex", flexDirection: "column", gap: 1 }}>
                <PanelButton variant="ghost" size="icon-sm" type="button" aria-label={`Move ${card.label} up`} onClick={() => moveCard(idx, -1)} disabled={idx === 0} title="Move up">▲</PanelButton>
                <PanelButton variant="ghost" size="icon-sm" type="button" aria-label={`Move ${card.label} down`} onClick={() => moveCard(idx, 1)} disabled={idx === cards.length - 1} title="Move down">▼</PanelButton>
              </div>
              <div className="wf-metric-fields">
                <div>
                  <span>Label</span>
                  <PanelInput aria-label={`Label for card ${idx + 1}`} value={card.label} onChange={e => updateCard(idx, "label", e.target.value)} />
                </div>
                <div>
                  <span>Metric</span>
                  <WorkflowSelect aria-label={`Metric for ${card.label}`} value={card.key} onValueChange={value => {
                    const opt = allOptions.find(o => o.key === value);
                    updateCard(idx, "key", value);
                    if (opt && card.label === (allOptions.find(o => o.key === card.key)?.label || "")) updateCard(idx, "label", opt.label);
                  }}>
                    {allOptions.map(o => <PanelSelectItem key={o.key} value={o.key}>{o.label}</PanelSelectItem>)}
                  </WorkflowSelect>
                </div>
                <div>
                  <span>Type</span>
                  <WorkflowSelect aria-label={`Aggregation for ${card.label}`} value={card.agg} onValueChange={value => updateCard(idx, "agg", value)}>
                    <PanelSelectItem value="total">Total</PanelSelectItem>
                    <PanelSelectItem value="avg">Average</PanelSelectItem>
                  </WorkflowSelect>
                </div>
                <div>
                  <span>Format</span>
                  <WorkflowSelect aria-label={`Display format for ${card.label}`} value={card.format} onValueChange={value => updateCard(idx, "format", value)}>
                    <PanelSelectItem value="number">Number</PanelSelectItem>
                    <PanelSelectItem value="currency">Currency ($)</PanelSelectItem>
                    <PanelSelectItem value="decimal">Decimal</PanelSelectItem>
                  </WorkflowSelect>
                </div>
              </div>
              <PanelButton variant="ghost" size="icon-sm" type="button" aria-label={`Remove ${card.label} card`} onClick={() => removeCard(idx)} title="Remove card">×</PanelButton>
            </div>
          ))}

        {!addOpen ? (
          <PanelButton variant="outline" size="sm" type="button"
 style={{ width: "100%", marginBottom: 16 }}
 onClick={() => setAddOpen(true)}
>
            + Add card
          </PanelButton>
        ) : (
          <div style={{ display: "flex", gap: 8, marginBottom: 16, alignItems: "center" }}>
            <WorkflowSelect placeholder="Select a metric…"
 aria-label="Metric to add"
              autoFocus
 style={{ flex: 1 }}
 defaultValue=""
 onValueChange={value => { if (value) addCard(value); }}
 >

              {allOptions.map(o => <PanelSelectItem key={o.key} value={o.key}>{o.label}</PanelSelectItem>)}
            </WorkflowSelect>
            <PanelButton variant="ghost" size="sm" type="button" onClick={() => setAddOpen(false)}>Cancel</PanelButton>
          </div>
        )}
        {saveError && <p className="summary-save-error" role="alert">{saveError}</p>}
      </div>
      <div className="wf-actions">
        <PanelButton variant="ghost" size="sm" type="button" onClick={() => setCards(DEFAULT_SUMMARY_CARDS.map(c => ({ ...c })))}>Reset to default</PanelButton>
          <div style={{ display: "flex", gap: 10 }}>
            <PanelButton variant="outline" size="sm" type="button" onClick={dismiss} disabled={saving}>Cancel</PanelButton>
            <PanelButton variant="default" size="sm" type="button" onClick={submit} disabled={!cards.length || saving}>{saving ? "Saving…" : "Save"}</PanelButton>
          </div>
      </div>
    </WorkflowPanel>
  );
}

function RegPageMapModal({ flash, onClose, onSaved }) {

  const [rows, setRows] = useState(null); // [{ url, variant }]
  const [isDefault, setIsDefault] = useState(false);
  const [hasDefault, setHasDefault] = useState(false);
  const [split, setSplit] = useState(false); // funnel's split-test switch → show the A/B column
  const [recount, setRecount] = useState(true);
  const [saving, setSaving] = useState(false);
  useEffect(() => {
    api.getRegPageVariants()
      .then(r => { setRows(Object.entries(r.map || {}).map(([url, variant]) => ({ url, variant }))); setIsDefault(!!r.isDefault); setHasDefault(Object.keys(r.default || {}).length > 0); setSplit(!!r.split_test); })
      .catch(e => { flash(e.message, "err"); setRows([]); });
  }, []);
  const update = (i, k, v) => setRows(rs => rs.map((row, j) => j === i ? { ...row, [k]: v } : row));
  const add = () => setRows(rs => [...(rs || []), { url: "", variant: split ? "A" : "undetected" }]);
  const remove = (i) => setRows(rs => rs.filter((_, j) => j !== i));
  const save = async () => {
    const map = {};
    for (const r of (rows || [])) { const u = (r.url || "").trim(); if (u) map[u] = r.variant; }
    setSaving(true);
    try {
      await api.setRegPageVariants(map);
      let msg = Object.keys(map).length ? "Counted pages saved" : hasDefault ? "Reverted to default" : "Counted pages cleared. Tracked visitors are unavailable.";
      if (recount && (Object.keys(map).length || hasDefault)) { await api.recountPageViews(); msg += " · past days are recounting in the background"; }
      flash(msg); onSaved && onSaved(); onClose();
    }
    catch (e) { flash(e.message, "err"); }
    finally { setSaving(false); }
  };
  return (
    <WorkflowPanel title="Counted registration pages" description={<>Each tracked visitor who loads any of these pages counts once per Pacific day. Use the full URL with no query string. If a page embeds another in an iframe, list only the outer page.{split && <> The variant column assigns each page to a split-test variant.</>}{isDefault && <span style={{ color: "var(--ds-gray-600)" }}> · currently using the built-in default</span>}</>} onDismiss={onClose} busy={saving}>
      <div className="wf-body">

          {rows === null ? <div style={{ color: "var(--ds-gray-600)" }}>Loading…</div> : (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {rows.map((r, i) => (
                <div className="repeater-row" key={i} style={{ display: "flex", gap: 8, alignItems: "center" }}>
                  <PanelInput aria-label={`Registration page URL ${i + 1}`} style={{ flex: 1, minWidth: 0 }} placeholder="https://drshumardworkshop.com/webinar" value={r.url} onChange={e => update(i, "url", e.target.value)} />
                  {split && <WorkflowSelect aria-label={`Variant for registration page ${i + 1}`} style={{ width: 130 }} value={r.variant} onValueChange={value => update(i, "variant", value)}>
                    <PanelSelectItem value="A">A</PanelSelectItem><PanelSelectItem value="B">B</PanelSelectItem><PanelSelectItem value="C">C</PanelSelectItem><PanelSelectItem value="undetected">No variant</PanelSelectItem>
                  </WorkflowSelect>}
                  <PanelButton variant="ghost" size="icon-sm" type="button" aria-label={`Remove registration page ${i + 1}`} onClick={() => remove(i)} title="Remove">✕</PanelButton>
                </div>
              ))}
              <PanelButton variant="outline" size="sm" type="button" style={{ alignSelf: "flex-start" }} onClick={add}>+ Add page</PanelButton>
              {rows.length === 0 && <div style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>{hasDefault ? "No pages listed — saving empty reverts to the default (/webinar→A, /webinar-page→B)." : "Add a page to count tracked visitors."}</div>}
            </div>
          )}

      </div>
      <div className="wf-actions">
        <label style={{ marginRight: "auto", display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-700)", cursor: "pointer" }}><PanelCheckbox checked={recount} onCheckedChange={checked => setRecount(checked)} />Recount past days too</label>
          <PanelButton variant="ghost" size="sm" type="button" disabled={saving} onClick={onClose}>Cancel</PanelButton>
          <PanelButton variant="default" size="sm" type="button" disabled={saving || rows === null} onClick={save}>{saving ? "Saving…" : "Save"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

// Email-only checkout pages: a plain URL list, as many as needed. Every visit to
// them (and the purchases that follow) is reported on the Email report.
function CheckoutPagesModal({ flash, onClose, onSaved }) {
  const [rows, setRows] = useState(null); // [url]
  const [saving, setSaving] = useState(false);
  useEffect(() => {
    api.getEmailCheckoutPages()
      .then(r => setRows(r.pages?.length ? r.pages : [""]))
      .catch(e => { flash(e.message, "err"); setRows([""]); });
  }, []);
  const update = (i, v) => setRows(rs => rs.map((url, j) => j === i ? v : url));
  // Pasting several URLs (one per line or comma-separated) into a row adds them all.
  const paste = (i, e) => {
    const urls = e.clipboardData.getData("text").split(/[\s,]+/).filter(Boolean);
    if (urls.length < 2) return;
    e.preventDefault();
    setRows(rs => [...rs.slice(0, i), ...urls, ...rs.slice(i + 1)]);
  };
  const save = async () => {
    setSaving(true);
    try {
      const r = await api.setEmailCheckoutPages(rows.map(u => u.trim()).filter(Boolean));
      flash(r.pages.length ? `${r.pages.length} checkout page${r.pages.length === 1 ? "" : "s"} saved` : "Checkout pages cleared");
      onSaved && onSaved(); onClose();
    } catch (e) { flash(e.message, "err"); }
    finally { setSaving(false); }
  };
  return (
    <WorkflowPanel title="Email checkout pages" description="Checkout pages that only email links point to. Every visit to these URLs, and any purchase after it, counts on the Email report. Query strings are ignored, so one URL covers every link to that page." onDismiss={onClose} busy={saving}>
      <div className="wf-body">
        {rows === null ? <div style={{ color: "var(--ds-gray-600)" }}>Loading…</div> : (
          <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            {rows.map((url, i) => (
              <div className="repeater-row" key={i} style={{ display: "flex", gap: 8, alignItems: "center" }}>
                <PanelInput aria-label={`Checkout page URL ${i + 1}`} style={{ flex: 1, minWidth: 0 }} placeholder="https://drshumardworkshop.com/checkout-email" value={url} onChange={e => update(i, e.target.value)} onPaste={e => paste(i, e)} />
                <PanelButton variant="ghost" size="icon-sm" type="button" aria-label={`Remove checkout page ${i + 1}`} onClick={() => setRows(rs => rs.filter((_, j) => j !== i))} title="Remove">✕</PanelButton>
              </div>
            ))}
            <PanelButton variant="outline" size="sm" type="button" style={{ alignSelf: "flex-start" }} onClick={() => setRows(rs => [...rs, ""])}>+ Add page</PanelButton>
            <div style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>Tip: paste a list of URLs into any box to add them all at once.</div>
          </div>
        )}
      </div>
      <div className="wf-actions">
        <PanelButton variant="ghost" size="sm" type="button" disabled={saving} onClick={onClose}>Cancel</PanelButton>
        <PanelButton variant="default" size="sm" type="button" disabled={saving || rows === null} onClick={save}>{saving ? "Saving…" : "Save"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function SalesPagesModal({ flash, onClose, onSaved }) {

  const [rows, setRows] = useState(null); // [{ url, label }]
  const [isDefault, setIsDefault] = useState(false);
  const [saving, setSaving] = useState(false);
  useEffect(() => {
    api.getSalesPages()
      .then(r => { setRows(Object.entries(r.map || {}).map(([url, label]) => ({ url, label }))); setIsDefault(!!r.isDefault); })
      .catch(e => { flash(e.message, "err"); setRows([]); });
  }, []);
  const update = (i, k, v) => setRows(rs => rs.map((row, j) => j === i ? { ...row, [k]: v } : row));
  const add = () => setRows(rs => [...(rs || []), { url: "", label: "" }]);
  const remove = (i) => setRows(rs => rs.filter((_, j) => j !== i));
  const save = async () => {
    const map = {};
    for (const r of (rows || [])) { const u = (r.url || "").trim(); const l = (r.label || "").trim(); if (u && l) map[u] = l; }
    setSaving(true);
    try { await api.setSalesPages(map); flash(Object.keys(map).length ? "Sales pages saved" : "Reverted to default"); onSaved && onSaved(); onClose(); }
    catch (e) { flash(e.message, "err"); }
    finally { setSaving(false); }
  };
  return (
    <WorkflowPanel title="Sales pages" description={<>Name each sales/checkout page by its full URL (no query string, e.g. <code>https://drshumardworkshop.com/checkout2</code>). These labels drive the CRM journey, the <strong>Sales pages</strong> column/filter, and AI Insights questions like “how many people hit Sales B”.{isDefault && <span style={{ color: "var(--ds-gray-600)" }}> · currently using the built-in default</span>}</>} onDismiss={onClose} busy={saving}>
      <div className="wf-body">

          {rows === null ? <div style={{ color: "var(--ds-gray-600)" }}>Loading…</div> : (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {rows.map((r, i) => (
                <div className="repeater-row" key={i} style={{ display: "flex", gap: 8, alignItems: "center" }}>
                  <PanelInput aria-label={`Sales page URL ${i + 1}`} style={{ flex: 1, minWidth: 0 }} placeholder="https://drshumardworkshop.com/checkout2" value={r.url} onChange={e => update(i, "url", e.target.value)} />
                  <PanelInput aria-label={`Sales page label ${i + 1}`} style={{ width: 150 }} placeholder="Sales B" value={r.label} onChange={e => update(i, "label", e.target.value)} />
                  <PanelButton variant="ghost" size="icon-sm" type="button" aria-label={`Remove sales page ${i + 1}`} onClick={() => remove(i)} title="Remove">✕</PanelButton>
                </div>
              ))}
              <PanelButton variant="outline" size="sm" type="button" style={{ alignSelf: "flex-start" }} onClick={add}>+ Add page</PanelButton>
              {rows.length === 0 && <div style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>No pages mapped — saving empty reverts to the default (/checkout→Legacy, /checkout1→Sales A, /checkout2→Sales B).</div>}
            </div>
          )}

      </div>
      <div className="wf-actions">
        <PanelButton variant="ghost" size="sm" type="button" disabled={saving} onClick={onClose}>Cancel</PanelButton>
          <PanelButton variant="default" size="sm" type="button" disabled={saving || rows === null} onClick={save}>{saving ? "Saving…" : "Save"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function LensEditor({ lens, onSave, onCancel }) {

  const [name, setName] = useState(lens.name || "");
  const [metrics, setMetrics] = useState((lens.metrics || MK).filter(k => COL_LABELS[k]));
  const [saving, setSaving] = useState(false);
  const toggle = (m) => setMetrics(prev => prev.includes(m) ? prev.filter(x => x !== m) : [...prev, m]);
  const submit = async event => {
    event.preventDefault();
    if (saving || !name.trim() || !metrics.length) return;
    setSaving(true);
    try { await onSave({ id: lens.id, name: name.trim(), metrics }); }
    finally { setSaving(false); }
  };
  return (
    <WorkflowPanel title={lens.id ? "Edit lens" : "Create lens"} description="Choose the columns that appear together in daily records." onDismiss={onCancel} onSubmit={submit} busy={saving}>
      <div className="wf-body">
        <div style={{ marginBottom: 16 }}>
          <label htmlFor="lens-name" style={{ fontSize: 12, fontWeight: 600, color: "var(--ds-gray-800)", display: "block", marginBottom: 6 }}>Lens name</label>
          <PanelInput id="lens-name" value={name} onChange={e => setName(e.target.value)} placeholder="e.g. Funnel Overview" data-dialog-initial-focus required />
        </div>
        <div style={{ marginBottom: 20 }}>
          <label style={{ fontSize: 12, fontWeight: 600, color: "var(--ds-gray-800)", display: "block", marginBottom: 8 }}>Metrics</label>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 6 }}>
            {MK.filter(m => COL_LABELS[m]).map(m => (
              <label key={m} style={{ display: "flex", alignItems: "center", gap: 8, padding: "8px 10px", borderRadius: 8, border: `1px solid ${metrics.includes(m) ? "var(--ds-border-hover)" : "var(--ds-border)"}`, background: metrics.includes(m) ? "var(--ds-blue-100)" : "#fff", cursor: "pointer", fontSize: 13, fontWeight: 500, color: metrics.includes(m) ? "var(--ds-blue-700)" : "var(--ds-gray-700)", transition: "all 0.15s" }}>
                <PanelCheckbox checked={metrics.includes(m)} onCheckedChange={() => toggle(m)} />
                {COL_LABELS[m]}
              </label>
            ))}
          </div>
        </div>
      </div>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" type="button" style={{ flex: 1 }} disabled={saving} onClick={onCancel}>Cancel</PanelButton>
        <PanelButton size="sm" type="submit" style={{ flex: 1 }} disabled={saving || !name.trim() || !metrics.length}>{saving ? "Saving…" : lens.id ? "Update lens" : "Create lens"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function ColumnEditor({ columns, onSave, onCancel, isAdmin }) {

  const [items, setItems] = useState(columns.map(c => ({ ...c })));
  const [pending, setPending] = useState(null);
  const requestInFlight = useRef(false);
  const dragItem = useRef(null);
  const dragOverItem = useRef(null);
  const [dragIdx, setDragIdx] = useState(null);
  const [overIdx, setOverIdx] = useState(null);
  const [statusMsg, setStatusMsg] = useState(null);

  const handleDragStart = (idx) => { dragItem.current = idx; setDragIdx(idx); };
  const handleDragEnter = (idx) => { dragOverItem.current = idx; setOverIdx(idx); };
  const handleDragEnd = () => {
    if (dragItem.current !== null && dragOverItem.current !== null && dragItem.current !== dragOverItem.current) {
      const next = [...items];
      const [dragged] = next.splice(dragItem.current, 1);
      next.splice(dragOverItem.current, 0, dragged);
      setItems(next);
    }
    dragItem.current = null;
    dragOverItem.current = null;
    setDragIdx(null);
    setOverIdx(null);
  };
  const moveItem = (index, delta) => {
    const target = index + delta;
    if (target < 0 || target >= items.length) return;
    setItems(prev => {
      const next = [...prev];
      const [item] = next.splice(index, 1);
      next.splice(target, 0, item);
      return next;
    });
  };

  // Reset = natural MK order, filtered to whatever base columns the current
  // lens shows (so "Reset" doesn't bring hidden columns back).
  const visibleBaseKeys = new Set(columns.filter(c => c.type === "base").map(c => c.key));
  const reset = () => setItems(
    MK.filter(k => COL_LABELS[k] && visibleBaseKeys.has(k))
      .map(k => ({ key: k, label: COL_LABELS[k], type: "base" }))
      .concat(columns.filter(c => c.type === "custom"))
  );
  async function save(propagate = false) {
    if (requestInFlight.current) return;
    requestInFlight.current = true;
    setPending(propagate ? "workspace" : "personal");
    setStatusMsg(null);
    try {
      await onSave(items.map(column => column.key), !propagate);
      if (propagate) {
        const headers = await getAuthHeaders();
        const response = await fetch(`${API_BASE}/api/settings/propagate-col-order`, { method: "POST", headers });
        const data = await response.json();
        if (!response.ok || !data.success) throw new Error(data.error || "The workspace default could not be updated.");
        setStatusMsg({ message: `Column order applied to ${data.updated} user${data.updated === 1 ? "" : "s"}.` });
      }
    } catch (error) {
      setStatusMsg({ error: true, message: error.message || "The column order could not be saved." });
    } finally {
      requestInFlight.current = false;
      setPending(null);
    }
  }
  const CE = {
    item: (isDragging, isOver) => ({ display: "flex", alignItems: "center", gap: 10, padding: "10px 12px", background: isDragging ? "var(--ds-blue-100)" : isOver ? "var(--ds-gray-100)" : "var(--ds-background-200)", border: `1px solid ${isDragging || isOver ? "var(--ds-border-hover)" : "var(--ds-border)"}`, borderRadius: 8, cursor: "grab", transition: "all 150ms ease", opacity: isDragging ? 0.65 : 1, transform: isDragging ? "scale(0.985)" : "scale(1)" }),
    grip: { color: "var(--ds-gray-600)", fontSize: 14, cursor: "grab", userSelect: "none", display: "flex", flexDirection: "column", lineHeight: 0.5, letterSpacing: 2 },
    label: { flex: 1, fontSize: 14, fontWeight: 500, color: "var(--ds-gray-900)" },
    badge: { fontSize: 10, fontWeight: 600, padding: "2px 6px", borderRadius: 4, textTransform: "uppercase", letterSpacing: "0.04em" },
  };
  return (
    <WorkflowPanel title="Edit column order" description="Drag columns or use the move buttons. Day and date stay first." onDismiss={onCancel} busy={!!pending}>
      <div className="wf-body">
        <div className="wf-column-order">
          {items.map((col, i) => (
            <div
 key={col.key}
              draggable={!pending}
 onDragStart={() => handleDragStart(i)}
 onDragEnter={() => handleDragEnter(i)}
 onDragEnd={handleDragEnd}
 onDragOver={e => e.preventDefault()}
 style={CE.item(dragIdx === i, overIdx === i && dragIdx !== i)}
 >
              <span style={CE.grip}>⠿</span>
              <span style={{ color: "var(--ds-gray-600)", fontSize: 12, fontWeight: 600, width: 20, textAlign: "center" }}>{i + 1}</span>
              <span style={CE.label}>{col.label}</span>
              {col.type === "custom" && <span style={{ ...CE.badge, background: "#ECFDF5", color: "#047857" }}>Custom</span>}
              <div style={{ display: "flex", alignItems: "center", gap: 2 }}>
                <PanelButton variant="ghost" size="icon-sm" type="button" draggable={false} aria-label={`Move ${col.label} up`} title="Move up" disabled={!!pending || i === 0} onMouseDown={e => e.stopPropagation()} onClick={() => moveItem(i, -1)}>↑</PanelButton>
                <PanelButton variant="ghost" size="icon-sm" type="button" draggable={false} aria-label={`Move ${col.label} down`} title="Move down" disabled={!!pending || i === items.length - 1} onMouseDown={e => e.stopPropagation()} onClick={() => moveItem(i, 1)}>↓</PanelButton>
              </div>
            </div>
          ))}
        </div>
      </div>
      <div className="wf-actions wf-column-actions">
        {statusMsg && <p className={statusMsg.error ? "wf-error" : undefined} role={statusMsg.error ? "alert" : "status"}>{statusMsg.message}</p>}
        <div><PanelButton type="button" variant="ghost" size="sm" disabled={!!pending} onClick={reset}>Reset to default</PanelButton>
          {isAdmin && <PanelButton type="button" variant="ghost" size="sm" disabled={!!pending} onClick={() => save(true)}>{pending === "workspace" ? "Applying…" : "Set as default for all"}</PanelButton>}
        </div>
        <div><PanelButton type="button" variant="outline" size="sm" disabled={!!pending} onClick={onCancel}>Cancel</PanelButton>
          <PanelButton type="button" size="sm" disabled={!!pending} onClick={() => save()}>{pending === "personal" ? "Saving…" : "Save order"}</PanelButton>
        </div>
      </div>
    </WorkflowPanel>
  );
}

function ForgotPasswordModal({ initialEmail, onCancel, onSent }) {

  const [email, setEmail] = useState(initialEmail || "");
  const [err, setErr] = useState("");
  const [sending, setSending] = useState(false);
  const send = async (e) => {
    e.preventDefault();
    setErr("");
    setSending(true);
    try {
      const { error } = await supabase.auth.resetPasswordForEmail(email.trim(), { redirectTo: window.location.origin });
      if (error) setErr(error.message);
      else onSent(email.trim());
    } finally {
      setSending(false);
    }
  };
  return (
    <WorkflowPanel title="Reset your password" description="Enter your account email to receive a reset link." onDismiss={onCancel} busy={sending} onSubmit={send} dialog>
      <div className="wf-body">
        {err && <div role="alert" className="auth-notice auth-error">{err}</div>}
        <label htmlFor="forgot-email" className="auth-field-label">Email</label>
        <PanelInput id="forgot-email" data-dialog-initial-focus type="email" autoComplete="email" value={email} onChange={e => setEmail(e.target.value)} required className="auth-input" />
      </div>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" disabled={sending} type="button" className="auth-action auth-secondary" onClick={onCancel}>Cancel</PanelButton>
          <PanelButton variant="default" size="sm" type="submit" disabled={sending} aria-busy={sending} className="auth-action auth-primary">{sending ? "Sending…" : "Send reset link"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

const fieldLabel = { display: "block", fontSize: 12, fontWeight: 600, color: "#333", marginBottom: 5 };

// Mirrors the server's event-name normalisation in POST /api/admin/funnels.
const slugEvent = (v) => String(v || "").trim().toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");

function NewFunnelModal({ funnel, onCancel, onCreated }) {

  const [label, setLabel] = useState("");
  const [key, setKey] = useState("");
  const [keyTouched, setKeyTouched] = useState(false);
  const [fbId, setFbId] = useState("");
  const [fbCheck, setFbCheck] = useState(null); // {ok, name} | {ok:false, error}
  const [checkingFb, setCheckingFb] = useState(false);
  const [campaignIds, setCampaignIds] = useState("");
  const [splitTest, setSplitTest] = useState(false);
  // Standard events are individually selectable; milestones are separate.
  const [stdPicked, setStdPicked] = useState(() => new Set(DEFAULT_EVENTS.map(e => e.column_name)));
  // Picked watch milestones, as "min:45" / "pct:25" keys. Default = the 45/60/80-minute preset.
  const [milestonePicks, setMilestonePicks] = useState(() => new Set(["min:45", "min:60", "min:80"]));
  const toggleMilestone = (k, on) => setMilestonePicks(p => { const n = new Set(p); on ? n.add(k) : n.delete(k); return n; });
  const [customEvents, setCustomEvents] = useState([]);
  // Every purchase column known anywhere (defaults + every funnel's own), so the
  // list doesn't depend on which funnel is open.
  const catalog = useMemo(() => {
    const seen = new Map();
    for (const s of [...DEFAULT_SOURCES, ...Object.values(FUNNEL_META).flatMap(m => m.sources || [])]) if (!seen.has(s.source_label)) seen.set(s.source_label, s);
    return [...seen.values()];
  }, []);
  const [picked, setPicked] = useState(() => new Set(["Paid Ads"]));
  const [customs, setCustoms] = useState([]); // [{source_label, display_label}]
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState(null);
  const [copied, setCopied] = useState(false);

  const slugKey = (v) => v.toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^[^a-z]+/, "").replace(/_+$/g, "").slice(0, 21);
  const setFromLabel = (v) => { setLabel(v); if (!keyTouched) setKey(slugKey(v)); };
  const checkFb = async () => {
    if (!fbId.trim()) { setFbCheck(null); return; }
    setCheckingFb(true);
    try { setFbCheck(await api.adminValidateFbAccount(fbId.trim(), funnel)); }
    catch (e) { setFbCheck({ ok: false, error: e.message }); }
    finally { setCheckingFb(false); }
  };
  const submit = async (e) => {
    e.preventDefault();
    setErr("");
    const sources = [
      ...catalog.filter(s => picked.has(s.source_label)).map(s => ({ source_label: s.source_label, display_label: s.display_label })),
      ...customs.filter(c => c.source_label.trim()).map(c => ({ source_label: c.source_label.trim(), display_label: (c.display_label || "").trim() || c.source_label.trim() })),
    ];
    if (!sources.length) { setErr("Pick or add at least one purchase source."); return; }
    const events = [
      ...DEFAULT_EVENTS.filter(e => stdPicked.has(e.column_name)).map(e => ({ event_type: e.column_name, display_label: e.display_label })),
      ...customEvents.filter(e => e.event_type.trim()).map(e => ({ event_type: e.event_type.trim(), display_label: (e.display_label || "").trim() || e.event_type.trim() })),
    ];
    if (!events.length) { setErr("Pick or add at least one event."); return; }
    if (fbId.trim() && !fbCheck?.ok) { setErr("Validate the Facebook ad account first (or clear the field)."); return; }
    setBusy(true);
    try {
      const r = await api.adminCreateFunnel({ key: key.trim(), label: label.trim(), fb_ad_account_id: fbId.trim() || undefined, fb_campaign_ids: fbId.trim() ? campaignIds : undefined, sources, events, milestones: [...milestonePicks].map(k => { const [unit, value] = k.split(":"); return { unit, value: Number(value) }; }), split_test: splitTest }, funnel);
      setResult(r);
      onCreated?.();
    } catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  const copyKey = async () => {
    try { await navigator.clipboard.writeText(result.webhook_api_key); setCopied(true); setTimeout(() => setCopied(false), 2000); } catch {}
  };

  if (result) return (
    <WorkflowPanel title={`Funnel “${result.label}” is live`} onDismiss={onCancel} explicitClose>
      <div className="wf-body">
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 14, lineHeight: 1.5 }}>
          Schema, tables, and dashboard are provisioned{result.fb_ad_account ? <> · Facebook spend syncs from <strong>{result.fb_ad_account.name}</strong>{result.fb_campaigns?.length ? <> (campaigns: {result.fb_campaigns.map(c => c.name).join(", ")})</> : ""}</> : " · no Facebook account linked"}.
          Events: {(result.events || []).map(e => e.display_label).join(", ")} · Purchase columns: {result.columns.map(c => c.display_label).join(", ")}.
        </div>
        {result.manual_step && (
          <div style={{ background: "#FFF4ED", border: "1px solid #F5C6A5", borderRadius: 8, padding: "10px 12px", marginBottom: 14 }}>
            <div style={{ fontSize: 12, fontWeight: 700, color: "#9A3E00", marginBottom: 4 }}>One manual step to activate the dashboard</div>
            <div style={{ fontSize: 12, color: "#7C4A12", lineHeight: 1.5 }}>{result.manual_step}</div>
          </div>
        )}
        <div style={{ background: "#FFF8E6", border: "1px solid #F0D588", borderRadius: 8, padding: "10px 12px", marginBottom: 14 }}>
          <div style={{ fontSize: 12, fontWeight: 700, color: "#7A5B00", marginBottom: 6 }}>Webhook API key — shown only once</div>
          <div style={{ fontSize: 12, fontFamily: "monospace", wordBreak: "break-all", userSelect: "all", marginBottom: 8 }}>{result.webhook_api_key}</div>
          <PanelButton variant="default" size="sm" type="button" onClick={copyKey} >{copied ? "Copied ✓" : "Copy key"}</PanelButton>
        </div>
        <div style={{ border: "1px solid var(--ds-border)", borderRadius: 8, padding: "10px 12px", marginBottom: 16, fontSize: 12, color: "var(--ds-gray-800)", lineHeight: 1.6 }}>
          <div style={{ fontWeight: 700, marginBottom: 4 }}>Webhook setup</div>
          <div><code className="wf-code">POST {window.location.origin}/api/metrics/increment</code> with header <code className="wf-code">X-API-Key</code> and a JSON body incl. <code className="wf-code">email</code>, <code className="wf-code">name</code>, <code className="wf-code">phone</code>.</div>
          <div style={{ marginTop: 6 }}>{(result.events || []).map(e => <div key={e.column_name}>{e.display_label} → <code className="wf-code">"field": "{e.column_name}"</code></div>)}</div>
          {(result.milestones || []).some(m => m.unit === "min") && <div>Minutes stayed → <code className="wf-code">"field": "stayeduntil", "stayeduntil": {result.milestones.filter(m => m.unit === "min").map(m => m.value).join(" | ")}</code></div>}
          {(result.milestones || []).some(m => m.unit === "pct") && <div>Video watched → <code className="wf-code">"field": "watched", "percent": {result.milestones.filter(m => m.unit === "pct").map(m => m.value).join(" | ")}</code></div>}
          {result.split_test && <div>Split test → add <code className="wf-code">"variant": "A"</code> or <code className="wf-code">"B"</code> to registrations (later events inherit it)</div>}
          <div style={{ marginTop: 6 }}>{result.columns.map(c => <div key={c.column_name}>{c.display_label} purchase → <code className="wf-code">"field": "purchases", "source": "{c.source_label}"</code></div>)}</div>
        </div>
      </div>
      <div className="wf-actions">
        <PanelButton variant="default" size="sm" disabled={busy} type="button" style={{ width: "100%" }} onClick={onCancel}>Done</PanelButton>
      </div>
    </WorkflowPanel>
  );

  return (
    <WorkflowPanel title="New funnel" description="Create a workspace with its own events, purchase sources and webhook key." onDismiss={onCancel} busy={busy} onSubmit={submit}>
      <div className="wf-body">
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 14, border: "1px solid #F5B7B7" }}>{err}</div>}
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12, marginBottom: 14 }}>
          <div>
            <label htmlFor="nf-label" style={fieldLabel}>Display name</label>
            <PanelInput id="nf-label" data-dialog-initial-focus value={label} onChange={e => setFromLabel(e.target.value)} required placeholder="YouTube Funnel" />
          </div>
          <div>
            <label htmlFor="nf-key" style={fieldLabel}>Key (schema name)</label>
            <PanelInput id="nf-key" value={key} onChange={e => { setKeyTouched(true); setKey(slugKey(e.target.value)); }} required pattern="[a-z][a-z0-9_]{1,20}" placeholder="youtube" />
          </div>
        </div>
        <div style={{ marginBottom: 14 }}>
          <label htmlFor="nf-fb" style={fieldLabel}>Facebook ad account (optional — pulls daily spend)</label>
          <div style={{ display: "flex", gap: 8 }}>
            <PanelInput id="nf-fb" value={fbId} onChange={e => { setFbId(e.target.value); setFbCheck(null); }} placeholder="act_1234567890" style={{ flex: 1 }} />
            <PanelButton variant="outline" size="sm" type="button" disabled={checkingFb || !fbId.trim()} onClick={checkFb} >{checkingFb ? "Checking…" : "Validate"}</PanelButton>
          </div>
          {fbCheck && (fbCheck.ok
            ? <div style={{ fontSize: 12, color: "#0A7F43", marginTop: 6 }}>✓ {fbCheck.name}</div>
            : <div style={{ fontSize: 12, color: "#C00", marginTop: 6 }}>{fbCheck.error}</div>)}
          <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 4 }}>The system-user token must have access to this account (same Business Manager).</div>
          {fbId.trim() && (
            <div style={{ marginTop: 10 }}>
              <label htmlFor="nf-camps" style={fieldLabel}>Campaign IDs (optional)</label>
              <PanelInput id="nf-camps" value={campaignIds} onChange={e => setCampaignIds(e.target.value)} placeholder="120254030010970725, …" />
              <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 4 }}>Only these campaigns count toward this funnel. Leave blank to count the whole account (minus campaigns other funnels claim) — if the account is shared and the campaign doesn't exist yet, leave the ad account blank too and add both later in Funnel settings.</div>
            </div>
          )}
        </div>
        <div style={{ marginBottom: 14 }}>
          <div style={fieldLabel}>Funnel events</div>
          <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginBottom: 6 }}>Each selected event creates a dashboard column. Its webhook field appears below its name.</div>
          <div className="wf-option-grid">
            {DEFAULT_EVENTS.map(e => (
              <label key={e.column_name} className="wf-option">
                <PanelCheckbox checked={stdPicked.has(e.column_name)} onCheckedChange={checked => setStdPicked(p => { const n = new Set(p); checked ? n.add(e.column_name) : n.delete(e.column_name); return n; })} />
                {e.display_label} <code className="wf-code">field: {e.column_name}</code>
              </label>
            ))}
          </div>
          {[["min", "Minutes stayed", MINUTE_MILESTONE_OPTIONS, v => `${v} min`, "field: stayeduntil"],
            ["pct", "Percent of video watched", PERCENT_MILESTONE_OPTIONS, v => `${v}%`, "field: watched"]].map(([unit, title, options, label, field]) => (
            <fieldset key={unit} className="wf-milestones">
              <legend>{title} <code className="wf-code">{field}</code></legend>
              <div className="wf-option-grid">
                {options.map(v => (
                  <label key={v} className="wf-option">
                    <PanelCheckbox checked={milestonePicks.has(`${unit}:${v}`)} onCheckedChange={checked => toggleMilestone(`${unit}:${v}`, checked)} />
                    {label(v)}
                  </label>
                ))}
              </div>
            </fieldset>
          ))}
          {customEvents.map((e, i) => (
            <div key={i} style={{ marginBottom: 6 }}>
              <div style={{ display: "flex", gap: 8 }}>
                <PanelInput value={e.event_type} aria-label="Event name" onChange={ev => setCustomEvents(cs => cs.map((x, j) => j === i ? { ...x, event_type: ev.target.value } : x))} placeholder='Event name (e.g. "leads")' style={{ flex: 1 }} />
                <PanelInput value={e.display_label} aria-label="Column label" onChange={ev => setCustomEvents(cs => cs.map((x, j) => j === i ? { ...x, display_label: ev.target.value } : x))} placeholder="Column label (optional)" style={{ flex: 1 }} />
                <PanelButton variant="outline" size="sm" type="button" aria-label="Remove event" onClick={() => setCustomEvents(cs => cs.filter((_, j) => j !== i))}>✕</PanelButton>
              </div>
              {slugEvent(e.event_type) && <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 3 }}>Webhooks send <code className="wf-code">field: {slugEvent(e.event_type)}</code></div>}
            </div>
          ))}
          <PanelButton variant="outline" size="sm" type="button" onClick={() => setCustomEvents(cs => [...cs, { event_type: "", display_label: "" }])}>+ Add a custom event</PanelButton>
          <label style={{ display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer", marginTop: 10 }}>
            <PanelCheckbox checked={splitTest} onCheckedChange={checked => setSplitTest(checked)} />
            Split test (A/B) <code className="wf-code">"variant": "A" | "B"</code>
          </label>
        </div>
        <div style={{ marginBottom: 6 }}>
          <div style={fieldLabel}>Purchase columns</div>
          <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginBottom: 6 }}>Send purchases with <code>field: purchases</code>. The source selects the purchase column. Unknown sources count as FB Purchases.</div>
          <div className="wf-option-grid">
            {catalog.map(s => (
              <label key={s.source_label} className="wf-option">
                <PanelCheckbox checked={picked.has(s.source_label)} onCheckedChange={checked => setPicked(p => { const n = new Set(p); checked ? n.add(s.source_label) : n.delete(s.source_label); return n; })} />
                {s.display_label} <code className="wf-code">source: {s.source_label}</code>
              </label>
            ))}
          </div>
          {customs.map((c, i) => (
            <div key={i} style={{ marginBottom: 6 }}>
              <div style={{ display: "flex", gap: 8 }}>
                <PanelInput value={c.source_label} aria-label="Webhook source" onChange={e => setCustoms(cs => cs.map((x, j) => j === i ? { ...x, source_label: e.target.value } : x))} placeholder='Webhook source (e.g. "TikTok")' style={{ flex: 1 }} />
                <PanelInput value={c.display_label} aria-label="Column label" onChange={e => setCustoms(cs => cs.map((x, j) => j === i ? { ...x, display_label: e.target.value } : x))} placeholder="Column label (optional)" style={{ flex: 1 }} />
                <PanelButton variant="outline" size="sm" type="button" aria-label="Remove source" onClick={() => setCustoms(cs => cs.filter((_, j) => j !== i))}>✕</PanelButton>
              </div>
              {c.source_label.trim() && <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 3 }}>Webhooks send <code className="wf-code">field: purchases</code> + <code className="wf-code">source: {c.source_label.trim()}</code></div>}
            </div>
          ))}
          <PanelButton variant="outline" size="sm" type="button" onClick={() => setCustoms(cs => [...cs, { source_label: "", display_label: "" }])}>+ Add a new source</PanelButton>
        </div>
        <div style={{ fontSize: 11, color: "var(--ds-gray-600)", margin: "10px 0 16px" }}>Purchases are always tracked; events and purchase sources define the funnel's own columns. Dashboard, webhooks, editors, and the AI all pick them up automatically.</div>
      </div>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" disabled={busy} type="button" style={{ flex: 1 }} onClick={onCancel}>Cancel</PanelButton>
          <PanelButton variant="default" size="sm" type="submit" disabled={busy} aria-busy={busy} style={{ flex: 1 }}>{busy ? "Provisioning…" : "Create funnel"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function FunnelSettingsModal({ funnel, onCancel, onChanged, onEditPages }) {

  const [loaded, setLoaded] = useState(null); // settings as stored
  const [label, setLabel] = useState("");
  const [fbId, setFbId] = useState("");
  const [campaignIds, setCampaignIds] = useState("");
  const [splitTest, setSplitTest] = useState(false);
  const [pages, setPages] = useState(null); // counted Page Views URLs
  const [since, setSince] = useState("");
  const [err, setErr] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const load = (d) => { setLoaded(d); setLabel(d.label || ""); setFbId(d.fb_ad_account_id || ""); setCampaignIds((d.fb_campaign_ids || []).join(", ")); setSplitTest(!!d.split_test); };
  useEffect(() => { api.adminGetFunnel(funnel).then(load).catch(ex => setErr(ex.message)); }, [funnel]);
  useEffect(() => { api.getRegPageVariants().then(r => setPages(Object.keys(r.map || {}))).catch(() => setPages([])); }, [funnel]);

  const save = async (e) => {
    e.preventDefault();
    setErr(""); setNotice(""); setBusy(true);
    try {
      const r = await api.adminUpdateFunnel({ label: label.trim(), fb_ad_account_id: fbId.trim() || null, fb_campaign_ids: fbId.trim() ? campaignIds : [], split_test: splitTest }, funnel);
      setNotice(`Saved.${r.fb_ad_account_id ? ` Spend syncs from ${r.fb_account_name || r.fb_ad_account_id}${r.fb_campaigns.length ? ` — campaigns: ${r.fb_campaigns.map(c => `${c.name} (${c.status})`).join(", ")}` : " — whole account"}.` : " No Facebook account linked."} Past days keep their old spend until you re-pull below.`);
      load(await api.adminGetFunnel(funnel));
      onChanged?.();
    } catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  const resync = async () => {
    setErr(""); setNotice(""); setBusy(true);
    try {
      const r = await api.adminResyncFunnel(since, funnel);
      setNotice(`Re-pulled ${r.days} day${r.days === 1 ? "" : "s"} (${r.since} → ${r.through}): ${Object.values(r.funnels).map(f => `${f.label} $${f.spend.toLocaleString()}`).join(" · ")}.`);
      onChanged?.();
    } catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  const dirty = loaded && (splitTest !== !!loaded.split_test || label.trim() !== (loaded.label || "") || fbId.trim() !== (loaded.fb_ad_account_id || "") || campaignIds.split(/[\s,]+/).filter(Boolean).join(",") !== (loaded.fb_campaign_ids || []).join(","));

  return (
    <WorkflowPanel title="Funnel settings" description={<>Settings for <strong>{loaded?.label || FUNNEL_META[funnel]?.label || funnel}</strong> · <code>{funnel}</code></>} onDismiss={onCancel} busy={busy} onSubmit={save}>
      <div className="wf-body">
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #F5B7B7" }}>{err}</div>}
        {notice && <div role="status" style={{ background: "#F0FDF4", color: "#166534", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #BBF7D0" }}>{notice}</div>}
        {!loaded ? <div style={{ fontSize: 13, color: "var(--ds-gray-600)", marginBottom: 14 }}>{err ? "" : "Loading…"}</div> : <>
          <div style={{ marginBottom: 14 }}>
            <label htmlFor="fs-label" style={fieldLabel}>Display name</label>
            <PanelInput id="fs-label" data-dialog-initial-focus value={label} onChange={e => setLabel(e.target.value)} required />
          </div>
          <div style={{ marginBottom: 14 }}>
            <label htmlFor="fs-fb" style={fieldLabel}>Facebook ad account</label>
            <PanelInput id="fs-fb" value={fbId} onChange={e => setFbId(e.target.value)} placeholder="act_1234567890 (blank = no Facebook spend)" />
          </div>
          <div style={{ marginBottom: 6 }}>
            <label htmlFor="fs-camps" style={fieldLabel}>Campaign IDs</label>
            <PanelInput id="fs-camps" value={campaignIds} disabled={!fbId.trim()} onChange={e => setCampaignIds(e.target.value)} placeholder={fbId.trim() ? "blank = whole account" : "link an ad account first"} />
            <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 4 }}>Comma-separated. Only these campaigns count toward this funnel; blank counts the whole account minus campaigns other funnels claim. Each id is checked against Meta on save.</div>
          </div>
          {loaded.shared_with?.length > 0 && (
            <div style={{ fontSize: 12, color: "var(--ds-gray-700)", background: "var(--ds-gray-100)", borderRadius: 8, padding: "8px 12px", margin: "10px 0 0" }}>
              Shares {loaded.fb_ad_account_id} with: {loaded.shared_with.map(o => `${o.label} (${o.fb_campaign_ids.length ? `campaigns ${o.fb_campaign_ids.join(", ")}` : "everything else"})`).join(" · ")}
            </div>
          )}
          <div style={{ marginTop: 16 }}>
            <label style={{ display: "flex", alignItems: "flex-start", gap: 8, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer" }}>
              <PanelCheckbox checked={splitTest} onCheckedChange={checked => setSplitTest(checked)} style={{ marginTop: 2 }} />
              <span><strong>Split test (A/B)</strong><br /><span style={{ fontSize: 11, color: "var(--ds-gray-600)" }}>Adds the All / A / B / Undetected toggle and the A/B settings menu (start date, which pages are A or B) to the dashboard. Webhooks tag registrations with <code>"variant": "A"</code> or <code>"B"</code>; later events inherit it by email/phone.</span></span>
            </label>
          </div>
          <div style={{ display: "flex", gap: 10, margin: "16px 0" }}>
            <PanelButton variant="outline" size="sm" disabled={busy} type="button" style={{ flex: 1 }} onClick={onCancel}>Close</PanelButton>
            <PanelButton variant="default" size="sm" type="submit" disabled={busy || !dirty} aria-busy={busy} style={{ flex: 1 }}>{busy ? "Saving…" : "Save"}</PanelButton>
          </div>
          <div style={{ borderTop: "1px solid var(--ds-border)", padding: "14px 0" }}>
            <div style={fieldLabel}>Counted registration pages</div>
            <div style={{ fontSize: 12, color: "var(--ds-gray-700)", marginBottom: 8, wordBreak: "break-all" }}>{pages === null ? "Loading…" : pages.length ? pages.join(" · ") : "Add a page to count tracked visitors."}</div>
            <PanelButton variant="outline" size="sm" type="button" disabled={dirty} title={dirty ? "Save changes first" : ""} onClick={onEditPages}>Edit counted pages</PanelButton>
          </div>
          {loaded.fb_ad_account_id && (
            <div style={{ borderTop: "1px solid var(--ds-border)", paddingTop: 14 }}>
              <div style={fieldLabel}>Re-pull Facebook spend for past days</div>
              <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginBottom: 8 }}>The daily sync only updates today. After changing the account or campaigns, re-pull from the date the change should apply — this also refreshes every funnel sharing the ad account. Up to 120 days.</div>
              <div style={{ display: "flex", gap: 8 }}>
                <PanelInput type="date" aria-label="Re-pull from" value={since} max={new Date().toLocaleDateString("en-CA", { timeZone: "America/Los_Angeles" })} onChange={e => setSince(e.target.value)} style={{ flex: 1 }} />
                <PanelButton variant="outline" size="sm" type="button" disabled={busy || !since || dirty} onClick={resync} title={dirty ? "Save changes first" : ""} >{busy ? "Working…" : "Re-pull spend"}</PanelButton>
              </div>
            </div>
          )}
        </>}
      </div>
    </WorkflowPanel>
  );
}

function ManageColumnsModal({ funnel, onCancel, onChanged }) {

  const [srcLabel, setSrcLabel] = useState("");
  const [dispLabel, setDispLabel] = useState("");
  const [evName, setEvName] = useState("");
  const [evLabel, setEvLabel] = useState("");
  const [err, setErr] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const addEvent = async () => {
    setErr(""); setNotice("");
    setBusy(true);
    try {
      const r = await api.adminAddEventType({ event_type: evName.trim(), display_label: evLabel.trim() || undefined }, funnel);
      setNotice(`Added event "${r.display_label}" (${r.column_name}). ${r.note}`);
      setEvName(""); setEvLabel("");
      onChanged?.();
    } catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  const add = async (e) => {
    e.preventDefault();
    setErr(""); setNotice("");
    setBusy(true);
    try {
      const r = await api.adminAddPurchaseSource({ source_label: srcLabel.trim(), display_label: dispLabel.trim() || undefined }, funnel);
      setNotice(`Added "${r.display_label}" (${r.column_name}). ${r.note}`);
      setSrcLabel(""); setDispLabel("");
      onChanged?.();
    } catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  return (
    <WorkflowPanel title="Manage columns" description={<>Event columns and purchase sources for {FUNNEL_META[funnel]?.label || funnel}. New columns are available immediately to the dashboard and webhooks.</>} onDismiss={onCancel} busy={busy} onSubmit={add}>
      <div className="wf-body">
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #F5B7B7" }}>{err}</div>}
        {notice && <div role="status" style={{ background: "#F0FDF4", color: "#166534", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #BBF7D0" }}>{notice}</div>}
        <div style={{ marginBottom: 14, maxHeight: 200, overflowY: "auto", border: "1px solid var(--ds-border)", borderRadius: 8, padding: "8px 12px" }}>
          <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--ds-gray-600)", padding: "2px 0" }}>Events</div>
          {(FUNNEL_META[funnel]?.events || FUNNEL_EVENTS).map(e => (
            <div key={e.column_name} style={{ display: "flex", justifyContent: "space-between", fontSize: 13, padding: "3px 0" }}>
              <span>{e.display_label}</span>
              <span style={{ color: "var(--ds-gray-500)", fontFamily: "monospace", fontSize: 11 }}>field:{e.column_name}</span>
            </div>
          ))}
          <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--ds-gray-600)", padding: "6px 0 2px", borderTop: "1px solid var(--ds-border)", marginTop: 6 }}>Purchase sources</div>
          {(FUNNEL_META[funnel]?.sources || FUNNEL_SOURCES).map(s => (
            <div key={s.column_name} style={{ display: "flex", justifyContent: "space-between", fontSize: 13, padding: "3px 0" }}>
              <span>{s.display_label}</span>
              <span style={{ color: "var(--ds-gray-500)", fontFamily: "monospace", fontSize: 11 }}>{s.source_label} → {s.column_name}</span>
            </div>
          ))}
        </div>
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr auto", gap: 10, marginBottom: 14, alignItems: "end" }}>
          <div>
            <label htmlFor="ev-name" style={fieldLabel}>New event name</label>
            <PanelInput id="ev-name" value={evName} onChange={e => setEvName(e.target.value)} placeholder='e.g. "leads"' />
          </div>
          <div>
            <label htmlFor="ev-label" style={fieldLabel}>Column label (optional)</label>
            <PanelInput id="ev-label" value={evLabel} onChange={e => setEvLabel(e.target.value)} placeholder="defaults to name" />
          </div>
          <PanelButton variant="default" size="sm" type="button" disabled={busy || !evName.trim()} onClick={addEvent}>Add event</PanelButton>
        </div>
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10, marginBottom: 16 }}>
          <div>
            <label htmlFor="pc-src" style={fieldLabel}>New purchase source (webhook value)</label>
            <PanelInput id="pc-src" data-dialog-initial-focus value={srcLabel} onChange={e => setSrcLabel(e.target.value)} required placeholder='e.g. "TikTok"' />
          </div>
          <div>
            <label htmlFor="pc-disp" style={fieldLabel}>Column label (optional)</label>
            <PanelInput id="pc-disp" value={dispLabel} onChange={e => setDispLabel(e.target.value)} placeholder="defaults to source" />
          </div>
        </div>
      </div>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" disabled={busy} type="button" style={{ flex: 1 }} onClick={onCancel}>Close</PanelButton>
          <PanelButton variant="default" size="sm" type="submit" disabled={busy || !srcLabel.trim()} aria-busy={busy} style={{ flex: 1 }}>{busy ? "Adding…" : "Add column"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function FunnelAccessModal({ funnel, onCancel }) {

  const [rows, setRows] = useState(null);
  const [err, setErr] = useState("");
  const [busyId, setBusyId] = useState(null);
  const [invEmail, setInvEmail] = useState("");
  const [invRole, setInvRole] = useState("viewer");
  const [inviting, setInviting] = useState(false);
  const [invResult, setInvResult] = useState(null);
  const [copied, setCopied] = useState(false);
  const load = async () => {
    try { setRows((await api.adminFunnelUsers(funnel)).users); }
    catch (e) { setErr(e.message); }
  };
  useEffect(() => { load(); /* eslint-disable-next-line */ }, []);
  const setUser = async (u, access, role) => {
    setErr(""); setBusyId(u.id);
    try {
      await api.adminSetFunnelUser({ user_id: u.id, access, role }, funnel);
      setRows(rs => rs.map(r => r.id === u.id ? { ...r, has_access: access, role } : r));
    } catch (e) { setErr(e.message); }
    finally { setBusyId(null); }
  };
  const invite = async (e) => {
    e.preventDefault();
    setErr(""); setInvResult(null); setCopied(false);
    setInviting(true);
    try {
      const r = await api.adminInviteUser({ email: invEmail.trim(), role: invRole }, funnel);
      setInvResult(r);
      setInvEmail("");
      load();
    } catch (ex) { setErr(ex.message); }
    finally { setInviting(false); }
  };
  const copyLink = async () => {
    try { await navigator.clipboard.writeText(invResult.link); setCopied(true); setTimeout(() => setCopied(false), 2000); } catch {}
  };
  return (
    <WorkflowPanel title="Funnel access" description={<>Manage who can open {FUNNEL_META[funnel]?.label || funnel}. Administrators can edit data and workspace settings.</>} onDismiss={onCancel} busy={!!busyId || inviting}>
      <div className="wf-body">
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #F5B7B7" }}>{err}</div>}
        <div style={{ marginBottom: 14, maxHeight: 260, overflowY: "auto", border: "1px solid var(--ds-border)", borderRadius: 8 }}>
          {rows === null ? (
            <div style={{ padding: 14, fontSize: 13, color: "var(--ds-gray-600)" }}>Loading users…</div>
          ) : rows.map(u => (
            <div key={u.id} style={{ display: "flex", alignItems: "center", gap: 10, padding: "7px 12px", borderBottom: "1px solid var(--ds-border)", opacity: busyId === u.id ? 0.5 : 1 }}>
              <label style={{ display: "flex", alignItems: "center", gap: 8, flex: 1, minWidth: 0, cursor: u.is_you ? "not-allowed" : "pointer", fontSize: 13 }}>
                <PanelCheckbox aria-label={`Grant access to ${u.email}`} checked={u.has_access} disabled={u.is_you || busyId === u.id} onCheckedChange={checked => setUser(u, checked, u.role)} />
                <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{u.email}{u.is_you ? " (you)" : ""}</span>
              </label>
              <WorkflowSelect aria-label={`Role for ${u.email}`} value={u.role} disabled={!u.has_access || u.is_you || busyId === u.id} onValueChange={value => setUser(u, true, value)} >
                <PanelSelectItem value="viewer">Viewer</PanelSelectItem>
                <PanelSelectItem value="admin">Admin</PanelSelectItem>
              </WorkflowSelect>
            </div>
          ))}
        </div>
        <div style={fieldLabel}>Invite someone new</div>
        <div style={{ fontSize: 12, color: "var(--ds-gray-600)", marginBottom: 8 }}>They get an email with a link to create their password and sign in.</div>
        {invResult && (
          <div style={{ background: "#F0FDF4", border: "1px solid #BBF7D0", borderRadius: 8, padding: "10px 12px", marginBottom: 10 }}>
            <div style={{ fontSize: 13, color: "#166534", marginBottom: invResult.link ? 6 : 0 }}>{invResult.email} added as {invResult.role}. {invResult.note}</div>
            {invResult.link && <>
              <div style={{ fontSize: 11, fontFamily: "monospace", wordBreak: "break-all", userSelect: "all", marginBottom: 8 }}>{invResult.link}</div>
              <PanelButton variant="default" size="sm" type="button" onClick={copyLink} >{copied ? "Copied ✓" : "Copy set-password link"}</PanelButton>
            </>}
          </div>
        )}
        <form onSubmit={invite} style={{ display: "flex", gap: 8, marginBottom: 16 }}>
          <PanelInput type="email" required value={invEmail} onChange={e => setInvEmail(e.target.value)} placeholder="person@example.com" style={{ flex: 1 }} />
          <WorkflowSelect aria-label="Invited user role" value={invRole} onValueChange={value => setInvRole(value)} >
            <PanelSelectItem value="viewer">Viewer</PanelSelectItem>
            <PanelSelectItem value="admin">Admin</PanelSelectItem>
          </WorkflowSelect>
          <PanelButton variant="default" size="sm" type="submit" disabled={inviting || !invEmail.trim()} >{inviting ? "Sending…" : "Send invite"}</PanelButton>
        </form>
      </div>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" disabled={!!busyId || inviting} type="button" style={{ width: "100%" }} onClick={onCancel}>Done</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function ResetLinkModal({ funnel, onCancel }) {

  const [email, setEmail] = useState("");
  const [result, setResult] = useState(null); // { email, link }
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState(false);
  const [copied, setCopied] = useState(false);
  const generate = async (e) => {
    e.preventDefault();
    setErr(""); setResult(null); setCopied(false);
    setBusy(true);
    try { setResult(await api.adminResetLink(email.trim(), funnel)); }
    catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  const copy = async () => {
    try { await navigator.clipboard.writeText(result.link); setCopied(true); setTimeout(() => setCopied(false), 2000); }
    catch { setErr("Copy failed — select the link text and copy manually."); }
  };
  return (
    <WorkflowPanel title="Password reset link" description="Generate a single-use link to share directly with the user. It expires in about an hour." onDismiss={onCancel} busy={busy} onSubmit={generate} dialog>
      <div className="wf-body">
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 14, border: "1px solid #F5B7B7" }}>{err}</div>}
        <label htmlFor="reset-link-email" style={{ display: "block", fontSize: 13, fontWeight: 500, color: "#333", marginBottom: 6 }}>User's email</label>
        <PanelInput id="reset-link-email" data-dialog-initial-focus type="email" autoComplete="off" value={email} onChange={e => setEmail(e.target.value)} required style={{ width: "100%", marginBottom: 16 }} />
        {result && (
          <div style={{ background: "var(--ds-gray-100)", border: "1px solid var(--ds-border)", borderRadius: 8, padding: "10px 12px", marginBottom: 16 }}>
            <div style={{ fontSize: 12, color: "var(--ds-gray-600)", marginBottom: 6 }}>Reset link for {result.email}</div>
            <div style={{ fontSize: 12, fontFamily: "monospace", wordBreak: "break-all", color: "var(--ds-gray-900)", marginBottom: 10, userSelect: "all" }}>{result.link}</div>
            <PanelButton variant="default" size="sm" type="button" onClick={copy} >{copied ? "Copied ✓" : "Copy link"}</PanelButton>
          </div>
        )}
      </div>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" disabled={busy} type="button" style={{ flex: 1 }} onClick={onCancel}>{result ? "Done" : "Cancel"}</PanelButton>
          <PanelButton variant="default" size="sm" type="submit" disabled={busy} aria-busy={busy} style={{ flex: 1 }}>{busy ? "Generating…" : result ? "Generate another" : "Generate link"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

function Modal({ title, msg, onCancel, onConfirm }) {

  const [pending, setPending] = useState(false);
  const requestInFlight = useRef(false);
  const confirm = async () => {
    if (requestInFlight.current) return;
    requestInFlight.current = true;
    setPending(true);
    try { await onConfirm(); }
    finally { requestInFlight.current = false; setPending(false); }
  };
  return (
    <WorkflowPanel title={title} description={msg} onDismiss={onCancel} busy={pending} dialog alert>
      <div className="wf-actions">
        <PanelButton variant="outline" size="sm" type="button" data-dialog-initial-focus disabled={pending} style={{ flex: 1 }} onClick={onCancel}>Cancel</PanelButton><PanelButton variant="destructive" size="sm" type="button" style={{ flex: 1 }} onClick={confirm} disabled={pending}>{pending ? "Deleting…" : "Delete"}</PanelButton>
      </div>
    </WorkflowPanel>
  );
}

// ─── CRM presentational helpers ──────────────────────────────────────────────
const CRM_STAGE_META = {
  lead:         { label: "Lead",        color: "var(--ds-gray-700)" },
  registration: { label: "Registered",  color: "#1D4ED8" },
  attended:     { label: "Attended",    color: "#0369A1" },
  replay:       { label: "Replay",      color: "#6D28D9" },
  viewedcta:    { label: "Saw CTA",     color: "#A35200" },
  clickedcta:   { label: "Clicked CTA", color: "#0A7F43" },
  purchase:     { label: "Purchased",   color: "#B42318" },
};
const crmTimelineColor = (item) => {
  if (item.kind === "pageview") return item.sales_page ? "#059669" : "var(--ds-gray-600)";
  if (item.kind === "tag") return "#14B8A6";
  const ec = { registrations: "#1D4ED8", attended: "#0369A1", replays: "#6D28D9", viewedcta: "#A35200", clickedcta: "#0A7F43", purchases: "#B42318", stayeduntil: "#4338CA" };
  return ec[item.event_type] || "var(--ds-gray-700)";
};
const crmRelTime = (ts) => {
  const s = (Date.now() - new Date(ts).getTime()) / 1000;
  if (s < 60) return "just now";
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`;
  return `${Math.floor(s / 86400)}d ago`;
};
const crmSourceLabel = (attr) => {
  if (!attr) return null;
  return attr.utm_source || ((attr.fbclid || attr.fbc) ? "facebook" : null) || (attr.gclid ? "google" : null) || (attr.ttclid ? "tiktok" : null) || null;
};
function CrmStageBadge({ stage }) {
  const m = CRM_STAGE_META[stage] || CRM_STAGE_META.lead;
  return <span style={{ fontSize: 11, fontWeight: 650, letterSpacing: "0.01em", color: m.color, background: `color-mix(in srgb, ${m.color} 9%, transparent)`, padding: "3px 8px", borderRadius: 5, whiteSpace: "nowrap" }}>{m.label}</span>;
}
function CrmDetailRows({ rows }) {
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
      {rows.filter(([, v]) => v != null && v !== "").map(([k, v]) => (
        <div key={k} style={{ display: "flex", fontSize: 13, gap: 12 }}>
          <span style={{ color: "var(--ds-gray-600)", minWidth: 110, flexShrink: 0 }}>{k}</span>
          <span style={{ color: "var(--ds-gray-800)", wordBreak: "break-all" }}>{v}</span>
        </div>
      ))}
    </div>
  );
}
function CrmContactModal({ contact, tab, setTab, onClose, isAdmin, onLink }) {

  const c = contact.contact || {};
  const timeline = contact.timeline || [];
  const visits = contact.visits || [];
  const events = contact.events || [];
  const linked = contact.linked || [];
  const attr = c.attribution || {};
  const title = c.name || c.email || "Contact";
  const hasPurchase = events.some(e => e.event_type === "purchases");
  const [linkOpen, setLinkOpen] = useState(false);
  const [linkTo, setLinkTo] = useState("");
  const submitLink = () => {
    const canon = linkTo.trim().toLowerCase();
    if (!canon || !c.email) return;
    onLink(c.email, canon);
    setLinkOpen(false); setLinkTo("");
  };
  return (
    <WorkflowPanel title={title} onDismiss={onClose} wide>
      <div className="wf-body">

            <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 4, flexWrap: "wrap" }}>

              <CrmStageBadge stage={c.stage} />
              {!c.is_tracked && <span style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.06em", color: "var(--ds-gray-600)", background: "var(--ds-gray-100)", padding: "2px 7px", borderRadius: 4 }}>LEGACY</span>}
              {c.is_shared_ip && <span title="Seen on a shared/NAT IP — identity was not auto-merged to avoid fusing strangers" style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.06em", color: "#B91C1C", background: "#FEE2E2", padding: "2px 7px", borderRadius: 4 }}>SHARED IP</span>}
              {linked.length > 0 && <PanelButton variant="outline" size="sm" type="button" title="Other emails or phones fused into this person" onClick={() => setTab("linked")}>+{linked.length} linked</PanelButton>}
            </div>
            <div style={{ fontSize: 13, color: "var(--ds-gray-700)", display: "flex", gap: 12, flexWrap: "wrap" }}>
              {c.email && <span>{c.email}</span>}
              {c.phone && <span>{c.phone}</span>}
            </div>
            {isAdmin && c.email && (
              <div style={{ marginTop: 10 }}>
                {!linkOpen ? (
                  <PanelButton variant="outline" size="sm" type="button" onClick={() => setLinkOpen(true)} title="Attribute this person's events to their real registrant."><I d="M10 13a5 5 0 007.1 0l2-2a5 5 0 00-7.1-7.1l-1.1 1.1M14 11a5 5 0 00-7.1 0l-2 2A5 5 0 0012 20.1l1.1-1.1" size={13} /> Link to registrant</PanelButton>
                ) : (
                  <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                    <PanelInput aria-label="Registrant email to link" autoFocus style={{ minWidth: 0, width: "min(240px, 100%)" }} placeholder="registrant email to attribute to…" value={linkTo} onChange={e => setLinkTo(e.target.value)} onKeyDown={e => { if (e.key === "Enter") submitLink(); }} />
                    <PanelButton variant="default" size="sm" type="button" onClick={submitLink} disabled={!linkTo.trim()}>Link</PanelButton>
                    <PanelButton variant="ghost" size="sm" type="button" onClick={() => { setLinkOpen(false); setLinkTo(""); }}>Cancel</PanelButton>
                  </div>
                )}
              </div>
            )}

        <PanelTabs value={tab} onValueChange={setTab}><PanelTabsList className="wf-contact-tabs" aria-label="Contact details">{[["journey", `Journey (${timeline.length})`], ["clicks", `Clicks (${visits.length})`], ["linked", `Linked (${linked.length})`], ["details", "Details"]].map(([key,label]) => <PanelTabsTrigger key={key} value={key}>{label}</PanelTabsTrigger>)}</PanelTabsList>
          <PanelTabsContent value="journey" className="wf-tabs-content">{timeline.length === 0 ? <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)" }}>No journey events yet.</div> : (
              <div style={{ display: "flex", flexDirection: "column" }}>
                {timeline.map((it, i) => {
                  const color = crmTimelineColor(it);
                  const last = i === timeline.length - 1;
                  return (
                    <div key={i} style={{ display: "flex", gap: 14 }}>
                      <div style={{ display: "flex", flexDirection: "column", alignItems: "center" }}>
                        <div style={{ width: 10, height: 10, borderRadius: "50%", background: color, flexShrink: 0, marginTop: 4 }} />
                        {!last && <div style={{ width: 2, flex: 1, background: "var(--ds-border)", marginTop: 2 }} />}
                      </div>
                      <div style={{ flex: 1, minWidth: 0, paddingBottom: last ? 0 : 18 }}>
                        <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                          <span style={{ fontSize: 13, fontWeight: 600, color: "var(--ds-gray-900)" }}>{it.label}</span>
                          {it.source && <span style={{ fontSize: 11, color: "var(--ds-gray-700)", background: "var(--ds-gray-100)", padding: "1px 6px", borderRadius: 4 }}>{it.source}</span>}
                          <span style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>{crmRelTime(it.ts)}</span>
                        </div>
                        {it.url && <div style={{ fontSize: 12, color: "var(--ds-gray-700)", marginTop: 2, wordBreak: "break-all" }}>{it.url}</div>}
                        <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 2 }}>{new Date(it.ts).toLocaleString("en-US", { month: "short", day: "numeric", year: "numeric", hour: "numeric", minute: "2-digit" })}</div>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}</PanelTabsContent>
          <PanelTabsContent value="clicks" className="wf-tabs-content">{visits.length === 0 ? <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)" }}>{c.is_tracked ? "No page views tracked yet." : "This contact wasn't tracked by shumard.js, so there's no on-site click activity."}</div> : (
              <div style={{ display: "flex", flexDirection: "column" }}>
                {visits.map((v, i) => (
                  <div key={v.id || i} style={{ padding: "12px 0", borderBottom: i < visits.length - 1 ? "1px solid var(--ds-gray-100)" : "none" }}>
                    <div style={{ fontSize: 13, fontWeight: 500, color: "var(--ds-gray-900)", display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>{v.sales_page ? `Visited ${v.sales_page}` : (v.page_title || "Page view")}{v.sales_page && <span style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.03em", color: "#065F46", background: "#D1FAE5", padding: "2px 6px", borderRadius: 4 }}>SALES PAGE</span>}</div>
                    <div style={{ fontSize: 12, color: "var(--ds-gray-700)", wordBreak: "break-all", marginTop: 2 }}>{v.current_url}</div>
                    <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 2 }}>{new Date(v.timestamp).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}{v.referrer_url ? ` · from ${v.referrer_url}` : ""}</div>
                  </div>
                ))}
              </div>
            )}</PanelTabsContent>
          <PanelTabsContent value="linked" className="wf-tabs-content">{linked.length === 0 ? <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)" }}>No other identities linked to this person.<div style={{ fontSize: 12, marginTop: 6 }}>Linked identities appear when the same person is seen under another email/phone on the same browser or IP (e.g. a purchase under a different checkout email).</div></div> : (
              <div style={{ display: "flex", flexDirection: "column" }}>
                <div style={{ fontSize: 12, color: "var(--ds-gray-700)", marginBottom: 12 }}>These identities were fused into this person by the tracker (same browser / IP). Their events and clicks are already merged into the Journey above.</div>
                {linked.map((l, i) => (
                  <div key={i} style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 12, padding: "12px 0", borderBottom: i < linked.length - 1 ? "1px solid var(--ds-gray-100)" : "none" }}>
                    <div style={{ minWidth: 0 }}>
                      <div style={{ fontSize: 13, fontWeight: 500, color: "var(--ds-gray-900)", wordBreak: "break-all" }}>{l.email || l.phone || l.contact_id}</div>
                      {l.email && l.phone && <div style={{ fontSize: 12, color: "var(--ds-gray-700)", marginTop: 2 }}>{l.phone}</div>}
                    </div>
                    <span style={{ flexShrink: 0, fontSize: 10, fontWeight: 700, letterSpacing: "0.06em", padding: "2px 7px", borderRadius: 4, color: l.tracked ? "var(--ds-blue-700)" : "var(--ds-gray-600)", background: l.tracked ? "var(--ds-blue-100)" : "var(--ds-gray-100)" }}>{l.tracked ? "TRACKED" : "EVENT-ONLY"}</span>
                  </div>
                ))}
              </div>
            )}</PanelTabsContent>
          <PanelTabsContent value="details" className="wf-tabs-content">{<div style={{ display: "flex", flexDirection: "column", gap: 20 }}>
              <div>
                <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--ds-gray-600)", marginBottom: 8 }}>Identity</div>
                <CrmDetailRows rows={[["Name", c.name], ["Email", c.email], ["Phone", c.phone], ["First name", c.first_name], ["Last name", c.last_name], ["Tracked", c.is_tracked ? "yes" : "no"], ["Contact ID", c.contact_id]]} />
              </div>
              {Object.keys(attr).filter(k => k !== "extra").length > 0 && (
                <div>
                  <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--ds-gray-600)", marginBottom: 8 }}>Attribution</div>
                  <CrmDetailRows rows={Object.entries(attr).filter(([k]) => k !== "extra").map(([k, v]) => [k, String(v)])} />
                  {attr.extra && Object.keys(attr.extra).length > 0 && <div style={{ marginTop: 6 }}><CrmDetailRows rows={Object.entries(attr.extra).map(([k, v]) => [`extra.${k}`, String(v)])} /></div>}
                </div>
              )}
              {(c.tags || []).length > 0 && (
                <div>
                  <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--ds-gray-600)", marginBottom: 8 }}>Tags</div>
                  <div style={{ display: "flex", gap: 6, flexWrap: "wrap" }}>{c.tags.map(t => <span key={t} style={{ fontSize: 11, background: "var(--ds-gray-100)", color: "var(--ds-gray-800)", padding: "3px 8px", borderRadius: 4 }}>{t}</span>)}</div>
                </div>
              )}
              <div>
                <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--ds-gray-600)", marginBottom: 8 }}>Funnel events ({events.length})</div>
                {events.length === 0 ? <div style={{ fontSize: 13, color: "var(--ds-gray-600)" }}>None</div> : (
                  <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                    {events.map((e, i) => (
                      <div key={e.id || i} style={{ display: "flex", justifyContent: "space-between", fontSize: 13, gap: 12 }}>
                        <span style={{ color: "var(--ds-gray-800)" }}>{e.event_type}{e.metadata && e.metadata.source ? ` · ${e.metadata.source}` : ""}</span>
                        <span style={{ color: "var(--ds-gray-600)", whiteSpace: "nowrap" }}>{new Date(e.event_time).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" })}</span>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            </div>}</PanelTabsContent>
        </PanelTabs>
      </div>
    </WorkflowPanel>
  );
}

function EmailDrillModal({ drill, loading, onClose, onOpenContact }) {

  const clicks = drill.clicks || [];
  const fmtWhen = (ts) => new Date(ts).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
  const fmtGap = (click, buy) => {
    const h = (new Date(buy).getTime() - new Date(click).getTime()) / 3600000;
    if (h < 1) return `${Math.max(1, Math.round(h * 60))}m later`;
    if (h < 48) return `${Math.round(h)}h later`;
    return `${Math.round(h / 24)}d later`;
  };
  return (
    <WorkflowPanel title={drill.title} description={loading ? "Loading email click details…" : <span className="wf-statline"><span><strong>{drill.total_clicks ?? clicks.length}</strong> clicks</span><span><strong>{drill.people ?? "—"}</strong> people</span><span><strong>{drill.buyers ?? "—"}</strong> buyers</span></span>} onDismiss={onClose} wide>
      <div className="wf-body">
        {/* Funnel-stage breakdown — of the people who clicked this source, how far they got */}
        {!loading && drill.funnel && drill.funnel.clickers > 0 && (() => {
          const f = drill.funnel;
          const stages = [
            { key: "clickers", label: "Clicked", color: "#0F766E" },
            { key: "registered", label: "Registered", color: "#1D4ED8" },
            { key: "attended", label: "Attended", color: "#0369A1" },
            { key: "saw_cta", label: "Saw CTA", color: "#A35200" },
            { key: "clicked_cta", label: "Clicked CTA", color: "#0A7F43" },
            { key: "purchased", label: "Purchased", color: "#B42318" },
          ];
          const base = f.clickers || 1;
          return (
            <div style={{ padding: "16px 24px", borderBottom: "1px solid var(--ds-border)", background: "var(--ds-background-200)" }}>
              <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", letterSpacing: "0.05em", color: "var(--ds-gray-700)", marginBottom: 12 }}>Funnel reach of these clickers</div>
              <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
                {stages.map(s => {
                  const v = f[s.key] || 0;
                  const pct = Math.round((v / base) * 100);
                  return (
                    <div key={s.key} style={{ flex: "1 1 110px", minWidth: 100, background: "#fff", border: "1px solid var(--ds-border)", borderRadius: 8, padding: "10px 12px" }}>
                      <div style={{ fontSize: 11, fontWeight: 600, color: s.color, marginBottom: 4 }}>{s.label}</div>
                      <div style={{ display: "flex", alignItems: "baseline", gap: 6 }}>
                        <span style={{ fontSize: 20, fontWeight: 600, color: "var(--ds-gray-900)", fontVariantNumeric: "tabular-nums" }}>{v.toLocaleString()}</span>
                        <span style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>{pct}%</span>
                      </div>
                      <div style={{ height: 3, background: "var(--ds-gray-100)", borderRadius: 2, marginTop: 6, overflow: "hidden" }}>
                        <div style={{ width: `${pct}%`, height: "100%", background: s.color }} />
                      </div>
                    </div>
                  );
                })}
              </div>
              <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 10 }}>% of the {base.toLocaleString()} identified people who clicked. Post‑webinar emails reach people who already registered/attended — this is their overall funnel position.</div>
            </div>
          );
        })()}

          {loading ? (
            <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>Loading…</div>
          ) : clicks.length === 0 ? (
            <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>No email clicks here in this date range.</div>
          ) : (
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 13 }}>
              <thead>
                <tr>{["Person", "Clicked", drill.page ? "Email" : "Landing page", "Bought after"].map((h, i) => <th key={h} style={{ ...S.th, textAlign: i === 1 || i === 3 ? "right" : "left", position: "sticky", top: 0 }}>{h}</th>)}</tr>
              </thead>
              <tbody>
                {clicks.map((c, i) => {
                  const who = c.name || c.email || "Anonymous";
                  let path = c.current_url;
                  try { const u = new URL(c.current_url); path = u.hostname.replace(/^www\./, "") + u.pathname; } catch { }
                  return (
                    <tr key={i} tabIndex={(c.email || c.contact_id) ? 0 : undefined} onClick={() => (c.email || c.contact_id) && onOpenContact(c.email || c.contact_id)} onKeyDown={e => { if ((c.email || c.contact_id) && (e.key === "Enter" || e.key === " ")) { e.preventDefault(); onOpenContact(c.email || c.contact_id); } }} style={{ cursor: (c.email || c.contact_id) ? "pointer" : "default" }} title={c.email ? "Open full journey" : ""}>
                      <td style={{ ...S.td, textAlign: "left" }}>
                        <div style={{ fontWeight: 600, color: "var(--ds-gray-900)" }}>{who}</div>
                        {c.email && c.name && <div style={{ fontSize: 12, color: "var(--ds-gray-700)" }}>{c.email}</div>}
                      </td>
                      <td style={{ ...S.td, textAlign: "right", color: "var(--ds-gray-700)", whiteSpace: "nowrap" }}>{fmtWhen(c.click_ts)}</td>
                      <td style={{ ...S.td, textAlign: "left", color: "var(--ds-gray-700)", maxWidth: 280, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }} title={c.current_url}>{drill.page ? (c.label || "—") : path}</td>
                      <td style={{ ...S.td, textAlign: "right", whiteSpace: "nowrap" }}>
                        {c.purchased_at
                          ? <span style={{ color: "#047857", fontWeight: 600 }}>✓ {fmtGap(c.click_ts, c.purchased_at)}</span>
                          : <span style={{ color: "var(--ds-gray-600)" }}>—</span>}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          )}

{clicks.length >= 500 && <div style={{ padding: "10px 24px", borderTop: "1px solid var(--ds-border)", fontSize: 12, color: "var(--ds-gray-600)" }}>Showing the most recent 500 clicks.</div>}
      </div>
    </WorkflowPanel>
  );
}

function AnalystChat({ fullPage, quickOpen, ...props }) {
  const visible = fullPage || quickOpen;
  const [started, setStarted] = useState(visible);
  useEffect(() => { if (visible) setStarted(true); }, [visible]);
  if (!started && !visible) return null;
  return <InsightsChat {...props} compact={!fullPage} active={visible} />;
}

const emptyMessages = [];

function InsightsChat({ flash, activeFunnel, userId, mode = "insights", compact = false, active = true, onClose, onExpand, onCloseAutoFocus }) {
  // mode="worker" turns this into the admin-only AI Worker: same shell, but it
  // talks to /api/worker/chat (write tools) and keeps its own history slice —
  // both modes share the conversations table, namespaced by id prefix.
  const isWorker = mode === "worker";
  const idPrefix = isWorker ? "work-" : "chat-";
  const brandLabel = isWorker ? "Worker AI" : "Funnel AI";
  const legacyKey = `shumard-chat-ui:v1:${userId}:${activeFunnel}:${mode}`;
  const chatUiStorageKey = isWorker ? legacyKey : `shumard-chat-ui:v2:${userId}:${activeFunnel}:chat`;
  const initialChatUiRef = useRef(null);
  if (initialChatUiRef.current === null) {
    const popupKey = legacyKey + ":popup";
    const saved = isWorker
      ? readChatUiState(legacyKey)
      : readChatUiState(chatUiStorageKey, compact ? popupKey : legacyKey, compact ? legacyKey : popupKey);
    if (saved.activeId && isWorker !== saved.activeId.startsWith("work-")) saved.activeId = null;
    initialChatUiRef.current = saved;
  }
  const [history, setHistory] = useState([]);
  const [activeId, setActiveId] = useState(() => initialChatUiRef.current.activeId);
  const [thread, setThread] = useState(null);
  const [readAttempt, setReadAttempt] = useState(0);
  const chatMsgs = activeId && thread?.id === activeId ? thread.messages ?? emptyMessages : emptyMessages;
  const threadPending = Boolean(activeId && thread?.id !== activeId);
  const threadError = Boolean(activeId && thread?.id === activeId && thread.failed);
  const [drafts, setDrafts] = useState(() => initialChatUiRef.current.drafts);
  const chatInput = drafts[activeId || "new"] || "";
  function writeDraft(id, text) {
    setDrafts(previous => {
      const key = id || "new";
      if ((previous[key] || "") === text) return previous;
      const next = { ...previous };
      if (text) next[key] = text;
      else delete next[key];
      return next;
    });
  }
  const setChatInput = text => writeDraft(activeId, text);
  const [chatLoading, setChatLoading] = useState(false);
  const [historyLoading, setHistoryLoading] = useState(true);
  const [historyError, setHistoryError] = useState(false);
  const historyRequest = useRef(0);
  const chatEndRef = useRef(null);
  // Cache of full conversation messages, keyed by id and stamped with the
  // server's updated_at so we can detect remote edits (other tabs/devices).
  // Shape: { [id]: { msgs, updatedAt } }
  const msgsCache = useRef({});
  const inputRef = useRef(null);
  const activeIdRef = useRef(activeId);
  const saveQueuesRef = useRef({});
  const deletedChatIdsRef = useRef(new Set());
  activeIdRef.current = activeId;

  useEffect(() => {
    try { localStorage.setItem(chatUiStorageKey, JSON.stringify({ activeId, drafts })); } catch {}
  }, [activeId, drafts, chatUiStorageKey]);

  // Auto-grow the composer with its content (ChatGPT-style); snaps back when
  // cleared after send. Capped so long drafts scroll instead of eating the page.
  useEffect(() => {
    const el = inputRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = Math.min(el.scrollHeight, 220) + "px";
  }, [chatInput, compact, active]);

  const loadHistory = useCallback(async () => {
    const request = ++historyRequest.current;
    setHistoryError(false);
    setHistoryLoading(true);
    try {
      const { data } = await api.getConversations(activeFunnel, userId);
      if (request === historyRequest.current) {
        setHistory((data || []).filter(c => isWorker === String(c.id).startsWith("work-") && !deletedChatIdsRef.current.has(c.id)));
      }
    } catch {
      if (request === historyRequest.current) setHistoryError(true);
    } finally {
      if (request === historyRequest.current) setHistoryLoading(false);
    }
  }, [isWorker, activeFunnel, userId]);

  // Load conversation list from Supabase on mount
  useEffect(() => { loadHistory(); }, [loadHistory]);

  // A saved thread can have been deleted on another device.
  useEffect(() => {
    if (historyLoading || historyError || !activeIdRef.current) return;
    const hasSavedChat = history.some(chat => chat.id === activeIdRef.current);
    const hasOptimisticChat = Boolean(msgsCache.current[activeIdRef.current]);
    if (!hasSavedChat && !hasOptimisticChat) {
      activeIdRef.current = null;
      setActiveId(null);
    }
  }, [history, historyError, historyLoading]);

  // Refresh history when the tab regains focus — picks up edits made in
  // other tabs/devices so msgsCache (keyed by updated_at) can invalidate.
  useEffect(() => {
    const onFocus = () => { if (active) loadHistory(); };
    window.addEventListener('focus', onFocus);
    return () => window.removeEventListener('focus', onFocus);
  }, [loadHistory, active]);

  const activeUpdatedAt = history.find(item => item.id === activeId)?.updated_at;
  useEffect(() => {
    if (!activeId) { setThread(null); return; }
    const cached = msgsCache.current[activeId];
    if (cached && (!activeUpdatedAt || cached.updatedAt === activeUpdatedAt)) {
      setThread({ id: activeId, messages: cached.msgs });
      return;
    }
    let cancelled = false;
    setThread(null);
    async function loadThread() {
      try {
        const headers = await getAuthHeaders(activeFunnel, userId);
        const response = await fetch(`${API_BASE}/api/insights/conversations/${encodeURIComponent(activeId)}`, { headers });
        if (!response.ok) throw new Error("Failed to load conversation");
        const { data } = await response.json();
        if (!Array.isArray(data?.messages)) throw new Error("Missing conversation messages");
        if (cancelled || activeIdRef.current !== activeId) return;
        msgsCache.current[activeId] = { msgs: data.messages, updatedAt: data.updated_at || activeUpdatedAt };
        setThread({ id: activeId, messages: data.messages });
      } catch {
        if (!cancelled && activeIdRef.current === activeId) setThread({ id: activeId, failed: true });
      }
    }
    loadThread();
    return () => { cancelled = true; };
  }, [activeId, activeUpdatedAt, activeFunnel, userId, readAttempt]);

  // Auto-scroll
  useEffect(() => { chatEndRef.current?.scrollIntoView({ behavior: "smooth" }); }, [chatMsgs, chatLoading]);

  const saveChat = (id, msgs) => {
    if (deletedChatIdsRef.current.has(id)) return;
    const title = msgs.find(m => m.role === "user")?.content?.slice(0, 50) || "New chat";
    const stamp = new Date().toISOString();
    // Stamp the cache and the optimistic history row with the same updated_at
    // so the selection effect sees them as in sync.
    msgsCache.current[id] = { msgs, updatedAt: stamp };
    setHistory(prev => {
      const existing = prev.find(c => c.id === id);
      if (existing) {
        return prev.map(c => c.id === id ? { ...c, title, updated_at: stamp } : c);
      }
      return [{ id, title, updated_at: stamp }, ...prev];
    });
    // Serialize writes per conversation so a slower user-only save cannot
    // overwrite the later response-complete version.
    const previousSave = saveQueuesRef.current[id] || Promise.resolve();
    saveQueuesRef.current[id] = previousSave
      .catch(() => {})
      .then(() => deletedChatIdsRef.current.has(id) ? undefined : api.saveConversation(id, title, msgs, activeFunnel, userId))
      .catch(e => console.error('Save chat error:', e.message));
  };

  const newChat = () => {
    if (chatLoading) return;
    activeIdRef.current = null;
    setActiveId(null);
    setThread(null);
    writeDraft(null, "");
    requestAnimationFrame(() => requestAnimationFrame(() => inputRef.current?.focus()));
  };

  const deleteChat = (id) => {
    deletedChatIdsRef.current.add(id);
    setHistory(prev => prev.filter(c => c.id !== id));
    delete msgsCache.current[id];
    writeDraft(id, "");
    if (activeId === id) { activeIdRef.current = null; setActiveId(null); setThread(null); }
    const previousSave = saveQueuesRef.current[id] || Promise.resolve();
    saveQueuesRef.current[id] = previousSave
      .catch(() => {})
      .then(() => api.deleteConversation(id, activeFunnel, userId))
      .catch(e => {
        deletedChatIdsRef.current.delete(id);
        loadHistory();
        flash(e.message, "err");
      });
  };

  const starters = [
    "What trends do you see this week?",
    "How can we improve CTA conversion?",
    "Summarize today's performance",
    "What's our cost per acquisition trend?",
    "Compare this week vs last week",
  ];

  const sendMessage = async (text) => {
    const msg = text || chatInput.trim();
    if (!msg || chatLoading || threadPending || threadError) return;

    const chatId = activeId || `${idPrefix}${Date.now()}`;
    if (!activeId) { activeIdRef.current = chatId; setActiveId(chatId); }

    const newMsgs = [...chatMsgs, { role: "user", content: msg }];
    setThread({ id: chatId, messages: newMsgs });
    setChatInput("");
    setChatLoading(true);
    saveChat(chatId, newMsgs);

    try {
      const { reply } = await (isWorker ? api.workerChat(newMsgs, activeFunnel, userId) : api.chat(newMsgs, activeFunnel, userId));
      const fullMsgs = [...newMsgs, { role: "assistant", content: reply }];
      if (deletedChatIdsRef.current.has(chatId)) return;
      if (activeIdRef.current === chatId) setThread({ id: chatId, messages: fullMsgs });
      saveChat(chatId, fullMsgs);
    } catch (e) {
      flash(e.message, "err");
      // Leave the failure in the thread — a toast alone reads as "no response".
      const errMsgs = [...newMsgs, { role: "assistant", content: `⚠️ ${e.message}` }];
      if (deletedChatIdsRef.current.has(chatId)) return;
      if (activeIdRef.current === chatId) setThread({ id: chatId, messages: errMsgs });
      saveChat(chatId, errMsgs);
    } finally {
      setChatLoading(false);
    }
  };

  const fmtTime = (ts) => {
    const d = new Date(ts);
    const now = new Date();
    const diff = now - d;
    if (diff < 60000) return "Just now";
    if (diff < 3600000) return `${Math.floor(diff / 60000)}m ago`;
    if (diff < 86400000) return `${Math.floor(diff / 3600000)}h ago`;
    if (diff < 604800000) return d.toLocaleDateString("en-US", { weekday: "short" });
    return d.toLocaleDateString("en-US", { month: "short", day: "numeric" });
  };

  const quickPrompts = isWorker ? [
    { letter: "S", color: "#0A7F43", label: "Add a Sale", prompt: "I need to add a sale that the webhooks missed. Ask me for the buyer's email, the source, and when it happened — then record it and verify it landed on the right day." },
    { letter: "F", color: "#C2410C", label: "Fix a Day", prompt: "The numbers for a specific day look wrong. Ask me which day and what's off, check the underlying data, and fix it." },
    { letter: "A", color: "#6D28D9", label: "Recent Actions", prompt: "Show me the most recent worker actions from the audit log." },
  ] : [
    { letter: "W", color: "#1D4ED8", label: "Weekly Recap", prompt: "Summarize this week's performance and call out anything unusual." },
    { letter: "F", color: "#C2410C", label: "Funnel Health", prompt: "Walk me through the funnel step by step and flag where we're losing the most people." },
    { letter: "T", color: "#6D28D9", label: "Trend Analyst", prompt: "What trends do you see in the last 14 days of metrics?" },
  ];

  const shareChat = async () => {
    if (chatMsgs.length === 0) { flash("Start a chat first", "err"); return; }
    const text = chatMsgs.map(m => `**${m.role === "user" ? "You" : brandLabel}:** ${m.content}`).join("\n\n");
    try { await navigator.clipboard.writeText(text); flash("Chat copied to clipboard", "ok"); }
    catch { flash("Copy failed", "err"); }
  };

  const sourceLabel = activeFunnel ? (FUNNEL_META[activeFunnel]?.label || activeFunnel.charAt(0).toUpperCase() + activeFunnel.slice(1)) : "Select Source";

  const conversation = <Suspense fallback={<ConversationLoading />}><Conversation brandLabel={brandLabel} isWorker={isWorker} compact={compact} sourceLabel={sourceLabel} quickPrompts={quickPrompts}
    history={history} historyLoading={historyLoading} historyError={historyError} retryHistory={loadHistory} activeId={activeId} openChat={id => { activeIdRef.current = id; setActiveId(id); }}
    deleteChat={deleteChat} newChat={newChat} shareChat={shareChat} chatMsgs={chatMsgs} chatLoading={chatLoading}
    chatInput={chatInput} setChatInput={setChatInput} sendMessage={sendMessage} inputRef={inputRef} chatEndRef={chatEndRef}
    threadPending={threadPending} threadError={threadError} retryThread={() => setReadAttempt(value => value + 1)}
    onClose={onClose} onExpand={onExpand} /></Suspense>;
  if (!compact) return conversation;
  return <Sheet open={active} onOpenChange={open => { if (!open) onClose(); }}>
    <SheetContent className="v4-quick-sheet" showCloseButton={false} aria-describedby={undefined} onCloseAutoFocus={onCloseAutoFocus}>
      <SheetTitle className="sr-only">Quick insights</SheetTitle>
      {conversation}
    </SheetContent>
  </Sheet>;
}

const S = {
  th: { padding: "12px", textAlign: "center", verticalAlign: "middle", fontSize: 12, fontWeight: 600, color: "var(--ds-gray-700)", borderBottom: "1px solid var(--ds-border)", background: "var(--ds-background-200)", whiteSpace: "normal", overflowWrap: "break-word", lineHeight: 1.35 },
  td: { padding: "9px 12px", borderBottom: "1px solid var(--ds-rule)", verticalAlign: "middle", textAlign: "center" },
  toast: { position: "fixed", bottom: 24, right: 24, background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", borderRadius: 10, padding: "12px 16px", display: "flex", alignItems: "center", gap: 10, boxShadow: "var(--ds-shadow-menu)", fontSize: 13, fontWeight: 500, color: "var(--ds-gray-900)", zIndex: 300, maxWidth: 420 },
};
