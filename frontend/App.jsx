// ============================================================================
// Dr Shumard Analytics — Production Frontend (Redesigned)
// Connects to Express API. No window.storage.
// ============================================================================

import { useState, useEffect, useLayoutEffect, useCallback, useMemo, useRef } from "react";
import PerformanceSummary from "./PerformanceSummary.jsx";
import VariantComparison from "./VariantComparison.jsx";
import { buildVariantComparison } from "./variant-comparison-data.js";
import { AD_LINK_CLICKS, TRACKED_VISITORS, trafficMetricLabel } from "./traffic-metrics.js";
import { dayTime, periodLabel, reportingDays, reportingWindow, summarizeMetricDays } from "./reporting-period.js";
import DatePicker from "react-datepicker";
import "react-datepicker/dist/react-datepicker.css";
import "./report-views.css";
import "./workspace-shell.css";
import DailyRecords from "./DailyRecords.jsx";
import RecordDetails from "./RecordDetails.jsx";
import RecordDatePicker from "./RecordDatePicker.jsx";
import "./daily-performance.css";
import "./report-navigation.css";
import { parse, startOfMonth, endOfMonth } from "date-fns";
import { createClient } from "@supabase/supabase-js";
import { ThinkingOrb } from "thinking-orbs";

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
const readChatUiState = (key) => {
  try {
    const parsed = JSON.parse(localStorage.getItem(key) || "{}");
    return {
      activeId: typeof parsed.activeId === "string" ? parsed.activeId : null,
      draft: typeof parsed.draft === "string" ? parsed.draft : "",
    };
  } catch { return { activeId: null, draft: "" }; }
};

const getAuthHeaders = async (funnel = getActiveFunnel()) => {
  const { data: { session } } = await supabase.auth.getSession();
  const headers = { "Content-Type": "application/json", "X-Funnel": funnel };
  if (session?.access_token) headers["Authorization"] = `Bearer ${session.access_token}`;
  return headers;
};

// For unauthenticated GETs that still need funnel scoping (metrics, events, etc.)
const getFunnelHeaders = () => ({ "X-Funnel": getActiveFunnel() });

// Parse MM/DD/YYYY → Date at midnight (component-based, no browser TZ dependency)
const parseMDate = (d) => { const [m, dy, y] = d.split('/').map(Number); return new Date(y, m - 1, dy); };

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
  async chat(messages, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/insights/chat`, { method: "POST", headers, body: JSON.stringify({ messages }) });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Chat failed: ${res.status}`); }
    return res.json();
  },
  async workerChat(messages, funnel) {
    const headers = await getAuthHeaders(funnel);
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
  async getConversations(funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/insights/conversations`, { headers });
    if (!res.ok) throw new Error(`Failed to fetch conversations: ${res.status}`);
    return res.json();
  },
  async saveConversation(id, title, messages, funnel) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/insights/conversations/${id}`, { method: "PUT", headers, body: JSON.stringify({ title, messages }) });
    if (!res.ok) throw new Error(`Failed to save conversation: ${res.status}`);
    return res.json();
  },
  async deleteConversation(id, funnel) {
    const headers = await getAuthHeaders(funnel);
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
  async getEmailReport(funnel, signal) {
    const headers = await getAuthHeaders(funnel);
    const res = await fetch(`${API_BASE}/api/crm/email-report`, { headers, signal });
    if (!res.ok) throw new Error(`Failed to fetch email report: ${res.status}`);
    return res.json();
  },
  async getEmailReportClicks(source) {
    const headers = await getAuthHeaders();
    const res = await fetch(`${API_BASE}/api/crm/email-report/clicks?source=${encodeURIComponent(source)}`, { headers });
    if (!res.ok) throw new Error(`Failed to fetch clicks: ${res.status}`);
    return res.json();
  },
};

function getLocalKey() {
  return localStorage.getItem("dr-shumard-api-key") || "";
}

// ─── Date Helpers (LA timezone) ──────────────────────────────────────────────
const getLADate = () => new Date().toLocaleDateString("en-US", { timeZone: "America/Los_Angeles", year: "numeric", month: "2-digit", day: "2-digit" });
const getLADay = (d) => { try { const [m, dy, y] = d.split("/").map(Number); return new Date(y, m - 1, dy).toLocaleDateString("en-US", { weekday: "long" }); } catch { return ""; } };
const getLADayShort = (d) => { try { const [m, dy, y] = d.split("/").map(Number); return new Date(y, m - 1, dy).toLocaleDateString("en-US", { weekday: "short" }); } catch { return ""; } };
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
let FUNNEL_MILESTONES = true;
const FUNNEL_META = {}; // funnel key → { label, has_fb, sources, events, webinar_milestones } from /api/me/funnels
const MK_HEAD = ["fb_spend", "fb_link_clicks", "reg_page_visits"];
const MILESTONE_COLS = ["stayed_45", "stayed_60", "stayed_80"];
const STATIC_COL_LABELS = { fb_spend: "FB Spend", fb_link_clicks: AD_LINK_CLICKS, reg_page_visits: TRACKED_VISITORS, registrations: "Registrations", attended: "Attended", replays: "Replays", viewedcta: "Viewed CTA", clickedcta: "Clicked CTA", stayed_45: "45 min", stayed_60: "60 min", stayed_80: "80 min", total_purchases: "Total Purchases" };
const MK = [];
const COL_LABELS = {};
function applyFunnelColumns(meta) {
  if (meta) {
    if (Array.isArray(meta.sources) && meta.sources.length) FUNNEL_SOURCES = meta.sources;
    if (Array.isArray(meta.events) && meta.events.length) FUNNEL_EVENTS = meta.events;
    if (meta.webinar_milestones !== undefined) FUNNEL_MILESTONES = !!meta.webinar_milestones;
  }
  MK.length = 0;
  MK.push(...MK_HEAD, ...FUNNEL_EVENTS.map(e => e.column_name), "purchases", ...FUNNEL_SOURCES.map(s => s.column_name), ...(FUNNEL_MILESTONES ? MILESTONE_COLS : []), "total_purchases");
  Object.keys(COL_LABELS).forEach(k => delete COL_LABELS[k]);
  Object.assign(
    COL_LABELS,
    Object.fromEntries(FUNNEL_EVENTS.map(e => [e.column_name, e.display_label])),
    STATIC_COL_LABELS,
    Object.fromEntries(FUNNEL_SOURCES.map(s => [s.column_name, s.display_label]))
  );
  if (!FUNNEL_MILESTONES) for (const k of MILESTONE_COLS) delete COL_LABELS[k];
}
applyFunnelColumns(null);
const DEFAULT_HIDDEN = [];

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
  ...(FUNNEL_MILESTONES ? [
    { key: "stayed_45", label: "45 min", defaultFormat: "number" },
    { key: "stayed_60", label: "60 min", defaultFormat: "number" },
    { key: "stayed_80", label: "80 min", defaultFormat: "number" },
  ] : []),
  { key: "total_purchases", label: "Total Purchases (alt)", defaultFormat: "number" },
];
const evalFormula = (f, row, ctx = {}) => { try { let e = f.trim(); for (const k of MK) e = e.replace(new RegExp(`\\b${k}\\b`, "gi"), String(Number(row[k]) || 0)); for (const [k, v] of Object.entries(ctx)) e = e.replace(new RegExp(`\\b${k.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, "gi"), String(Number(v) || 0)); if (/[^0-9+\-*/().%\s]/.test(e)) return null; e = e.replace(/[_%]/g, m => m === '%' ? '/100*' : ''); const r = Function('"use strict"; return (' + e + ")")(); return isFinite(r) ? Math.round(r * 100) / 100 : null; } catch { return null; } };
const fmtVal = (v, fmt) => v === null ? "\u2014" : fmt === "percent" ? `${v}%` : fmt === "currency" ? `$${v.toLocaleString("en-US", { minimumFractionDigits: 2 })}` : v.toLocaleString("en-US", { maximumFractionDigits: 2 });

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
      const re = new RegExp(`\\b${other.name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, "i");
      if (re.test(cm.formula)) {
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
const FullScreenLoading = ({ label }) => (
  <div style={{ display: "flex", alignItems: "center", justifyContent: "center", minHeight: "100dvh" }}>
    <div role="status" aria-live="polite" aria-label={label} style={{ textAlign: "center" }}>
      <ThinkingOrb state="breathing" size={64} speed={0.75} theme="light" aria-hidden="true" style={{ display: "block", margin: "0 auto 16px" }} />
      <div style={{ color: "var(--ds-gray-700)", fontSize: 13, fontWeight: 500 }}>{label}</div>
    </div>
  </div>
);
const fn = "'Geist',-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif";
const mono = "'Geist Mono',ui-monospace,SFMono-Regular,Menlo,monospace";
const unavailableMetric = (
  <span className="unavailable-metric" title="Data unavailable for this day">
    <span aria-hidden="true">—</span><span className="sr-only">Data unavailable for this day</span>
  </span>
);
const DATE_FILTER_OPTIONS = [
  { value: "all", label: "All dates" },
  { value: "today", label: "Today" },
  { value: "yesterday", label: "Yesterday" },
  { value: "7", label: "Last 7 days" },
  { value: "30", label: "Last 30 days" },
  { value: "mtd", label: "This Month" },
  { value: "qtd", label: "Quarter to date" },
  { value: "ytd", label: "Year to date" },
  { value: "months", label: "Months" },
  { value: "custom", label: "Custom range" },
];

const getSummaryRowValue = (card, row, customs) => {
  if (String(card.key).startsWith("cm:")) {
    const metric = customs.find(custom => `cm:${custom.id}` === card.key);
    if (!metric) return null;
    return evalAllCustoms(customs, row)[metric.name] ?? null;
  }
  return row[card.key] == null ? null : Number(row[card.key]);
};

function GeistSelect({ value, options, onChange, ariaLabel, className = "", icon }) {
  const [open, setOpen] = useState(false);
  const rootRef = useRef(null);
  const triggerRef = useRef(null);
  const optionRefs = useRef([]);
  const selectedIndex = Math.max(0, options.findIndex(option => option.value === value));
  const selectedOption = options[selectedIndex] || options[0];

  useEffect(() => {
    if (!open) return;
    const focusFrame = requestAnimationFrame(() => optionRefs.current[selectedIndex]?.focus());
    const handlePointerDown = (event) => {
      if (!rootRef.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener("pointerdown", handlePointerDown);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener("pointerdown", handlePointerDown);
    };
  }, [open, selectedIndex]);

  const selectOption = (option) => {
    onChange(option.value);
    setOpen(false);
    requestAnimationFrame(() => triggerRef.current?.focus());
  };

  const openFromKeyboard = (event) => {
    if (["ArrowDown", "ArrowUp", "Enter", " "].includes(event.key)) {
      event.preventDefault();
      setOpen(true);
    }
  };

  const handleOptionKeyDown = (event, index) => {
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      setOpen(false);
      triggerRef.current?.focus();
      return;
    }
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      selectOption(options[index]);
      return;
    }
    let nextIndex = null;
    if (event.key === "ArrowDown") nextIndex = (index + 1) % options.length;
    if (event.key === "ArrowUp") nextIndex = (index - 1 + options.length) % options.length;
    if (event.key === "Home") nextIndex = 0;
    if (event.key === "End") nextIndex = options.length - 1;
    if (nextIndex !== null) {
      event.preventDefault();
      optionRefs.current[nextIndex]?.focus();
    }
  };

  return (
    <div ref={rootRef} className={`geist-select${open ? " is-open" : ""}${className ? ` ${className}` : ""}`} onBlur={event => {
      if (focusLeftPicker(event)) setOpen(false);
    }}>
      <button
        ref={triggerRef}
        type="button"
        className="geist-select-trigger"
        aria-label={`${ariaLabel}: ${selectedOption?.label || ""}`}
        aria-haspopup="listbox"
        aria-expanded={open}
        onClick={() => setOpen(current => !current)}
        onKeyDown={openFromKeyboard}
      >
        {icon && <I d={icon} size={14} />}
        <span className="geist-select-value">{selectedOption?.label}</span>
        <I d="M6 9l6 6 6-6" size={12} />
      </button>
      {open && (
        <div className="geist-select-menu" role="listbox" aria-label={ariaLabel}>
          {options.map((option, index) => (
            <button
              key={option.value}
              ref={element => { optionRefs.current[index] = element; }}
              type="button"
              role="option"
              aria-selected={option.value === value}
              tabIndex={option.value === value ? 0 : -1}
              className={`geist-select-option${option.value === value ? " is-selected" : ""}`}
              onClick={() => selectOption(option)}
              onKeyDown={(event) => handleOptionKeyDown(event, index)}
            >
              <span>{option.label}</span>
              {option.value === value && <I d="M5 12l4 4L19 6" size={14} sw={2} />}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

function focusLeftPicker(event) {
  const next = event.relatedTarget;
  // WebKit can focus the surrounding main on touch before delivering the option's click.
  // Actual taps outside the picker also have their own pointerdown handler.
  return next instanceof Element && !event.currentTarget.contains(next) && !next.contains(event.currentTarget);
}

function GeistDateRangePicker({ filter, onChange, range, selectedDays = false }) {
  const [open, setOpen] = useState(false);
  const [draftFilter, setDraftFilter] = useState(filter);
  const [draftRange, setDraftRange] = useState(range);
  const rootRef = useRef(null);
  const triggerRef = useRef(null);
  const panelRef = useRef(null);

  useEffect(() => {
    if (!open) return;
    const focusFrame = requestAnimationFrame(() => panelRef.current?.querySelector("button")?.focus());
    const handlePointerDown = (event) => {
      if (!rootRef.current?.contains(event.target)) setOpen(false);
    };
    const handleKeyDown = (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        setOpen(false);
        triggerRef.current?.focus();
      }
    };
    document.addEventListener("pointerdown", handlePointerDown);
    document.addEventListener("keydown", handleKeyDown);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener("pointerdown", handlePointerDown);
      document.removeEventListener("keydown", handleKeyDown);
    };
  }, [open]);

  const openPicker = () => {
    setDraftFilter(selectedDays ? "" : filter);
    setDraftRange(range);
    setOpen(true);
  };

  const selectPreset = (option) => {
    if (option.value === "custom" || option.value === "months") {
      setDraftFilter(option.value);
      return;
    }
    onChange(option.value);
    setOpen(false);
    requestAnimationFrame(() => triggerRef.current?.focus());
  };

  const applyCustomRange = () => {
    if (!draftRange[0] || !draftRange[1]) return;
    onChange("custom", draftRange);
    setOpen(false);
    requestAnimationFrame(() => triggerRef.current?.focus());
  };

  // Month range → 1st of the first month through the last day of the last month.
  // A single clicked month (no end yet) means just that month.
  const applyMonthRange = () => {
    if (!draftRange[0]) return;
    onChange("custom", [startOfMonth(draftRange[0]), endOfMonth(draftRange[1] || draftRange[0])]);
    setOpen(false);
    requestAnimationFrame(() => triggerRef.current?.focus());
  };

  const cancelPicker = () => {
    setOpen(false);
    requestAnimationFrame(() => triggerRef.current?.focus());
  };

  const label = (() => {
    if (selectedDays) return "Choose date range";
    if (filter !== "custom") return DATE_FILTER_OPTIONS.find(option => option.value === filter)?.label || "Date range";
    if (!range[0] || !range[1]) return "Custom range";
    const formatDate = (date) => date.toLocaleDateString("en-US", { month: "short", day: "numeric" });
    return `${formatDate(range[0])} – ${formatDate(range[1])}`;
  })();

  return (
    <div ref={rootRef} className={`geist-date-picker${open ? " is-open" : ""}${draftFilter === "custom" || draftFilter === "months" ? " shows-calendar" : ""}`} onBlur={event => {
      if (focusLeftPicker(event)) setOpen(false);
    }}>
      <button
        ref={triggerRef}
        type="button"
        className="geist-date-picker-trigger"
        aria-label={`Date range: ${label}`}
        aria-haspopup="dialog"
        aria-expanded={open}
        onClick={() => open ? setOpen(false) : openPicker()}
        onKeyDown={(event) => {
          if (!open && ["ArrowDown", "Enter", " "].includes(event.key)) {
            event.preventDefault();
            openPicker();
          }
        }}
      >
        <I d="M8 7V3m8 4V3m-9 8h10M5 21h14a2 2 0 002-2V7a2 2 0 00-2-2H5a2 2 0 00-2 2v12a2 2 0 002 2z" size={14} />
        <span>{label}</span>
        <I d="M6 9l6 6 6-6" size={12} />
      </button>
      {open && (
        <div ref={panelRef} className="geist-date-picker-panel" role="dialog" aria-label="Choose a date range">
          <div className="geist-date-presets" role="group" aria-label="Date range presets">
            {DATE_FILTER_OPTIONS.map(option => (
              <button key={option.value} type="button" aria-pressed={draftFilter === option.value} className={draftFilter === option.value ? "is-selected" : ""} onClick={() => selectPreset(option)}>
                <span>{option.label}</span>
                {draftFilter === option.value && <I d="M5 12l4 4L19 6" size={14} sw={2} />}
              </button>
            ))}
          </div>
          {draftFilter === "custom" && (
            <div className="geist-date-calendar">
              <DatePicker inline selectsRange startDate={draftRange[0]} endDate={draftRange[1]} onChange={(update) => setDraftRange(update)} />
              <div className="geist-date-actions">
                <button type="button" className="geist-date-cancel" onClick={cancelPicker}>Cancel</button>
                <button type="button" className="geist-date-apply" disabled={!draftRange[0] || !draftRange[1]} onClick={applyCustomRange}>Apply range</button>
              </div>
            </div>
          )}
          {draftFilter === "months" && (
            <div className="geist-date-calendar">
              <DatePicker inline selectsRange showMonthYearPicker startDate={draftRange[0]} endDate={draftRange[1]} onChange={(update) => setDraftRange(update)} />
              <div className="geist-date-actions">
                <button type="button" className="geist-date-cancel" onClick={cancelPicker}>Cancel</button>
                <button type="button" className="geist-date-apply" disabled={!draftRange[0]} onClick={applyMonthRange}>Apply months</button>
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function SplitTestSettings({ start, onStartNow, onClear, onRegPages }) {
  const [open, setOpen] = useState(false);
  const rootRef = useRef(null);
  const triggerRef = useRef(null);
  const panelRef = useRef(null);

  useEffect(() => {
    if (!open) return;
    const focusFrame = requestAnimationFrame(() => panelRef.current?.querySelector("button")?.focus());
    const handlePointerDown = (event) => {
      if (!rootRef.current?.contains(event.target)) setOpen(false);
    };
    const handleKeyDown = (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        setOpen(false);
        triggerRef.current?.focus();
      }
    };
    document.addEventListener("pointerdown", handlePointerDown);
    document.addEventListener("keydown", handleKeyDown);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener("pointerdown", handlePointerDown);
      document.removeEventListener("keydown", handleKeyDown);
    };
  }, [open]);

  const runAndClose = (action) => {
    triggerRef.current?.focus();
    setOpen(false);
    action();
  };
  const formattedStart = start
    ? new Date(start).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })
    : "All time";

  return (
    <div ref={rootRef} className={`split-test-settings${open ? " is-open" : ""}`} onBlur={e => { if (e.relatedTarget && !rootRef.current?.contains(e.relatedTarget)) setOpen(false); }}>
      <button ref={triggerRef} type="button" className="split-test-trigger" aria-label="A/B test settings" title="A/B test settings" aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen(current => !current)}>
        <I d="M4 7h10M18 7h2M4 17h2m4 0h10M14 4v6M8 14v6" size={14} />
        <span className="split-test-label-desktop">A/B settings</span>
        <span className="split-test-label-mobile" aria-hidden="true">A/B</span>
        <I d="M6 9l6 6 6-6" size={12} />
      </button>
      {open && (
        <div ref={panelRef} className="split-test-popover" role="dialog" aria-label="A/B test settings">
          <div className="split-test-popover-header"><strong>Split-test settings</strong><span>Earlier test traffic is excluded from A/B reports; totals are unaffected.</span></div>
          <div className="split-test-current"><span>A/B from</span><strong>{formattedStart}</strong></div>
          <div className="split-test-popover-actions">
            <button type="button" onClick={() => runAndClose(onStartNow)}>Start now</button>
            {start && <button type="button" onClick={() => runAndClose(onClear)}>Clear</button>}
          </div>
          <div className="split-test-popover-divider" />
          <button type="button" className="split-test-reg-pages" onClick={() => runAndClose(onRegPages)}><span><strong>Registration pages</strong><small>Map landing-page URLs to A/B variants.</small></span><I d="M9 18l6-6-6-6" size={14} /></button>
        </div>
      )}
    </div>
  );
}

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

function useEscapeKey(onClose) {
  const closeRef = useRef(onClose);
  closeRef.current = onClose;
  useEffect(() => {
    const handleKey = (event) => {
      if (event.key === "Escape") closeRef.current?.();
    };
    document.addEventListener("keydown", handleKey);
    return () => document.removeEventListener("keydown", handleKey);
  }, []);
}

function useDialogFocus() {
  const dialogRef = useRef(null);
  useEffect(() => {
    const previousFocus = document.activeElement;
    const appLayout = document.querySelector(".app-layout");
    const previousAriaHidden = appLayout?.getAttribute("aria-hidden");
    const wasInert = appLayout?.hasAttribute("inert");
    appLayout?.setAttribute("inert", "");
    appLayout?.setAttribute("aria-hidden", "true");

    const dialog = dialogRef.current;
    const getFocusable = () => dialog ? [...dialog.querySelectorAll(
      'button:not(:disabled), [href], input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex="-1"])'
    )].filter(el => !el.hasAttribute("hidden")) : [];
    const focusFrame = requestAnimationFrame(() => {
      const preferred = dialog?.querySelector("[data-dialog-initial-focus], [autofocus]");
      (preferred || dialog)?.focus();
    });
    const trapFocus = (event) => {
      if (event.key !== "Tab") return;
      const focusable = getFocusable();
      if (!focusable.length) {
        event.preventDefault();
        dialog?.focus();
        return;
      }
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && (document.activeElement === first || document.activeElement === dialog)) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener("keydown", trapFocus);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener("keydown", trapFocus);
      if (appLayout) {
        if (!wasInert) appLayout.removeAttribute("inert");
        if (previousAriaHidden === null) appLayout.removeAttribute("aria-hidden");
        else appLayout.setAttribute("aria-hidden", previousAriaHidden);
      }
      if (previousFocus instanceof HTMLElement) previousFocus.focus();
    };
  }, []);
  return dialogRef;
}

function closeHeaderMenus() {
  document.querySelectorAll("details.mast-disclosure[open]").forEach(menu => { menu.open = false; });
}

const recordLayouts = [
  { value: "list", label: "List", icon: "M8 6h12M8 12h12M8 18h12M4 6h.1M4 12h.1M4 18h.1" },
  { value: "board", label: "Board", icon: "M3 4h7v7H3zM14 4h7v7h-7zM3 15h7v5H3zM14 15h7v5h-7z" },
];

function RecordLayout({ compact, mode, onChange }) {
  if (compact) {
    const current = recordLayouts.find(layout => layout.value === mode) || recordLayouts[0];
    return <label className="record-layout-picker">
      <I d={current.icon} size={16} /><span>{current.label}</span><I d="m7 10 5 5 5-5" size={14} />
      <select aria-label="Record layout" value={current.value} onChange={event => onChange(event.target.value)}>
        {recordLayouts.map(layout => <option key={layout.value} value={layout.value}>{layout.label}</option>)}
      </select>
    </label>;
  }
  return <div className="record-layout-switch" role="group" aria-label="Record layout">
    {recordLayouts.map(layout => <button type="button" key={layout.value} aria-pressed={mode === layout.value} onClick={() => onChange(layout.value)}>
      <I d={layout.icon} size={15} />{layout.label}
    </button>)}
  </div>;
}

function RecordToolbar({ compact, variant, lens, datePicker, layout, children }) {
  const [open, setOpen] = useState(false);
  const trigger = useRef(null);
  const applied = [variant !== "all" && (variant === "undetected" ? "Undetected" : "Variant " + variant), lens.id !== "default-all" && lens.name].filter(Boolean);
  return <div className="records-toolbar">
    {datePicker}
    {compact ? <button type="button" ref={trigger} className="records-filter-toggle"
      aria-label={open ? "Close record filters" : `Record filters and settings${applied.length ? ", " + applied.join(", ") : ""}`}
      aria-expanded={open} aria-controls="records-filter-controls" onClick={() => setOpen(value => !value)}>
      <I size={16} d={open ? "m5 12 4 4L19 6" : "M3 7h10m4 0h4M3 17h3m4 0h11M13 4v6M7 14v6"} />
      {open ? "Done" : "Filters"}{!open && applied.length > 0 && <span>{applied.length}</span>}
    </button> : children}
    {layout}
    {compact && applied.length > 0 && !open && <span className="records-filter-context">{applied.join(" · ")}</span>}
    {compact && <div id="records-filter-controls" className="records-filter-controls" hidden={!open}
      onKeyDown={event => {
        if (event.key !== "Escape" || event.defaultPrevented || event.target.closest('[role="dialog"]')) return;
        setOpen(false);
        trigger.current?.focus();
      }}>
      {children}
    </div>}
  </div>;
}

function HeaderDropdown({ label, trigger, className = "", active = false, children }) {
  return (
    <details className={`mast-disclosure ${className}${active ? " has-current" : ""}`} name="mast-navigation"
      onBlur={event => {
        if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false;
      }}
      onKeyDown={event => {
        const menu = event.currentTarget;
        const trigger = menu.querySelector("summary");
        if (event.defaultPrevented) return;
        if (event.key === "Escape" && menu.open) {
          event.preventDefault();
          event.stopPropagation();
          menu.open = false;
          trigger.focus();
          return;
        }
        if (event.target.closest(".geist-select")) return;
        const direction = { ArrowDown: 1, ArrowUp: -1 }[event.key];
        if (!direction && !["Home", "End"].includes(event.key)) return;
        const onTrigger = event.target === trigger;
        if (!menu.open && !(onTrigger && direction)) return;
        menu.open = true;
        const items = [...menu.querySelectorAll(".mast-panel button:not(:disabled)")].filter(item => item.tabIndex >= 0);
        if (!items.length) return;
        event.preventDefault();
        const index = items.indexOf(event.target);
        if (event.key === "Home" || (onTrigger && direction === 1)) items[0].focus();
        else if (event.key === "End" || onTrigger) items[items.length - 1].focus();
        else items[(index + direction + items.length) % items.length].focus();
      }}
    >
      <summary aria-label={label}>{trigger}</summary>
      <div className="mast-panel">{children}</div>
    </details>
  );
}

function ShumardMark() {
  return <img className="mast-mark" src="/shumard.svg" alt="" width="30" height="30" />;
}

export default function App() {
  const isMobile = useIsMobile();
  const isCompactNav = useIsMobile(1080);
  const compactRecordTools = useIsMobile(960);
  const [quickInsightsOpen, setQuickInsightsOpen] = useState(false);
  const mainRef = useRef(null);
  const quickChatTriggerRef = useRef(null);
  const [session, setSession] = useState(null);
  const [userRole, setUserRole] = useState(null);
  const roleRequestRef = useRef(0);
  const [activeFunnel, setActiveFunnelState] = useState(() => getActiveFunnel());
  const [allowedFunnels, setAllowedFunnels] = useState([activeFunnel]);
  const [variantFilter, setVariantFilter] = useState("all"); // 'all' | 'A' | 'B' | 'undetected' — split-test toggle (funnels with variant data)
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
  const [view, setView] = useState("dash");
  const previousView = useRef(view);
  const [viewMode, setViewMode] = useState("list");
  const [reportScope, setReportScope] = useState(null);
  const [reportTab, setReportTab] = useState("records");
  const [analysisMode, setAnalysisMode] = useState("trends");
  const [analysisRecord, setAnalysisRecord] = useState(null);
  const analysisTabRef = useRef(null);
  const reportScroll = useRef({ records: 0, analysis: 0 });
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
  if (activityConfig?.webinar_milestones ?? true) eventTypes.set("stayeduntil", "Webinar milestones");
  const activityFilter = eventTypes.has(evFilter) ? evFilter : "";
  const currentActivity = activityResult?.funnel === activeFunnel && activityResult.type === activityFilter ? activityResult : null;
  const events = currentActivity?.rows || [];
  const reportDetailRequest = useRef(0);
  useEffect(() => {
    if (evFilter !== activityFilter) setEvFilter(activityFilter);
  }, [evFilter, activityFilter]);
  useEffect(() => {
    setActivityResult(null);
    if (view !== "events") return;
    const controller = new AbortController();
    api.getEvents(activeFunnel, activityFilter, controller.signal).then(response => {
      if (!controller.signal.aborted) setActivityResult({ funnel: activeFunnel, type: activityFilter, rows: response.data || [] });
    }).catch(() => {
      if (!controller.signal.aborted) setActivityResult({ funnel: activeFunnel, type: activityFilter, error: "Activity could not be loaded." });
    });
    return () => controller.abort();
  }, [view, activeFunnel, activityFilter]);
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
  const [crmLoading, setCrmLoading] = useState(true);
  const [crmError, setCrmError] = useState("");
  const [crmRevision, setCrmRevision] = useState(0);
  const [crmContact, setCrmContact] = useState(null);
  const [crmContactTab, setCrmContactTab] = useState("journey");
  const [emailReport, setEmailReport] = useState(null);
  const [emailReportLoading, setEmailReportLoading] = useState(true);
  const [emailReportError, setEmailReportError] = useState("");
  const [emailReportRevision, setEmailReportRevision] = useState(0);
  const [emailDrill, setEmailDrill] = useState(null);        // { source, ...clicks } or null
  const [emailDrillLoading, setEmailDrillLoading] = useState(false);
  const [lenses, setLenses] = useState([]);
  const [lensesLoaded, setLensesLoaded] = useState(false);
  const [activeLensId, setActiveLensId] = useState("default-all");
  const [lensMenuOpen, setLensMenuOpen] = useState(false);
  const [lensEditing, setLensEditing] = useState(null); // null | { id?, name, metrics }
  const [summaryCards, setSummaryCards] = useState(DEFAULT_SUMMARY_CARDS);
  const [summaryEditorOpen, setSummaryEditorOpen] = useState(false);
  const lensMenuRef = useRef(null);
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
  useEffect(() => { if (!splitOn) setVariantFilter("all"); }, [activeFunnel, splitOn]);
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
  const [colOrder, setColOrder] = useState(null);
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

  const saveColOrder = async (keys) => {
    setColOrder(keys);
    try {
      const headers = await getAuthHeaders();
      await fetch(`${API_BASE}/api/me/preferences`, { method: "PUT", headers, body: JSON.stringify({ preferences: { col_order: keys } }) });
    } catch { }
  };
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
      if (lens.id) {
        await fetch(`${API_BASE}/api/lenses/${lens.id}`, { method: "PUT", headers, body: JSON.stringify({ name: lens.name, metrics: lens.metrics }) });
      } else {
        await fetch(`${API_BASE}/api/lenses`, { method: "POST", headers, body: JSON.stringify({ name: lens.name, metrics: lens.metrics }) });
      }
      await fetchLenses();
      setLensEditing(null);
      flash(lens.id ? "Lens updated" : "Lens created");
    } catch (e) { flash(e.message, "err"); }
  };
  const deleteLens = async (id) => {
    try {
      const headers = await getAuthHeaders();
      await fetch(`${API_BASE}/api/lenses/${id}`, { method: "DELETE", headers });
      if (activeLensId === id) setActiveLensId("default-all");
      await fetchLenses();
      flash("Lens deleted");
    } catch (e) { flash(e.message, "err"); }
  };
  const setDefaultLens = async (id) => {
    try {
      const headers = await getAuthHeaders();
      await fetch(`${API_BASE}/api/me/preferences`, { method: "PUT", headers, body: JSON.stringify({ preferences: { default_lens_id: id } }) });
      flash("Default lens set");
    } catch { /* silent */ }
  };
  useEffect(() => {
    const h = (e) => {
      if (lensMenuRef.current && !lensMenuRef.current.contains(e.target)) setLensMenuOpen(false);
      document.querySelectorAll("details.mast-disclosure[open]").forEach(menu => {
        if (!menu.contains(e.target)) menu.removeAttribute("open");
      });
    };
    document.addEventListener("pointerdown", h);
    return () => document.removeEventListener("pointerdown", h);
  }, []);
  useEffect(() => {
    if (view === previousView.current) return;
    previousView.current = view;
    closeHeaderMenus();
    setQuickInsightsOpen(false);
    mainRef.current?.focus({ preventScroll: true });
    window.scrollTo(0, 0);
  }, [view]);
  useEffect(() => { closeHeaderMenus(); }, [isCompactNav]);
  const tt = useRef(null);

  const flash = useCallback((msg, type = "ok") => { if (tt.current) clearTimeout(tt.current); setToast({ msg, type }); tt.current = setTimeout(() => setToast(null), 3000); }, []);

  const dataRequestRef = useRef(null);
  const loadData = useCallback(async (poll = false) => {
    if (poll && dataRequestRef.current) return;
    const request = Symbol();
    dataRequestRef.current = request;
    try {
      const [mRes, cRes] = await Promise.all([api.getMetrics(400, 0), api.getCustomMetrics()]);
      if (dataRequestRef.current !== request) return;
      setMetrics(mRes.data || []);
      setCustoms(cRes.data || []);
    } catch (e) {
      if (dataRequestRef.current !== request) return;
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
      if (s) fetchRole(s.access_token);
      else setAuthLoading(false);
    });
    const { data: { subscription } } = supabase.auth.onAuthStateChange((_event, s) => {
      if (_event === "PASSWORD_RECOVERY") setRecoveryMode(true);
      setSession(s);
      if (s) fetchRole(s.access_token);
      else { roleRequestRef.current += 1; setUserRole(null); setAuthLoading(false); }
    });
    return () => subscription.unsubscribe();
  }, []);

  const fetchRole = async (token) => {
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

      // ── Step 2: Now safely call /api/me with a valid funnel ─────────
      const res = await fetch(`${API_BASE}/api/me`, {
        headers: { Authorization: `Bearer ${token}`, "X-Funnel": active },
      });
      if (superseded()) return;
      if (res.ok) {
        const data = await res.json();
        if (superseded()) return;
        setUserRole(data.role || "viewer");
        if (data.preferences?.default_lens_id) setActiveLensId(data.preferences.default_lens_id);
        if (data.preferences?.col_order) setColOrder(data.preferences.col_order);
        else if (data.default_col_order) setColOrder(data.default_col_order);
        if (Array.isArray(data.preferences?.summary_cards)) {
          setSummaryCards(data.preferences.summary_cards.map(card => ({ ...card, label: trafficMetricLabel(card.key, card.label) })));
        }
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
    lensRequestRef.current = null;
    setLoading(true);
    setMetrics([]);
    setCustoms([]);
    setLenses([]);
    setLensesLoaded(false);
    setActiveLensId("default-all");
    setColOrder(null);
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
  }, [activeFunnel, allowedFunnels]);

  const isAdmin = userRole === "admin";
  useEffect(() => {
    if (userRole === "viewer" && ["entry", "custom", "custom-list", "query", "worker"].includes(view)) setView("dash");
  }, [userRole, view]);

  // Debounce searches, and discard the previous workspace or filter's request.
  useEffect(() => {
    if (view !== "crm") return;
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
  }, [view, activeFunnel, crmSearch, crmStage, crmOffset, crmSalesPage, crmRevision]);

  useEffect(() => {
    if (view !== "crm") return;
    const controller = new AbortController();
    api.getCrmStats(activeFunnel, controller.signal).then(stats => {
      if (!controller.signal.aborted) setCrmStats(stats);
    }).catch(() => { if (!controller.signal.aborted) setCrmStats(null); });
    return () => controller.abort();
  }, [view, activeFunnel, crmRevision]);
  useEffect(() => {
    if (view !== "crm" || salesPages) return;
    const controller = new AbortController();
    api.getSalesPages(activeFunnel, controller.signal).then(pages => {
      if (!controller.signal.aborted) setSalesPages(pages);
    }).catch(() => {});
    return () => controller.abort();
  }, [view, activeFunnel, salesPages]);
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
  useEffect(() => {
    if (view !== "emailreport") return;
    const controller = new AbortController();
    setEmailReportLoading(true);
    setEmailReportError("");
    api.getEmailReport(activeFunnel, controller.signal).then(report => {
      if (!controller.signal.aborted) setEmailReport(report);
    }).catch(() => {
      if (!controller.signal.aborted) {
        setEmailReport(null);
        setEmailReportError("The email report could not be loaded for this workspace.");
      }
    }).finally(() => { if (!controller.signal.aborted) setEmailReportLoading(false); });
    return () => controller.abort();
  }, [view, activeFunnel, emailReportRevision]);
  const closeEmailDrill = () => {
    reportDetailRequest.current += 1;
    setEmailDrill(null);
  };
  const openEmailDrill = async (source) => {
    const request = ++reportDetailRequest.current;
    setEmailDrillLoading(true);
    setEmailDrill({ source, clicks: [] });
    try {
      const result = await api.getEmailReportClicks(source);
      if (request === reportDetailRequest.current) setEmailDrill(result);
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
    closeHeaderMenus();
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

  useEffect(() => { loadData(); fetchLenses(); }, [loadData]);
  useEffect(() => { const i = setInterval(() => loadData(true), 30000); return () => clearInterval(i); }, [loadData]);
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
  const funnelMountedRef = useRef(false);
  useEffect(() => {
    if (!funnelMountedRef.current) { funnelMountedRef.current = true; return; }
    setReportScope(null);
    setAnalysisRecord(null);
    reportScroll.current = { records: 0, analysis: 0 };
    setVariantFilter("all");
    setAnalysisMode("trends");
    setReportTab("records");
    if (session?.access_token) fetchRole(session.access_token);
    loadData();
    fetchLenses();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeFunnel]);

  const refreshWebhook = useCallback(async () => {
    flash("Refreshing spend data…", "ok");
    try {
      const res = await fetch(`${API_BASE}/api/refresh`, { method: "POST" });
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
      const res = await fetch(`${API_BASE}/api/refresh-date`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ date: iso }) });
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

  // Resolve the active split-test variant CLIENT-SIDE: each row carries a
  // `variants` breakdown (expand=variants), so toggling A/B/undetected merges
  // that bucket's counts over the row — no refetch, no flicker. Custom metrics
  // then evaluate against the selected variant's own numbers (e.g. attendance %
  // = attended_A / registrations_A). 'all' uses the row as-is.
  const viewMetrics = variantFilter === "all"
    ? metrics
    : metrics.map(m => (m.variants && m.variants[variantFilter]) ? { ...m, ...m.variants[variantFilter] } : m);

  const today = getLADate();
  // The opening views have their own defaults until someone chooses a period.
  const dateFilter = reportScope?.filter ?? "30";
  const dateRange = reportScope?.range ?? [null, null];
  const reportPeriod = reportingWindow(dateFilter, dateRange, today, metrics);
  const recordDateRange = reportScope && dateFilter !== "all" ? reportPeriod : null;
  const tableRows = recordDateRange ? viewMetrics.filter(row => {
    const time = dayTime(row.date);
    return time >= recordDateRange.start && time <= recordDateRange.end;
  }) : viewMetrics;
  // The spend boundary belongs to the full variant history.
  const spendStart = inVariantView ? [...viewMetrics].reverse().find(r => r.fb_spend != null)?.date : null;

  const showingComparison = view === "dash" && reportTab === "analysis" && comparingVariants;
  const showingTrends = view === "dash" && reportTab === "analysis" && !comparingVariants;
  const comparisonData = useMemo(() => showingComparison ? buildVariantComparison({
    rows: metrics, period: reportPeriod, selectedDates, testStart: abTestStart,
    cards: summaryCards, baseMetrics: summaryMetricOptions(), customs, evaluateCustoms: evalAllCustoms,
  }) : null, [showingComparison, activeFunnel, metrics, reportPeriod.start, reportPeriod.end, selectedDates, abTestStart, summaryCards, customs]);
  const dayPairs = showingTrends ? reportingDays(viewMetrics, selectedDates, reportPeriod) : [];
  const effectiveRows = dayPairs.filter(d => d.row).map(d => d.row).reverse();

  // Toggle/extend selection. Shift-click extends from the anchor row to the
  // clicked row across the currently visible rows; plain click toggles.
  const toggleRowSelection = useCallback((date, shiftKey) => {
    const previousAnchor = selectionAnchorRef.current;
    selectionAnchorRef.current = date;
    const anchorIndex = shiftKey && previousAnchor !== date ? tableRows.findIndex(row => row.date === previousAnchor) : -1;
    const dateIndex = anchorIndex === -1 ? -1 : tableRows.findIndex(row => row.date === date);
    setSelectedDates(prev => {
      const next = new Set(prev);
      if (dateIndex !== -1) {
        const start = Math.min(anchorIndex, dateIndex);
        const end = Math.max(anchorIndex, dateIndex);
        for (let i = start; i <= end; i++) next.add(tableRows[i].date);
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
    reportScroll.current = { records: 0, analysis: 0 };
  }

  function changeReportTab(next, fromSelection = false) {
    if (next === reportTab) return;
    reportScroll.current[reportTab] = window.scrollY;
    if (fromSelection) reportScroll.current.analysis = 0;
    setReportTab(next);
  }

  function jumpToRecord(row, outsideRange) {
    if (outsideRange) changeReportScope("all");
    requestAnimationFrame(() => {
      const button = mainRef.current?.querySelector(`[data-record-date="${row.date}"]`);
      button?.focus({ preventScroll: true });
      button?.scrollIntoView({ block: "center" });
    });
  }

  useLayoutEffect(() => {
    window.scrollTo(0, reportScroll.current[reportTab]);
  }, [reportTab]);
  useEffect(() => { clearSelection(); }, [activeFunnel, clearSelection]);

  const saveSummaryCards = async (cards) => {
    const headers = await getAuthHeaders();
    const result = await fetch(`${API_BASE}/api/me/preferences`, {
      method: "PUT", headers, body: JSON.stringify({ preferences: { summary_cards: cards } }),
    });
    if (!result.ok) throw new Error("Couldn’t save your summary cards. Please try again.");
    setSummaryCards(cards);
    setSummaryEditorOpen(false);
    flash("Summary cards updated");
  };

  const formatSummaryVal = (val, format) => {
    if (format === "currency") return val.toLocaleString("en-US", { style: "currency", currency: "USD" });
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

  // Auth loading
  if (authLoading) return (
    <div style={S.app}><style>{CSS}</style>
      <FullScreenLoading label="Preparing your workspace…" />
    </div>
  );

  // Set-new-password screen — arriving via a recovery link signs the person in
  // with a one-time session; they MUST set a password here before the dashboard.
  if (session && recoveryMode) return (
    <div style={S.app}><style>{CSS}</style>
      <main className="auth-shell">
        <form onSubmit={handleSetPassword} className="login-form">
          <div className="auth-heading">
            <span className="auth-mark" aria-label="Shumard" role="img"><ShumardMark /></span>
            <h1>{LANDED_FROM_INVITE ? "Create your password" : "Set a new password"}</h1>
            <p>{LANDED_FROM_INVITE ? "You've been invited to the dashboard — choose a password for " : "for "}{session.user?.email}</p>
          </div>
          {pwError && <div role="alert" className="auth-notice auth-error">{pwError}</div>}
          <div className="auth-field">
            <label htmlFor="new-password">New password</label>
            <AuthPasswordInput id="new-password" visibilityLabel="Show new password" aria-describedby="auth-password-hint" autoComplete="new-password" value={newPass} onChange={e => setNewPass(e.target.value)} required minLength={8} className="auth-input" />
          </div>
          <div className="auth-field">
            <label htmlFor="new-password-2">Confirm new password</label>
            <AuthPasswordInput id="new-password-2" visibilityLabel="Show confirmation password" aria-describedby="auth-password-hint" autoComplete="new-password" value={newPass2} onChange={e => setNewPass2(e.target.value)} required minLength={8} className="auth-input" />
          </div>
          <button type="submit" disabled={pwSubmitting} aria-busy={pwSubmitting} className="auth-action auth-primary">{pwSubmitting ? "Saving…" : "Save password"}</button>
          <p id="auth-password-hint" className="auth-hint">At least 8 characters. You'll stay signed in after saving.</p>
        </form>
      </main>
    </div>
  );

  // Login screen
  if (!session) return (
    <div style={S.app}><style>{CSS}</style>
      <main className="auth-shell">
        <form onSubmit={handleLogin} className="login-form">
          <div className="auth-heading">
            <span className="auth-mark" aria-label="Shumard" role="img"><ShumardMark /></span>
            <h1>Welcome back</h1>
            <p>Sign in to Shumard Analytics</p>
          </div>
          {authNotice && <div role="status" className="auth-notice">{authNotice}</div>}
          {authError && <div role="alert" className="auth-notice auth-error">{authError}</div>}
          <div className="auth-field">
            <label htmlFor="auth-email">Email</label>
            <input id="auth-email" type="email" autoComplete="email" value={authEmail} onChange={e => setAuthEmail(e.target.value)} required className="auth-input" />
          </div>
          <div className="auth-field">
            <label htmlFor="auth-password">Password</label>
            <AuthPasswordInput id="auth-password" visibilityLabel="Show password" autoComplete="current-password" value={authPass} onChange={e => setAuthPass(e.target.value)} required className="auth-input" />
          </div>
          <button type="submit" disabled={authSubmitting} aria-busy={authSubmitting} className="auth-action auth-primary">{authSubmitting ? "Signing in…" : "Sign in"}</button>
          <div className="auth-help">
            <button type="button" onClick={() => { setAuthError(""); setForgotOpen(true); }} className="auth-forgot">Forgot password?</button>
          </div>
          <div className="auth-divider">or</div>
          <button type="button" onClick={() => supabase.auth.signInWithOAuth({ provider: "google", options: { redirectTo: window.location.origin } })} className="auth-action auth-secondary">
            <svg aria-hidden="true" width="18" height="18" viewBox="0 0 48 48"><path fill="#EA4335" d="M24 9.5c3.54 0 6.71 1.22 9.21 3.6l6.85-6.85C35.9 2.38 30.47 0 24 0 14.62 0 6.51 5.38 2.56 13.22l7.98 6.19C12.43 13.72 17.74 9.5 24 9.5z" /><path fill="#4285F4" d="M46.98 24.55c0-1.57-.15-3.09-.38-4.55H24v9.02h12.94c-.58 2.96-2.26 5.48-4.78 7.18l7.73 6c4.51-4.18 7.09-10.36 7.09-17.65z" /><path fill="#FBBC05" d="M10.53 28.59a14.5 14.5 0 010-9.18l-7.98-6.19a24.01 24.01 0 000 21.56l7.98-6.19z" /><path fill="#34A853" d="M24 48c6.48 0 11.93-2.13 15.89-5.81l-7.73-6c-2.15 1.45-4.92 2.3-8.16 2.3-6.26 0-11.57-4.22-13.47-9.91l-7.98 6.19C6.51 42.62 14.62 48 24 48z" /></svg>
            Continue with Google
          </button>
        </form>
      </main>
      {forgotOpen && <ForgotPasswordModal initialEmail={authEmail} onCancel={() => setForgotOpen(false)} onSent={em => { setForgotOpen(false); setAuthNotice(`Password reset link sent to ${em}. Open it promptly — links are single-use.`); }} />}
    </div>
  );

  if (loading) return (
    <div style={S.app}><style>{CSS}</style>
      <FullScreenLoading label="Loading analytics…" />
    </div>
  );

  const visibleMetricColumns = orderedCols.filter(c => (c.type === "base" ? isColVisible(c.key) : true) && !isHiddenInVariant(c));
  const compactPriorities = colOrder || ["fb_spend", "registrations", "total_purchases", "attended"];
  const compactColumns = Array.from(new Set([
    ...compactPriorities.map(key => visibleMetricColumns.find(c => c.key === key)).filter(Boolean),
    ...visibleMetricColumns,
  ]));
  const recordValue = (column, row, customValues) => {
    if (column.type === "custom") return noVariantSpend(row) && formulaUsesUnsplittable(column.cm.formula)
      ? unavailableMetric : fmtVal(customValues[column.cm.name], column.cm.format);
    if (column.key === "fb_spend") return noVariantSpend(row)
      ? unavailableMetric : "$" + (Number(row.fb_spend) || 0).toLocaleString("en-US", { minimumFractionDigits: 2 });
    if ((column.key === "reg_page_visits" || (column.key === "fb_link_clicks" && inVariantView)) && row[column.key] == null) return unavailableMetric;
    return (Number(row[column.key]) || 0).toLocaleString();
  };

  const recordValues = (row, columns = visibleMetricColumns) => {
    const customValues = columns.some(c => c.type === "custom") ? evalAllCustoms(customs, row) : {};
    return Object.fromEntries(columns.map(c => [c.key, recordValue(c, row, customValues)]));
  };


  const mainRoutes = [
    { id: "dash", label: "Performance", icon: "M4 19V9m7 10V4m7 15v-7" },
    { id: "crm", label: "People", icon: "M16 21v-2a4 4 0 00-4-4H8a4 4 0 00-4 4v2m10-14a4 4 0 11-8 0 4 4 0 018 0m4 8a4 4 0 013 4v2m-4-18a4 4 0 010 8" },
  ];
  const reportRoutes = [
    { id: "emailreport", label: "Email report", icon: "M3 5h18v14H3zM3 6l9 7 9-7" },
    { id: "events", label: "Activity", icon: "M2 12h5l3-8 4 16 3-8h5" },
  ];
  const toolRoutes = [
    { id: "insights", label: "AI insights", icon: "M12 3l2.3 6.7L21 12l-6.7 2.3L12 21l-2.3-6.7L3 12l6.7-2.3z" },
    ...(isAdmin ? [
      { id: "query", label: "Data explorer", icon: "M4 7v10c0 2.2 3.6 4 8 4s8-1.8 8-4V7M4 7c0 2.2 3.6 4 8 4s8-1.8 8-4M4 7c0-2.2 3.6-4 8-4s8 1.8 8 4" },
      { id: "worker", label: "AI worker", icon: "M14.7 6.3a1 1 0 000 1.4l1.6 1.6a1 1 0 001.4 0l3.8-3.8a6 6 0 01-8 8l-6.9 6.9a2.1 2.1 0 01-3-3l6.9-6.9a6 6 0 018-8l-3.8 3.8z" },
      { id: "custom-list", label: "Metric settings", icon: "M4 7h9m4 0h3M4 17h3m4 0h9M13 4v6M7 14v6" },
    ] : []),
  ];

  const isNavActive = (id) => {
    if (id === "dash") return view === "dash" || view === "entry";
    if (id === "custom-list") return view === "custom-list" || view === "custom";
    return view === id;
  };

  const navigateTo = (id) => {
    reportDetailRequest.current += 1;
    closeHeaderMenus();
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
  const workspaceLabel = workspaceOptions.find(option => option.value === activeFunnel)?.label || activeFunnel;
  const accountName = session.user.email?.split("@")[0] || "Account";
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

  const routeButton = (item, primary = false) => (
    <button key={item.id} type="button" className={primary ? "mast-route" : "mast-item"}
      aria-current={isNavActive(item.id) ? "page" : undefined} onClick={() => navigateTo(item.id)}>
      {!primary && <I d={item.icon} size={16} />}<span>{item.label}</span>
    </button>
  );
  const chevron = <I d="m7 10 5 5 5-5" size={14} sw={1.7} />;
  const funnelIcon = "M3 5h18l-7 8v6l-4 2v-8z";
  const funnelControl = workspaceOptions.length > 1 ? (
    <GeistSelect className="mast-funnel" value={activeFunnel} options={workspaceOptions} ariaLabel="Active workspace" icon={funnelIcon}
      onChange={next => {
        const mobileTrigger = document.querySelector(".mast-mobile[open] > summary");
        closeHeaderMenus();
        mobileTrigger?.focus({ preventScroll: true });
        switchFunnel(next);
      }} />
  ) : (
    <span className="mast-single-funnel" title={workspaceLabel}><I d={funnelIcon} size={15} /><span>{workspaceLabel}</span></span>
  );
  let displayedRange = periodLabel(reportPeriod.start, reportPeriod.end, true);
  if (reportTab === "records") {
    const start = recordDateRange?.start ?? (viewMetrics.length ? dayTime(viewMetrics.at(-1).date) : null);
    const end = recordDateRange?.end ?? (viewMetrics.length ? dayTime(viewMetrics[0].date) : null);
    displayedRange = start !== null && end !== null ? periodLabel(start, end, true) : "";
  } else if (selectedDates.size) {
    displayedRange = `${selectedDates.size} selected ${selectedDates.size === 1 ? "day" : "days"}`;
  }
  const periodPicker = <GeistDateRangePicker filter={dateFilter} selectedDays={selectedDates.size > 0} range={dateRange} onChange={changeReportScope} />;
  const recordActions = {
    selectedDates, onSelect: toggleRowSelection, isAdmin, today, variant: variantFilter,
    onEdit: row => { setEditRow(row); setView("entry"); }, onDelete: setDelConfirm,
    onFinalize: finalizeDay, onRecalculate: recalcSpend,
  };
  const newEntry = view === "dash" && isAdmin && (
    <button type="button" className="mast-primary" onClick={() => navigateTo("entry")}><I d="M12 5v14M5 12h14" size={15} /><span>New entry</span></button>
  );
  const quickInsights = view !== "insights" && view !== "worker" && (
    <button type="button" className="mast-item" aria-haspopup="dialog" onClick={event => {
      quickChatTriggerRef.current = event.currentTarget.closest("details")?.querySelector("summary");
      closeHeaderMenus();
      setQuickInsightsOpen(true);
    }}><I d="M21 11a8 8 0 01-8 8H8l-5 3V11a9 9 0 0118 0zM8 10h8m-8 4h5" size={16} /><span>Quick insights</span></button>
  );

  return (
    <div style={S.app}><style>{CSS}</style>
      <div className={`app-layout analytics-layout${view === "dash" ? " overview-layout" : ""}`}>
        <a className="skip-link" href="#app-main">Skip to content</a>
        <header className="workspace-masthead">
          <button type="button" className="mast-brand" onClick={() => navigateTo("dash")} aria-label="Shumard performance">
            <ShumardMark /><span className="mast-brand-label">Shumard{isCompactNav && <small>{workspaceLabel}</small>}</span>
          </button>
          {!isCompactNav && (
            <nav className="mast-links" aria-label="Primary navigation">
              {mainRoutes.map(item => routeButton(item, true))}
              <HeaderDropdown label="Reports" trigger={<>Reports {chevron}</>} active={reportRoutes.some(item => isNavActive(item.id))}>
                {reportRoutes.map(item => routeButton(item))}
              </HeaderDropdown>
              <HeaderDropdown label="Tools" trigger={<>Tools {chevron}</>} active={toolRoutes.some(item => isNavActive(item.id))}>
                {toolRoutes.map(item => routeButton(item))}
                {quickInsights && <div className="mast-divided">{quickInsights}</div>}
              </HeaderDropdown>
            </nav>
          )}
          <div className="mast-utilities">
            {!isCompactNav && <div className="mast-funnel-wrap">{funnelControl}</div>}
            {!isCompactNav && <button type="button" className="mast-icon" onClick={refreshWebhook} aria-label="Refresh data" title="Refresh data"><I d="M21 4v6h-6M20.5 15a8.5 8.5 0 11-2-9.2L21 9" size={17} /></button>}
            {!isCompactNav && newEntry}
            {isCompactNav && (
              <HeaderDropdown className="mast-mobile" label="Navigation menu" trigger={<>Menu {chevron}</>}>
                <div className="mast-mobile-workspace"><span>Workspace</span>{funnelControl}</div>
                <nav aria-label="Primary navigation">
                  {mainRoutes.map(item => routeButton(item))}
                  <div className="mast-mobile-group"><h2>Reports</h2>{reportRoutes.map(item => routeButton(item))}</div>
                  <div className="mast-mobile-group"><h2>Tools</h2>{toolRoutes.map(item => routeButton(item))}{quickInsights}</div>
                </nav>
                <div className="mast-mobile-actions">
                  <button type="button" onClick={() => { closeHeaderMenus(); refreshWebhook(); }}><I d="M21 4v6h-6M20.5 15a8.5 8.5 0 11-2-9.2L21 9" size={15} />Refresh data</button>
                  {newEntry}
                </div>
              </HeaderDropdown>
            )}
            <HeaderDropdown className="mast-account" label={`Account menu for ${accountName}`} trigger={<span className="mast-avatar" aria-hidden="true">{accountName.charAt(0).toUpperCase()}</span>}>
              <div className="mast-identity"><strong>{session.user.email || accountName}</strong><span>{isAdmin ? "Administrator" : "Viewer"}</span></div>
              {accountActions.map(action => (
                <button type="button" key={action.label} className="mast-item" disabled={action.disabled} onClick={event => {
                  const menu = event.currentTarget.closest("details");
                  menu.open = false;
                  menu.querySelector("summary")?.focus({ preventScroll: true });
                  action.run();
                }}><I d={action.icon} size={16} /><span>{action.label}</span></button>
              ))}
            </HeaderDropdown>
          </div>
        </header>
        <section className="workspace-shell">
          <main ref={mainRef} id="app-main" tabIndex={-1} className={`main-content${view === "insights" || view === "worker" ? " chat-main" : ""}`} style={view === "insights" || view === "worker" ? { padding: 0, maxWidth: "none", margin: 0 } : S.main}>
        {view === "dash" && (
          <div className="performance-workbook">
            <header className="report-mast">
              <h1 className="sr-only">Funnel performance</h1>
              <div className="report-pages" role="group" aria-label="Performance views">
                <button type="button" aria-pressed={reportTab === "records"} onClick={() => changeReportTab("records")}>Daily records</button>
                <button type="button" ref={analysisTabRef} aria-pressed={reportTab === "analysis"} onClick={() => changeReportTab("analysis")}>Analysis</button>
              </div>
              <div className="report-scope" aria-live="polite">
                {reportTab === "records" && <strong>{tableRows.length.toLocaleString()} {tableRows.length === 1 ? "record" : "records"}</strong>}
                {displayedRange && <span>{displayedRange}</span>}
                <abbr title="Pacific time">PT</abbr>
                {reportTab === "analysis" && selectedDates.size > 0 && <button className="scope-clear" type="button" onClick={clearSelection}>Clear selection</button>}
              </div>
            </header>
            {reportTab === "analysis" && <div className="analysis-controls">
              {splitOn && <div className="analysis-mode" role="group" aria-label="Analysis mode">
                <button type="button" aria-pressed={!comparingVariants} onClick={() => setAnalysisMode("trends")}><I d="M3 17l5-6 4 3 8-9" size={16} />Metric trends</button>
                <button type="button" aria-pressed={comparingVariants} onClick={() => setAnalysisMode("variants")}><I d="M4 20h16M6 16V9h4v7zm8 0V4h4v12z" size={16} />Compare variants</button>
              </div>}
              <div className="workbook-tools">
                {periodPicker}
                {!comparingVariants && splitOn && <GeistSelect value={variantFilter} onChange={setVariantFilter} ariaLabel="Analysis variant"
                  options={["all", "A", "B", ...(metrics.some(m => m.variants?.C && Object.values(m.variants.C).some(v => Number(v) > 0)) ? ["C"] : []), "undetected"].map(v => ({ value: v, label: v === "all" ? "All variants" : v === "undetected" ? "Undetected" : `Variant ${v}` }))} />}
                {!comparingVariants && <button className="workbook-metrics-edit" type="button" onClick={() => setSummaryEditorOpen(true)} aria-label="Configure metrics" title="Configure metrics"><I size={16} d="M3 7h7m4 0h7M3 17h11m4 0h3M10 4v6m4 4v6" /><span>Configure metrics</span></button>}
              </div>
            </div>}
            <div hidden={reportTab !== "analysis" || comparingVariants}>
              <PerformanceSummary
                key={activeFunnel} metrics={showingTrends ? summaryCards.filter(c => !cardHiddenInVariant(c)).map(buildSummaryMetric) : []}
                rows={effectiveRows} events={FUNNEL_META[activeFunnel]?.events ?? FUNNEL_EVENTS}
                period={reportPeriod} selection={selectedDates.size > 0} formatValue={formatSummaryVal}
                onEdit={() => setSummaryEditorOpen(true)}
                onOpenDay={(date, leadingMetric) => {
                  const row = viewMetrics.find(item => item.date === date);
                  if (row) setAnalysisRecord({ row, leadingMetric });
                }}
              />
            </div>

            {analysisRecord && <RecordDetails {...recordActions} row={analysisRecord.row}
              columns={orderedCols.filter(column => !isHiddenInVariant(column))} getValues={recordValues}
              leadingMetric={analysisRecord.leadingMetric} onClose={() => setAnalysisRecord(null)} />}
            {splitOn && <VariantComparison key={activeFunnel} data={comparisonData} />}
            <div hidden={reportTab !== "records"}>
            <section className="daily-section" aria-labelledby="daily-section-title">
              <h2 id="daily-section-title" className="sr-only">Daily records</h2>
              <RecordToolbar compact={compactRecordTools} variant={variantFilter} lens={activeLens}
                layout={<RecordLayout compact={compactRecordTools} mode={viewMode} onChange={setViewMode} />}
                datePicker={<RecordDatePicker range={recordDateRange} filter={reportScope?.filter ?? "all"} onChange={changeReportScope}
                  onJump={isMobile ? jumpToRecord : undefined} today={today} records={viewMetrics} />}>
                  {splitOn && (
                    <div className="daily-variants">
                      <span className="daily-filter-label">Variant</span>
                      <div className="variant-toggle" role="group" aria-label="Split test variant filter" title="Split test variant filter">
                      {["all", "A", "B", ...(metrics.some(m => m.variants?.C && (m.variants.C.registrations > 0 || m.variants.C.reg_page_visits > 0)) ? ["C"] : []), "undetected"].map(v => (
                        <button
                          type="button"
                          key={v}
                          aria-pressed={variantFilter === v}
                          onClick={() => setVariantFilter(v)}
                        >
                          {v === "all" ? "All" : v === "undetected" ? "Undetected" : v}
                        </button>
                      ))}
                      </div>
                    </div>
                  )}
                  <div className="records-tools">
                    {isAdmin && splitOn && (
                      <SplitTestSettings start={abTestStart} onStartNow={startAbTestNow} onClear={clearAbTest} onRegPages={() => setRegMapOpen(true)} />
                    )}
                    <button type="button" className="column-editor-trigger" style={S.btnLight} aria-label="Edit columns" title="Edit columns" onClick={() => setColEditorOpen(true)}>
                      <I d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2m-3 7h3m-3 4h3m-6-4h.01M9 16h.01" size={14} stroke="var(--ds-gray-700)" />
                      <span className="toolbar-action-label">Columns</span>
                    </button>
                    <div
                      className="lens-menu-root"
                      ref={lensMenuRef}
                      onBlur={e => { if (e.relatedTarget && !lensMenuRef.current?.contains(e.relatedTarget)) setLensMenuOpen(false); }}
                      onKeyDown={event => {
                        if (event.key !== "Escape" || !lensMenuOpen) return;
                        event.preventDefault();
                        event.stopPropagation();
                        lensMenuRef.current?.querySelector(".lens-menu-trigger")?.focus();
                        setLensMenuOpen(false);
                      }}
                    >
                    <button
                      type="button"
                      className="lens-menu-trigger"
                      style={S.btnLight}
                      aria-haspopup="dialog"
                      aria-expanded={lensMenuOpen}
                      aria-controls="lens-menu-popover"
                      aria-label={`Metric lens: ${activeLens.name}`}
                      title={`Metric lens: ${activeLens.name}`}
                      onClick={() => {
                        const nextOpen = !lensMenuOpen;
                        setLensMenuOpen(nextOpen);
                        if (nextOpen) requestAnimationFrame(() => lensMenuRef.current?.querySelector(".lens-menu-popover button")?.focus());
                      }}
                    >
                      <I d="M15 12a3 3 0 11-6 0 3 3 0 016 0zM2.458 12C3.732 7.943 7.523 5 12 5c4.478 0 8.268 2.943 9.542 7-1.274 4.057-5.064 7-9.542 7-4.477 0-8.268-2.943-9.542-7z" size={14} stroke="var(--ds-gray-700)" />
                      <span className="toolbar-action-label">{activeLens.name}</span>
                      <I d="M7 10l5 5 5-5" size={12} />
                    </button>
                    {lensMenuOpen && (
                      <div id="lens-menu-popover" className="lens-menu-popover" role="dialog" aria-label="Metric lenses">
                        <div style={{ padding: "6px 14px", fontSize: 10, fontWeight: 700, color: "var(--ds-gray-600)", textTransform: "uppercase", letterSpacing: "0.05em" }}>Lenses</div>
                        {lenses.map(lens => (
                          <div key={lens.id} style={{ display: "flex", alignItems: "center", gap: 6, padding: "5px 8px", fontSize: 13, color: "var(--ds-gray-800)", fontWeight: activeLensId === lens.id ? 600 : 500, background: activeLensId === lens.id ? "var(--ds-gray-100)" : "transparent" }}>
                            <button type="button" style={{ flex: 1, minHeight: 28, padding: "0 6px", border: 0, background: "transparent", color: "inherit", fontWeight: "inherit", textAlign: "left" }} onClick={() => { setActiveLensId(lens.id); lensMenuRef.current?.querySelector(".lens-menu-trigger")?.focus(); setLensMenuOpen(false); }}>{lens.name}</button>
                            {isAdmin && (
                              <div style={{ display: "flex", alignItems: "center", gap: 2 }}>
                                {lens.id !== "default-all" && <button type="button" aria-label={`Set ${lens.name} as default`} title="Set as default" style={{ ...S.btnGhost, minHeight: 28, padding: 5 }} onClick={() => { setDefaultLens(lens.id); setActiveLensId(lens.id); }}><I d="M12 2l3.1 6.3L22 9.3l-5 4.9 1.2 6.8-6.2-3.2L5.8 21 7 14.2 2 9.3l6.9-1L12 2z" size={13} /></button>}
                                <button type="button" aria-label={`Edit ${lens.name}`} title="Edit lens" style={{ ...S.btnGhost, minHeight: 28, padding: 5 }} onClick={() => { lensMenuRef.current?.querySelector(".lens-menu-trigger")?.focus(); setLensEditing({ id: lens.id, name: lens.name, metrics: [...(lens.metrics || [])] }); setLensMenuOpen(false); }}><I d="M11 4H4a2 2 0 00-2 2v14a2 2 0 002 2h14a2 2 0 002-2v-7M18.5 2.5a2.1 2.1 0 013 3L12 15l-4 1 1-4 9.5-9.5z" size={13} /></button>
                                {lens.id !== "default-all" && <button type="button" aria-label={`Delete ${lens.name}`} title="Delete lens" style={{ ...S.btnGhost, minHeight: 28, padding: 5, color: "var(--ds-red-600)" }} onClick={() => { deleteLens(lens.id); }}><I d="M19 7l-1 14H6L5 7m5 4v6m4-6v6M9 7V4h6v3M4 7h16" size={13} /></button>}
                              </div>
                            )}
                          </div>
                        ))}
                        {isAdmin && (
                          <>
                            <div style={{ height: 1, background: "var(--ds-border)", margin: "4px 0" }} />
                            <button type="button" style={{ width: "100%", minHeight: 34, padding: "7px 14px", border: 0, background: "transparent", textAlign: "left", fontSize: 13, color: "var(--ds-blue-700)", fontWeight: 600 }} onClick={() => { lensMenuRef.current?.querySelector(".lens-menu-trigger")?.focus(); setLensEditing({ name: "", metrics: MK.filter(k => COL_LABELS[k]) }); setLensMenuOpen(false); }}>+ Create lens</button>
                          </>
                        )}
                      </div>
                    )}
                    </div>
                  </div>
              </RecordToolbar>

            {lensesLoaded && !visibleMetricColumns.length && tableRows.length > 0 && (
              <p className="daily-no-columns">No metrics are visible for this lens and variant.</p>
            )}
            <DailyRecords key={activeFunnel} {...recordActions} rows={tableRows} columns={visibleMetricColumns} compactColumns={compactColumns}
              viewMode={viewMode} isMobile={isMobile} dateRange={recordDateRange} onClearRange={() => changeReportScope("all")}
              spendStart={spendStart} getValues={recordValues} onClearSelection={clearSelection} onAnalyzeSelection={() => {
                changeReportTab("analysis", true);
                analysisTabRef.current?.focus({ preventScroll: true });
              }} />
            </section>
            </div>
          </div>
        )}
        {view === "entry" && isAdmin && <EntryForm initial={editRow} onSubmit={submitEntry} onCancel={() => { setView("dash"); setEditRow(null); }} isMobile={isMobile} />}
        {view === "custom" && isAdmin && <CMForm initial={editCM} onSubmit={saveCM} onCancel={() => { setView("custom-list"); setEditCM(null); }} metrics={metrics} customs={customs} />}
        {view === "custom-list" && isAdmin && (
          <div className="fi" style={S.fc}>
            <div style={{ ...S.fh, marginBottom: 16 }}><h2 style={S.ft}>Metric settings</h2></div>
            <div style={{ display: "flex", justifyContent: "space-between", marginBottom: "20px" }}>
              <p style={{ ...S.fs, margin: 0 }}>Define calculated columns for your table.</p>
              <button style={S.btnDark} onClick={() => { setEditCM(null); setView("custom"); }}><I d="M12 5v14M5 12h14" stroke="#fff" /> New metric</button>
            </div>
            <div style={S.fcard}>
              {customs.length === 0 ? (
                <div style={{ textAlign: "center", padding: "40px 0", color: "var(--ds-gray-600)" }}>No custom metrics created yet.</div>
              ) : (
                <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
                  {customs.map(cm => (
                    <div key={cm.id} style={{ display: "flex", justifyContent: "space-between", alignItems: "center", padding: "16px", border: "1px solid var(--ds-border)", borderRadius: 12, background: "var(--ds-background-200)" }}>
                      <div>
                        <div style={{ fontWeight: 600, color: "var(--ds-gray-900)", fontSize: 14 }}>{cm.name}</div>
                        <div style={{ fontFamily: mono, fontSize: 12, color: "var(--ds-gray-700)", marginTop: 4 }}>{cm.formula}</div>
                      </div>
                      <div style={{ display: "flex", gap: 6 }}>
                        <button aria-label={`Edit ${cm.name}`} title="Edit metric" style={S.btnLight} onClick={() => { setEditCM(cm); setView("custom"); }}><I d="M11 4H4a2 2 0 00-2 2v14a2 2 0 002 2h14a2 2 0 002-2v-7M18.5 2.5a2.121 2.121 0 013 3L12 15l-4 1 1-4 9.5-9.5z" size={14} /></button>
                        <button aria-label={`Delete ${cm.name}`} title="Delete metric" style={{ ...S.btnLight, color: "var(--ds-red-600)" }} onClick={() => setDelCM(cm.id)}><I d="M18 6L6 18M6 6l12 12" size={14} /></button>
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>
        )}
        {view === "events" && (
          <div className="fi report-view">
            <div className="report-heading">
              <div><h1 style={S.pageTitle}>Activity</h1><div style={S.pageSub}>A live timeline of registrations, engagement, and purchases.</div></div>
              <div className="report-activity-filter">
                <select aria-label="Filter activity by event type" className="report-select" value={activityFilter} onChange={e => setEvFilter(e.target.value)}>
                  <option value="">All Events</option>
                  {[...eventTypes].map(([value, label]) => <option key={value} value={value}>{label}</option>)}
                </select>
              </div>
            </div>
            <div className="report-panel">
              {!currentActivity ? (
                <p className="report-status" role="status">Loading activity…</p>
              ) : currentActivity.error ? (
                <p className="report-status" role="alert">{currentActivity.error}</p>
              ) : events.length === 0 ? (
                <p className="report-status">{activityFilter ? "No events match this filter." : "No events recorded yet. Events will appear when your webhooks send data."}</p>
              ) : (
                <ol className="report-activity-list" aria-label="Recent activity">
                  {events.map((ev, i) => {
                    const typeColors = { registrations: "#1D4ED8", replays: "#6D28D9", viewedcta: "#A35200", clickedcta: "#0A7F43", purchases: "#B42318", fb_spend: "#4338CA" };
                    const tc = typeColors[ev.event_type] || "var(--ds-gray-700)";
                    const ago = ((Date.now() - new Date(ev.event_time).getTime()) / 1000);
                    const agoStr = ago < 60 ? "just now" : ago < 3600 ? `${Math.floor(ago / 60)}m ago` : ago < 86400 ? `${Math.floor(ago / 3600)}h ago` : `${Math.floor(ago / 86400)}d ago`;
                    return (
                      <li key={ev.id || i} className="report-event" style={{ "--event-color": tc }}>
                        <span className="report-event-dot" aria-hidden="true" />
                        <div className="report-event-body">
                          <div className="report-event-heading">
                            <span className="report-event-type">{eventTypes.get(ev.event_type) || COL_LABELS[ev.event_type] || ev.event_type.replaceAll("_", " ")}</span>
                            <span>{agoStr}</span>
                          </div>
                          <div className="report-event-person">
                            {ev.name && <strong>{ev.name}</strong>}
                            {ev.email && <span>{ev.email}</span>}
                            {ev.phone && <span>{ev.phone}</span>}
                            {!ev.name && !ev.email && !ev.phone && <span>No contact info</span>}
                          </div>
                          {ev.metadata && Object.keys(ev.metadata).length > 0 && (
                            <div className="report-event-metadata">
                              {Object.entries(ev.metadata).map(([k, v]) => <span key={k}>{k}: {typeof v === "object" ? JSON.stringify(v) : String(v)}</span>)}
                            </div>
                          )}
                        </div>
                        <time className="report-event-time" dateTime={ev.event_time}>{new Date(ev.event_time).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}</time>
                      </li>
                    );
                  })}
                </ol>
              )}
            </div>
          </div>
        )}
        {view === "crm" && (
          <div className="fi report-view">
            <div className="report-heading">
              <div><h1 style={S.pageTitle}>People</h1><div style={S.pageSub}>{crmTotal == null ? "People across your funnel." : `${crmTotal.toLocaleString()} ${crmTotal === 1 ? "person" : "people"} ${crmSearch || crmStage || crmSalesPage ? "matching your filters" : "across your funnel"}.`}</div></div>
              <div className="report-people-tools">
                {/* Sales-page filter — only when pages are configured */}
                {salesPages && Object.keys(salesPages.map || {}).length > 0 && (
                  <select
                    aria-label="Filter people by sales page"
                    value={crmSalesPage}
                    onChange={e => setCrmSalesPage(e.target.value)}
                    className="report-select"
                    title="Filter to people who hit a sales page"
                  >
                    <option value="">All sales pages</option>
                    {[...new Set(Object.values(salesPages.map))].map(label => (
                      <option key={label} value={label}>Hit: {label}</option>
                    ))}
                  </select>
                )}
                {isAdmin && <button style={{ ...S.btnLight, padding: "8px 12px", borderRadius: 8 }} onClick={() => setSalesEditorOpen(true)} title="Configure sales pages"><I d="M12 15.5a3.5 3.5 0 100-7 3.5 3.5 0 000 7zm0-12v2m0 13v2m8.5-8.5h-2m-13 0h-2m14.5-6l-1.4 1.4M7.4 16.6L6 18m12 0l-1.4-1.4M7.4 7.4L6 6" size={14} /> Sales pages</button>}
                <div className="report-search">
                  <I d="M21 21l-4.35-4.35M11 19a8 8 0 100-16 8 8 0 000 16z" size={14} stroke="var(--ds-gray-700)" />
                  <input type="search" aria-label="Search people" placeholder="Search name, email, phone…" value={crmSearch} onChange={e => setCrmSearch(e.target.value)} />
                </div>
              </div>
            </div>

            {/* Funnel strip — click a stage to filter */}
            <div className="report-stages" role="group" aria-label="Filter people by funnel stage">
              {[
                { key: "", label: "People", val: crmStats?.total },
                { key: "registration", label: "Registered", val: crmStats?.registrations, stage: "registration" },
                { key: "attended", label: "Attended", val: crmStats?.attended, stage: "attended" },
                { key: "replay", label: "Replay", val: crmStats?.replays, stage: "replay" },
                { key: "viewedcta", label: "Saw CTA", val: crmStats?.viewedcta, stage: "viewedcta" },
                { key: "clickedcta", label: "Clicked CTA", val: crmStats?.clickedcta, stage: "clickedcta" },
                { key: "purchase", label: "Purchased", val: crmStats?.purchases, stage: "purchase" },
              ].map(card => {
                const active = crmStage === card.key;
                return (
                  <button type="button" aria-pressed={active} key={card.label} onClick={() => setCrmStage(active ? "" : card.key)} className="report-stage">
                    <span>{card.label}</span>
                    <strong>{card.val != null ? card.val.toLocaleString() : "—"}</strong>
                  </button>
                );
              })}
            </div>

            <div className="report-panel">
              {crmLoading ? (
                <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>Loading…</div>
              ) : crmError ? (
                <div className="report-status" role="alert">{crmError} <button type="button" style={S.btnLight} onClick={() => setCrmRevision(value => value + 1)}>Retry</button></div>
              ) : crmContacts.length === 0 ? (
                <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>No contacts found.</div>
              ) : isMobile ? (
                <ul className="report-mobile-list" aria-label="People">
                  {crmContacts.map((c, i) => (
                    <li key={c.contact_id || c.email || i}>
                      <button type="button" className="report-person-row" onClick={() => openCrmContact(c)}>
                        <span className="report-person-identity">
                          <strong>{c.name || c.email || c.phone || "Unknown person"}</strong>
                          {c.name && (c.email || c.phone) && <span>{c.email || c.phone}</span>}
                        </span>
                        <I d="M9 5l7 7-7 7" size={16} />
                        <span className="report-person-meta">
                          <CrmStageBadge stage={c.stage} />
                          {crmSourceLabel(c.attribution) && <span>{crmSourceLabel(c.attribution)}</span>}
                          {c.last_activity && <span>Seen {crmRelTime(c.last_activity)}</span>}
                          {c.is_shared_ip && <span>Shared IP</span>}
                          {c.has_linked && <span>Linked identities</span>}
                        </span>
                      </button>
                    </li>
                  ))}
                </ul>
              ) : (
                <div style={{ overflowX: "auto" }}>
                  <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 13 }}>
                    <thead>
                      <tr>{["Name", "Email", "Phone", "Stage", "Source", "Visits", "Sales pages", "Last seen"].map(h => <th key={h} style={{ ...S.th, textAlign: "left" }}>{h}</th>)}</tr>
                    </thead>
                    <tbody>
                      {crmContacts.map((c, i) => (
                        <tr key={c.contact_id || c.email || i} tabIndex={0} onClick={() => openCrmContact(c)} onKeyDown={e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); openCrmContact(c); } }} style={{ cursor: "pointer" }}>
                          <td style={{ ...S.td, textAlign: "left", fontWeight: 600, color: "var(--ds-gray-900)" }}>{c.name || <span style={{ color: "var(--ds-gray-600)", fontStyle: "italic", fontWeight: 400 }}>Unknown</span>}{c.is_shared_ip && <span title="Seen on a shared/NAT IP — identity not auto-merged" style={{ marginLeft: 6, fontSize: 9, fontWeight: 700, letterSpacing: "0.04em", color: "#B91C1C", background: "#FEE2E2", padding: "1px 5px", borderRadius: 4, verticalAlign: "middle" }}>SHARED IP</span>}</td>
                          <td style={{ ...S.td, textAlign: "left", color: "var(--ds-gray-800)" }}>{c.email}{c.has_linked && <span title="Has linked identities — another email/phone was fused into this person (same browser/IP). Open to see the Linked tab." style={{ marginLeft: 6, fontSize: 9, fontWeight: 700, letterSpacing: "0.04em", color: "var(--ds-blue-700)", background: "var(--ds-blue-100)", padding: "1px 5px", borderRadius: 4, verticalAlign: "middle" }}>L</span>}</td>
                          <td style={{ ...S.td, textAlign: "left", color: "var(--ds-gray-700)" }}>{c.phone || "—"}</td>
                          <td style={{ ...S.td, textAlign: "left" }}><CrmStageBadge stage={c.stage} /></td>
                          <td style={{ ...S.td, textAlign: "left", color: "var(--ds-gray-700)" }}>{crmSourceLabel(c.attribution) || "—"}</td>
                          <td style={{ ...S.td, textAlign: "left", color: c.is_tracked ? "var(--ds-gray-800)" : "var(--ds-gray-600)" }}>{c.is_tracked ? c.visit_count : "LEGACY"}</td>
                          <td style={{ ...S.td, textAlign: "left" }}>{(c.sales_pages_hit && c.sales_pages_hit.length) ? <span style={{ display: "inline-flex", gap: 4, flexWrap: "wrap" }}>{c.sales_pages_hit.map(l => <span key={l} title={`Hit ${l}`} style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.03em", color: "#065F46", background: "#D1FAE5", padding: "2px 6px", borderRadius: 4, whiteSpace: "nowrap" }}>{l}</span>)}</span> : <span style={{ color: "var(--ds-gray-600)" }}>—</span>}</td>
                          <td style={{ ...S.td, textAlign: "left", color: "var(--ds-gray-600)", whiteSpace: "nowrap" }}>{c.last_activity ? crmRelTime(c.last_activity) : "—"}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
              {!crmLoading && crmTotal > CRM_PAGE && (
                <div className="report-pagination">
                  <span>{(crmOffset + 1).toLocaleString()}–{Math.min(crmOffset + CRM_PAGE, crmTotal).toLocaleString()} of {crmTotal.toLocaleString()}</span>
                  <div style={{ display: "flex", gap: 8 }}>
                    <button style={{ ...S.btnLight, opacity: crmOffset === 0 ? 0.4 : 1, cursor: crmOffset === 0 ? "default" : "pointer" }} disabled={crmOffset === 0} onClick={() => setCrmOffset(Math.max(0, crmOffset - CRM_PAGE))}>← Prev</button>
                    <button style={{ ...S.btnLight, opacity: crmOffset + CRM_PAGE >= crmTotal ? 0.4 : 1, cursor: crmOffset + CRM_PAGE >= crmTotal ? "default" : "pointer" }} disabled={crmOffset + CRM_PAGE >= crmTotal} onClick={() => setCrmOffset(crmOffset + CRM_PAGE)}>Next →</button>
                  </div>
                </div>
              )}
            </div>
          </div>
        )}
        {view === "emailreport" && (
          <div className="fi report-view">
            <div className="report-heading">
              <div><h1 style={S.pageTitle}>Email report</h1><div style={S.pageSub}>Click-to-purchase performance by source · {emailReport?.totals?.window_days ? `buyers within ${emailReport.totals.window_days} days of a click` : "buyers who purchased after clicking"}</div></div>
              <button style={S.btnLight} onClick={() => setEmailReportRevision(value => value + 1)}><I d="M23 4v6h-6M20.5 15a9 9 0 11-2.1-9.4L23 10" size={14} /> Refresh</button>
            </div>

            <div className="report-metrics" aria-label="Email performance totals">
              {[
                { label: "Clicks", val: emailReport?.totals?.clicks },
                { label: "People", val: emailReport?.totals?.people },
                { label: "Buyers", val: emailReport?.totals?.buyers },
                { label: "Conversion", val: emailReport?.totals?.conversion, pct: true },
              ].map(c => (
                <div key={c.label} className="report-metric">
                  <span>{c.label}</span>
                  <strong>{c.val != null ? (c.pct ? c.val + "%" : c.val.toLocaleString()) : "—"}</strong>
                </div>
              ))}
            </div>

            <div className="report-panel">
              {emailReportLoading ? (
                <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>Loading…</div>
              ) : emailReportError ? (
                <p className="report-status" role="alert">{emailReportError}</p>
              ) : !emailReport?.sources?.length ? (
                <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>
                  No email clicks tracked yet.
                  <div style={{ fontSize: 13, marginTop: 8 }}>They appear once your emails link with <code style={{ background: "var(--ds-gray-100)", padding: "1px 5px", borderRadius: 4 }}>?he=&#123;&#123;contact.email&#125;&#125;&amp;el=&lt;source&gt;&amp;htrafficsource=email</code></div>
                </div>
              ) : isMobile ? (
                <ul className="report-mobile-list" aria-label="Email sources">
                  {emailReport.sources.map((r, i) => (
                    <li key={r.source || i}>
                      <button type="button" className="report-source-row" onClick={() => openEmailDrill(r.source)}>
                        <strong>{r.source || "Unspecified source"}</strong>
                        <I d="M9 5l7 7-7 7" size={16} />
                        <span className="report-source-metrics">
                          {[
                            ["Clicks", r.clicks.toLocaleString()], ["People", r.people.toLocaleString()],
                            ["Buyers", r.buyers.toLocaleString()], ["Conversion", r.conversion + "%"],
                          ].map(([label, value]) => <span key={label}><span>{label}</span><strong>{value}</strong></span>)}
                        </span>
                      </button>
                    </li>
                  ))}
                </ul>
              ) : (
                <div style={{ overflowX: "auto" }}>
                  <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 13 }}>
                    <thead>
                      <tr>{["Source (el)", "Clicks", "People", "Buyers", "Conversion"].map((h, i) => <th key={h} style={{ ...S.th, textAlign: i === 0 ? "left" : "right" }}>{h}</th>)}</tr>
                    </thead>
                    <tbody>
                      {emailReport.sources.map((r, i) => (
                        <tr key={r.source || i} tabIndex={0} onClick={() => openEmailDrill(r.source)} onKeyDown={e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); openEmailDrill(r.source); } }} style={{ cursor: "pointer" }} title="View individual clicks">
                          <td style={{ ...S.td, textAlign: "left", fontWeight: 600, color: "var(--ds-gray-900)" }}>
                            <span style={{ color: "var(--ds-gray-700)", marginRight: 6 }}>›</span>{r.source}
                          </td>
                          <td style={{ ...S.td, textAlign: "right", fontVariantNumeric: "tabular-nums" }}>{r.clicks.toLocaleString()}</td>
                          <td style={{ ...S.td, textAlign: "right", fontVariantNumeric: "tabular-nums" }}>{r.people.toLocaleString()}</td>
                          <td style={{ ...S.td, textAlign: "right", fontVariantNumeric: "tabular-nums" }}>{r.buyers.toLocaleString()}</td>
                          <td style={{ ...S.td, textAlign: "right", fontVariantNumeric: "tabular-nums", fontWeight: 600, color: r.conversion > 0 ? "#047857" : "var(--ds-gray-600)" }}>{r.conversion}%</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          </div>
        )}
        {view === "insights" && <InsightsChat key={`${session?.user?.id || "user"}:${activeFunnel}:insights`} flash={flash} isMobile={isMobile} activeFunnel={activeFunnel} userId={session?.user?.id} />}
        {view === "worker" && isAdmin && <InsightsChat key={`${session?.user?.id || "user"}:${activeFunnel}:worker`} flash={flash} isMobile={isMobile} activeFunnel={activeFunnel} userId={session?.user?.id} mode="worker" />}
        {view === "query" && isAdmin && <QueryBuilder flash={flash} />}
          </main>
          <QuickInsightsPanel key={`${session.user.id}:${activeFunnel}`} open={quickInsightsOpen} setOpen={setQuickInsightsOpen}
            returnFocusRef={quickChatTriggerRef} flash={flash} activeFunnel={activeFunnel} userId={session.user.id} />
        </section>
      </div>

      {resetLinkOpen && <ResetLinkModal funnel={activeFunnel} onCancel={() => setResetLinkOpen(false)} />}
      {accessOpen && <FunnelAccessModal funnel={activeFunnel} onCancel={() => setAccessOpen(false)} />}
      {newFunnelOpen && <NewFunnelModal funnel={activeFunnel} onCancel={() => setNewFunnelOpen(false)} onCreated={() => { if (session?.access_token) fetchRole(session.access_token); }} />}
      {settingsOpen && <FunnelSettingsModal funnel={activeFunnel} onCancel={() => setSettingsOpen(false)} onEditPages={() => { setSettingsOpen(false); setRegMapOpen(true); }} onChanged={() => { if (session?.access_token) fetchRole(session.access_token); loadData(); }} />}
      {manageColsOpen && <ManageColumnsModal funnel={activeFunnel} onCancel={() => setManageColsOpen(false)} onChanged={() => { if (session?.access_token) fetchRole(session.access_token); loadData(); }} />}
      {delConfirm && <Modal title="Delete entry" msg={`Remove the entry for ${fmtDateNice(delConfirm)}?`} onCancel={() => setDelConfirm(null)} onConfirm={() => deleteEntry(delConfirm)} />}
      {delCM && <Modal title="Delete custom metric" msg="This will remove the column from your table." onCancel={() => setDelCM(null)} onConfirm={() => deleteCM(delCM)} />}
      {lensEditing && <LensEditor lens={lensEditing} onSave={saveLens} onCancel={() => setLensEditing(null)} />}
      {regMapOpen && <RegPageMapModal flash={flash} onClose={() => setRegMapOpen(false)} onSaved={() => loadData()} />}
      {colEditorOpen && <ColumnEditor columns={orderedCols.filter(c => c.type !== "base" || isColVisible(c.key))} isAdmin={isAdmin} onSave={(keys) => { saveColOrder(keys); setColEditorOpen(false); }} onCancel={() => setColEditorOpen(false)} />}
      {crmContact && <CrmContactModal contact={crmContact} tab={crmContactTab} setTab={setCrmContactTab} onClose={() => setCrmContact(null)} isAdmin={isAdmin} onLink={linkSaleToRegistrant} />}
      {emailDrill && <EmailDrillModal drill={emailDrill} loading={emailDrillLoading} onClose={closeEmailDrill} onOpenContact={(idf) => { setEmailDrill(null); openCrmContact({ email: idf }); }} />}
      {summaryEditorOpen && <SummaryEditor cards={summaryCards} customs={customs} onSave={saveSummaryCards} onCancel={() => setSummaryEditorOpen(false)} />}
      {salesEditorOpen && <SalesPagesModal flash={flash} onClose={() => setSalesEditorOpen(false)} onSaved={() => { setSalesPages(null); setCrmSalesPage(""); }} />}
      {toast && (<div className="fi toast-el" role={toast.type === "ok" ? "status" : "alert"} aria-live="polite" style={{ ...S.toast, borderLeft: `3px solid ${toast.type === "ok" ? "#0A7F43" : "#B42318"}` }}><I d={toast.type === "ok" ? "M20 6L9 17l-5-5" : "M12 2a10 10 0 100 20 10 10 0 000-20zM12 8v4M12 16h.01"} size={16} stroke={toast.type === "ok" ? "#0A7F43" : "#B42318"} sw={2.2} />{toast.msg}</div>)}
    </div>
  );
}

function SummaryEditor({ cards: initialCards, customs, onSave, onCancel }) {
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState("");
  const dismiss = () => { if (!saving) onCancel(); };
  useEscapeKey(dismiss);
  const dialogRef = useDialogFocus();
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

  const SE = {
    cardRow: { display: "flex", alignItems: "center", gap: 8, padding: "12px 14px", border: "1px solid var(--ds-border)", borderRadius: 8, background: "var(--ds-background-200)", marginBottom: 8 },
    fieldGroup: { display: "flex", flexDirection: "column", gap: 3 },
    miniLabel: { fontSize: 10, fontWeight: 600, color: "var(--ds-gray-600)", textTransform: "uppercase", letterSpacing: "0.04em" },
    miniSelect: { minHeight: 32, padding: "5px 8px", fontSize: 12, fontWeight: 500, border: "1px solid var(--ds-border-hover)", borderRadius: 6, background: "var(--ds-background-100)", color: "var(--ds-gray-800)", outline: "none", cursor: "pointer", fontFamily: "inherit" },
    miniInput: { minHeight: 32, padding: "5px 8px", fontSize: 12, fontWeight: 500, border: "1px solid var(--ds-border-hover)", borderRadius: 6, background: "var(--ds-background-100)", color: "var(--ds-gray-800)", outline: "none", fontFamily: "inherit", width: 120 },
    moveBtn: { width: 28, height: 28, background: "transparent", border: "none", borderRadius: 6, cursor: "pointer", padding: 0, color: "var(--ds-gray-600)", fontSize: 14, lineHeight: 1, display: "flex", alignItems: "center", justifyContent: "center" },
    removeBtn: { background: "transparent", border: "none", cursor: "pointer", padding: "2px 4px", color: "var(--ds-red-600)", fontSize: 16, lineHeight: 1, display: "flex", alignItems: "center", borderRadius: 4 },
  };

  return (
    <div className="modal-backdrop" style={S.overlay} onClick={dismiss}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner summary-editor" role="dialog" aria-modal="true" aria-label="Edit summary cards" style={{ ...S.modal, maxWidth: 560, textAlign: "left", padding: "28px 32px" }} onClick={e => e.stopPropagation()}>
        <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 20 }}>
          <div style={{ width: 40, height: 40, borderRadius: 10, background: "var(--ds-blue-100)", display: "flex", alignItems: "center", justifyContent: "center", flexShrink: 0 }}>
            <I d="M4 6h16M4 12h16M4 18h7" size={20} stroke="var(--ds-blue-700)" sw={2} />
          </div>
          <div>
            <div style={{ fontSize: 17, fontWeight: 600, color: "var(--ds-gray-900)" }}>Edit summary cards</div>
            <div style={{ fontSize: 13, color: "var(--ds-gray-700)", marginTop: 2 }}>Choose metrics, labels, and aggregation type</div>
          </div>
        </div>

        <div style={{ maxHeight: 400, overflowY: "auto", marginBottom: 16, paddingRight: 4 }}>
          {cards.length === 0 && (
            <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)", fontSize: 13 }}>No cards configured. Add one below.</div>
          )}
          {cards.map((card, idx) => (
            <div key={idx} className="summary-editor-card" style={SE.cardRow}>
              <div style={{ display: "flex", flexDirection: "column", gap: 1 }}>
                <button aria-label={`Move ${card.label} up`} style={SE.moveBtn} onClick={() => moveCard(idx, -1)} disabled={idx === 0} title="Move up">▲</button>
                <button aria-label={`Move ${card.label} down`} style={SE.moveBtn} onClick={() => moveCard(idx, 1)} disabled={idx === cards.length - 1} title="Move down">▼</button>
              </div>
              <div style={{ flex: 1, display: "flex", gap: 8, flexWrap: "wrap", alignItems: "end" }}>
                <div style={SE.fieldGroup}>
                  <span style={SE.miniLabel}>Label</span>
                  <input aria-label={`Label for card ${idx + 1}`} style={SE.miniInput} value={card.label} onChange={e => updateCard(idx, "label", e.target.value)} />
                </div>
                <div style={SE.fieldGroup}>
                  <span style={SE.miniLabel}>Metric</span>
                  <select aria-label={`Metric for ${card.label}`} style={SE.miniSelect} value={card.key} onChange={e => {
                    const opt = allOptions.find(o => o.key === e.target.value);
                    updateCard(idx, "key", e.target.value);
                    if (opt && card.label === (allOptions.find(o => o.key === card.key)?.label || "")) updateCard(idx, "label", opt.label);
                  }}>
                    {allOptions.map(o => <option key={o.key} value={o.key}>{o.label}</option>)}
                  </select>
                </div>
                <div style={SE.fieldGroup}>
                  <span style={SE.miniLabel}>Type</span>
                  <select aria-label={`Aggregation for ${card.label}`} style={SE.miniSelect} value={card.agg} onChange={e => updateCard(idx, "agg", e.target.value)}>
                    <option value="total">Total</option>
                    <option value="avg">Average</option>
                  </select>
                </div>
                <div style={SE.fieldGroup}>
                  <span style={SE.miniLabel}>Format</span>
                  <select aria-label={`Display format for ${card.label}`} style={SE.miniSelect} value={card.format} onChange={e => updateCard(idx, "format", e.target.value)}>
                    <option value="number">Number</option>
                    <option value="currency">Currency ($)</option>
                    <option value="decimal">Decimal</option>
                  </select>
                </div>
              </div>
              <button aria-label={`Remove ${card.label} card`} style={SE.removeBtn} onClick={() => removeCard(idx)} title="Remove card">×</button>
            </div>
          ))}
        </div>

        {!addOpen ? (
          <button
            style={{ ...S.btnLight, width: "100%", justifyContent: "center", marginBottom: 16, padding: "10px 0", borderStyle: "dashed", color: "var(--ds-gray-700)" }}
            onClick={() => setAddOpen(true)}
          >
            + Add card
          </button>
        ) : (
          <div style={{ display: "flex", gap: 8, marginBottom: 16, alignItems: "center" }}>
            <select
              aria-label="Metric to add"
              autoFocus
              style={{ ...SE.miniSelect, flex: 1, padding: "8px 10px", fontSize: 13 }}
              defaultValue=""
              onChange={e => { if (e.target.value) addCard(e.target.value); }}
            >
              <option value="" disabled>Select a metric…</option>
              {allOptions.map(o => <option key={o.key} value={o.key}>{o.label}</option>)}
            </select>
            <button style={{ ...S.btnGhost, padding: "6px 10px", fontSize: 12, color: "var(--ds-gray-700)" }} onClick={() => setAddOpen(false)}>Cancel</button>
          </div>
        )}

        {saveError && <p className="summary-save-error" role="alert">{saveError}</p>}
        <div style={{ display: "flex", gap: 10, justifyContent: "space-between" }}>
          <button style={{ ...S.btnGhost, fontSize: 13, color: "var(--ds-gray-700)" }} onClick={() => setCards(DEFAULT_SUMMARY_CARDS.map(c => ({ ...c })))}>Reset to default</button>
          <div style={{ display: "flex", gap: 10 }}>
            <button style={{ ...S.btnLight, justifyContent: "center" }} onClick={dismiss} disabled={saving}>Cancel</button>
            <button style={{ ...S.btnDark, justifyContent: "center" }} onClick={submit} disabled={!cards.length || saving}>{saving ? "Saving…" : "Save"}</button>
          </div>
        </div>
      </div>
    </div>
  );
}

function RegPageMapModal({ flash, onClose, onSaved }) {
  useEscapeKey(onClose);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onClose}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner structured-dialog" role="dialog" aria-modal="true" aria-label="Counted registration pages" style={{ ...S.modal, maxWidth: 660, width: "92%", textAlign: "left", padding: 0, display: "flex", flexDirection: "column", maxHeight: "85vh" }} onClick={e => e.stopPropagation()}>
        <div style={{ padding: "20px 24px", borderBottom: "1px solid var(--ds-border)" }}>
          <h2 style={{ fontSize: 18, fontWeight: 600, margin: 0, color: "var(--ds-gray-900)" }}>Counted registration pages</h2>
          <div style={{ fontSize: 13, color: "var(--ds-gray-700)", marginTop: 4, lineHeight: 1.5 }}>Each tracked visitor who loads any of these pages counts once per Pacific day. Use the full URL with no query string. If a page embeds another in an iframe, list only the outer page.{split && <> The variant column assigns each page to a split-test variant.</>}{isDefault && <span style={{ color: "var(--ds-gray-600)" }}> · currently using the built-in default</span>}</div>
        </div>
        <div style={{ padding: 24, overflowY: "auto", flex: 1 }}>
          {rows === null ? <div style={{ color: "var(--ds-gray-600)" }}>Loading…</div> : (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {rows.map((r, i) => (
                <div className="repeater-row" key={i} style={{ display: "flex", gap: 8, alignItems: "center" }}>
                  <input aria-label={`Registration page URL ${i + 1}`} style={{ ...S.inp, flex: 1, minWidth: 0, fontSize: 13 }} placeholder="https://drshumardworkshop.com/webinar" value={r.url} onChange={e => update(i, "url", e.target.value)} />
                  {split && <select aria-label={`Variant for registration page ${i + 1}`} style={{ ...S.inp, width: 130, fontSize: 13 }} value={r.variant} onChange={e => update(i, "variant", e.target.value)}>
                    <option value="A">A</option><option value="B">B</option><option value="C">C</option><option value="undetected">No variant</option>
                  </select>}
                  <button aria-label={`Remove registration page ${i + 1}`} style={{ ...S.btnGhost, padding: "6px 9px" }} onClick={() => remove(i)} title="Remove">✕</button>
                </div>
              ))}
              <button style={{ ...S.btnLight, alignSelf: "flex-start", fontSize: 13 }} onClick={add}>+ Add page</button>
              {rows.length === 0 && <div style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>{hasDefault ? "No pages listed — saving empty reverts to the default (/webinar→A, /webinar-page→B)." : "Add a page to count tracked visitors."}</div>}
            </div>
          )}
        </div>
        <div style={{ display: "flex", justifyContent: "flex-end", alignItems: "center", gap: 10, padding: "16px 24px", borderTop: "1px solid var(--ds-border)" }}>
          <label style={{ marginRight: "auto", display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-700)", cursor: "pointer" }}><input type="checkbox" checked={recount} onChange={e => setRecount(e.target.checked)} />Recount past days too</label>
          <button style={S.btnGhost} onClick={onClose}>Cancel</button>
          <button style={{ ...S.btnDark, opacity: (saving || rows === null) ? 0.6 : 1 }} disabled={saving || rows === null} onClick={save}>{saving ? "Saving…" : "Save"}</button>
        </div>
      </div>
    </div>
  );
}

function SalesPagesModal({ flash, onClose, onSaved }) {
  useEscapeKey(onClose);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onClose}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner structured-dialog" role="dialog" aria-modal="true" aria-label="Sales pages" style={{ ...S.modal, maxWidth: 660, width: "92%", textAlign: "left", padding: 0, display: "flex", flexDirection: "column", maxHeight: "85vh" }} onClick={e => e.stopPropagation()}>
        <div style={{ padding: "20px 24px", borderBottom: "1px solid var(--ds-border)" }}>
          <h2 style={{ fontSize: 18, fontWeight: 600, margin: 0, color: "var(--ds-gray-900)" }}>Sales pages</h2>
          <div style={{ fontSize: 13, color: "var(--ds-gray-700)", marginTop: 4 }}>Name each sales/checkout page by its full URL (no query string, e.g. <code>https://drshumardworkshop.com/checkout2</code>). These labels drive the CRM journey, the <strong>Sales pages</strong> column/filter, and AI Insights questions like “how many people hit Sales B”.{isDefault && <span style={{ color: "var(--ds-gray-600)" }}> · currently using the built-in default</span>}</div>
        </div>
        <div style={{ padding: 24, overflowY: "auto", flex: 1 }}>
          {rows === null ? <div style={{ color: "var(--ds-gray-600)" }}>Loading…</div> : (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {rows.map((r, i) => (
                <div className="repeater-row" key={i} style={{ display: "flex", gap: 8, alignItems: "center" }}>
                  <input aria-label={`Sales page URL ${i + 1}`} style={{ ...S.inp, flex: 1, minWidth: 0, fontSize: 13 }} placeholder="https://drshumardworkshop.com/checkout2" value={r.url} onChange={e => update(i, "url", e.target.value)} />
                  <input aria-label={`Sales page label ${i + 1}`} style={{ ...S.inp, width: 150, fontSize: 13 }} placeholder="Sales B" value={r.label} onChange={e => update(i, "label", e.target.value)} />
                  <button aria-label={`Remove sales page ${i + 1}`} style={{ ...S.btnGhost, padding: "6px 9px" }} onClick={() => remove(i)} title="Remove">✕</button>
                </div>
              ))}
              <button style={{ ...S.btnLight, alignSelf: "flex-start", fontSize: 13 }} onClick={add}>+ Add page</button>
              {rows.length === 0 && <div style={{ fontSize: 12, color: "var(--ds-gray-600)" }}>No pages mapped — saving empty reverts to the default (/checkout→Legacy, /checkout1→Sales A, /checkout2→Sales B).</div>}
            </div>
          )}
        </div>
        <div style={{ display: "flex", justifyContent: "flex-end", gap: 10, padding: "16px 24px", borderTop: "1px solid var(--ds-border)" }}>
          <button style={S.btnGhost} onClick={onClose}>Cancel</button>
          <button style={{ ...S.btnDark, opacity: (saving || rows === null) ? 0.6 : 1 }} disabled={saving || rows === null} onClick={save}>{saving ? "Saving…" : "Save"}</button>
        </div>
      </div>
    </div>
  );
}

function LensEditor({ lens, onSave, onCancel }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
  const [name, setName] = useState(lens.name || "");
  const [metrics, setMetrics] = useState((lens.metrics || MK).filter(k => COL_LABELS[k]));
  const toggle = (m) => setMetrics(prev => prev.includes(m) ? prev.filter(x => x !== m) : [...prev, m]);
  return (
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label={lens.id ? "Edit lens" : "Create lens"} style={{ ...S.modal, maxWidth: 420 }} onClick={e => e.stopPropagation()}>
        <div style={{ width: 44, height: 44, borderRadius: 12, background: "var(--ds-blue-100)", display: "flex", alignItems: "center", justifyContent: "center", margin: "0 auto 16px" }}><I d="M15 12a3 3 0 11-6 0 3 3 0 016 0zM2.458 12C3.732 7.943 7.523 5 12 5c4.478 0 8.268 2.943 9.542 7-1.274 4.057-5.064 7-9.542 7-4.477 0-8.268-2.943-9.542-7z" size={22} stroke="var(--ds-blue-700)" sw={2} /></div>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6, textAlign: "center" }}>{lens.id ? "Edit lens" : "Create lens"}</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 20, textAlign: "center" }}>Choose a name and the metrics to include</div>
        <div style={{ marginBottom: 16 }}>
          <label htmlFor="lens-name" style={{ fontSize: 12, fontWeight: 600, color: "var(--ds-gray-800)", display: "block", marginBottom: 6 }}>Lens name</label>
          <input id="lens-name" style={S.inp} value={name} onChange={e => setName(e.target.value)} placeholder="e.g. Funnel Overview" autoFocus />
        </div>
        <div style={{ marginBottom: 20 }}>
          <label style={{ fontSize: 12, fontWeight: 600, color: "var(--ds-gray-800)", display: "block", marginBottom: 8 }}>Metrics</label>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 6 }}>
            {MK.filter(m => COL_LABELS[m]).map(m => (
              <label key={m} style={{ display: "flex", alignItems: "center", gap: 8, padding: "8px 10px", borderRadius: 8, border: `1px solid ${metrics.includes(m) ? "var(--ds-border-hover)" : "var(--ds-border)"}`, background: metrics.includes(m) ? "var(--ds-blue-100)" : "#fff", cursor: "pointer", fontSize: 13, fontWeight: 500, color: metrics.includes(m) ? "var(--ds-blue-700)" : "var(--ds-gray-700)", transition: "all 0.15s" }}>
                <input type="checkbox" checked={metrics.includes(m)} onChange={() => toggle(m)} style={{ accentColor: "var(--ds-blue-700)" }} />
                {COL_LABELS[m]}
              </label>
            ))}
          </div>
        </div>
        <div style={{ display: "flex", gap: 10 }}>
          <button style={{ ...S.btnLight, flex: 1, justifyContent: "center" }} onClick={onCancel}>Cancel</button>
          <button style={{ ...S.btnDark, flex: 1, justifyContent: "center" }} disabled={!name.trim() || metrics.length === 0} onClick={() => onSave({ id: lens.id, name: name.trim(), metrics })}>{lens.id ? "Update" : "Create"}</button>
        </div>
      </div>
    </div>
  );
}

function ColumnEditor({ columns, onSave, onCancel, isAdmin }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
  const [items, setItems] = useState(columns.map(c => ({ ...c })));
  const [propagating, setPropagating] = useState(false);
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
  const CE = {
    list: { display: "flex", flexDirection: "column", gap: 2, maxHeight: 400, overflowY: "auto", marginBottom: 20 },
    item: (isDragging, isOver) => ({ display: "flex", alignItems: "center", gap: 10, padding: "10px 12px", background: isDragging ? "var(--ds-blue-100)" : isOver ? "var(--ds-gray-100)" : "var(--ds-background-200)", border: `1px solid ${isDragging || isOver ? "var(--ds-border-hover)" : "var(--ds-border)"}`, borderRadius: 8, cursor: "grab", transition: "all 150ms ease", opacity: isDragging ? 0.65 : 1, transform: isDragging ? "scale(0.985)" : "scale(1)" }),
    grip: { color: "var(--ds-gray-600)", fontSize: 14, cursor: "grab", userSelect: "none", display: "flex", flexDirection: "column", lineHeight: 0.5, letterSpacing: 2 },
    label: { flex: 1, fontSize: 14, fontWeight: 500, color: "var(--ds-gray-900)" },
    badge: { fontSize: 10, fontWeight: 600, padding: "2px 6px", borderRadius: 4, textTransform: "uppercase", letterSpacing: "0.04em" },
  };
  return (
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label="Reorder columns" style={{ ...S.modal, maxWidth: 440, textAlign: "left" }} onClick={e => e.stopPropagation()}>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 16 }}>
          <div>
            <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)" }}>Edit column order</div>
            <div style={{ fontSize: 13, color: "var(--ds-gray-700)", marginTop: 4 }}>Drag or use the arrow buttons. Day &amp; Date are always first.</div>
          </div>
        </div>
        <div style={CE.list}>
          {items.map((col, i) => (
            <div
              key={col.key}
              draggable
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
                <button type="button" draggable={false} aria-label={`Move ${col.label} up`} title="Move up" disabled={i === 0} style={{ ...S.btnGhost, minHeight: 28, padding: "4px 6px" }} onMouseDown={e => e.stopPropagation()} onClick={() => moveItem(i, -1)}>↑</button>
                <button type="button" draggable={false} aria-label={`Move ${col.label} down`} title="Move down" disabled={i === items.length - 1} style={{ ...S.btnGhost, minHeight: 28, padding: "4px 6px" }} onMouseDown={e => e.stopPropagation()} onClick={() => moveItem(i, 1)}>↓</button>
              </div>
            </div>
          ))}
        </div>
        <div style={{ display: "flex", gap: 10, justifyContent: "space-between", flexWrap: "wrap" }}>
          <div style={{ display: "flex", gap: 10, alignItems: "center" }}>
            <button style={{ ...S.btnGhost, fontSize: 13, color: "var(--ds-gray-700)" }} onClick={reset}>Reset to default</button>
            {isAdmin && (
              <button
                style={{ ...S.btnGhost, fontSize: 12, color: "var(--ds-blue-700)", opacity: propagating ? 0.5 : 1 }}
                disabled={propagating}
                onClick={async () => {
                  setPropagating(true);
                  setStatusMsg(null);
                  try {
                    // First save the current order
                    onSave(items.map(c => c.key));
                    // Then propagate to all users
                    const headers = await getAuthHeaders();
                    const res = await fetch(`${API_BASE}/api/settings/propagate-col-order`, { method: "POST", headers });
                    const data = await res.json();
                    if (data.success) setStatusMsg(`Pushed to ${data.updated} user${data.updated !== 1 ? "s" : ""}`);
                    else setStatusMsg(data.error || "Failed");
                  } catch { setStatusMsg("Network error"); }
                  setPropagating(false);
                }}
              >
                {propagating ? "Pushing…" : "Set as default for all"}
              </button>
            )}
            {statusMsg && <span style={{ fontSize: 12, color: "#047857", fontWeight: 500 }}>{statusMsg}</span>}
          </div>
          <div style={{ display: "flex", gap: 10 }}>
            <button style={{ ...S.btnLight, justifyContent: "center" }} onClick={onCancel}>Cancel</button>
            <button style={{ ...S.btnDark, justifyContent: "center" }} onClick={() => onSave(items.map(c => c.key))}>Save order</button>
          </div>
        </div>
      </div>
    </div>
  );
}

function AuthPasswordInput({ visibilityLabel, ...inputProps }) {
  const [visible, setVisible] = useState(false);
  return (
    <div className="auth-password-field">
      <input {...inputProps} type={visible ? "text" : "password"} />
      <button type="button" aria-label={visibilityLabel} aria-pressed={visible} aria-controls={inputProps.id} onClick={() => setVisible(value => !value)}>
        <I d={visible ? "M3 3l18 18M10.6 10.6a2 2 0 002.8 2.8M9.8 5.3A10 10 0 0112 5c5.9 0 10 7 10 7a19 19 0 01-3 3.7M6.3 6.3A22 22 0 002 12s4.1 7 10 7a11 11 0 005.7-1.7" : "M2 12s4.1-7 10-7 10 7 10 7-4.1 7-10 7S2 12 2 12zm13 0a3 3 0 11-6 0 3 3 0 016 0z"} size={18} />
      </button>
    </div>
  );
}

function ForgotPasswordModal({ initialEmail, onCancel, onSent }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <form ref={dialogRef} tabIndex={-1} className="modal-inner auth-dialog" role="dialog" aria-modal="true" aria-label="Reset password" style={{ ...S.modal, maxWidth: 400, textAlign: "left" }} onClick={e => e.stopPropagation()} onSubmit={send}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>Reset your password</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 18, lineHeight: 1.5 }}>Enter your account email and we'll send you a link to set a new password.</div>
        {err && <div role="alert" className="auth-notice auth-error">{err}</div>}
        <label htmlFor="forgot-email" className="auth-field-label">Email</label>
        <input id="forgot-email" data-dialog-initial-focus type="email" autoComplete="email" value={email} onChange={e => setEmail(e.target.value)} required className="auth-input" />
        <div className="auth-dialog-actions">
          <button type="button" className="auth-action auth-secondary" onClick={onCancel}>Cancel</button>
          <button type="submit" disabled={sending} aria-busy={sending} className="auth-action auth-primary">{sending ? "Sending…" : "Send reset link"}</button>
        </div>
      </form>
    </div>
  );
}

const inputStyle = { width: "100%", padding: "9px 12px", borderRadius: 8, border: "1px solid var(--ds-border-hover)", fontSize: 13, outline: "none", boxSizing: "border-box" };
const fieldLabel = { display: "block", fontSize: 12, fontWeight: 600, color: "#333", marginBottom: 5 };

const hintCode = { whiteSpace: "nowrap", fontSize: 11, color: "var(--ds-gray-600)", fontFamily: "monospace", background: "var(--ds-gray-100)", borderRadius: 4, padding: "0 4px" };
// Mirrors the server's event-name normalisation in POST /api/admin/funnels.
const slugEvent = (v) => String(v || "").trim().toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");

function NewFunnelModal({ funnel, onCancel, onCreated }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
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
  const [milestones, setMilestones] = useState(true);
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
      const r = await api.adminCreateFunnel({ key: key.trim(), label: label.trim(), fb_ad_account_id: fbId.trim() || undefined, fb_campaign_ids: fbId.trim() ? campaignIds : undefined, sources, events, webinar_milestones: milestones, split_test: splitTest }, funnel);
      setResult(r);
      onCreated?.();
    } catch (ex) { setErr(ex.message); }
    finally { setBusy(false); }
  };
  const copyKey = async () => {
    try { await navigator.clipboard.writeText(result.webhook_api_key); setCopied(true); setTimeout(() => setCopied(false), 2000); } catch {}
  };

  if (result) return (
    <div className="modal-backdrop" style={S.overlay} onClick={() => {}}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label="Funnel created" style={{ ...S.modal, maxWidth: 520, textAlign: "left" }} onClick={e => e.stopPropagation()}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>Funnel "{result.label}" is live</div>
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
          <button type="button" onClick={copyKey} style={{ ...S.btnDark, padding: "7px 14px", fontSize: 13 }}>{copied ? "Copied ✓" : "Copy key"}</button>
        </div>
        <div style={{ border: "1px solid var(--ds-border)", borderRadius: 8, padding: "10px 12px", marginBottom: 16, fontSize: 12, color: "var(--ds-gray-800)", lineHeight: 1.6 }}>
          <div style={{ fontWeight: 700, marginBottom: 4 }}>Webhook setup</div>
          <div><code style={hintCode}>POST {window.location.origin}/api/metrics/increment</code> with header <code style={hintCode}>X-API-Key</code> and a JSON body incl. <code style={hintCode}>email</code>, <code style={hintCode}>name</code>, <code style={hintCode}>phone</code>.</div>
          <div style={{ marginTop: 6 }}>{(result.events || []).map(e => <div key={e.column_name}>{e.display_label} → <code style={hintCode}>"field": "{e.column_name}"</code></div>)}</div>
          {result.webinar_milestones && <div>Stay-time → <code style={hintCode}>"field": "stayeduntil", "stayeduntil": 45 | 60 | 80</code></div>}
          {result.split_test && <div>Split test → add <code style={hintCode}>"variant": "A"</code> or <code style={hintCode}>"B"</code> to registrations (later events inherit it)</div>}
          <div style={{ marginTop: 6 }}>{result.columns.map(c => <div key={c.column_name}>{c.display_label} purchase → <code style={hintCode}>"field": "purchases", "source": "{c.source_label}"</code></div>)}</div>
        </div>
        <button type="button" style={{ ...S.btnDark, width: "100%", justifyContent: "center" }} onClick={onCancel}>Done</button>
      </div>
    </div>
  );

  return (
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <form ref={dialogRef} tabIndex={-1} className="modal-inner structured-dialog" role="dialog" aria-modal="true" aria-label="New funnel" style={{ ...S.modal, maxWidth: 560, textAlign: "left", maxHeight: "88vh", overflowY: "auto" }} onClick={e => e.stopPropagation()} onSubmit={submit}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>New funnel</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 18, lineHeight: 1.5 }}>Provisions a full workspace — database schema, dashboard, webhook key, AI tools — in one go.</div>
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 14, border: "1px solid #F5B7B7" }}>{err}</div>}
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12, marginBottom: 14 }}>
          <div>
            <label htmlFor="nf-label" style={fieldLabel}>Display name</label>
            <input id="nf-label" data-dialog-initial-focus value={label} onChange={e => setFromLabel(e.target.value)} required placeholder="YouTube Funnel" style={inputStyle} />
          </div>
          <div>
            <label htmlFor="nf-key" style={fieldLabel}>Key (schema name)</label>
            <input id="nf-key" value={key} onChange={e => { setKeyTouched(true); setKey(slugKey(e.target.value)); }} required pattern="[a-z][a-z0-9_]{1,20}" placeholder="youtube" style={{ ...inputStyle, fontFamily: "monospace" }} />
          </div>
        </div>
        <div style={{ marginBottom: 14 }}>
          <label htmlFor="nf-fb" style={fieldLabel}>Facebook ad account (optional — pulls daily spend)</label>
          <div style={{ display: "flex", gap: 8 }}>
            <input id="nf-fb" value={fbId} onChange={e => { setFbId(e.target.value); setFbCheck(null); }} placeholder="act_1234567890" style={{ ...inputStyle, flex: 1, fontFamily: "monospace" }} />
            <button type="button" disabled={checkingFb || !fbId.trim()} onClick={checkFb} style={{ ...S.btnLight, padding: "0 14px", fontSize: 13 }}>{checkingFb ? "Checking…" : "Validate"}</button>
          </div>
          {fbCheck && (fbCheck.ok
            ? <div style={{ fontSize: 12, color: "#0A7F43", marginTop: 6 }}>✓ {fbCheck.name}</div>
            : <div style={{ fontSize: 12, color: "#C00", marginTop: 6 }}>{fbCheck.error}</div>)}
          <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 4 }}>The system-user token must have access to this account (same Business Manager).</div>
          {fbId.trim() && (
            <div style={{ marginTop: 10 }}>
              <label htmlFor="nf-camps" style={fieldLabel}>Campaign IDs (optional)</label>
              <input id="nf-camps" value={campaignIds} onChange={e => setCampaignIds(e.target.value)} placeholder="120254030010970725, …" style={{ ...inputStyle, fontFamily: "monospace" }} />
              <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 4 }}>Only these campaigns count toward this funnel. Leave blank to count the whole account (minus campaigns other funnels claim) — if the account is shared and the campaign doesn't exist yet, leave the ad account blank too and add both later in Funnel settings.</div>
            </div>
          )}
        </div>
        <div style={{ marginBottom: 14 }}>
          <div style={fieldLabel}>Funnel events</div>
          <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginBottom: 6 }}>Each event becomes a dashboard column. Webhooks send the grey <code>field</code> value.</div>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: "4px 12px", marginBottom: 6 }}>
            {DEFAULT_EVENTS.map(e => (
              <label key={e.column_name} style={{ display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer" }}>
                <input type="checkbox" checked={stdPicked.has(e.column_name)} onChange={ev => setStdPicked(p => { const n = new Set(p); ev.target.checked ? n.add(e.column_name) : n.delete(e.column_name); return n; })} />
                {e.display_label} <code style={hintCode}>field: {e.column_name}</code>
              </label>
            ))}
            <label style={{ display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer" }}>
              <input type="checkbox" checked={milestones} onChange={e => setMilestones(e.target.checked)} />
              Stay-time 45/60/80 min <code style={hintCode}>field: stayeduntil</code>
            </label>
          </div>
          {customEvents.map((e, i) => (
            <div key={i} style={{ marginBottom: 6 }}>
              <div style={{ display: "flex", gap: 8 }}>
                <input value={e.event_type} aria-label="Event name" onChange={ev => setCustomEvents(cs => cs.map((x, j) => j === i ? { ...x, event_type: ev.target.value } : x))} placeholder='Event name (e.g. "leads")' style={{ ...inputStyle, flex: 1, fontFamily: "monospace" }} />
                <input value={e.display_label} aria-label="Column label" onChange={ev => setCustomEvents(cs => cs.map((x, j) => j === i ? { ...x, display_label: ev.target.value } : x))} placeholder="Column label (optional)" style={{ ...inputStyle, flex: 1 }} />
                <button type="button" aria-label="Remove event" onClick={() => setCustomEvents(cs => cs.filter((_, j) => j !== i))} style={{ ...S.btnLight, padding: "0 10px" }}>✕</button>
              </div>
              {slugEvent(e.event_type) && <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 3 }}>Webhooks send <code style={hintCode}>field: {slugEvent(e.event_type)}</code></div>}
            </div>
          ))}
          <button type="button" onClick={() => setCustomEvents(cs => [...cs, { event_type: "", display_label: "" }])} style={{ background: "none", border: "none", padding: 0, fontSize: 13, color: "var(--ds-blue-700)", cursor: "pointer", fontWeight: 600 }}>+ Add a custom event</button>
          <label style={{ display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer", marginTop: 10 }}>
            <input type="checkbox" checked={splitTest} onChange={e => setSplitTest(e.target.checked)} />
            Split test (A/B) <code style={hintCode}>"variant": "A" | "B"</code>
          </label>
        </div>
        <div style={{ marginBottom: 6 }}>
          <div style={fieldLabel}>Purchase columns</div>
          <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginBottom: 6 }}>Purchases are sent with <code>field: purchases</code>; the grey <code>source</code> value picks the column (unknown sources count as FB Purchases).</div>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: "4px 12px", marginBottom: 8 }}>
            {catalog.map(s => (
              <label key={s.source_label} style={{ display: "flex", alignItems: "center", gap: 7, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer" }}>
                <input type="checkbox" checked={picked.has(s.source_label)} onChange={e => setPicked(p => { const n = new Set(p); e.target.checked ? n.add(s.source_label) : n.delete(s.source_label); return n; })} />
                {s.display_label} <code style={hintCode}>source: {s.source_label}</code>
              </label>
            ))}
          </div>
          {customs.map((c, i) => (
            <div key={i} style={{ marginBottom: 6 }}>
              <div style={{ display: "flex", gap: 8 }}>
                <input value={c.source_label} aria-label="Webhook source" onChange={e => setCustoms(cs => cs.map((x, j) => j === i ? { ...x, source_label: e.target.value } : x))} placeholder='Webhook source (e.g. "TikTok")' style={{ ...inputStyle, flex: 1 }} />
                <input value={c.display_label} aria-label="Column label" onChange={e => setCustoms(cs => cs.map((x, j) => j === i ? { ...x, display_label: e.target.value } : x))} placeholder="Column label (optional)" style={{ ...inputStyle, flex: 1 }} />
                <button type="button" aria-label="Remove source" onClick={() => setCustoms(cs => cs.filter((_, j) => j !== i))} style={{ ...S.btnLight, padding: "0 10px" }}>✕</button>
              </div>
              {c.source_label.trim() && <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 3 }}>Webhooks send <code style={hintCode}>field: purchases</code> + <code style={hintCode}>source: {c.source_label.trim()}</code></div>}
            </div>
          ))}
          <button type="button" onClick={() => setCustoms(cs => [...cs, { source_label: "", display_label: "" }])} style={{ background: "none", border: "none", padding: 0, fontSize: 13, color: "var(--ds-blue-700)", cursor: "pointer", fontWeight: 600 }}>+ Add a new source</button>
        </div>
        <div style={{ fontSize: 11, color: "var(--ds-gray-600)", margin: "10px 0 16px" }}>Purchases are always tracked; events and purchase sources define the funnel's own columns. Dashboard, webhooks, editors, and the AI all pick them up automatically.</div>
        <div style={{ display: "flex", gap: 10 }}>
          <button type="button" style={{ ...S.btnLight, flex: 1, justifyContent: "center" }} onClick={onCancel}>Cancel</button>
          <button type="submit" disabled={busy} aria-busy={busy} style={{ ...S.btnDark, flex: 1, justifyContent: "center" }}>{busy ? "Provisioning…" : "Create funnel"}</button>
        </div>
      </form>
    </div>
  );
}

function FunnelSettingsModal({ funnel, onCancel, onChanged, onEditPages }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <form ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label="Funnel settings" style={{ ...S.modal, maxWidth: 520, textAlign: "left", maxHeight: "88vh", overflowY: "auto" }} onClick={e => e.stopPropagation()} onSubmit={save}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>Funnel settings — {loaded?.label || FUNNEL_META[funnel]?.label || funnel}</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 14, lineHeight: 1.5 }}>Name, Facebook spend source, tracked registration pages and split test for this funnel. Key: <code>{funnel}</code></div>
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #F5B7B7" }}>{err}</div>}
        {notice && <div role="status" style={{ background: "#F0FDF4", color: "#166534", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #BBF7D0" }}>{notice}</div>}
        {!loaded ? <div style={{ fontSize: 13, color: "var(--ds-gray-600)", marginBottom: 14 }}>{err ? "" : "Loading…"}</div> : <>
          <div style={{ marginBottom: 14 }}>
            <label htmlFor="fs-label" style={fieldLabel}>Display name</label>
            <input id="fs-label" data-dialog-initial-focus value={label} onChange={e => setLabel(e.target.value)} required style={inputStyle} />
          </div>
          <div style={{ marginBottom: 14 }}>
            <label htmlFor="fs-fb" style={fieldLabel}>Facebook ad account</label>
            <input id="fs-fb" value={fbId} onChange={e => setFbId(e.target.value)} placeholder="act_1234567890 (blank = no Facebook spend)" style={{ ...inputStyle, fontFamily: "monospace" }} />
          </div>
          <div style={{ marginBottom: 6 }}>
            <label htmlFor="fs-camps" style={fieldLabel}>Campaign IDs</label>
            <input id="fs-camps" value={campaignIds} disabled={!fbId.trim()} onChange={e => setCampaignIds(e.target.value)} placeholder={fbId.trim() ? "blank = whole account" : "link an ad account first"} style={{ ...inputStyle, fontFamily: "monospace" }} />
            <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 4 }}>Comma-separated. Only these campaigns count toward this funnel; blank counts the whole account minus campaigns other funnels claim. Each id is checked against Meta on save.</div>
          </div>
          {loaded.shared_with?.length > 0 && (
            <div style={{ fontSize: 12, color: "var(--ds-gray-700)", background: "var(--ds-gray-100)", borderRadius: 8, padding: "8px 12px", margin: "10px 0 0" }}>
              Shares {loaded.fb_ad_account_id} with: {loaded.shared_with.map(o => `${o.label} (${o.fb_campaign_ids.length ? `campaigns ${o.fb_campaign_ids.join(", ")}` : "everything else"})`).join(" · ")}
            </div>
          )}
          <div style={{ marginTop: 16 }}>
            <label style={{ display: "flex", alignItems: "flex-start", gap: 8, fontSize: 13, color: "var(--ds-gray-800)", cursor: "pointer" }}>
              <input type="checkbox" checked={splitTest} onChange={e => setSplitTest(e.target.checked)} style={{ marginTop: 2 }} />
              <span><strong>Split test (A/B)</strong><br /><span style={{ fontSize: 11, color: "var(--ds-gray-600)" }}>Adds the All / A / B / Undetected toggle and the A/B settings menu (start date, which pages are A or B) to the dashboard. Webhooks tag registrations with <code>"variant": "A"</code> or <code>"B"</code>; later events inherit it by email/phone.</span></span>
            </label>
          </div>
          <div style={{ display: "flex", gap: 10, margin: "16px 0" }}>
            <button type="button" style={{ ...S.btnLight, flex: 1, justifyContent: "center" }} onClick={onCancel}>Close</button>
            <button type="submit" disabled={busy || !dirty} aria-busy={busy} style={{ ...S.btnDark, flex: 1, justifyContent: "center" }}>{busy ? "Saving…" : "Save"}</button>
          </div>
          <div style={{ borderTop: "1px solid var(--ds-border)", padding: "14px 0" }}>
            <div style={fieldLabel}>Counted registration pages</div>
            <div style={{ fontSize: 12, color: "var(--ds-gray-700)", marginBottom: 8, wordBreak: "break-all" }}>{pages === null ? "Loading…" : pages.length ? pages.join(" · ") : "Add a page to count tracked visitors."}</div>
            <button type="button" disabled={dirty} title={dirty ? "Save changes first" : ""} onClick={onEditPages} style={{ ...S.btnLight, padding: "7px 14px", fontSize: 13 }}>Edit counted pages</button>
          </div>
          {loaded.fb_ad_account_id && (
            <div style={{ borderTop: "1px solid var(--ds-border)", paddingTop: 14 }}>
              <div style={fieldLabel}>Re-pull Facebook spend for past days</div>
              <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginBottom: 8 }}>The daily sync only updates today. After changing the account or campaigns, re-pull from the date the change should apply — this also refreshes every funnel sharing the ad account. Up to 120 days.</div>
              <div style={{ display: "flex", gap: 8 }}>
                <input type="date" aria-label="Re-pull from" value={since} max={new Date().toLocaleDateString("en-CA", { timeZone: "America/Los_Angeles" })} onChange={e => setSince(e.target.value)} style={{ ...inputStyle, flex: 1 }} />
                <button type="button" disabled={busy || !since || dirty} onClick={resync} title={dirty ? "Save changes first" : ""} style={{ ...S.btnLight, padding: "0 14px", fontSize: 13 }}>{busy ? "Working…" : "Re-pull spend"}</button>
              </div>
            </div>
          )}
        </>}
      </form>
    </div>
  );
}

function ManageColumnsModal({ funnel, onCancel, onChanged }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <form ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label="Purchase columns" style={{ ...S.modal, maxWidth: 480, textAlign: "left" }} onClick={e => e.stopPropagation()} onSubmit={add}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>Columns — {FUNNEL_META[funnel]?.label || funnel}</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 14, lineHeight: 1.5 }}>Add event columns or purchase sources: the column is created in the database and webhooks can use it immediately. Dashboards, editors, and the AI pick it up automatically.</div>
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
            <input id="ev-name" value={evName} onChange={e => setEvName(e.target.value)} placeholder='e.g. "leads"' style={{ ...inputStyle, fontFamily: "monospace" }} />
          </div>
          <div>
            <label htmlFor="ev-label" style={fieldLabel}>Column label (optional)</label>
            <input id="ev-label" value={evLabel} onChange={e => setEvLabel(e.target.value)} placeholder="defaults to name" style={inputStyle} />
          </div>
          <button type="button" disabled={busy || !evName.trim()} onClick={addEvent} style={{ ...S.btnDark, padding: "9px 14px", fontSize: 13 }}>Add event</button>
        </div>
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10, marginBottom: 16 }}>
          <div>
            <label htmlFor="pc-src" style={fieldLabel}>New purchase source (webhook value)</label>
            <input id="pc-src" data-dialog-initial-focus value={srcLabel} onChange={e => setSrcLabel(e.target.value)} required placeholder='e.g. "TikTok"' style={inputStyle} />
          </div>
          <div>
            <label htmlFor="pc-disp" style={fieldLabel}>Column label (optional)</label>
            <input id="pc-disp" value={dispLabel} onChange={e => setDispLabel(e.target.value)} placeholder="defaults to source" style={inputStyle} />
          </div>
        </div>
        <div style={{ display: "flex", gap: 10 }}>
          <button type="button" style={{ ...S.btnLight, flex: 1, justifyContent: "center" }} onClick={onCancel}>Close</button>
          <button type="submit" disabled={busy || !srcLabel.trim()} aria-busy={busy} style={{ ...S.btnDark, flex: 1, justifyContent: "center" }}>{busy ? "Adding…" : "Add column"}</button>
        </div>
      </form>
    </div>
  );
}

function FunnelAccessModal({ funnel, onCancel }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label="Funnel access" style={{ ...S.modal, maxWidth: 560, textAlign: "left" }} onClick={e => e.stopPropagation()}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>Funnel access — {FUNNEL_META[funnel]?.label || funnel}</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 14, lineHeight: 1.5 }}>Who can open this workspace, and what they can do. Viewers are read-only; admins can edit data, manage columns, and use the AI worker.</div>
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 12, border: "1px solid #F5B7B7" }}>{err}</div>}
        <div style={{ marginBottom: 14, maxHeight: 260, overflowY: "auto", border: "1px solid var(--ds-border)", borderRadius: 8 }}>
          {rows === null ? (
            <div style={{ padding: 14, fontSize: 13, color: "var(--ds-gray-600)" }}>Loading users…</div>
          ) : rows.map(u => (
            <div key={u.id} style={{ display: "flex", alignItems: "center", gap: 10, padding: "7px 12px", borderBottom: "1px solid var(--ds-border)", opacity: busyId === u.id ? 0.5 : 1 }}>
              <label style={{ display: "flex", alignItems: "center", gap: 8, flex: 1, minWidth: 0, cursor: u.is_you ? "not-allowed" : "pointer", fontSize: 13 }}>
                <input type="checkbox" checked={u.has_access} disabled={u.is_you || busyId === u.id} onChange={e => setUser(u, e.target.checked, u.role)} />
                <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{u.email}{u.is_you ? " (you)" : ""}</span>
              </label>
              <select value={u.role} disabled={!u.has_access || u.is_you || busyId === u.id} onChange={e => setUser(u, true, e.target.value)} style={{ fontSize: 12, padding: "4px 6px", borderRadius: 6, border: "1px solid var(--ds-border-hover)" }}>
                <option value="viewer">Viewer</option>
                <option value="admin">Admin</option>
              </select>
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
              <button type="button" onClick={copyLink} style={{ ...S.btnDark, padding: "6px 12px", fontSize: 12 }}>{copied ? "Copied ✓" : "Copy set-password link"}</button>
            </>}
          </div>
        )}
        <form onSubmit={invite} style={{ display: "flex", gap: 8, marginBottom: 16 }}>
          <input type="email" required value={invEmail} onChange={e => setInvEmail(e.target.value)} placeholder="person@example.com" style={{ ...inputStyle, flex: 1 }} />
          <select value={invRole} onChange={e => setInvRole(e.target.value)} style={{ fontSize: 13, padding: "0 8px", borderRadius: 8, border: "1px solid var(--ds-border-hover)" }}>
            <option value="viewer">Viewer</option>
            <option value="admin">Admin</option>
          </select>
          <button type="submit" disabled={inviting || !invEmail.trim()} style={{ ...S.btnDark, padding: "0 14px", fontSize: 13 }}>{inviting ? "Sending…" : "Send invite"}</button>
        </form>
        <button type="button" style={{ ...S.btnLight, width: "100%", justifyContent: "center" }} onClick={onCancel}>Done</button>
      </div>
    </div>
  );
}

function ResetLinkModal({ funnel, onCancel }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <form ref={dialogRef} tabIndex={-1} className="modal-inner" role="dialog" aria-modal="true" aria-label="Password reset link" style={{ ...S.modal, maxWidth: 460, textAlign: "left" }} onClick={e => e.stopPropagation()} onSubmit={generate}>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>Password reset link</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 13, marginBottom: 18, lineHeight: 1.5 }}>Generate a link you can send to a user directly (text, Slack, …). It opens the set-a-new-password screen. Single-use, expires in about an hour.</div>
        {err && <div role="alert" style={{ background: "#FFF7F7", color: "#C00", padding: "10px 14px", borderRadius: 8, fontSize: 13, marginBottom: 14, border: "1px solid #F5B7B7" }}>{err}</div>}
        <label htmlFor="reset-link-email" style={{ display: "block", fontSize: 13, fontWeight: 500, color: "#333", marginBottom: 6 }}>User's email</label>
        <input id="reset-link-email" data-dialog-initial-focus type="email" autoComplete="off" value={email} onChange={e => setEmail(e.target.value)} required style={{ width: "100%", padding: "10px 14px", borderRadius: 8, border: "1px solid var(--ds-border-hover)", fontSize: 14, outline: "none", boxSizing: "border-box", marginBottom: 16 }} />
        {result && (
          <div style={{ background: "var(--ds-gray-100)", border: "1px solid var(--ds-border)", borderRadius: 8, padding: "10px 12px", marginBottom: 16 }}>
            <div style={{ fontSize: 12, color: "var(--ds-gray-600)", marginBottom: 6 }}>Reset link for {result.email}</div>
            <div style={{ fontSize: 12, fontFamily: "monospace", wordBreak: "break-all", color: "var(--ds-gray-900)", marginBottom: 10, userSelect: "all" }}>{result.link}</div>
            <button type="button" onClick={copy} style={{ ...S.btnDark, padding: "7px 14px", fontSize: 13 }}>{copied ? "Copied ✓" : "Copy link"}</button>
          </div>
        )}
        <div style={{ display: "flex", gap: 10 }}>
          <button type="button" style={{ ...S.btnLight, flex: 1, justifyContent: "center" }} onClick={onCancel}>{result ? "Done" : "Cancel"}</button>
          <button type="submit" disabled={busy} aria-busy={busy} style={{ ...S.btnDark, flex: 1, justifyContent: "center" }}>{busy ? "Generating…" : result ? "Generate another" : "Generate link"}</button>
        </div>
      </form>
    </div>
  );
}

function Modal({ title, msg, onCancel, onConfirm }) {
  useEscapeKey(onCancel);
  const dialogRef = useDialogFocus();
  return (
    <div className="modal-backdrop" style={S.overlay} onClick={onCancel}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner" role="alertdialog" aria-modal="true" aria-label={title} style={S.modal} onClick={e => e.stopPropagation()}>
        <div style={{ width: 44, height: 44, borderRadius: 12, background: "var(--ds-red-100)", display: "flex", alignItems: "center", justifyContent: "center", margin: "0 auto 16px" }}><I d="M12 2a10 10 0 100 20 10 10 0 000-20zM12 8v4M12 16h.01" size={22} stroke="var(--ds-red-600)" sw={2} /></div>
        <div style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", marginBottom: 6 }}>{title}</div>
        <div style={{ color: "var(--ds-gray-700)", fontSize: 14, marginBottom: 28, lineHeight: 1.5 }}>{msg}</div>
        <div style={{ display: "flex", gap: 10 }}><button style={{ ...S.btnLight, flex: 1, justifyContent: "center" }} onClick={onCancel}>Cancel</button><button style={{ ...S.btnDark, background: "var(--ds-red-600)", borderColor: "var(--ds-red-600)", flex: 1, justifyContent: "center" }} onClick={onConfirm}>Delete</button></div>
      </div>
    </div>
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
  useEscapeKey(onClose);
  const dialogRef = useDialogFocus();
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
    <div className="modal-backdrop" style={S.overlay} onClick={onClose}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner structured-dialog report-detail-dialog" role="dialog" aria-modal="true" aria-label="Contact details" style={{ ...S.modal, maxWidth: 720, width: "92%", maxHeight: "85vh", padding: 0, textAlign: "left", display: "flex", flexDirection: "column", overflow: "hidden" }} onClick={e => e.stopPropagation()}>
        <div style={{ padding: "20px 24px", borderBottom: "1px solid var(--ds-border)", display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 16 }}>
          <div style={{ minWidth: 0 }}>
            <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 4, flexWrap: "wrap" }}>
              <h2 style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", margin: 0 }}>{title}</h2>
              <CrmStageBadge stage={c.stage} />
              {!c.is_tracked && <span style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.06em", color: "var(--ds-gray-600)", background: "var(--ds-gray-100)", padding: "2px 7px", borderRadius: 4 }}>LEGACY</span>}
              {c.is_shared_ip && <span title="Seen on a shared/NAT IP — identity was not auto-merged to avoid fusing strangers" style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.06em", color: "#B91C1C", background: "#FEE2E2", padding: "2px 7px", borderRadius: 4 }}>SHARED IP</span>}
              {linked.length > 0 && <button type="button" title="Other emails or phones fused into this person" style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.04em", color: "var(--ds-blue-700)", background: "var(--ds-blue-100)", border: "1px solid var(--ds-border)", padding: "2px 7px", borderRadius: 5, cursor: "pointer" }} onClick={() => setTab("linked")}>+{linked.length} linked</button>}
            </div>
            <div style={{ fontSize: 13, color: "var(--ds-gray-700)", display: "flex", gap: 12, flexWrap: "wrap" }}>
              {c.email && <span>{c.email}</span>}
              {c.phone && <span>{c.phone}</span>}
            </div>
            {isAdmin && c.email && (
              <div style={{ marginTop: 10 }}>
                {!linkOpen ? (
                  <button style={{ ...S.btnLight, padding: "4px 10px", fontSize: 12 }} onClick={() => setLinkOpen(true)} title="Attribute this person's events to their real registrant."><I d="M10 13a5 5 0 007.1 0l2-2a5 5 0 00-7.1-7.1l-1.1 1.1M14 11a5 5 0 00-7.1 0l-2 2A5 5 0 0012 20.1l1.1-1.1" size={13} /> Link to registrant</button>
                ) : (
                  <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                    <input aria-label="Registrant email to link" autoFocus style={{ ...S.inp, padding: "6px 10px", fontSize: 14, minWidth: 0, width: "min(240px, 100%)" }} placeholder="registrant email to attribute to…" value={linkTo} onChange={e => setLinkTo(e.target.value)} onKeyDown={e => { if (e.key === "Enter") submitLink(); }} />
                    <button style={{ ...S.btnDark, padding: "6px 12px", fontSize: 12 }} onClick={submitLink} disabled={!linkTo.trim()}>Link</button>
                    <button style={{ ...S.btnGhost, padding: "6px 8px", fontSize: 12 }} onClick={() => { setLinkOpen(false); setLinkTo(""); }}>Cancel</button>
                  </div>
                )}
              </div>
            )}
          </div>
          <button aria-label="Close contact details" style={S.btnGhost} onClick={onClose}><I d="M6 18L18 6M6 6l12 12" size={18} stroke="var(--ds-gray-700)" /></button>
        </div>
        <div className="dialog-tabs" role="tablist" aria-label="Contact details" style={{ display: "flex", gap: 4, padding: "0 24px", borderBottom: "1px solid var(--ds-border)" }}>
          {[["journey", `Journey (${timeline.length})`], ["clicks", `Clicks (${visits.length})`], ["linked", `Linked (${linked.length})`], ["details", "Details"]].map(([k, label]) => (
            <button role="tab" aria-selected={tab === k} key={k} onClick={() => setTab(k)} style={{ padding: "12px 14px", fontSize: 13, fontWeight: 600, background: "transparent", border: "none", borderBottom: tab === k ? "2px solid var(--ds-gray-900)" : "2px solid transparent", color: tab === k ? "var(--ds-gray-900)" : "var(--ds-gray-700)", cursor: "pointer", marginBottom: -1 }}>{label}</button>
          ))}
        </div>
        <div style={{ padding: 24, overflowY: "auto", flex: 1 }}>
          {tab === "journey" && (
            timeline.length === 0 ? <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)" }}>No journey events yet.</div> : (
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
            )
          )}
          {tab === "clicks" && (
            visits.length === 0 ? <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)" }}>{c.is_tracked ? "No page views tracked yet." : "This contact wasn't tracked by shumard.js, so there's no on-site click activity."}</div> : (
              <div style={{ display: "flex", flexDirection: "column" }}>
                {visits.map((v, i) => (
                  <div key={v.id || i} style={{ padding: "12px 0", borderBottom: i < visits.length - 1 ? "1px solid var(--ds-gray-100)" : "none" }}>
                    <div style={{ fontSize: 13, fontWeight: 500, color: "var(--ds-gray-900)", display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>{v.sales_page ? `Visited ${v.sales_page}` : (v.page_title || "Page view")}{v.sales_page && <span style={{ fontSize: 10, fontWeight: 700, letterSpacing: "0.03em", color: "#065F46", background: "#D1FAE5", padding: "2px 6px", borderRadius: 4 }}>SALES PAGE</span>}</div>
                    <div style={{ fontSize: 12, color: "var(--ds-gray-700)", wordBreak: "break-all", marginTop: 2 }}>{v.current_url}</div>
                    <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 2 }}>{new Date(v.timestamp).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}{v.referrer_url ? ` · from ${v.referrer_url}` : ""}</div>
                  </div>
                ))}
              </div>
            )
          )}
          {tab === "linked" && (
            linked.length === 0 ? <div style={{ textAlign: "center", padding: "32px 0", color: "var(--ds-gray-600)" }}>No other identities linked to this person.<div style={{ fontSize: 12, marginTop: 6 }}>Linked identities appear when the same person is seen under another email/phone on the same browser or IP (e.g. a purchase under a different checkout email).</div></div> : (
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
            )
          )}
          {tab === "details" && (
            <div style={{ display: "flex", flexDirection: "column", gap: 20 }}>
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
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

function EmailDrillModal({ drill, loading, onClose, onOpenContact }) {
  useEscapeKey(onClose);
  const dialogRef = useDialogFocus();
  const clicks = drill.clicks || [];
  const fmtWhen = (ts) => new Date(ts).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
  const fmtGap = (click, buy) => {
    const h = (new Date(buy).getTime() - new Date(click).getTime()) / 3600000;
    if (h < 1) return `${Math.max(1, Math.round(h * 60))}m later`;
    if (h < 48) return `${Math.round(h)}h later`;
    return `${Math.round(h / 24)}d later`;
  };
  return (
    <div className="modal-backdrop" style={S.overlay} onClick={onClose}>
      <div ref={dialogRef} tabIndex={-1} className="modal-inner structured-dialog report-detail-dialog" role="dialog" aria-modal="true" aria-label="Email click details" style={{ ...S.modal, maxWidth: 860, width: "94%", maxHeight: "85vh", padding: 0, textAlign: "left", display: "flex", flexDirection: "column", overflow: "hidden" }} onClick={e => e.stopPropagation()}>
        <div style={{ padding: "20px 24px", borderBottom: "1px solid var(--ds-border)", display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 16 }}>
          <div>
            <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", letterSpacing: "0.05em", color: "var(--ds-gray-700)" }}>Email source</div>
            <h2 style={{ fontSize: 18, fontWeight: 600, color: "var(--ds-gray-900)", margin: "2px 0 6px" }}>{drill.source}</h2>
            <div style={{ fontSize: 13, color: "var(--ds-gray-700)", display: "flex", gap: 14, flexWrap: "wrap" }}>
              <span><b style={{ color: "var(--ds-gray-900)" }}>{drill.total_clicks ?? clicks.length}</b> clicks</span>
              <span><b style={{ color: "var(--ds-gray-900)" }}>{drill.people ?? "—"}</b> people</span>
              <span><b style={{ color: "#047857" }}>{drill.buyers ?? 0}</b> buyers</span>
            </div>
          </div>
          <button aria-label="Close email click details" style={S.btnGhost} onClick={onClose}><I d="M6 18L18 6M6 6l12 12" size={18} stroke="var(--ds-gray-700)" /></button>
        </div>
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
              <div style={{ fontSize: 11, color: "var(--ds-gray-600)", marginTop: 10 }}>% of the {base.toLocaleString()} identified people who clicked this email. Post‑webinar emails reach people who already registered/attended — this is their overall funnel position.</div>
            </div>
          );
        })()}
        <div style={{ padding: 0, overflowY: "auto", flex: 1 }}>
          {loading ? (
            <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>Loading…</div>
          ) : clicks.length === 0 ? (
            <div style={{ textAlign: "center", padding: "48px 0", color: "var(--ds-gray-600)" }}>No clicks recorded for this source yet.</div>
          ) : (
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 13 }}>
              <thead>
                <tr>{["Person", "Clicked", "Landing page", "Purchase"].map((h, i) => <th key={h} style={{ ...S.th, textAlign: i === 1 || i === 3 ? "right" : "left", position: "sticky", top: 0 }}>{h}</th>)}</tr>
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
                      <td style={{ ...S.td, textAlign: "left", color: "var(--ds-gray-700)", maxWidth: 280, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }} title={c.current_url}>{path}</td>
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
        </div>
        {clicks.length >= 500 && <div style={{ padding: "10px 24px", borderTop: "1px solid var(--ds-border)", fontSize: 12, color: "var(--ds-gray-600)" }}>Showing the most recent 500 clicks.</div>}
      </div>
    </div>
  );
}

function EntryForm({ initial, onSubmit, onCancel, isMobile }) {
  const today = getLADate();
  const defaults = initial
    ? { fb_spend: initial.fb_spend ?? 0, fb_link_clicks: initial.fb_link_clicks ?? 0, ...Object.fromEntries(FUNNEL_EVENTS.map(e => [e.column_name, initial[e.column_name] ?? 0])), ...Object.fromEntries(FUNNEL_SOURCES.map(s => [s.column_name, initial[s.column_name] ?? 0])), ...Object.fromEntries((FUNNEL_MILESTONES ? MILESTONE_COLS : []).map(k => [k, initial[k] ?? 0])) }
    : { fb_spend: "", fb_link_clicks: "", ...Object.fromEntries(FUNNEL_EVENTS.map(e => [e.column_name, ""])), ...Object.fromEntries(FUNNEL_SOURCES.map(s => [s.column_name, ""])), ...Object.fromEntries((FUNNEL_MILESTONES ? MILESTONE_COLS : []).map(k => [k, ""])) };
  const [f, setF] = useState({ date: initial?.date || today, ...defaults });
  const set = (k, v) => setF(p => ({ ...p, [k]: v }));
  const go = () => onSubmit({ date: f.date, day: getLADay(f.date), fb_spend: parseFloat(f.fb_spend) || 0, fb_link_clicks: parseInt(f.fb_link_clicks) || 0, ...Object.fromEntries(FUNNEL_EVENTS.map(e => [e.column_name, parseInt(f[e.column_name]) || 0])), ...Object.fromEntries(FUNNEL_SOURCES.map(s => [s.column_name, parseInt(f[s.column_name]) || 0])), ...Object.fromEntries((FUNNEL_MILESTONES ? MILESTONE_COLS : []).map(k => [k, parseInt(f[k]) || 0])) });
  const fieldGroups = [
    { title: "Traffic", description: "Spend and link clicks reported by Meta", fields: [{ k: "fb_spend", l: "Facebook spend ($)", step: "0.01", ph: "0.00" }, { k: "fb_link_clicks", l: AD_LINK_CLICKS, ph: "0" }] },
    { title: "Funnel events", description: "This funnel's event counts", fields: FUNNEL_EVENTS.map(e => ({ k: e.column_name, l: e.display_label, ph: "0" })) },
    { title: "Purchase sources", description: "Attribute purchases to their source", fields: FUNNEL_SOURCES.map(s => ({ k: s.column_name, l: s.display_label, ph: "0" })) },
    ...(FUNNEL_MILESTONES ? [{ title: "Retention", description: "How long attendees stayed", fields: [{ k: "stayed_45", l: "Stayed 45 minutes", ph: "0" }, { k: "stayed_60", l: "Stayed 60 minutes", ph: "0" }, { k: "stayed_80", l: "Stayed 80 minutes", ph: "0" }] }] : []),
  ];
  return (
    <div className="fi form-container" style={S.fc}>
      <div style={S.fh}><div style={{ ...S.formBadge, background: initial ? "var(--ds-blue-100)" : "var(--ds-green-100)", color: initial ? "var(--ds-blue-700)" : "var(--ds-green-600)" }}>{initial ? "EDIT ENTRY" : "NEW ENTRY"}</div><h1 style={S.ft}>{initial ? `Update ${fmtDateNice(initial.date)}` : "Add daily metrics"}</h1><p style={S.fs}>Record the day’s traffic, engagement, purchases, and retention. Empty fields are saved as zero.</p></div>
      <div className="form-card" style={S.fcard}>
        <div style={{ marginBottom: 24 }}><label htmlFor="entry-date" style={S.fl}>Date <span style={{ color: "var(--ds-gray-600)", fontWeight: 400 }}>(MM/DD/YYYY)</span></label><input id="entry-date" style={S.inp} value={f.date} onChange={e => set("date", e.target.value)} placeholder="03/14/2026" disabled={!!initial} />{!initial && f.date && <div style={S.hint}>{getLADay(f.date)}</div>}</div>
        {fieldGroups.map(group => (
          <fieldset className="form-section" key={group.title}>
            <legend>{group.title}</legend>
            <p>{group.description}</p>
            <div className="form-section-grid">
              {group.fields.map(fi => (<div key={fi.k}><label htmlFor={`entry-${fi.k}`} style={S.fl}>{fi.l}</label><input id={`entry-${fi.k}`} style={{ ...S.inp, textAlign: "right" }} type="number" inputMode={fi.step ? "decimal" : "numeric"} min="0" step={fi.step || "1"} placeholder={fi.ph} value={f[fi.k]} onChange={e => set(fi.k, e.target.value)} /></div>))}
            </div>
          </fieldset>
        ))}
        <div style={S.fa}><button type="button" style={S.btnLight} onClick={onCancel}>Cancel</button><button type="button" style={S.btnDark} onClick={go}>{initial ? "Update entry" : "Add entry"}</button></div>
      </div>
    </div>
  );
}

function CMForm({ initial, onSubmit, onCancel, metrics, customs = [] }) {
  const [f, setF] = useState({ id: initial?.id || "", name: initial?.name || "", formula: initial?.formula || "", format: initial?.format || "number" });
  // Build context from other custom metrics for preview
  const otherCustoms = customs.filter(cm => cm.name !== f.name);
  const previewCtx = metrics.length > 0 ? evalAllCustoms(otherCustoms, metrics[0]) : {};
  const preview = f.formula && metrics.length > 0 ? evalFormula(f.formula, metrics[0], previewCtx) : null;
  const allVars = [...MK, ...otherCustoms.map(cm => cm.name)];
  return (
    <div className="fi" style={S.fc}>
      <div style={S.fh}><h1 style={S.ft}>{initial ? `Edit “${initial.name}”` : "Create custom metric"}</h1><p style={S.fs}>Build a reusable metric from your existing funnel data.</p></div>
      <div style={S.fcard}>
        <div style={{ marginBottom: 20 }}><label htmlFor="metric-name" style={S.fl}>Metric name</label><input id="metric-name" style={S.inp} value={f.name} onChange={e => setF(p => ({ ...p, name: e.target.value }))} placeholder="e.g. CTA click rate" /></div>
        <div style={{ marginBottom: 20 }}><label htmlFor="metric-formula" style={S.fl}>Formula</label><input id="metric-formula" spellCheck="false" style={{ ...S.inp, fontFamily: mono }} value={f.formula} onChange={e => setF(p => ({ ...p, formula: e.target.value }))} placeholder="e.g. clickedcta / viewedcta * 100" /><div style={S.hint}>Available variables: {allVars.join(", ")}</div></div>
        <div style={{ marginBottom: 20 }}><span style={S.fl}>Display format</span><div role="group" aria-label="Display format" style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>{[{ v: "number", l: "Number" }, { v: "percent", l: "Percent (%)" }, { v: "currency", l: "Currency ($)" }].map(o => (<button type="button" aria-pressed={f.format === o.v} key={o.v} style={f.format === o.v ? S.fmtA : S.fmtB} onClick={() => setF(p => ({ ...p, format: o.v }))}>{o.l}</button>))}</div></div>
        {metrics.length > 0 && f.formula && (<div style={S.prev}><div style={{ fontSize: 11, fontWeight: 600, letterSpacing: "0.06em", textTransform: "uppercase", color: "var(--ds-gray-700)", marginBottom: 8 }}>Preview ({fmtDateNice(metrics[0].date)})</div><div style={{ fontSize: 28, fontWeight: 600, color: preview !== null ? "var(--ds-gray-900)" : "var(--ds-red-600)" }}>{fmtVal(preview, f.format)}</div></div>)}
        <div style={S.fa}><button type="button" style={S.btnGhost} onClick={onCancel}>Cancel</button><button type="button" style={{ ...S.btnDark, opacity: f.name && f.formula ? 1 : 0.4 }} onClick={() => f.name && f.formula && onSubmit(f)} disabled={!f.name || !f.formula}>{initial ? "Update metric" : "Create metric"}</button></div>
      </div>
    </div>
  );
}

// Chat data-viz primitives. Specs follow the dataviz method: categorical hues
// in a FIXED validated order (never cycled past 8, CVD-checked on white),
// single hue when one series carries magnitude, thin marks with rounded
// data-ends, hairline grid, legend only for ≥2 series, tooltips on every mark,
// values in ink (never the series color).
const CHART_COLORS = ['#2a78d6', '#eb6834', '#1baf7a', '#eda100', '#e87ba4', '#008300', '#4a3aa7', '#e34948'];
const VIZ = { grid: 'var(--ds-border)', axis: 'var(--ds-gray-400)', muted: 'var(--ds-gray-600)', ink: 'var(--ds-gray-900)', sub: 'var(--ds-gray-700)', surface: 'var(--ds-background-100)', good: 'var(--ds-green-600)', bad: 'var(--ds-red-600)' };

function niceCeil(n) {
  if (n <= 0) return 1;
  const exp = Math.pow(10, Math.floor(Math.log10(n)));
  const norm = n / exp;
  let nice;
  if (norm <= 1) nice = 1;
  else if (norm <= 2) nice = 2;
  else if (norm <= 5) nice = 5;
  else nice = 10;
  return nice * exp;
}
function fmtChartNum(v) {
  if (!Number.isFinite(v)) return '';
  const abs = Math.abs(v);
  if (abs >= 1e6) return (v / 1e6).toFixed(abs >= 1e7 ? 0 : 1) + 'M';
  if (abs >= 1e3) return (v / 1e3).toFixed(abs >= 1e4 ? 0 : 1) + 'k';
  if (Number.isInteger(v)) return String(v);
  if (abs >= 10) return v.toFixed(0);
  if (abs >= 1) return v.toFixed(1);
  if (abs > 0) return v.toFixed(2);
  return '0';
}

const fmtTipNum = (v) => Number.isFinite(v) ? v.toLocaleString(undefined, { maximumFractionDigits: 2 }) : '—';

// One fixed-position tooltip shared by all marks of a chart.
function useVizTip() {
  const [tip, setTip] = useState(null); // { x, y, title, lines:[{swatch,text}] }
  const show = (e, title, lines) => setTip({ x: e.clientX, y: e.clientY, title, lines });
  const move = (e) => setTip(t => (t ? { ...t, x: e.clientX, y: e.clientY } : t));
  const hide = () => setTip(null);
  const node = tip ? (
    <div style={{ position: 'fixed', left: Math.min(tip.x + 12, (typeof window !== 'undefined' ? window.innerWidth : 1000) - 250), top: tip.y + 14, zIndex: 1000, background: 'var(--ds-gray-900)', color: '#fff', borderRadius: 8, padding: '8px 11px', fontSize: 12, lineHeight: 1.55, pointerEvents: 'none', boxShadow: 'var(--ds-shadow-menu)', maxWidth: 240 }}>
      {tip.title && <div style={{ fontWeight: 600 }}>{tip.title}</div>}
      {(tip.lines || []).map((l, i) => (
        <div key={i} style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
          {l.swatch && <span style={{ width: 8, height: 8, borderRadius: 2, background: l.swatch, display: 'inline-block', flexShrink: 0 }} />}
          <span>{l.text}</span>
        </div>
      ))}
    </div>
  ) : null;
  return { show, move, hide, node };
}

const CHART_WRAP = { margin: "12px 0", padding: 16, border: "1px solid var(--ds-border)", borderRadius: 8, background: "var(--ds-background-100)" };
const CHART_TITLE = { fontSize: 13, fontWeight: 600, color: VIZ.ink, marginBottom: 8 };
const CHART_LEGEND = { display: "flex", flexWrap: "wrap", gap: 14, marginTop: 8, justifyContent: "center" };
const CHART_LEGEND_ITEM = { display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12, color: VIZ.sub };

// Rounded data-end, square baseline (4px cap; plain rect when too small).
function barPath(x, y, w, h, up) {
  const r = Math.min(4, w / 2, h);
  if (h <= 0 || r <= 0) return `M${x},${y} h${w} v${h} h${-w} Z`;
  if (up) return `M${x},${y + h} v${-(h - r)} q0,${-r} ${r},${-r} h${w - 2 * r} q${r},0 ${r},${r} v${h - r} Z`;
  return `M${x},${y} v${h - r} q0,${r} ${r},${r} h${w - 2 * r} q${r},0 ${r},${-r} v${-(h - r)} Z`;
}

// Part-to-whole donut: slices in fixed categorical order (sorted by size,
// tail folded into "Other"), 2px surface gaps, total in the center, legend
// carries label + value + share (identity is never color-alone).
function DonutChart({ spec, tip }) {
  let rows = (spec.data || [])
    .map(d => ({ label: String(d.label ?? d[spec.x] ?? '?'), value: Number(d.value ?? d.y) }))
    .filter(r => Number.isFinite(r.value) && r.value > 0);
  if (!rows.length) return <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>(empty chart)</div>;
  rows.sort((a, b) => b.value - a.value);
  if (rows.length > 6) {
    const rest = rows.slice(5).reduce((s, r) => s + r.value, 0);
    rows = [...rows.slice(0, 5), { label: 'Other', value: rest }];
  }
  const total = rows.reduce((s, r) => s + r.value, 0);
  const H = 210, cx = 105, cy = 105, R = 88, ir = 56;
  let a = -Math.PI / 2;
  const slices = rows.map((r, i) => {
    const a0 = a; a += (r.value / total) * 2 * Math.PI;
    return { ...r, a0, a1: a, pct: Math.round(r.value / total * 1000) / 10, color: CHART_COLORS[i % 8] };
  });
  const pt = (ang, rad) => [cx + rad * Math.cos(ang), cy + rad * Math.sin(ang)];
  const arc = (s) => {
    if (s.a1 - s.a0 >= 2 * Math.PI - 0.001) return null; // single full slice → ring
    const large = s.a1 - s.a0 > Math.PI ? 1 : 0;
    const [x0, y0] = pt(s.a0, R), [x1, y1] = pt(s.a1, R), [x2, y2] = pt(s.a1, ir), [x3, y3] = pt(s.a0, ir);
    return `M${x0},${y0} A${R},${R} 0 ${large} 1 ${x1},${y1} L${x2},${y2} A${ir},${ir} 0 ${large} 0 ${x3},${y3} Z`;
  };
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 20, flexWrap: 'wrap' }}>
      <svg viewBox={`0 0 210 ${H}`} style={{ width: 190, maxWidth: '45%', height: 'auto', flexShrink: 0 }}>
        {slices.map((s, i) => {
          const d = arc(s);
          const handlers = {
            onMouseEnter: (e) => tip.show(e, s.label, [{ swatch: s.color, text: `${fmtTipNum(s.value)} · ${s.pct}%` }]),
            onMouseMove: tip.move, onMouseLeave: tip.hide,
          };
          if (!d) return <circle key={i} cx={cx} cy={cy} r={(R + ir) / 2} fill="none" stroke={s.color} strokeWidth={R - ir} {...handlers} />;
          return <path key={i} d={d} fill={s.color} stroke={VIZ.surface} strokeWidth={2} {...handlers} />;
        })}
        <text x={cx} y={cy - 2} textAnchor="middle" fontSize={22} fontWeight={600} fill={VIZ.ink}>{fmtChartNum(total)}</text>
        <text x={cx} y={cy + 16} textAnchor="middle" fontSize={11} fill={VIZ.muted}>{spec.center_label || 'total'}</text>
      </svg>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 6, minWidth: 150, flex: 1 }}>
        {slices.map((s, i) => (
          <div key={i} style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 13 }}>
            <span style={{ width: 10, height: 10, borderRadius: 3, background: s.color, flexShrink: 0 }} />
            <span style={{ color: VIZ.sub, flex: 1, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{s.label}</span>
            <span style={{ color: VIZ.ink, fontWeight: 600, fontVariantNumeric: 'tabular-nums' }}>{fmtTipNum(s.value)}</span>
            <span style={{ color: VIZ.muted, fontVariantNumeric: 'tabular-nums', minWidth: 44, textAlign: 'right' }}>{s.pct}%</span>
          </div>
        ))}
      </div>
    </div>
  );
}

// Ranked categories (top states, campaigns by spend): horizontal bars, ONE hue
// (magnitude is the job), value in ink at each bar end, labels never clipped.
function HBarChart({ spec, tip }) {
  const xKey = spec.x || 'label';
  const sKey = (spec.series && spec.series[0] && spec.series[0].key) || 'value';
  const rows = (spec.data || [])
    .map(d => ({ label: String(d[xKey] ?? d.label ?? '?'), value: Number(d[sKey] ?? d.value) }))
    .filter(r => Number.isFinite(r.value))
    .slice(0, 20);
  if (!rows.length) return <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>(empty chart)</div>;
  const max = Math.max(...rows.map(r => r.value), 0) || 1;
  const W = 640, rowH = 30, barH = 18, LAB = 132, VAL = 64;
  const H = rows.length * rowH + 4;
  const innerW = W - LAB - VAL - 16;
  const color = (spec.series && spec.series[0] && spec.series[0].color) || CHART_COLORS[0];
  return (
    <svg viewBox={`0 0 ${W} ${H}`} style={{ width: '100%', height: 'auto', display: 'block' }}>
      {rows.map((r, i) => {
        const y = i * rowH + 2;
        const w = Math.max((r.value / max) * innerW, 1.5);
        const handlers = {
          onMouseEnter: (e) => tip.show(e, r.label, [{ swatch: color, text: fmtTipNum(r.value) }]),
          onMouseMove: tip.move, onMouseLeave: tip.hide,
        };
        return (
          <g key={i}>
            <text x={LAB - 8} y={y + barH / 2 + 4} textAnchor="end" fontSize={12} fill={VIZ.sub}>
              {r.label.length > 18 ? r.label.slice(0, 17) + '…' : r.label}
            </text>
            <path d={`M${LAB},${y} h${w - Math.min(4, w / 2)} q${Math.min(4, w / 2)},0 ${Math.min(4, w / 2)},${Math.min(4, barH / 2)} v${barH - 2 * Math.min(4, barH / 2)} q0,${Math.min(4, barH / 2)} ${-Math.min(4, w / 2)},${Math.min(4, barH / 2)} h${-(w - Math.min(4, w / 2))} Z`} fill={color} {...handlers} />
            <text x={LAB + w + 8} y={y + barH / 2 + 4} fontSize={12} fontWeight={600} fill={VIZ.ink} fontVariantNumeric="tabular-nums">{fmtChartNum(r.value)}</text>
          </g>
        );
      })}
    </svg>
  );
}

// XY chart (line / area / bar over an ordered x). Single series wears one hue
// and needs no legend; grouped series follow the fixed categorical order.
function XYChart({ spec, tip }) {
  const type = spec.type === 'bar' ? 'bar' : (spec.type === 'area' ? 'area' : 'line');
  const xKey = spec.x || 'x';
  const series = (Array.isArray(spec.series) ? spec.series : []).filter(s => s && s.key).slice(0, 8);
  if (series.length === 0) return <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>(chart has no series)</div>;
  const colorFor = (s, si) => s.color || CHART_COLORS[si % 8];

  const W = 640, H = 280, PAD_L = 48, PAD_R = 16, PAD_T = 12, PAD_B = 44;
  const innerW = W - PAD_L - PAD_R;
  const innerH = H - PAD_T - PAD_B;

  let yMin = 0, yMax = 0;
  spec.data.forEach(d => series.forEach(s => {
    const v = Number(d[s.key]);
    if (Number.isFinite(v)) { if (v < yMin) yMin = v; if (v > yMax) yMax = v; }
  }));
  if (yMax === yMin) yMax = yMin + 1;
  const niceMax = niceCeil(yMax * 1.1);
  const niceMin = yMin >= 0 ? 0 : -niceCeil(-yMin * 1.1);
  const range = niceMax - niceMin || 1;
  const clipId = `chartclip-${Math.random().toString(36).slice(2, 9)}`;

  const yScale = (v) => PAD_T + innerH - ((v - niceMin) / range) * innerH;
  const xCount = spec.data.length;
  const xScale = (i) => PAD_L + (xCount === 1 ? innerW / 2 : (i / (xCount - 1)) * innerW);
  const groupW = innerW / Math.max(xCount, 1);
  const barW = type === 'bar' ? Math.min(24, Math.max(2, (groupW * 0.8) / series.length)) : 0;

  const yTicks = [];
  for (let t = 0; t <= 5; t++) {
    const v = niceMin + range * (t / 5);
    yTicks.push({ v, y: yScale(v) });
  }
  const xLabelEvery = Math.max(1, Math.ceil(xCount / 8));
  const zeroY = yScale(0);
  const colW = innerW / Math.max(xCount, 1);

  const tipForIndex = (e, i) => {
    const d = spec.data[i];
    tip.show(e, String(d[xKey] ?? ''), series.map((s, si) => ({ swatch: colorFor(s, si), text: `${s.label || s.key}: ${fmtTipNum(Number(d[s.key]))}` })));
  };
  const showBarLabels = type === 'bar' && series.length === 1 && xCount <= 8;

  return (
    <>
      <svg viewBox={`0 0 ${W} ${H}`} style={{ width: "100%", height: "auto", display: "block" }}>
        <defs><clipPath id={clipId}><rect x={PAD_L} y={PAD_T - 6} width={innerW} height={innerH + 6} /></clipPath></defs>
        {yTicks.map((t, i) => (
          <g key={`t${i}`}>
            <line x1={PAD_L} y1={t.y} x2={W - PAD_R} y2={t.y} stroke={VIZ.grid} strokeWidth={1} />
            <text x={PAD_L - 6} y={t.y + 3} fontSize={10} fill={VIZ.muted} textAnchor="end">{fmtChartNum(t.v)}</text>
          </g>
        ))}
        <line x1={PAD_L} y1={H - PAD_B} x2={W - PAD_R} y2={H - PAD_B} stroke={VIZ.axis} />
        {spec.data.map((d, i) => (i % xLabelEvery === 0 || i === xCount - 1) && (
          <text key={`x${i}`} x={xScale(i)} y={H - PAD_B + 14} fontSize={10} fill={VIZ.muted} textAnchor="middle">
            {(() => { const s = String(d[xKey] ?? ''); return s.length > 10 ? s.slice(0, 10) : s; })()}
          </text>
        ))}
        <g clipPath={`url(#${clipId})`}>
          {series.map((s, si) => {
            const color = colorFor(s, si);
            if (type === 'bar') {
              return spec.data.map((d, i) => {
                const v = Number(d[s.key]);
                if (!Number.isFinite(v)) return null;
                const x = xScale(i) - (barW * series.length) / 2 + si * barW;
                const y = yScale(v);
                const h = Math.max(Math.abs(zeroY - y), 1);
                return (
                  <path key={`${si}-${i}`} d={barPath(x, Math.min(y, zeroY), barW * 0.86, h, v >= 0)} fill={color}
                    onMouseEnter={(e) => tipForIndex(e, i)} onMouseMove={tip.move} onMouseLeave={tip.hide} />
                );
              });
            }
            const pts = spec.data
              .map((d, i) => {
                const v = Number(d[s.key]);
                return Number.isFinite(v) ? { x: xScale(i), y: yScale(v), i } : null;
              })
              .filter(Boolean);
            if (pts.length === 0) return null;
            const polyPts = pts.map(p => `${p.x},${p.y}`).join(' ');
            return (
              <g key={`s${si}`}>
                {type === 'area' && pts.length >= 2 && (
                  <path d={`M${pts[0].x},${zeroY} L${pts.map(p => `${p.x},${p.y}`).join(' L')} L${pts[pts.length - 1].x},${zeroY} Z`} fill={color} opacity={0.10} />
                )}
                <polyline points={polyPts} fill="none" stroke={color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
                {pts.length <= 60 && pts.map((p, i) => (
                  <circle key={i} cx={p.x} cy={p.y} r={4} fill={color} stroke={VIZ.surface} strokeWidth={2} />
                ))}
              </g>
            );
          })}
        </g>
        {showBarLabels && spec.data.map((d, i) => {
          const v = Number(d[series[0].key]);
          if (!Number.isFinite(v)) return null;
          return <text key={`bl${i}`} x={xScale(i)} y={yScale(v) - 6} fontSize={11} fontWeight={600} fill={VIZ.sub} textAnchor="middle">{fmtChartNum(v)}</text>;
        })}
        {/* full-height hover columns: one tooltip per x showing every series */}
        {spec.data.map((d, i) => (
          <rect key={`hov${i}`} x={xScale(i) - colW / 2} y={PAD_T} width={colW} height={innerH} fill="transparent"
            onMouseEnter={(e) => tipForIndex(e, i)} onMouseMove={tip.move} onMouseLeave={tip.hide} />
        ))}
      </svg>
      {series.length > 1 && (
        <div style={CHART_LEGEND}>
          {series.map((s, si) => (
            <span key={si} style={CHART_LEGEND_ITEM}>
              <span style={{ width: 10, height: 10, borderRadius: 2, background: colorFor(s, si), display: "inline-block" }} />
              <span>{s.label || s.key}</span>
            </span>
          ))}
        </div>
      )}
    </>
  );
}

function MdChart({ spec }) {
  const tip = useVizTip();
  if (!spec || !Array.isArray(spec.data) || spec.data.length === 0) {
    return <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>(empty chart)</div>;
  }
  const body = spec.type === 'donut' || spec.type === 'pie'
    ? <DonutChart spec={spec} tip={tip} />
    : spec.type === 'hbar'
      ? <HBarChart spec={spec} tip={tip} />
      : <XYChart spec={spec} tip={tip} />;
  return (
    <div style={CHART_WRAP}>
      {spec.title && <div style={CHART_TITLE}>{spec.title}</div>}
      {body}
      {tip.node}
    </div>
  );
}

// KPI row of stat tiles: label · value · optional delta (signed; green when
// good) · optional note. The block form for headline numbers — never a table.
function MdStats({ spec }) {
  const tiles = Array.isArray(spec && spec.tiles) ? spec.tiles.filter(t => t && t.label !== undefined && t.value !== undefined).slice(0, 8) : [];
  if (!tiles.length) return <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>(empty stats)</div>;
  return (
    <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(132px, 1fr))', gap: 10, margin: '12px 0' }}>
      {tiles.map((t, i) => {
        const deltaStr = t.delta !== undefined && t.delta !== null ? String(t.delta) : null;
        const neg = deltaStr ? /^\s*[-−↓]/.test(deltaStr) : false;
        const good = t.delta_good !== undefined ? !!t.delta_good : !neg;
        return (
          <div key={i} style={{ border: '1px solid var(--ds-border)', borderRadius: 12, padding: '12px 14px', background: '#fff', minWidth: 0 }}>
            <div style={{ fontSize: 12, color: VIZ.sub, marginBottom: 4, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{String(t.label)}</div>
            <div style={{ fontSize: 25, fontWeight: 600, color: VIZ.ink, letterSpacing: '-0.02em', lineHeight: 1.15, wordBreak: 'break-word' }}>{String(t.value)}</div>
            {deltaStr && <div style={{ fontSize: 12, fontWeight: 600, marginTop: 4, color: good ? VIZ.good : VIZ.bad }}>{deltaStr}</div>}
            {t.note !== undefined && t.note !== null && <div style={{ fontSize: 11, color: VIZ.muted, marginTop: 4 }}>{String(t.note)}</div>}
          </div>
        );
      })}
    </div>
  );
}

const MD = {
  h1: { fontSize: 20, fontWeight: 650, color: "var(--ds-gray-900)", margin: "18px 0 8px", letterSpacing: "-0.025em", lineHeight: 1.3 },
  h2: { fontSize: 17, fontWeight: 650, color: "var(--ds-gray-900)", margin: "16px 0 6px", letterSpacing: "-0.015em", lineHeight: 1.3 },
  h3: { fontSize: 15, fontWeight: 650, color: "var(--ds-gray-900)", margin: "14px 0 4px", lineHeight: 1.3 },
  h4: { fontSize: 14, fontWeight: 600, color: "var(--ds-gray-900)", margin: "12px 0 4px", lineHeight: 1.3 },
  p: { margin: "6px 0", lineHeight: 1.6 },
  ul: { margin: "6px 0 6px 4px", padding: 0, listStyle: "none", display: "flex", flexDirection: "column", gap: 2 },
  ol: { margin: "6px 0 6px 4px", padding: 0, listStyle: "none", display: "flex", flexDirection: "column", gap: 2 },
  liRow: { display: "flex", gap: 8, lineHeight: 1.6, alignItems: "flex-start" },
  bullet: { color: "var(--ds-gray-600)", flexShrink: 0, lineHeight: 1.6 },
  num: { color: "var(--ds-gray-700)", fontWeight: 600, fontVariantNumeric: "tabular-nums", flexShrink: 0, minWidth: 18, lineHeight: 1.6 },
  code: { background: "var(--ds-gray-100)", padding: "1px 6px", borderRadius: 4, fontSize: "0.88em", fontFamily: mono, color: "var(--ds-gray-900)", border: "1px solid var(--ds-border)" },
  preWrap: { margin: "10px 0", borderRadius: 8, overflow: "hidden", border: "1px solid var(--ds-gray-800)" },
  preLang: { background: "#292929", color: "#a1a1a1", padding: "6px 14px", fontSize: 11, fontWeight: 600, fontFamily: mono, textTransform: "lowercase", letterSpacing: "0.04em" },
  pre: { background: "#1f1f1f", color: "#ededed", padding: "12px 16px", overflow: "auto", fontSize: 12.5, lineHeight: 1.55, fontFamily: mono, margin: 0, whiteSpace: "pre" },
  blockquote: { borderLeft: "3px solid var(--ds-border-hover)", padding: "4px 0 4px 14px", margin: "10px 0", color: "var(--ds-gray-700)", fontStyle: "italic" },
  hr: { border: "none", borderTop: "1px solid var(--ds-border)", margin: "16px 0" },
  link: { color: "var(--ds-blue-700)", textDecoration: "underline", textUnderlineOffset: 2 },
  strong: { fontWeight: 650, color: "var(--ds-gray-900)" },
  em: { fontStyle: "italic" },
  strike: { textDecoration: "line-through", color: "var(--ds-gray-600)" },
  // Wrap is a horizontal-scroll container. Tables size to their content
  // (max-content) but stretch to at least the column width — so narrow tables
  // fill the space and wide tables get a horizontal scrollbar instead of
  // crushing their cells.
  tableWrap: { margin: "12px 0", border: "1px solid var(--ds-border)", borderRadius: 8, overflowX: "auto", maxWidth: "100%" },
  table: { borderCollapse: "collapse", minWidth: "100%", width: "max-content", fontSize: 13, background: "var(--ds-background-100)" },
  th: { background: "var(--ds-background-200)", padding: "10px 14px", textAlign: "left", fontWeight: 600, color: "var(--ds-gray-800)", borderBottom: "1px solid var(--ds-border)", fontSize: 12 },
  td: { padding: "10px 14px", borderBottom: "1px solid var(--ds-border)", color: "var(--ds-gray-800)", fontVariantNumeric: "tabular-nums" },
  trEven: { background: "var(--ds-background-200)" },
};

const splitTableRow = (line) => {
  const source = line.trim();
  const cells = [];
  let current = "";
  let inCode = false;

  for (let index = 0; index < source.length; index++) {
    const char = source[index];
    if (char === "`") {
      inCode = !inCode;
      current += char;
      continue;
    }
    if (char === "|" && !inCode) {
      let precedingSlashes = 0;
      for (let cursor = current.length - 1; cursor >= 0 && current[cursor] === "\\"; cursor--) precedingSlashes++;
      if (precedingSlashes % 2 === 1) {
        current = `${current.slice(0, -1)}|`;
      } else {
        cells.push(current.trim());
        current = "";
      }
      continue;
    }
    current += char;
  }
  cells.push(current.trim());
  if (source.startsWith("|") && cells[0] === "") cells.shift();
  if (source.endsWith("|") && cells[cells.length - 1] === "") cells.pop();
  return cells;
};

const normalizeTableCells = (cells, columnCount) => {
  if (cells.length === columnCount) return cells;
  if (cells.length < columnCount) return [...cells, ...Array(columnCount - cells.length).fill("")];
  // If an AI response forgot to escape pipes inside a descriptive first cell
  // (campaign names are the common case), merge the overflow back into it.
  const firstCellParts = cells.length - columnCount + 1;
  return [cells.slice(0, firstCellParts).join(" | "), ...cells.slice(firstCellParts)];
};
const isTableSeparator = (line) => {
  if (!line || !line.includes('|')) return false;
  const cells = splitTableRow(line);
  return cells.length > 0 && cells.every(c => /^:?-+:?$/.test(c));
};
const isBlockLine = (line) => (
  line.startsWith('```') ||
  /^#{1,4}\s/.test(line) ||
  /^---+\s*$/.test(line) || /^\*\*\*+\s*$/.test(line) ||
  line.startsWith('>') ||
  /^\s*[-*]\s+/.test(line) ||
  /^\s*\d+\.\s+/.test(line)
);

function renderInline(text, baseKey = 0) {
  if (!text) return null;
  const regex = /(`[^`]+`)|(\*\*[^*\n]+\*\*)|(\*[^*\n]+\*)|(_[^_\n]+_)|(~~[^~\n]+~~)|(\[[^\]]+\]\([^)\s]+\))/g;
  const out = [];
  let last = 0;
  let m;
  let k = baseKey;
  while ((m = regex.exec(text)) !== null) {
    if (m.index > last) out.push(<span key={k++}>{text.slice(last, m.index)}</span>);
    const s = m[0];
    if (s.startsWith('`')) {
      out.push(<code key={k++} style={MD.code}>{s.slice(1, -1)}</code>);
    } else if (s.startsWith('**')) {
      out.push(<strong key={k++} style={MD.strong}>{s.slice(2, -2)}</strong>);
    } else if (s.startsWith('~~')) {
      out.push(<span key={k++} style={MD.strike}>{s.slice(2, -2)}</span>);
    } else if (s.startsWith('[')) {
      const lm = s.match(/^\[([^\]]+)\]\(([^)\s]+)\)$/);
      if (lm) out.push(<a key={k++} href={lm[2]} target="_blank" rel="noopener noreferrer" style={MD.link}>{lm[1]}</a>);
      else out.push(<span key={k++}>{s}</span>);
    } else if (s.startsWith('*') || s.startsWith('_')) {
      out.push(<em key={k++} style={MD.em}>{s.slice(1, -1)}</em>);
    }
    last = m.index + s.length;
  }
  if (last < text.length) out.push(<span key={k++}>{text.slice(last)}</span>);
  return out.length > 0 ? out : text;
}

function renderMd(text) {
  if (!text) return text;
  const lines = text.split('\n');
  const out = [];
  let i = 0;
  let key = 0;
  while (i < lines.length) {
    const line = lines[i];

    // Fenced code block
    if (line.startsWith('```')) {
      const lang = line.slice(3).trim();
      const code = [];
      i++;
      while (i < lines.length && !lines[i].startsWith('```')) { code.push(lines[i]); i++; }
      i++;
      // Special-case ```chart / ```stats — parse JSON and render a visual
      // block. Fall back to a code block if the JSON is malformed.
      if (lang === 'chart' || lang === 'stats') {
        try {
          const spec = JSON.parse(code.join('\n'));
          out.push(lang === 'stats' ? <MdStats key={key++} spec={spec} /> : <MdChart key={key++} spec={spec} />);
          continue;
        } catch (e) {
          out.push(
            <div key={key++} style={MD.preWrap}>
              <div style={MD.preLang}>{lang} (invalid JSON)</div>
              <pre style={MD.pre}>{code.join('\n')}</pre>
            </div>
          );
          continue;
        }
      }
      out.push(
        <div key={key++} style={MD.preWrap}>
          {lang && <div style={MD.preLang}>{lang}</div>}
          <pre style={MD.pre}>{code.join('\n')}</pre>
        </div>
      );
      continue;
    }

    // Heading
    const h = line.match(/^(#{1,4})\s+(.*)$/);
    if (h) {
      const lvl = h[1].length;
      const inline = renderInline(h[2], 0);
      const k = key++;
      if (lvl === 1) out.push(<h1 key={k} style={MD.h1}>{inline}</h1>);
      else if (lvl === 2) out.push(<h2 key={k} style={MD.h2}>{inline}</h2>);
      else if (lvl === 3) out.push(<h3 key={k} style={MD.h3}>{inline}</h3>);
      else out.push(<h4 key={k} style={MD.h4}>{inline}</h4>);
      i++; continue;
    }

    // Horizontal rule
    if (/^---+\s*$/.test(line) || /^\*\*\*+\s*$/.test(line)) {
      out.push(<hr key={key++} style={MD.hr} />);
      i++; continue;
    }

    // Table: header | --- | rows
    if (line.includes('|') && i + 1 < lines.length && isTableSeparator(lines[i+1])) {
      const header = splitTableRow(line);
      const separator = normalizeTableCells(splitTableRow(lines[i + 1]), header.length);
      const usesBoundaryPipes = line.trim().startsWith("|") && line.trim().endsWith("|");
      i += 2;
      const rows = [];
      while (i < lines.length && lines[i].includes('|') && lines[i].trim() !== '') {
        const rowLine = lines[i].trim();
        if (isBlockLine(rowLine)) break;
        if (usesBoundaryPipes && !(rowLine.startsWith("|") && rowLine.endsWith("|"))) break;
        rows.push(normalizeTableCells(splitTableRow(lines[i]), header.length)); i++;
      }
      const numericColumns = header.map((_, columnIndex) => {
        const values = rows.map(row => (row[columnIndex] || "").trim()).filter(Boolean);
        return columnIndex > 0 && values.length > 0 && values.every(value => /^[-+]?[$£€]?\s*\d[\d,]*(?:\.\d+)?(?:%|\/[A-Za-z]+)?$/.test(value));
      });
      const alignments = header.map((_, columnIndex) => {
        const marker = separator[columnIndex] || "";
        if (/^:.*:$/.test(marker)) return "center";
        if (/:$/.test(marker) || numericColumns[columnIndex]) return "right";
        return "left";
      });
      out.push(
        <div key={key++} className={`md-table-wrap${header.length >= 5 ? " is-wide" : ""}`} style={MD.tableWrap} role="region" aria-label={`${header[0] || "Data"} table`} tabIndex={0}>
          <table className="md-table" style={MD.table}>
            <thead>
              <tr>{header.map((c, j) => <th key={j} className={`${j === 0 ? "is-primary " : ""}${numericColumns[j] ? "is-numeric" : ""}`} style={{ ...MD.th, textAlign: alignments[j] }}>{renderInline(c, 0)}</th>)}</tr>
            </thead>
            <tbody>
              {rows.map((r, ri) => (
                <tr key={ri} style={ri % 2 === 1 ? MD.trEven : undefined}>
                  {r.map((c, ci) => <td key={ci} data-label={header[ci]} className={`${ci === 0 ? "is-primary " : ""}${numericColumns[ci] ? "is-numeric" : ""}`} style={{ ...MD.td, textAlign: alignments[ci] }}>{renderInline(c, 0)}</td>)}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
      continue;
    }

    // Blockquote
    if (line.startsWith('>')) {
      const q = [];
      while (i < lines.length && lines[i].startsWith('>')) {
        q.push(lines[i].replace(/^>\s?/, '')); i++;
      }
      out.push(<blockquote key={key++} style={MD.blockquote}>{renderInline(q.join(' '), 0)}</blockquote>);
      continue;
    }

    // Unordered list
    if (/^\s*[-*]\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*[-*]\s+/, '')); i++;
      }
      out.push(
        <ul key={key++} style={MD.ul}>
          {items.map((it, j) => (
            <li key={j} style={MD.liRow}><span style={MD.bullet}>•</span><span>{renderInline(it, 0)}</span></li>
          ))}
        </ul>
      );
      continue;
    }

    // Ordered list
    if (/^\s*\d+\.\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*\d+\.\s+/, '')); i++;
      }
      out.push(
        <ol key={key++} style={MD.ol}>
          {items.map((it, j) => (
            <li key={j} style={MD.liRow}><span style={MD.num}>{j + 1}.</span><span>{renderInline(it, 0)}</span></li>
          ))}
        </ol>
      );
      continue;
    }

    // Blank line
    if (line.trim() === '') { i++; continue; }

    // Paragraph (gather consecutive non-special lines)
    const para = [];
    while (i < lines.length && lines[i].trim() !== '' && !isBlockLine(lines[i])) {
      para.push(lines[i]); i++;
    }
    out.push(<p key={key++} style={MD.p}>{renderInline(para.join(' '), 0)}</p>);
  }
  return out;
}

function QueryBuilder({ flash }) {
  const [table, setTable] = useState("events");
  const [dateFrom, setDateFrom] = useState("");
  const [dateTo, setDateTo] = useState("");
  const [eventType, setEventType] = useState("");
  const [variant, setVariant] = useState("");
  const [search, setSearch] = useState("");
  const [limit, setLimit] = useState("500");
  const [results, setResults] = useState(null);
  const [loading, setLoading] = useState(false);
  const [sortBy, setSortBy] = useState("");
  const [sortDir, setSortDir] = useState("desc");

  const runQuery = async (overrideSort, overrideDir) => {
    setLoading(true);
    try {
      const headers = await getAuthHeaders();
      const body = { table, dateFrom: dateFrom || undefined, dateTo: dateTo || undefined, eventType: eventType || undefined, variant: variant || undefined, search: search || undefined, sortBy: overrideSort || sortBy || undefined, sortDir: overrideDir || sortDir, limit: Number(limit) || 500 };
      const res = await fetch(`${API_BASE}/api/admin/query`, { method: "POST", headers, body: JSON.stringify(body) });
      if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `Query failed: ${res.status}`); }
      const data = await res.json();
      setResults(data);
    } catch (e) { flash(e.message, "err"); }
    finally { setLoading(false); }
  };

  const handleSort = (col) => {
    const newDir = sortBy === col && sortDir === "desc" ? "asc" : "desc";
    setSortBy(col);
    setSortDir(newDir);
    runQuery(col, newDir);
  };

  const downloadCSV = () => {
    if (!results?.data?.length) return;
    const cols = Object.keys(results.data[0]);
    const csv = [cols.join(","), ...results.data.map(row => cols.map(c => { const v = row[c]; if (v === null || v === undefined) return ""; const s = typeof v === "object" ? JSON.stringify(v) : String(v); return s.includes(",") || s.includes('"') || s.includes("\n") ? `"${s.replace(/"/g, '""')}"` : s; }).join(","))].join("\n");
    const blob = new Blob([csv], { type: "text/csv" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a"); a.href = url; a.download = `${table}_export_${new Date().toISOString().slice(0, 10)}.csv`; a.click();
    URL.revokeObjectURL(url);
  };

  const eventTypes = ["registrations", "attended", "replays", "viewedcta", "clickedcta", "purchases"];
  const QS = {
    wrap: { width: "100%" },
    header: { marginBottom: 24 },
    badge: { display: "inline-block", padding: "3px 8px", borderRadius: 5, fontSize: 11, fontWeight: 600, letterSpacing: "0.02em", background: "var(--ds-blue-100)", color: "var(--ds-blue-700)", border: "1px solid var(--ds-border)", marginBottom: 10 },
    title: { fontSize: 24, fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.03em", margin: 0 },
    subtitle: { fontSize: 13, color: "var(--ds-gray-700)", marginTop: 5 },
    filters: { display: "flex", flexWrap: "wrap", gap: 12, padding: 18, background: "var(--ds-background-100)", borderRadius: 12, border: "1px solid var(--ds-border)", boxShadow: "var(--ds-shadow-small)", marginBottom: 20 },
    filterGroup: { display: "flex", flexDirection: "column", gap: 4 },
    filterLabel: { fontSize: 11, fontWeight: 600, color: "var(--ds-gray-700)", letterSpacing: "0.01em" },
    filterInput: { minHeight: 38, padding: "8px 11px", borderRadius: 8, border: "1px solid var(--ds-border-hover)", background: "var(--ds-background-100)", color: "var(--ds-gray-900)", fontSize: 13, outline: "none", minWidth: 140, boxShadow: "var(--ds-shadow-small)" },
    filterSelect: { minHeight: 38, padding: "8px 11px", borderRadius: 8, border: "1px solid var(--ds-border-hover)", fontSize: 13, outline: "none", background: "var(--ds-background-100)", color: "var(--ds-gray-900)", cursor: "pointer", minWidth: 140, boxShadow: "var(--ds-shadow-small)" },
    actions: { display: "flex", gap: 10, alignItems: "flex-end" },
    resultBar: { display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 12 },
    resultCount: { fontSize: 13, color: "var(--ds-gray-700)", fontWeight: 500 },
    tableWrap: { overflowX: "auto", border: "1px solid var(--ds-border)", width: "100%", maxWidth: "100%", borderRadius: 12, background: "var(--ds-background-100)", boxShadow: "var(--ds-shadow-small)" },
    table: { width: "100%", borderCollapse: "collapse", fontSize: 13 },
    th: { padding: "11px 14px", textAlign: "left", fontWeight: 550, color: "var(--ds-gray-700)", borderBottom: "1px solid var(--ds-border)", background: "var(--ds-background-200)", whiteSpace: "normal", maxWidth: 100, lineHeight: 1.3, cursor: "pointer", userSelect: "none" },
    td: { padding: "10px 14px", borderBottom: "1px solid var(--ds-border)", color: "var(--ds-gray-800)", whiteSpace: "nowrap", maxWidth: 250, overflow: "hidden", textOverflow: "ellipsis" },
    sortIcon: { marginLeft: 4, fontSize: 10 },
  };

  return (
    <div className="query-wrap" style={QS.wrap}>
      <div style={QS.header}>
        <div style={QS.badge}>Admin</div>
        <h1 style={QS.title}>Data explorer</h1>
        <p style={QS.subtitle}>Filter, inspect, sort, and export your underlying analytics data.</p>
      </div>

      <div className="query-filters" style={QS.filters}>
        <div style={QS.filterGroup}>
          <span style={QS.filterLabel}>Table</span>
          <select aria-label="Data table" style={QS.filterSelect} value={table} onChange={e => { setTable(e.target.value); setResults(null); setEventType(""); setVariant(""); setSortBy(""); }}>
            <option value="events">Events (Raw)</option>
            <option value="daily_metrics">Daily Metrics (Raw)</option>
            <option value="dashboard">Dashboard (Processed)</option>
          </select>
        </div>
        <div style={QS.filterGroup}>
          <span style={QS.filterLabel}>From</span>
          <input aria-label="From date" type="date" style={QS.filterInput} value={dateFrom} onChange={e => setDateFrom(e.target.value)} />
        </div>
        <div style={QS.filterGroup}>
          <span style={QS.filterLabel}>To</span>
          <input aria-label="To date" type="date" style={QS.filterInput} value={dateTo} onChange={e => setDateTo(e.target.value)} />
        </div>
        {(table === "events" || table === "dashboard") && (
          <>
            <div style={QS.filterGroup}>
              <span style={QS.filterLabel}>Event Type</span>
              <select aria-label="Event type" style={QS.filterSelect} value={eventType} onChange={e => setEventType(e.target.value)}>
                <option value="">All</option>
                {eventTypes.map(t => <option key={t} value={t}>{t}</option>)}
              </select>
            </div>
            <div style={QS.filterGroup}>
              <span style={QS.filterLabel}>Variant {table === "dashboard" ? "(attributed)" : "(own tag)"}</span>
              <select aria-label="Variant" style={QS.filterSelect} value={variant} onChange={e => setVariant(e.target.value)}>
                <option value="">All</option>
                <option value="A">A</option>
                <option value="B">B</option>
                <option value="C">C</option>
                <option value="undetected">Undetected</option>
              </select>
            </div>
            <div style={QS.filterGroup}>
              <span style={QS.filterLabel}>Search (name/email/phone)</span>
              <input aria-label="Search name, email, or phone" style={QS.filterInput} placeholder="Search…" value={search} onChange={e => setSearch(e.target.value)} />
            </div>
          </>
        )}
        <div style={QS.filterGroup}>
          <span style={QS.filterLabel}>Limit</span>
          <select aria-label="Result limit" style={QS.filterSelect} value={limit} onChange={e => setLimit(e.target.value)}>
            <option value="100">100</option>
            <option value="500">500</option>
            <option value="1000">1,000</option>
            <option value="5000">5,000</option>
          </select>
        </div>
        <div style={QS.actions}>
          <button style={{ ...S.btnDark, padding: "8px 20px", borderRadius: 8, fontSize: 13 }} onClick={() => runQuery()} disabled={loading}>{loading ? "Querying…" : "Run query"}</button>
        </div>
      </div>

      {results && (
        <>
          <div style={QS.resultBar}>
            <span style={QS.resultCount}>{results.count.toLocaleString()} result{results.count !== 1 ? "s" : ""}</span>
            <button style={{ ...S.btnLight, padding: "6px 14px", fontSize: 12 }} onClick={downloadCSV}><I d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4M7 10l5 5 5-5M12 15V3" size={14} stroke="var(--ds-gray-800)" /> Export CSV</button>
          </div>
          <div style={QS.tableWrap}>
            <table style={QS.table}>
              <thead><tr>
                {results.data.length > 0 && Object.keys(results.data[0]).map(col => (
                  <th key={col} style={QS.th} aria-sort={sortBy === col ? (sortDir === "asc" ? "ascending" : "descending") : "none"}>
                    <button type="button" onClick={() => handleSort(col)} style={{ display: "inline-flex", alignItems: "center", gap: 4, width: "100%", padding: 0, border: 0, background: "transparent", color: "inherit", fontWeight: "inherit", textAlign: "left" }}>
                      {col}{sortBy === col && <span aria-hidden="true" style={QS.sortIcon}>{sortDir === "asc" ? "▲" : "▼"}</span>}
                    </button>
                  </th>
                ))}
              </tr></thead>
              <tbody>
                {results.data.length === 0 ? (
                  <tr><td colSpan={99} style={{ ...QS.td, textAlign: "center", color: "var(--ds-gray-600)", padding: 32 }}>No results found</td></tr>
                ) : results.data.map((row, i) => (
                  <tr key={i} onMouseEnter={e => e.currentTarget.style.background = "var(--ds-background-200)"} onMouseLeave={e => e.currentTarget.style.background = "transparent"}>
                    {Object.values(row).map((v, j) => (
                      <td key={j} style={QS.td} title={v !== null && v !== undefined ? String(typeof v === "object" ? JSON.stringify(v) : v) : ""}>
                        {v === null ? <span style={{ color: "var(--ds-gray-600)" }}>—</span> : typeof v === "object" ? JSON.stringify(v) : String(v)}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </div>
  );
}

const TYPING_STATUSES = [
  "Pulling up your metrics",
  "Crunching the numbers",
  "Spotting trends",
  "Comparing periods",
  "Running the math",
  "Querying the data",
  "Charting the results",
  "Putting it together",
  "Almost there",
];

function TypingStatus({ IC }) {
  const [idx, setIdx] = useState(0);
  useEffect(() => {
    const t = setInterval(() => setIdx(i => (i + 1) % TYPING_STATUSES.length), 2400);
    return () => clearInterval(t);
  }, []);
  return (
    <div role="status" aria-live="polite" aria-label="AI is preparing a response" style={IC.typing}>
      <ThinkingOrb state="composing" size={20} speed={0.75} theme="light" aria-hidden="true" style={{ flex: "0 0 auto" }} />
      <span aria-hidden="true" key={idx} className="fi" style={IC.typingText}>{TYPING_STATUSES[idx]}…</span>
    </div>
  );
}

function InsightsChat({ flash, isMobile, activeFunnel, userId, mode = "insights", compact = false, active = true, onClose }) {
  // mode="worker" turns this into the admin-only AI Worker: same shell, but it
  // talks to /api/worker/chat (write tools) and keeps its own history slice —
  // both modes share the conversations table, namespaced by id prefix.
  const isWorker = mode === "worker";
  const historyIsOverlay = isMobile || compact;
  const idPrefix = isWorker ? "work-" : "chat-";
  const brandLabel = isWorker ? "Worker AI" : "Funnel AI";
  // Popup presentation state is intentionally separate from the full AI page:
  // a first-time popup must open blank, while its own last chat and draft persist.
  const chatUiStorageKey = `shumard-chat-ui:v1:${userId || "user"}:${activeFunnel}:${mode}${compact ? ":popup" : ""}`;
  const initialChatUiRef = useRef(null);
  if (initialChatUiRef.current === null) initialChatUiRef.current = readChatUiState(chatUiStorageKey);
  const [history, setHistory] = useState([]);
  const [activeId, setActiveId] = useState(() => initialChatUiRef.current.activeId);
  const [chatMsgs, setChatMsgs] = useState([]);
  const [chatInput, setChatInput] = useState(() => initialChatUiRef.current.draft);
  const [chatLoading, setChatLoading] = useState(false);
  const [sidebarOpen, setSidebarOpen] = useState(!historyIsOverlay);
  const [historyLoading, setHistoryLoading] = useState(true);
  const [historyLoadedSuccessfully, setHistoryLoadedSuccessfully] = useState(false);
  const chatEndRef = useRef(null);
  // Cache of full conversation messages, keyed by id and stamped with the
  // server's updated_at so we can detect remote edits (other tabs/devices).
  // Shape: { [id]: { msgs, updatedAt } }
  const msgsCache = useRef({});
  const inputRef = useRef(null);
  const chatSidebarRef = useRef(null);
  const historyToggleRef = useRef(null);
  const activeIdRef = useRef(activeId);
  const saveQueuesRef = useRef({});
  const deletedChatIdsRef = useRef(new Set());
  activeIdRef.current = activeId;

  useEffect(() => {
    try { localStorage.setItem(chatUiStorageKey, JSON.stringify({ activeId, draft: chatInput })); } catch {}
  }, [activeId, chatInput, chatUiStorageKey]);

  useEffect(() => {
    if (compact && !active) { setSidebarOpen(false); return; }
    setSidebarOpen(!historyIsOverlay);
  }, [active, compact, historyIsOverlay]);
  useEffect(() => {
    if (!active || !historyIsOverlay || !sidebarOpen) return;
    const panel = chatSidebarRef.current;
    const getFocusable = () => panel ? [...panel.querySelectorAll('button:not(:disabled), [tabindex]:not([tabindex="-1"])')] : [];
    const focusFrame = requestAnimationFrame(() => panel?.querySelector("button")?.focus());
    const handleKey = (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        setSidebarOpen(false);
        return;
      }
      if (event.key !== "Tab") return;
      const focusable = getFocusable();
      if (!focusable.length) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener("keydown", handleKey);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener("keydown", handleKey);
      requestAnimationFrame(() => historyToggleRef.current?.focus());
    };
  }, [active, historyIsOverlay, sidebarOpen]);

  // Auto-grow the composer with its content (ChatGPT-style); snaps back when
  // cleared after send. Capped so long drafts scroll instead of eating the page.
  useEffect(() => {
    const el = inputRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = Math.min(el.scrollHeight, 220) + "px";
  }, [chatInput]);

  const loadHistory = useCallback(async () => {
    try {
      const { data } = await api.getConversations(activeFunnel);
      setHistory((data || []).filter(c => isWorker === String(c.id).startsWith("work-") && !deletedChatIdsRef.current.has(c.id)));
      setHistoryLoadedSuccessfully(true);
    } catch (e) {
      console.error('Failed to load conversations:', e.message);
    } finally {
      setHistoryLoading(false);
    }
  }, [isWorker, activeFunnel]);

  // Load conversation list from Supabase on mount
  useEffect(() => { loadHistory(); }, [loadHistory]);

  // Validate popup-local restoration without auto-opening an unrelated chat
  // from the full AI page or from the server history list.
  useEffect(() => {
    if (!compact || historyLoading || !historyLoadedSuccessfully || !activeIdRef.current) return;
    const hasSavedChat = history.some(chat => chat.id === activeIdRef.current);
    const hasOptimisticChat = Boolean(msgsCache.current[activeIdRef.current]);
    if (!hasSavedChat && !hasOptimisticChat) {
      activeIdRef.current = null;
      setActiveId(null);
    }
  }, [compact, history, historyLoadedSuccessfully, historyLoading]);

  // Refresh history when the tab regains focus — picks up edits made in
  // other tabs/devices so msgsCache (keyed by updated_at) can invalidate.
  useEffect(() => {
    const onFocus = () => { loadHistory(); };
    window.addEventListener('focus', onFocus);
    return () => window.removeEventListener('focus', onFocus);
  }, [loadHistory]);

  // When selecting a chat, fetch full messages if cache is missing or stale
  useEffect(() => {
    if (!activeId) { setChatMsgs([]); return; }
    let cancelled = false;
    const requestedId = activeId;
    const remote = history.find(c => c.id === activeId);
    const cached = msgsCache.current[activeId];
    if (cached && (!remote || cached.updatedAt === remote.updated_at)) {
      setChatMsgs(cached.msgs);
      return () => { cancelled = true; };
    }
    // Cache miss or stale (remote updated_at moved). Fetch and re-stamp.
    (async () => {
      try {
        const headers = await getAuthHeaders(activeFunnel);
        const res = await fetch(`${API_BASE}/api/insights/conversations/${requestedId}`, { headers });
        if (res.ok) {
          const body = await res.json();
          const msgs = body.data?.messages || [];
          msgsCache.current[requestedId] = { msgs, updatedAt: body.data?.updated_at || remote?.updated_at };
          if (!cancelled && activeIdRef.current === requestedId) setChatMsgs(msgs);
        }
      } catch { /* fallback: empty */ }
    })();
    return () => { cancelled = true; };
  }, [activeId, history]);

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
      .then(() => deletedChatIdsRef.current.has(id) ? undefined : api.saveConversation(id, title, msgs, activeFunnel))
      .catch(e => console.error('Save chat error:', e.message));
  };

  const newChat = () => {
    if (chatLoading) return;
    activeIdRef.current = null;
    setActiveId(null);
    setChatMsgs([]);
    setChatInput("");
    if (historyIsOverlay) setSidebarOpen(false);
    requestAnimationFrame(() => requestAnimationFrame(() => inputRef.current?.focus()));
  };

  const deleteChat = (id) => {
    deletedChatIdsRef.current.add(id);
    setHistory(prev => prev.filter(c => c.id !== id));
    delete msgsCache.current[id];
    if (activeId === id) { activeIdRef.current = null; setActiveId(null); setChatMsgs([]); }
    const previousSave = saveQueuesRef.current[id] || Promise.resolve();
    saveQueuesRef.current[id] = previousSave
      .catch(() => {})
      .then(() => api.deleteConversation(id, activeFunnel))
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
    if (!msg || chatLoading) return;
    if (historyIsOverlay) setSidebarOpen(false);

    const chatId = activeId || `${idPrefix}${Date.now()}`;
    if (!activeId) { activeIdRef.current = chatId; setActiveId(chatId); }

    const newMsgs = [...chatMsgs, { role: "user", content: msg }];
    setChatMsgs(newMsgs);
    setChatInput("");
    setChatLoading(true);
    saveChat(chatId, newMsgs);

    try {
      const { reply } = await (isWorker ? api.workerChat(newMsgs, activeFunnel) : api.chat(newMsgs, activeFunnel));
      const fullMsgs = [...newMsgs, { role: "assistant", content: reply }];
      if (deletedChatIdsRef.current.has(chatId)) return;
      if (activeIdRef.current === chatId) setChatMsgs(fullMsgs);
      saveChat(chatId, fullMsgs);
    } catch (e) {
      flash(e.message, "err");
      // Leave the failure in the thread — a toast alone reads as "no response".
      const errMsgs = [...newMsgs, { role: "assistant", content: `⚠️ ${e.message}` }];
      if (deletedChatIdsRef.current.has(chatId)) return;
      if (activeIdRef.current === chatId) setChatMsgs(errMsgs);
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

  const grouped = (() => {
    const today = new Date(); today.setHours(0, 0, 0, 0);
    const yesterday = new Date(today); yesterday.setDate(yesterday.getDate() - 1);
    const buckets = { Today: [], Yesterday: [], Earlier: [] };
    for (const c of [...history].sort((a, b) => new Date(b.updated_at) - new Date(a.updated_at))) {
      const d = new Date(c.updated_at); d.setHours(0, 0, 0, 0);
      if (d.getTime() === today.getTime()) buckets.Today.push(c);
      else if (d.getTime() === yesterday.getTime()) buckets.Yesterday.push(c);
      else buckets.Earlier.push(c);
    }
    return buckets;
  })();

  const shareChat = async () => {
    if (chatMsgs.length === 0) { flash("Start a chat first", "err"); return; }
    const text = chatMsgs.map(m => `**${m.role === "user" ? "You" : brandLabel}:** ${m.content}`).join("\n\n");
    try { await navigator.clipboard.writeText(text); flash("Chat copied to clipboard", "ok"); }
    catch { flash("Copy failed", "err"); }
  };

  const sourceLabel = activeFunnel ? (FUNNEL_META[activeFunnel]?.label || activeFunnel.charAt(0).toUpperCase() + activeFunnel.slice(1)) : "Select Source";

  const IC = {
    outer: { display: "flex", height: compact ? "100%" : "calc(100dvh - 64px)", gap: 0, position: "relative", background: "var(--ds-background-100)", border: "none", borderRadius: 0, overflow: "hidden" },

    sidebar: { width: sidebarOpen ? (historyIsOverlay ? "100%" : 280) : 0, minWidth: sidebarOpen ? (historyIsOverlay ? "100%" : 280) : 0, background: "var(--ds-background-200)", borderRight: sidebarOpen && !historyIsOverlay ? "1px solid var(--ds-border)" : "none", display: "flex", flexDirection: "column", overflow: "hidden", transition: "width 0.2s, min-width 0.2s", ...(historyIsOverlay && sidebarOpen ? { position: "absolute", inset: 0, zIndex: 10 } : {}) },
    sidebarHeader: { padding: compact ? "14px 16px 8px" : "18px 20px 10px", display: "flex", justifyContent: "space-between", alignItems: "center" },
    sidebarTitle: { fontSize: 15, fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.01em" },
    iconOnlyBtn: { width: 32, height: 32, background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", cursor: "pointer", padding: 0, color: "var(--ds-gray-700)", display: "inline-flex", alignItems: "center", justifyContent: "center", borderRadius: 7 },
    newChatBtn: { margin: "0 16px 14px", padding: "9px 14px", background: "var(--ds-gray-900)", color: "#fff", border: "1px solid var(--ds-gray-900)", borderRadius: 8, fontSize: 13, fontWeight: 550, cursor: "pointer", fontFamily: fn, display: "inline-flex", alignItems: "center", justifyContent: "center", gap: 6 },

    groupHeader: { padding: "14px 20px 6px", display: "flex", justifyContent: "space-between", alignItems: "center", fontSize: 12, fontWeight: 500, color: "var(--ds-gray-600)" },
    groupHeaderClickable: { cursor: "pointer", userSelect: "none" },

    savedItem: { width: "calc(100% - 16px)", padding: "8px 10px", margin: "0 8px", display: "flex", alignItems: "center", gap: 10, cursor: "pointer", border: "1px solid transparent", background: "transparent", textAlign: "left", borderRadius: 8, transition: "background 0.1s" },
    savedLabel: { fontSize: 13, color: "var(--ds-gray-900)", fontWeight: 500, flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
    savedMore: { fontSize: 16, color: "var(--ds-border-hover)" },

    chatList: { flex: 1, overflowY: "auto", paddingBottom: 16 },
    histItem: { padding: "8px 20px", display: "flex", justifyContent: "space-between", alignItems: "center", cursor: "pointer", fontSize: 13, color: "var(--ds-gray-700)", transition: "background 0.1s", position: "relative" },
    histItemActive: { color: "var(--ds-gray-900)", fontWeight: 500, background: "var(--ds-gray-100)" },
    histDot: { position: "absolute", left: 0, top: "50%", transform: "translateY(-50%)", width: 3, height: 18, background: "var(--ds-gray-900)", borderRadius: "0 3px 3px 0" },
    histTitle: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", flex: 1 },
    histDel: { width: 28, height: 28, display: "grid", placeItems: "center", background: "transparent", border: "none", borderRadius: 6, cursor: "pointer", color: "var(--ds-gray-600)", fontSize: 16, padding: 0, lineHeight: 1, flexShrink: 0 },

    main: { flex: 1, display: "flex", flexDirection: "column", minWidth: 0, background: "var(--ds-background-100)" },
    topbar: { display: "flex", justifyContent: "space-between", alignItems: "center", padding: compact ? "10px 12px" : "12px 20px", borderBottom: "1px solid var(--ds-border)", gap: 10, flexWrap: "wrap" },
    brand: { display: "flex", alignItems: "center", gap: 8 },
    brandName: { fontSize: 15, fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.01em" },
    brandPill: { padding: "2px 8px", background: "var(--ds-gray-100)", color: "var(--ds-gray-700)", fontSize: 11, fontWeight: 600, borderRadius: 6 },
    topActions: { display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" },
    pillBtn: { minHeight: 34, padding: "7px 12px", background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", borderRadius: 8, fontSize: 13, fontWeight: 500, color: "var(--ds-gray-800)", cursor: "pointer", display: "inline-flex", alignItems: "center", gap: 6, fontFamily: fn },
    pillBtnDark: { minHeight: 34, padding: "7px 14px", background: "var(--ds-gray-900)", color: "#fff", border: "1px solid var(--ds-gray-900)", borderRadius: 8, fontSize: 13, fontWeight: 550, cursor: "pointer", display: "inline-flex", alignItems: "center", gap: 6, fontFamily: fn },

    body: { flex: 1, display: "flex", flexDirection: "column", overflow: "hidden", minHeight: 0 },
    // Scroll container is full-width so backgrounds extend edge-to-edge.
    // The column constrains text/markdown to a comfortable reading width.
    msgScroll: { flex: 1, overflowY: "auto", padding: compact ? "18px 14px 6px" : "32px 24px 8px", minHeight: 0 },
    msgColumn: { maxWidth: 760, margin: "0 auto", display: "flex", flexDirection: "column", gap: compact ? 16 : 24 },

    // User: tight rounded bubble, right-aligned. Uniform 16px radius (no tail).
    userBub: { alignSelf: "flex-end", maxWidth: compact ? "88%" : "80%", padding: compact ? "8px 11px" : "10px 14px", background: "var(--ds-gray-900)", color: "#fff", borderRadius: 10, fontSize: compact ? 13 : 15, lineHeight: 1.5, whiteSpace: "pre-wrap", wordBreak: "break-word" },
    // Assistant: NO bubble. Markdown flows naturally up to the column width.
    aiMessage: { color: "var(--ds-gray-900)", fontSize: compact ? 13 : 15, lineHeight: 1.65, wordBreak: "break-word" },

    typing: { alignSelf: "flex-start", padding: "10px 16px", background: "transparent", display: "flex", gap: 9, alignItems: "center" },
    typingText: { fontSize: 13, color: "var(--ds-gray-700)", fontWeight: 500, fontVariantNumeric: "tabular-nums" },

    // Bottom area hosts the input column. Sticky-feeling via the body's flex layout.
    bottomWrap: { padding: compact ? "8px 12px 12px" : "12px 24px 18px", background: "linear-gradient(180deg, rgba(255,255,255,0) 0%, #fff 30%)" },
    bottomColumn: { maxWidth: 760, margin: "0 auto" },

    // Single calm input container. No internal divider, no sparkle, just space.
    inputCard: { width: "100%", background: "var(--ds-background-100)", border: "1px solid var(--ds-border-hover)", borderRadius: 12, padding: compact ? "9px 9px 7px 11px" : "12px 12px 10px 14px", boxShadow: "var(--ds-shadow-small)", transition: "border-color 0.15s, box-shadow 0.15s", boxSizing: "border-box" },
    inputCardFocus: { borderColor: "var(--ds-gray-500)", boxShadow: "0 0 0 2px rgba(0,0,0,.035)" },
    // Multi-line composer: auto-grows with content (see the chatInput effect),
    // scrolls past maxHeight. resize handle off — growth is automatic.
    textInput: { width: "100%", display: "block", border: "none", outline: "none", background: "transparent", fontSize: compact ? 13 : 15, color: "var(--ds-gray-900)", fontFamily: fn, padding: "4px 2px", lineHeight: 1.5, resize: "none", minHeight: 24, maxHeight: compact ? 120 : 220, overflowY: "auto", boxSizing: "border-box" },

    // Footer row inside the input card. No background, no border — just spacing.
    inputFooter: { display: "flex", justifyContent: "space-between", alignItems: "center", marginTop: 4, gap: 8 },
    sourceBtn: { display: "inline-flex", alignItems: "center", gap: 6, padding: "4px 8px", background: "transparent", border: "none", fontSize: 12, fontWeight: 500, color: "var(--ds-gray-700)", cursor: "default", fontFamily: fn, borderRadius: 6 },
    // Send is an icon-only circular button. Subtle when disabled, prominent when ready.
    sendBtn: { width: 34, height: 34, display: "inline-flex", alignItems: "center", justifyContent: "center", background: "var(--ds-gray-900)", color: "#fff", border: "1px solid var(--ds-gray-900)", borderRadius: 8, cursor: "pointer", padding: 0, flexShrink: 0, transition: "opacity 0.15s, background 0.15s" },

    disclaimer: { fontSize: compact ? 9 : 11, color: "var(--ds-gray-600)", textAlign: "center", marginTop: compact ? 6 : 10, lineHeight: 1.45 },
    disclaimerLink: { color: "var(--ds-gray-700)", textDecoration: "underline" },

    // Empty-state greeting shown above the input column when no messages exist.
    emptyGreet: { padding: compact ? "44px 10px 18px" : "80px 16px 24px", textAlign: "center" },
    emptyGreetTitle: { fontSize: compact ? 18 : 24, fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.02em", marginBottom: 8 },
    emptyGreetSub: { fontSize: compact ? 12 : 14, color: "var(--ds-gray-700)", lineHeight: 1.55, maxWidth: 480, margin: "0 auto" },
  };

  const avatarStyle = (color) => ({ width: 28, height: 28, borderRadius: "50%", background: color, color: "#fff", display: "inline-flex", alignItems: "center", justifyContent: "center", fontSize: 12, fontWeight: 700, flexShrink: 0 });

  const InputCard = (
    <div
      className="insights-input-card"
      style={IC.inputCard}
      onFocus={e => { e.currentTarget.style.borderColor = IC.inputCardFocus.borderColor; e.currentTarget.style.boxShadow = IC.inputCardFocus.boxShadow; }}
      onBlur={e => { e.currentTarget.style.borderColor = IC.inputCard.border.split(' ').slice(-1)[0]; e.currentTarget.style.boxShadow = IC.inputCard.boxShadow; }}
    >
      <textarea
        aria-label={isWorker ? "Message Worker AI" : "Message Funnel AI"}
        ref={inputRef}
        rows={1}
        style={IC.textInput}
        value={chatInput}
        onChange={e => setChatInput(e.target.value)}
        onKeyDown={e => { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); sendMessage(); } }}
        placeholder={isWorker ? "Tell me what needs doing… (Shift+Enter for a new line)" : "Ask anything about your funnel… (Shift+Enter for a new line)"}
        autoFocus={!compact}
      />
      <div style={IC.inputFooter}>
        <div style={IC.sourceBtn} aria-label={`Active funnel: ${sourceLabel}`}>
          <I d="M3 6h18 M6 12h12 M10 18h4" size={12} stroke="var(--ds-gray-700)" /> {sourceLabel}
        </div>
        <button
          style={{ ...IC.sendBtn, opacity: chatLoading || !chatInput.trim() ? 0.4 : 1, cursor: chatLoading || !chatInput.trim() ? "default" : "pointer" }}
          onClick={() => sendMessage()}
          disabled={chatLoading || !chatInput.trim()}
          title="Send"
          aria-label="Send message"
        >
          <I d="M12 19V5 M5 12l7-7 7 7" size={14} stroke="#fff" sw={2.2} />
        </button>
      </div>
    </div>
  );

  const Disclaimer = (
    <div style={IC.disclaimer}>
      {isWorker
        ? <>Worker AI makes real changes to your data — it confirms before anything destructive, and every action is logged. Double-check what it reports.</>
        : <>Funnel AI may display inaccurate info, so please double check the response. <span style={IC.disclaimerLink}>Your Privacy &amp; Funnel AI</span></>}
    </div>
  );

  return (
    <div className={`insights-outer${compact ? " floating-insights-chat" : ""}`} style={IC.outer}>
      {/* Sidebar */}
      {sidebarOpen && (
        <div ref={chatSidebarRef} role="complementary" aria-label="Conversation history" style={IC.sidebar}>
          <div style={IC.sidebarHeader}>
            <span style={IC.sidebarTitle}>{isWorker ? "Worker" : "Chat"}</span>
            <button style={IC.iconOnlyBtn} aria-label="Close conversation history" title="Close history" onClick={() => setSidebarOpen(false)}><I d="M6 18L18 6M6 6l12 12" size={15} /></button>
          </div>
          <button style={IC.newChatBtn} onClick={newChat} disabled={chatLoading}>
            <I d="M12 5v14 M5 12h14" size={14} stroke="#fff" /> New chat
            <I d="M12 3l1.9 5.8 5.8 1.9-5.8 1.9L12 18.4l-1.9-5.8L4.3 10.7l5.8-1.9z" size={12} stroke="#fff" />
          </button>

          <div style={IC.groupHeader}>
            <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
              <I d="M12 2l2.39 7.36H22l-6.18 4.49L18.21 22 12 17.27 5.79 22l2.39-8.15L2 9.36h7.61z" size={12} stroke="var(--ds-gray-600)" /> Saved
            </span>
          </div>
          <div>
            {quickPrompts.map(q => (
              <button
                type="button"
                key={q.label}
                style={IC.savedItem}
                disabled={chatLoading}
                onClick={() => sendMessage(q.prompt)}
                onMouseEnter={e => { e.currentTarget.style.background = "var(--ds-gray-100)"; }}
                onMouseLeave={e => { e.currentTarget.style.background = "transparent"; }}
              >
                <div aria-hidden="true" style={avatarStyle(q.color)}>{q.letter}</div>
                <span style={IC.savedLabel}>{q.label}</span>
                <I d="M9 18l6-6-6-6" size={13} stroke="var(--ds-gray-600)" />
              </button>
            ))}
          </div>

          <div style={IC.chatList}>
            {historyLoading ? (
              <div style={{ padding: 16, textAlign: "center", color: "var(--ds-gray-600)", fontSize: 13 }}>Loading…</div>
            ) : history.length === 0 ? (
              <div style={{ padding: 16, textAlign: "center", color: "var(--ds-gray-600)", fontSize: 13 }}>No conversations yet</div>
            ) : (
              Object.entries(grouped).map(([group, items]) => (
                items.length > 0 && (
                  <div key={group}>
                    <div style={IC.groupHeader}>
                      <span>{group}</span>
                      <span style={{ fontSize: 10, color: "var(--ds-border-hover)" }}>▾</span>
                    </div>
                    {items.map(chat => (
                      <div
                        key={chat.id}
                        style={{ ...IC.histItem, ...(activeId === chat.id ? IC.histItemActive : {}) }}
                        onMouseEnter={e => { if (activeId !== chat.id) e.currentTarget.style.background = "var(--ds-gray-100)"; }}
                        onMouseLeave={e => { if (activeId !== chat.id) e.currentTarget.style.background = "transparent"; }}
                      >
                        {activeId === chat.id && <span style={IC.histDot} />}
                        <button
                          type="button"
                          aria-current={activeId === chat.id ? "true" : undefined}
                          disabled={chatLoading}
                          style={{ ...IC.histTitle, flex: 1, minWidth: 0, border: 0, padding: 0, background: "transparent", textAlign: "left", color: "inherit" }}
                          onClick={() => { activeIdRef.current = chat.id; setActiveId(chat.id); if (historyIsOverlay) setSidebarOpen(false); }}
                        >
                          {chat.title}
                        </button>
                        <button className="chat-history-delete" aria-label={`Delete ${chat.title}`} style={IC.histDel} onClick={() => deleteChat(chat.id)} title="Delete" disabled={chatLoading}>×</button>
                      </div>
                    ))}
                  </div>
                )
              ))
            )}
          </div>
        </div>
      )}

      {/* Main chat area */}
      <div aria-hidden={historyIsOverlay && sidebarOpen ? "true" : undefined} inert={historyIsOverlay && sidebarOpen ? "" : undefined} style={IC.main}>
        <div style={IC.topbar}>
          <div style={IC.brand}>
            {!sidebarOpen && <button ref={historyToggleRef} style={IC.iconOnlyBtn} aria-label="Open conversation history" title="Conversation history" onClick={() => setSidebarOpen(true)}><I d="M4 6h16M4 12h16M4 18h16" size={15} /></button>}
            <span style={IC.brandName}>{brandLabel}</span>
            <span style={isWorker ? { ...IC.brandPill, background: "#FEF3C7", color: "#92400E" } : IC.brandPill}>{isWorker ? "Admin" : "Beta"}</span>
          </div>
          <div style={IC.topActions}>
            {compact ? (
              <>
                <button style={IC.iconOnlyBtn} onClick={newChat} title="New chat" aria-label="Start a new chat" disabled={chatLoading}><I d="M12 5v14M5 12h14" size={15} /></button>
                <button style={IC.iconOnlyBtn} onClick={onClose} title="Close AI insights" aria-label="Close AI insights"><I d="M6 18L18 6M6 6l12 12" size={15} /></button>
              </>
            ) : (
              <>
                <button style={IC.pillBtn} onClick={shareChat} title="Copy conversation">
                  <I d="M4 12v7a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-7 M16 6l-4-4-4 4 M12 2v13" size={13} stroke="var(--ds-gray-700)" />
                  Copy chat
                </button>
                <button style={IC.pillBtnDark} onClick={newChat} disabled={chatLoading}>
                  New chat
                  <I d="M12 3l1.9 5.8 5.8 1.9-5.8 1.9L12 18.4l-1.9-5.8L4.3 10.7l5.8-1.9z" size={12} stroke="#fff" />
                </button>
              </>
            )}
          </div>
        </div>

        <div style={IC.body}>
          <div style={IC.msgScroll}>
            <div role="log" aria-live="polite" aria-relevant="additions" aria-label="Conversation" style={IC.msgColumn}>
              {chatMsgs.length === 0 && !chatLoading ? (
                <div style={IC.emptyGreet}>
                  <div style={IC.emptyGreetTitle}>{isWorker ? "What needs doing?" : "What would you like to explore?"}</div>
                  <div style={IC.emptyGreetSub}>{isWorker ? "I can record missed sales and events, fix a day's numbers, link duplicate contacts, and repair data — then verify everything I changed." : "Ask about trends, compare periods, dig into a specific day, or pull a chart of any metric over time."}</div>
                </div>
              ) : (
                <>
                  {chatMsgs.map((m, i) => (
                    m.role === "user"
                      ? <div key={i} style={IC.userBub}>{m.content}</div>
                      : <div key={i} style={IC.aiMessage}>{renderMd(m.content)}</div>
                  ))}
                  {chatLoading && <TypingStatus IC={IC} />}
                </>
              )}
              <div ref={chatEndRef} />
            </div>
          </div>
          <div style={IC.bottomWrap}>
            <div style={IC.bottomColumn}>
              {InputCard}
              {Disclaimer}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}

function QuickInsightsPanel({ open, setOpen, returnFocusRef, flash, activeFunnel, userId }) {
  const panelRef = useRef(null);
  const [hasOpened, setHasOpened] = useState(false);
  useEffect(() => {
    if (!open) return;
    setHasOpened(true);
    const focusFrame = requestAnimationFrame(() => panelRef.current?.querySelector("textarea")?.focus());
    const outside = event => {
      if (!panelRef.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener("pointerdown", outside);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener("pointerdown", outside);
    };
  }, [open, setOpen]);
  const closePanel = () => {
    setOpen(false);
    const trigger = returnFocusRef.current?.isConnected ? returnFocusRef.current : document.querySelector(".mast-brand");
    trigger?.focus({ preventScroll: true });
  };
  return (
    <div ref={panelRef} className="mast-chat-panel" role="dialog" aria-label="Quick insights" hidden={!open} inert={!open ? "" : undefined}
      onKeyDown={event => {
        if (event.key !== "Escape" || panelRef.current?.querySelector('[aria-label="Conversation history"]')) return;
        event.preventDefault();
        closePanel();
      }}>
      {(hasOpened || open) && <InsightsChat flash={flash} isMobile={false} activeFunnel={activeFunnel} userId={userId} compact active={open} onClose={closePanel} />}
    </div>
  );
}

const CSS = `
@font-face{font-family:'Geist';src:url('/fonts/Geist-Variable.woff2') format('woff2');font-style:normal;font-weight:100 900;font-display:swap}
@font-face{font-family:'Geist Mono';src:url('/fonts/GeistMono-Variable.woff2') format('woff2');font-style:normal;font-weight:100 900;font-display:swap}
:root{
  color-scheme:light;
  --ds-background-100:#fff;
  --ds-background-200:#f7f8fa;
  --ds-gray-100:#f1f2f4;
  --ds-gray-200:#e9eaed;
  --ds-gray-300:#e6e6e6;
  --ds-gray-400:#d4d4d4;
  --ds-gray-500:#b5b5b5;
  --ds-gray-600:#626770;
  --ds-gray-700:#4c515a;
  --ds-gray-800:#30343b;
  --ds-gray-900:#17191d;
  --ds-blue-100:#edf4ff;
  --ds-blue-200:#e1f0ff;
  --ds-blue-600:#0068d7;
  --ds-blue-700:#12549f;
  --ds-green-100:#edf8f1;
  --ds-green-600:#096b40;
  --ds-red-100:#fff2f2;
  --ds-red-600:#b42318;
  --ds-amber-100:#fff6e2;
  --ds-amber-700:#805000;
  --ds-amber-border:#ead3a3;
  --ds-border:#dfe2e6;
  --ds-rule:#eceef1;
  --ds-border-hover:#b4bac4;
  --ds-input-border:#8a9099;
  --ds-focus:#0068d7;
  --ds-control:linear-gradient(180deg,#fff 0%,#f6f7f9 100%);
  --ds-primary:linear-gradient(180deg,#373b42 0%,#1a1c21 100%);
  --ds-shadow-small:inset 0 1px 0 rgba(255,255,255,.85),0 1px 2px rgba(22,29,41,.07);
  --ds-shadow-card:0 1px 2px rgba(22,29,41,.05),0 4px 12px rgba(22,29,41,.035);
  --ds-shadow-primary:inset 0 1px 0 rgba(255,255,255,.17),0 1px 3px rgba(16,20,28,.22);
  --ds-shadow-menu:0 3px 8px rgba(22,29,41,.06),0 16px 44px rgba(22,29,41,.13);
  --ds-shadow-dialog:0 4px 12px rgba(22,29,41,.07),0 24px 80px rgba(22,29,41,.17);
  --ds-radius-small:6px;
  --ds-radius:8px;
  --ds-radius-large:12px;
}
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
html{background:var(--ds-background-200)}
body{-webkit-font-smoothing:antialiased;-moz-osx-font-smoothing:grayscale;text-rendering:optimizeLegibility;background:var(--ds-background-200);color:var(--ds-gray-900);font-family:'Geist',-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif}
button,input,select,textarea{font:inherit}
button{transition:background-color 150ms ease,border-color 150ms ease,color 150ms ease,box-shadow 150ms ease,transform 150ms ease,filter 150ms ease}
button:not(:disabled){cursor:pointer}
button:disabled{cursor:not-allowed;opacity:.48}
button:not(:disabled):hover{filter:brightness(.97)}
button:not(:disabled):active{transform:translateY(1px)}
input,select,textarea{accent-color:var(--ds-gray-900)}
button:focus-visible,summary:focus-visible,input:focus-visible,select:focus-visible,textarea:focus-visible,[tabindex]:focus-visible{outline:2px solid var(--ds-focus)!important;outline-offset:2px;box-shadow:0 0 0 2px var(--ds-background-100)}
a:focus-visible{outline:2px solid var(--ds-focus);outline-offset:3px;border-radius:2px}
::-webkit-scrollbar{width:5px;height:5px}::-webkit-scrollbar-track{background:transparent}::-webkit-scrollbar-thumb{background:var(--ds-gray-400);border-radius:3px}::-webkit-scrollbar-thumb:hover{background:var(--ds-gray-500)}
@keyframes fu{from{opacity:0;transform:translateY(8px)}to{opacity:1;transform:translateY(0)}}
@keyframes fo{from{opacity:0}to{opacity:1}}
.fi{animation:fu 300ms cubic-bezier(0.16, 1, 0.3, 1)}
.chat-history-delete:hover,.chat-history-delete:focus-visible{color:var(--ds-red-600)!important;background:var(--ds-red-100)!important}

input:focus,select:focus,textarea:focus{border-color:var(--ds-focus)!important;box-shadow:0 0 0 3px rgba(0,104,215,.12)}
input::placeholder,textarea::placeholder{color:var(--ds-gray-600);opacity:1}
.sr-only{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap;border:0}
::selection{background:rgba(0,112,243,.16)}

/* ─── Mobile Responsive (≤768px) ──────────────────────────────── */
@media (max-width: 768px) {
  /* Title row */
  .title-row {
    flex-direction: column !important; align-items: stretch !important; gap: 12px !important;
  }
  /* Search bar full-width on mobile */
  .search-wrap {
    width: 100% !important;
  }

  /* Forms */
  .form-container {
    padding: 0 4px !important;
  }
  .form-card {
    padding: 20px !important;
  }
  .form-grid {
    grid-template-columns: 1fr !important;
  }

  /* Events header */
  .events-header {
    flex-direction: column !important;
    align-items: stretch !important;
    gap: 12px !important;
  }

  /* Query builder */
  .query-filters {
    flex-direction: column !important;
  }
  .query-filters > div { width: 100% !important; }
  .query-filters input, .query-filters select { width: 100% !important; min-width: 0 !important; }

  /* Insights chat */
  .insights-outer {
    height: calc(100vh - 56px) !important;
  }

  /* Modal */
  .modal-inner {
    padding: 24px 20px !important;
  }

  /* Toast */
  .toast-el {
    max-width: calc(100vw - 32px) !important;
    left: 16px !important; right: 16px !important;
    transform: none !important;
  }

}

/* Tablet (769px - 1024px) minor tweaks */
@media (min-width: 769px) and (max-width: 1024px) {
  .main-content { padding: 24px var(--overview-gutter, 20px) 48px !important; }
}

/* ─── Geist application shell ─────────────────────────────────── */
.skip-link{
  position:fixed;top:8px;left:8px;z-index:1000;
  transform:translateY(-150%);padding:8px 12px;border-radius:var(--ds-radius);
  background:var(--ds-gray-900);color:#fff;font-size:13px;font-weight:600;text-decoration:none
}
.skip-link:focus{transform:translateY(0)}
.geist-select{position:relative;min-width:0}
.geist-select-trigger{
  min-width:150px;height:36px;padding:0 10px;display:flex;align-items:center;gap:8px;
  border:1px solid var(--ds-border);border-radius:var(--ds-radius);background:var(--ds-background-100);
  color:var(--ds-gray-800);font-size:13px;font-weight:500;box-shadow:var(--ds-shadow-small);text-align:left
}
.geist-select-trigger:hover,.geist-select.is-open .geist-select-trigger{border-color:var(--ds-border-hover);background:var(--ds-gray-100)}
.geist-select-value{min-width:0;flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.geist-select-trigger>svg:last-child{flex:0 0 auto;color:var(--ds-gray-600);transition:transform 150ms ease}
.geist-select.is-open .geist-select-trigger>svg:last-child{transform:rotate(180deg)}
.geist-select-menu{
  position:absolute;top:calc(100% + 6px);left:0;z-index:200;width:max-content;min-width:100%;max-width:calc(100vw - 32px);
  padding:6px;background:var(--ds-background-100);border:1px solid var(--ds-border);border-radius:var(--ds-radius-large);
  max-height:min(420px,calc(100dvh - 24px));overflow-y:auto;box-shadow:var(--ds-shadow-menu);animation:fu 150ms cubic-bezier(.16,1,.3,1)
}
.geist-select-option{
  width:100%;min-height:36px;padding:0 8px;display:flex;align-items:center;justify-content:space-between;gap:18px;
  border:0;border-radius:6px;background:transparent;color:var(--ds-gray-700);font-size:12px;font-weight:500;text-align:left;white-space:nowrap
}
.geist-select-option:hover,.geist-select-option:focus-visible{background:var(--ds-gray-100);color:var(--ds-gray-900)}
.geist-select-option.is-selected{color:var(--ds-gray-900);font-weight:600}
.overview-layout{--overview-gutter:clamp(24px,2.35vw,42px)}

.geist-date-picker{position:relative}
.geist-date-picker-trigger{
  min-width:154px;height:38px;padding:0 12px;display:flex;align-items:center;gap:9px;
  border:1px solid var(--ds-border);border-radius:var(--ds-radius);background:var(--ds-control);
  color:var(--ds-gray-800);font-size:13px;font-weight:500;box-shadow:var(--ds-shadow-small)
}
.geist-date-picker-trigger>span{min-width:0;flex:1;text-align:left;white-space:nowrap}
.geist-date-picker-trigger>svg:last-child{color:var(--ds-gray-600);transition:transform 150ms ease}
.geist-date-picker-trigger:hover,.geist-date-picker.is-open .geist-date-picker-trigger{border-color:var(--ds-border-hover);background:var(--ds-gray-100)}
.geist-date-picker.is-open .geist-date-picker-trigger>svg:last-child{transform:rotate(180deg)}
.geist-date-picker-panel{
  position:absolute;top:calc(100% + 8px);right:0;z-index:160;width:min(340px,calc(100vw - 28px));
  max-height:min(620px,calc(100dvh - 96px));overflow-y:auto;padding:8px;
  background:var(--ds-background-100);border:1px solid var(--ds-border);border-radius:var(--ds-radius-large);
  box-shadow:var(--ds-shadow-menu);animation:fu 150ms cubic-bezier(.16,1,.3,1)
}
.geist-date-presets{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:4px}
.geist-date-presets>button{
  min-height:36px;padding:0 8px;display:flex;align-items:center;justify-content:space-between;gap:8px;
  border:0;border-radius:6px;background:transparent;color:var(--ds-gray-700);font-size:12px;font-weight:500;text-align:left
}
.geist-date-presets>button:hover{background:var(--ds-gray-100);color:var(--ds-gray-900)}
.geist-date-presets>button.is-selected{background:var(--ds-gray-100);color:var(--ds-gray-900);font-weight:600}
.geist-date-calendar{margin-top:8px;padding-top:8px;border-top:1px solid var(--ds-border)}
.geist-date-calendar .react-datepicker{width:100%;border:0!important;border-radius:0!important;box-shadow:none!important}
.geist-date-calendar .react-datepicker__month-container{float:none;width:100%}
.geist-date-actions{display:flex;align-items:center;justify-content:flex-end;gap:8px;padding:8px 2px 0}
.geist-date-actions button{min-height:34px;padding:0 11px;border-radius:var(--ds-radius);font-size:12px;font-weight:550}
.geist-date-cancel{border:1px solid var(--ds-border);background:var(--ds-background-100);color:var(--ds-gray-700)}
.geist-date-apply{border:1px solid var(--ds-gray-900);background:var(--ds-gray-900);color:#fff}
.split-test-settings{position:relative}
.split-test-trigger{
  height:36px;padding:0 11px;display:flex;align-items:center;gap:7px;border:1px solid var(--ds-border);
  border-radius:var(--ds-radius);background:var(--ds-control);color:var(--ds-gray-800);
  font-size:13px;font-weight:500;box-shadow:var(--ds-shadow-small)
}
.split-test-trigger:hover,.split-test-settings.is-open .split-test-trigger{border-color:var(--ds-border-hover);background:var(--ds-gray-100);color:var(--ds-gray-900)}
.split-test-label-mobile{display:none}
.split-test-trigger>svg:last-child{transition:transform 150ms ease}
.split-test-settings.is-open .split-test-trigger>svg:last-child{transform:rotate(180deg)}
.split-test-popover{
  position:absolute;top:calc(100% + 8px);left:50%;z-index:160;width:min(300px,calc(100vw - 28px));transform:translateX(-50%);
  padding:8px;background:var(--ds-background-100);border:1px solid var(--ds-border);border-radius:var(--ds-radius-large);
  box-shadow:var(--ds-shadow-menu);animation:centered-popover-in 150ms cubic-bezier(.16,1,.3,1)
}
.split-test-popover-header{padding:8px;display:flex;flex-direction:column;gap:4px}
.split-test-popover-header strong{font-size:13px;font-weight:650;color:var(--ds-gray-900)}
.split-test-popover-header span{font-size:11px;line-height:1.45;color:var(--ds-gray-600)}
.split-test-current{margin:4px 2px 8px;padding:10px;display:flex;align-items:center;justify-content:space-between;gap:12px;border:1px solid var(--ds-border);border-radius:var(--ds-radius);background:var(--ds-background-200)}
.split-test-current span{font-size:11px;color:var(--ds-gray-600)}
.split-test-current strong{font-size:12px;font-weight:600;color:var(--ds-gray-900);white-space:nowrap}
.split-test-popover-actions{display:grid;grid-template-columns:repeat(auto-fit,minmax(100px,1fr));gap:6px}
.split-test-popover-actions button{min-height:34px;border:1px solid var(--ds-border);border-radius:var(--ds-radius);background:var(--ds-background-100);color:var(--ds-gray-800);font-size:12px;font-weight:550}
.split-test-popover-divider{height:1px;margin:8px 2px;background:var(--ds-border)}
.split-test-reg-pages{width:100%;min-height:48px;padding:7px 8px;display:flex;align-items:center;justify-content:space-between;gap:12px;border:0;border-radius:6px;background:transparent;color:var(--ds-gray-700);text-align:left}
.split-test-reg-pages:hover{background:var(--ds-gray-100);color:var(--ds-gray-900)}
.split-test-reg-pages>span{display:flex;flex-direction:column;gap:2px}
.split-test-reg-pages strong{font-size:12px;font-weight:600}
.split-test-reg-pages small{font-size:10px;color:var(--ds-gray-600)}
.lens-menu-root{position:relative}
.lens-menu-popover{
  position:absolute;top:calc(100% + 6px);left:50%;z-index:160;width:min(260px,calc(100vw - 28px));
  max-height:min(420px,calc(100dvh - 96px));overflow-y:auto;transform:translateX(-50%);padding:8px 0;
  background:var(--ds-background-100);border:1px solid var(--ds-border);border-radius:var(--ds-radius-large);
  box-shadow:var(--ds-shadow-menu);animation:centered-popover-in 150ms cubic-bezier(.16,1,.3,1)
}
@keyframes centered-popover-in{
  from{opacity:0;transform:translateX(-50%) translateY(6px)}
  to{opacity:1;transform:translateX(-50%) translateY(0)}
}
/* ─── Core surfaces and controls ──────────────────────────────── */
.main-content{width:100%}
.main-content.chat-main{padding:0!important;max-width:none!important;margin:0!important;overflow:hidden}
.fi{animation-duration:220ms}
.title-row h1{font-feature-settings:'ss01' 1,'ss06' 1}
.overview-toolbar{
  position:relative;padding:12px var(--overview-gutter);margin-bottom:14px;background:var(--ds-background-100);
  border:1px solid var(--ds-border);border-radius:var(--ds-radius-large);box-shadow:var(--ds-shadow-card)
}
.overview-toolbar.joins-table,.overview-table-wrap{margin-inline:calc(-1 * var(--overview-gutter))}
.overview-toolbar.joins-table{margin-bottom:0;border-inline:0;border-radius:0;box-shadow:none}
.toolbar-controls,.overview-utility-actions{display:flex;align-items:center;flex-wrap:wrap;gap:8px}
.overview-utility-actions{margin-left:auto}
.overview-search{flex:0 1 184px;min-width:140px}
.search-wrap:focus-within{outline:2px solid var(--ds-focus);outline-offset:2px}
.search-wrap input:focus,.search-wrap input:focus-visible{outline:none!important;box-shadow:none}
.list-board-toggle,.variant-toggle{
  display:inline-flex;align-items:stretch;gap:2px;padding:3px;background:var(--ds-gray-100);border:1px solid var(--ds-border);
  border-radius:9px;box-shadow:inset 0 1px 2px rgba(22,29,41,.04)
}
.list-board-toggle button,.variant-toggle button{
  min-height:28px;min-width:30px;display:inline-flex;align-items:center;justify-content:center;gap:6px;padding:3px 10px;
  border:1px solid transparent;border-radius:6px;background:transparent;color:var(--ds-gray-700);font-size:13px;font-weight:550;white-space:nowrap
}
.list-board-toggle [aria-pressed="false"]:hover,.variant-toggle [aria-pressed="false"]:hover{color:var(--ds-gray-900);background:#fff}
.list-board-toggle [aria-pressed="true"]{background:var(--ds-primary);color:#fff;border-color:var(--ds-gray-900);box-shadow:var(--ds-shadow-primary)}
.variant-toggle [aria-pressed="true"]{background:#fff;color:var(--ds-blue-700);border-color:#b3c9e6;box-shadow:var(--ds-shadow-small)}
.list-board-toggle button:focus-visible,.variant-toggle button:focus-visible{outline-offset:0}
.lens-menu-trigger .toolbar-action-label{max-width:16ch;overflow:hidden;text-overflow:ellipsis}

/* Opaque sticky cells share their row's surface at every scroll position. */
.overview-table-wrap{
  --day-width:74px;container-type:inline-size;isolation:isolate;overflow-x:auto;
  border-bottom:1px solid var(--ds-border);background:#fff
}
table{font-variant-numeric:tabular-nums}
thead th{position:sticky;top:0;z-index:1}
tbody tr{transition:background-color 120ms ease}
tbody tr:hover{background:var(--ds-background-200)}
.overview-table-wrap thead th{z-index:2}
.overview-table-wrap th:not(.sticky-col){min-width:86px}
.overview-table-wrap .sticky-col{position:sticky;z-index:1}
.overview-table-wrap thead .sticky-col{z-index:3}
.sticky-col-1{left:0;width:var(--day-width);min-width:var(--day-width);max-width:var(--day-width)}
.sticky-col-2{left:var(--day-width);width:88px;min-width:88px;white-space:nowrap}
.sticky-col-2::after{content:'';position:absolute;inset:0 -6px 0 auto;width:6px;border-left:1px solid var(--ds-border);background:linear-gradient(90deg,rgba(22,29,41,.055),transparent);pointer-events:none}
.overview-table-wrap .trow{--row-surface:#fff;background:var(--row-surface)}
.trow:nth-child(even){--row-surface:#fcfcfd}
.trow.is-today{--row-surface:#f3faf6}
.trow:hover,.trow:focus-within{--row-surface:#f2f4f7}
.trow.selected,.trow.selected:hover,.trow.selected:focus-within{--row-surface:var(--ds-blue-100)}
.trow .sticky-col{background:var(--row-surface)}
.trow.selected .sticky-col-1{box-shadow:inset 3px 0 var(--ds-blue-600)}
.trow:focus-visible{outline-offset:-2px}
.row-date{font-weight:550;font-size:14px;white-space:nowrap}
.unavailable-metric{color:var(--ds-gray-600);font-weight:450}
.spend-divider td{background:linear-gradient(105deg,#fff1d8,#fffbf3 58%);border-block:1px solid var(--ds-amber-border)}
.spend-note{
  position:sticky;left:0;width:100cqw;max-width:100%;display:flex;align-items:center;justify-content:center;gap:10px;padding:10px 14px;
  color:var(--ds-amber-700);font-size:13px;line-height:1.5;text-align:center
}
.spend-note-icon{display:grid;place-items:center;flex:0 0 23px;height:23px;border-radius:50%;border:1px solid var(--ds-amber-border);background:var(--ds-amber-100)}
.spend-note strong{font-weight:650}
code,pre{font-family:'Geist Mono',ui-monospace,SFMono-Regular,Menlo,monospace}
.form-card{border-radius:var(--ds-radius-large)!important}
.form-grid input{font-variant-numeric:tabular-nums}
.form-section{border:0;padding:22px 0;margin:0;border-top:1px solid var(--ds-border)}
.form-section legend{float:left;width:100%;font-size:14px;font-weight:600;color:var(--ds-gray-900);letter-spacing:-.01em}
.form-section>p{clear:both;padding-top:4px;margin-bottom:14px;font-size:12px;line-height:1.4;color:var(--ds-gray-600)}
.form-section-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px}
.modal-backdrop{animation:backdrop-in 150ms ease-out}
.modal-inner{animation:dialog-in 180ms cubic-bezier(.16,1,.3,1)}
@keyframes backdrop-in{from{opacity:0}to{opacity:1}}
@keyframes dialog-in{from{opacity:0;transform:translateY(8px) scale(.985)}to{opacity:1;transform:none}}
.floating-insights-chat{height:100%!important}
.floating-insights-chat pre{max-width:100%;overflow-x:auto}
.md-table-wrap{
  -webkit-overflow-scrolling:touch;overscroll-behavior-inline:contain;scrollbar-width:thin;
  scrollbar-color:var(--ds-gray-400) transparent
}
.md-table{font-variant-numeric:tabular-nums}
.md-table :is(th,td){white-space:nowrap;vertical-align:middle}
.md-table :is(th,td).is-numeric{text-align:right!important;white-space:nowrap}
.md-table :is(th,td).is-primary{
  position:sticky;left:0;z-index:1;min-width:160px;max-width:280px;white-space:normal;
  overflow-wrap:anywhere;background:var(--ds-background-100);box-shadow:1px 0 0 var(--ds-border)
}
.md-table thead th.is-primary{z-index:3;background:var(--ds-background-200)}
.md-table tbody tr:nth-child(even) td.is-primary{background:var(--ds-background-200)}
.md-table tbody tr:hover td.is-primary{background:var(--ds-background-200)}
.md-table-wrap:focus-visible{outline-offset:2px!important}
.floating-insights-chat .md-table-wrap{margin:10px 0!important;border-radius:7px!important}
.floating-insights-chat .md-table{font-size:11.5px!important;line-height:1.35}
.floating-insights-chat .md-table th{
  padding:6px 7px!important;font-size:10.5px!important;line-height:1.25;white-space:normal;vertical-align:bottom
}
.floating-insights-chat .md-table td{padding:7px!important;vertical-align:top}
.floating-insights-chat .md-table :is(th,td).is-primary{min-width:112px;max-width:138px}
.floating-insights-chat .md-table-wrap.is-wide .md-table{font-size:11px!important}
.floating-insights-chat .md-table-wrap.is-wide .md-table :is(th,td){padding-inline:6px!important}
.floating-insights-chat h1{font-size:17px!important;margin:12px 0 6px!important}
.floating-insights-chat h2{font-size:15px!important;margin:12px 0 5px!important}
.floating-insights-chat h3{font-size:14px!important;margin:10px 0 4px!important}
.insights-input-card textarea:focus,.insights-input-card textarea:focus-visible{outline:none!important;box-shadow:none!important}
.toast-el{right:24px!important;left:auto!important;transform:none!important;bottom:82px!important}
.auth-shell{
  box-sizing:border-box;min-height:100dvh;display:grid;place-items:center;
  padding:clamp(16px,4vw,40px);background:#f5f6f9;color:#171b22
}
.login-form{
  width:100%;max-width:418px;padding:clamp(22px,5vw,36px);border:1px solid #dce0e8;border-radius:16px;
  background:#fff;box-shadow:0 2px 6px #1a244008,0 14px 40px #1a244009
}
.auth-heading{margin-bottom:25px}
.auth-mark{display:inline-flex;margin-bottom:20px}
.auth-mark .mast-mark{width:36px;height:36px}
.auth-heading h1{margin:0;color:#171b22;font-size:clamp(1.75rem,4vw,2rem);font-weight:650;line-height:1.12;letter-spacing:-.055em}
.auth-heading p,.auth-hint{margin:6px 0 0;color:#58616e;font-size:14px;line-height:1.5;overflow-wrap:anywhere}
.auth-field{margin:0 0 16px}
.auth-field label,.auth-field-label{display:block;margin:0 0 6px;color:#29313d;font-size:14px;font-weight:550}
.auth-input{
  display:block;min-width:0;width:100%;height:46px;padding:0 12px;border:1px solid #b8bfcd;
  border-radius:8px;background:#fff;color:#171b22;font:inherit;font-size:16px;line-height:1.4
}
.auth-shell,.auth-dialog{--ds-focus:#304fdf}
.auth-password-field{position:relative}
.auth-password-field input{padding-right:46px}
.auth-password-field button{
  position:absolute;right:1px;top:1px;width:44px;height:44px;display:grid;place-items:center;
  border:0;border-radius:7px;background:transparent;color:#556173
}
.auth-password-field button:hover,.auth-password-field button[aria-pressed="true"]{color:#304fdf;background:#edf0ff}
.auth-action{
  min-height:46px;width:100%;display:flex;align-items:center;justify-content:center;gap:9px;
  padding:9px 13px;border-radius:8px;font:inherit;font-size:14px;font-weight:600;line-height:1.4
}
.auth-primary{border:1px solid #304fdf;background:#304fdf;color:#fff}
.auth-primary:hover:enabled{background:#243dbf}
.auth-primary:disabled{opacity:.65}
.auth-secondary{border:1px solid #cfd4de;background:#fff;color:#283240}
.auth-secondary:hover{background:#f5f6f9}
.auth-help{text-align:center}
.auth-forgot{
  min-height:44px;padding:4px 10px;border:0;background:transparent;color:#293fab;
  font:inherit;font-size:14px;font-weight:550;text-decoration:underline;text-underline-offset:3px
}
.auth-divider{display:flex;gap:12px;align-items:center;margin:3px 0 16px;color:#5b6575;font-size:13px}
.auth-divider::before,.auth-divider::after{content:"";height:1px;flex:1;background:#dce0e8}
.auth-hint{margin-top:14px;font-size:13px;text-align:center}
.auth-notice{margin:0 0 16px;padding:10px 12px;border:1px solid #cbd4ff;border-radius:8px;background:#f0f3ff;color:#293f9c;font-size:14px;line-height:1.45;overflow-wrap:anywhere}
.auth-notice.auth-error{color:#922c25;background:#fff4f2;border-color:#edc9c4}
.auth-dialog-actions{display:flex;gap:8px;margin-top:20px}
.auth-dialog-actions .auth-action{flex:1}

/* Geist date picker */
.react-datepicker{font-family:'Geist',sans-serif!important;border:1px solid var(--ds-border)!important;border-radius:var(--ds-radius-large)!important;box-shadow:var(--ds-shadow-menu)!important;overflow:hidden}
.react-datepicker__header{background:var(--ds-background-200)!important;border-bottom:1px solid var(--ds-border)!important}
.react-datepicker__day--selected,.react-datepicker__day--in-range{background:var(--ds-gray-900)!important;color:#fff!important}
.react-datepicker__day--keyboard-selected{background:var(--ds-gray-200)!important;color:var(--ds-gray-900)!important}
.react-datepicker__day:hover{border-radius:6px!important;background:var(--ds-gray-100)!important}

@media (min-width:769px) and (max-width:1060px){
  .toolbar-controls:has(.variant-toggle){display:grid;grid-template-columns:max-content minmax(0,1fr) minmax(150px,200px)}
  .variant-toggle{justify-self:start}
  .toolbar-controls:has(.variant-toggle) .overview-utility-actions{grid-column:1 / 3;margin-left:0}
  .overview-search{max-width:100%}
}
@media (max-width:768px){
  .overview-layout{--overview-gutter:clamp(12px,4vw,20px)}
  .geist-date-picker,.geist-date-picker-trigger{width:100%}
  .geist-date-picker-panel{position:fixed;left:14px;right:14px;top:70px;width:auto;max-height:calc(100dvh - 110px)}
  .fi{animation-name:fo}
  .main-content{padding:20px var(--overview-gutter,14px) 48px!important}
  .overview-toolbar{padding-block:9px}
  .overview-utility-actions{gap:5px}
  .overview-utility-actions .split-test-settings,.overview-utility-actions .lens-menu-root{position:static}
  .overview-utility-actions .column-editor-trigger,.overview-utility-actions .lens-menu-trigger{
    width:36px;height:36px;min-height:36px;padding:0!important;justify-content:center;gap:0
  }
  .overview-utility-actions .toolbar-action-label,.overview-utility-actions .toolbar-action-caret{display:none}
  .overview-utility-actions .split-test-trigger{padding:0 8px;gap:4px}
  .overview-utility-actions .split-test-label-desktop,.overview-utility-actions .split-test-trigger>svg:last-child{display:none}
  .overview-utility-actions .split-test-label-mobile{display:inline}
  .overview-utility-actions .split-test-popover,.overview-utility-actions .lens-menu-popover{
    left:50%;right:auto;max-width:calc(100vw - 48px);transform:translateX(-50%)
  }
  .variant-toggle button{min-height:30px;padding-inline:7px}
  .form-section-grid{grid-template-columns:1fr}
  .repeater-row{flex-wrap:wrap}
  .repeater-row input,.repeater-row select{width:100%!important;flex:1 1 100%!important}
  .repeater-row button{margin-left:auto}
  .dialog-tabs{max-width:100%;overflow-x:auto;scrollbar-width:none}
  .dialog-tabs::-webkit-scrollbar{display:none}
  .dialog-tabs button{flex:0 0 auto}
  .modal-backdrop{align-items:flex-end!important}
  .modal-inner{
    width:100%!important;max-width:none!important;max-height:92dvh!important;margin:0!important;
    border-radius:14px 14px 0 0!important;padding:24px 18px!important
  }
  .modal-inner.structured-dialog{padding:0!important}
  .main-content.chat-main{padding:0!important}
  .toast-el{left:14px!important;right:14px!important;bottom:76px!important;max-width:none!important}
  .insights-outer{height:calc(100dvh - 58px)!important}
  .floating-insights-chat{height:100%!important}
}
@media (prefers-reduced-motion:reduce){
  *,*::before,*::after{animation-duration:.01ms!important;animation-iteration-count:1!important;scroll-behavior:auto!important;transition-duration:.01ms!important}
}
`;

const S = {
  app: { minHeight: "100dvh", background: "var(--ds-background-200)", color: "var(--ds-gray-900)", fontFamily: fn },
  hdr: { padding: "16px 32px", display: "flex", justifyContent: "space-between", alignItems: "center", borderBottom: "1px solid var(--ds-border)", background: "#FFFFFF", position: "sticky", top: 0, zIndex: 100 },
  logoMark: { width: 32, height: 32, background: "#F97316", borderRadius: 8, display: "flex", alignItems: "center", justifyContent: "center" },
  logoT: { fontSize: 15, fontWeight: 700, color: "var(--ds-gray-900)", letterSpacing: "-0.01em" },
  logoSub: { fontSize: 11, color: "var(--ds-gray-700)", fontWeight: 500, display: "none" }, // Hidden for cleaner look
  tzPill: { display: "inline-flex", alignItems: "center", gap: 5, padding: "5px 12px", background: "var(--ds-gray-100)", color: "var(--ds-gray-700)", fontSize: 12, fontWeight: 600, borderRadius: 100 },
  main: { width: "100%", padding: "30px var(--overview-gutter, clamp(18px, 2.6vw, 44px)) 72px" },
  titleRow: { display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 20, gap: 16, flexWrap: "wrap" },
  pageTitle: { fontSize: "clamp(1.75rem, 2.5vw, 2.2rem)", fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.05em", lineHeight: 1.15 },
  pageSub: { fontSize: 13, color: "var(--ds-gray-700)", fontWeight: 400, marginTop: 5, display: "block", lineHeight: 1.45 },
  // Grid (not flex) so columns are always uniform and dividers align across rows.
  // The 1px gap on a colored parent doubles as the divider; cells have white bg.
  strip: { display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(180px, 1fr))", gap: 1, border: "1px solid var(--ds-border)", borderRadius: 12, background: "var(--ds-border)", marginBottom: 24, overflow: "hidden", boxShadow: "var(--ds-shadow-small)" },
  stripCell: { background: "var(--ds-background-100)", padding: "20px", display: "flex", flexDirection: "column", gap: 8, minWidth: 0 },
  stripLabel: { fontSize: 12, fontWeight: 500, color: "var(--ds-gray-700)" },
  stripVal: { fontSize: 28, fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.035em", lineHeight: 1, fontVariantNumeric: "tabular-nums" },
  searchWrap: { display: "flex", alignItems: "center", gap: 8, padding: "8px 11px", minHeight: 36, background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", borderRadius: 8, width: 260, boxShadow: "var(--ds-shadow-small)" },
  searchInput: { border: "none", outline: "none", background: "transparent", fontFamily: fn, fontSize: 13, color: "var(--ds-gray-900)", width: "100%", fontWeight: 400 },
  table: { width: "100%", borderCollapse: "separate", borderSpacing: 0, fontSize: 13 },
  th: { padding: "12px", textAlign: "center", verticalAlign: "middle", fontSize: 12, fontWeight: 600, color: "var(--ds-gray-700)", borderBottom: "1px solid var(--ds-border)", background: "var(--ds-background-200)", whiteSpace: "normal", overflowWrap: "break-word", lineHeight: 1.35 },
  td: { padding: "9px 12px", borderBottom: "1px solid var(--ds-rule)", verticalAlign: "middle", textAlign: "center" },
  tdNum: { padding: "9px 12px", borderBottom: "1px solid var(--ds-rule)", fontFamily: mono, fontWeight: 450, fontVariantNumeric: "tabular-nums", color: "var(--ds-gray-900)", fontSize: 13, textAlign: "center", whiteSpace: "nowrap" },
  tdMoney: { padding: "9px 12px", borderBottom: "1px solid var(--ds-rule)", fontFamily: mono, fontWeight: 550, fontVariantNumeric: "tabular-nums", color: "var(--ds-gray-900)", fontSize: 13, textAlign: "center", whiteSpace: "nowrap" },
  todayDot: { display: "inline-block", width: 6, height: 6, borderRadius: "50%", background: "#F97316", marginLeft: 4, verticalAlign: "middle" },
  thHighlight: { background: "var(--ds-green-100)", color: "var(--ds-green-600)", borderBottom: "1px solid rgba(10,127,67,.18)" },
  tdHighlight: { background: "rgba(238,251,243,.72)" },
  emptyTd: { padding: 56, textAlign: "center", color: "var(--ds-gray-600)", fontSize: 14, fontWeight: 450 },
  btnDark: { minHeight: 36, display: "inline-flex", alignItems: "center", justifyContent: "center", gap: 6, padding: "7px 14px", fontSize: 13, fontWeight: 550, fontFamily: fn, background: "var(--ds-primary)", color: "#fff", border: "1px solid var(--ds-gray-900)", borderRadius: 8, cursor: "pointer", boxShadow: "var(--ds-shadow-primary)", whiteSpace: "nowrap" },
  btnLight: { minHeight: 36, display: "inline-flex", alignItems: "center", justifyContent: "center", gap: 6, padding: "7px 12px", fontSize: 13, fontWeight: 500, fontFamily: fn, background: "var(--ds-control)", color: "var(--ds-gray-900)", border: "1px solid var(--ds-border)", borderRadius: 8, cursor: "pointer", boxShadow: "var(--ds-shadow-small)", whiteSpace: "nowrap" },
  btnGhost: { minHeight: 34, display: "inline-flex", alignItems: "center", justifyContent: "center", padding: "7px 9px", background: "transparent", color: "var(--ds-gray-700)", border: "1px solid transparent", borderRadius: 8, cursor: "pointer" },
  overlay: { position: "fixed", inset: 0, background: "rgba(0,0,0,.38)", display: "flex", alignItems: "center", justifyContent: "center", padding: 20, zIndex: 200, backdropFilter: "blur(4px)" },
  modal: { background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", borderRadius: 12, padding: 28, textAlign: "center", maxWidth: 400, width: "90%", boxShadow: "var(--ds-shadow-dialog)" },
  toast: { position: "fixed", bottom: 24, right: 24, background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", borderRadius: 10, padding: "12px 16px", display: "flex", alignItems: "center", gap: 10, boxShadow: "var(--ds-shadow-menu)", fontSize: 13, fontWeight: 500, color: "var(--ds-gray-900)", zIndex: 300, maxWidth: 420 },
  fc: { maxWidth: 820, margin: "0 auto" },
  fh: { textAlign: "center", marginBottom: 32 },
  formBadge: { display: "none" },
  ft: { fontSize: 24, fontWeight: 600, color: "var(--ds-gray-900)", letterSpacing: "-0.03em", marginBottom: 8 },
  fs: { fontSize: 14, color: "var(--ds-gray-700)", maxWidth: 440, margin: "0 auto", lineHeight: 1.5 },
  fcard: { background: "var(--ds-background-100)", border: "1px solid var(--ds-border)", borderRadius: 12, padding: 28, boxShadow: "var(--ds-shadow-small)" },
  fgrid: { display: "grid", gridTemplateColumns: "1fr 1fr", gap: 20 },
  fl: { display: "block", fontSize: 13, fontWeight: 550, color: "var(--ds-gray-800)", marginBottom: 6 },
  hint: { fontSize: 12, color: "var(--ds-gray-600)", marginTop: 6, lineHeight: 1.45 },
  inp: { width: "100%", minHeight: 40, padding: "9px 12px", background: "var(--ds-background-100)", border: "1px solid var(--ds-input-border)", borderRadius: 8, fontFamily: fn, fontSize: 14, fontWeight: 400, color: "var(--ds-gray-900)", transition: "border-color 0.15s ease, box-shadow .15s ease", boxShadow: "var(--ds-shadow-small)" },
  fa: { display: "flex", justifyContent: "flex-end", gap: 10, marginTop: 28, paddingTop: 20, borderTop: "1px solid var(--ds-border)" },
  fmtB: { minHeight: 34, padding: "7px 13px", fontSize: 13, fontWeight: 500, fontFamily: fn, background: "var(--ds-background-100)", color: "var(--ds-gray-700)", border: "1px solid var(--ds-border)", borderRadius: 6, cursor: "pointer" },
  fmtA: { minHeight: 34, padding: "7px 13px", fontSize: 13, fontWeight: 550, fontFamily: fn, background: "var(--ds-gray-900)", color: "#fff", border: "1px solid var(--ds-gray-900)", borderRadius: 6, cursor: "pointer" },
  prev: { padding: 24, background: "var(--ds-background-200)", border: "1px dashed var(--ds-border-hover)", borderRadius: 8, textAlign: "center" },
};
