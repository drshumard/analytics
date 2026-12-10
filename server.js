// ============================================================================
// Dr Shumard Analytics — Production API Server
// ============================================================================

import express from 'express';
import cors from 'cors';
import helmet from 'helmet';
import rateLimit from 'express-rate-limit';
import './ws-polyfill.js';   // must precede any @supabase import; see file for why
import { createClient } from '@supabase/supabase-js';
import ws from 'ws';
import crypto from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';
import { readFileSync } from 'fs';
import cron from 'node-cron';
import { syncFacebookSpend, fetchFacebookSpend, fetchFacebookInsights, writeSpendToSupabase, writeInsightsToSupabase } from './fb-sync.js';
import { syncAdCatalog, syncAdDaily, attributeRegistrations, attributionFor, readAll } from './ad-reports.js';
import 'dotenv/config';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

// ─── Config ──────────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
const scheduledJobsEnabled = process.env.DISABLE_SCHEDULED_JOBS !== 'true';
const API_KEY = process.env.API_KEY;
const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_KEY;

if (!SUPABASE_URL || !SUPABASE_SERVICE_KEY) {
    console.error('❌ Missing SUPABASE_URL or SUPABASE_SERVICE_KEY');
    process.exit(1);
}
if (!API_KEY) {
    console.error('❌ Missing API_KEY — webhooks will be unprotected');
    process.exit(1);
}

// ─── Supabase Clients ────────────────────────────────────────────────────────
// Multi-tenant: the `analytics` funnel lives in schema `public`, the `native`
// funnel in schema `native`. Each request resolves to one funnel and gets a
// schema-scoped client via clientFor(req.funnel).
//
// supabasePublic is used for cross-funnel concerns: auth.getUser, the shared
// api_keys table, and user_funnel_access. It always targets `public`.
// ─── Funnel + column registry ────────────────────────────────────────────────
// Funnels live in public.funnels; each funnel schema has a purchase_sources
// table. Everything funnel- or column-shaped in this app derives from this
// config (refreshed every 60s + on admin writes). Falls back to the
// pre-registry hardcoded values if the registry is unreachable, so boot order
// can never break the app.
const FALLBACK_FUNNELS = [
    { key: 'analytics', schema_name: 'public', label: 'Main (FB Ads) Funnel', brand: 'Dr Shumard', brand_context: 'a medical practice', fb_ad_account_id: process.env.FB_AD_ACCOUNT_ID || null, split_test: true, is_active: true },
    { key: 'native',    schema_name: 'native', label: 'Native Ads Funnel',    brand: 'Dr Shumard', brand_context: 'a medical practice', fb_ad_account_id: null, split_test: true, is_active: true },
];
const FALLBACK_SOURCES = [
    { column_name: 'purchases_fb',          source_label: 'Paid Ads',     display_label: 'FB Purchases',       sort_order: 10 },
    { column_name: 'purchases_native',      source_label: 'Native',       display_label: 'Native Ads',         sort_order: 20 },
    { column_name: 'purchases_youtube',     source_label: 'Youtube',      display_label: 'Youtube/Organic',    sort_order: 30 },
    { column_name: 'purchases_aibot',       source_label: 'AI Bot',       display_label: 'AI Chat Bot',        sort_order: 40 },
    { column_name: 'purchases_aibot_b',     source_label: 'AI Bot B',     display_label: 'AI Chat Bot B',      sort_order: 50 },
    { column_name: 'purchases_postwebinar', source_label: 'Post Webinar', display_label: 'Post Webinar',       sort_order: 60 },
    { column_name: 'purchases_cpa',         source_label: 'CPA Traffic',  display_label: 'CPA Traffic Funnel', sort_order: 70 },
    { column_name: 'purchases_sales_a',     source_label: 'Sales A',      display_label: 'Sales A',            sort_order: 80 },
    { column_name: 'purchases_sales_b',     source_label: 'Sales B',      display_label: 'Sales B',            sort_order: 90 },
    { column_name: 'purchases_retargeting', source_label: 'Retargeting',  display_label: 'Retargeting',        sort_order: 100 },
    { column_name: 'purchases_promo',       source_label: 'Promo',        display_label: 'Promo',              sort_order: 110 },
];

// The webinar stages are the DEFAULT event set (seeded for the original
// funnels) — not a fixed skeleton. Funnels define their own event columns in
// <schema>.event_types (e.g. the eboov funnel's stages).
const FALLBACK_EVENTS = [
    { column_name: 'registrations', display_label: 'Registrations', sort_order: 10 },
    { column_name: 'attended',      display_label: 'Attended',      sort_order: 20 },
    { column_name: 'replays',       display_label: 'Replays',       sort_order: 30 },
    { column_name: 'viewedcta',     display_label: 'Viewed CTA',    sort_order: 40 },
    { column_name: 'clickedcta',    display_label: 'Clicked CTA',   sort_order: 50 },
];
const STANDARD_EVENT_COLS = FALLBACK_EVENTS.map(e => e.column_name);

const supabasePublic = createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY, {
    realtime: { transport: ws },
});

const _schemaClients = new Map();
function clientForSchema(schema) {
    if (!/^[a-z][a-z0-9_]{0,30}$/.test(schema)) throw new Error(`Bad schema name: ${schema}`);
    if (!_schemaClients.has(schema)) {
        _schemaClients.set(schema, createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY, {
            db: { schema },
            realtime: { transport: ws },
        }));
    }
    return _schemaClients.get(schema);
}

const funnelConfig = {
    funnels: new Map(FALLBACK_FUNNELS.map(f => [f.key, f])),
    sources: new Map(FALLBACK_FUNNELS.map(f => [f.key, FALLBACK_SOURCES])),
    events: new Map(FALLBACK_FUNNELS.map(f => [f.key, FALLBACK_EVENTS])),
    sourceMaps: new Map(), // funnel → { source_label: column_name }, precomputed
    eventSets: new Map(),  // funnel → Set(column_name), precomputed
    loadedAt: 0,
    fromRegistry: false,
};
function rebuildSourceMaps() {
    funnelConfig.sourceMaps = new Map(
        [...funnelConfig.sources.entries()].map(([k, rows]) => [k, Object.fromEntries(rows.map(s => [s.source_label, s.column_name]))])
    );
    funnelConfig.eventSets = new Map(
        [...funnelConfig.events.entries()].map(([k, rows]) => [k, new Set(rows.map(e => e.column_name))])
    );
}
rebuildSourceMaps();

async function refreshFunnelConfig(force = false) {
    if (!force && Date.now() - funnelConfig.loadedAt < 60_000) return;
    funnelConfig.loadedAt = Date.now();
    try {
        const { data: rows, error } = await supabasePublic.from('funnels').select('*').eq('is_active', true).order('created_at');
        if (error || !rows?.length) throw error || new Error('funnels registry empty');
        const sources = new Map();
        const events = new Map();
        const readCfg = async (schema, table) => {
            let { data } = await clientForSchema(schema)
                .from(table).select('*').eq('is_active', true).order('sort_order');
            if (!data?.length && /^[a-z][a-z0-9_]{0,30}$/.test(schema)) {
                // Schema not yet exposed to PostgREST (fresh provision) — the
                // public ai_run_sql RPC can still read it with qualification.
                const { data: viaRpc } = await supabasePublic.rpc('ai_run_sql', { query: `SELECT * FROM ${schema}.${table} WHERE is_active ORDER BY sort_order` });
                if (Array.isArray(viaRpc) && viaRpc.length) data = viaRpc;
            }
            return data || [];
        };
        await Promise.all(rows.map(async r => {
            const [srcRows, evRows] = await Promise.all([
                readCfg(r.schema_name, 'purchase_sources'),
                readCfg(r.schema_name, 'event_types'),
            ]);
            sources.set(r.key, srcRows.length ? srcRows : FALLBACK_SOURCES);
            events.set(r.key, evRows.length ? evRows : FALLBACK_EVENTS);
        }));
        funnelConfig.funnels = new Map(rows.map(r => [r.key, r]));
        funnelConfig.sources = sources;
        funnelConfig.events = events;
        rebuildSourceMaps();
        funnelConfig.fromRegistry = true;
    } catch (e) {
        if (!funnelConfig.fromRegistry) console.warn('⚠️ Funnel registry unavailable — using fallback config:', e?.message);
    }
}
const funnelConfigReady = refreshFunnelConfig(true).catch(() => {});
setInterval(() => refreshFunnelConfig().catch(() => {}), 60_000);
// An X-Funnel the registry doesn't know yet: wait for the startup load, then (at
// most every 5 s) reload once in case the funnel was just created elsewhere.
async function ensureFunnelKnown(f) {
    if (!f || funnelExists(f)) return;
    await funnelConfigReady;
    if (!funnelExists(f) && Date.now() - funnelConfig.loadedAt > 5000) await refreshFunnelConfig(true).catch(() => {});
}

// Sync getters — the only sanctioned way to enumerate funnels/purchase columns.
function allowedFunnels() { return [...funnelConfig.funnels.keys()]; }
function funnelExists(f) { return funnelConfig.funnels.has(f); }
function brandFor(funnel) {
    const f = funnelConfig.funnels.get(funnel);
    return f ? { brand: f.brand, context: f.brand_context || '', funnelName: f.label } : { brand: funnel, context: '', funnelName: funnel };
}
function fbAccountFor(funnel) { return funnelConfig.funnels.get(funnel)?.fb_ad_account_id || null; }
// Campaign scope for a funnel's FB spend. A funnel with fb_campaign_ids counts
// only those campaigns; a funnel without counts its whole ad account MINUS any
// campaigns other funnels on the same account have claimed (no double counting).
function fbCampaignsFor(funnel) {
    const own = funnelConfig.funnels.get(funnel)?.fb_campaign_ids;
    if (own?.length) return { include: own };
    const acct = fbAccountFor(funnel);
    const exclude = [];
    for (const [key, f] of funnelConfig.funnels) {
        if (key !== funnel && f.fb_ad_account_id === acct && f.fb_campaign_ids?.length) exclude.push(...f.fb_campaign_ids);
    }
    return exclude.length ? { exclude } : null;
}
function purchaseSources(funnel) { return funnelConfig.sources.get(funnel) || FALLBACK_SOURCES; }
function purchaseSourceMap(funnel) { return funnelConfig.sourceMaps.get(funnel) || funnelConfig.sourceMaps.get('analytics') || {}; }
function purchaseSubCols(funnel) { return purchaseSources(funnel).map(s => s.column_name); }
function purchaseCols(funnel) { return ['purchases', ...purchaseSubCols(funnel)]; }
function eventTypes(funnel) { return funnelConfig.events.get(funnel) || FALLBACK_EVENTS; }
function eventCols(funnel) { return eventTypes(funnel).map(e => e.column_name); }
function eventColSet(funnel) { return funnelConfig.eventSets.get(funnel) || new Set(STANDARD_EVENT_COLS); }
function hasStandardEvents(funnel) { const s = eventColSet(funnel); return STANDARD_EVENT_COLS.every(c => s.has(c)); }
// Watch milestones a funnel counts: { unit: 'min' | 'pct', value }.
//   min → webhook field 'stayeduntil' + "stayeduntil": N  → column stayed_N
//   pct → webhook field 'watched'     + "percent": N      → column watched_Npct
// funnels.milestones (jsonb) holds the list; NULL = legacy: 45/60/80 minutes
// when webinar_milestones is on, none when off.
const LEGACY_MINUTE_MILESTONES = [45, 60, 80];
const MINUTE_MILESTONE_OPTIONS = [15, 30, 45, 60, 80, 90];
const PERCENT_MILESTONE_OPTIONS = [10, 20, 25, 50, 75, 100];
const MILESTONE_FIELD = { min: 'stayeduntil', pct: 'watched' };
const MILESTONE_EVENT_TYPES = Object.values(MILESTONE_FIELD);
const milestoneColumn = (m) => (m.unit === 'pct' ? `watched_${m.value}pct` : `stayed_${m.value}`);
const MILESTONE_COL_RE = /^(stayed_\d+|watched_\d+pct)$/;
function milestonesFor(funnel) {
    const f = funnelConfig.funnels.get(funnel);
    if (Array.isArray(f?.milestones)) return f.milestones;
    return (f ? f.webinar_milestones !== false : true) ? LEGACY_MINUTE_MILESTONES.map(value => ({ unit: 'min', value })) : [];
}
function hasMilestones(funnel) { return milestonesFor(funnel).length > 0; }
function milestoneCols(funnel) { return milestonesFor(funnel).map(milestoneColumn); }
// Webhook fields this funnel accepts for milestones ('stayeduntil' and/or 'watched').
function milestoneFields(funnel) { return [...new Set(milestonesFor(funnel).map(m => MILESTONE_FIELD[m.unit]))]; }
// The milestone value an event/body carries ("25", 25 or "25%" → 25), or NaN.
function milestoneValue(type, data) {
    const raw = type === 'watched' ? data?.percent : type === 'stayeduntil' ? data?.stayeduntil : undefined;
    return Number(String(raw ?? '').trim().replace(/%$/, ''));
}
// Dedup key for any milestone event, configured or not (consumers only read the
// funnel's own columns): stayeduntil 45 → stayed_45, watched 25 → watched_25pct.
function milestoneKey(type, data) {
    const v = milestoneValue(type, data);
    if (!Number.isInteger(v) || v <= 0 || v > 1000) return null;
    return type === 'watched' ? `watched_${v}pct` : type === 'stayeduntil' ? `stayed_${v}` : null;
}
// The funnel's column for this milestone event, or null if it isn't one it counts.
function milestoneColumnFor(funnel, type, data) {
    const key = milestoneKey(type, data);
    return key && milestoneCols(funnel).includes(key) ? key : null;
}
// Validate a milestones list from an admin form → { list } or { error }.
function parseMilestones(raw) {
    if (raw == null) return { list: [] };
    if (!Array.isArray(raw)) return { error: 'milestones must be a list' };
    const list = [], seen = new Set();
    for (const m of raw) {
        const unit = m?.unit, value = Number(m?.value);
        const allowed = unit === 'pct' ? PERCENT_MILESTONE_OPTIONS : unit === 'min' ? MINUTE_MILESTONE_OPTIONS : null;
        if (!allowed || !allowed.includes(value)) return { error: `Unsupported milestone ${JSON.stringify(m)}. Minutes: ${MINUTE_MILESTONE_OPTIONS.join('/')}; percent: ${PERCENT_MILESTONE_OPTIONS.join('/')}` };
        const k = unit + value;
        if (!seen.has(k)) { seen.add(k); list.push({ unit, value }); }
    }
    list.sort((a, b) => (a.unit === b.unit ? a.value - b.value : a.unit === 'min' ? -1 : 1));
    return { list };
}

function clientFor(funnel) {
    const f = funnelConfig.funnels.get(funnel);
    if (!f) throw new Error(`Unknown funnel: ${funnel}`);
    return clientForSchema(f.schema_name);
}

// Resolve funnel for unauthenticated routes (defaults to analytics — preserves
// pre-multitenant behavior). Authenticated routes use requireAuth which
// validates against user_funnel_access.
function resolveFunnel(req, fallback = 'analytics') {
    const f = req.headers['x-funnel'] || fallback;
    return funnelExists(f) ? f : fallback;
}

// ─── In-Memory Cache (reduces Supabase egress by ~98%) ───────────────────────
// Funnel-keyed: each funnel has its own cache bucket so a write to one funnel
// can't invalidate another's cached state. Past days' dedup counts never
// change — cache them forever. Today's data is invalidated when webhooks
// write new events.
const cache = {
    byFunnel: {}, // funnel → { dedupCounts, dedupTimestamps, metricsResponse, ... }
    metricsTTL: 60_000,   // 60 seconds
    aliasTTL: 600_000,    // 10 minutes — identity-graph maps (stitch aliases, tracked phones) drift slowly
    insightsTTL: 300_000, // 5 minutes

    // Global hit/miss stats — aggregated across funnels for /api/health
    hits: 0,
    misses: 0,
};

function getCacheBucket(funnel) {
    if (!cache.byFunnel[funnel]) {
        cache.byFunnel[funnel] = {
            // Deduplicated event counts per day: { "2026-04-09": { registrations: 5, ... } }
            dedupCounts: {},
            dedupTimestamps: {},
            // Full formatted GET /api/metrics response (default 'all' view)
            metricsResponse: null,
            metricsUpdatedAt: 0,
            // Same, but with per-variant (A/B/undetected) breakdowns embedded
            // (expand=variants) — powers the client-side split-test toggle
            metricsResponseExpanded: null,
            metricsExpandedUpdatedAt: 0,
            // AI insights context (metrics + event summaries)
            insightsContext: null,
            insightsUpdatedAt: 0,
            // Bumped on every invalidation. Async readers snapshot this before a
            // Supabase fetch and skip writing back if it changed — prevents a
            // mid-flight invalidation from being clobbered by stale data.
            invalidationEpoch: 0,
        };
    }
    return cache.byFunnel[funnel];
}

function invalidateMetricsCache(funnel) {
    const b = getCacheBucket(funnel);
    b.metricsResponse = null;
    b.metricsUpdatedAt = 0;
    b.metricsResponseExpanded = null;
    b.metricsExpandedUpdatedAt = 0;
    b.invalidationEpoch++;
    console.log(`🗑️  Cache[${funnel}]: metrics response invalidated`);
}

function invalidateDedupForDate(funnel, isoDate) {
    const b = getCacheBucket(funnel);
    delete b.dedupCounts[isoDate];
    invalidateMetricsCache(funnel);
    console.log(`🗑️  Cache[${funnel}]: dedup invalidated for ${isoDate}`);
}

function invalidateInsightsCache(funnel) {
    const b = getCacheBucket(funnel);
    b.insightsContext = null;
    b.insightsUpdatedAt = 0;
    b.journeyDigest = null;       // CRM/journey rollups refresh with the metrics cache
    b.journeyDigestAt = 0;
    b.dataDictionary = null;      // journey data dictionary refreshes too
    b.dataDictionaryAt = 0;
    b.invalidationEpoch++;
}

// A/B test start cutoff (ms epoch) for a funnel, or null = count all variant data.
// Stored in app_settings.key='ab_test_start' (ISO string). Cached on the bucket;
// the PUT endpoint updates the cache + clears dedup so counts recompute. Missing
// table (migration not applied) degrades safely to null (no cutoff).
async function getAbTestStart(funnel) {
    const b = getCacheBucket(funnel);
    if (b.abTestStart !== undefined) return b.abTestStart;
    try {
        const { data } = await clientFor(funnel).from('app_settings').select('value').eq('key', 'ab_test_start').maybeSingle();
        const iso = data && (typeof data.value === 'string' ? data.value : data.value?.start);
        const ms = iso ? new Date(iso).getTime() : null;
        b.abTestStart = (ms && !isNaN(ms)) ? ms : null;
    } catch { b.abTestStart = null; }
    return b.abTestStart;
}

// Per-variant ad spend. When each split-test variant runs under its own campaigns, the
// funnel's app_settings key 'campaign_variants' maps them:
//   { "since": "YYYY-MM-DD", "map": { "<campaign id>": "A"|"B"|"C" } }
// For dates >= since, each mapped variant's spend + link clicks are stored in that day's
// variant_splits (keys fb_spend / fb_link_clicks) so the variant views can show spend.
// Unmapped funnels and earlier dates are untouched (spend stays unsplit, shown "—").
// Best-effort: never throws, so it can't break the main spend sync it runs after.
async function syncVariantSpend(funnel, isoDate) {
    try {
        const sb = clientFor(funnel);
        const { data: cfg } = await sb.from('app_settings').select('value').eq('key', 'campaign_variants').maybeSingle();
        const map = cfg?.value?.map || {};
        const ids = Object.keys(map).filter(id => isVariant(map[id]));
        if (!ids.length || !cfg.value.since || isoDate < cfg.value.since) return;
        const url = new URL(`https://graph.facebook.com/${process.env.FB_API_VERSION || 'v23.0'}/${fbAccountFor(funnel)}/insights`);
        url.searchParams.set('access_token', process.env.FB_ACCESS_TOKEN);
        url.searchParams.set('level', 'campaign');
        url.searchParams.set('fields', 'campaign_id,spend,inline_link_clicks');
        url.searchParams.set('time_range', JSON.stringify({ since: isoDate, until: isoDate }));
        url.searchParams.set('filtering', JSON.stringify([{ field: 'campaign.id', operator: 'IN', value: ids }]));
        url.searchParams.set('limit', '500');
        const r = await fetch(url.toString());
        const json = await r.json();
        if (!r.ok) throw new Error(json?.error?.message || `HTTP ${r.status}`);
        const spend = {}, clicks = {};
        for (const id of ids) { spend[map[id]] = 0; clicks[map[id]] = 0; } // mapped variants show 0, not "—"
        for (const row of json.data || []) {
            const v = map[row.campaign_id];
            spend[v] += parseFloat(row.spend) || 0;
            clicks[v] += parseInt(row.inline_link_clicks) || 0;
        }
        for (const v of Object.keys(spend)) spend[v] = Math.round(spend[v] * 100) / 100;
        const { data: row } = await sb.from('daily_metrics').select('variant_splits').eq('date', isoDate).maybeSingle();
        const { error } = await sb.from('daily_metrics')
            .update({ variant_splits: { ...(row?.variant_splits || {}), fb_spend: spend, fb_link_clicks: clicks } }).eq('date', isoDate);
        if (error) throw error;
    } catch (err) {
        console.warn(`⚠️ variant spend sync failed [${funnel} ${isoDate}]:`, err.message);
    }
}

// Manual identity links for a funnel: { aliasEmailLower -> canonicalEmailLower }. Lets
// an admin attribute a sale that arrived under a different email to the right
// registrant (so it counts in the correct variant). Cached on the bucket; cleared when
// a link changes. Missing table degrades to {} (no links).
async function getIdentityLinks(funnel) {
    const b = getCacheBucket(funnel);
    if (b.identityLinks !== undefined) return b.identityLinks;
    const map = {};
    try {
        const { data } = await clientFor(funnel).from('identity_links').select('alias_email, canonical_email');
        for (const r of data || []) {
            const a = (r.alias_email || '').toLowerCase().trim();
            const c = (r.canonical_email || '').toLowerCase().trim();
            if (a && c && a !== c) map[a] = c;
        }
    } catch { /* table missing → no links */ }
    b.identityLinks = map;
    return map;
}

// ─── Stale-while-revalidate bucket maps ──────────────────────────────────────
// The identity-graph maps below (tracked phones, stitch aliases) are expensive to
// build but drift slowly, so a dashboard request must NEVER wait on a rebuild:
// serve the cached copy instantly (even past aliasTTL) and refresh in the
// background. Only the very first call after boot blocks (nothing to serve yet),
// and warmCaches() usually pays that before real traffic arrives. A failed
// rebuild keeps the previous copy — a transient Supabase blip must not wipe
// variant attribution until the next TTL — and retries after another aliasTTL.
// Admin identity-link routes force an immediate rebuild via b.<key> = undefined.
async function swrMap(funnel, key, build) {
    const b = getCacheBucket(funnel);
    const atKey = key + 'At', inflightKey = key + 'Inflight';
    if (b[key] !== undefined && (Date.now() - (b[atKey] || 0)) < cache.aliasTTL) return b[key];
    if (!b[inflightKey]) {
        b[inflightKey] = build(funnel)
            .then(v => { b[key] = v; })
            .catch(e => {
                console.warn(`⚠️  ${key} rebuild failed [${funnel}]${b[key] ? ' (keeping previous copy)' : ''}:`, e.message);
                if (b[key] === undefined) b[key] = {}; // cold start: degrade to empty until the TTL retry
            })
            .finally(() => { b[atKey] = Date.now(); b[inflightKey] = null; });
    }
    if (b[key] !== undefined) return b[key]; // stale copy — serve now, refresh runs behind
    await b[inflightKey];                    // first build since boot — block once
    return b[key];
}

// email (lowercased) → normalized phone, harvested from shumard tracking_contacts. Lets
// variant matching use the phone WE TRACKED even when the funnel webhook event carried
// none (e.g. a checkout that posted only email + name) — the whole point of tracking the
// phone. Served stale-while-revalidate (see swrMap) so requests never block on the crawl.
async function buildTrackingPhones(funnel) {
    const map = {};
    let from = 0; const page = 1000;
    for (;;) {
        const { data, error } = await clientFor(funnel).from('tracking_contacts')
            .select('email, phone').not('phone', 'is', null).range(from, from + page - 1);
        if (error) {
            // Postgres says "does not exist"; PostgREST says "Could not find the table … in the schema cache"
            if (/does not exist|could not find the table/i.test(error.message)) return map; // schema has no tracking tables → no enrichment
            throw new Error(`tracking_contacts phones fetch failed: ${error.message}`); // transient → keep previous copy
        }
        if (!data || !data.length) break;
        for (const r of data) {
            const e = (r.email || '').toLowerCase().trim();
            const p = normalizePhoneKey(r.phone);
            if (e && p && !(e in map)) map[e] = p;
        }
        if (data.length < page) break;
        from += page;
    }
    return map;
}
async function getTrackingPhones(funnel) {
    return swrMap(funnel, 'trackingPhones', buildTrackingPhones);
}

// Ambient-graph "variant-via-stitch": from the shumard identity graph, derive aliases
// { otherEmail → canonicalRegistrantEmail } for emails that share a stitched identity
// cluster (merged_into) with a tagged registrant but aren't registrants themselves.
// This lets a purchase under a different email/phone inherit the registrant's variant
// with NO per-funnel wiring — it rides the same cluster shumard already builds (session
// → email → IP stitch, 3-hour window). Returns {} if the tables are absent.
//
// Guards against bad fan-out: only clusters that contain a tagged registrant produce
// aliases; we map to the EARLIEST tagged registrant's email; manual links always win
// (merged on top by getCombinedAliases). Served stale-while-revalidate (see swrMap).
async function buildStitchAliases(funnel) {
    const aliases = {};
    const sb = clientFor(funnel);
    // 1) Tagged registrants (small set) → earliest variant registration per email/phone.
    const { data: regs, error: regsError } = await sb.from('events')
        .select('email, phone, event_time, metadata')
        .eq('event_type', 'registrations')
        .or('metadata->>variant.eq.A,metadata->>variant.eq.B');
    if (regsError) throw new Error(`tagged registrations fetch failed: ${regsError.message}`);
    const regByEmail = {}, regByPhone = {};
    for (const r of (regs || []).sort((a, c) => new Date(a.event_time) - new Date(c.event_time))) {
        const e = (r.email || '').toLowerCase().trim();
        const since = new Date(r.event_time).getTime();
        if (e && !(e in regByEmail)) regByEmail[e] = { email: e, since };
        const p = normalizePhoneKey(r.phone);
        if (p && e && !(p in regByPhone)) regByPhone[p] = { email: e, since };
    }
    if (Object.keys(regByEmail).length === 0 && Object.keys(regByPhone).length === 0) {
        return aliases;
    }
    // 2) Pull the alias-relevant slice of the contact graph in ONE round-trip:
    //    stitch_cluster_contacts() returns merge-chain rows plus never-merged rows
    //    carrying both email AND phone (the only rows that can influence an alias —
    //    verified equivalent to the full table for this computation). As a single
    //    jsonb statement it's also an atomic snapshot, unlike the old 146-request
    //    positional crawl, which could drop rows shifted by concurrent writes.
    let rows;
    const { data: rpcRows, error: rpcError } = await sb.rpc('stitch_cluster_contacts');
    if (!rpcError && Array.isArray(rpcRows)) {
        rows = rpcRows;
    } else {
        // RPC not in this schema (migration not applied) → legacy full-table paging.
        rows = [];
        let from = 0; const page = 1000;
        for (;;) {
            const { data, error } = await sb.from('tracking_contacts')
                .select('contact_id, email, phone, merged_into').range(from, from + page - 1);
            if (error) {
                // Postgres says "does not exist"; PostgREST says "Could not find the table … in the schema cache"
                if (/does not exist|could not find the table/i.test(error.message)) return aliases; // schema has no tracking tables
                throw new Error(`tracking_contacts fetch failed: ${error.message}`); // transient → keep previous copy
            }
            if (!data || !data.length) break;
            rows.push(...data);
            if (data.length < page) break;
            from += page;
        }
    }
    const byId = {};
    for (const r of rows) byId[r.contact_id] = r;
    const rootOf = (id) => {
        let cur = id; const guard = new Set();
        while (cur && byId[cur] && byId[cur].merged_into && !guard.has(cur)) { guard.add(cur); cur = byId[cur].merged_into; }
        return cur;
    };
    const clusters = {}; // rootId → { emails:Set, phones:Set }
    for (const r of rows) {
        const root = rootOf(r.contact_id) || r.contact_id;
        const c = clusters[root] || (clusters[root] = { emails: new Set(), phones: new Set() });
        const e = (r.email || '').toLowerCase().trim(); if (e) c.emails.add(e);
        const p = normalizePhoneKey(r.phone); if (p) c.phones.add(p);
    }
    // 3) Per cluster: find the earliest tagged registrant member; alias the cluster's
    //    OTHER (non-registrant) emails to that registrant's email.
    for (const root in clusters) {
        const c = clusters[root];
        let best = null;
        for (const e of c.emails) { const r = regByEmail[e]; if (r && (!best || r.since < best.since)) best = r; }
        for (const p of c.phones) { const r = regByPhone[p]; if (r && (!best || r.since < best.since)) best = r; }
        if (!best) continue;
        for (const e of c.emails) {
            if (e !== best.email && !(e in regByEmail) && !(e in aliases)) aliases[e] = best.email;
        }
    }
    return aliases;
}
async function getStitchAliases(funnel) {
    return swrMap(funnel, 'stitchAliases', buildStitchAliases);
}

// Combined email-canonicalization map for variant attribution: ambient stitch aliases
// (auto, from the identity graph) overlaid with manual admin links (deterministic, win).
async function getCombinedAliases(funnel) {
    const [stitch, manual] = await Promise.all([getStitchAliases(funnel), getIdentityLinks(funnel)]);
    return { ...stitch, ...manual };
}

// Landing-page → variant map. Keys = the reg-page URLs we COUNT for "Reg Page Visits";
// values = "A" / "B" (that page's variant) or "undetected" (a reg page that counts in
// 'all' but isn't part of the split, e.g. the pre-split /register entry). Excludes the
// joinnow embed, webinar.* attendance pages, /checkout. Editable per funnel via
// app_settings key 'reg_page_variants' (jsonb {url: "A"|"B"|"undetected"}); default below.
const REG_PAGE_VARIANT_MAP_DEFAULT = {
    'https://drshumardworkshop.com/webinar': 'A',
    'https://drshumardworkshop.com/webinar-page': 'B',
    // Non-variant reg page (the pre-split entry): its visitors COUNT in 'all' but land
    // in 'undetected' (they didn't see a variant). Value 'undetected' = count-but-no-variant.
    'https://drshumardworkshop.com/register': 'undetected',
};
// The built-in list is the main funnel's pages; every other funnel starts empty
// (Page Views shows "—" until its own pages are added in Funnel settings).
const regPageDefault = (funnel) => funnel === 'analytics' ? { ...REG_PAGE_VARIANT_MAP_DEFAULT } : {};
async function getRegPageVariantMap(funnel) {
    const b = getCacheBucket(funnel);
    if (b.regPageMap !== undefined) return b.regPageMap;
    let map = regPageDefault(funnel);
    try {
        const { data } = await clientFor(funnel).from('app_settings').select('value').eq('key', 'reg_page_variants').maybeSingle();
        if (data && data.value && typeof data.value === 'object' && Object.keys(data.value).length) map = data.value;
    } catch { /* no app_settings → default */ }
    b.regPageMap = map;
    return map;
}

// ─── Named sales pages (configurable, NOT hardcoded) ─────────────────────────
// Maps a full sales/checkout-page URL → a human label. Used to (a) label these
// pageviews on the CRM journey timeline, (b) drive the CRM "Sales Pages" column
// + filter, and (c) let AI insights answer "how many people hit Sales Page B".
// Overridable per-funnel via app_settings.key='sales_pages' (PUT /api/sales-pages)
// so a new split test / funnel needs zero code changes. Matching is path-only
// (query strings ignored) via split_part(current_url,'?',1), like the reg-page map.
const SALES_PAGE_MAP_DEFAULT = {
    'https://drshumardworkshop.com/checkout':  'Legacy',
    'https://drshumardworkshop.com/checkout1': 'Sales A',
    'https://drshumardworkshop.com/checkout2': 'Sales B',
};
async function getSalesPageMap(funnel) {
    const b = getCacheBucket(funnel);
    if (b.salesPageMap !== undefined) return b.salesPageMap;
    let map = { ...SALES_PAGE_MAP_DEFAULT };
    try {
        const { data } = await clientFor(funnel).from('app_settings').select('value').eq('key', 'sales_pages').maybeSingle();
        if (data && data.value && typeof data.value === 'object' && Object.keys(data.value).length) map = data.value;
    } catch { /* no app_settings → default */ }
    b.salesPageMap = map;
    return map;
}

// Unique reg-page visitors per LA day per variant, from shumard pageviews. A person is
// counted ONCE per day, attributed to the variant of the earliest A/B page they reached
// that day; if they only hit a non-variant reg page (e.g. /register) or only visited
// before the A/B-test-start cutoff, they're 'undetected' but still counted in 'all'. So
// all = A + B + undetected (every reg-page visitor). Returns { 'YYYY-MM-DD': {all,A,B,undetected} }.
// Independent of the FB-sourced fb_link_clicks. Returns null when the query fails, so
// callers can show "unknown" instead of a fake 0.
async function getRegPageVisits(funnel, dates) {
    const out = {};
    const uniq = [...new Set((dates || []).filter(Boolean))];
    if (!uniq.length) return out;
    // One query per day: multi-day spans switch plans and blow ai_run_sql's 5 s
    // timeout (e.g. a funnel with old unfinalized days). Per-day results merge; a
    // day whose lookup fails is simply absent (shown "—").
    if (uniq.length > 1) {
        const parts = await Promise.all(uniq.map(d => getRegPageVisits(funnel, [d])));
        if (parts.every(p => p === null)) return null;
        return Object.assign(out, ...parts.filter(Boolean));
    }
    const map = await getRegPageVariantMap(funnel);
    const urls = Object.keys(map);
    if (!urls.length) return null; // no counted pages configured → unknown ("—")
    const cutoff = await getAbTestStart(funnel);
    const cutoffIso = cutoff ? new Date(cutoff).toISOString() : null;
    const esc = (s) => String(s).replace(/'/g, "''");
    const urlList = urls.map(u => `'${esc(u)}'`).join(',');
    const dateList = uniq.map(d => `'${esc(d)}'`).join(',');
    // Sargable bounds (LA midnight of the first day → LA midnight after the last) so the
    // scan uses idx_tracking_visits_ts instead of reading the whole table; the IN list
    // below still does the exact per-day match.
    const sorted = [...uniq].sort();
    const tsFrom = `('${esc(sorted[0])}'::date)::timestamp AT TIME ZONE 'America/Los_Angeles'`;
    const tsTo = `('${esc(sorted[sorted.length - 1])}'::date + 1)::timestamp AT TIME ZONE 'America/Los_Angeles'`;
    // Per-visit variant: pre-cutoff → NULL (undetected); A/B pages → their variant; any
    // other counted page (e.g. /register='undetected') → NULL. NULL = counts in 'all',
    // bucketed undetected.
    const cutoffGate = cutoffIso ? `WHEN timestamp < '${cutoffIso}'::timestamptz THEN NULL ` : '';
    // Time-boxed exceptions to the page → variant map (app_settings key
    // 'reg_page_variant_overrides': [{ url, variant, from, to }], ISO times): visits to
    // `url` inside [from, to) count as `variant` instead — e.g. a window where a campaign
    // was pointed at the wrong page. Checked before the normal map.
    let overrides = [];
    try {
        const { data } = await clientFor(funnel).from('app_settings').select('value').eq('key', 'reg_page_variant_overrides').maybeSingle();
        if (Array.isArray(data?.value)) overrides = data.value.filter(o => urls.includes(o.url) && isVariant(o.variant) && !isNaN(Date.parse(o.from)) && !isNaN(Date.parse(o.to)));
    } catch { /* no overrides */ }
    const overrideCase = overrides
        .map(o => `WHEN split_part(current_url,'?',1) = '${esc(o.url)}' AND timestamp >= '${new Date(o.from).toISOString()}'::timestamptz AND timestamp < '${new Date(o.to).toISOString()}'::timestamptz THEN '${o.variant}' `).join('');
    const variantCase = overrideCase + urls.filter(u => isVariant(map[u]))
        .map(u => `WHEN split_part(current_url,'?',1) = '${esc(u)}' THEN '${map[u]}'`).join(' ');
    const sql = `WITH v0 AS (
        SELECT (timestamp AT TIME ZONE 'America/Los_Angeles')::date AS day,
               contact_id, timestamp AS ts_utc,
               ${(cutoffGate || variantCase) ? `CASE ${cutoffGate}${variantCase} ELSE NULL END` : 'NULL::text'} AS variant
        FROM public.tracking_page_visits
        WHERE contact_id IS NOT NULL
          AND timestamp >= ${tsFrom} AND timestamp < ${tsTo}
          AND split_part(current_url,'?',1) IN (${urlList})
          AND (timestamp AT TIME ZONE 'America/Los_Angeles')::date IN (${dateList})
    ), picked AS (
        -- one row per person/day: prefer their earliest A/B visit; else undetected
        SELECT DISTINCT ON (day, contact_id) day, variant
        FROM v0 ORDER BY day, contact_id, (variant IS NULL), ts_utc ASC
    )
    SELECT day::text AS day, coalesce(variant,'undetected') AS variant, count(*)::int AS visitors
    FROM picked GROUP BY day, variant`;
    try {
        // Tracking is one shared table in public (all sites); run via the public RPC so
        // funnels in their own schema can read it too.
        const { data, error } = await supabasePublic.rpc('ai_run_sql', { query: sql });
        if (error || !Array.isArray(data)) { console.warn(`⚠️  reg_page_visits query failed [${funnel}]:`, error?.message || data?.error); return null; }
        for (const d of uniq) out[d] = emptyBuckets(); // counted, even if zero
        for (const r of (data || [])) {
            const d = String(r.day).slice(0, 10);
            if (!out[d]) out[d] = emptyBuckets();
            const v = isVariant(r.variant) ? r.variant : 'undetected';
            out[d][v] += Number(r.visitors) || 0;
            out[d].all += Number(r.visitors) || 0;
        }
    } catch (e) { console.warn(`⚠️  reg_page_visits error [${funnel}]:`, e.message); return null; }
    return out;
}

// ─── Express App ─────────────────────────────────────────────────────────────
const app = express();

// Trust first proxy (nginx) — required for express-rate-limit behind a reverse proxy
app.set('trust proxy', 1);

// Security headers
app.use(helmet({
    contentSecurityPolicy: false, // Allow inline styles for the React app
}));

// CORS
// Dashboard/API requests honor the CORS_ORIGINS allowlist (or reflect any origin
// when unset). Tracking requests (/shumard.js + /api/sg/*) are embedded on
// arbitrary client sites, so they always get permissive CORS — they're
// unauthenticated and carry no credentials.
const corsOrigins = (process.env.CORS_ORIGINS || '').split(',').filter(Boolean);
const dashboardCors = cors({
    origin: corsOrigins.length > 0 ? corsOrigins : true,
    methods: ['GET', 'POST', 'PUT', 'DELETE'],
    allowedHeaders: ['Content-Type', 'Authorization', 'X-API-Key', 'X-Funnel'],
});
app.use((req, res, next) => {
    if (req.path === '/shumard.js' || req.path.startsWith('/api/sg')) {
        res.header('Access-Control-Allow-Origin', '*');
        res.header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
        res.header('Access-Control-Allow-Headers', 'Content-Type');
        // Override Helmet's default Cross-Origin-Resource-Policy: same-origin — the
        // script + track endpoints are embedded on other origins (the funnel sites).
        // Without this the browser returns the response but blocks its use with
        // ERR_BLOCKED_BY_RESPONSE.NotSameOrigin.
        res.header('Cross-Origin-Resource-Policy', 'cross-origin');
        if (req.method === 'OPTIONS') return res.sendStatus(204);
        return next();
    }
    return dashboardCors(req, res, next);
});

// Body parsing
app.use(express.json({ limit: '1mb' }));

// Request logging
app.use((req, res, next) => {
    const start = Date.now();
    res.on('finish', () => {
        const ms = Date.now() - start;
        if (req.path.startsWith('/api')) {
            console.log(`${req.method} ${req.path} → ${res.statusCode} (${ms}ms)`);
        }
    });
    next();
});

// API responses must never be cached by browsers, bfcache, or intermediaries.
app.use('/api', (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    next();
});

// Right after a restart the funnel registry may not be loaded yet; an X-Funnel
// it doesn't know would otherwise resolve to analytics (wrong funnel's data).
// Load it first so every route's resolveFunnel/requireAuth sees the real list.
app.use('/api', async (req, res, next) => {
    await ensureFunnelKnown(req.headers['x-funnel']);
    next();
});

// ─── Rate Limiting ───────────────────────────────────────────────────────────
const webhookLimiter = rateLimit({
    windowMs: 1 * 60 * 1000, // 1 minute
    max: 300,
    message: { error: 'Too many requests, try again later' },
});

// Tracking (shumard.js) fires more often than webhooks and many real visitors can
// share one IP (corporate NAT, carriers), so it gets its own higher per-IP ceiling.
const trackLimiter = rateLimit({
    windowMs: 1 * 60 * 1000,
    max: 1200,
    message: { error: 'Too many requests' },
});

// Drop non-human traffic (email link scanners, link-preview/headless bots) before it
// can create contacts or clicks. shumard.js only runs in real browsers; this catches
// JS-rendering scanners/bots that report a recognizable bot user-agent.
const BOT_UA_RE = /bot|crawl|spider|slurp|preview|scan|proofpoint|mimecast|barracuda|googleimageproxy|google-read-aloud|feedfetch|facebookexternalhit|slackbot|telegrambot|whatsapp|discordbot|bingpreview|headless|phantomjs|puppeteer|playwright|selenium|webdriver|curl|wget|python-requests|axios|okhttp|libwww|go-http|java\//i;
function isLikelyBot(req, payloadUA) {
    const ua = String(payloadUA || req.headers['user-agent'] || '');
    if (!ua) return true;                 // no user-agent at all → not a real browser
    return BOT_UA_RE.test(ua);
}

const dashboardLimiter = rateLimit({
    windowMs: 1 * 60 * 1000,
    max: 120,
    message: { error: 'Too many requests' },
});

// ─── Auth Middleware ──────────────────────────────────────────────────────────
// Constant-time comparison helper — accepts buffers of differing lengths.
function constantTimeEq(a, b) {
    const aBuf = Buffer.from(String(a));
    const bBuf = Buffer.from(String(b));
    if (aBuf.length !== bBuf.length) return false;
    return crypto.timingSafeEqual(aBuf, bBuf);
}

// Unified webhook auth: checks env API_KEY (analytics) and NATIVE_API_KEY first
// (fast, no DB), then the public.api_keys table. Sets req.funnel from the matched
// key so the handler writes to the correct schema.
async function authenticateWebhook(req, res, next) {
    const key = req.headers['x-api-key'] || req.query.api_key || req.body?.api_key;
    if (!key) {
        return res.status(401).json({ error: 'Missing API key. Send X-API-Key header.' });
    }
    // Fast path: env keys, one per funnel
    if (constantTimeEq(key, API_KEY)) { req.funnel = 'analytics'; return next(); }
    if (process.env.NATIVE_API_KEY && constantTimeEq(key, process.env.NATIVE_API_KEY)) {
        req.funnel = 'native';
        return next();
    }
    // Slow path: check public.api_keys table (single source of truth across funnels)
    try {
        const hash = crypto.createHash('sha256').update(key).digest('hex');
        // select('*') rather than naming columns so the lookup still works on a
        // DB where migrate_api_key_scopes.sql hasn't run yet (no scopes column).
        const { data: dbKey } = await supabasePublic
            .from('api_keys')
            .select('*')
            .eq('key_hash', hash)
            .single();
        if (dbKey) await ensureFunnelKnown(dbKey.funnel); // registry may still be loading after a restart
        if (dbKey && dbKey.is_active && funnelExists(dbKey.funnel)) {
            await supabasePublic.from('api_keys').update({ last_used_at: new Date().toISOString() }).eq('id', dbKey.id);
            req.funnel = dbKey.funnel;
            req.apiKeyScopes = dbKey.scopes || []; // TEXT[] of allowed AI tool names; empty = none, ['*'] = all
            return next();
        }
    } catch { /* DB key lookup failed, fall through */ }
    return res.status(403).json({ error: 'Invalid API key' });
}

// Supabase JWT auth — verifies the user is logged in, then resolves req.funnel
// from the X-Funnel header (defaulting to analytics) and validates the user
// has access to that funnel via public.user_funnel_access.
async function requireAuth(req, res, next) {
    const auth = req.headers.authorization;
    if (!auth || !auth.startsWith('Bearer ')) {
        return res.status(401).json({ error: 'Authentication required' });
    }
    const token = auth.replace('Bearer ', '');
    const { data: { user }, error } = await supabasePublic.auth.getUser(token);
    if (error || !user) {
        return res.status(401).json({ error: 'Invalid or expired session' });
    }
    req.user = user;

    // A funnel the registry hasn't loaded yet (e.g. right after a restart) must
    // not silently resolve to analytics — that would read/write the wrong funnel.
    const hdr = req.headers['x-funnel'];
    await ensureFunnelKnown(hdr);
    if (hdr && !funnelExists(hdr)) return res.status(400).json({ error: `Unknown funnel '${hdr}'` });
    const requested = resolveFunnel(req, 'analytics');
    // Check access in user_funnel_access. If the table is empty or has no row
    // for this user, fall back to analytics-only (preserves single-funnel
    // behavior pre-migration).
    const { data: accessRows } = await supabasePublic
        .from('user_funnel_access')
        .select('funnel')
        .eq('user_id', user.id);
    const allowed = (accessRows || []).map(r => r.funnel);
    const effectiveAllowed = allowed.length > 0 ? allowed : ['analytics'];
    if (!effectiveAllowed.includes(requested)) {
        return res.status(403).json({ error: `No access to funnel '${requested}'` });
    }
    req.funnel = requested;
    req.allowedFunnels = effectiveAllowed;
    next();
}

// Requires admin role within req.funnel's schema. Must run after requireAuth.
// Missing user_roles row in the funnel's schema → not admin (correct: viewer
// of a funnel is the default for users who have access but no explicit role).
async function requireAdmin(req, res, next) {
    const sb = clientFor(req.funnel);
    const { data } = await sb
        .from('user_roles')
        .select('role')
        .eq('user_id', req.user.id)
        .single();
    if (!data || data.role !== 'admin') {
        return res.status(403).json({ error: 'Admin access required' });
    }
    req.userRole = 'admin';
    next();
}

// ─── Helpers ─────────────────────────────────────────────────────────────────
function getLADate(dateStr) {
    const date = dateStr ? new Date(dateStr) : new Date();
    return date.toLocaleDateString('en-US', { timeZone: 'America/Los_Angeles' });
}

function getLADayOfWeek(dateStr) {
    const [m, d, y] = dateStr.split('/').map(Number);
    const date = new Date(y, m - 1, d);
    return date.toLocaleDateString('en-US', { weekday: 'long' });
}

function parseDateInput(input) {
    // Accept: MM/DD/YYYY, YYYY-MM-DD, or ISO strings
    if (!input) return null;
    const str = String(input).trim();

    let mmddyyyy = null;

    // MM/DD/YYYY
    if (/^\d{2}\/\d{2}\/\d{4}$/.test(str)) {
        mmddyyyy = str;
    }
    // YYYY-MM-DD
    else if (/^\d{4}-\d{2}-\d{2}/.test(str)) {
        const [y, m, d] = str.substring(0, 10).split('-');
        mmddyyyy = `${m}/${d}/${y}`;
    }
    // Try parsing as date
    else {
        const parsed = new Date(str);
        if (!isNaN(parsed.getTime())) {
            mmddyyyy = parsed.toLocaleDateString('en-US', { timeZone: 'America/Los_Angeles' });
        }
    }

    // Validate the resulting date is real (reject month 13, day 32, etc.)
    if (mmddyyyy) {
        const [m, d, y] = mmddyyyy.split('/').map(Number);
        const test = new Date(y, m - 1, d);
        if (test.getFullYear() !== y || test.getMonth() !== m - 1 || test.getDate() !== d) {
            return null; // e.g. 13/32/2026 → invalid
        }
    }

    return mmddyyyy;
}

function dateToISO(mmddyyyy) {
    const [m, d, y] = mmddyyyy.split('/');
    return `${y}-${m.padStart(2, '0')}-${d.padStart(2, '0')}`;
}

// ─── Webhook Log ─────────────────────────────────────────────────────────────
async function logWebhook(funnel, source, payload, status, errorMessage = null) {
    try {
        await clientFor(funnel).from('webhook_log').insert({
            source,
            payload,
            status,
            error_message: errorMessage,
        });
    } catch (e) {
        console.error('Failed to log webhook:', e.message);
    }
}


// =============================================================================
// WEBHOOK ENDPOINTS (for Zapier / Make)
// =============================================================================

// POST /api/metrics — Upsert daily metrics
// Zapier/Make sends: { date, fb_spend, registrations, replays, viewedcta, clickedcta, purchases }
app.post('/api/metrics', webhookLimiter, async (req, res) => {
    try {
        // Accept EITHER webhook API-key auth OR admin Bearer-token auth
        const authHeader = req.headers.authorization;
        if (authHeader && authHeader.startsWith('Bearer ')) {
            // Admin auth path — funnel comes from X-Funnel header (default analytics)
            const token = authHeader.split(' ')[1];
            const { data: { user }, error } = await supabasePublic.auth.getUser(token);
            if (error || !user) return res.status(401).json({ error: 'Invalid or expired session' });
            const requestedFunnel = resolveFunnel(req, 'analytics');
            const { data: roleData } = await clientFor(requestedFunnel)
                .from('user_roles').select('role').eq('user_id', user.id).single();
            if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });
            req.user = user;
            req.funnel = requestedFunnel;
        } else {
            // Webhook API-key path — delegate to unified authenticateWebhook (sets req.funnel from key)
            const authResult = await new Promise((resolve) => {
                authenticateWebhook(req, res, () => resolve('ok'));
            });
            // If authenticateWebhook already sent a response (401/403), stop here
            if (authResult !== 'ok') return;
        }

        const supabase = clientFor(req.funnel);
        const body = req.body;
        await logWebhook(req.funnel, 'zapier', body, 'received');

        const date = parseDateInput(body.date);
        if (!date) {
            await logWebhook(req.funnel, 'zapier', body, 'error', 'Invalid or missing date');
            return res.status(400).json({ error: 'Invalid or missing date. Use MM/DD/YYYY or YYYY-MM-DD.' });
        }

        const isoDate = dateToISO(date);
        const dayOfWeek = getLADayOfWeek(date);

        const row = {
            date: isoDate,
            day_of_week: dayOfWeek,
            fb_spend: parseFloat(body.fb_spend) || 0,
            fb_link_clicks: parseInt(body.fb_link_clicks) || 0,
            registrations: parseInt(body.registrations) || 0,
            replays: parseInt(body.replays) || 0,
            viewedcta: parseInt(body.viewedcta) || 0,
            clickedcta: parseInt(body.clickedcta) || 0,
            attended: parseInt(body.attended) || 0,
        };

        // Only include purchase source columns if explicitly provided
        // Prevents admin form edits from clobbering webhook-sourced data to 0
        const PURCHASE_COLS = purchaseCols(req.funnel);
        for (const col of PURCHASE_COLS) {
            if (body[col] !== undefined && body[col] !== '' && body[col] !== null) {
                row[col] = parseInt(body[col]) || 0;
            }
        }

        const { data, error } = await supabase
            .from('daily_metrics')
            .upsert(row, { onConflict: 'date' })
            .select()
            .single();

        if (error) throw error;

        await logWebhook(req.funnel, 'zapier', body, 'processed');
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        console.log(`✅ [${req.funnel}] Upserted metrics for ${date} (${dayOfWeek})`);
        res.json({ success: true, date, day: dayOfWeek, data });

    } catch (err) {
        console.error('❌ POST /api/metrics error:', err.message);
        if (req.funnel) await logWebhook(req.funnel, 'zapier', req.body, 'error', err.message);
        res.status(500).json({ error: 'Internal server error', detail: err.message });
    }
});

// POST /api/metrics/batch — Bulk upsert (for backfills)
app.post('/api/metrics/batch', webhookLimiter, authenticateWebhook, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { entries } = req.body;
        if (!Array.isArray(entries) || entries.length === 0) {
            return res.status(400).json({ error: 'Send { entries: [...] } array' });
        }

        if (entries.length > 365) {
            return res.status(400).json({ error: 'Maximum 365 entries per batch' });
        }

        const rows = [];
        const errors = [];

        for (let i = 0; i < entries.length; i++) {
            const entry = entries[i];
            const date = parseDateInput(entry.date);
            if (!date) {
                errors.push({ index: i, error: 'Invalid date', input: entry.date });
                continue;
            }
            const row = {
                date: dateToISO(date),
                day_of_week: getLADayOfWeek(date),
                fb_spend: parseFloat(entry.fb_spend) || 0,
                fb_link_clicks: parseInt(entry.fb_link_clicks) || 0,
                registrations: parseInt(entry.registrations) || 0,
                replays: parseInt(entry.replays) || 0,
                viewedcta: parseInt(entry.viewedcta) || 0,
                clickedcta: parseInt(entry.clickedcta) || 0,
                attended: parseInt(entry.attended) || 0,
            };
            // Only include purchase columns if explicitly provided (prevents clobbering)
            const PURCHASE_COLS = purchaseCols(req.funnel);
            for (const col of PURCHASE_COLS) {
                if (entry[col] !== undefined && entry[col] !== '' && entry[col] !== null) {
                    row[col] = parseInt(entry[col]) || 0;
                }
            }
            rows.push(row);
        }

        if (rows.length > 0) {
            const { error } = await supabase
                .from('daily_metrics')
                .upsert(rows, { onConflict: 'date' });
            if (error) throw error;
        }

        await logWebhook(req.funnel, 'batch', { count: entries.length }, 'processed');
        invalidateMetricsCache(req.funnel);
        // Invalidate dedup for all affected dates
        for (const r of rows) invalidateDedupForDate(req.funnel, r.date);
        invalidateInsightsCache(req.funnel);
        res.json({ success: true, inserted: rows.length, errors });

    } catch (err) {
        console.error('❌ POST /api/metrics/batch error:', err.message);
        res.status(500).json({ error: 'Internal server error', detail: err.message });
    }
});

// POST /api/metrics/increment — Add to today's totals (for real-time event tracking)
// Zapier sends: { field: "registrations", count: 1, name: "John Doe", email: "john@example.com" }
app.post('/api/metrics/increment', webhookLimiter, authenticateWebhook, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { field, count = 1, name, email, phone, execution_id, ...rest } = req.body;
        // Purchase source columns are NOT in validFields — purchases must always go through
        // field:'purchases' with a 'source' param so source routing and Post Webinar detection run.
        const validFields = ['fb_spend', 'fb_link_clicks', 'purchases', ...eventCols(req.funnel), ...milestoneFields(req.funnel)];

        // ── Purchase source mapping (registry-driven; 'Post Webinar' is an
        // explicit tag that skips the 12h auto-detection) ─────────────────
        const PURCHASE_SOURCE_MAP = purchaseSourceMap(req.funnel);

        if (!validFields.includes(field)) {
            return res.status(400).json({ error: `Invalid field. Use: ${validFields.join(', ')}` });
        }

        // Dedup: registrations dedup by email + webinar day (PDT) so the same person
        // can register for different days' webinars in quick succession, but duplicate
        // registrations for the same day are blocked. All other event types use the
        // original 5-minute window as webhook retry protection.
        if (email) {
            if (field === 'registrations' && rest.webinar_datetime_utc) {
                // Parse the incoming webinar date to a PDT/PST calendar day
                const cleaned = rest.webinar_datetime_utc.replace(/(\d+)(st|nd|rd|th)/gi, '$1');
                const parsed = new Date(cleaned + ' UTC');
                if (!isNaN(parsed.getTime())) {
                    const webinarDayISO = parsed.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
                    // Check if this email already has a registration whose webinar_datetime_utc
                    // resolves to the same PDT calendar day
                    const { data: existing } = await supabase
                        .from('events')
                        .select('id, metadata')
                        .eq('event_type', 'registrations')
                        .eq('email', email);

                    const isDup = (existing || []).some(ev => {
                        const evRaw = ev.metadata?.webinar_datetime_utc;
                        if (!evRaw) return false;
                        const evCleaned = evRaw.replace(/(\d+)(st|nd|rd|th)/gi, '$1');
                        const evParsed = new Date(evCleaned + ' UTC');
                        if (isNaN(evParsed.getTime())) return false;
                        const evDay = evParsed.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
                        return evDay === webinarDayISO;
                    });

                    if (isDup) {
                        console.log(`⏭️  Dedup skip: registration for ${email} (already registered for webinar day ${webinarDayISO})`);
                        return res.json({ success: true, duplicate: true, message: 'Duplicate registration skipped (same webinar day)' });
                    }
                }
            } else if (field === 'purchases') {
                // Purchases: ONE per email per LA calendar day. A buyer purchases once;
                // re-sends / retries across the day — even hours apart, and regardless of
                // source — are duplicates (the 5-min window missed 15–20 min retries). We
                // compare the LA day of any existing purchase for this email (36h lookback
                // covers the timezone boundary). NOTE: this also blocks a genuine second
                // same-day purchase by the same email — accepted tradeoff for this funnel.
                const dayLookback = new Date(Date.now() - 36 * 60 * 60 * 1000).toISOString();
                const { data: recent } = await supabase
                    .from('events')
                    .select('id, event_time')
                    .eq('event_type', 'purchases')
                    .eq('email', email)
                    .gte('event_time', dayLookback);
                const todayLA = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
                const isDup = (recent || []).some(ev =>
                    new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' }) === todayLA);
                if (isDup) {
                    console.log(`⏭️  Dedup skip: purchase for ${email} (already purchased today ${todayLA})`);
                    return res.json({ success: true, duplicate: true, message: 'Duplicate purchase skipped (one per email per day)' });
                }
            } else {
                // All other event types: 5-minute dedup window (webhook retry protection).
                // For milestones the value (minutes / percent) is part of the dedup key —
                // hitting 25% then 50% from the same user within 5 min are NOT duplicates.
                const fiveMinAgo = new Date(Date.now() - 5 * 60 * 1000).toISOString();
                let q = supabase
                    .from('events')
                    .select('id')
                    .eq('event_type', field)
                    .eq('email', email)
                    .gte('event_time', fiveMinAgo);
                if (field === 'stayeduntil' && rest.stayeduntil !== undefined) {
                    q = q.eq('metadata->>stayeduntil', String(rest.stayeduntil));
                }
                if (field === 'watched' && rest.percent !== undefined) {
                    q = q.eq('metadata->>percent', String(milestoneValue('watched', rest)));
                }
                const { data: existing } = await q.limit(1);

                if (existing && existing.length > 0) {
                    const detail = field === 'stayeduntil' ? `${field} ${rest.stayeduntil}min` : field;
                    console.log(`⏭️  Dedup skip: ${detail} for ${email} (duplicate within 5min)`);
                    return res.json({ success: true, duplicate: true, message: 'Duplicate event skipped' });
                }
            }
        }

        const today = getLADate();
        let targetDate = today;

        // If webinar_datetime_utc is provided, use the webinar date for counting
        // Format from Stealth: "March 31st 2026, 2:16:43 pm"
        if (rest.webinar_datetime_utc) {
            try {
                // Strip ordinal suffixes (st, nd, rd, th) for Date parsing
                // Append ' UTC' because Stealth sends this field in UTC despite the non-ISO format
                const cleaned = rest.webinar_datetime_utc.replace(/(\d+)(st|nd|rd|th)/gi, '$1');
                const parsed = new Date(cleaned + ' UTC');
                if (!isNaN(parsed.getTime())) {
                    targetDate = parsed.toLocaleDateString('en-US', { timeZone: 'America/Los_Angeles' });
                    console.log(`📅 Using webinar date: ${rest.webinar_datetime_utc} → ${targetDate}`);
                }
            } catch (e) {
                console.warn('⚠️ Could not parse webinar_datetime_utc, using today:', rest.webinar_datetime_utc);
            }
        }

        const isoDate = dateToISO(targetDate);
        const dayOfWeek = getLADayOfWeek(targetDate);

        // Ensure target date's row exists
        await supabase
            .from('daily_metrics')
            .upsert({ date: isoDate, day_of_week: dayOfWeek }, { onConflict: 'date' });

        // ── Purchase source routing ───────────────────────────────────
        let incrementField = field;
        let resolvedSource = rest.source || null;

        if (field === 'purchases') {
            const rawSource = rest.source || 'Paid Ads'; // default to Paid Ads
            let sourceColumn = PURCHASE_SOURCE_MAP[rawSource] || 'purchases_fb';

            // Post Webinar detection: if Paid Ads / Sales A / Sales B and the buyer's MOST
            // RECENT webinar engagement — attended OR replay — was 12h+ ago. Using the latest
            // of attended/replays (not attended alone) means a fresh replay re-engagement
            // counts as live (not post-webinar), and replay-only watchers who buy later are
            // still caught.
            if (['Paid Ads', 'Sales A', 'Sales B'].includes(rawSource) && email) {
                try {
                    const { data: engagedEvt } = await supabase
                        .from('events')
                        .select('event_time, event_type')
                        .in('event_type', ['attended', 'replays'])
                        .ilike('email', email)
                        .order('event_time', { ascending: false })
                        .limit(1);

                    if (engagedEvt?.length > 0) {
                        const hoursSince = (Date.now() - new Date(engagedEvt[0].event_time).getTime()) / 3600000;
                        if (hoursSince >= 12) {
                            sourceColumn = 'purchases_postwebinar';
                            resolvedSource = 'Post Webinar';
                            console.log(`🎯 Post Webinar purchase: ${email} ${engagedEvt[0].event_type} ${Math.round(hoursSince)}h ago`);
                        }
                    }
                } catch (e) {
                    console.warn('⚠️ Post Webinar check failed:', e.message);
                }
            }

            if (!resolvedSource) resolvedSource = rawSource;
            incrementField = sourceColumn;
            console.log(`🛒 Purchase source: "${rawSource}" → ${sourceColumn}`);
        }

        // ── Engagement milestone routing ─────────────────────────────
        if (MILESTONE_EVENT_TYPES.includes(field)) {
            const col = milestoneColumnFor(req.funnel, field, rest);
            if (!col) {
                const unit = field === 'watched' ? 'pct' : 'min';
                const allowed = milestonesFor(req.funnel).filter(m => m.unit === unit).map(m => m.value);
                const param = field === 'watched' ? 'percent' : 'stayeduntil';
                return res.status(400).json({ error: `${param} must be one of: ${allowed.join(', ')}` });
            }
            // Store the normalized number ("25%" → 25) so dedup + recounts match.
            if (field === 'watched') rest.percent = milestoneValue('watched', rest);
            incrementField = col;
            console.log(`⏱️  ${field}: ${milestoneValue(field, rest)} → ${col}`);
        }

        // ── Step 1: Record the event FIRST (source of truth for dedup) ──
        // This must land before the counter increment so retries are safe:
        //   - Event fails → counter untouched → retry is clean
        //   - Event succeeds, counter fails → retry hits 5-min dedup → skip
        //   - Counter is 1 behind temporarily, but dashboard uses dedup > raw
        const metadata = { ...rest };
        delete metadata.api_key; // don't store keys
        if (field === 'purchases' && resolvedSource) {
            metadata.source = resolvedSource;
        }
        const { error: evErr } = await supabase.from('events').insert({
            event_type: field,
            name: name || null,
            email: email || null,
            phone: phone || null,
            execution_id: execution_id || null,
            metadata: Object.keys(metadata).length > 0 ? metadata : {},
        });
        if (evErr) {
            console.error('❌ Event insert FAILED:', evErr.message);
            throw new Error(`Event recording failed: ${evErr.message}`);
        }

        // ── Step 2: Increment the denormalized counter ──
        const { data, error } = await supabase.rpc('increment_field', {
            p_date: isoDate,
            p_field: incrementField,
            p_amount: Number(count)
        });

        if (error) {
            // Only fall back to read-modify-write for "function not found" (42883).
            // Transient/ambiguous errors must NOT fall through — they risk double-counting.
            if (error.code === '42883') {
                console.warn('⚠️ RPC increment_field not deployed, falling back to read-modify-write');
                const { data: current } = await supabase
                    .from('daily_metrics')
                    .select(incrementField)
                    .eq('date', isoDate)
                    .single();
                const newValue = (Number(current?.[incrementField]) || 0) + Number(count);
                const { error: updErr } = await supabase
                    .from('daily_metrics')
                    .update({ [incrementField]: newValue })
                    .eq('date', isoDate);
                if (updErr) throw updErr;
            } else {
                // Counter failed but event is recorded — dedup will show correct count.
                // Log and continue rather than returning 500 (which would trigger a retry
                // that dedup would skip, leaving the counter permanently behind).
                console.error('⚠️ Counter increment failed (event recorded, dedup is accurate):', error.message);
            }
        }

        // Invalidate caches — new event arrived
        invalidateDedupForDate(req.funnel, isoDate);
        invalidateInsightsCache(req.funnel);

        console.log(`✅ Increment ${incrementField} +${count} for ${targetDate}${name ? ` (${name})` : ''}`);
        res.json({ success: true, date: targetDate, field: incrementField, count: Number(count) });

    } catch (err) {
        console.error('❌ POST /api/metrics/increment error:', err.message);
        res.status(500).json({ error: 'Internal server error', detail: err.message });
    }
});


// POST /api/metrics/set — Set a field to an absolute value for today (or a given date)
// Use this when the source gives you the CURRENT TOTAL, not a delta.
// e.g. Facebook API returns today's cumulative spend — this replaces, not adds.
// Body: { field: "fb_spend", value: 312.75 }
// Optional: { field: "fb_spend", value: 312.75, date: "03/14/2026" }
app.post('/api/metrics/set', webhookLimiter, authenticateWebhook, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { field, value, date: dateInput } = req.body;
        const validFields = ['fb_spend', 'fb_link_clicks', ...eventCols(req.funnel), 'purchases', ...purchaseSubCols(req.funnel), ...milestoneCols(req.funnel)];

        if (!validFields.includes(field)) {
            return res.status(400).json({ error: `Invalid field. Use: ${validFields.join(', ')}` });
        }

        if (value === undefined || value === null) {
            return res.status(400).json({ error: 'Missing value' });
        }

        const targetDate = dateInput ? parseDateInput(dateInput) : getLADate();
        if (!targetDate) {
            return res.status(400).json({ error: 'Invalid date' });
        }

        const isoDate = dateToISO(targetDate);
        const dayOfWeek = getLADayOfWeek(targetDate);

        // Ensure the row exists
        await supabase
            .from('daily_metrics')
            .upsert({ date: isoDate, day_of_week: dayOfWeek }, { onConflict: 'date' });

        // Read previous value for the response
        const { data: current } = await supabase
            .from('daily_metrics')
            .select(field)
            .eq('date', isoDate)
            .single();

        const previous = current?.[field];
        const newValue = (field === 'fb_spend') ? parseFloat(value) : parseInt(value);

        // Set the absolute value
        const { data, error } = await supabase
            .from('daily_metrics')
            .update({ [field]: newValue })
            .eq('date', isoDate)
            .select()
            .single();

        if (error) throw error;

        await logWebhook(req.funnel, 'set', { field, value: newValue, date: targetDate }, 'processed');
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        console.log(`✅ [${req.funnel}] Set ${field} = ${newValue} for ${targetDate} (was ${previous})`);
        res.json({ success: true, date: targetDate, field, previous, new: newValue });

    } catch (err) {
        console.error('❌ POST /api/metrics/set error:', err.message);
        res.status(500).json({ error: 'Internal server error', detail: err.message });
    }
});


// =============================================================================
// REFRESH — Direct Facebook Spend Sync (rate-limited: 3 per hour)
// =============================================================================

const refreshTimestamps = []; // in-memory log of recent refresh calls

app.post('/api/refresh', dashboardLimiter, async (req, res) => {
    const now = Date.now();
    const ONE_HOUR = 60 * 60 * 1000;

    // Purge timestamps older than 1 hour
    while (refreshTimestamps.length > 0 && now - refreshTimestamps[0] > ONE_HOUR) {
        refreshTimestamps.shift();
    }

    if (refreshTimestamps.length >= 3) {
        const oldestInWindow = refreshTimestamps[0];
        const waitMs = ONE_HOUR - (now - oldestInWindow);
        const waitMin = Math.ceil(waitMs / 60000);
        return res.status(429).json({
            error: `Rate limit reached. Please wait ${waitMin} minute${waitMin !== 1 ? 's' : ''} before refreshing again.`,
            retryAfterMs: waitMs,
        });
    }

    try {
        const funnel = resolveFunnel(req);
        const acct = fbAccountFor(funnel);
        if (!acct) return res.status(400).json({ error: `The ${funnel} funnel has no Facebook ad account linked` });
        const result = await syncFacebookSpend(acct, funnelConfig.funnels.get(funnel).schema_name, funnel, fbCampaignsFor(funnel));
        await syncVariantSpend(funnel, dateToISO(getLADate()));
        refreshTimestamps.push(now);
        invalidateMetricsCache(funnel);
        invalidateInsightsCache(funnel);

        const remaining = 3 - refreshTimestamps.length;
        return res.json({
            message: result
                ? `Spend updated: $${result.spend.toFixed(2)} for ${result.date}`
                : 'Sync skipped — Facebook credentials not configured.',
            remaining,
        });
    } catch (err) {
        refreshTimestamps.push(now); // still count failed attempts
        console.error('❌ Refresh sync error:', err.message);
        return res.status(502).json({ error: `Facebook sync failed: ${err.message}` });
    }
});

// POST /api/refresh-date — Re-fetch Facebook insights for a specific date
app.post('/api/refresh-date', dashboardLimiter, async (req, res) => {
    const { date } = req.body; // expects YYYY-MM-DD
    if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
        return res.status(400).json({ error: 'Send { date: "YYYY-MM-DD" }' });
    }

    try {
        const funnel = resolveFunnel(req);
        const acct = fbAccountFor(funnel);
        if (!acct) return res.status(400).json({ error: `The ${funnel} funnel has no Facebook ad account linked` });
        const { fetchFacebookInsights, writeInsightsToSupabase } = await import('./fb-sync.js');
        const insights = await fetchFacebookInsights(date, acct, fbCampaignsFor(funnel));
        await writeInsightsToSupabase(date, insights, funnelConfig.funnels.get(funnel).schema_name);
        await syncVariantSpend(funnel, date);
        invalidateMetricsCache(funnel);
        invalidateInsightsCache(funnel);

        console.log(`✅ Recalc for ${date}: $${insights.spend.toFixed(2)}, ${insights.linkClicks} link clicks`);
        return res.json({ message: `Insights for ${date} updated — $${insights.spend.toFixed(2)}, ${insights.linkClicks} link clicks`, spend: insights.spend, linkClicks: insights.linkClicks });
    } catch (err) {
        console.error(`❌ Recalc spend for ${date} failed:`, err.message);
        return res.status(502).json({ error: `Facebook API error: ${err.message}` });
    }
});

// GET /api/me/funnels — Return the list of funnels this user can access.
// Reads from public.user_funnel_access. If empty, defaults to ['analytics']
// for backward compat with users who pre-date the multitenant migration.
app.get('/api/me/funnels', dashboardLimiter, async (req, res) => {
    try {
        const auth = req.headers.authorization;
        if (!auth || !auth.startsWith('Bearer ')) {
            return res.status(401).json({ error: 'Authentication required' });
        }
        const token = auth.replace('Bearer ', '');
        const { data: { user }, error } = await supabasePublic.auth.getUser(token);
        if (error || !user) {
            return res.status(401).json({ error: 'Invalid or expired session' });
        }
        const { data: rows } = await supabasePublic
            .from('user_funnel_access')
            .select('funnel')
            .eq('user_id', user.id);
        const funnels = (rows || []).map(r => r.funnel).filter(f => funnelExists(f));
        const list = funnels.length > 0 ? funnels : ['analytics'];
        res.json({
            funnels: list,
            meta: list.map(k => ({
                key: k,
                label: brandFor(k).funnelName,
                has_fb: !!fbAccountFor(k),
                sources: purchaseSources(k).map(({ column_name, source_label, display_label }) => ({ column_name, source_label, display_label })),
                events: eventTypes(k).map(({ column_name, display_label }) => ({ column_name, display_label })),
                webinar_milestones: hasMilestones(k),
                milestones: milestonesFor(k).map(m => ({ ...m, column: milestoneColumn(m), field: MILESTONE_FIELD[m.unit] })),
                standard_events: hasStandardEvents(k),
                split_test: !!funnelConfig.funnels.get(k)?.split_test,
            })),
        });
    } catch (err) {
        console.error('❌ GET /api/me/funnels error:', err.message);
        res.status(500).json({ error: 'Failed to fetch funnels' });
    }
});

// GET /api/me — Return current user's role and preferences (within active funnel)
app.get('/api/me', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data } = await supabase
            .from('user_roles')
            .select('role, preferences')
            .eq('user_id', req.user.id)
            .single();

        let defaultColOrder = null;

        // If user doesn't have their own col_order, look up the admin's global default
        if (!data?.preferences?.col_order) {
            const { data: adminRow } = await supabase
                .from('user_roles')
                .select('preferences')
                .eq('role', 'admin')
                .limit(1)
                .single();
            if (adminRow?.preferences?.global_col_order) {
                defaultColOrder = adminRow.preferences.global_col_order;
            }
        }

        res.json({
            id: req.user.id,
            email: req.user.email,
            role: data?.role || 'viewer',
            preferences: data?.preferences || {},
            default_col_order: defaultColOrder,
            funnel: req.funnel,
            allowed_funnels: req.allowedFunnels || [req.funnel],
        });
    } catch (err) {
        res.status(500).json({ error: 'Failed to fetch user info' });
    }
});

// PUT /api/me/preferences — Save user preferences (hidden columns, etc.)
app.put('/api/me/preferences', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { preferences } = req.body;
        if (!preferences || typeof preferences !== 'object') {
            return res.status(400).json({ error: 'Send { preferences: { ... } }' });
        }

        // Check if user_roles row exists
        const { data: existing } = await supabase
            .from('user_roles')
            .select('user_id, preferences')
            .eq('user_id', req.user.id)
            .single();

        // Merge with existing preferences (don't overwrite other keys)
        const merged = { ...(existing?.preferences || {}), ...preferences };

        let error;
        if (existing) {
            // Update only preferences, keep existing role
            ({ error } = await supabase
                .from('user_roles')
                .update({ preferences: merged })
                .eq('user_id', req.user.id));
        } else {
            // Insert new row with default viewer role
            ({ error } = await supabase
                .from('user_roles')
                .insert({ user_id: req.user.id, role: 'viewer', preferences: merged }));
        }

        if (error) throw error;
        res.json({ success: true });
    } catch (err) {
        console.error('❌ PUT /api/me/preferences error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// POST /api/settings/propagate-col-order — Admin pushes their column order to all users
app.post('/api/settings/propagate-col-order', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        // Verify admin
        const { data: roleData } = await supabase.from('user_roles').select('role, preferences').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const colOrder = roleData.preferences?.col_order;
        if (!colOrder || !Array.isArray(colOrder)) {
            return res.status(400).json({ error: 'You have no column order saved. Open Edit Columns, arrange, and save first.' });
        }

        // Store as global default in admin's preferences
        const adminPrefs = { ...(roleData.preferences || {}), global_col_order: colOrder };
        await supabase.from('user_roles').update({ preferences: adminPrefs }).eq('user_id', req.user.id);

        // Push to all other users
        const { data: allUsers } = await supabase.from('user_roles').select('user_id, preferences').neq('user_id', req.user.id);
        let updated = 0;
        for (const user of (allUsers || [])) {
            const merged = { ...(user.preferences || {}), col_order: colOrder };
            await supabase.from('user_roles').update({ preferences: merged }).eq('user_id', user.user_id);
            updated++;
        }

        console.log(`✅ Admin propagated col_order to ${updated} users`);
        res.json({ success: true, updated });
    } catch (err) {
        console.error('❌ POST /api/settings/propagate-col-order error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// =============================================================================
// DASHBOARD LENSES (custom metric views)
// =============================================================================

// GET /api/lenses — list all lenses (any authenticated user)
app.get('/api/lenses', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data, error } = await supabase
            .from('dashboard_lenses')
            .select('*')
            .order('sort_order', { ascending: true });
        if (error) throw error;
        res.json({ data: data || [] });
    } catch (err) {
        console.error('❌ GET /api/lenses error:', err.message);
        res.status(500).json({ error: 'Failed to fetch lenses' });
    }
});

// POST /api/lenses — create a lens (admin only)
app.post('/api/lenses', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const { name, metrics } = req.body;
        if (!name || !Array.isArray(metrics) || metrics.length === 0) {
            return res.status(400).json({ error: 'Send { name, metrics: ["fb_spend", ...] }' });
        }

        const { data, error } = await supabase
            .from('dashboard_lenses')
            .insert({ name, metrics, created_by: req.user.id })
            .select()
            .single();
        if (error) throw error;
        res.json({ data });
    } catch (err) {
        console.error('❌ POST /api/lenses error:', err.message);
        res.status(500).json({ error: 'Failed to create lens' });
    }
});

// PUT /api/lenses/:id — update a lens (admin only)
app.put('/api/lenses/:id', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const { name, metrics } = req.body;
        const updates = {};
        if (name) updates.name = name;
        if (Array.isArray(metrics)) updates.metrics = metrics;

        const { data, error } = await supabase
            .from('dashboard_lenses')
            .update(updates)
            .eq('id', req.params.id)
            .select()
            .single();
        if (error) throw error;
        res.json({ data });
    } catch (err) {
        console.error('❌ PUT /api/lenses error:', err.message);
        res.status(500).json({ error: 'Failed to update lens' });
    }
});

// DELETE /api/lenses/:id — delete a lens (admin only, can't delete default)
app.delete('/api/lenses/:id', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        if (req.params.id === 'default-all') return res.status(400).json({ error: 'Cannot delete the default lens' });

        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const { error } = await supabase.from('dashboard_lenses').delete().eq('id', req.params.id);
        if (error) throw error;
        res.json({ success: true });
    } catch (err) {
        console.error('❌ DELETE /api/lenses error:', err.message);
        res.status(500).json({ error: 'Failed to delete lens' });
    }
});

// =============================================================================
// DASHBOARD ENDPOINTS (for the frontend)
// =============================================================================

// ─── Cached Dedup Engine ─────────────────────────────────────────────────────
// Computes deduplicated event counts per day. Past days are cached forever
// (their counts can't change). Today's counts are recomputed when invalidated
// by a webhook. This eliminates ~95% of Supabase events-table egress.
// Event types to fetch = the funnel's configured events + purchases + milestone
// events (stayeduntil / watched, keyed by milestoneKey()).

// Purchase metadata.source → column mapping now comes from purchaseSourceMap(funnel).

// Split-test variants. A letter means ONE page, permanently — a new page gets the next
// letter instead of reusing one, so history never changes meaning.
const VARIANTS = ['A', 'B', 'C'];
const isVariant = (v) => VARIANTS.includes(v);
// Allowed variant buckets. 'all' is computed as the sum of the others.
const VARIANT_BUCKETS = [...VARIANTS, 'undetected'];
const emptyBuckets = () => ({ all: 0, ...Object.fromEntries(VARIANT_BUCKETS.map(v => [v, 0])) });
// { A, B, C, undetected } from a per-variant count object (missing → 0).
const bucketSplit = (c) => Object.fromEntries(VARIANT_BUCKETS.map(v => [v, Number(c?.[v]) || 0]));
const VARIANT_SQL_LIST = VARIANTS.map(v => `'${v}'`).join(',');
// variant_splits keys holding per-variant ad spend (written by syncVariantSpend).
const FB_SPLIT_KEYS = ['fb_spend', 'fb_link_clicks'];

// Normalize a phone to a comparable key: digits only, last 10 (so "+1 (555)
// 123-4567" and "5551234567" match). Returns '' for anything under 10 digits so
// short/garbage values never become a join key. US-centric, which fits the practice.
function normalizePhoneKey(phone) {
    if (!phone) return '';
    const digits = String(phone).replace(/\D/g, '');
    return digits.length >= 10 ? digits.slice(-10) : '';
}

// Build the A/B variant resolver for a set of events — the SINGLE source of truth for
// variant attribution, used by the dashboard dedup, the AI tools, and Query Data.
// Returns variantOf(ev) → 'A' | 'B' | 'undetected':
//   1) An event's OWN metadata.variant (A/B) wins — registrations AND downstream
//      events (Stealth stamps the variant on attended/CTA/purchase webhooks too).
//   2) An untagged registration is 'undetected' — it NEVER inherits (otherwise an
//      untagged / pre-experiment registration gets retroactively painted a variant).
//   3) An untagged downstream event inherits the registrant's variant via email then
//      phone (last-10-digits) — but FORWARD-ONLY: only if the event occurs at/after the
//      variant was assigned (the first tagged registration's time). Earlier events, and
//      events with no matching tagged registration, are 'undetected'.
function buildVariantResolver(events, cutoffMs = null, aliasMap = null, emailPhones = null) {
    const sortedRegs = events
        .filter(ev => ev.event_type === 'registrations' && (ev.email || ev.phone))
        .sort((a, b) => new Date(a.event_time) - new Date(b.event_time));
    const emailToVariant = {};   // email -> { v, since }
    const phoneToVariant = {};   // phone -> { v, since }
    for (const ev of sortedRegs) {
        // Ignore registrations before the A/B test went live — they're pre-launch test
        // data and must not assign anyone a variant.
        if (cutoffMs && new Date(ev.event_time).getTime() < cutoffMs) continue;
        const raw = ev.metadata?.variant;
        if (raw === undefined || raw === null || raw === '') continue;
        const v = String(raw).trim().toUpperCase();
        if (!isVariant(v)) continue;
        const since = new Date(ev.event_time).getTime();
        const ek = (ev.email || '').toLowerCase();
        if (ek && !(ek in emailToVariant)) emailToVariant[ek] = { v, since };
        // Phone: the registration's own phone, else the phone we tracked for this email.
        const pk = normalizePhoneKey(ev.phone) || (emailPhones && ek ? emailPhones[ek] : '');
        if (pk && !(pk in phoneToVariant)) phoneToVariant[pk] = { v, since };
    }
    const ownVariant = (ev) => {
        const raw = ev.metadata?.variant;
        if (raw === undefined || raw === null || raw === '') return null;
        const v = String(raw).trim().toUpperCase();
        return isVariant(v) ? v : null;
    };
    return (ev) => {
        const t = new Date(ev.event_time).getTime();
        // Before the test went live → not part of the experiment, tag or not.
        if (cutoffMs && t < cutoffMs) return 'undetected';
        const own = ownVariant(ev);
        if (own) return own;
        if (ev.event_type === 'registrations') return 'undetected';
        // Canonicalize the email via a manual admin link (e.g. a sale under a different
        // email mapped to its registrant) before looking up the variant.
        const ekRaw = (ev.email || '').toLowerCase();
        let ek = ekRaw;
        if (aliasMap && ek && aliasMap[ek]) ek = aliasMap[ek];
        const em = ek ? emailToVariant[ek] : null;
        if (em && t >= em.since) return em.v;
        // Phone candidates: the event's own phone, then the phone WE TRACKED for this
        // email (shumard) — so a checkout that posted no phone still matches.
        for (const pk of [normalizePhoneKey(ev.phone), emailPhones && ekRaw ? emailPhones[ekRaw] : null]) {
            if (!pk) continue;
            const pm = phoneToVariant[pk];
            if (pm && t >= pm.since) return pm.v;
        }
        return 'undetected';
    };
}

// Per-event dashboard bucket: ev → { d, eventKey, userKey, variant } or null (not
// counted). Shared by the dashboard dedup and the ad report so both count alike.
function makeEventBucketer(events, cutoffMs = null, aliasMap = null, emailPhones = null, sourceMap = purchaseSourceMap('analytics')) {
    const variantOf = buildVariantResolver(events, cutoffMs, aliasMap, emailPhones);
    // The A/B-test-start as an LA calendar date. Any event bucketed to a day BEFORE this
    // is a pre-test row and never shows a variant — even if the event itself was recorded
    // after the cutoff (e.g. a replay of a pre-test webinar watched during the test, which
    // buckets to the old webinar's date). The cutoff DAY itself still uses variantOf's
    // precise event_time gate.
    const cutoffLADate = cutoffMs ? new Date(cutoffMs).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' }) : null;

    return (ev) => {
        let d;
        if (ev.metadata?.webinar_datetime_utc) {
            const cleaned = ev.metadata.webinar_datetime_utc.replace(/(\d+)(st|nd|rd|th)/gi, '$1');
            const parsed = new Date(cleaned + ' UTC');
            d = !isNaN(parsed.getTime())
                ? parsed.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' })
                : new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
        } else {
            d = new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
        }

        let eventKey = ev.event_type;
        if (ev.event_type === 'purchases') {
            const src = ev.metadata?.source || 'Paid Ads';
            eventKey = sourceMap[src] || 'purchases_fb';
        } else if (MILESTONE_EVENT_TYPES.includes(ev.event_type)) {
            eventKey = milestoneKey(ev.event_type, ev.metadata);
            if (!eventKey) return null; // skip events with invalid milestone
        }

        let userKey = (ev.email || '').toLowerCase();
        if (aliasMap && userKey && aliasMap[userKey]) userKey = aliasMap[userKey]; // canonicalize linked identities
        userKey = userKey || ev.phone || (ev.name || '').toLowerCase();
        if (!userKey) return null;

        // Pre-test rows (bucket date before the cutoff's day) are never a variant.
        const variant = (cutoffLADate && d < cutoffLADate) ? 'undetected' : variantOf(ev);
        return { d, eventKey, userKey, variant };
    };
}

// Returns: { 'YYYY-MM-DD': { event_type: { all, A, B, undetected } } }.
// 'all' = A + B + undetected (each person resolves to exactly one bucket).
function computeDedupFromEvents(events, cutoffMs = null, aliasMap = null, emailPhones = null, sourceMap = purchaseSourceMap('analytics')) {
    const bucketOf = makeEventBucketer(events, cutoffMs, aliasMap, emailPhones, sourceMap);

    // ── Pass 2: bucket events into (date, event_type, variant) sets ──
    const sets = {}; // key: "YYYY-MM-DD|event_type|variant" → Set of user keys
    for (const ev of events) {
        const b = bucketOf(ev);
        if (!b) continue;
        const { d, eventKey, userKey, variant } = b;
        const k = `${d}|${eventKey}|${variant}`;
        if (!sets[k]) sets[k] = new Set();
        sets[k].add(userKey);
    }

    // ── Pass 3: build result with per-variant breakdown + 'all' total ──
    const result = {};
    for (const [k, userSet] of Object.entries(sets)) {
        if (userSet.size === 0) continue;
        const [d, type, variant] = k.split('|');
        if (!result[d]) result[d] = {};
        if (!result[d][type]) result[d][type] = emptyBuckets();
        result[d][type][variant] = (result[d][type][variant] || 0) + userSet.size;
    }
    for (const d of Object.keys(result)) {
        for (const type of Object.keys(result[d])) {
            const b = result[d][type];
            b.all = VARIANT_BUCKETS.reduce((n, v) => n + (b[v] || 0), 0);
        }
    }
    return result;
}

async function fetchEventsForDateRange(funnel, minDate, maxDate) {
    const supabase = clientFor(funnel);
    // LA is UTC-7 (PDT) or UTC-8 (PST). Events occurring in the LA evening
    // have UTC timestamps on the next calendar day (e.g. Apr 11 8pm PDT = Apr 12 03:00 UTC).
    // Pad maxDate by 1 day so we don't miss them. The dedup grouping step
    // correctly assigns fetched events to their actual LA date regardless.
    const maxPadded = new Date(maxDate + 'T00:00:00Z');
    maxPadded.setUTCDate(maxPadded.getUTCDate() + 1);
    const maxDatePadded = maxPadded.toISOString().slice(0, 10);

    console.log(`📡 [${funnel}] Supabase fetch: events from ${minDate} to ${maxDatePadded} (padded from ${maxDate})`);

    let allEvents = [];
    // Supabase caps results at 1000 rows per query. Use 1000 as page size
    // and paginate through all results to ensure we get every event.
    const PAGE_SIZE = 1000;
    let page = 0;
    while (true) {
        const { data: batch, error } = await supabase
            .from('events')
            .select('event_type, email, name, phone, event_time, metadata')
            .in('event_type', [...eventCols(funnel), 'purchases', ...MILESTONE_EVENT_TYPES])
            .gte('event_time', `${minDate}T00:00:00`)
            .lte('event_time', `${maxDatePadded}T23:59:59`)
            .range(page * PAGE_SIZE, (page + 1) * PAGE_SIZE - 1);

        if (error) {
            // Throw so /api/metrics surfaces a 500 and the dedup cache stays
            // empty for this date — better than caching a partial result that
            // makes today's row fall back to the raw counter.
            console.error(`❌ Supabase fetch error (page ${page}):`, error.message, error.code);
            throw new Error(`Events fetch failed (page ${page}): ${error.message}`);
        }
        if (!batch || batch.length === 0) break;

        console.log(`   Page ${page}: ${batch.length} events returned`);
        allEvents = allEvents.concat(batch);
        if (batch.length < PAGE_SIZE) break;
        page++;
    }

    console.log(`📡 Total events fetched: ${allEvents.length}`);
    return allEvents;
}

// Single-flight registry: funnel → in-flight dedup compute promise. Collapses concurrent
// cold-cache recomputes (e.g. a burst of dashboard polls right after a restart) so the
// expensive event-history fetch runs ONCE instead of N times — which is what caused the
// 20s+ pile-ups and "fetch failed" Supabase pressure (current-day showing 0 then filling).
const _dedupInflight = {};

// Heavy path: fetch + dedup the uncached dates, write to cache (epoch-guarded), prune.
// Returns the freshly computed values by date (so the caller still gets accurate numbers
// even when a mid-flight invalidation skips the cache write).
async function computeAndCacheUncached(funnel, bucket, uncachedDates, today) {
    cache.misses++;
    const abCutoff = await getAbTestStart(funnel);     // null = count all variant data
    const aliasMap = await getCombinedAliases(funnel); // ambient stitch + manual links
    const emailPhones = await getTrackingPhones(funnel); // email→shumard phone enrichment

    // Split uncached dates into contiguous ranges to avoid refetching cached gaps (#9)
    const sorted = [...uncachedDates].sort();
    const ranges = [];
    let rangeStart = sorted[0], rangePrev = sorted[0];
    for (let i = 1; i < sorted.length; i++) {
        const gapDays = (new Date(sorted[i] + 'T00:00:00Z') - new Date(rangePrev + 'T00:00:00Z')) / 86400000;
        if (gapDays > 3) { ranges.push([rangeStart, rangePrev]); rangeStart = sorted[i]; }
        rangePrev = sorted[i];
    }
    ranges.push([rangeStart, rangePrev]);
    console.log(`📊 Cache[${funnel}] MISS: ${uncachedDates.length} uncached date(s) across ${ranges.length} range(s)`);

    // Snapshot the epoch; if an invalidation lands mid-fetch, don't write stale results.
    const epochAtStart = bucket.invalidationEpoch;
    const computedByDate = {};
    for (const [minDate, maxDate] of ranges) {
        const events = await fetchEventsForDateRange(funnel, minDate, maxDate);
        const computed = computeDedupFromEvents(events, abCutoff, aliasMap, emailPhones, purchaseSourceMap(funnel));
        const dayCounts = {};
        for (const [d, counts] of Object.entries(computed)) {
            dayCounts[d] = Object.entries(counts).map(([k, v]) => `${k}:${v}`).join(', ');
        }
        if (Object.keys(dayCounts).length > 0) {
            console.log(`📊 Dedup[${funnel}] [${minDate}→${maxDate}]:`, JSON.stringify(dayCounts));
        }
        for (const d of uncachedDates) {
            if (d >= minDate && d <= maxDate) computedByDate[d] = computed[d] || {};
        }
    }

    if (bucket.invalidationEpoch === epochAtStart) {
        for (const [d, counts] of Object.entries(computedByDate)) {
            bucket.dedupCounts[d] = counts;
            if (d === today) bucket.dedupTimestamps[d] = Date.now();
        }
    } else {
        console.log(`⚠️  Cache[${funnel}]: skipped dedup write — invalidation occurred mid-fetch (epoch ${epochAtStart} → ${bucket.invalidationEpoch})`);
    }

    // Prune dedup cache: drop dates older than 120 days to bound growth (#5)
    const pruneCutoff = new Date();
    pruneCutoff.setDate(pruneCutoff.getDate() - 120);
    const pruneISO = pruneCutoff.toISOString().slice(0, 10);
    for (const d of Object.keys(bucket.dedupCounts)) {
        if (d < pruneISO) delete bucket.dedupCounts[d];
    }
    return computedByDate;
}

async function getDedupCounts(funnel, dates) {
    if (dates.length === 0) return {};
    const bucket = getCacheBucket(funnel);
    const today = dateToISO(getLADate());

    // Today's dedup expires after 3 seconds to handle concurrent webhook races (#14).
    // Past days are cached forever (their counts can't change).
    if (bucket.dedupCounts[today] && bucket.dedupTimestamps[today] && Date.now() - bucket.dedupTimestamps[today] > 3000) {
        delete bucket.dedupCounts[today];
    }

    let uncachedDates = dates.filter(d => !(d in bucket.dedupCounts));
    let computed = {};
    if (uncachedDates.length > 0) {
        // Single-flight: if a compute is already running for this funnel, await it and
        // recheck — usually the dates we need were just filled in, so we skip a duplicate
        // full fetch. (No await before this check, so the assignment below is atomic.)
        if (_dedupInflight[funnel]) {
            await _dedupInflight[funnel].catch(() => {});
            uncachedDates = dates.filter(d => !(d in bucket.dedupCounts));
        }
        if (uncachedDates.length > 0) {
            const p = computeAndCacheUncached(funnel, bucket, uncachedDates, today);
            _dedupInflight[funnel] = p;
            try { computed = await p; } finally { if (_dedupInflight[funnel] === p) delete _dedupInflight[funnel]; }
        }
    } else {
        cache.hits++;
    }

    const result = {};
    for (const d of dates) {
        if (computed[d]) result[d] = computed[d];
        else if (bucket.dedupCounts[d]) result[d] = bucket.dedupCounts[d];
    }
    return result;
}

// ─── Day Finalization ─────────────────────────────────────────────────────────
// Compute deduped event counts for a date and write them into the canonical
// columns of daily_metrics, then mark the row as finalized. After this runs,
// /api/metrics reads the row directly without consulting the events table.
//
// Safety: a field is overwritten when dedup found events for it, OR when the
// events table has at least one event of the same parent event_type for this
// date (the events table is authoritative for that type, so a recomputed zero
// must be written — otherwise deletions can't propagate). Days with no events
// of a given parent type keep their legacy raw values untouched. The overrides
// JSONB column is never touched.
async function finalizeDailyMetricsForDate(funnel, isoDate) {
    const supabase = clientFor(funnel);
    // 60-day lookback so we capture late-arriving events whose
    // webinar_datetime_utc resolves to isoDate (people register early).
    const target = new Date(isoDate + 'T12:00:00Z');
    const fromDate = new Date(target);
    fromDate.setUTCDate(fromDate.getUTCDate() - 60);
    const toDate = new Date(target);
    toDate.setUTCDate(toDate.getUTCDate() + 1);
    const fromISO = fromDate.toISOString().slice(0, 10);
    const toISO = toDate.toISOString().slice(0, 10);

    const events = await fetchEventsForDateRange(funnel, fromISO, toISO);
    const dedupMap = computeDedupFromEvents(events, null, null, null, purchaseSourceMap(funnel));
    const counts = dedupMap[isoDate] || {};

    // Which event_types are present in the events table for isoDate. If a
    // parent event_type has at least one row, the events table owns the truth
    // for that type and a recomputed zero must be written (otherwise deleting
    // the last event of a kind leaves the stale canonical column in place).
    // Date assignment mirrors computeDedupFromEvents.
    const eventTypesOnDate = new Set();
    for (const ev of events) {
        let d;
        if (ev.metadata?.webinar_datetime_utc) {
            const cleaned = ev.metadata.webinar_datetime_utc.replace(/(\d+)(st|nd|rd|th)/gi, '$1');
            const parsed = new Date(cleaned + ' UTC');
            d = !isNaN(parsed.getTime())
                ? parsed.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' })
                : new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
        } else {
            d = new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
        }
        if (d === isoDate) eventTypesOnDate.add(ev.event_type);
    }

    const FIELDS = [
        ...eventCols(funnel),
        ...purchaseSubCols(funnel),
        ...milestoneCols(funnel),
    ];

    const FIELD_PARENT = {
        ...Object.fromEntries(eventCols(funnel).map(c => [c, c])),
        ...Object.fromEntries(purchaseSubCols(funnel).map(c => [c, 'purchases'])),
        ...Object.fromEntries(milestonesFor(funnel).map(m => [milestoneColumn(m), MILESTONE_FIELD[m.unit]])),
    };

    const updates = { finalized_at: new Date().toISOString() };
    const written = {};
    const splits = {}; // per-field { A, B, undetected } — read by the expanded dashboard view
    for (const f of FIELDS) {
        // counts[f] is the per-variant breakdown; canonical columns store the total
        const c = counts[f];
        const v = Number(c?.all) || 0;
        const parentAuthoritative = eventTypesOnDate.has(FIELD_PARENT[f]);
        if (v > 0 || parentAuthoritative) {
            updates[f] = v;
            written[f] = v;
            splits[f] = bucketSplit(c);
        }
    }

    // Reg-page visitors are stored at finalize so past days never re-run the slow tracking
    // scan. A failed lookup (null) leaves any previously stored count untouched.
    const rv = await getRegPageVisits(funnel, [isoDate]);
    if (rv) {
        const c = rv[isoDate] || emptyBuckets();
        updates.reg_page_visits = c.all;
        written.reg_page_visits = c.all;
        splits.reg_page_visits = bucketSplit(c);
    }

    // Ensure the row exists. Create with day_of_week if not.
    const { data: existing } = await supabase
        .from('daily_metrics').select('date, variant_splits').eq('date', isoDate).maybeSingle();
    // Per-variant ad spend is written by the FB sync, not derived from events — keep it.
    for (const k of FB_SPLIT_KEYS) if (existing?.variant_splits?.[k]) splits[k] = existing.variant_splits[k];
    if (!existing) {
        const dayOfWeek = new Date(isoDate + 'T12:00:00Z').toLocaleDateString('en-US', {
            weekday: 'long', timeZone: 'America/Los_Angeles',
        });
        await supabase.from('daily_metrics')
            .upsert({ date: isoDate, day_of_week: dayOfWeek }, { onConflict: 'date' });
    }

    const { error } = await supabase.from('daily_metrics')
        .update(updates).eq('date', isoDate);
    if (error) throw error;

    // Persist per-variant splits separately + best-effort: if the variant_splits column
    // hasn't been migrated yet, this no-ops and finalize still succeeds (the expanded
    // view simply keeps deduping that day until the column exists and is backfilled).
    try {
        const { error: vsErr } = await supabase.from('daily_metrics')
            .update({ variant_splits: splits }).eq('date', isoDate);
        if (vsErr && !/variant_splits/.test(vsErr.message || '')) {
            console.warn(`⚠️ variant_splits write failed [${funnel} ${isoDate}]:`, vsErr.message);
        }
    } catch (e) { /* column not migrated yet — safe to ignore */ }

    invalidateMetricsCache(funnel);
    invalidateInsightsCache(funnel);
    delete getCacheBucket(funnel).dedupCounts[isoDate];

    return { date: isoDate, written };
}

// Shared display settings for comparisons. These do not change attribution or the test cutoff.
const comparisonDefaultKey = 'comparison_default_variants';
const initialComparisonDefault = { variants: ['A', 'B'], baseline: 'A' };

function validComparisonDefault(value) {
    const ids = value?.variants;
    return Array.isArray(ids) && ids.length > 0 && ids.length <= VARIANT_BUCKETS.length &&
        ids.every(id => VARIANT_BUCKETS.includes(id)) && new Set(ids).size === ids.length &&
        ids.includes(value.baseline);
}

app.get('/api/ab-test/comparison-defaults', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const { data, error } = await clientFor(req.funnel).from('app_settings')
            .select('value').eq('key', comparisonDefaultKey).maybeSingle();
        if (error) throw error;
        res.set('Cache-Control', 'private, no-store');
        res.json(validComparisonDefault(data?.value) ? data.value : initialComparisonDefault);
    } catch (err) {
        console.error('GET /api/ab-test/comparison-defaults failed:', err.message);
        res.status(500).json({ error: 'Could not load the default variants.' });
    }
});

app.put('/api/ab-test/comparison-defaults', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    if (!validComparisonDefault(req.body)) {
        return res.status(400).json({ error: 'Choose at least one distinct variant and a baseline from that selection.' });
    }
    try {
        const { variants, baseline } = req.body;
        const value = { variants, baseline };
        const { error } = await clientFor(req.funnel).from('app_settings')
            .upsert({ key: comparisonDefaultKey, value, updated_at: new Date().toISOString() }, { onConflict: 'key' });
        if (error) throw error;
        res.json(value);
    } catch (err) {
        console.error('PUT /api/ab-test/comparison-defaults failed:', err.message);
        res.status(500).json({ error: 'Could not save the default variants.' });
    }
});

// GET /api/ab-test/start — the funnel's A/B test start cutoff (null = count all)
app.get('/api/ab-test/start', dashboardLimiter, async (req, res) => {
    try {
        const funnel = resolveFunnel(req, 'analytics');
        const ms = await getAbTestStart(funnel);
        res.json({ start: ms ? new Date(ms).toISOString() : null });
    } catch (err) {
        console.error('❌ GET /api/ab-test/start error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// PUT /api/ab-test/start — admin sets/clears the cutoff.
// Body: { now: true } (set to current time) | { start: ISO } | { start: null } (clear).
// Clears the dedup cache so per-variant counts recompute under the new cutoff.
app.put('/api/ab-test/start', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        let iso = null;
        if (req.body?.now) iso = new Date().toISOString();
        else if (req.body?.start) {
            const d = new Date(req.body.start);
            if (isNaN(d.getTime())) return res.status(400).json({ error: 'Invalid start timestamp' });
            iso = d.toISOString();
        } // else → clear (no cutoff)

        if (iso === null) {
            await supabase.from('app_settings').delete().eq('key', 'ab_test_start');
        } else {
            const { error } = await supabase.from('app_settings')
                .upsert({ key: 'ab_test_start', value: iso, updated_at: new Date().toISOString() }, { onConflict: 'key' });
            if (error) throw error;
        }
        // Refresh cached cutoff + force variant recompute on next read.
        const b = getCacheBucket(req.funnel);
        b.abTestStart = iso ? new Date(iso).getTime() : null;
        b.dedupCounts = {}; b.dedupTimestamps = {};
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        console.log(`🅰️🅱️  [${req.funnel}] A/B test start set to ${iso || '(cleared)'}`);
        res.json({ start: iso });
    } catch (err) {
        console.error('❌ PUT /api/ab-test/start error:', err.message);
        res.status(500).json({ error: err.message || 'Internal server error' });
    }
});

// GET /api/reg-page-variants — the effective landing-page → variant map (for the
// "Reg Page Visits" metric), incl. whether it's the built-in default.
app.get('/api/reg-page-variants', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const funnel = req.funnel;
        const map = await getRegPageVariantMap(funnel);
        const def = regPageDefault(funnel);
        const isDefault = Object.keys(def).length > 0 && JSON.stringify(map) === JSON.stringify(def);
        res.json({ map, isDefault, default: def, split_test: !!funnelConfig.funnels.get(funnel)?.split_test });
    } catch (err) {
        console.error('❌ GET /api/reg-page-variants error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// PUT /api/reg-page-variants — admin sets the landing-page → variant map.
// Body: { map: { "<full reg-page URL>": "A"|"B", ... } }. Empty/omitted map clears the
// override (reverts to the default). Recomputes the metric on next read.
app.put('/api/reg-page-variants', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const raw = req.body?.map;
        const clean = {};
        if (raw && typeof raw === 'object') {
            for (const [url, variant] of Object.entries(raw)) {
                const u = String(url || '').trim();
                const v = String(variant || '').trim().toUpperCase();
                if (!u) continue;
                if (!isVariant(v) && v !== 'UNDETECTED') return res.status(400).json({ error: `Variant for "${u}" must be ${VARIANTS.join(', ')}, or Undetected` });
                if (!/^https?:\/\/.+/i.test(u)) return res.status(400).json({ error: `"${u}" must be a full URL (https://…)` });
                clean[u] = (v === 'UNDETECTED') ? 'undetected' : v;
            }
        }

        if (Object.keys(clean).length === 0) {
            await supabase.from('app_settings').delete().eq('key', 'reg_page_variants'); // revert to default
        } else {
            const { error } = await supabase.from('app_settings')
                .upsert({ key: 'reg_page_variants', value: clean, updated_at: new Date().toISOString() }, { onConflict: 'key' });
            if (error) throw error;
        }
        // Refresh the cached map + force the metric to recompute.
        const b = getCacheBucket(req.funnel);
        b.regPageMap = undefined;
        invalidateMetricsCache(req.funnel);
        const effective = Object.keys(clean).length ? clean : regPageDefault(req.funnel);
        console.log(`🅰️🅱️  [${req.funnel}] reg-page-variant map set:`, JSON.stringify(effective));
        res.json({ map: effective, isDefault: Object.keys(clean).length === 0 && Object.keys(effective).length > 0 });
    } catch (err) {
        console.error('❌ PUT /api/reg-page-variants error:', err.message);
        res.status(500).json({ error: err.message || 'Internal server error' });
    }
});

// GET /api/sales-pages — the effective sales-page URL → label map, plus whether
// it's the built-in default and what the default is (for the admin editor).
app.get('/api/sales-pages', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const map = await getSalesPageMap(req.funnel);
        const isDefault = JSON.stringify(map) === JSON.stringify(SALES_PAGE_MAP_DEFAULT);
        res.json({ map, isDefault, default: SALES_PAGE_MAP_DEFAULT });
    } catch (err) {
        console.error('❌ GET /api/sales-pages error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// PUT /api/sales-pages — admin sets the sales-page URL → label map.
// Body: { map: { "<full sales-page URL>": "<label>", ... } }. Labels are free text
// (e.g. "Sales A", "Sales B", "Legacy"). Empty/omitted map clears the override
// (reverts to SALES_PAGE_MAP_DEFAULT). Recomputes on next read.
app.put('/api/sales-pages', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const raw = req.body?.map;
        const clean = {};
        if (raw && typeof raw === 'object') {
            for (const [url, label] of Object.entries(raw)) {
                const u = String(url || '').trim();
                const l = String(label || '').trim();
                if (!u) continue;
                if (!/^https?:\/\/.+/i.test(u)) return res.status(400).json({ error: `"${u}" must be a full URL (https://…)` });
                if (!l) return res.status(400).json({ error: `Label for "${u}" cannot be empty` });
                clean[u] = l;
            }
        }

        if (Object.keys(clean).length === 0) {
            await supabase.from('app_settings').delete().eq('key', 'sales_pages'); // revert to default
        } else {
            const { error } = await supabase.from('app_settings')
                .upsert({ key: 'sales_pages', value: clean, updated_at: new Date().toISOString() }, { onConflict: 'key' });
            if (error) throw error;
        }
        // Refresh the cached map + force journey/insights context to recompute.
        getCacheBucket(req.funnel).salesPageMap = undefined;
        invalidateInsightsCache(req.funnel);
        const effective = Object.keys(clean).length ? clean : { ...SALES_PAGE_MAP_DEFAULT };
        console.log(`🛒 [${req.funnel}] sales-page map set:`, JSON.stringify(effective));
        res.json({ map: effective, isDefault: Object.keys(clean).length === 0 });
    } catch (err) {
        console.error('❌ PUT /api/sales-pages error:', err.message);
        res.status(500).json({ error: err.message || 'Internal server error' });
    }
});

// Days the dashboard loads in one page (covers all history back to the 2026 backfill).
const DASHBOARD_DAYS = 400;

// GET /api/metrics — Fetch all daily metrics (with caching)
app.get('/api/metrics', dashboardLimiter, async (req, res) => {
    try {
        const funnel = resolveFunnel(req, 'analytics');
        const supabase = clientFor(funnel);
        const bucket = getCacheBucket(funnel);
        const { limit = DASHBOARD_DAYS, offset = 0, variant: variantRaw = 'all', expand } = req.query;
        const ALLOWED_VARIANTS = ['all', ...VARIANT_BUCKETS];
        const variant = ALLOWED_VARIANTS.includes(String(variantRaw)) ? String(variantRaw) : 'all';
        // expand=variants embeds per-variant (A/B/undetected) breakdowns on every
        // row so the dashboard can switch the split-test toggle CLIENT-SIDE with no
        // refetch (kills the flicker + per-toggle latency). In this mode the
        // top-level values stay the 'all' view (unchanged — canonical columns still
        // back finalized days) and a `variants` object carries each bucket from live
        // dedup. For NON-finalized days all === A+B+undetected by construction.
        const expandVariants = String(expand) === 'variants';
        const isDefaultPage = Number(limit) === DASHBOARD_DAYS && Number(offset) === 0;

        // ── Response cache (default pagination only) — the plain 'all' view and
        //    the expanded payload each get their own cache slot ──
        const now = Date.now();
        if (isDefaultPage) {
            if (expandVariants && bucket.metricsResponseExpanded && (now - bucket.metricsExpandedUpdatedAt) < cache.metricsTTL) {
                cache.hits++;
                return res.json(bucket.metricsResponseExpanded);
            }
            if (!expandVariants && variant === 'all' && bucket.metricsResponse && (now - bucket.metricsUpdatedAt) < cache.metricsTTL) {
                cache.hits++;
                return res.json(bucket.metricsResponse);
            }
        }

        // Snapshot the epoch before the Supabase fetch + dedup join so we
        // can detect a mid-flight invalidation and skip the cache write.
        const epochAtStart = bucket.invalidationEpoch;

        const { data, error, count } = await supabase
            .from('daily_metrics')
            .select('*', { count: 'exact' })
            .lte('date', dateToISO(getLADate()))  // hide future dates
            .order('date', { ascending: false })
            .range(Number(offset), Number(offset) + Number(limit) - 1);

        if (error) throw error;

        // ── Dedup counts ──────────────────────────────────────────────────
        // Plain 'all' view: skip dedup on finalized rows (canonical columns hold the
        // durable total). Variant/expanded view: needs the A/B/undetected split — read it
        // from the persisted variant_splits column for finalized days, and only dedup days
        // that lack it (today + any finalized day not yet backfilled). This is what stops
        // the ~20s full-history recompute on a cold cache.
        const forceAllDedup = variant !== 'all' || expandVariants;
        const hasStoredSplits = (r) => r.variant_splits && typeof r.variant_splits === 'object' && Object.keys(r.variant_splits).length > 0;
        const dates = (data || [])
            .filter(r => !r.finalized_at || (forceAllDedup && !hasStoredSplits(r)))
            .map(r => String(r.date).substring(0, 10));
        const dedupMap = await getDedupCounts(funnel, dates);
        // Reg-page unique visitors per variant (shumard pageviews), independent of the FB
        // fb_link_clicks total. Finalized days read the count stored at finalize; only
        // unfinalized days (today) are counted live. null = unknown (lookup failed / no data).
        const regVisits = await getRegPageVisits(funnel, (data || []).filter(r => !r.finalized_at).map(r => String(r.date).substring(0, 10)));

        const PURCHASE_SUB = purchaseSubCols(funnel);
        const DEDUP_COLS = new Set([
            ...eventCols(funnel),
            ...PURCHASE_SUB,
            ...milestoneCols(funnel),
        ]);

        // Convert to frontend format (MM/DD/YYYY)
        const formatted = (data || []).map(row => {
            const dateStr = String(row.date).substring(0, 10);
            const mmddyyyy = dateStr.replace(/(\d{4})-(\d{2})-(\d{2})/, '$2/$3/$1');
            const deduped = dedupMap[dateStr] || {};
            const hasDedup = Object.keys(deduped).length > 0;
            const rv = regVisits?.[dateStr] || null; // live reg-page visitors (unfinalized days); missing = lookup failed → "—"
            const ov = row.overrides || {};
            const isFinalized = !!row.finalized_at;
            const splits = (row.variant_splits && typeof row.variant_splits === 'object') ? row.variant_splits : null;
            // Resolve one event field for a given variant bucket.
            //   - 'all' view: admin override wins; finalized days use the canonical
            //     column (durable — survives event pruning); otherwise live dedup.
            //   - A/B/undetected: finalized days use the persisted variant_splits column
            //     (no dedup); otherwise live dedup. Canonical columns are variant-blind.
            // Once dedup has run for a date, a missing key means 0 events — never
            // fall through to the raw column (which can be briefly ahead of dedup).
            const pickV = (field, vnt) => {
                if (vnt === 'all') {
                    if (ov[field] !== undefined) return ov[field];
                    if (isFinalized && DEDUP_COLS.has(field)) return Number(row[field]) || 0;
                } else if (isFinalized && splits && DEDUP_COLS.has(field)) {
                    return (splits[field] && splits[field][vnt]) || 0;
                }
                const dd = deduped[field];
                if (dd !== undefined) return dd[vnt] ?? 0;
                if (hasDedup && DEDUP_COLS.has(field)) return 0;
                if (vnt !== 'all' && DEDUP_COLS.has(field)) return 0;
                return row[field];
            };
            // Build the per-bucket event-count fields incl. derived purchase totals.
            const buildVals = (vnt) => {
                const o = {
                    ...Object.fromEntries(eventCols(funnel).map(c => [c, pickV(c, vnt)])),
                    ...Object.fromEntries(PURCHASE_SUB.map(c => [c, pickV(c, vnt)])),
                    ...Object.fromEntries(milestoneCols(funnel).map(c => [c, pickV(c, vnt)])),
                };
                const tp = PURCHASE_SUB.reduce((s, k) => s + (o[k] || 0), 0);
                o.total_purchases = tp;
                o.purchases = tp; // alias for backward-compat custom formulas
                // unique tracked reg-page visitors; null = unknown, shown as "—"
                if (isFinalized) {
                    const st = row.reg_page_visits;
                    o.reg_page_visits = st == null ? null : vnt === 'all' ? Number(st) : (splits?.reg_page_visits?.[vnt] ?? null);
                } else {
                    o.reg_page_visits = rv ? (rv[vnt] || 0) : null;
                }
                // Ad spend per variant exists only where campaigns are mapped to variants
                // (campaign_variants setting); null = not split that day, shown "—".
                if (vnt !== 'all') for (const k of FB_SPLIT_KEYS) o[k] = splits?.[k]?.[vnt] ?? null;
                return o;
            };
            // Non-expanded: top level reflects the requested `variant` (default 'all').
            // Expanded: top level is 'all' and we attach the per-variant breakdown.
            const topVariant = expandVariants ? 'all' : variant;
            const out = {
                date: mmddyyyy,
                day: row.day_of_week,
                // fb_spend & fb_link_clicks have no A/B dimension — always the day total.
                fb_spend: ov.fb_spend !== undefined ? ov.fb_spend : Number(row.fb_spend),
                fb_link_clicks: ov.fb_link_clicks !== undefined ? ov.fb_link_clicks : Number(row.fb_link_clicks || 0),
                ...buildVals(topVariant),
                created_at: row.created_at,
                updated_at: row.updated_at,
            };
            if (expandVariants) {
                out.variants = Object.fromEntries(VARIANT_BUCKETS.map(v => [v, buildVals(v)]));
            }
            return out;
        });

        const response = { data: formatted, total: count };

        // ── Store in response cache (default pagination only) ────────────
        // Skip the write if an invalidation ran mid-flight — the response
        // we just built reflects pre-invalidation Supabase state and would
        // mask the new data for up to metricsTTL.
        if (isDefaultPage && bucket.invalidationEpoch === epochAtStart) {
            if (expandVariants) {
                bucket.metricsResponseExpanded = response;
                bucket.metricsExpandedUpdatedAt = now;
            } else if (variant === 'all') {
                bucket.metricsResponse = response;
                bucket.metricsUpdatedAt = now;
            }
        } else if (isDefaultPage) {
            console.log(`⚠️  Cache[${funnel}]: skipped metrics response write — invalidation occurred mid-fetch (epoch ${epochAtStart} → ${bucket.invalidationEpoch})`);
        }

        res.json(response);

    } catch (err) {
        console.error('❌ GET /api/metrics error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// PUT /api/metrics/:date — Update a specific day (from dashboard edit)
// Saves edited values into the 'overrides' column so they permanently take precedence
app.put('/api/metrics/:date', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const dateInput = parseDateInput(req.params.date);
        if (!dateInput) return res.status(400).json({ error: 'Invalid date' });

        const isoDate = dateToISO(dateInput);
        const body = req.body;

        // Only write to overrides — raw columns stay as the automated data source.
        // This prevents overrides from drifting separately from raw columns (#6).
        const OVERRIDE_FIELDS = ['fb_spend', 'fb_link_clicks', ...eventCols(req.funnel), 'purchases', ...purchaseSubCols(req.funnel), ...milestoneCols(req.funnel)];
        const newOverrides = {};
        for (const f of OVERRIDE_FIELDS) {
            if (body[f] !== undefined) {
                newOverrides[f] = (f === 'fb_spend') ? parseFloat(body[f]) || 0 : parseInt(body[f]) || 0;
            }
        }

        // Merge with existing overrides (don't wipe out other fields)
        const { data: existing } = await supabase.from('daily_metrics').select('overrides').eq('date', isoDate).single();
        const mergedOverrides = { ...(existing?.overrides || {}), ...newOverrides };

        const { data, error } = await supabase
            .from('daily_metrics')
            .update({ overrides: mergedOverrides })
            .eq('date', isoDate)
            .select()
            .single();

        if (error) throw error;
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        res.json({ success: true, data });

    } catch (err) {
        console.error('❌ PUT /api/metrics error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// DELETE /api/metrics/:date
app.delete('/api/metrics/:date', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const dateInput = parseDateInput(req.params.date);
        if (!dateInput) return res.status(400).json({ error: 'Invalid date' });

        const isoDate = dateToISO(dateInput);
        const { error } = await supabase
            .from('daily_metrics')
            .delete()
            .eq('date', isoDate);

        if (error) throw error;
        invalidateDedupForDate(req.funnel, isoDate);
        invalidateInsightsCache(req.funnel);
        res.json({ success: true, deleted: dateInput });

    } catch (err) {
        console.error('❌ DELETE /api/metrics error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});


// =============================================================================
// CUSTOM METRICS ENDPOINTS
// =============================================================================

// GET /api/custom-metrics
app.get('/api/custom-metrics', dashboardLimiter, async (req, res) => {
    try {
        const supabase = clientFor(resolveFunnel(req, 'analytics'));
        const { data, error } = await supabase
            .from('custom_metrics')
            .select('*')
            .order('sort_order', { ascending: true });

        if (error) throw error;
        res.json({ data: data || [] });

    } catch (err) {
        res.status(500).json({ error: 'Internal server error' });
    }
});

// POST /api/custom-metrics
app.post('/api/custom-metrics', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { name, formula, format = 'number' } = req.body;
        if (!name || !formula) {
            return res.status(400).json({ error: 'name and formula required' });
        }

        const { data, error } = await supabase
            .from('custom_metrics')
            .insert({ name, formula, format })
            .select()
            .single();

        if (error) throw error;
        res.json({ success: true, data });

    } catch (err) {
        res.status(500).json({ error: 'Internal server error' });
    }
});

// PUT /api/custom-metrics/:id
app.put('/api/custom-metrics/:id', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { name, formula, format } = req.body;
        const updates = {};
        if (name) updates.name = name;
        if (formula) updates.formula = formula;
        if (format) updates.format = format;

        const { data, error } = await supabase
            .from('custom_metrics')
            .update(updates)
            .eq('id', req.params.id)
            .select()
            .single();

        if (error) throw error;
        res.json({ success: true, data });

    } catch (err) {
        res.status(500).json({ error: 'Internal server error' });
    }
});

// DELETE /api/custom-metrics/:id
app.delete('/api/custom-metrics/:id', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { error } = await supabase
            .from('custom_metrics')
            .delete()
            .eq('id', req.params.id);

        if (error) throw error;
        res.json({ success: true });

    } catch (err) {
        res.status(500).json({ error: 'Internal server error' });
    }
});


// =============================================================================
// EVENTS LOG
// =============================================================================

// Activity Log endpoint. Named "activity" rather than the "events" keyword that
// ad/content blockers (EasyPrivacy etc.) filter — that keyword broke this in
// blocker-enabled browsers (e.g. Arc). Reads per-person rows from the events table.
app.get('/api/activity', dashboardLimiter, async (req, res) => {
    try {
        const supabase = clientFor(resolveFunnel(req, 'analytics'));
        const { limit = 100, offset = 0, type } = req.query;
        let query = supabase
            .from('events')
            .select('*')
            .order('event_time', { ascending: false })
            .range(Number(offset), Number(offset) + Number(limit) - 1);

        if (type) query = query.eq('event_type', type);

        const { data, error } = await query;
        if (error) throw error;
        res.json({ data: data || [] });

    } catch (err) {
        console.error('❌ GET /api/activity error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// =============================================================================
// WEBHOOK LOG (for debugging)
// =============================================================================

app.get('/api/webhook-log', dashboardLimiter, async (req, res) => {
    try {
        const supabase = clientFor(resolveFunnel(req, 'analytics'));
        const { limit = 50 } = req.query;
        const { data, error } = await supabase
            .from('webhook_log')
            .select('*')
            .order('created_at', { ascending: false })
            .limit(Number(limit));

        if (error) throw error;
        res.json({ data: data || [] });

    } catch (err) {
        res.status(500).json({ error: 'Internal server error' });
    }
});


// =============================================================================
// CACHE MANAGEMENT
// =============================================================================

// POST /api/cache/clear — Authenticated: flush this funnel's caches (use after direct DB edits)
app.post('/api/cache/clear', requireAuth, async (req, res) => {
    const bucket = getCacheBucket(req.funnel);
    const daysBefore = Object.keys(bucket.dedupCounts).length;
    bucket.dedupCounts = {};
    bucket.dedupTimestamps = {};
    bucket.stitchAliases = undefined;   // identity-graph maps too — "clear" means
    bucket.trackingPhones = undefined;  // recompute everything (next request rebuilds)
    invalidateMetricsCache(req.funnel);
    invalidateInsightsCache(req.funnel);
    console.log(`🧹 Cache[${req.funnel}]: full clear by ${req.user.email} (${daysBefore} days flushed)`);
    res.json({ success: true, message: `Cache cleared (${daysBefore} days flushed)` });
});

// POST /api/admin/reset-link — Admin: generate a single-use password-reset link
// for a dashboard user, to hand to them directly (text/Slack). Bypasses email
// delivery entirely — the project has no custom SMTP, and Supabase's built-in
// mailer only reaches Supabase-org members. The link opens the app's
// set-a-new-password screen. Single-use, ~1h expiry.
app.post('/api/admin/reset-link', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const email = String(req.body?.email || '').trim().toLowerCase();
        if (!email || !email.includes('@')) return res.status(400).json({ error: 'A valid email is required' });
        const r = await fetch(`${SUPABASE_URL}/auth/v1/admin/generate_link`, {
            method: 'POST',
            headers: { apikey: SUPABASE_SERVICE_KEY, Authorization: `Bearer ${SUPABASE_SERVICE_KEY}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({ type: 'recovery', email }),
        });
        const body = await r.json().catch(() => ({}));
        if (!r.ok || !body.action_link) {
            const msg = body.msg || body.error_description || body.message || 'Could not generate a link';
            return res.status(r.status === 404 ? 404 : 502).json({ error: /not found/i.test(msg) ? `No dashboard user with the email ${email}` : msg });
        }
        console.log(`🔑 Admin ${req.user.email} generated a password-reset link for ${email}`);
        return res.json({ email, link: body.action_link });
    } catch (err) {
        console.error('❌ POST /api/admin/reset-link error:', err.message);
        res.status(500).json({ error: err.message });
    }
});

// ─── Admin: funnel access management ─────────────────────────────────────────
// Access = row in public.user_funnel_access (shows the funnel in the user's
// workspace switcher); role = row in <schema>.user_roles (viewer by default,
// admin unlocks editing/worker). Invite creates the auth user, emails them a
// Supabase invite link (create-password screen), and grants access.

async function listAuthUsers() {
    const users = [];
    for (let page = 1; page <= 5; page++) {
        const r = await fetch(`${SUPABASE_URL}/auth/v1/admin/users?page=${page}&per_page=100`, {
            headers: { apikey: SUPABASE_SERVICE_KEY, Authorization: `Bearer ${SUPABASE_SERVICE_KEY}` },
        });
        const body = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error(body.msg || body.message || `auth admin HTTP ${r.status}`);
        const batch = body.users || [];
        users.push(...batch);
        if (batch.length < 100) break;
    }
    return users;
}

// GET /api/admin/funnel-users — every dashboard user + access/role for req.funnel.
app.get('/api/admin/funnel-users', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const [users, accessRows, roleRows] = await Promise.all([
            listAuthUsers(),
            supabasePublic.from('user_funnel_access').select('user_id').eq('funnel', funnel).then(r => r.data || []),
            clientFor(funnel).from('user_roles').select('user_id, role').then(r => r.data || []),
        ]);
        const access = new Set(accessRows.map(r => r.user_id));
        const roles = Object.fromEntries(roleRows.map(r => [r.user_id, r.role]));
        res.json({
            funnel,
            users: users.filter(u => u.email).map(u => ({
                id: u.id,
                email: u.email,
                has_access: access.has(u.id),
                role: roles[u.id] || 'viewer',
                is_you: u.id === req.user.id,
            })).sort((a, b) => (b.has_access - a.has_access) || a.email.localeCompare(b.email)),
        });
    } catch (err) {
        console.error('❌ GET /api/admin/funnel-users error:', err.message);
        res.status(500).json({ error: err.message });
    }
});

// POST /api/admin/funnel-users — grant/revoke access + set role for req.funnel.
// Body: { user_id, access: bool, role?: 'viewer'|'admin' }
app.post('/api/admin/funnel-users', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const { user_id, access, role = 'viewer' } = req.body || {};
        if (!user_id || !/^[0-9a-f-]{36}$/.test(String(user_id))) return res.status(400).json({ error: 'user_id required' });
        if (!['viewer', 'admin'].includes(role)) return res.status(400).json({ error: 'role must be viewer or admin' });
        if (user_id === req.user.id && access === false) {
            return res.status(400).json({ error: "You can't remove your own access to the funnel you're managing" });
        }
        if (access) {
            const { error: aErr } = await supabasePublic.from('user_funnel_access')
                .upsert({ user_id, funnel }, { onConflict: 'user_id,funnel' });
            if (aErr) throw aErr;
            const { error: rErr } = await clientFor(funnel).from('user_roles')
                .upsert({ user_id, role }, { onConflict: 'user_id' });
            if (rErr) throw rErr;
        } else {
            await supabasePublic.from('user_funnel_access').delete().eq('user_id', user_id).eq('funnel', funnel);
            await clientFor(funnel).from('user_roles').delete().eq('user_id', user_id);
        }
        console.log(`👥 Funnel access [${funnel}]: ${req.user.email} set user ${user_id} → access:${!!access} role:${role}`);
        res.json({ ok: true });
    } catch (err) {
        console.error('❌ POST /api/admin/funnel-users error:', err.message);
        res.status(500).json({ error: err.message });
    }
});

// POST /api/admin/invite-user — invite by email. New address: Supabase creates
// the auth user and emails them an invite link (opens the in-app create-password
// screen). Pending invitee (never accepted): the invite email is re-sent. Existing
// confirmed account: access is granted, no email (they sign in as usual). Access to
// req.funnel is granted in every case. A fallback set-password link is returned
// ONLY if the invite email could not be sent — minting one otherwise would
// invalidate the token in the email.
// Body: { email, role?: 'viewer'|'admin' }
app.post('/api/admin/invite-user', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const email = String(req.body?.email || '').trim().toLowerCase();
        const role = ['viewer', 'admin'].includes(req.body?.role) ? req.body.role : 'viewer';
        if (!email || !email.includes('@')) return res.status(400).json({ error: 'A valid email is required' });
        // Where the emailed link lands (must be in Supabase Auth's redirect allow-list).
        const redirectTo = (req.get('origin') || `${req.protocol}://${req.get('host')}`).replace(/\/+$/, '');

        let userId = null;
        let existed = false;
        let emailSent = false;
        let emailError = null;
        const { data: inv, error: invErr } = await supabasePublic.auth.admin.inviteUserByEmail(email, { redirectTo });
        if (!invErr && inv?.user?.id) {
            userId = inv.user.id;
            emailSent = true;
        } else if (/already.*(registered|exists)/i.test(invErr?.message || '')) {
            existed = true;
            userId = (await listAuthUsers()).find(u => u.email?.toLowerCase() === email)?.id || null;
        } else {
            emailError = invErr?.message || 'Could not send the invite';
            // GoTrue may have created the user before the send failed — find them so access is still granted.
            userId = (await listAuthUsers()).find(u => u.email?.toLowerCase() === email)?.id || null;
        }
        if (!userId) return res.status(502).json({ error: emailError || 'Could not create the user' });

        const { error: aErr } = await supabasePublic.from('user_funnel_access')
            .upsert({ user_id: userId, funnel }, { onConflict: 'user_id,funnel' });
        if (aErr) throw aErr;
        const { error: rErr } = await clientFor(funnel).from('user_roles')
            .upsert({ user_id: userId, role }, { onConflict: 'user_id' });
        if (rErr) throw rErr;

        let link = null;
        if (!existed && !emailSent) {
            const lr = await fetch(`${SUPABASE_URL}/auth/v1/admin/generate_link`, {
                method: 'POST',
                headers: { apikey: SUPABASE_SERVICE_KEY, Authorization: `Bearer ${SUPABASE_SERVICE_KEY}`, 'Content-Type': 'application/json' },
                body: JSON.stringify({ type: 'recovery', email }),
            });
            const lb = await lr.json().catch(() => ({}));
            link = lb.action_link || null;
        }
        console.log(`👥 Invite [${funnel}]: ${req.user.email} invited ${email} (${role}${existed ? ', existing account' : emailSent ? ', invite email sent' : ', email NOT sent: ' + emailError})`);
        res.json({
            ok: true,
            email,
            user_id: userId,
            existed,
            role,
            email_sent: emailSent,
            email_error: emailError,
            link,
            note: existed
                ? 'Already has a dashboard account — access granted, no email sent. They sign in with their usual password (or “Forgot password?” on the login page).'
                : emailSent
                    ? 'Invite email sent — it opens the create-your-password screen. Didn’t arrive? Click “Send invite” again to re-send it.'
                    : `Access granted but the invite email could not be sent (${emailError || 'unknown error'}). Hand them the link below instead.`,
        });
    } catch (err) {
        console.error('❌ POST /api/admin/invite-user error:', err.message);
        res.status(500).json({ error: err.message });
    }
});

// ─── Admin: funnel + purchase-column provisioning ────────────────────────────
// Creates a complete funnel schema from db/funnel_template.sql (statement-per-
// call through the ai_run_sql_write RPC), adds the chosen purchase columns,
// registers the funnel, exposes the schema to PostgREST, grants the creator
// admin, and mints a webhook API key. Column additions to existing funnels
// reuse the same machinery.

const SCHEMA_NAME_RE = /^[a-z][a-z0-9_]{1,20}$/;
const RESERVED_SCHEMAS = new Set(['public', 'native', 'auth', 'storage', 'extensions', 'graphql', 'graphql_public', 'realtime', 'vault', 'pgbouncer', 'supabase_functions', 'net', 'pgsodium', 'pg_catalog', 'information_schema']);

async function runProvisionSQL(stmt) {
    const { data, error } = await supabasePublic.rpc('ai_run_sql_write', { query: stmt });
    if (error) throw new Error(error.message);
    if (data && data.error) throw new Error(`${data.error} — in: ${stmt.replace(/\s+/g, ' ').slice(0, 90)}…`);
    return data;
}

const slugifyColumn = (label) => ('purchases_' + String(label).toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '')).slice(0, 34);
const sqlLit = (s) => `'${String(s).replace(/'/g, "''")}'`;

// PostgREST only serves schemas listed in the project's "Exposed schemas".
// Supabase does not allow setting that via SQL (permission denied on the
// authenticator role), so: automate through the Management API when
// SUPABASE_ACCESS_TOKEN is configured, otherwise surface a one-step manual
// instruction and let the probe below confirm once it's done.
async function exposeSchemaToPostgREST(schemaName) {
    const token = process.env.SUPABASE_ACCESS_TOKEN;
    if (!token) return { automated: false };
    try {
        const ref = new URL(SUPABASE_URL).hostname.split('.')[0];
        const get = await fetch(`https://api.supabase.com/v1/projects/${ref}/postgrest`, { headers: { Authorization: `Bearer ${token}` } });
        const cfg = await get.json().catch(() => ({}));
        if (!get.ok) throw new Error(cfg.message || `HTTP ${get.status}`);
        const schemas = String(cfg.db_schema || 'public').split(',').map(s => s.trim()).filter(Boolean);
        if (!schemas.includes(schemaName)) {
            schemas.push(schemaName);
            const patch = await fetch(`https://api.supabase.com/v1/projects/${ref}/postgrest`, {
                method: 'PATCH',
                headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
                body: JSON.stringify({ db_schema: schemas.join(', ') }),
            });
            if (!patch.ok) throw new Error((await patch.json().catch(() => ({}))).message || `HTTP ${patch.status}`);
        }
        return { automated: true };
    } catch (e) {
        console.warn('⚠️ PostgREST exposure via Management API failed:', e.message);
        return { automated: false, error: e.message };
    }
}

async function schemaReachable(schemaName) {
    try {
        const { error } = await clientForSchema(schemaName).from('daily_metrics').select('id').limit(1);
        return !error;
    } catch { return false; }
}

async function validateFbAccount(accountId) {
    if (!process.env.FB_ACCESS_TOKEN) return { ok: false, error: 'FB_ACCESS_TOKEN not configured on the server' };
    const id = String(accountId).trim();
    if (!/^act_\d{5,20}$/.test(id)) return { ok: false, error: 'Ad account id must look like act_1234567890' };
    try {
        const r = await fetch(`https://graph.facebook.com/${process.env.FB_API_VERSION || 'v23.0'}/${id}?fields=name,account_status&access_token=${process.env.FB_ACCESS_TOKEN}`);
        const j = await r.json().catch(() => ({}));
        if (j.error) return { ok: false, error: `Meta: ${j.error.message}` };
        return { ok: true, id, name: j.name, status: j.account_status };
    } catch (e) {
        return { ok: false, error: e.message };
    }
}

const sqlTextArray = (arr) => arr?.length ? `ARRAY[${arr.map(sqlLit).join(', ')}]::text[]` : 'NULL';

// Campaign scope input → validated ids. Accepts an array or a comma/space/
// newline-separated string. Each id must be a campaign in `acct` (checked
// against Meta) and not already claimed by another funnel (double counting).
// Returns { ids, campaigns: [{id, name, status}] } or { error }.
async function checkFunnelCampaigns(funnelKey, acct, raw) {
    const list = Array.isArray(raw) ? raw : String(raw ?? '').split(/[\s,]+/);
    const ids = [...new Set(list.map(x => String(x).trim()).filter(Boolean))];
    if (!ids.length) return { ids: [], campaigns: [] };
    if (!acct) return { error: 'Link a Facebook ad account before scoping to campaigns' };
    const bad = ids.find(id => !/^\d{6,25}$/.test(id));
    if (bad) return { error: `"${bad}" is not a campaign id (digits only, e.g. 120254030010970725)` };
    for (const [k, f] of funnelConfig.funnels) {
        const clash = k !== funnelKey && (f.fb_campaign_ids || []).find(id => ids.includes(id));
        if (clash) return { error: `Campaign ${clash} is already assigned to "${f.label || k}" — a campaign can only count toward one funnel` };
    }
    const campaigns = [];
    for (const id of ids) {
        try {
            const r = await fetch(`https://graph.facebook.com/${process.env.FB_API_VERSION || 'v23.0'}/${id}?fields=name,account_id,effective_status&access_token=${process.env.FB_ACCESS_TOKEN}`);
            const j = await r.json().catch(() => ({}));
            if (j.error) return { error: `Campaign ${id}: ${j.error.message}` };
            if (`act_${j.account_id}` !== acct) return { error: `Campaign ${id} ("${j.name}") belongs to act_${j.account_id}, not ${acct}` };
            campaigns.push({ id, name: j.name, status: j.effective_status });
        } catch (e) {
            return { error: `Campaign ${id}: ${e.message}` };
        }
    }
    return { ids, campaigns };
}

// GET /api/admin/fb-account?id=act_X — validate an ad account against the
// system-user token and return its name (used live in the New Funnel modal).
app.get('/api/admin/fb-account', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    res.json(await validateFbAccount(req.query.id || ''));
});

// POST /api/admin/funnels — provision a complete new funnel.
// Body: { key, label, fb_ad_account_id?, sources: [{ source_label, display_label? }] }
app.post('/api/admin/funnels', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    const { key: rawKey, label, fb_ad_account_id, fb_campaign_ids: rawCampaigns, split_test: rawSplit, sources: rawSources, events: rawEvents, webinar_milestones: rawMilestones, milestones: rawMilestoneList } = req.body || {};
    const key = String(rawKey || '').trim().toLowerCase();
    try {
        await refreshFunnelConfig(true);
        if (!SCHEMA_NAME_RE.test(key)) return res.status(400).json({ error: 'Funnel key must be 2-21 chars: lowercase letters, digits, underscores, starting with a letter' });
        if (RESERVED_SCHEMAS.has(key) || funnelExists(key)) return res.status(400).json({ error: `Funnel key "${key}" is taken or reserved` });
        if (!label || !String(label).trim()) return res.status(400).json({ error: 'A display label is required' });
        const sourcesIn = Array.isArray(rawSources) ? rawSources : [];
        if (sourcesIn.length === 0) return res.status(400).json({ error: 'Pick at least one purchase source' });
        const seen = new Set();
        const sources = [];
        for (const s of sourcesIn) {
            const srcLabel = String(s.source_label || '').trim();
            if (!srcLabel || srcLabel.length > 40) return res.status(400).json({ error: `Bad source label: "${srcLabel}"` });
            const known = purchaseSources('analytics').find(m => m.source_label === srcLabel);
            const column = known ? known.column_name : slugifyColumn(srcLabel);
            if (!/^purchases_[a-z0-9_]{1,24}$/.test(column)) return res.status(400).json({ error: `Cannot derive a column name from "${srcLabel}"` });
            if (seen.has(column)) continue;
            seen.add(column);
            sources.push({ column_name: column, source_label: srcLabel, display_label: String(s.display_label || '').trim() || (known ? known.display_label : srcLabel) });
        }

        // Event columns: default = the standard webinar stages; custom funnels
        // define their own (e.g. eboov's stages). Column name = the webhook
        // `field` value = the events.event_type.
        const RESERVED_COLS = new Set(['id', 'date', 'day_of_week', 'fb_spend', 'fb_link_clicks', 'purchases', 'overrides', 'variant_splits', 'finalized_at', 'created_at', 'updated_at', 'total_purchases', 'stayeduntil', 'watched', 'stayed_45', 'stayed_60', 'stayed_80', 'reg_page_visits', 'day', 'email', 'name', 'phone']);
        const eventsIn = (Array.isArray(rawEvents) && rawEvents.length) ? rawEvents : FALLBACK_EVENTS.map(e => ({ event_type: e.column_name, display_label: e.display_label }));
        const seenEv = new Set();
        const events = [];
        for (const e of eventsIn) {
            const evName = String(e.event_type || e.column_name || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '');
            if (!/^[a-z][a-z0-9_]{1,28}$/.test(evName)) return res.status(400).json({ error: `Bad event name: "${e.event_type || e.column_name}" (2-29 chars, lowercase letters/digits/underscores)` });
            if (RESERVED_COLS.has(evName) || evName.startsWith('purchases_') || MILESTONE_COL_RE.test(evName)) return res.status(400).json({ error: `Event name "${evName}" is reserved` });
            if (seenEv.has(evName)) continue;
            seenEv.add(evName);
            events.push({ column_name: evName, display_label: String(e.display_label || '').trim() || evName });
        }
        if (!events.length) return res.status(400).json({ error: 'Define at least one event' });
        // Milestones: an explicit list ({unit:'min'|'pct', value}) wins; the legacy
        // boolean means the 45/60/80-minute preset.
        const legacyOn = rawMilestones !== undefined ? !!rawMilestones : !Array.isArray(rawEvents) || rawEvents.length === 0;
        const parsedMilestones = parseMilestones(rawMilestoneList !== undefined ? rawMilestoneList
            : legacyOn ? LEGACY_MINUTE_MILESTONES.map(value => ({ unit: 'min', value })) : []);
        if (parsedMilestones.error) return res.status(400).json({ error: parsedMilestones.error });
        const milestoneList = parsedMilestones.list;
        const milestones = milestoneList.length > 0;

        let fb = null;
        if (fb_ad_account_id) {
            fb = await validateFbAccount(fb_ad_account_id);
            if (!fb.ok) return res.status(400).json({ error: `Facebook ad account rejected: ${fb.error}` });
        }
        const camp = await checkFunnelCampaigns(key, fb?.id || null, rawCampaigns);
        if (camp.error) return res.status(400).json({ error: camp.error });

        // Schema must not pre-exist (a half-provisioned schema from a failed run
        // is cleaned up below, so a retry starts fresh).
        const { data: existing } = await supabasePublic.rpc('ai_run_sql', { query: `SELECT 1 AS x FROM information_schema.schemata WHERE schema_name = ${sqlLit(key)}` });
        if (Array.isArray(existing) && existing.length) return res.status(400).json({ error: `Schema "${key}" already exists in the database` });

        const template = readFileSync(path.join(__dirname, 'db', 'funnel_template.sql'), 'utf8');
        const statements = template.split(/^-- @statement$/m).map(s => s.replace(/^--.*$/gm, '').trim()).filter(Boolean)
            .map(s => s.replaceAll('{{schema}}', key));

        console.log(`🏗️  Provisioning funnel "${key}" (${statements.length} statements) by ${req.user.email}`);
        try {
            for (const stmt of statements) await runProvisionSQL(stmt);
            // Event columns + config per selection
            for (let i = 0; i < events.length; i++) {
                const e = events[i];
                await runProvisionSQL(`ALTER TABLE ${key}.daily_metrics ADD COLUMN IF NOT EXISTS ${e.column_name} INTEGER NOT NULL DEFAULT 0`);
                await runProvisionSQL(`INSERT INTO ${key}.event_types (column_name, display_label, sort_order) VALUES (${sqlLit(e.column_name)}, ${sqlLit(e.display_label)}, ${(i + 1) * 10}) ON CONFLICT (column_name) DO NOTHING`);
            }
            for (const c of milestoneList.map(milestoneColumn)) {
                await runProvisionSQL(`ALTER TABLE ${key}.daily_metrics ADD COLUMN IF NOT EXISTS ${c} INTEGER NOT NULL DEFAULT 0`);
            }
            // Purchase columns + source config per selection
            for (let i = 0; i < sources.length; i++) {
                const s = sources[i];
                await runProvisionSQL(`ALTER TABLE ${key}.daily_metrics ADD COLUMN IF NOT EXISTS ${s.column_name} INTEGER NOT NULL DEFAULT 0`);
                await runProvisionSQL(`INSERT INTO ${key}.purchase_sources (column_name, source_label, display_label, sort_order) VALUES (${sqlLit(s.column_name)}, ${sqlLit(s.source_label)}, ${sqlLit(s.display_label)}, ${(i + 1) * 10}) ON CONFLICT (column_name) DO NOTHING`);
            }
            // Default lens with the chosen columns
            const lensMetrics = ['fb_spend', 'fb_link_clicks', ...events.map(e => e.column_name), ...sources.map(s => s.column_name), ...milestoneList.map(milestoneColumn), 'total_purchases'];
            await runProvisionSQL(`INSERT INTO ${key}.dashboard_lenses (id, name, metrics, sort_order) VALUES ('default-all', 'All Metrics', ${sqlLit(JSON.stringify(lensMetrics))}::jsonb, 0)`);
            // Registry row + creator access/admin
            await runProvisionSQL(`INSERT INTO public.funnels (key, schema_name, label, fb_ad_account_id, fb_campaign_ids, split_test, created_by, webinar_milestones, milestones) VALUES (${sqlLit(key)}, ${sqlLit(key)}, ${sqlLit(String(label).trim())}, ${fb ? sqlLit(fb.id) : 'NULL'}, ${sqlTextArray(camp.ids)}, ${!!rawSplit}, ${sqlLit(req.user.id)}, ${milestones}, ${sqlLit(JSON.stringify(milestoneList))}::jsonb)`);
            await runProvisionSQL(`INSERT INTO public.user_funnel_access (user_id, funnel) VALUES (${sqlLit(req.user.id)}, ${sqlLit(key)}) ON CONFLICT DO NOTHING`);
            await runProvisionSQL(`INSERT INTO ${key}.user_roles (user_id, role) VALUES (${sqlLit(req.user.id)}, 'admin') ON CONFLICT (user_id) DO UPDATE SET role = 'admin'`);
        } catch (provisionErr) {
            console.error(`❌ Provisioning "${key}" failed, cleaning up:`, provisionErr.message);
            try {
                await runProvisionSQL(`DROP SCHEMA IF EXISTS ${key} CASCADE`);
                await runProvisionSQL(`DELETE FROM public.user_funnel_access WHERE funnel = ${sqlLit(key)}`);
                await runProvisionSQL(`DELETE FROM public.funnels WHERE key = ${sqlLit(key)}`);
            } catch (cleanupErr) {
                console.error('⚠️ Cleanup after failed provisioning also failed:', cleanupErr.message);
            }
            throw provisionErr;
        }

        // Webhook API key (shown once)
        const plaintextKey = `wh_${key}_${crypto.randomBytes(24).toString('hex')}`;
        const keyHash = crypto.createHash('sha256').update(plaintextKey).digest('hex');
        await supabasePublic.from('api_keys').insert({ key_hash: keyHash, label: `${key} webhooks (provisioned)`, funnel: key, is_active: true });

        const exposure = await exposeSchemaToPostgREST(key);
        let reachable = await schemaReachable(key);
        if (exposure.automated && !reachable) {
            await new Promise(r => setTimeout(r, 4000)); // PostgREST restart after config change
            reachable = await schemaReachable(key);
        }

        await refreshFunnelConfig(true);
        console.log(`✅ Funnel "${key}" provisioned (${sources.length} sources${fb ? `, FB ${fb.id}` : ''}, reachable: ${reachable})`);
        return res.json({
            ok: true,
            funnel: key,
            label: String(label).trim(),
            fb_ad_account: fb ? { id: fb.id, name: fb.name } : null,
            fb_campaigns: camp.campaigns,
            events,
            webinar_milestones: milestones,
            milestones: milestoneList,
            split_test: !!rawSplit,
            columns: sources,
            webhook_api_key: plaintextKey,
            postgrest_exposed: reachable,
            ...(reachable ? {} : {
                manual_step: `Supabase Dashboard → Project Settings → Data API → "Exposed schemas" → add "${key}" → Save. The funnel's dashboard activates the moment it's saved (everything else is already provisioned).`,
            }),
            note: 'Save the webhook API key now — it is shown only once. Send events with X-API-Key and this funnel is written automatically.',
        });
    } catch (err) {
        console.error('❌ POST /api/admin/funnels error:', err.message);
        return res.status(500).json({ error: err.message });
    }
});

// Funnels whose FB numbers depend on `acct` (they share it, so one funnel's
// campaign scope changes what the others count).
const funnelsOnAccount = (acct) => acct ? [...funnelConfig.funnels.values()].filter(f => f.fb_ad_account_id === acct).map(f => f.key) : [];

// GET /api/admin/funnel — the CURRENT funnel's editable settings, plus the
// campaigns other funnels on the same ad account have claimed.
app.get('/api/admin/funnel', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    await refreshFunnelConfig(true);
    const f = funnelConfig.funnels.get(req.funnel);
    if (!f) return res.status(404).json({ error: 'Funnel not found' });
    const shared = funnelsOnAccount(f.fb_ad_account_id).filter(k => k !== f.key).map(k => {
        const o = funnelConfig.funnels.get(k);
        return { key: k, label: o.label, fb_campaign_ids: o.fb_campaign_ids || [] };
    });
    res.json({ key: f.key, label: f.label, fb_ad_account_id: f.fb_ad_account_id || null, fb_campaign_ids: f.fb_campaign_ids || [], split_test: !!f.split_test, shared_with: shared });
});

// PATCH /api/admin/funnel — edit the CURRENT funnel's label, ad account and
// campaign scope, and split-test switch. Body: { label?, fb_ad_account_id?: string|null, fb_campaign_ids?: [ids]|string, split_test?: bool }
// Changes apply to syncs from now on; use /api/admin/funnel/resync for past days.
app.patch('/api/admin/funnel', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        await refreshFunnelConfig(true);
        const f = funnelConfig.funnels.get(req.funnel);
        if (!f) return res.status(404).json({ error: 'Funnel not found' });
        const body = req.body || {};
        const label = body.label !== undefined ? String(body.label).trim() : f.label;
        if (!label) return res.status(400).json({ error: 'A display label is required' });
        let acct = f.fb_ad_account_id || null;
        let fbName = null;
        if (body.fb_ad_account_id !== undefined) {
            acct = String(body.fb_ad_account_id || '').trim() || null;
            if (acct) {
                const fb = await validateFbAccount(acct);
                if (!fb.ok) return res.status(400).json({ error: `Facebook ad account rejected: ${fb.error}` });
                acct = fb.id; fbName = fb.name;
            }
        }
        const camp = await checkFunnelCampaigns(f.key, acct, body.fb_campaign_ids !== undefined ? body.fb_campaign_ids : (acct === f.fb_ad_account_id ? f.fb_campaign_ids : []));
        if (camp.error) return res.status(400).json({ error: camp.error });

        const splitTest = body.split_test !== undefined ? !!body.split_test : !!f.split_test;
        await runProvisionSQL(`UPDATE public.funnels SET label = ${sqlLit(label)}, fb_ad_account_id = ${acct ? sqlLit(acct) : 'NULL'}, fb_campaign_ids = ${sqlTextArray(camp.ids)}, split_test = ${splitTest} WHERE key = ${sqlLit(f.key)}`);
        const affected = new Set([f.key, ...funnelsOnAccount(f.fb_ad_account_id), ...funnelsOnAccount(acct)]);
        await refreshFunnelConfig(true);
        for (const k of affected) { invalidateMetricsCache(k); invalidateInsightsCache(k); }
        console.log(`✏️  Funnel "${f.key}" settings updated by ${req.user.email}: ${acct || 'no FB'}${camp.ids.length ? ` [${camp.ids.join(',')}]` : ''}`);
        res.json({ ok: true, key: f.key, label, fb_ad_account_id: acct, fb_account_name: fbName, fb_campaigns: camp.campaigns, split_test: splitTest, affected_funnels: [...affected] });
    } catch (err) {
        console.error('❌ PATCH /api/admin/funnel error:', err.message);
        res.status(500).json({ error: err.message });
    }
});

// POST /api/admin/funnel/resync { since: 'YYYY-MM-DD' } — re-pull FB spend and
// clicks from `since` through today for the CURRENT funnel and every funnel
// sharing its ad account (their campaign split changes together). Max 120 days.
app.post('/api/admin/funnel/resync', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const acct = fbAccountFor(req.funnel);
        if (!acct) return res.status(400).json({ error: 'This funnel has no Facebook ad account linked' });
        const since = String(req.body?.since || '');
        if (!/^\d{4}-\d{2}-\d{2}$/.test(since)) return res.status(400).json({ error: 'Send { since: "YYYY-MM-DD" }' });
        const today = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
        const dates = [];
        for (let d = new Date(`${since}T12:00:00Z`); d.toISOString().slice(0, 10) <= today; d.setUTCDate(d.getUTCDate() + 1)) dates.push(d.toISOString().slice(0, 10));
        if (!dates.length) return res.status(400).json({ error: 'Start date is in the future' });
        if (dates.length > 120) return res.status(400).json({ error: 'At most 120 days per re-pull — pick a later start date' });
        const { fetchFacebookInsights, writeInsightsToSupabase } = await import('./fb-sync.js');
        const funnels = funnelsOnAccount(acct);
        const totals = {};
        for (const k of funnels) {
            const schema = funnelConfig.funnels.get(k).schema_name;
            const scope = fbCampaignsFor(k);
            let spend = 0;
            for (const date of dates) {
                const ins = await fetchFacebookInsights(date, acct, scope);
                await writeInsightsToSupabase(date, ins, schema);
                await syncVariantSpend(k, date);
                spend += ins.spend;
            }
            totals[k] = { label: funnelConfig.funnels.get(k).label, spend: Math.round(spend * 100) / 100 };
            invalidateMetricsCache(k); invalidateInsightsCache(k);
        }
        console.log(`🔁 FB re-pull ${since}→${today} for ${funnels.join(', ')} by ${req.user.email}`);
        res.json({ ok: true, since, through: today, days: dates.length, funnels: totals });
    } catch (err) {
        console.error('❌ POST /api/admin/funnel/resync error:', err.message);
        res.status(502).json({ error: `Facebook API error: ${err.message}` });
    }
});

// POST /api/admin/purchase-sources — add a purchase column to the CURRENT funnel.
// Body: { source_label, display_label? }
app.post('/api/admin/purchase-sources', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const schema = funnelConfig.funnels.get(funnel)?.schema_name;
        if (!schema) return res.status(400).json({ error: `Unknown funnel ${funnel}` });
        const srcLabel = String(req.body?.source_label || '').trim();
        const dispLabel = String(req.body?.display_label || '').trim() || srcLabel;
        if (!srcLabel || srcLabel.length > 40) return res.status(400).json({ error: 'source_label is required (max 40 chars)' });
        const column = slugifyColumn(srcLabel);
        if (!/^purchases_[a-z0-9_]{1,24}$/.test(column)) return res.status(400).json({ error: `Cannot derive a column name from "${srcLabel}"` });
        await refreshFunnelConfig(true);
        const existing = purchaseSources(funnel);
        if (existing.some(s => s.column_name === column || s.source_label === srcLabel)) {
            return res.status(400).json({ error: `Source "${srcLabel}" (${column}) already exists on this funnel` });
        }
        const nextSort = Math.max(0, ...existing.map(s => s.sort_order || 0)) + 10;
        await runProvisionSQL(`ALTER TABLE ${schema}.daily_metrics ADD COLUMN IF NOT EXISTS ${column} INTEGER NOT NULL DEFAULT 0`);
        await runProvisionSQL(`INSERT INTO ${schema}.purchase_sources (column_name, source_label, display_label, sort_order) VALUES (${sqlLit(column)}, ${sqlLit(srcLabel)}, ${sqlLit(dispLabel)}, ${nextSort})`);
        // Surface it on the default lens, keeping total_purchases last
        await runProvisionSQL(`UPDATE ${schema}.dashboard_lenses SET metrics = (metrics - 'total_purchases') || ${sqlLit(JSON.stringify([column, 'total_purchases']))}::jsonb WHERE id = 'default-all' AND NOT metrics ? ${sqlLit(column)}`);
        await runProvisionSQL(`NOTIFY pgrst, 'reload schema'`);
        await refreshFunnelConfig(true);
        invalidateMetricsCache(funnel);
        console.log(`✅ Purchase source "${srcLabel}" → ${schema}.${column} added by ${req.user.email}`);
        return res.json({ ok: true, funnel, column_name: column, source_label: srcLabel, display_label: dispLabel, note: `Webhooks can now send source:"${srcLabel}" on purchases.` });
    } catch (err) {
        console.error('❌ POST /api/admin/purchase-sources error:', err.message);
        return res.status(500).json({ error: err.message });
    }
});

// POST /api/admin/event-types — add an EVENT column to the CURRENT funnel.
// Body: { event_type, display_label? } — the event_type is both the webhook
// `field` value and the daily_metrics column name.
app.post('/api/admin/event-types', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const schema = funnelConfig.funnels.get(funnel)?.schema_name;
        if (!schema) return res.status(400).json({ error: `Unknown funnel ${funnel}` });
        const evName = String(req.body?.event_type || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '');
        const dispLabel = String(req.body?.display_label || '').trim() || evName;
        if (!/^[a-z][a-z0-9_]{1,28}$/.test(evName)) return res.status(400).json({ error: 'Event name must be 2-29 chars: lowercase letters, digits, underscores' });
        const RESERVED = new Set(['id', 'date', 'day_of_week', 'fb_spend', 'fb_link_clicks', 'purchases', 'overrides', 'variant_splits', 'finalized_at', 'created_at', 'updated_at', 'total_purchases', 'stayeduntil', 'watched', 'stayed_45', 'stayed_60', 'stayed_80', 'reg_page_visits', 'day', 'email', 'name', 'phone']);
        if (RESERVED.has(evName) || evName.startsWith('purchases_') || MILESTONE_COL_RE.test(evName)) return res.status(400).json({ error: `Event name "${evName}" is reserved` });
        await refreshFunnelConfig(true);
        const existing = eventTypes(funnel);
        if (existing.some(e => e.column_name === evName)) return res.status(400).json({ error: `Event "${evName}" already exists on this funnel` });
        const nextSort = Math.max(0, ...existing.map(e => e.sort_order || 0)) + 10;
        await runProvisionSQL(`ALTER TABLE ${schema}.daily_metrics ADD COLUMN IF NOT EXISTS ${evName} INTEGER NOT NULL DEFAULT 0`);
        await runProvisionSQL(`INSERT INTO ${schema}.event_types (column_name, display_label, sort_order) VALUES (${sqlLit(evName)}, ${sqlLit(dispLabel)}, ${nextSort})`);
        await runProvisionSQL(`UPDATE ${schema}.dashboard_lenses SET metrics = (metrics - 'total_purchases') || ${sqlLit(JSON.stringify([evName, 'total_purchases']))}::jsonb WHERE id = 'default-all' AND NOT metrics ? ${sqlLit(evName)}`);
        await runProvisionSQL(`NOTIFY pgrst, 'reload schema'`);
        await refreshFunnelConfig(true);
        invalidateMetricsCache(funnel);
        console.log(`✅ Event type "${evName}" added to ${schema} by ${req.user.email}`);
        return res.json({ ok: true, funnel, column_name: evName, display_label: dispLabel, note: `Webhooks can now send field:"${evName}" and it counts into the ${dispLabel} column.` });
    } catch (err) {
        console.error('❌ POST /api/admin/event-types error:', err.message);
        return res.status(500).json({ error: err.message });
    }
});

// POST /api/admin/finalize-past-days — One-shot backfill.
// Walks every daily_metrics row with date < today and finalized_at IS NULL,
// runs finalizeDailyMetricsForDate on each, and reports the result. Safe to
// re-run: rows already finalized are skipped. The 4:05 AM cron handles
// each new yesterday going forward, so this only needs to run once.
//
// Optional body: { force: true } — re-finalize rows even if finalized_at is set.
// POST /api/admin/finalize-date — Re-finalize a single day. Recomputes the
// dedup counts from events and overwrites the canonical columns (and
// finalized_at) in daily_metrics. Use after editing/inserting events for
// a past day. Body: { date: "YYYY-MM-DD" or "MM/DD/YYYY" }
app.post('/api/admin/finalize-date', requireAuth, requireAdmin, async (req, res) => {
    try {
        const dateInput = parseDateInput(req.body?.date);
        if (!dateInput) return res.status(400).json({ error: 'Send { date: "YYYY-MM-DD" or "MM/DD/YYYY" }' });
        const isoDate = dateToISO(dateInput);
        const result = await finalizeDailyMetricsForDate(req.funnel, isoDate);
        console.log(`🧊 [${req.funnel}] Finalize ${isoDate} by ${req.user.email}: ${JSON.stringify(result.written)}`);
        res.json({ success: true, ...result });
    } catch (err) {
        console.error('❌ POST /api/admin/finalize-date error:', err.message);
        res.status(500).json({ error: 'Finalize failed', detail: err.message });
    }
});

app.post('/api/admin/finalize-past-days', requireAuth, requireAdmin, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { force = false } = req.body || {};
        const todayISO = dateToISO(getLADate());

        let q = supabase.from('daily_metrics')
            .select('date, finalized_at')
            .lt('date', todayISO)
            .order('date', { ascending: true });
        if (!force) q = q.is('finalized_at', null);

        const { data: rows, error } = await q;
        if (error) throw error;

        const results = [];
        for (const row of rows || []) {
            const isoDate = String(row.date).substring(0, 10);
            try {
                const r = await finalizeDailyMetricsForDate(req.funnel, isoDate);
                results.push({ date: isoDate, ok: true, written: r.written });
            } catch (err) {
                console.error(`❌ Finalize ${isoDate} failed:`, err.message);
                results.push({ date: isoDate, ok: false, error: err.message });
            }
        }

        const okCount = results.filter(r => r.ok).length;
        console.log(`🧊 Backfill[${req.funnel}]: finalized ${okCount}/${results.length} past days (force=${force}) by ${req.user.email}`);
        res.json({ total: results.length, finalized: okCount, results });
    } catch (err) {
        console.error('❌ POST /api/admin/finalize-past-days error:', err.message);
        res.status(500).json({ error: 'Backfill failed', detail: err.message });
    }
});

// POST /api/admin/backfill-variant-splits — populate daily_metrics.variant_splits for
// already-finalized past days that lack it, so the expanded dashboard view stops re-deduping
// the whole event history on a cold cache. Writes ONLY variant_splits — canonical totals and
// finalized_at are left untouched (so historical numbers can't shift). Computes the whole
// span in one dedup pass. Idempotent: skips days that already have splits. Run once after the
// variant_splits migration is applied. Optional body: { force:true } to recompute all days.
app.post('/api/admin/backfill-variant-splits', requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const sb = clientFor(funnel);
        const force = !!(req.body && req.body.force);
        const todayISO = dateToISO(getLADate());

        const { data: rows, error } = await sb.from('daily_metrics')
            .select('date, finalized_at, variant_splits')
            .not('finalized_at', 'is', null)
            .lt('date', todayISO)
            .order('date', { ascending: true });
        if (error) {
            if (/variant_splits/.test(error.message || '')) {
                return res.status(400).json({ error: 'variant_splits column not found — run db/migrate_variant_splits.sql first' });
            }
            throw error;
        }
        const has = (r) => r.variant_splits && typeof r.variant_splits === 'object' && Object.keys(r.variant_splits).length > 0;
        const targets = (rows || []).filter(r => force || !has(r));
        if (!targets.length) {
            return res.json({ ok: true, finalized_days: (rows || []).length, backfilled: 0, message: 'nothing to backfill' });
        }

        // One wide dedup pass over the full span (+60-day lookback for early registrations).
        const minDate = String(targets[0].date).substring(0, 10);
        const from = new Date(minDate + 'T12:00:00Z'); from.setUTCDate(from.getUTCDate() - 60);
        const fromISO = from.toISOString().slice(0, 10);
        const abCutoff = await getAbTestStart(funnel);
        const aliasMap = await getCombinedAliases(funnel);
        const emailPhones = await getTrackingPhones(funnel);
        const events = await fetchEventsForDateRange(funnel, fromISO, todayISO);
        const dedupMap = computeDedupFromEvents(events, abCutoff, aliasMap, emailPhones, purchaseSourceMap(funnel));

        const FIELDS = [
            ...eventCols(funnel),
            ...purchaseSubCols(funnel),
            ...milestoneCols(funnel),
        ];
        let updated = 0;
        for (const t of targets) {
            const d = String(t.date).substring(0, 10);
            const counts = dedupMap[d] || {};
            const splits = {};
            for (const k of FB_SPLIT_KEYS) if (t.variant_splits?.[k]) splits[k] = t.variant_splits[k];
            for (const f of FIELDS) {
                const c = counts[f];
                if (c) splits[f] = bucketSplit(c);
            }
            const { error: upErr } = await sb.from('daily_metrics').update({ variant_splits: splits }).eq('date', d);
            if (!upErr) updated++;
            else console.warn(`⚠️ backfill splits failed [${funnel} ${d}]:`, upErr.message);
        }
        invalidateMetricsCache(funnel);
        console.log(`🧬 Backfill variant_splits[${funnel}]: ${updated}/${targets.length} day(s) by ${req.user.email}`);
        res.json({ ok: true, finalized_days: (rows || []).length, backfilled: updated, of: targets.length });
    } catch (err) {
        console.error('❌ POST /api/admin/backfill-variant-splits error:', err.message);
        res.status(500).json({ error: 'Backfill failed', detail: err.message });
    }
});

// POST /api/admin/backfill-reg-page-visits — store reg-page visitor counts on finalized
// days that lack them (finalize stores them going forward). One day per query: a single
// day runs in ~1 s, but multi-day spans switch plans and blow ai_run_sql's 5 s timeout. Days before the first tracked visit stay NULL (shown as
// "—": no tracking existed). Idempotent; a failed week is reported and can be re-run.
app.post('/api/admin/backfill-reg-page-visits', requireAuth, requireAdmin, async (req, res) => {
    try {
        const funnel = req.funnel;
        const sb = clientFor(funnel);
        if (!Object.keys(await getRegPageVariantMap(funnel)).length) return res.status(400).json({ error: 'No counted pages set for this funnel — add them first' });
        // recount: the page list changed, so recompute days that already have a stored count.
        if (req.body?.recount) {
            const { error: rErr } = await sb.from('daily_metrics').update({ reg_page_visits: null }).not('finalized_at', 'is', null).not('reg_page_visits', 'is', null);
            if (rErr) throw rErr;
        }
        // One day per query (~1 s each), so a full recount can take minutes: with
        // recount the loop runs in the background and the response returns at once.
        const run = async () => {
            const { data: rows, error } = await sb.from('daily_metrics')
                .select('date, variant_splits')
                .not('finalized_at', 'is', null)
                .is('reg_page_visits', null)
                .lt('date', dateToISO(getLADate()))
                .order('date', { ascending: true });
            if (error) throw error;
            let started = false, stored = 0;
            const failed = [];
            for (const r of rows) {
                const d = String(r.date).substring(0, 10);
                const rv = await getRegPageVisits(funnel, [d]);
                if (!rv) { failed.push(d); continue; }
                if (!started && !rv[d]?.all) continue; // before tracking began
                started = true;
                const c = rv[d] || emptyBuckets();
                const vs = { ...(r.variant_splits || {}), reg_page_visits: bucketSplit(c) };
                const { error: uErr } = await sb.from('daily_metrics').update({ reg_page_visits: c.all, variant_splits: vs }).eq('date', d);
                if (uErr) { failed.push(d); continue; }
                stored++;
            }
            invalidateMetricsCache(funnel);
            console.log(`👣 Backfill reg_page_visits[${funnel}]: ${stored} day(s), ${failed.length} failed, by ${req.user.email}`);
            return { candidates: rows.length, stored, failed };
        };
        if (req.body?.recount) {
            run().catch(e => console.error(`❌ Recount reg_page_visits[${funnel}] failed:`, e.message));
            return res.json({ ok: true, started: true, note: 'Recounting in the background — past days fill in over the next few minutes.' });
        }
        const r = await run();
        res.json({ ok: true, ...r });
    } catch (err) {
        console.error('❌ POST /api/admin/backfill-reg-page-visits error:', err.message);
        res.status(500).json({ error: 'Backfill failed', detail: err.message });
    }
});

// =============================================================================
// HEALTH CHECK
// =============================================================================

app.get('/api/health', async (req, res) => {
    try {
        // Health-check the analytics schema as the canonical liveness probe.
        const { error } = await supabasePublic.from('daily_metrics').select('id').limit(1);
        const cachePerFunnel = {};
        for (const [funnel, b] of Object.entries(cache.byFunnel)) {
            cachePerFunnel[funnel] = {
                dedup_days_cached: Object.keys(b.dedupCounts).length,
                metrics_cached: !!b.metricsResponse,
                metrics_age_sec: b.metricsUpdatedAt ? Math.round((Date.now() - b.metricsUpdatedAt) / 1000) : null,
                insights_cached: !!b.insightsContext,
            };
        }
        res.json({
            status: 'ok',
            timestamp: new Date().toISOString(),
            timezone: 'America/Los_Angeles',
            la_time: new Date().toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }),
            database: error ? 'error' : 'connected',
            cache: {
                per_funnel: cachePerFunnel,
                hits: cache.hits,
                misses: cache.misses,
                hit_rate: (cache.hits + cache.misses) > 0 ? `${Math.round(cache.hits / (cache.hits + cache.misses) * 100)}%` : 'N/A',
            },
        });
    } catch {
        res.status(503).json({ status: 'error', database: 'disconnected' });
    }
});


// =============================================================================
// AD REPORTS (Reports tab) — people per campaign / ad set / ad, per variant
// =============================================================================
// Main funnel only: attribution needs visitor tracking (public schema). Each
// registration is credited to the registrant's last Facebook ad click in the 7
// days before it (reg_attribution, filled by attribute_registrations()). Other
// events credit the ad of the person's latest registration at or before them.
// People are counted exactly like the dashboard (makeEventBucketer), so a
// range's rows — Unattributed included — add up to the dashboard's totals.
const AD_REPORT_FUNNEL = 'analytics';
const LA_DAY_MS = 86400000;
const laMidnightUtc = (iso) => laRangeUtc(iso, null).gte;

// Attribute the last 2 days' registrations (late tracking / stitching fills in).
// Throttled so report views can call it for freshness.
let _adSweepAt = 0;
async function sweepRecentAttribution(force = false) {
    if (!force && Date.now() - _adSweepAt < 2 * 60 * 1000) return;
    _adSweepAt = Date.now();
    const sb = clientFor(AD_REPORT_FUNNEL);
    const from = new Date(Date.now() - 2 * LA_DAY_MS).toISOString();
    const to = new Date(Date.now() + 60 * 60 * 1000).toISOString();
    try { await attributeRegistrations(sb, from, to); }
    catch (err) { console.warn('⚠️ ad attribution sweep failed:', err.message); }
}

const adReportCache = new Map(); // `${from}|${to}` → { at, body }

async function buildAdReport(from, to) {
    const funnel = AD_REPORT_FUNNEL;
    const sb = clientFor(funnel);
    const today = dateToISO(getLADate());
    // 14-day lookback: people register ahead of their webinar day, and variant
    // inheritance needs their registration.
    const lookback = new Date(Date.parse(from + 'T12:00:00Z') - 14 * LA_DAY_MS).toISOString().slice(0, 10);
    const [events, abCutoff, aliasMap, emailPhones] = await Promise.all([
        fetchEventsForDateRange(funnel, lookback, to),
        getAbTestStart(funnel), getCombinedAliases(funnel), getTrackingPhones(funnel),
    ]);
    const bucketOf = makeEventBucketer(events, abCutoff, aliasMap, emailPhones, purchaseSourceMap(funnel));

    // Bucket every counted event in range; one ad per person-day-metric-variant.
    const people = new Map(); // `${d}|${eventKey}|${variant}|${userKey}` → { ev, userKey, ... }
    for (const ev of events) {
        const b = bucketOf(ev);
        if (!b || b.d < from || b.d > to) continue;
        people.set(`${b.d}|${b.eventKey}|${b.variant}|${b.userKey}`, { ...b, t: Date.parse(ev.event_time) });
    }

    // Attribution history per canonical email.
    const canon = (e) => { const k = (e || '').toLowerCase(); return aliasMap?.[k] || k; };
    const emails = new Set();
    for (const p of people.values()) if (p.userKey.includes('@')) emails.add(p.userKey);
    for (const [alias, target] of Object.entries(aliasMap || {})) if (emails.has(target)) emails.add(alias);
    const history = new Map();
    for (const a of await attributionFor(sb, [...emails])) {
        const k = canon(a.email);
        if (!history.has(k)) history.set(k, []);
        history.get(k).push({ ...a, t: Date.parse(a.t) });
    }
    for (const list of history.values()) list.sort((x, y) => x.t - y.t);

    // rows: `${campaign}|${adset}|${ad}` → { campaign_id, adset_id, ad_id, counts: { variant: { eventKey: n } } }
    const rows = new Map();
    const unattributed = {}; // reason → { variant: { eventKey: n } }
    const add = (bag, variant, eventKey) => {
        bag[variant] ??= {};
        bag[variant][eventKey] = (bag[variant][eventKey] || 0) + 1;
    };
    for (const p of people.values()) {
        const list = history.get(p.userKey) || [];
        let hit = null;
        for (const a of list) { if (a.t <= p.t + 120000) hit = a; else break; }
        const ok = hit && (hit.c || hit.s || hit.a);
        if (!ok) {
            const reason = !p.userKey.includes('@') ? 'no_email' : !hit ? 'no_registration' : hit.m;
            add(unattributed[reason] ??= {}, p.variant, p.eventKey);
            continue;
        }
        const key = `${hit.c || ''}|${hit.s || ''}|${hit.a || ''}`;
        if (!rows.has(key)) rows.set(key, { campaign_id: hit.c, adset_id: hit.s, ad_id: hit.a, counts: {}, spend: 0, link_clicks: 0, impressions: 0 });
        add(rows.get(key).counts, p.variant, p.eventKey);
    }

    // Which campaigns feed which variant. Spend only counts toward a variant on
    // days >= since (before that the campaign fed other pages).
    const { data: cv } = await sb.from('app_settings').select('value').eq('key', 'campaign_variants').maybeSingle();
    const variantSince = cv?.value?.since || null;

    // Meta spend per ad for the range, within the funnel's campaign scope.
    const acct = fbAccountFor(funnel);
    const scope = fbCampaignsFor(funnel);
    const spendRows = acct ? await readAll(() => sb.from('fb_ad_daily')
        .select('date, ad_id, adset_id, campaign_id, spend, link_clicks, impressions')
        .eq('ad_account_id', acct).gte('date', from).lte('date', to).order('date').order('ad_id')) : [];
    for (const s of spendRows) {
        if (scope?.include && !scope.include.includes(s.campaign_id)) continue;
        if (scope?.exclude && scope.exclude.includes(s.campaign_id)) continue;
        const key = `${s.campaign_id || ''}|${s.adset_id || ''}|${s.ad_id || ''}`;
        if (!rows.has(key)) rows.set(key, { campaign_id: s.campaign_id, adset_id: s.adset_id, ad_id: s.ad_id, counts: {}, spend: 0, link_clicks: 0, impressions: 0 });
        const r = rows.get(key);
        r.spend += Number(s.spend) || 0;
        r.link_clicks += s.link_clicks || 0;
        r.impressions += s.impressions || 0;
        if (variantSince && s.date >= variantSince) {
            r.mapped_spend = (r.mapped_spend || 0) + (Number(s.spend) || 0);
            r.mapped_link_clicks = (r.mapped_link_clicks || 0) + (s.link_clicks || 0);
        }
    }
    for (const r of rows.values()) {
        r.spend = Math.round(r.spend * 100) / 100;
        r.mapped_spend = Math.round((r.mapped_spend || 0) * 100) / 100;
        r.mapped_link_clicks ||= 0;
    }

    // Names for everything we show.
    const ids = new Set();
    for (const r of rows.values()) for (const id of [r.campaign_id, r.adset_id, r.ad_id]) if (id) ids.add(id);
    const names = {};
    const idList = [...ids];
    for (let i = 0; i < idList.length; i += 300) {
        const { data, error } = await sb.from('fb_ad_catalog').select('id, level, name, status').in('id', idList.slice(i, i + 300));
        if (error) throw new Error(error.message);
        for (const c of data || []) names[c.id] = { name: c.name, status: c.status };
    }

    // Has Meta spend been pulled for each day in range? (so the UI can say so)
    const spendDays = new Set(spendRows.map(s => s.date));
    const expectedDays = Math.round((Date.parse(to) - Date.parse(from)) / LA_DAY_MS) + 1;

    return {
        from, to, today,
        rows: [...rows.values()],
        unattributed,
        names,
        campaign_variants: cv?.value || null,
        spend_days: spendDays.size, expected_days: expectedDays,
        purchase_columns: purchaseSubCols(funnel),
        generated_at: new Date().toISOString(),
    };
}

app.get('/api/reports/ads', dashboardLimiter, requireAuth, async (req, res) => {
    if (req.funnel !== AD_REPORT_FUNNEL) return res.status(400).json({ error: 'Ad reports need visitor tracking, which only the main funnel has.' });
    const { from, to } = req.query;
    const isDate = (s) => typeof s === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(s);
    if (!isDate(from) || !isDate(to) || from > to) return res.status(400).json({ error: 'Send from and to as YYYY-MM-DD' });
    if ((Date.parse(to) - Date.parse(from)) / LA_DAY_MS > 400) return res.status(400).json({ error: 'Pick a range of 400 days or less' });
    try {
        const today = dateToISO(getLADate());
        const key = `${from}|${to}`;
        const hit = adReportCache.get(key);
        // Past ranges keep for an hour (late stitches/backfills); ranges with today, 60 s.
        const ttl = to >= today ? 60 * 1000 : 60 * 60 * 1000;
        if (hit && Date.now() - hit.at < ttl) return res.json(hit.body);
        if (to >= laDayOffset(today, -2)) await sweepRecentAttribution();
        const body = await buildAdReport(from, to);
        adReportCache.set(key, { at: Date.now(), body });
        if (adReportCache.size > 50) adReportCache.delete(adReportCache.keys().next().value);
        res.json(body);
    } catch (err) {
        console.error('❌ GET /api/reports/ads error:', err.message);
        res.status(500).json({ error: 'Could not build the ad report' });
    }
});

// YYYY-MM-DD ± n days (calendar arithmetic, no timezone involved).
function laDayOffset(iso, n) {
    const d = new Date(iso + 'T12:00:00Z');
    d.setUTCDate(d.getUTCDate() + n);
    return d.toISOString().slice(0, 10);
}

// Admin backfill: catalog + per-ad spend + attribution for [since, until].
// Runs in the background (Meta + SQL work can take minutes); returns at once.
let adBackfillRunning = null;
app.post('/api/admin/ad-reports/backfill', requireAuth, requireAdmin, async (req, res) => {
    if (req.funnel !== AD_REPORT_FUNNEL) return res.status(400).json({ error: 'Main funnel only' });
    const { since, until = dateToISO(getLADate()) } = req.body || {};
    if (!/^\d{4}-\d{2}-\d{2}$/.test(since || '') || !/^\d{4}-\d{2}-\d{2}$/.test(until) || since > until) {
        return res.status(400).json({ error: 'Send { since: "YYYY-MM-DD", until?: "YYYY-MM-DD" }' });
    }
    if (adBackfillRunning) return res.status(409).json({ error: 'A backfill is already running', running: adBackfillRunning });
    adBackfillRunning = { since, until, started: new Date().toISOString(), step: 'catalog' };
    res.json({ started: adBackfillRunning });
    const sb = clientFor(AD_REPORT_FUNNEL);
    const acct = fbAccountFor(AD_REPORT_FUNNEL);
    try {
        if (acct) {
            console.log('📚 ad catalog:', await syncAdCatalog(sb, acct));
            for (let d = since; d <= until; d = laDayOffset(d, 14)) {
                const end = laDayOffset(d, 13) < until ? laDayOffset(d, 13) : until;
                adBackfillRunning.step = `spend ${d}`;
                console.log(`💸 ad spend ${d}→${end}: ${await syncAdDaily(sb, acct, d, end)} rows`);
            }
        }
        // Attribution one LA day at a time keeps each SQL statement small.
        for (let d = since; d <= until; d = laDayOffset(d, 1)) {
            adBackfillRunning.step = `attribution ${d}`;
            await attributeRegistrations(sb, laMidnightUtc(d), laMidnightUtc(laDayOffset(d, 1)));
        }
        adReportCache.clear();
        console.log(`✅ ad reports backfill ${since}→${until} done`);
    } catch (err) {
        console.error('❌ ad reports backfill failed:', err.message);
    } finally {
        adBackfillRunning = null;
    }
});
app.get('/api/admin/ad-reports/backfill', requireAuth, requireAdmin, (req, res) => res.json({ running: adBackfillRunning }));

// =============================================================================
// FACEBOOK AD SPEND SYNC (every 30 minutes)
// =============================================================================

// Cron: at minute 0 and 30 of every hour, in LA timezone
// This pulls today's cumulative spend from Facebook and writes it to Supabase
if (scheduledJobsEnabled && process.env.FB_ACCESS_TOKEN) {
    cron.schedule('0,30 * * * *', async () => {
        const targets = allowedFunnels().filter(f => fbAccountFor(f));
        console.log(`🔄 FB sync cron triggered (${targets.join(', ') || 'no funnels with FB accounts'})`);
        for (const funnel of targets) {
            try {
                await syncFacebookSpend(fbAccountFor(funnel), funnelConfig.funnels.get(funnel).schema_name, funnel, fbCampaignsFor(funnel));
                await syncVariantSpend(funnel, dateToISO(getLADate()));
                invalidateMetricsCache(funnel);
                invalidateInsightsCache(funnel);
            } catch (err) {
                console.error(`❌ FB sync cron failed [${funnel}]:`, err.message);
            }
        }
        // Ad reports: catalog (new ads), today's per-ad spend, recent attribution.
        const adAcct = fbAccountFor(AD_REPORT_FUNNEL);
        if (adAcct) {
            const sb = clientFor(AD_REPORT_FUNNEL);
            const today = dateToISO(getLADate());
            try {
                await syncAdCatalog(sb, adAcct);
                await syncAdDaily(sb, adAcct, today, today);
                await sweepRecentAttribution(true);
            } catch (err) {
                console.error('❌ ad reports sync failed:', err.message);
            }
        }
    }, { timezone: 'America/Los_Angeles' });

    // Helper: yesterday in LA as YYYY-MM-DD.
    const computeYesterdayLA = () => {
        const now = new Date();
        const y = new Date(now.toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }));
        y.setDate(y.getDate() - 1);
        return `${y.getFullYear()}-${String(y.getMonth() + 1).padStart(2, '0')}-${String(y.getDate()).padStart(2, '0')}`;
    };

    // Cron: daily at 4:00 AM PST — fetch *yesterday's* final ad spend
    // By 4 AM the previous day's data is fully settled in Facebook's reporting
    cron.schedule('0 4 * * *', async () => {
        const yesterdayISO = computeYesterdayLA();
        for (const funnel of allowedFunnels()) {
            const acct = fbAccountFor(funnel);
            if (!acct) continue;
            try {
                console.log(`🌙 Daily 4 AM cron: fetching final ad insights for ${yesterdayISO} (${funnel})`);
                const insights = await fetchFacebookInsights(yesterdayISO, acct, fbCampaignsFor(funnel));
                await writeInsightsToSupabase(yesterdayISO, insights, funnelConfig.funnels.get(funnel).schema_name);
                await syncVariantSpend(funnel, yesterdayISO);
                invalidateMetricsCache(funnel);
                invalidateInsightsCache(funnel);
                console.log(`✅ Daily 4 AM cron [${funnel}]: $${insights.spend.toFixed(2)}, ${insights.linkClicks} link clicks written for ${yesterdayISO}`);
            } catch (err) {
                console.error(`❌ Daily 4 AM ad-spend cron failed [${funnel}]:`, err.message);
            }
        }
        // Ad reports: yesterday's settled per-ad spend.
        const adAcct = fbAccountFor(AD_REPORT_FUNNEL);
        if (adAcct) {
            try { await syncAdDaily(clientFor(AD_REPORT_FUNNEL), adAcct, yesterdayISO, yesterdayISO); }
            catch (err) { console.error('❌ ad reports 4 AM spend failed:', err.message); }
        }
    }, { timezone: 'America/Los_Angeles' });

    console.log('📡 Facebook ad spend sync enabled (every 30 min + daily 4 AM previous-day, per funnel with a linked FB account)');
} else if (scheduledJobsEnabled) {
    console.log('⚠️  Facebook sync disabled — set FB_ACCESS_TOKEN to enable');
}

// Helper: yesterday in LA as YYYY-MM-DD (used by finalize cron below; also
// defined inside the FB block above for the FB-only crons).
const _computeYesterdayLA = () => {
    const now = new Date();
    const y = new Date(now.toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }));
    y.setDate(y.getDate() - 1);
    return `${y.getFullYear()}-${String(y.getMonth() + 1).padStart(2, '0')}-${String(y.getDate()).padStart(2, '0')}`;
};

// Cron: daily at 4:05 AM PST — finalize yesterday's deduped event counts
// into the canonical daily_metrics columns for EVERY funnel. Runs regardless
// of FB config (the dedup engine doesn't depend on FB).
if (scheduledJobsEnabled) {
    cron.schedule('5 4 * * *', async () => {
        const yesterdayISO = _computeYesterdayLA();
        for (const funnel of allowedFunnels()) {
            try {
                console.log(`🧊 [${funnel}] Daily 4:05 AM cron: finalizing daily_metrics for ${yesterdayISO}`);
                const result = await finalizeDailyMetricsForDate(funnel, yesterdayISO);
                console.log(`✅ [${funnel}] Finalized ${yesterdayISO}: ${JSON.stringify(result.written)}`);
            } catch (err) {
                console.error(`❌ [${funnel}] Daily 4:05 AM finalize cron failed:`, err.message);
            }
        }
    }, { timezone: 'America/Los_Angeles' });
}

// Manual trigger — force a FB sync right now (analytics-only since FB is
// not used by the native funnel; Taboola integration is future work)
app.post('/api/fb-sync', webhookLimiter, authenticateWebhook, async (req, res) => {
    try {
        const acct = fbAccountFor(req.funnel);
        const result = acct ? await syncFacebookSpend(acct, funnelConfig.funnels.get(req.funnel).schema_name, req.funnel, fbCampaignsFor(req.funnel)) : null;
        if (result) await syncVariantSpend(req.funnel, dateToISO(getLADate()));
        if (!result) {
            return res.status(400).json({ error: `FB sync not available — check FB_ACCESS_TOKEN and the ${req.funnel} funnel's linked ad account` });
        }
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        res.json({ success: true, ...result });
    } catch (err) {
        res.status(500).json({ error: 'FB sync failed', detail: err.message });
    }
});

// GET /api/fb-sync/status — check if sync is configured and last run.
// FB sync is analytics-only so we read from the analytics webhook_log.
app.get('/api/fb-sync/status', dashboardLimiter, async (req, res) => {
    const funnel = resolveFunnel(req);
    const configured = !!(process.env.FB_ACCESS_TOKEN && fbAccountFor(funnel));

    let lastSync = null;
    if (configured) {
        const { data } = await clientFor('analytics')
            .from('webhook_log')
            .select('*')
            .eq('source', 'fb-sync')
            .order('created_at', { ascending: false })
            .limit(1);
        lastSync = data?.[0] || null;
    }

    res.json({
        configured,
        account_id: configured ? fbAccountFor(funnel) : null,
        schedule: 'Every 30 minutes',
        timezone: 'America/Los_Angeles',
        last_sync: lastSync,
    });
});

// =============================================================================
// ADMIN — Visual Query Builder
// =============================================================================

app.post('/api/admin/query', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        // Verify admin role within the active funnel
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const { table = 'events', dateFrom, dateTo, eventType, search, sortBy, sortDir = 'desc', limit = 500, variant: variantRaw } = req.body;
        // Optional split-test variant filter: 'A' | 'B' | 'undetected' (else all)
        const variantFilter = VARIANT_BUCKETS.includes(String(variantRaw)) ? String(variantRaw) : null;

        // Only allow querying safe tables
        const ALLOWED_TABLES = ['events', 'daily_metrics', 'dashboard'];
        if (!ALLOWED_TABLES.includes(table)) return res.status(400).json({ error: 'Invalid table' });

        // ── Dashboard Events: the actual deduped people the dashboard counted ──
        if (table === 'dashboard') {
            // Fetch events for the requested date range
            const fetchFrom = dateFrom || '2020-01-01';
            const fetchTo = dateTo || dateToISO(getLADate());
            const events = await fetchEventsForDateRange(req.funnel, fetchFrom, fetchTo);
            // Same variant attribution the dashboard uses (A/B start cutoff + manual
            // identity links), so a variant filter here matches the dashboard's counts.
            const dashAlias = await getCombinedAliases(req.funnel);
            const variantOf = buildVariantResolver(events, await getAbTestStart(req.funnel), dashAlias, await getTrackingPhones(req.funnel));

            // Apply the same dedup logic as computeDedupFromEvents, but keep the winning rows
            const seen = {}; // key: "YYYY-MM-DD|eventKey|userKey" → first event
            const dedupedEvents = [];

            for (const ev of events) {
                // Compute dashboard-attributed date (same logic as computeDedupFromEvents)
                let dashDate;
                if (ev.metadata?.webinar_datetime_utc) {
                    const cleaned = ev.metadata.webinar_datetime_utc.replace(/(\d+)(st|nd|rd|th)/gi, '$1');
                    const parsed = new Date(cleaned + ' UTC');
                    dashDate = !isNaN(parsed.getTime())
                        ? parsed.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' })
                        : new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
                } else {
                    dashDate = new Date(ev.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
                }

                // Compute event key (purchases split by source)
                let eventKey = ev.event_type;
                if (ev.event_type === 'purchases') {
                    const src = ev.metadata?.source || 'Paid Ads';
                    eventKey = purchaseSourceMap(req.funnel)[src] || 'purchases_fb';
                }

                // Date filter: only include events attributed to the requested range
                if (dateFrom && dashDate < dateFrom) continue;
                if (dateTo && dashDate > dateTo) continue;

                // Event type filter
                if (eventType && ev.event_type !== eventType) continue;

                // Dedup: first unique user per date+eventKey wins
                let userKey = (ev.email || '').toLowerCase();
                if (dashAlias && userKey && dashAlias[userKey]) userKey = dashAlias[userKey];
                userKey = userKey || ev.phone || (ev.name || '').toLowerCase();
                if (!userKey) continue; // anonymous events can't be deduped

                const dedupKey = `${dashDate}|${eventKey}|${userKey}`;
                if (seen[dedupKey]) continue;
                seen[dedupKey] = true;

                // Variant filter (matches the dashboard's per-variant attribution)
                const variant = variantOf(ev);
                if (variantFilter && variant !== variantFilter) continue;

                dedupedEvents.push({
                    dashboard_date: dashDate,
                    event_type: ev.event_type,
                    variant,
                    source: ev.event_type === 'purchases' ? (ev.metadata?.source || 'Paid Ads') : null,
                    name: ev.name,
                    email: ev.email,
                    phone: ev.phone,
                    event_time: ev.event_time,
                });
            }

            // Sort
            const sField = sortBy || 'dashboard_date';
            dedupedEvents.sort((a, b) => {
                const av = a[sField] || '', bv = b[sField] || '';
                return sortDir === 'asc' ? (av > bv ? 1 : -1) : (av < bv ? 1 : -1);
            });

            const capped = dedupedEvents.slice(0, Math.min(Number(limit) || 500, 5000));
            return res.json({ data: capped, count: dedupedEvents.length });
        }

        let query = supabase.from(table).select('*');

        if (table === 'events') {
            // Convert LA date boundaries to UTC so query matches how the dashboard counts
            const toLA_UTC = (dateStr, time) => {
                const d = new Date(`${dateStr}T${time}`);
                const utc = new Date(d.toLocaleString('en-US', { timeZone: 'UTC' }));
                const la = new Date(d.toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }));
                const offset = (utc - la) / 60000;
                const offsetH = String(Math.floor(Math.abs(offset) / 60)).padStart(2, '0');
                const offsetM = String(Math.abs(offset) % 60).padStart(2, '0');
                const sign = offset <= 0 ? '+' : '-';
                return `${dateStr}T${time}${sign}${offsetH}:${offsetM}`;
            };
            if (dateFrom) query = query.gte('event_time', toLA_UTC(dateFrom, '00:00:00'));
            if (dateTo) query = query.lte('event_time', toLA_UTC(dateTo, '23:59:59'));
            if (eventType) query = query.eq('event_type', eventType);
            // Raw events carry the variant they arrived with (own tag). 'undetected'
            // here = no variant in the payload. (For dashboard-attributed variant —
            // incl. forward-only inheritance — use the Dashboard table.)
            if (isVariant(variantFilter)) query = query.eq('metadata->>variant', variantFilter);
            else if (variantFilter === 'undetected') query = query.is('metadata->>variant', null);
            if (search) query = query.or(`name.ilike.%${search}%,email.ilike.%${search}%,phone.ilike.%${search}%`);
            query = query.order(sortBy || 'event_time', { ascending: sortDir === 'asc' });
        } else if (table === 'daily_metrics') {
            if (dateFrom) query = query.gte('date', dateFrom);
            if (dateTo) query = query.lte('date', dateTo);
            query = query.order(sortBy || 'date', { ascending: sortDir === 'asc' });
        }

        query = query.limit(Math.min(Number(limit) || 500, 5000));
        const { data, error } = await query;
        if (error) throw error;

        res.json({ data: data || [], count: data?.length || 0 });
    } catch (err) {
        console.error('❌ POST /api/admin/query error:', err.message);
        res.status(500).json({ error: 'Query failed' });
    }
});

// =============================================================================
// INSIGHTS — AI Business Analyst (Claude API)
// =============================================================================

const ANTHROPIC_API_KEY = process.env.ANTHROPIC_API_KEY;

// GoHighLevel MCP server (opportunities/pipelines for AI Insights).
// Attached to the chat only when token + location are configured.
const GHL_MCP_TOKEN = process.env.GHL_MCP_TOKEN;       // Private Integration token (pit-...)
const GHL_LOCATION_ID = process.env.GHL_LOCATION_ID;   // GHL sub-account (location) ID
const GHL_PIPELINE = process.env.GHL_PIPELINE;         // opportunity pipeline to analyze (name or ID)
const GHL_ENABLED = !!(GHL_MCP_TOKEN && GHL_LOCATION_ID);
console.log(GHL_ENABLED
    ? `🔗 GHL insights: enabled (location ${GHL_LOCATION_ID}, primary pipeline: ${GHL_PIPELINE || 'none set'})`
    : '🔗 GHL insights: DISABLED — set GHL_MCP_TOKEN + GHL_LOCATION_ID to enable GoHighLevel tools in AI Insights');

// Patient-profile demographics service (customer avatar for AI Insights).
// The CP4L1 backend answers GET ?email=… with { gender, date_of_birth, age,
// city, state } from the diabetes intake form (404 = no patient). Attached to
// the chat only when URL + key are configured.
const PATIENT_PROFILE_URL = process.env.PATIENT_PROFILE_URL;
const PATIENT_PROFILE_API_KEY = process.env.PATIENT_PROFILE_API_KEY;
const AVATAR_ENABLED = !!(PATIENT_PROFILE_URL && PATIENT_PROFILE_API_KEY);
console.log(AVATAR_ENABLED
    ? `🧑‍⚕️ Customer avatar: enabled (${PATIENT_PROFILE_URL})`
    : '🧑‍⚕️ Customer avatar: DISABLED — set PATIENT_PROFILE_URL + PATIENT_PROFILE_API_KEY to enable get_customer_avatar');

// Live Facebook Ads reporting (campaign/adset/ad structure + delivery) for AI
// Insights. Reuses the spend-sync System User token; analytics funnel only
// (native runs Taboola).
const FB_ADS_ENABLED = !!process.env.FB_ACCESS_TOKEN;
if (scheduledJobsEnabled && GHL_ENABLED) {
    // Prewarm the pipeline snapshots shortly after boot; thereafter the
    // stale-while-revalidate cache keeps chat tool calls near-instant.
    setTimeout(() => {
        ghlPipelinesIndex()
            .then(idx => Promise.all(idx.filter(p => p.total > 0 && p.total <= GHL_MAX_DEFAULT_PIPELINE).map(p => ghlFetchPipelineOpps(p))))
            .then(() => console.log('🔗 GHL snapshot prewarmed'))
            .catch(e => console.error('🔗 GHL prewarm failed:', e.message));
    }, 5000);
}

// ─── GoHighLevel REST helpers (native join tool) ─────────────────────────────
// The MCP connector handles ad-hoc lookups, but joining a funnel segment
// against the pipeline needs the WHOLE opportunity list — paging it through
// MCP round-trips blows the chat deadline. These helpers pull it directly from
// GHL's REST API (parallel pages) and cache the snapshot for 5 minutes.
const GHL_API = 'https://services.leadconnectorhq.com';
const GHL_SNAP_TTL = 300_000;             // fresh window on pipeline index + per-pipeline snapshots
const GHL_SNAP_STALE_MAX = 1_800_000;     // stale-while-revalidate window: serve up to 30-min-old data instantly, refresh in background
const GHL_MAX_DEFAULT_PIPELINE = 10_000;  // default scan skips pipelines bigger than this (call-dialer trackers)
const GHL_PAGE_CAP = 200;                 // per-pipeline page cap (100/page → 20k opps)
const ghlCache = { indexAt: 0, index: null, indexInflight: null, pipes: new Map(), inflight: new Map() };

async function ghlGet(path, params, attempt = 0) {
    const url = new URL(GHL_API + path);
    for (const [k, v] of Object.entries(params || {})) if (v !== undefined) url.searchParams.set(k, v);
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 15_000);
    let res;
    try {
        res = await fetch(url, {
            headers: { Authorization: `Bearer ${GHL_MCP_TOKEN}`, Version: '2021-07-28', Accept: 'application/json' },
            signal: ctrl.signal,
        });
    } finally {
        clearTimeout(timer);
    }
    if (!res.ok) {
        const body = (await res.text()).slice(0, 300);
        // One retry on rate-limit / transient server errors keeps a whole
        // multi-page snapshot from failing over a single 429.
        if (attempt < 1 && (res.status === 429 || res.status >= 500)) {
            await new Promise(r => setTimeout(r, 1200));
            return ghlGet(path, params, attempt + 1);
        }
        throw new Error(`GHL ${path} → HTTP ${res.status}: ${body}`);
    }
    return await res.json();
}

// All pipelines with stage maps AND per-pipeline opportunity totals (one cheap
// limit=1 search each). Cached 5 min. Totals drive which pipelines the default
// scan covers — the location has huge call-dialer pipelines (60k+ opps) that
// would blow both the time budget and GHL's rate limit if fetched blindly.
async function ghlRefreshIndex() {
    const data = await ghlGet('/opportunities/pipelines', { locationId: GHL_LOCATION_ID });
    const pipelines = (data.pipelines || []).map(p => ({
        id: p.id,
        name: p.name,
        stages: new Map((p.stages || []).map(s => [s.id, s.name])),
        total: 0,
    }));
    for (let i = 0; i < pipelines.length; i += 5) {
        await Promise.all(pipelines.slice(i, i + 5).map(async p => {
            const d = await ghlGet('/opportunities/search', { location_id: GHL_LOCATION_ID, pipeline_id: p.id, limit: 1, page: 1 });
            p.total = d.meta?.total ?? 0;
        }));
    }
    ghlCache.index = pipelines;
    ghlCache.indexAt = Date.now();
    return pipelines;
}

async function ghlPipelinesIndex() {
    const age = Date.now() - ghlCache.indexAt;
    if (ghlCache.index && age < GHL_SNAP_TTL) return ghlCache.index;
    const haveStale = !!(ghlCache.index && age < GHL_SNAP_STALE_MAX);
    if (!ghlCache.indexInflight) {
        ghlCache.indexInflight = ghlRefreshIndex().finally(() => { ghlCache.indexInflight = null; });
        if (haveStale) ghlCache.indexInflight.catch(() => {}); // background refresh — errors keep the stale copy
    }
    return haveStale ? ghlCache.index : ghlCache.indexInflight;
}

// Every opportunity in ONE pipeline (paged, gently parallel, paced under GHL's
// 100-req/10s burst limit). Cached 5 min per pipeline; concurrent callers share
// one in-flight fetch.
async function ghlFetchPipelineOpps(p) {
    const hit = ghlCache.pipes.get(p.id);
    const age = hit ? Date.now() - hit.at : Infinity;
    if (hit && age < GHL_SNAP_TTL) return hit;
    const haveStale = !!(hit && age < GHL_SNAP_STALE_MAX);
    if (!ghlCache.inflight.has(p.id)) {
        const job = (async () => {
            const PAGE = 100;
            const pages = Math.min(Math.max(Math.ceil((p.total || 1) / PAGE), 1), GHL_PAGE_CAP);
            const opps = [];
            for (let start = 1; start <= pages; start += 6) {
                const batch = [];
                for (let pg = start; pg < start + 6 && pg <= pages; pg++) {
                    batch.push(ghlGet('/opportunities/search', { location_id: GHL_LOCATION_ID, pipeline_id: p.id, limit: PAGE, page: pg }));
                }
                for (const r of await Promise.all(batch)) opps.push(...(r.opportunities || []));
                if (start + 6 <= pages) await new Promise(r => setTimeout(r, 300));
            }
            const entry = { at: Date.now(), opps, truncated: (p.total || 0) > pages * PAGE };
            ghlCache.pipes.set(p.id, entry);
            return entry;
        })().finally(() => ghlCache.inflight.delete(p.id));
        ghlCache.inflight.set(p.id, job);
        if (haveStale) job.catch(() => {}); // background refresh — errors keep the stale copy
    }
    return haveStale ? hit : ghlCache.inflight.get(p.id);
}

// For emails with no direct GHL match: expand through the app's identity graph —
// tracking_contacts merge clusters (one person tracked under several emails),
// manual identity_links, and phone numbers from their funnel events. A purchase
// email that was merged under a different primary contact in GHL still matches
// through its linked email or phone. Best-effort: every source degrades to
// nothing if its table is absent.
async function ghlExpandIdentities(funnel, missEmails) {
    const out = new Map(); // email → { altEmails: Set, phones: Set }
    const safe = missEmails.filter(e => !e.includes("'") && !e.includes('"') && !e.includes(','));
    if (!safe.length) return out;
    const sb = clientFor(funnel);
    const sqlList = safe.map(e => `'${e}'`).join(',');
    const get = (email) => {
        let v = out.get(email);
        if (!v) { v = { altEmails: new Set(), phones: new Set() }; out.set(email, v); }
        return v;
    };
    const normPh = p => { const d = String(p || '').replace(/\D/g, ''); return d.length >= 10 ? d.slice(-10) : ''; };
    try {
        // 1) Seed tracked contacts for these emails, walk merged_into chains to the
        //    root (batched, max 5 hops), then pull each cluster (root + children).
        const seed = await runReadOnlySQL(funnel, `SELECT contact_id, lower(email) AS email, merged_into, phone FROM tracking_contacts WHERE lower(email) IN (${sqlList})`);
        const seedRows = seed.rows || [];
        const rootOf = {};
        let frontier = {};
        for (const r of seedRows) {
            rootOf[r.contact_id] = r.contact_id;
            if (r.merged_into) frontier[r.contact_id] = r.merged_into;
        }
        for (let hop = 0; hop < 5 && Object.keys(frontier).length; hop++) {
            const parents = [...new Set(Object.values(frontier))];
            const { data: prows } = await sb.from('tracking_contacts').select('contact_id, merged_into').in('contact_id', parents);
            const pmap = Object.fromEntries((prows || []).map(p => [p.contact_id, p]));
            const next = {};
            for (const [seedId, parentId] of Object.entries(frontier)) {
                rootOf[seedId] = parentId;
                const p = pmap[parentId];
                if (p && p.merged_into && p.merged_into !== parentId) next[seedId] = p.merged_into;
            }
            frontier = next;
        }
        const roots = [...new Set(Object.values(rootOf))];
        const clusterRows = [];
        if (roots.length) {
            const [{ data: rootRows }, { data: childRows }] = await Promise.all([
                sb.from('tracking_contacts').select('contact_id, email, phone, merged_into').in('contact_id', roots),
                sb.from('tracking_contacts').select('contact_id, email, phone, merged_into').in('merged_into', roots),
            ]);
            clusterRows.push(...(rootRows || []), ...(childRows || []));
        }
        const clusterByRoot = {};
        for (const c of clusterRows) {
            const root = c.merged_into || c.contact_id;
            (clusterByRoot[root] || (clusterByRoot[root] = [])).push(c);
        }
        for (const r of seedRows) {
            const entry = get(r.email);
            for (const c of (clusterByRoot[rootOf[r.contact_id] || r.contact_id] || [])) {
                const e = (c.email || '').trim().toLowerCase();
                if (e && e !== r.email) entry.altEmails.add(e);
                const ph = normPh(c.phone);
                if (ph) entry.phones.add(ph);
            }
        }
    } catch { /* stitch tables absent */ }
    try {
        // 2) Manual identity links, both directions.
        const qlist = safe.map(e => `"${e}"`).join(',');
        const { data: links } = await sb.from('identity_links')
            .select('alias_email, canonical_email')
            .or(`alias_email.in.(${qlist}),canonical_email.in.(${qlist})`);
        for (const l of (links || [])) {
            const a = (l.alias_email || '').toLowerCase().trim();
            const c = (l.canonical_email || '').toLowerCase().trim();
            if (safe.includes(a) && c && c !== a) get(a).altEmails.add(c);
            if (safe.includes(c) && a && a !== c) get(c).altEmails.add(a);
        }
    } catch { /* identity_links table absent */ }
    try {
        // 3) Phones from these emails' own funnel events — a checkout phone bridges
        //    to the GHL contact even when the tracker never saw the other email.
        const ev = await runReadOnlySQL(funnel, `SELECT DISTINCT lower(email) AS email, right(regexp_replace(phone, '\\D', '', 'g'), 10) AS p10 FROM events WHERE phone IS NOT NULL AND lower(email) IN (${sqlList})`);
        for (const r of (ev.rows || [])) {
            if (r.p10 && String(r.p10).length === 10) get(r.email).phones.add(String(r.p10));
        }
    } catch { /* best-effort */ }
    return out;
}

const GHL_JOINABLE_EVENTS = new Set(['purchases', 'registrations', 'attended', 'replays', 'viewedcta', 'clickedcta']);

// get_ghl_pipeline_status tool: join a funnel segment (event_type + LA-timezone
// date range, or explicit emails) against the GHL pipeline snapshot, by email.
async function getGhlPipelineStatus(funnel, input) {
    if (!GHL_ENABLED) return { error: 'GoHighLevel is not configured (GHL_MCP_TOKEN / GHL_LOCATION_ID)' };
    let emails, segmentLabel;
    let segmentCapped = false;
    if (Array.isArray(input.emails) && input.emails.length) {
        emails = [...new Set(input.emails.map(e => String(e).trim().toLowerCase()).filter(e => e.includes('@')))];
        if (emails.length > 500) { emails = emails.slice(0, 500); segmentCapped = true; }
        segmentLabel = `explicit list (${emails.length} emails)`;
    } else {
        const eventType = String(input.event_type || 'purchases');
        if (!GHL_JOINABLE_EVENTS.has(eventType)) return { error: `event_type must be one of: ${[...GHL_JOINABLE_EVENTS].join(', ')}` };
        const dateOk = d => /^\d{4}-\d{2}-\d{2}$/.test(d);
        const conds = [`event_type = '${eventType}'`, 'email IS NOT NULL', "email <> ''"];
        if (input.date_from) {
            if (!dateOk(input.date_from)) return { error: 'date_from must be YYYY-MM-DD' };
            conds.push(`(event_time AT TIME ZONE 'America/Los_Angeles')::date >= '${input.date_from}'`);
        }
        if (input.date_to) {
            if (!dateOk(input.date_to)) return { error: 'date_to must be YYYY-MM-DD' };
            conds.push(`(event_time AT TIME ZONE 'America/Los_Angeles')::date <= '${input.date_to}'`);
        }
        const out = await runReadOnlySQL(funnel, `SELECT DISTINCT lower(email) AS email FROM events WHERE ${conds.join(' AND ')}`);
        if (out.error) return out;
        emails = (out.rows || []).map(r => r.email);
        segmentCapped = emails.length >= 500; // ai_run_sql caps at 500 rows
        segmentLabel = `${eventType}${input.date_from || input.date_to ? ` ${input.date_from || '…'} → ${input.date_to || '…'}` : ' (all time)'}`;
    }

    const index = await ghlPipelinesIndex();
    const stageF = input.stage_filter ? String(input.stage_filter).toLowerCase() : null;
    // PRIORITY VIEW: the focus pipeline (default: the primary, env GHL_PIPELINE)
    // is the source of truth for anyone in it — their placement elsewhere is
    // informational only. People NOT in focus are represented by their most
    // recent other-pipeline opportunity. Every person is counted exactly once,
    // so the buckets always sum to the segment. pipeline:"all" drops the focus
    // (each person counted by their most recent opportunity anywhere). The scan
    // always covers all patient-journey pipelines regardless of focus.
    const rawPipe = input.pipeline ? String(input.pipeline).trim() : null;
    const wantAll = !!rawPipe && /^(all|\*)$/i.test(rawPipe);
    const focusName = wantAll ? null : (rawPipe || GHL_PIPELINE || null);
    const pipeFilter = focusName ? focusName.toLowerCase() : null;
    const defaultSet = index.filter(p => p.total > 0 && p.total <= GHL_MAX_DEFAULT_PIPELINE);
    let focus = pipeFilter ? index.filter(p => p.total > 0 && p.name.toLowerCase().includes(pipeFilter)) : [];
    if (pipeFilter && !focus.length) {
        if (rawPipe) {
            return { error: `No pipeline matches "${rawPipe}". Available: ${index.map(p => `${p.name} (${p.total} opps)`).join(', ')}` };
        }
        focus = []; // primary from env not found in GHL — degrade to the "all" view
    }
    const focusActive = focus.length > 0;
    const targets = [...new Map([...defaultSet, ...focus].map(p => [p.id, p])).values()];
    const skipped = index
        .filter(p => p.total > GHL_MAX_DEFAULT_PIPELINE && !targets.some(t => t.id === p.id))
        .map(p => `${p.name} (${p.total.toLocaleString()} opps — likely a call-dialer tracker; pass pipeline:"${p.name}" to scan it explicitly)`);

    const byEmail = new Map();
    const byPhone = new Map(); // last-10-digit phone → recs (identity-expansion fallback)
    const scanned = [];
    const truncatedPipes = [];
    for (const p of targets) {
        const { opps, truncated } = await ghlFetchPipelineOpps(p);
        scanned.push(`${p.name} (${opps.length})`);
        if (truncated) truncatedPipes.push(p.name);
        for (const o of opps) {
            const rec = { pipeline: p.name, stage: p.stages.get(o.pipelineStageId) || o.pipelineStageId || 'unknown', status: o.status, name: o.contact?.name || o.name, updated_at: o.updatedAt };
            const email = String(o.contact?.email || '').trim().toLowerCase();
            if (email) {
                const list = byEmail.get(email);
                if (list) list.push(rec); else byEmail.set(email, [rec]);
            }
            const digits = String(o.contact?.phone || '').replace(/\D/g, '');
            if (digits.length >= 10) {
                const p10 = digits.slice(-10);
                const list = byPhone.get(p10);
                if (list) list.push(rec); else byPhone.set(p10, [rec]);
            }
        }
    }

    // Emails with no direct hit get a second chance through the identity graph
    // (linked/merged emails + phones) before landing in "no pipeline".
    const directMiss = emails.filter(e => !byEmail.has(e));
    const identity = directMiss.length && directMiss.length <= 200
        ? await ghlExpandIdentities(funnel, directMiss)
        : new Map();

    const focusNames = new Set(focus.map(p => p.name));
    // Compact one-line-per-opportunity strings keep big people lists cheap to read.
    const projStr = o => `${o.pipeline} — ${o.stage} [${o.status}${o.updated_at ? ', updated ' + String(o.updated_at).slice(0, 10) : ''}]`;
    const compact = e => ({
        email: e.email,
        name: e.name,
        matched_via: e.matched_via,
        current_status: projStr(e.current),
        all_opportunities: e.opportunities.length > 1 ? e.opportunities.map(projStr) : undefined,
    });
    const latest = list => list.reduce((a, b) => (String(b.updated_at || '') > String(a.updated_at || '') ? b : a));
    const inFocus = [];      // counted by their most recent FOCUS-pipeline opportunity
    const inOtherOnly = [];  // not in focus — counted by their most recent opportunity elsewhere
    const inNone = [];       // no opportunity in ANY scanned pipeline
    const countsFocus = {};  // "Pipeline — Stage" → people (ONE per person, via current_status)
    const countsOther = {};  // same, for the not-in-focus people
    let viaCount = 0;
    for (const email of emails) {
        let opps = byEmail.get(email) || [];
        let via;
        if (!opps.length) {
            const id = identity.get(email);
            if (id) {
                for (const alt of id.altEmails) {
                    const hit = byEmail.get(alt);
                    if (hit) { opps = hit; via = `linked email ${alt}`; break; }
                }
                if (!opps.length) {
                    for (const ph of id.phones) {
                        const hit = byPhone.get(ph);
                        if (hit) { opps = hit; via = `phone match (…${ph.slice(-4)})`; break; }
                    }
                }
            }
        }
        if (!opps.length) { inNone.push(email); continue; }
        if (via) viaCount++;
        // Exactly ONE current status per person: their most recent opportunity in
        // the focus pipeline if they have one, else their most recent anywhere.
        const scoped = focusActive ? opps.filter(o => focusNames.has(o.pipeline)) : opps;
        if (scoped.length) {
            const cur = latest(scoped);
            countsFocus[`${cur.pipeline} — ${cur.stage}`] = (countsFocus[`${cur.pipeline} — ${cur.stage}`] || 0) + 1;
            inFocus.push({ email, name: cur.name, matched_via: via, current: cur, opportunities: opps });
        } else {
            const cur = latest(opps);
            countsOther[`${cur.pipeline} — ${cur.stage}`] = (countsOther[`${cur.pipeline} — ${cur.stage}`] || 0) + 1;
            inOtherOnly.push({ email, name: cur.name, matched_via: via, current: cur, opportunities: opps });
        }
    }
    let people = inFocus;
    if (stageF) {
        // Stage filtering follows the dedup rule: a person counts for a stage only
        // if their CURRENT status matches, not some older opportunity elsewhere.
        people = inFocus.filter(p => String(p.current.stage).toLowerCase().includes(stageF));
    }
    console.log(`🔗 GHL join [${funnel}]: ${JSON.stringify({ input, focus: focusActive ? focus.map(p => p.name).join('|') : 'all', segment: emails.length, in_focus: inFocus.length, in_other_only: inOtherOnly.length, in_none: inNone.length, via_identity: viaCount })}`);
    return {
        READ_ME: (focusActive
            ? `PRIORITY VIEW, deduplicated — every person counted exactly ONCE. Focus pipeline: ${focus.map(p => p.name).join(', ')}${rawPipe ? '' : ' (the primary — applied by default)'}. People in the focus pipeline are bucketed by their most recent focus stage (counts_by_pipeline_stage) — their placement in other pipelines is informational only (all_opportunities), NEVER count it. People not in focus are bucketed by their most recent other-pipeline stage (other_pipeline_counts). The three buckets people_in_focus_pipeline + people_only_in_other_pipelines + people_in_no_pipeline are mutually exclusive and sum EXACTLY to segment_size — present them that way.`
            : 'Deduplicated — every person counted exactly ONCE by their most recent opportunity in any scanned pipeline (counts_by_pipeline_stage). people_in_focus_pipeline + people_in_no_pipeline sum to segment_size.')
            + ' Matching uses direct email, then the app\'s identity graph (linked/merged emails and phone) — a person\'s matched_via field says which linkage connected them; mention it when relevant.',
        pipelines_scanned: scanned,
        pipelines_skipped: skipped.length ? skipped : undefined,
        pipelines_truncated: truncatedPipes.length ? truncatedPipes : undefined,
        segment: segmentLabel,
        segment_size: emails.length,
        segment_capped_at_500: segmentCapped || undefined,
        pipeline_focus: focusActive
            ? focus.map(p => p.name).join(', ') + (rawPipe ? '' : ' (primary — default focus)')
            : 'none — most recent opportunity anywhere',
        matched_via_linked_identity: viaCount || undefined,
        people_in_focus_pipeline: inFocus.length,
        counts_by_pipeline_stage: countsFocus,
        people_only_in_other_pipelines: focusActive ? inOtherOnly.length : undefined,
        other_pipeline_counts: focusActive && inOtherOnly.length ? countsOther : undefined,
        people_only_in_other_pipelines_detail: focusActive && inOtherOnly.length ? inOtherOnly.slice(0, 100).map(compact) : undefined,
        other_detail_truncated: focusActive && inOtherOnly.length > 100 ? `showing 100 of ${inOtherOnly.length}` : undefined,
        people_in_no_pipeline: inNone.length,
        // FULL list (segment is capped at 500) — follow-ups about these people must
        // pass this list back via the emails input, never recall it from memory.
        people_in_no_pipeline_emails: inNone,
        stage_filter: input.stage_filter || undefined,
        stage_filter_matches: stageF ? people.length : undefined,
        people: people.slice(0, 150).map(compact),
        people_truncated: people.length > 150 ? `people list truncated: showing 150 of ${people.length} — narrow with stage_filter/pipeline or pass emails back to enumerate the rest` : undefined,
    };
}

// ─── AI Insights: data helpers (used by tools) ────────────────────────────────

// Build dedup-aware daily metrics for ALL history, cached per funnel.
// Multiple tool calls in one chat (or chat session) reuse the cache.
async function loadAllInsightsMetrics(funnel) {
    const supabase = clientFor(funnel);
    const bucket = getCacheBucket(funnel);
    const now = Date.now();

    if (bucket.insightsContext?.metrics && (now - bucket.insightsUpdatedAt) < cache.insightsTTL) {
        return bucket.insightsContext.metrics;
    }

    const epochAtStart = bucket.invalidationEpoch;
    // No limit — daily_metrics is one row per day, dataset is tiny.
    const metricsRes = await supabase
        .from('daily_metrics')
        .select('*')
        .order('date', { ascending: false });

    const rawRows = metricsRes.data || [];
    const dates = rawRows.filter(r => !r.finalized_at).map(r => String(r.date).substring(0, 10));
    const dedupMap = await getDedupCounts(funnel, dates);

    const PURCHASE_SUB_COLS = new Set([...purchaseSubCols(funnel), ...milestoneCols(funnel)]);
    const metrics = rawRows.map(r => {
        const dateStr = String(r.date).substring(0, 10);
        const deduped = dedupMap[dateStr] || {};
        const hasDedup = Object.keys(deduped).length > 0;
        const ov = r.overrides || {};
        const pick = (field) => {
            if (ov[field] !== undefined) return ov[field];
            const dd = deduped[field];
            if (dd !== undefined) return dd.all ?? 0;
            if (hasDedup && PURCHASE_SUB_COLS.has(field)) return 0;
            return r[field];
        };
        return {
            date: dateStr,
            day: r.day_of_week,
            fb_spend: ov.fb_spend !== undefined ? ov.fb_spend : Number(r.fb_spend),
            fb_link_clicks: ov.fb_link_clicks !== undefined ? ov.fb_link_clicks : Number(r.fb_link_clicks || 0),
            ...Object.fromEntries(eventCols(funnel).map(c => [c, pick(c)])),
            ...Object.fromEntries(purchaseSubCols(funnel).map(c => [c, pick(c) || 0])),
            ...Object.fromEntries(milestoneCols(funnel).map(c => [c, pick(c) || 0])),
            total_purchases: purchaseSubCols(funnel).reduce((s, c) => s + (pick(c) || 0), 0),
        };
    });

    if (bucket.invalidationEpoch === epochAtStart) {
        bucket.insightsContext = { ...(bucket.insightsContext || {}), metrics };
        bucket.insightsUpdatedAt = now;
    }

    return metrics;
}

async function getInsightsMetrics(funnel, from, to) {
    const all = await loadAllInsightsMetrics(funnel);
    return all.filter(r => (!from || r.date >= from) && (!to || r.date <= to));
}

// Daily rows are wide; the AI chat asking for "all time" day-by-day once blew
// the context window. Ranges beyond ~6 months must come pre-aggregated.
const INSIGHTS_METRICS_MAX_DAYS = 190;
async function getInsightsMetricsGuarded(funnel, from, to) {
    const days = (from && to) ? (new Date(to) - new Date(from)) / 86400000 + 1 : Infinity;
    if (days > INSIGHTS_METRICS_MAX_DAYS) {
        return {
            error: `Range too wide for daily rows (${from || 'open'} → ${to || 'open'} is over ${INSIGHTS_METRICS_MAX_DAYS} days). For long ranges or "all time": use get_metrics_rollup (period "week"/"month"), or run_sql with SUM/GROUP BY over daily_metrics (e.g. SELECT SUM(purchases_aibot), SUM(purchases_aibot_b) FROM daily_metrics). Daily get_metrics is for ranges up to ~6 months.`,
        };
    }
    return getInsightsMetrics(funnel, from, to);
}

// Aggregates daily metrics into weekly or monthly rollups. Sums additive
// columns; recomputes ratios from the sums so they stay correct.
async function getInsightsRollup(funnel, period, from, to) {
    const rows = await getInsightsMetrics(funnel, from, to);
    if (rows.length === 0) return [];

    const bucketKey = (dateStr) => {
        if (period === 'month') return dateStr.substring(0, 7);            // YYYY-MM
        if (period === 'week') {
            // ISO-ish: week starts Monday in LA tz; use Sunday-anchored start for simplicity
            const d = new Date(dateStr + 'T12:00:00Z');
            const day = d.getUTCDay(); // 0=Sun
            const diff = -day;          // shift back to Sunday
            d.setUTCDate(d.getUTCDate() + diff);
            return d.toISOString().slice(0, 10);                           // YYYY-MM-DD (Sunday)
        }
        return dateStr;
    };

    const buckets = new Map();
    const ADDITIVE = ['fb_spend','fb_link_clicks',...eventCols(funnel),...purchaseSubCols(funnel),...milestoneCols(funnel),'total_purchases'];

    for (const r of rows) {
        const k = bucketKey(r.date);
        if (!buckets.has(k)) {
            const init = { period_start: k, days: 0 };
            ADDITIVE.forEach(c => init[c] = 0);
            buckets.set(k, init);
        }
        const b = buckets.get(k);
        b.days++;
        ADDITIVE.forEach(c => b[c] += Number(r[c]) || 0);
    }

    return [...buckets.values()]
        .sort((a, b) => b.period_start.localeCompare(a.period_start))
        .map(b => ({
            ...b,
            cpa:          b.total_purchases > 0 ? b.fb_spend / b.total_purchases : null,
            cost_per_reg: b.registrations > 0   ? b.fb_spend / b.registrations   : null,
            landing_cvr:  b.fb_link_clicks > 0  ? b.registrations / b.fb_link_clicks * 100 : null,
            attendance:   b.registrations > 0   ? b.attended / b.registrations * 100       : null,
            cta_view:     (b.attended + b.replays) > 0 ? b.viewedcta / (b.attended + b.replays) * 100 : null,
            cta_click:    b.viewedcta > 0       ? b.clickedcta / b.viewedcta * 100         : null,
            conversion:   b.clickedcta > 0      ? b.total_purchases / b.clickedcta * 100   : null,
        }));
}

// Side-by-side comparison of two date ranges with totals and deltas.
async function compareInsightsPeriods(funnel, aFrom, aTo, bFrom, bTo) {
    const [a, b] = await Promise.all([
        getInsightsMetrics(funnel, aFrom, aTo),
        getInsightsMetrics(funnel, bFrom, bTo),
    ]);

    const ADDITIVE = ['fb_spend','fb_link_clicks',...eventCols(funnel),...purchaseSubCols(funnel),'total_purchases'];
    const sumOf = (rows) => {
        const t = { days: rows.length };
        ADDITIVE.forEach(c => t[c] = rows.reduce((s, r) => s + (Number(r[c]) || 0), 0));
        t.cpa = t.total_purchases > 0 ? t.fb_spend / t.total_purchases : null;
        t.landing_cvr = t.fb_link_clicks > 0 ? t.registrations / t.fb_link_clicks * 100 : null;
        t.attendance  = t.registrations > 0  ? t.attended / t.registrations * 100 : null;
        t.cta_click   = t.viewedcta > 0      ? t.clickedcta / t.viewedcta * 100 : null;
        t.conversion  = t.clickedcta > 0     ? t.total_purchases / t.clickedcta * 100 : null;
        return t;
    };

    const period_a = sumOf(a);
    const period_b = sumOf(b);

    const delta = {};
    [...ADDITIVE, 'cpa', 'landing_cvr', 'attendance', 'cta_click', 'conversion'].forEach(k => {
        const av = period_a[k];
        const bv = period_b[k];
        if (av == null || bv == null) { delta[k] = null; return; }
        delta[k] = {
            absolute: av - bv,
            pct_change: bv !== 0 ? ((av - bv) / Math.abs(bv)) * 100 : null,
        };
    });

    return {
        period_a: { from: aFrom, to: aTo, ...period_a },
        period_b: { from: bFrom, to: bTo, ...period_b },
        delta,
    };
}

// Per-day event counts for a date range, queried fresh from DB (no PII).
async function getInsightsEventCounts(funnel, from, to, eventType) {
    const supabase = clientFor(funnel);
    let q = supabase.from('events').select('event_type, event_time');
    if (from) q = q.gte('event_time', from + 'T00:00:00-08:00');
    if (to)   q = q.lt('event_time', to + 'T00:00:00-08:00' /* exclusive next day */);
    if (eventType) q = q.eq('event_type', eventType);
    q = q.limit(50000);

    const { data, error } = await q;
    if (error) throw error;

    const counts = {};
    (data || []).forEach(e => {
        const laDate = new Date(e.event_time).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
        counts[laDate] = counts[laDate] || {};
        counts[laDate][e.event_type] = (counts[laDate][e.event_type] || 0) + 1;
    });
    return counts;
}

// Compact, cached CRM/journey rollups so common journey + webinar-timing questions
// answer straight from the system prompt with no extra egress. Each query aggregates
// inside Postgres (via the read-only ai_run_sql RPC) and returns only a handful of
// rows. Refreshed on the same cadence/invalidation as the metrics cache.
async function getInsightsJourneyDigest(funnel) {
    const bucket = getCacheBucket(funnel);
    const now = Date.now();
    if (bucket.journeyDigest && (now - (bucket.journeyDigestAt || 0)) < cache.insightsTTL) {
        return bucket.journeyDigest;
    }
    const supabase = clientFor(funnel);
    const q = async (query) => {
        const { data } = await supabase.rpc('ai_run_sql', { query });
        return Array.isArray(data) ? data : [];  // ai_run_sql returns {error} (not an array) if a table is absent
    };
    const [funnelStages, webinarSlots, regsByDayOfWeek, purchasesBySource] = await Promise.all([
        q("SELECT stage, count(*)::int AS people FROM crm_people GROUP BY 1 ORDER BY people DESC"),
        q("SELECT metadata->>'webinar_datetime_utc' AS slot, count(*)::int AS regs FROM events WHERE event_type='registrations' AND metadata->>'webinar_datetime_utc' IS NOT NULL GROUP BY 1 ORDER BY regs DESC LIMIT 12"),
        q("SELECT trim(to_char(event_time AT TIME ZONE 'America/Los_Angeles','Day')) AS dow, count(*)::int AS regs FROM events WHERE event_type='registrations' GROUP BY 1 ORDER BY regs DESC"),
        q("SELECT coalesce(metadata->>'source','(unknown)') AS source, count(*)::int AS purchases FROM events WHERE event_type='purchases' GROUP BY 1 ORDER BY purchases DESC"),
    ]);
    const digest = { funnelStages, webinarSlots, regsByDayOfWeek, purchasesBySource };
    bucket.journeyDigest = digest;
    bucket.journeyDigestAt = now;
    return digest;
}

// Full funnel as DISTINCT PEOPLE per stage, with stage-to-stage conversion and
// drop-off. Optional date range (by event_time, LA tz). Aggregated in Postgres.
async function getJourneyFunnel(funnel, from, to) {
    const supabase = clientFor(funnel);
    let where = 'email IS NOT NULL';
    if (from) where += ` AND event_time >= '${String(from).replace(/'/g, '')}T00:00:00-08:00'`;
    if (to)   where += ` AND event_time < ('${String(to).replace(/'/g, '')}T00:00:00-08:00'::timestamptz + interval '1 day')`;
    const sql = `SELECT
        count(DISTINCT email) FILTER (WHERE event_type='registrations') AS registered,
        count(DISTINCT email) FILTER (WHERE event_type='attended')      AS attended,
        count(DISTINCT email) FILTER (WHERE event_type='replays')       AS watched_replay,
        count(DISTINCT email) FILTER (WHERE event_type='viewedcta')     AS saw_cta,
        count(DISTINCT email) FILTER (WHERE event_type='clickedcta')    AS clicked_cta,
        count(DISTINCT email) FILTER (WHERE event_type='purchases')     AS purchased
      FROM events WHERE ${where}`;
    const { data } = await supabase.rpc('ai_run_sql', { query: sql });
    const row = (Array.isArray(data) && data[0]) ? data[0] : {};
    const n = (v) => Number(v) || 0;
    const pct = (a, b) => (b > 0 ? Math.round((a / b) * 1000) / 10 : null);
    const reg = n(row.registered);
    return {
        date_from: from || null, date_to: to || null,
        stages: {
            registered: reg, attended: n(row.attended), watched_replay: n(row.watched_replay),
            saw_cta: n(row.saw_cta), clicked_cta: n(row.clicked_cta), purchased: n(row.purchased),
        },
        conversion_pct: {
            registered_to_attended: pct(n(row.attended), reg),
            attended_to_saw_cta: pct(n(row.saw_cta), n(row.attended)),
            saw_to_clicked_cta: pct(n(row.clicked_cta), n(row.saw_cta)),
            clicked_to_purchase: pct(n(row.purchased), n(row.clicked_cta)),
            registered_to_purchase: pct(n(row.purchased), reg),
        },
    };
}

// A/B split-test funnel: distinct people per stage, broken down by variant
// (A / B / undetected), with stage-to-stage conversion %. Attribution mirrors the
// dashboard (buildVariantResolver): own-tag-first (registrations + Stealth-stamped
// downstream), untagged registration → undetected, untagged downstream inherits the
// registrant's variant forward-only (email→phone). Honors the A/B test start cutoff:
// events before it (pre-launch test traffic) are 'undetected'. Optional date range
// filters which EVENTS count.
async function getVariantFunnel(funnel, from, to) {
    const supabase = clientFor(funnel);
    const abCutoff = await getAbTestStart(funnel);
    const cutoffIso = abCutoff ? new Date(abCutoff).toISOString() : null;
    const regCutoff = cutoffIso ? ` AND event_time >= '${cutoffIso}'` : '';
    const evCutoffCase = cutoffIso ? `WHEN e.event_time < '${cutoffIso}' THEN 'undetected'\n                   ` : '';
    // Manual sale→registrant links, inlined as a VALUES CTE (no dependency on the
    // table existing) so an event's email canonicalizes to its linked registrant.
    const aliasEntries = Object.entries(await getCombinedAliases(funnel));
    const linksPrefix = aliasEntries.length
        ? `links(alias, canon) AS (VALUES ${aliasEntries.map(([a, c]) => `('${a.replace(/'/g, "''")}','${c.replace(/'/g, "''")}')`).join(', ')}),\n    `
        : '';
    const canonEmail = aliasEntries.length
        ? `coalesce((SELECT canon FROM links WHERE alias = lower(e.email)), lower(e.email))`
        : `lower(e.email)`;
    let evWhere = '(e.email IS NOT NULL OR e.phone IS NOT NULL)';
    if (from) evWhere += ` AND e.event_time >= '${String(from).replace(/'/g, '')}T00:00:00-08:00'`;
    if (to)   evWhere += ` AND e.event_time < ('${String(to).replace(/'/g, '')}T00:00:00-08:00'::timestamptz + interval '1 day')`;
    // last-10-digits phone key (NULL if <10 digits) — mirrors normalizePhoneKey()
    const phoneKey = (col) => `(CASE WHEN length(regexp_replace(coalesce(${col},''),'[^0-9]','','g')) >= 10 THEN right(regexp_replace(coalesce(${col},''),'[^0-9]','','g'),10) END)`;
    // Person key for distinct counting: email if present, else phone (matches the
    // dashboard's email||phone dedup key so phone-only buyers are still counted).
    const personKey = `coalesce(nullif(${canonEmail},''), ${phoneKey('e.phone')})`;
    const sql = `WITH ${linksPrefix}tc_phone AS (
        -- email → a shumard-tracked phone (so events with no phone of their own still match)
        SELECT DISTINCT ON (lower(email)) lower(email) AS email_key, ${phoneKey('phone')} AS phone_key
        FROM tracking_contacts
        WHERE email IS NOT NULL AND ${phoneKey('phone')} IS NOT NULL
        ORDER BY lower(email)
    ), reg_v AS (
        SELECT lower(r.email) AS email_key,
               coalesce(${phoneKey('r.phone')}, rtc.phone_key) AS phone_key,
               upper(trim(r.metadata->>'variant')) AS variant, r.event_time
        FROM events r
        LEFT JOIN tc_phone rtc ON rtc.email_key = lower(r.email)
        WHERE r.event_type='registrations'
          AND upper(trim(coalesce(r.metadata->>'variant',''))) IN (${VARIANT_SQL_LIST})${regCutoff}
    ), email_map AS (
        SELECT DISTINCT ON (email_key) email_key, variant, event_time AS since FROM reg_v
        WHERE email_key IS NOT NULL AND email_key <> '' ORDER BY email_key, event_time ASC
    ), phone_map AS (
        SELECT DISTINCT ON (phone_key) phone_key, variant, event_time AS since FROM reg_v
        WHERE phone_key IS NOT NULL ORDER BY phone_key, event_time ASC
    ), ev AS (
        SELECT e.event_type, ${personKey} AS person_key,
               CASE
                   ${evCutoffCase}-- 1) the event's OWN tag wins (any type — Stealth stamps downstream too)
                   WHEN upper(trim(coalesce(e.metadata->>'variant',''))) IN (${VARIANT_SQL_LIST})
                        THEN upper(trim(e.metadata->>'variant'))
                   -- 2) an untagged registration never inherits
                   WHEN e.event_type = 'registrations' THEN 'undetected'
                   -- 3) untagged downstream: inherit via email then phone (own, then the
                   --    shumard-tracked phone for this email), FORWARD-ONLY
                   WHEN em.variant IS NOT NULL AND e.event_time >= em.since THEN em.variant
                   WHEN pm.variant IS NOT NULL AND e.event_time >= pm.since THEN pm.variant
                   ELSE 'undetected'
               END AS variant
        FROM events e
        LEFT JOIN email_map em ON em.email_key = ${canonEmail}
        LEFT JOIN tc_phone etc ON etc.email_key = lower(e.email)
        LEFT JOIN phone_map pm ON pm.phone_key = coalesce(${phoneKey('e.phone')}, etc.phone_key)
        WHERE ${evWhere}
    )
    SELECT variant,
        count(DISTINCT person_key) FILTER (WHERE event_type='registrations') AS registered,
        count(DISTINCT person_key) FILTER (WHERE event_type='attended')      AS attended,
        count(DISTINCT person_key) FILTER (WHERE event_type='replays')       AS watched_replay,
        count(DISTINCT person_key) FILTER (WHERE event_type='viewedcta')     AS saw_cta,
        count(DISTINCT person_key) FILTER (WHERE event_type='clickedcta')    AS clicked_cta,
        count(DISTINCT person_key) FILTER (WHERE event_type='purchases')     AS purchased
      FROM ev GROUP BY variant`;
    const { data } = await supabase.rpc('ai_run_sql', { query: sql });
    const rows = Array.isArray(data) ? data : [];
    const n = (v) => Number(v) || 0;
    const pct = (a, b) => (b > 0 ? Math.round((a / b) * 1000) / 10 : null);
    const build = (row) => {
        const reg = n(row.registered);
        return {
            stages: {
                registered: reg, attended: n(row.attended), watched_replay: n(row.watched_replay),
                saw_cta: n(row.saw_cta), clicked_cta: n(row.clicked_cta), purchased: n(row.purchased),
            },
            conversion_pct: {
                registered_to_attended: pct(n(row.attended), reg),
                attended_to_saw_cta: pct(n(row.saw_cta), n(row.attended)),
                saw_to_clicked_cta: pct(n(row.clicked_cta), n(row.saw_cta)),
                clicked_to_purchase: pct(n(row.purchased), n(row.clicked_cta)),
                registered_to_purchase: pct(n(row.purchased), reg),
            },
        };
    };
    const variants = {};
    for (const v of VARIANT_BUCKETS) {
        variants[v] = build(rows.find(r => r.variant === v) || {});
    }
    // Headline A-vs-B comparison on the registered→purchase rate (the bottom-line
    // metric for a split test). Only meaningful when both variants have registrants.
    const aRate = variants.A.conversion_pct.registered_to_purchase;
    const bRate = variants.B.conversion_pct.registered_to_purchase;
    let comparison = null;
    if (aRate !== null && bRate !== null) {
        comparison = {
            metric: 'registered_to_purchase_pct',
            A: aRate, B: bRate,
            absolute_diff_pts: Math.round((aRate - bRate) * 10) / 10,
            relative_lift_pct: bRate > 0 ? Math.round(((aRate - bRate) / bRate) * 1000) / 10 : null,
            leader: aRate === bRate ? 'tie' : (aRate > bRate ? 'A' : 'B'),
        };
    }
    return {
        date_from: from || null, date_to: to || null,
        variants,
        comparison,
        note: "Attribution rules: (1) any event with its OWN metadata.variant ('A'/'B') uses it — registrations AND downstream events (Stealth stamps the variant on attended/CTA/purchase too); a third page is 'C'. (2) An untagged registration is 'undetected' and is NEVER back-filled. (3) An untagged downstream event inherits the registrant's variant via email then phone (last-10-digits), but FORWARD-ONLY — only if it occurred at/after the variant was assigned; events predating the person's experiment entry, and purchases whose checkout email/phone never matched a tagged registration, are 'undetected'. FB spend and reg-page link clicks have NO variant dimension — do NOT compute cost-per-variant (cost/reg, CPA, ROAS) from a single variant's counts.",
    };
}

// Live data dictionary so the AI knows the FULL shape of the journey data without
// guessing: table columns, the inventory of events.metadata keys (+ sample values),
// and the enum-ish values actually in use (event types, purchase sources, stages,
// tags) plus totals and date range. Cached on the metrics cadence.
async function getJourneyDataDictionary(funnel) {
    const bucket = getCacheBucket(funnel);
    const now = Date.now();
    if (bucket.dataDictionary && (now - (bucket.dataDictionaryAt || 0)) < cache.insightsTTL) {
        return bucket.dataDictionary;
    }
    const supabase = clientFor(funnel);
    const q = async (query) => { const { data } = await supabase.rpc('ai_run_sql', { query }); return Array.isArray(data) ? data : []; };
    const [eventTypes, metadataKeys, purchaseSources, stages, tags, totals] = await Promise.all([
        q("SELECT event_type, count(*)::int AS count FROM events GROUP BY 1 ORDER BY count DESC"),
        q("SELECT k AS key, count(*)::int AS occurrences, (array_agg(DISTINCT left(v, 80)))[1:4] AS sample_values FROM events e, LATERAL jsonb_each_text(e.metadata) AS kv(k, v) WHERE jsonb_typeof(e.metadata) = 'object' GROUP BY k ORDER BY occurrences DESC"),
        q("SELECT coalesce(metadata->>'source', '(unknown)') AS source, count(*)::int AS purchases FROM events WHERE event_type='purchases' GROUP BY 1 ORDER BY purchases DESC"),
        q("SELECT stage, count(*)::int AS people FROM crm_people GROUP BY 1 ORDER BY people DESC"),
        q("SELECT t AS tag, count(*)::int AS contacts FROM tracking_contacts, unnest(tags) AS t GROUP BY 1 ORDER BY contacts DESC LIMIT 50"),
        q("SELECT (SELECT count(*) FROM events)::int AS total_events, (SELECT count(*) FROM crm_people)::int AS total_people, (SELECT count(*) FROM crm_people WHERE is_tracked)::int AS tracked_people, (SELECT count(*) FROM crm_people WHERE NOT is_tracked)::int AS legacy_people, (SELECT min(event_time) FROM events) AS earliest_event, (SELECT max(event_time) FROM events) AS latest_event"),
    ]);
    const salesPages = await getSalesPageMap(funnel); // { "<url>": "<label>" }
    const dict = {
        tables: {
            events: 'id, event_type, name, email, phone, metadata (jsonb), event_time, created_at — one row per funnel action',
            crm_people: 'email, name, phone, contact_id, is_tracked, stage, has_registration, has_attended, has_replay, has_viewedcta, has_clickedcta, has_purchase, event_count, attribution (jsonb), tags, first_seen, last_activity — one row per person (by email)',
            tracking_contacts: 'contact_id, session_id, client_ip, name, email, phone, attribution (jsonb), tags, merged_into, merged_children, created_at, updated_at — shumard.js identities',
            tracking_page_visits: 'id, contact_id, session_id, current_url, referrer_url, page_title, attribution, timestamp — every page view',
            tracking_tag_events: 'id, contact_id, tag, current_url, timestamp — funnel tag fires',
            ...(AVATAR_ENABLED ? { contact_demographics: 'email (pk, lowercased), found, gender, date_of_birth, age, city, state, matched_email, fetched_at — cached patient-intake demographics; populated lazily by get_customer_avatar; filter found=true for joins; ages <18/>105 are bad intake DOBs' } : {}),
        },
        event_types: eventTypes,
        events_metadata_keys: metadataKeys,
        purchase_sources: purchaseSources,
        crm_stages: stages,
        tracking_tags: tags,
        sales_pages: salesPages,
        totals: totals[0] || {},
        notes: [
            "events.metadata.variant ('A', 'B' or 'C' — one letter per registration page) is the split-test bucket. Attribution: (1) any event with its OWN variant tag uses it — registrations AND downstream events, since Stealth now stamps it on attended/CTA/purchase; (2) an untagged registration is 'undetected' and is NEVER back-filled; (3) an untagged downstream event inherits the registrant's variant via email then phone (last-10-digits), FORWARD-ONLY — only if it occurred at/after the variant was assigned. Pre-experiment events and unmatched purchases are 'undetected'.",
            "For A/B counts/conversions use get_variant_funnel; for the LIST of people in a variant use get_journey_segment (variant:'A'). A naive `WHERE metadata->>'variant'='A'` is fine for registration ROWS but undercounts downstream events that were untagged and inherited.",
            "FB spend (daily_metrics.fb_spend) and reg-page link clicks (fb_link_clicks) have NO variant dimension — FB reports them at account/day level — so cost-per-variant (cost/reg, CPA, ROAS) is NOT computable per A/B variant.",
            "sales_pages maps each named sales/checkout page to the URL where its visits land in tracking_page_visits.current_url. To count how many people hit a sales page, use get_sales_page_visits (it collapses stitched identities to distinct people) rather than a raw COUNT — a naive count of tracking_page_visits would double-count stitched contacts and miss the page→label naming.",
        ],
    };
    bucket.dataDictionary = dict;
    bucket.dataDictionaryAt = now;
    return dict;
}

// List PEOPLE matching journey criteria (stage filters + optional webinar slot /
// purchase source / registration date range). Builds SQL from structured params,
// escapes interpolated strings, and routes through the read-only guard. Returns PII
// for the matched people, capped (default 100, max 500).
const JOURNEY_STAGE_COL = {
    registration: 'has_registration', registered: 'has_registration',
    attended: 'has_attended', attendance: 'has_attended',
    replay: 'has_replay', replays: 'has_replay',
    viewedcta: 'has_viewedcta', saw_cta: 'has_viewedcta', viewed_cta: 'has_viewedcta',
    clickedcta: 'has_clickedcta', clicked_cta: 'has_clickedcta',
    purchase: 'has_purchase', purchased: 'has_purchase', buyer: 'has_purchase',
};
async function getJourneySegment(funnel, params) {
    const p = params || {};
    const esc = (v) => String(v).replace(/['\\;]/g, '').slice(0, 120);   // strip quotes/semicolons/backslashes
    const mapStage = (s) => JOURNEY_STAGE_COL[String(s).toLowerCase().trim()];
    const conds = ['TRUE'];
    for (const s of (Array.isArray(p.reached_stages) ? p.reached_stages : [])) { const c = mapStage(s); if (c) conds.push(c); }
    for (const s of (Array.isArray(p.not_reached_stages) ? p.not_reached_stages : [])) { const c = mapStage(s); if (c) conds.push(`NOT ${c}`); }
    if (p.webinar_slot) conds.push(`email_key IN (SELECT lower(email) FROM events WHERE event_type='registrations' AND metadata->>'webinar_datetime_utc' ILIKE '%${esc(p.webinar_slot)}%' AND email IS NOT NULL)`);
    if (p.purchase_source) conds.push(`email_key IN (SELECT lower(email) FROM events WHERE event_type='purchases' AND metadata->>'source' ILIKE '${esc(p.purchase_source)}' AND email IS NOT NULL)`);
    if (p.variant && isVariant(String(p.variant).toUpperCase())) {
        const vv = String(p.variant).toUpperCase();
        conds.push(`email_key IN (SELECT lower(email) FROM events WHERE event_type='registrations' AND upper(trim(coalesce(metadata->>'variant',''))) = '${vv}' AND email IS NOT NULL)`);
    }
    const dfrom = /^\d{4}-\d{2}-\d{2}$/.test(p.registered_from || '') ? p.registered_from : null;
    const dto = /^\d{4}-\d{2}-\d{2}$/.test(p.registered_to || '') ? p.registered_to : null;
    if (dfrom || dto) {
        let sub = "SELECT lower(email) FROM events WHERE event_type='registrations' AND email IS NOT NULL";
        if (dfrom) sub += ` AND event_time >= '${dfrom}T00:00:00-08:00'`;
        if (dto) sub += ` AND event_time < ('${dto}T00:00:00-08:00'::timestamptz + interval '1 day')`;
        conds.push(`email_key IN (${sub})`);
    }
    const limit = Math.min(Math.max(parseInt(p.limit, 10) || 100, 1), 500);
    const sql = `SELECT email, name, phone, stage, event_count, is_tracked, last_activity FROM crm_people WHERE ${conds.join(' AND ')} ORDER BY last_activity DESC NULLS LAST LIMIT ${limit}`;
    const result = await runReadOnlySQL(funnel, sql);
    if (result.error) return result;
    const rows = result.rows || [];
    return { count: rows.length, truncated: rows.length >= limit, filters: p, people: rows };
}

// Sales/checkout-page visits per NAMED page, from shumard pageviews. `people` counts
// DISTINCT STITCHED people (a stitched person's merged children point at the root via
// merged_into, so coalesce(merged_into, contact_id) collapses them to one). `visits` is
// raw rows. Page matching is path-only (query strings stripped). Optional date range
// (LA calendar days, inclusive) and optional `page` filter (a label like "Sales B" or a
// full URL). Returns { pages:[{label,url,people,visits}], date_range }.
async function getSalesPageVisits(funnel, params = {}) {
    const map = await getSalesPageMap(funnel);
    const entries = Object.entries(map); // [url, label]
    // Optional page filter: match a label (case-insensitive) or an exact URL.
    let chosen = entries;
    if (params.page) {
        const want = String(params.page).trim().toLowerCase();
        chosen = entries.filter(([url, label]) => label.toLowerCase() === want || url.toLowerCase() === want);
        if (!chosen.length) return { error: `No configured sales page matches "${params.page}". Known: ${entries.map(([, l]) => l).join(', ')}` };
    }
    const esc = (s) => String(s).replace(/'/g, "''");
    const urlList = chosen.map(([url]) => `'${esc(url)}'`).join(',');
    const conds = [`split_part(v.current_url,'?',1) IN (${urlList})`];
    if (params.date_from) conds.push(`(v.timestamp AT TIME ZONE 'America/Los_Angeles')::date >= '${esc(params.date_from)}'`);
    if (params.date_to)   conds.push(`(v.timestamp AT TIME ZONE 'America/Los_Angeles')::date <= '${esc(params.date_to)}'`);
    // `people` = all distinct tracked visitors (incl. anonymous contacts with no email).
    // `identified` = those whose person (root contact) carries an email — i.e. the ones
    // that appear as a row in the CRM people list (crm_people is keyed by email). The two
    // differ when anonymous visitors reach the page without ever identifying themselves.
    const sql = `WITH visits AS (
        SELECT split_part(v.current_url,'?',1) AS url,
               coalesce(c.merged_into, v.contact_id) AS person
        FROM tracking_page_visits v
        LEFT JOIN tracking_contacts c ON c.contact_id = v.contact_id
        WHERE v.contact_id IS NOT NULL AND ${conds.join(' AND ')}
    )
    SELECT vi.url,
           count(*)::int AS visits,
           count(DISTINCT vi.person)::int AS people,
           count(DISTINCT vi.person) FILTER (WHERE rc.email IS NOT NULL)::int AS identified
    FROM visits vi
    LEFT JOIN tracking_contacts rc ON rc.contact_id = vi.person
    GROUP BY vi.url`;
    const result = await runReadOnlySQL(funnel, sql);
    if (result.error) return result;
    const byUrl = {};
    for (const r of (result.rows || [])) byUrl[r.url] = r;
    const pages = chosen.map(([url, label]) => ({
        label, url,
        people: byUrl[url]?.people || 0,
        identified: byUrl[url]?.identified || 0,
        visits: byUrl[url]?.visits || 0,
    })).sort((a, b) => b.people - a.people);
    return { pages, date_range: { from: params.date_from || null, to: params.date_to || null } };
}

// Strict read-only SQL guard. Allows a single SELECT or WITH ... SELECT, no
// DDL/DML keywords, no statement chaining. This is the primary defense; the
// DB function adds statement_timeout + row cap as belt-and-suspenders.
function isReadOnlySQL(sql) {
    if (typeof sql !== 'string') return false;
    const trimmed = sql.trim().replace(/;+\s*$/, ''); // strip trailing semicolons
    if (trimmed.length === 0) return false;
    if (trimmed.includes(';')) return false; // no statement chaining
    const lower = trimmed.toLowerCase();
    if (!lower.startsWith('select') && !lower.startsWith('with')) return false;
    // Block dangerous keywords as whole words. Conservative: rejects them
    // even in column/table names, which is fine for an analyst's tool.
    const dangerous = /\b(insert|update|delete|drop|alter|create|grant|revoke|truncate|copy|merge|do|call|vacuum|analyze|reindex|cluster|comment|listen|notify|reset|set\s+(?!local))\b/i;
    if (dangerous.test(lower)) return false;
    return true;
}

async function runReadOnlySQL(funnel, sql) {
    if (!isReadOnlySQL(sql)) {
        return { error: 'Query rejected: only single SELECT or WITH statements are allowed. No DDL/DML.' };
    }
    const supabase = clientFor(funnel);
    const { data, error } = await supabase.rpc('ai_run_sql', { query: sql });
    if (error) return { error: error.message };
    return { rows: data };
}

async function getInsightsCustomMetrics(funnel) {
    const supabase = clientFor(funnel);
    const { data } = await supabase.from('custom_metrics').select('name, formula, format, sort_order').order('sort_order', { ascending: true });
    return data || [];
}

async function loadMemory(funnel, userId) {
    const supabase = clientFor(funnel);
    const { data } = await supabase.from('ai_memory').select('key, value, updated_at').eq('user_id', userId).order('updated_at', { ascending: false });
    return data || [];
}

async function rememberFact(funnel, userId, key, value) {
    const supabase = clientFor(funnel);
    const { error } = await supabase
        .from('ai_memory')
        .upsert({ user_id: userId, key, value, updated_at: new Date().toISOString() }, { onConflict: 'user_id,key' });
    if (error) throw error;
    return { ok: true, key, value };
}

async function forgetFact(funnel, userId, key) {
    const supabase = clientFor(funnel);
    const { error } = await supabase.from('ai_memory').delete().eq('user_id', userId).eq('key', key);
    if (error) throw error;
    return { ok: true, key };
}

// ─── Customer avatar: patient-profile demographics ───────────────────────────
// Aggregated demographic "avatar" (gender / age / location) for a funnel
// segment. Per-email profiles come from the CP4L1 patient-profile service and
// are cached in contact_demographics: found rows forever (demographics don't
// change), not-found rows retried after 7 days (patients onboard later). When
// the funnel email itself has no profile, identity-linked alternates are tried
// (a buyer's portal login can differ from their checkout email).

const AVATAR_NOT_FOUND_RETRY_MS = 7 * 24 * 60 * 60 * 1000;
const AVATAR_FETCH_CONCURRENCY = 8;
// Segment ceiling (most-recent people kept when hit) and the per-call budget
// of NEW profile-service fetches: a cold multi-thousand segment enriches over
// successive calls (profiles_pending) instead of blowing the chat deadline.
// Segments resolve via paginated direct queries — NOT ai_run_sql, whose
// 500-row cap is a guard for the SQL escape hatch, not a segment limit.
const AVATAR_MAX_SEGMENT = 2500;
const AVATAR_FETCH_BUDGET = 1000;
const AVATAR_JOINABLE_EVENTS = new Set(['purchases', 'registrations', 'attended', 'replays', 'viewedcta', 'clickedcta']);

async function fetchPatientProfile(email) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 8000);
    try {
        const res = await fetch(`${PATIENT_PROFILE_URL}?email=${encodeURIComponent(email)}`, {
            headers: { 'X-API-Key': PATIENT_PROFILE_API_KEY },
            signal: ctrl.signal,
        });
        if (res.status === 404) return { found: false };
        if (!res.ok) return { error: `patient-profile HTTP ${res.status}` };
        return { found: true, profile: await res.json() };
    } catch (e) {
        return { error: e.name === 'AbortError' ? 'patient-profile timeout' : e.message };
    } finally {
        clearTimeout(timer);
    }
}

// email → contact_demographics row for every email in the list, fetching and
// caching whatever isn't cached yet. Transient fetch errors are NOT cached
// (retried next call) and surface in fetch_errors.
async function getDemographicsForEmails(funnel, emails) {
    const sb = clientFor(funnel);
    const uniq = [...new Set(emails.map(e => String(e).toLowerCase().trim()).filter(e => e.includes('@')))];
    const records = new Map();
    for (let i = 0; i < uniq.length; i += 100) {
        const { data } = await sb.from('contact_demographics').select('*').in('email', uniq.slice(i, i + 100));
        for (const r of data || []) records.set(r.email, r);
    }
    const now = Date.now();
    const toFetchAll = uniq.filter(e => {
        const c = records.get(e);
        if (!c) return true;
        return !c.found && (now - new Date(c.fetched_at).getTime()) > AVATAR_NOT_FOUND_RETRY_MS;
    });
    const pending = Math.max(0, toFetchAll.length - AVATAR_FETCH_BUDGET);
    const toFetch = toFetchAll.slice(0, AVATAR_FETCH_BUDGET);

    let fetchErrors = 0;
    if (toFetch.length) {
        const links = await getIdentityLinks(funnel); // alias → canonical
        const reverse = {};
        for (const [a, c] of Object.entries(links)) if (!reverse[c]) reverse[c] = a;
        const rows = [];
        let idx = 0;
        await Promise.all(Array.from({ length: Math.min(AVATAR_FETCH_CONCURRENCY, toFetch.length) }, async () => {
            while (idx < toFetch.length) {
                const email = toFetch[idx++];
                let r = await fetchPatientProfile(email);
                let matched = email;
                if (!r.error && !r.found) {
                    const alt = links[email] || reverse[email];
                    if (alt) {
                        const r2 = await fetchPatientProfile(alt);
                        if (r2.found || r2.error) { r = r2; matched = alt; }
                    }
                }
                if (r.error) { fetchErrors++; continue; }
                const p = r.profile || {};
                rows.push({
                    email,
                    found: !!r.found,
                    gender: p.gender || null,
                    date_of_birth: p.date_of_birth || null,
                    age: (typeof p.age === 'number' && Number.isFinite(p.age)) ? p.age : null,
                    city: p.city || null,
                    state: p.state || null,
                    matched_email: r.found && matched !== email ? matched : null,
                    fetched_at: new Date().toISOString(),
                });
            }
        }));
        for (let i = 0; i < rows.length; i += 100) {
            const chunk = rows.slice(i, i + 100);
            const { error } = await sb.from('contact_demographics').upsert(chunk, { onConflict: 'email' });
            if (error) console.warn(`⚠️ Avatar[${funnel}]: cache upsert failed:`, error.message);
            for (const row of chunk) records.set(row.email, row);
        }
        if (fetchErrors) console.warn(`⚠️ Avatar[${funnel}]: ${fetchErrors}/${toFetch.length} profile fetches failed (will retry next call)`);
    }
    return { records, fetched_now: toFetch.length - fetchErrors, fetch_errors: fetchErrors, pending };
}

// UTC instants for an inclusive LA calendar-day range (DST-correct — reuses
// the worker's LA wall-time parser). Either side optional.
function laRangeUtc(dateFrom, dateTo) {
    const out = {};
    if (dateFrom) out.gte = parseWorkerDatetime(`${dateFrom} 00:00`).toISOString();
    if (dateTo) {
        const next = new Date(new Date(`${dateTo}T12:00:00Z`).getTime() + 86400000).toISOString().slice(0, 10);
        out.lt = parseWorkerDatetime(`${next} 00:00`).toISOString();
    }
    return out;
}

// Distinct lowercased emails for an event segment, newest-first, via paginated
// direct queries (no 500-row RPC cap). Stops at `max` distinct emails.
async function avatarEventEmails(funnel, eventType, dateFrom, dateTo, purchaseSource, max) {
    const sb = clientFor(funnel);
    const { gte, lt } = laRangeUtc(dateFrom, dateTo);
    const set = new Set();
    for (let from = 0; ; from += 1000) {
        let q = sb.from('events').select('email').eq('event_type', eventType)
            .not('email', 'is', null).neq('email', '')
            .order('event_time', { ascending: false }).range(from, from + 999);
        if (gte) q = q.gte('event_time', gte);
        if (lt) q = q.lt('event_time', lt);
        if (purchaseSource) q = q.eq('metadata->>source', purchaseSource);
        const { data, error } = await q;
        if (error) throw new Error(error.message);
        for (const r of data || []) {
            const e = String(r.email).toLowerCase().trim();
            if (e.includes('@') && set.size < max) set.add(e);
        }
        if (!data || data.length < 1000 || set.size >= max) break;
    }
    return [...set];
}

// Age TODAY, preferring date_of_birth (so cached rows never go stale) with the
// service-computed age as fallback. Callers decide plausibility.
function avatarAge(rec) {
    if (rec.date_of_birth) {
        const dob = new Date(String(rec.date_of_birth));
        if (!isNaN(dob.getTime())) {
            const nowD = new Date();
            let a = nowD.getUTCFullYear() - dob.getUTCFullYear();
            if (nowD.getUTCMonth() < dob.getUTCMonth() || (nowD.getUTCMonth() === dob.getUTCMonth() && nowD.getUTCDate() < dob.getUTCDate())) a--;
            return a;
        }
    }
    return (typeof rec.age === 'number') ? rec.age : null;
}

async function getCustomerAvatar(funnel, input) {
    if (!AVATAR_ENABLED) return { error: 'Patient-profile service not configured (PATIENT_PROFILE_URL / PATIENT_PROFILE_API_KEY)' };

    // Segment resolution — same shape as getGhlPipelineStatus, plus purchase_source
    // and journey-stage criteria (reached/not_reached → crm_people, like
    // get_journey_segment) so "avatar of attended-but-didn't-buy" is one call.
    let emails, segmentLabel;
    let segmentCapped = false;
    const stageFiltered = (Array.isArray(input.reached_stages) && input.reached_stages.length) || (Array.isArray(input.not_reached_stages) && input.not_reached_stages.length);
    const dateOk = d => /^\d{4}-\d{2}-\d{2}$/.test(d);
    if (input.date_from && !dateOk(input.date_from)) return { error: 'date_from must be YYYY-MM-DD' };
    if (input.date_to && !dateOk(input.date_to)) return { error: 'date_to must be YYYY-MM-DD' };
    if (Array.isArray(input.emails) && input.emails.length) {
        emails = [...new Set(input.emails.map(e => String(e).trim().toLowerCase()).filter(e => e.includes('@')))];
        if (emails.length > AVATAR_MAX_SEGMENT) { emails = emails.slice(0, AVATAR_MAX_SEGMENT); segmentCapped = true; }
        segmentLabel = `explicit list (${emails.length} emails)`;
    } else if (stageFiltered) {
        const mapStage = (s) => JOURNEY_STAGE_COL[String(s).toLowerCase().trim()];
        const bad = [];
        const reached = (input.reached_stages || []).map(s => { const c = mapStage(s); if (!c) bad.push(s); return c; }).filter(Boolean);
        const notReached = (input.not_reached_stages || []).map(s => { const c = mapStage(s); if (!c) bad.push(s); return c; }).filter(Boolean);
        if (bad.length) return { error: `Unknown stage(s): ${bad.join(', ')}. Valid: registration, attended, replay, viewedcta/saw_cta, clickedcta/clicked_cta, purchase` };
        try {
            // Restriction sets resolved first: for stage segments the date range
            // means WHEN THEY REGISTERED (the segment is people, not events).
            const regSet = (input.date_from || input.date_to)
                ? new Set(await avatarEventEmails(funnel, 'registrations', input.date_from || null, input.date_to || null, null, 1000000)) : null;
            const srcSet = input.purchase_source
                ? new Set(await avatarEventEmails(funnel, 'purchases', null, null, input.purchase_source, 1000000)) : null;
            const sb = clientFor(funnel);
            const set = new Set();
            for (let from = 0; ; from += 1000) {
                let q = sb.from('crm_people').select('email').order('last_activity', { ascending: false, nullsFirst: false }).range(from, from + 999);
                for (const c of reached) q = q.eq(c, true);
                for (const c of notReached) q = q.eq(c, false);
                const { data, error } = await q;
                if (error) return { error: error.message };
                for (const r of data || []) {
                    const e = String(r.email || '').toLowerCase().trim();
                    if (!e.includes('@')) continue;
                    if (regSet && !regSet.has(e)) continue;
                    if (srcSet && !srcSet.has(e)) continue;
                    if (set.size < AVATAR_MAX_SEGMENT) set.add(e);
                }
                if (!data || data.length < 1000 || set.size >= AVATAR_MAX_SEGMENT) break;
            }
            emails = [...set];
        } catch (e) { return { error: e.message }; }
        segmentCapped = emails.length >= AVATAR_MAX_SEGMENT;
        segmentLabel = `journey segment: reached [${(input.reached_stages || []).join(', ') || 'any'}]${(input.not_reached_stages || []).length ? `, not reached [${input.not_reached_stages.join(', ')}]` : ''}${input.date_from || input.date_to ? `, registered ${input.date_from || '…'} → ${input.date_to || '…'}` : ''}`;
    } else {
        const eventType = String(input.event_type || 'purchases');
        if (!AVATAR_JOINABLE_EVENTS.has(eventType)) return { error: `event_type must be one of: ${[...AVATAR_JOINABLE_EVENTS].join(', ')}` };
        if (input.purchase_source && eventType !== 'purchases') return { error: 'purchase_source only applies to event_type "purchases"' };
        try {
            emails = await avatarEventEmails(funnel, eventType, input.date_from || null, input.date_to || null, input.purchase_source || null, AVATAR_MAX_SEGMENT);
        } catch (e) { return { error: e.message }; }
        segmentCapped = emails.length >= AVATAR_MAX_SEGMENT;
        segmentLabel = `${eventType}${input.purchase_source ? ` (${input.purchase_source})` : ''}${input.date_from || input.date_to ? ` ${input.date_from || '…'} → ${input.date_to || '…'}` : ' (all time)'}`;
    }
    if (!emails.length) return { segment: segmentLabel, segment_size: 0, note: 'No emails in this segment.' };

    const { records, fetched_now, fetch_errors, pending } = await getDemographicsForEmails(funnel, emails);
    const found = emails.map(e => records.get(e)).filter(r => r && r.found);

    const genders = {};
    const stateCounts = new Map();  // lower → { label, people }
    const cityCounts = new Map();   // "city|state" lower → { label, people }
    const ages = [];
    let ageMissing = 0, ageImplausible = 0;
    for (const r of found) {
        const g = (r.gender || '').trim().toLowerCase() || 'unknown';
        genders[g] = (genders[g] || 0) + 1;
        const a = avatarAge(r);
        if (a === null) ageMissing++;
        else if (a < 18 || a > 105) ageImplausible++; // garbage intake DOBs (e.g. DOB typed as today)
        else ages.push(a);
        const st = (r.state || '').trim();
        if (st) {
            const k = st.toLowerCase();
            const cur = stateCounts.get(k) || { state: st, people: 0 };
            cur.people++; stateCounts.set(k, cur);
        }
        const ct = (r.city || '').trim();
        if (ct) {
            const label = st ? `${ct}, ${st}` : ct;
            const k = label.toLowerCase();
            const cur = cityCounts.get(k) || { city: label, people: 0 };
            cur.people++; cityCounts.set(k, cur);
        }
    }
    ages.sort((x, y) => x - y);
    const AGE_BUCKETS = [['18-39', 18, 39], ['40-49', 40, 49], ['50-59', 50, 59], ['60-69', 60, 69], ['70-79', 70, 79], ['80+', 80, 200]];
    const buckets = {};
    for (const [label, lo, hi] of AGE_BUCKETS) {
        const n = ages.filter(a => a >= lo && a <= hi).length;
        if (n) buckets[label] = n;
    }

    const result = {
        READ_ME: 'Profiles come from the patient intake form (portal), keyed by email; identity-linked alternates were tried automatically. Coverage skews to actual patients/buyers: profiles_found/segment_size is the match rate, and people with NO profile are absent from every split below — never extrapolate the splits to them. Ages <18 or >105 are bad intake DOBs, excluded from age stats and counted in age.implausible_excluded.',
        segment: segmentLabel,
        segment_size: emails.length,
        ...(segmentCapped ? { segment_capped: `Segment exceeded ${AVATAR_MAX_SEGMENT} people — the MOST RECENT ${AVATAR_MAX_SEGMENT} were kept.` } : {}),
        profiles_found: found.length,
        coverage_pct: emails.length ? Math.round(found.length / emails.length * 1000) / 10 : 0,
        ...(fetched_now ? { newly_fetched: fetched_now } : {}),
        ...(pending ? { profiles_pending: pending, pending_note: `${pending} people in this segment have not been checked against the profile service yet (per-call fetch budget). Call get_customer_avatar again with the SAME arguments to continue — everything already fetched is cached, so repeat calls are fast. Until then, the splits cover only the people checked so far.` } : {}),
        ...(fetch_errors ? { fetch_errors_retry_next_call: fetch_errors } : {}),
        gender: genders,
        age: {
            known: ages.length,
            missing: ageMissing,
            implausible_excluded: ageImplausible,
            ...(ages.length ? {
                min: ages[0],
                median: ages[Math.floor(ages.length / 2)],
                average: Math.round(ages.reduce((s, a) => s + a, 0) / ages.length * 10) / 10,
                max: ages[ages.length - 1],
                buckets,
            } : {}),
        },
        top_states: [...stateCounts.values()].sort((a, b) => b.people - a.people).slice(0, 10),
        top_cities: [...cityCounts.values()].sort((a, b) => b.people - a.people).slice(0, 10),
    };
    // Optional funnel-position breakdown: the same segment split by each
    // person's FURTHEST stage (crm_people.stage), each bucket with a mini-avatar.
    // Answers "who are they AND how far did they get" in one call.
    if (input.group_by_stage) {
        const stageByEmail = new Map();
        for (let i = 0; i < emails.length; i += 100) {
            const { data } = await clientFor(funnel).from('crm_people').select('email, stage').in('email', emails.slice(i, i + 100));
            for (const r of data || []) stageByEmail.set(String(r.email).toLowerCase(), r.stage || 'lead');
        }
        const STAGE_ORDER = ['lead', 'registration', 'attended', 'replay', 'viewedcta', 'clickedcta', 'purchase', 'not_in_crm'];
        const groups = new Map();
        for (const e of emails) {
            const st = stageByEmail.get(e) || 'not_in_crm';
            if (!groups.has(st)) groups.set(st, []);
            groups.get(st).push(e);
        }
        result.funnel_stages = {};
        const keys = [...groups.keys()].sort((a, b) => {
            const ia = STAGE_ORDER.indexOf(a), ib = STAGE_ORDER.indexOf(b);
            return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
        });
        for (const st of keys) {
            const gEmails = groups.get(st);
            const gFound = gEmails.map(e => records.get(e)).filter(r => r && r.found);
            const g = { people: gEmails.length, with_profile: gFound.length };
            if (gFound.length) {
                const gg = {}; const ga = []; const gs = new Map();
                for (const r of gFound) {
                    const k = (r.gender || '').trim().toLowerCase() || 'unknown';
                    gg[k] = (gg[k] || 0) + 1;
                    const a = avatarAge(r);
                    if (a !== null && a >= 18 && a <= 105) ga.push(a);
                    const stt = (r.state || '').trim();
                    if (stt) {
                        const kk = stt.toLowerCase();
                        const cur = gs.get(kk) || { state: stt, people: 0 };
                        cur.people++; gs.set(kk, cur);
                    }
                }
                ga.sort((x, y) => x - y);
                g.gender = gg;
                if (ga.length) g.median_age = ga[Math.floor(ga.length / 2)];
                const topSt = [...gs.values()].sort((a, b) => b.people - a.people)[0];
                if (topSt) g.top_state = `${topSt.state} (${topSt.people})`;
            }
            result.funnel_stages[st] = g;
        }
        result.funnel_stages_note = 'Buckets are each person\'s FURTHEST stage — they sum to segment_size. Demographics inside a bucket cover only with_profile people.';
    }
    if (input.include_people) {
        result.people = found.slice(0, 100).map(r => ({
            email: r.email, gender: r.gender, age: avatarAge(r), city: r.city, state: r.state,
            ...(r.matched_email ? { matched_via: r.matched_email } : {}),
        }));
        if (found.length > 100) result.people_truncated = true;
    }
    return result;
}

// ─── Facebook Ads: live campaign/adset/ad reporting ──────────────────────────
// What's running RIGHT NOW and how it's delivering, straight from the Meta
// Marketing API (same System User token as the spend sync). Entity listing +
// per-entity insights over a date range in one call via field expansion, so
// zero-delivery entities still appear (insights: null). Responses cached 5 min
// per request signature. daily_metrics.fb_spend stays the canonical historical
// spend; this is the live structural/performance view.

const FB_ADS_CACHE_TTL_MS = 5 * 60 * 1000;
const _fbAdsCache = new Map(); // signature → { at, json }

async function fbGraphGet(pathOrUrl, params) {
    let url;
    if (String(pathOrUrl).startsWith('https://')) {
        url = new URL(pathOrUrl); // paging.next — already carries params + token
    } else {
        url = new URL(`https://graph.facebook.com/${process.env.FB_API_VERSION || 'v23.0'}/${pathOrUrl}`);
        for (const [k, v] of Object.entries(params || {})) url.searchParams.set(k, v);
        url.searchParams.set('access_token', process.env.FB_ACCESS_TOKEN);
    }
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 20000);
    try {
        const res = await fetch(url.toString(), { signal: ctrl.signal });
        const json = await res.json().catch(() => ({}));
        if (!res.ok || json.error) throw new Error(json?.error?.message || `Facebook API HTTP ${res.status}`);
        return json;
    } catch (e) {
        throw new Error(e.name === 'AbortError' ? 'Facebook API timeout' : e.message);
    } finally {
        clearTimeout(timer);
    }
}

const fbCents = (v) => (v === undefined || v === null || v === '') ? null : Math.round(parseInt(v, 10)) / 100;
const fbNum = (v) => (v === undefined || v === null) ? null : Number(v);
const fbRound2 = (v) => Math.round(v * 100) / 100;

const FB_BREAKDOWNS = ['age', 'gender', 'publisher_platform', 'platform_position', 'device_platform', 'country', 'region'];

// Meta's actions list holds 30+ overlapping action types (purchase ≈ omni_purchase
// ≈ offsite_conversion.fb_pixel_purchase). Keep only the canonical rollups so
// nothing double-counts.
const FB_ACTION_KEYS = {
    purchase: 'purchases',
    lead: 'leads',
    complete_registration: 'registrations',
    landing_page_view: 'landing_page_views',
    initiate_checkout: 'checkouts_started',
};
function fbConversions(ins, spendUsd) {
    const out = {};
    for (const a of ins.actions || []) {
        const key = FB_ACTION_KEYS[a.action_type];
        if (key) out[key] = (out[key] || 0) + Number(a.value || 0);
    }
    const tp = ins.video_thruplay_watched_actions?.[0];
    if (tp) out.thruplays = Number(tp.value || 0);
    if (spendUsd > 0) {
        if (out.purchases) out.cost_per_purchase_usd = fbRound2(spendUsd / out.purchases);
        if (out.leads) out.cost_per_lead_usd = fbRound2(spendUsd / out.leads);
        if (out.registrations) out.cost_per_registration_usd = fbRound2(spendUsd / out.registrations);
    }
    return Object.keys(out).length ? out : null;
}

// Ad set targeting, compacted: the audience definition without Meta's sprawl.
function fbTargeting(t) {
    if (!t) return null;
    const g = t.geo_locations || {};
    const aud = (t.custom_audiences || []).map(a => a.name).filter(Boolean);
    const excl = (t.excluded_custom_audiences || []).map(a => a.name).filter(Boolean);
    return {
        age: `${t.age_min || 18}-${!t.age_max || t.age_max >= 65 ? '65+' : t.age_max}`,
        gender: !t.genders?.length || (t.genders.includes(1) && t.genders.includes(2)) ? 'all' : t.genders.includes(1) ? 'male' : 'female',
        ...(g.countries?.length ? { countries: g.countries } : {}),
        ...(g.regions?.length ? { regions: g.regions.map(r => r.name).slice(0, 10) } : {}),
        ...(g.cities?.length ? { cities: g.cities.map(c => c.name).slice(0, 10) } : {}),
        ...(t.publisher_platforms?.length ? { platforms: t.publisher_platforms } : {}),
        ...(aud.length ? { custom_audiences: aud.slice(0, 6) } : {}),
        ...(excl.length ? { excluded_audiences: excl.slice(0, 6) } : {}),
    };
}

// Creative content, compacted: what the ad actually says and where it sends
// people. Dynamic creatives (asset_feed_spec) surface their variant texts too.
// Image/thumbnail URLs are omitted on purpose — huge signed URLs, no analytical value.
function fbCreative(c) {
    if (!c) return null;
    const oss = c.object_story_spec || {};
    const story = oss.link_data || oss.video_data || {};
    const cta = story.call_to_action || {};
    const afs = c.asset_feed_spec || {};
    const trunc = (s, n = 300) => s ? String(s).slice(0, n) : null;
    const media = oss.video_data ? 'video'
        : oss.link_data ? (oss.link_data.child_attachments?.length ? 'carousel' : 'image')
        : (afs.videos?.length ? 'video' : afs.images?.length ? 'image' : null);
    const out = {
        headline: c.title || story.name || afs.titles?.[0]?.text || null,
        body: trunc(c.body || story.message || afs.bodies?.[0]?.text),
        ...(cta.type ? { cta: cta.type } : {}),
        ...(cta.value?.link || story.link ? { destination: cta.value?.link || story.link } : {}),
        ...(media ? { media } : {}),
    };
    const altHeadlines = (afs.titles || []).slice(1, 4).map(t => t.text).filter(Boolean);
    const altBodies = (afs.bodies || []).slice(1, 3).map(b => trunc(b.text, 200)).filter(Boolean);
    if (altHeadlines.length) out.alt_headlines = altHeadlines;
    if (altBodies.length) out.alt_bodies = altBodies;
    return out;
}

async function getFbAds(funnel, input) {
    if (!FB_ADS_ENABLED) return { error: 'Facebook Ads not configured (FB_ACCESS_TOKEN)' };
    const adAccount = fbAccountFor(funnel);
    if (!adAccount) return { error: `The ${funnel} funnel has no Facebook ad account linked — an admin can set one on the funnel (New Funnel / funnel settings).` };

    const level = String(input.level || 'campaign');
    const EDGES = { campaign: 'campaigns', adset: 'adsets', ad: 'ads' };
    if (!EDGES[level]) return { error: 'level must be "campaign", "adset", or "ad"' };
    const status = String(input.status || 'active');
    const STATUS_SETS = {
        active: ['ACTIVE'],
        paused: ['PAUSED', 'CAMPAIGN_PAUSED', 'ADSET_PAUSED'],
        all: null,
    };
    if (!(status in STATUS_SETS)) return { error: 'status must be "active", "paused", or "all"' };

    const dateOk = d => /^\d{4}-\d{2}-\d{2}$/.test(d);
    const todayLA = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
    const weekAgoLA = new Date(Date.now() - 6 * 86400000).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
    const since = input.date_from || weekAgoLA;
    const until = input.date_to || todayLA;
    if (!dateOk(since) || !dateOk(until)) return { error: 'date_from/date_to must be YYYY-MM-DD' };

    const breakdown = input.breakdown ? String(input.breakdown) : null;
    if (breakdown && !FB_BREAKDOWNS.includes(breakdown)) return { error: `breakdown must be one of: ${FB_BREAKDOWNS.join(', ')}` };

    const FIELDS = {
        campaign: 'id,name,effective_status,objective,daily_budget,lifetime_budget,start_time,stop_time',
        adset: 'id,name,effective_status,campaign{name},daily_budget,lifetime_budget,optimization_goal,targeting{age_min,age_max,genders,geo_locations{countries,regions,cities},publisher_platforms,custom_audiences,excluded_custom_audiences}',
        ad: `id,name,effective_status,adset{name},campaign{name}${input.include_creative ? ',creative{title,body,object_story_spec,asset_feed_spec}' : ''}`,
    };
    // reach/frequency don't sum across breakdown segments — only request them unsplit.
    const INSIGHT_FIELDS = `impressions,clicks,inline_link_clicks,ctr,cpc,cpm,spend,actions,video_thruplay_watched_actions${breakdown ? '' : ',reach,frequency'}`;
    const fields = `${FIELDS[level]},insights.time_range({"since":"${since}","until":"${until}"})${breakdown ? `.breakdowns(${breakdown}).limit(50)` : ''}{${INSIGHT_FIELDS}}`;

    // parent_id scopes children: a campaign id for adsets/ads, or an adset id for ads.
    const edgeBase = input.parent_id ? `${String(input.parent_id).replace(/[^\d_]/g, '')}/${EDGES[level]}` : `${adAccount}/${EDGES[level]}`;

    // Funnels sharing an ad account only see their own campaigns (see fbCampaignsFor).
    const scope = fbCampaignsFor(funnel);
    const scopeFilter = scope ? { field: 'campaign.id', operator: scope.include ? 'IN' : 'NOT_IN', value: scope.include || scope.exclude } : null;

    const signature = `${edgeBase}|${status}|${since}|${until}|${input.include_creative ? 'c' : ''}|${breakdown || ''}|${scopeFilter ? JSON.stringify(scopeFilter) : ''}`;
    const hit = _fbAdsCache.get(signature);
    let raw;
    if (hit && Date.now() - hit.at < FB_ADS_CACHE_TTL_MS) {
        raw = hit.json;
    } else {
        const params = { fields, limit: '100' };
        const filtering = [];
        if (STATUS_SETS[status]) filtering.push({ field: 'effective_status', operator: 'IN', value: STATUS_SETS[status] });
        if (scopeFilter) filtering.push(scopeFilter);
        if (filtering.length) params.filtering = JSON.stringify(filtering);
        raw = [];
        let page = await fbGraphGet(edgeBase, params);
        for (let i = 0; i < 3; i++) {
            raw.push(...(page.data || []));
            if (!page.paging?.next || raw.length >= 300) break;
            page = await fbGraphGet(page.paging.next);
        }
        _fbAdsCache.set(signature, { at: Date.now(), json: raw });
        if (_fbAdsCache.size > 30) _fbAdsCache.delete(_fbAdsCache.keys().next().value); // bound the cache
    }

    const mapRow = (ins) => ({
        impressions: fbNum(ins.impressions),
        ...(ins.reach !== undefined ? { reach: fbNum(ins.reach) } : {}),
        ...(ins.frequency ? { frequency: fbRound2(Number(ins.frequency)) } : {}),
        clicks: fbNum(ins.clicks),
        link_clicks: fbNum(ins.inline_link_clicks),
        ctr_pct: ins.ctr ? fbRound2(Number(ins.ctr)) : null,
        cpc_usd: ins.cpc ? fbRound2(Number(ins.cpc)) : null,
        cpm_usd: ins.cpm ? fbRound2(Number(ins.cpm)) : null,
        spend_usd: fbNum(ins.spend),
        conversions: fbConversions(ins, Number(ins.spend) || 0),
    });

    let entities = raw.map(e => {
        const rows = e.insights?.data || [];
        let insights = null, bySegment;
        if (!breakdown) {
            if (rows[0]) insights = mapRow(rows[0]);
        } else if (rows.length) {
            // sum the segment rows for the entity summary, keep the split alongside
            const sum = { impressions: 0, clicks: 0, inline_link_clicks: 0, spend: 0, actions: [], video_thruplay_watched_actions: [] };
            for (const r of rows) {
                sum.impressions += Number(r.impressions) || 0;
                sum.clicks += Number(r.clicks) || 0;
                sum.inline_link_clicks += Number(r.inline_link_clicks) || 0;
                sum.spend += Number(r.spend) || 0;
                sum.actions.push(...(r.actions || []));
                if (r.video_thruplay_watched_actions?.[0]) sum.video_thruplay_watched_actions.push(...r.video_thruplay_watched_actions);
            }
            sum.video_thruplay_watched_actions = sum.video_thruplay_watched_actions.length
                ? [{ value: sum.video_thruplay_watched_actions.reduce((t, a) => t + (Number(a.value) || 0), 0) }]
                : [];
            sum.spend = fbRound2(sum.spend);
            if (sum.impressions > 0) { sum.ctr = sum.clicks / sum.impressions * 100; sum.cpm = sum.spend / sum.impressions * 1000; }
            if (sum.clicks > 0) sum.cpc = sum.spend / sum.clicks;
            insights = mapRow(sum);
            bySegment = rows.map(r => ({
                segment: r[breakdown],
                impressions: fbNum(r.impressions),
                clicks: fbNum(r.clicks),
                link_clicks: fbNum(r.inline_link_clicks),
                spend_usd: fbNum(r.spend),
                conversions: fbConversions(r, Number(r.spend) || 0),
            }));
        }
        return {
            id: e.id,
            name: e.name,
            status: e.effective_status,
            ...(e.objective ? { objective: e.objective } : {}),
            ...(e.optimization_goal ? { optimization_goal: e.optimization_goal } : {}),
            ...(e.campaign?.name ? { campaign: e.campaign.name } : {}),
            ...(e.adset?.name ? { adset: e.adset.name } : {}),
            ...(fbCents(e.daily_budget) !== null ? { daily_budget_usd: fbCents(e.daily_budget) } : {}),
            ...(fbCents(e.lifetime_budget) !== null ? { lifetime_budget_usd: fbCents(e.lifetime_budget) } : {}),
            ...(e.start_time ? { start_time: e.start_time } : {}),
            ...(e.stop_time ? { stop_time: e.stop_time } : {}),
            ...(e.targeting ? { targeting: fbTargeting(e.targeting) } : {}),
            ...(e.creative ? { creative: fbCreative(e.creative) } : {}),
            insights, // null = no delivery in the date range
            ...(bySegment ? { [`by_${breakdown}`]: bySegment } : {}),
        };
    });
    if (input.name_filter) {
        const want = String(input.name_filter).toLowerCase();
        entities = entities.filter(e => e.name.toLowerCase().includes(want));
    }
    entities.sort((a, b) => (b.insights?.spend_usd || 0) - (a.insights?.spend_usd || 0));

    const totals = { impressions: 0, clicks: 0, link_clicks: 0, spend_usd: 0 };
    const totalConv = {};
    const sumConv = (acc, conv) => {
        for (const [k, v] of Object.entries(conv || {})) {
            if (k.startsWith('cost_per_')) continue;
            acc[k] = (acc[k] || 0) + v;
        }
    };
    for (const e of entities) {
        if (!e.insights) continue;
        totals.impressions += e.insights.impressions || 0;
        totals.clicks += e.insights.clicks || 0;
        totals.link_clicks += e.insights.link_clicks || 0;
        totals.spend_usd += e.insights.spend_usd || 0;
        sumConv(totalConv, e.insights.conversions);
    }
    totals.spend_usd = fbRound2(totals.spend_usd);
    if (totals.impressions > 0) {
        totals.ctr_pct = fbRound2(totals.clicks / totals.impressions * 100);
        totals.cpm_usd = fbRound2(totals.spend_usd / totals.impressions * 1000);
    }
    if (totals.clicks > 0) totals.cpc_usd = fbRound2(totals.spend_usd / totals.clicks);
    if (Object.keys(totalConv).length) {
        if (totalConv.purchases) totalConv.cost_per_purchase_usd = fbRound2(totals.spend_usd / totalConv.purchases);
        if (totalConv.leads) totalConv.cost_per_lead_usd = fbRound2(totals.spend_usd / totalConv.leads);
        if (totalConv.registrations) totalConv.cost_per_registration_usd = fbRound2(totals.spend_usd / totalConv.registrations);
        totals.conversions = totalConv;
    }

    // Account-wide split across all returned entities, per breakdown segment —
    // the direct answer to "which age bucket / placement actually converts".
    let totalsBySegment;
    if (breakdown) {
        const seg = new Map();
        for (const e of entities) {
            for (const r of e[`by_${breakdown}`] || []) {
                const s = seg.get(r.segment) || { segment: r.segment, impressions: 0, clicks: 0, link_clicks: 0, spend_usd: 0, conversions: {} };
                s.impressions += r.impressions || 0;
                s.clicks += r.clicks || 0;
                s.link_clicks += r.link_clicks || 0;
                s.spend_usd += r.spend_usd || 0;
                sumConv(s.conversions, r.conversions);
                seg.set(r.segment, s);
            }
        }
        totalsBySegment = [...seg.values()].sort((a, b) => b.spend_usd - a.spend_usd).map(s => ({
            ...s,
            spend_usd: fbRound2(s.spend_usd),
            conversions: Object.keys(s.conversions).length ? s.conversions : null,
        }));
    }

    return {
        READ_ME: 'Live from the Meta Marketing API. Budgets are USD (CBO campaigns hold budget at campaign level — their ad sets show none). insights:null = no delivery in the range. Totals sum the returned entities; reach is NOT totaled (audiences overlap). conversions are META-ATTRIBUTED pixel events (purchases/leads/registrations…) — useful for relative performance, but the funnel database (get_metrics) stays canonical for spend, registrations, and purchases; discrepancies are normal (attribution windows).',
        level,
        status_filter: status,
        date_range: { since, until },
        ...(breakdown ? { breakdown } : {}),
        count: entities.length,
        ...(raw.length >= 300 ? { truncated_at_300: true } : {}),
        totals,
        ...(totalsBySegment ? { totals_by_segment: totalsBySegment } : {}),
        entities,
    };
}

// ─── AI Insights: tool definitions ────────────────────────────────────────────
const INSIGHTS_TOOLS = [
    {
        name: 'get_metrics',
        description: 'Fetch daily funnel metrics for a date range up to ~6 months. Returns spend, registrations, attendance, CTA stages, and purchases broken down by source — one row per day. Dates use YYYY-MM-DD format in Los Angeles timezone. For longer ranges or "all time" questions do NOT call this: use get_metrics_rollup (weekly/monthly buckets) or run_sql with SUM/GROUP BY over daily_metrics — day-level rows over years are too large to return.',
        input_schema: {
            type: 'object',
            properties: {
                date_from: { type: 'string', description: 'Inclusive start date (YYYY-MM-DD)' },
                date_to:   { type: 'string', description: 'Inclusive end date (YYYY-MM-DD)' },
            },
            required: ['date_from', 'date_to'],
        },
    },
    {
        name: 'get_metrics_rollup',
        description: 'Fetch metrics aggregated by week or month over a date range. Sums additive columns (spend, registrations, purchases, etc.) and recomputes ratios (CPA, attendance %, conversion %) from the sums so they stay accurate. Prefer this for multi-month or trend questions — it returns ~24 rows for two years of months instead of 730 daily rows.',
        input_schema: {
            type: 'object',
            properties: {
                period:    { type: 'string', enum: ['week', 'month'], description: 'Bucket size' },
                date_from: { type: 'string', description: 'Inclusive start date (YYYY-MM-DD)' },
                date_to:   { type: 'string', description: 'Inclusive end date (YYYY-MM-DD)' },
            },
            required: ['period', 'date_from', 'date_to'],
        },
    },
    {
        name: 'compare_periods',
        description: 'Compare two date ranges side by side. Returns totals for each period plus absolute and percent deltas for every metric. Use for week-over-week, month-over-month, year-over-year, "this 30 days vs prior 30 days", etc.',
        input_schema: {
            type: 'object',
            properties: {
                period_a_from: { type: 'string', description: 'Period A start (YYYY-MM-DD)' },
                period_a_to:   { type: 'string', description: 'Period A end (YYYY-MM-DD)' },
                period_b_from: { type: 'string', description: 'Period B (baseline/comparison) start' },
                period_b_to:   { type: 'string', description: 'Period B (baseline/comparison) end' },
            },
            required: ['period_a_from', 'period_a_to', 'period_b_from', 'period_b_to'],
        },
    },
    {
        name: 'get_event_counts',
        description: 'Aggregated event counts per day per event type (registrations, attended, replays, viewedcta, clickedcta, purchases, etc.). Use when you need raw event volumes — e.g. spot-checking dedup behavior — or for ad-hoc event-type questions. PII is never returned.',
        input_schema: {
            type: 'object',
            properties: {
                date_from:  { type: 'string', description: 'Inclusive start date (YYYY-MM-DD), optional' },
                date_to:    { type: 'string', description: 'Inclusive end date (YYYY-MM-DD), optional' },
                event_type: { type: 'string', description: 'Filter to a single event type, optional' },
            },
        },
    },
    {
        name: 'list_custom_metrics',
        description: 'Return the list of user-defined custom metrics — display name, formula, and number format. Use when the user references a metric by name and you need to know how it is computed.',
        input_schema: { type: 'object', properties: {} },
    },
    {
        name: 'run_sql',
        description: 'Run a read-only SQL query against the funnel\'s schema. Use this as an escape hatch for analytical questions the other tools don\'t cover — joins, grouping by day-of-week, filtering by arbitrary event attributes, per-person journeys, etc. Tables/views: daily_metrics; events (one row per funnel action — columns id, event_type ∈ registrations/attended/replays/viewedcta/clickedcta/purchases/stayeduntil, name, email, phone, event_time, metadata jsonb); metadata holds webinar_datetime_utc (text like "April 11th 2026, 10:00:00 pm"), source (purchase source), stayeduntil, variant (A/B split-test bucket — present on registrations AND, going forward, on downstream events (Stealth-stamped); a registration counts under its OWN tag (untagged=undetected, never back-filled), and an untagged downstream event inherits the registrant\'s variant forward-only via email/phone; prefer the get_variant_funnel tool for A/B splits, or get_journey_segment with variant:"A" for the people list, rather than filtering metadata->>\'variant\' directly); crm_people (ONE ROW PER PERSON by email, merging shumard.js tracking + events — columns email, name, phone, stage, is_tracked, has_registration/has_attended/has_replay/has_viewedcta/has_clickedcta/has_purchase, event_count, attribution jsonb, tags, first_seen, last_activity); tracking_contacts / tracking_page_visits / tracking_tag_events (per-person attribution, page journey, tag fires); custom_metrics; dashboard_lenses; contact_demographics (cached patient-intake demographics keyed by lower(email): gender, date_of_birth, age, city, state, found, matched_email — rows appear as get_customer_avatar fetches them; join via lower(events.email) or crm_people.email and filter found=true; treat ages <18 or >105 as bad intake data). Examples: busiest webinar slots → SELECT metadata->>\'webinar_datetime_utc\', count(*) FROM events WHERE event_type=\'registrations\' GROUP BY 1 ORDER BY 2 DESC; registrations by weekday → GROUP BY to_char(event_time AT TIME ZONE \'America/Los_Angeles\',\'Day\'). The session timezone is America/Los_Angeles, so event_time::date and current_date are already Pacific. STRICT RULES: single SELECT or WITH statement; no INSERT/UPDATE/DELETE/DDL; results capped at 500 rows and 5-second timeout. Runs in the active funnel\'s schema (no need to prefix table names).',
        input_schema: {
            type: 'object',
            properties: {
                query: { type: 'string', description: 'A single SELECT or WITH ... SELECT query. No trailing semicolons needed.' },
            },
            required: ['query'],
        },
    },
    {
        name: 'remember',
        description: 'Save a durable fact you\'ve learned that future chats should know — campaigns the user ran, business context, definitions, preferences, anomalies the user explained, etc. Use a short kebab-case key. Overwrites any previous value for the same key.',
        input_schema: {
            type: 'object',
            properties: {
                key:   { type: 'string', description: 'Short kebab-case identifier, e.g. "spring-promo-2026"' },
                value: { type: 'string', description: 'The fact to remember, in plain prose' },
            },
            required: ['key', 'value'],
        },
    },
    {
        name: 'forget',
        description: 'Delete a previously remembered fact by key. Use when a remembered fact is wrong or no longer applicable.',
        input_schema: {
            type: 'object',
            properties: { key: { type: 'string', description: 'The key to forget' } },
            required: ['key'],
        },
    },
    {
        name: 'get_journey_funnel',
        description: 'The full customer-journey funnel as DISTINCT PEOPLE at each stage (registered → attended → watched_replay → saw_cta → clicked_cta → purchased), plus stage-to-stage conversion % and overall registered→purchase %. Optional date range filters by event time (LA timezone). Use for "what does my funnel look like", drop-off, and conversion questions — it gets the distinct-person math right (unlike summing daily event counts).',
        input_schema: {
            type: 'object',
            properties: {
                date_from: { type: 'string', description: 'Inclusive start date (YYYY-MM-DD), optional' },
                date_to:   { type: 'string', description: 'Inclusive end date (YYYY-MM-DD), optional' },
            },
        },
    },
    {
        name: 'get_variant_funnel',
        description: 'A/B SPLIT-TEST results: the funnel as distinct people per stage (registered → attended → watched_replay → saw_cta → clicked_cta → purchased) broken down by variant A, B, C, and undetected, plus per-variant stage-to-stage conversion % and a headline A-vs-B comparison on the registered→purchase rate (absolute point diff + relative lift + leader). Use for ANY split-test / A/B / "variant A vs B" question. It does the variant attribution correctly: a person\'s variant is their FIRST registration\'s metadata.variant, inherited by all their later events via email (or phone when the email doesn\'t match — e.g. a purchase under a different checkout email) — a naive WHERE metadata->>\'variant\'=\'A\' on purchases/attendance would undercount. NOTE: FB spend and reg-page link clicks cannot be split by variant, so this tool reports conversion rates only, not cost-per-variant.',
        input_schema: {
            type: 'object',
            properties: {
                date_from: { type: 'string', description: 'Inclusive start date (YYYY-MM-DD), optional — filters which events count by event time (LA tz)' },
                date_to:   { type: 'string', description: 'Inclusive end date (YYYY-MM-DD), optional' },
            },
        },
    },
    {
        name: 'get_contact_journey',
        description: 'One person\'s COMPLETE journey by email or contact_id: identity, attribution, current stage, and a single chronological timeline merging their page views, tag fires, and funnel events (registered/attended/CTA/purchase). Use for "show me what <email> did", sample buyer paths, or auditing a specific person. Returns PII (name/email/phone) for that one contact.',
        input_schema: {
            type: 'object',
            properties: {
                identifier: { type: 'string', description: 'The person\'s email address or tracking contact_id' },
            },
            required: ['identifier'],
        },
    },
    {
        name: 'describe_journey_data',
        description: 'Live data dictionary for the customer-journey data: every table/view and its columns, the full inventory of keys present in events.metadata (with sample values), and the actual enum values in use (event types, purchase sources, CRM stages, tracking tags) plus totals and date range. Call this FIRST when you need to know exactly what is queryable before writing a run_sql query — so you never guess a column or metadata key.',
        input_schema: { type: 'object', properties: {} },
    },
    {
        name: 'get_journey_segment',
        description: 'List the actual PEOPLE matching journey criteria — e.g. "registered but never attended" (reached_stages:["registration"], not_reached_stages:["attended"]), "buyers from the May 10 webinar" (reached_stages:["purchase"], webinar_slot:"May 10"), "everyone who registered in split-test variant A" (reached_stages:["registration"], variant:"A"). Returns a capped list with email, name, phone, and stage. Use when the user wants WHO matches a segment (the people, not just counts) — including the full roster of registrants in a variant. For counts/conversions prefer get_journey_funnel or get_variant_funnel. Returns PII for the matched people.',
        input_schema: {
            type: 'object',
            properties: {
                reached_stages:     { type: 'array', items: { type: 'string' }, description: 'Stages the person MUST have reached. Any of: registration, attended, replay, saw_cta, clicked_cta, purchase.' },
                not_reached_stages: { type: 'array', items: { type: 'string' }, description: 'Stages the person must NOT have reached (e.g. ["attended"] for registrants who were no-shows).' },
                webinar_slot:       { type: 'string', description: 'Substring of the registration webinar datetime, e.g. "May 10" or "April 11th 2026, 10:00:00 pm".' },
                purchase_source:    { type: 'string', description: 'Restrict to people who purchased from this source, e.g. "Paid Ads", "AI Bot".' },
                variant:            { type: 'string', description: 'Restrict to people who REGISTERED in split-test variant "A", "B" or "C" (by the registration\'s own variant tag). Combine with reached_stages:["registration"] for the registrant roster of a variant.' },
                registered_from:    { type: 'string', description: 'Registration date range start (YYYY-MM-DD), optional.' },
                registered_to:      { type: 'string', description: 'Registration date range end (YYYY-MM-DD), optional.' },
                limit:              { type: 'number', description: 'Max people to return (default 100, max 500).' },
            },
        },
    },
    {
        name: 'get_email_report',
        description: 'Email-marketing performance for a date range (LA days). An email click = a person opening an email link to a page on a day: GHL links (utm_source=email in the landing URL) plus el/htrafficsource tracking links. Returns totals (clicks, people, buyers who PURCHASED AFTER clicking, conversion %, reached_checkout, email checkout-page visitors), days (per-day series), landing_pages (where clicks went, with clicks/people/buyers/conversion), emails (clicks grouped by the email name when links carry utm_campaign/utm_content, el source or hcategory — most GHL links carry none), and pages (admin-listed email-only checkout pages). Use for "how are emails doing", "which page do email clicks go to", "email sales". Counts only (no revenue).',
        input_schema: {
            type: 'object',
            properties: {
                window_days: { type: 'number', description: 'Optional cap: only count a purchase if it happens within this many days after the click. Omit for no cap (any purchase after the click counts).' },
                from: { type: 'string', description: 'Optional first LA day (YYYY-MM-DD). Omit for all time.' },
                to: { type: 'string', description: 'Optional last LA day (YYYY-MM-DD). Omit for today.' },
            },
        },
    },
    {
        name: 'get_sales_page_visits',
        description: 'How many people hit each NAMED sales/checkout page (e.g. "Sales Page A" = /checkout1, "Sales Page B" = /checkout2, "Legacy" = /checkout). For each configured page returns `people` (DISTINCT tracked visitors, with stitched/merged identities collapsed to one person — INCLUDING anonymous visitors who never gave an email), `identified` (the subset who have an email — i.e. the ones that show up as rows in the CRM people list / are filterable there), and `visits` (raw pageview count). Use for "how many people hit Sales Page B", "visits to checkout2", sales-page traffic comparisons, etc. When the count here is higher than what the CRM list shows, it is because anonymous-but-tracked visitors hit the page without identifying — cite `people` vs `identified` to explain. The page→URL mapping is configurable (admin-editable); call describe_journey_data for the current labels/URLs. A buyer never seen by the tracker is not counted here.',
        input_schema: {
            type: 'object',
            properties: {
                page:      { type: 'string', description: 'Optional: restrict to one page by its label (e.g. "Sales B") or full URL. Omit to get all configured sales pages.' },
                date_from: { type: 'string', description: 'Optional start date (YYYY-MM-DD, LA timezone, inclusive).' },
                date_to:   { type: 'string', description: 'Optional end date (YYYY-MM-DD, LA timezone, inclusive).' },
            },
        },
    },
];

// GoHighLevel join tool — registered only when GHL is configured.
if (GHL_ENABLED) INSIGHTS_TOOLS.push({
    name: 'get_ghl_pipeline_status',
    description: `PREFERRED for ANY question combining funnel people with GoHighLevel opportunity pipelines — "status of everyone who purchased in July", "how many July purchasers have a Report Of Findings scheduled", "what happened to buyers not in the ${GHL_PIPELINE || 'main'} pipeline". Give it a funnel segment (event_type + optional LA-timezone date range, or an explicit emails list); it scans every patient-journey pipeline server-side in seconds (cached 5 min; giant call-dialer pipelines >10k opps are skipped and listed in pipelines_skipped — pass pipeline to scan one of those explicitly) and returns a DEDUPLICATED PRIORITY VIEW: every person counted exactly once. By default the primary pipeline${GHL_PIPELINE ? ` ("${GHL_PIPELINE}")` : ''} is the focus and source of truth — people in it are bucketed by their most recent focus stage (placement elsewhere is informational only); people NOT in it are bucketed by their most recent other-pipeline stage; the three buckets (in focus / only elsewhere / in no pipeline) sum exactly to the segment, ready for conversion analysis. Matching goes beyond exact email: the app's identity graph (linked/merged alternate emails, phone numbers) also matches, carrying matched_via when an indirect link connected someone. pipeline refocuses on another pipeline by name substring, or "all" for most-recent-opportunity-anywhere counting. stage_filter narrows the people list to current stages containing the text. Use the ghl MCP tools only for single-contact drill-downs. Segments from event_type are capped at 500 distinct emails (flagged when hit).`,
    input_schema: {
        type: 'object',
        properties: {
            event_type:   { type: 'string', enum: ['purchases', 'registrations', 'attended', 'replays', 'viewedcta', 'clickedcta'], description: 'Funnel segment to join (default: purchases)' },
            date_from:    { type: 'string', description: 'Inclusive start date YYYY-MM-DD (LA timezone). Omit for all time.' },
            date_to:      { type: 'string', description: 'Inclusive end date YYYY-MM-DD (LA timezone). Omit for all time.' },
            emails:       { type: 'array', items: { type: 'string' }, description: 'Explicit emails to join instead of event_type + dates' },
            pipeline:     { type: 'string', description: `Focus pipeline by name substring (case-insensitive), e.g. "consult". DEFAULT when omitted: the primary pipeline${GHL_PIPELINE ? ` "${GHL_PIPELINE}"` : ''}. Pass "all" to drop the focus and count each person by their most recent opportunity anywhere.` },
            stage_filter: { type: 'string', description: 'Only report people with a stage name containing this text (case-insensitive)' },
        },
    },
});

// Customer avatar tool — registered only when the patient-profile service is configured.
if (AVATAR_ENABLED) INSIGHTS_TOOLS.push({
    name: 'get_customer_avatar',
    description: 'CUSTOMER AVATAR / demographics for a funnel segment: gender split, age stats + decade buckets (bad intake DOBs excluded), top cities and states. Sourced live from the patient intake-profile service keyed by email (identity-linked alternate emails tried automatically) and cached server-side, so repeat calls are fast. THREE ways to define the segment (pick ONE): (1) event segment — event_type + optional LA-timezone date range, optional purchase_source ("AI Bot", "Paid Ads", …); (2) journey-stage segment — reached_stages / not_reached_stages against each person\'s journey (e.g. reached ["attended"], not reached ["purchase"] = attended-but-didn\'t-buy; date range then means when they REGISTERED); (3) explicit emails list (compose with any other tool — get_journey_segment rosters, get_ghl_pipeline_status bucket lists). Segments hold up to 2500 people (most recent kept + flagged beyond that). Large cold segments enrich in rounds: when the result carries profiles_pending > 0, call again with the SAME arguments to continue (cached, so repeats are fast) — and say the current splits are partial until pending reaches 0. SET group_by_stage:true to ALSO split the same segment by how far each person got in the funnel (their furthest crm stage) with a mini-avatar per stage — the one-call answer to "who are they AND where are they in the funnel". Use for "who is my typical buyer", "average age of purchasers", "avatar of no-shows", source comparisons (one call per source). COVERAGE CAVEAT: profiles exist only for people who completed the intake form (mostly actual patients/buyers) — always report profiles_found vs segment_size and never extrapolate the splits to unmatched people. Registration-stage segments will match poorly; that is expected, not an error. For arbitrary SQL joins, the cached rows live in the contact_demographics table.',
    input_schema: {
        type: 'object',
        properties: {
            event_type:         { type: 'string', enum: ['purchases', 'registrations', 'attended', 'replays', 'viewedcta', 'clickedcta'], description: 'Event segment (default: purchases). Ignored when reached_stages/not_reached_stages or emails are given.' },
            date_from:          { type: 'string', description: 'Inclusive start date YYYY-MM-DD (LA timezone). For stage segments this filters by REGISTRATION date. Omit for all time.' },
            date_to:            { type: 'string', description: 'Inclusive end date YYYY-MM-DD (LA timezone). Omit for all time.' },
            purchase_source:    { type: 'string', description: 'Restrict to one purchase source, e.g. "AI Bot", "Paid Ads", "Sales A".' },
            reached_stages:     { type: 'array', items: { type: 'string' }, description: 'Journey stages the person MUST have reached: registration, attended, replay, viewedcta, clickedcta, purchase.' },
            not_reached_stages: { type: 'array', items: { type: 'string' }, description: 'Stages the person must NOT have reached (e.g. ["purchase"] with reached ["attended"] = attended but never bought).' },
            emails:             { type: 'array', items: { type: 'string' }, description: 'Explicit emails instead of a segment (e.g. a list from get_journey_segment or get_ghl_pipeline_status).' },
            group_by_stage:     { type: 'boolean', description: 'Also break the segment down by each person\'s furthest funnel stage, with people count + mini-avatar (gender, median age, top state) per stage.' },
            include_people:     { type: 'boolean', description: 'Also return the per-person list (email, gender, age, city, state; capped at 100). Default false — only set when the user wants WHO, not just the aggregate.' },
        },
    },
});

// Facebook Ads tool — registered only when the ads token is configured.
if (FB_ADS_ENABLED) INSIGHTS_TOOLS.push({
    name: 'get_fb_ads',
    description: 'LIVE Facebook Ads from the Meta Marketing API at EVERY level of the hierarchy: campaigns → ad sets → individual ads and their creatives. Per entity over any date range: impressions, reach, frequency, clicks, link clicks, CTR, CPC, CPM, spend, PLUS Meta-pixel conversions (purchases, leads, registrations, landing-page views, checkouts started, video thruplays) with cost-per-purchase/lead/registration. Level "adset" includes the audience targeting (age, gender, geo, platforms, custom/lookalike audiences). Level "ad" + include_creative returns the full creative: headline, body text, CTA, destination URL, media type, and dynamic-creative variants. Optional breakdown splits every entity by age, gender, publisher_platform, platform_position, device_platform, country, or region — with account-wide totals_by_segment. DRILL DOWN rather than stopping at campaigns: answer "which audience/ad/creative works" by calling level:"adset" or level:"ad" (parent_id scopes to one campaign or ad set), and demographic/placement questions with breakdown. Defaults: active entities, last 7 days, sorted by spend. NOTE: conversions here are Meta-attributed; get_metrics (fb_spend, registrations, purchases) stays canonical for historical funnel numbers. Available for funnels with a linked FB ad account. Results cached ~5 min.',
    input_schema: {
        type: 'object',
        properties: {
            level:            { type: 'string', enum: ['campaign', 'adset', 'ad'], description: 'Reporting level (default: campaign). Use "adset" for audiences/targeting, "ad" for individual ads and creatives.' },
            status:           { type: 'string', enum: ['active', 'paused', 'all'], description: 'Delivery status filter (default: active — what is currently running)' },
            date_from:        { type: 'string', description: 'Insights range start YYYY-MM-DD (default: 7 days ago)' },
            date_to:          { type: 'string', description: 'Insights range end YYYY-MM-DD (default: today)' },
            parent_id:        { type: 'string', description: 'Scope to children of one entity: a campaign id (level adset/ad) or ad set id (level ad).' },
            name_filter:      { type: 'string', description: 'Case-insensitive substring match on the entity name.' },
            include_creative: { type: 'boolean', description: 'level "ad" only: include the full creative (headline, body, CTA, destination link, media type, dynamic-creative variants).' },
            breakdown:        { type: 'string', enum: ['age', 'gender', 'publisher_platform', 'platform_position', 'device_platform', 'country', 'region'], description: 'Split each entity\'s delivery by this dimension (adds by_<breakdown> per entity + account-wide totals_by_segment). E.g. "which age group buys" → breakdown:"age".' },
        },
    },
});

// Serialize a tool result under a hard size budget so no single tool call can
// blow past the model's context window (an all-time get_metrics once returned
// ~90k tokens; two in one turn → "prompt is too long" 400 and a dead chat).
// Oversized results get their largest array sliced down to fit, with an explicit
// marker so the model re-queries narrower instead of totaling partial rows.
const TOOL_RESULT_CAP_CHARS = 100_000; // ≈25-30k tokens
function capToolResult(out, capChars = TOOL_RESULT_CAP_CHARS) {
    const str = JSON.stringify(out);
    if (str.length <= capChars) return str;
    const wrap = (obj, arrKey, total, kept) => JSON.stringify({
        ...obj,
        RESULT_TRUNCATED: `TRUNCATED: ${arrKey} held ${total} items; only the first ${kept} fit the size budget. Do NOT sum or extrapolate from these partial rows — re-query with a narrower date range or pre-aggregated (get_metrics_rollup, run_sql with GROUP BY/SUM).`,
    });
    const shrink = (obj, arrKey) => {
        const arr = obj[arrKey];
        let lo = 1, hi = arr.length;
        while (lo < hi) { // largest prefix that fits
            const mid = Math.ceil((lo + hi) / 2);
            if (wrap({ ...obj, [arrKey]: arr.slice(0, mid) }, arrKey, arr.length, mid).length <= capChars) lo = mid; else hi = mid - 1;
        }
        return wrap({ ...obj, [arrKey]: arr.slice(0, lo) }, arrKey, arr.length, lo);
    };
    if (Array.isArray(out)) return shrink({ rows: out }, 'rows');
    if (out && typeof out === 'object') {
        const arrKey = Object.keys(out)
            .filter(k => Array.isArray(out[k]) && out[k].length > 1)
            .sort((a, b) => JSON.stringify(out[b]).length - JSON.stringify(out[a]).length)[0];
        if (arrKey) return shrink(out, arrKey);
    }
    return JSON.stringify({ RESULT_TRUNCATED: 'Result was too large to return. Re-query narrower or pre-aggregated.', preview: str.slice(0, 2000) });
}

// Turn an Anthropic error body into something a business owner can act on.
function friendlyClaudeError(errBody) {
    const s = String(errBody);
    if (s.includes('prompt is too long')) return 'That question pulled more data than the AI can hold at once. Ask for a narrower date range, or for summaries (weekly/monthly) instead of day-by-day detail.';
    if (s.includes('rate_limit_error')) return 'The AI is temporarily rate-limited. Wait a minute and ask again.';
    if (s.includes('overloaded_error')) return 'The AI service is briefly overloaded. Try again in a moment.';
    return 'AI service error — try again, or rephrase the question.';
}

async function executeInsightsTool(name, input, ctx) {
    const { funnel, userId } = ctx;
    try {
        switch (name) {
            case 'get_metrics':
                return await getInsightsMetricsGuarded(funnel, input.date_from, input.date_to);
            case 'get_metrics_rollup':
                return await getInsightsRollup(funnel, input.period, input.date_from, input.date_to);
            case 'compare_periods':
                return await compareInsightsPeriods(funnel, input.period_a_from, input.period_a_to, input.period_b_from, input.period_b_to);
            case 'get_event_counts':
                return await getInsightsEventCounts(funnel, input.date_from, input.date_to, input.event_type);
            case 'list_custom_metrics':
                return await getInsightsCustomMetrics(funnel);
            case 'run_sql':
                return await runReadOnlySQL(funnel, input.query);
            case 'get_ghl_pipeline_status':
                return await getGhlPipelineStatus(funnel, input || {});
            case 'get_customer_avatar':
                return await getCustomerAvatar(funnel, input || {});
            case 'get_fb_ads':
                return await getFbAds(funnel, input || {});
            case 'get_journey_funnel':
                return await getJourneyFunnel(funnel, input.date_from, input.date_to);
            case 'get_variant_funnel':
                return await getVariantFunnel(funnel, input.date_from, input.date_to);
            case 'get_contact_journey':
                if (!input.identifier) return { error: 'identifier (email or contact_id) required' };
                return (await buildContactJourney(clientFor(funnel), String(input.identifier), funnel)) || { error: 'No contact found for that identifier' };
            case 'describe_journey_data':
                return await getJourneyDataDictionary(funnel);
            case 'get_journey_segment':
                return await getJourneySegment(funnel, input || {});
            case 'get_sales_page_visits':
                return await getSalesPageVisits(funnel, input || {});
            case 'get_email_report':
                return await getEmailReportData(funnel, { windowDays: input && input.window_days, from: input && input.from, to: input && input.to });
            case 'remember':
                if (!input.key || !input.value) return { error: 'key and value required' };
                return await rememberFact(funnel, userId, input.key, input.value);
            case 'forget':
                if (!input.key) return { error: 'key required' };
                return await forgetFact(funnel, userId, input.key);
            default:
                return { error: `Unknown tool: ${name}` };
        }
    } catch (err) {
        return { error: err.message || String(err) };
    }
}

// Shared presentation rules for both AI chats. The frontend renders \`\`\`stats
// and \`\`\`chart fences as real visual blocks — these rules push the model to
// reach for them instead of markdown tables, which end users find hard to read.
const VIZ_FORMAT_GUIDE = `FORMATTING — the reader is a busy business owner, not an analyst. Numbers become VISUALS, not tables:
- Lead with the answer in one plain-English sentence ("Your typical buyer is a woman in her mid-60s in Florida"). Then the visual blocks, then 2-3 sentences of commentary. Never a wall of numbers in prose.
- Headline numbers (counts, medians, rates, coverage — up to ~6) → a \`\`\`stats block:
  \`\`\`stats
  {"tiles":[{"label":"Buyers (30d)","value":"233"},{"label":"Median age","value":"64"},{"label":"Female","value":"60%","note":"of 208 known"},{"label":"CPA","value":"$1,214","delta":"-8% vs June","delta_good":true}]}
  \`\`\`
  "delta" is optional ("+12% vs last week"); set "delta_good":false when a rise is bad (costs). "note" is small print under the value.
- Part-to-whole shares (gender split, purchases by source, A/B split) → \`\`\`chart with {"type":"donut","title":"Gender","data":[{"label":"Female","value":125},{"label":"Male","value":83},{"label":"Unknown","value":21}]} — max 6 slices, fold the tail into "Other".
- Ranked categories with names (top states, cities, campaigns, email sources) → \`\`\`chart with {"type":"hbar","title":"Top states","x":"label","series":[{"key":"value","label":"Buyers"}],"data":[{"label":"Florida","value":31},{"label":"California","value":27}]} — sorted descending.
- Distributions over ordered buckets (age brackets, hour of day, minutes stayed) → \`\`\`chart with {"type":"bar","title":"Buyer ages","x":"bucket","series":[{"key":"people","label":"Buyers"}],"data":[{"bucket":"50-59","people":46}]} — ONE series.
- Trends over time → "line" ("area" for a single series): {"type":"line","title":"Daily registrations","x":"date","series":[{"key":"registrations","label":"Registrations"}],"data":[{"date":"2026-05-01","registrations":30}]}.
- Do NOT set "color" — the renderer assigns a consistent, accessible palette. Max 4 series on one chart; one idea per chart.
- Markdown TABLES are a LAST resort: only for comparing items across 3+ DIFFERENT attributes at once (e.g. campaigns × budget × CTR × spend), max ~8 rows, and always properly formatted on their own lines (header row, separator row, data rows) — never inline in a sentence, never inside a bullet. Escape every literal pipe inside a cell value as \\| (for example, a campaign named "1 | 02/13 | CBO" must be written as "1 \\| 02/13 \\| CBO"). NEVER present a label→count breakdown (age distribution, gender split, top states, purchases by source) as a table — those are charts.
- Bold the single key takeaway. Skip decorative emoji, emoji bullets, and horizontal rules between sections.`;

app.post('/api/insights/chat', dashboardLimiter, requireAuth, async (req, res) => {
    if (!ANTHROPIC_API_KEY) {
        return res.status(503).json({ error: 'AI Insights not configured — set ANTHROPIC_API_KEY' });
    }

    try {
        const { messages = [] } = req.body;
        if (!Array.isArray(messages) || messages.length === 0) {
            return res.status(400).json({ error: 'Send { messages: [{ role, content }] }' });
        }

        const funnel = req.funnel;
        const brand = brandFor(funnel);
        const today = new Date().toLocaleDateString('en-US', { timeZone: 'America/Los_Angeles' });
        const memory = await loadMemory(funnel, req.user.id);
        const memoryBlock = memory.length === 0
            ? '(no remembered facts yet — use the `remember` tool to save things future chats should know)'
            : memory.map(m => `- ${m.key}: ${m.value}`).join('\n');

        // Funnel shape: standard webinar funnels keep the rich hand-written
        // stage/metric text; custom-event funnels get generated equivalents,
        // and the Shumard-specific GHL/avatar tools are withheld.
        const standardFunnel = hasStandardEvents(funnel);
        const stagesList = standardFunnel ? `3. Registrations — people who signed up for the webinar
4. Attended — people who actually attended the webinar
5. Replays — people who watched the replay
6. Viewed CTA — people who saw the call to action
7. Clicked CTA — people who clicked the call to action` : eventTypes(funnel).map((e, i) => `${i + 3}. ${e.display_label} (${e.column_name}) — "${e.column_name}" events sent by this funnel's webhooks`).join('\n');
        const keyMetricsList = standardFunnel ? `- Registrations per ad link click (landing_cvr) = registrations / fb_link_clicks × 100
- Dashboard registration rate = registrations / tracked registration-page visitors (reg_page_visits) × 100, using days with both counts.
- Cost per Registration         = fb_spend / registrations
- Attendance Rate               = attended / registrations × 100
- CTA View Rate                 = viewedcta / (attended + replays) × 100
- CTA Click Rate                = clickedcta / viewedcta × 100
- Conversion Rate               = total_purchases / clickedcta × 100
- Cost per Acquisition          = fb_spend / total_purchases
- Post Webinar Rate             = purchases_postwebinar / total_purchases × 100` : `- Cost per <stage> = fb_spend / <stage count>, for any stage above
- Stage-to-stage conversion = later stage / earlier stage × 100 (stages are listed in funnel order)
- Cost per Acquisition = fb_spend / total_purchases`;

        // CRM / journey digest — compact cached rollups injected into the prompt so
        // common journey/timing questions are answered with no extra egress. Best-effort:
        // if the CRM tables aren't present in this funnel yet, the block stays empty.
        let journeyBlock = '';
        try {
            const dg = await getInsightsJourneyDigest(funnel);
            if (dg && ((dg.funnelStages && dg.funnelStages.length) || (dg.webinarSlots && dg.webinarSlots.length))) {
                const lines = [];
                if (dg.funnelStages.length) lines.push('People by stage: ' + dg.funnelStages.map(r => `${r.stage} ${r.people}`).join(', '));
                if (dg.webinarSlots.length) lines.push('Busiest webinar slots (registrations): ' + dg.webinarSlots.slice(0, 6).map(r => `${r.slot} (${r.regs})`).join('; '));
                if (dg.regsByDayOfWeek && dg.regsByDayOfWeek.length) lines.push('Registrations by weekday: ' + dg.regsByDayOfWeek.map(r => `${r.dow} ${r.regs}`).join(', '));
                if (dg.purchasesBySource && dg.purchasesBySource.length) lines.push('Purchases by source: ' + dg.purchasesBySource.map(r => `${r.source} ${r.purchases}`).join(', '));
                journeyBlock = `\n\nCRM / CUSTOMER JOURNEY (per-person — query via run_sql):\nThe crm_people view = one row per person (by email), merging shumard.js tracking with funnel events: columns email, name, phone, stage (lead→registration→attended→replay→viewedcta→clickedcta→purchase), is_tracked (false = LEGACY, pre-tracking contact), has_* booleans, event_count, attribution (jsonb), first_seen, last_activity. The events.metadata jsonb holds webinar_datetime_utc, source, stayeduntil. For journey/timing deep-dives, run_sql against crm_people / events.metadata.\nCURRENT SNAPSHOT (refreshed every few minutes):\n- ${lines.join('\n- ')}`;
            }
        } catch { /* digest is best-effort — never block the chat */ }

        // GoHighLevel opportunities (via the ghl MCP server) — only when configured.
        const ghlBlock = (!GHL_ENABLED || !standardFunnel) ? '' : `

GOHIGHLEVEL CRM — OPPORTUNITIES (ghl MCP tools):
- locationId: ${GHL_LOCATION_ID} — provide it wherever a GHL tool expects a location.
- Pipelines: ALL are visible, but${GHL_PIPELINE ? ` "${GHL_PIPELINE}" is the PRIMARY pipeline — the source of truth for anyone in it. Follow-up pipelines (e.g. New Patient Consult) only describe people NOT in the primary.` : ' the first pipeline is treated as primary.'} get_ghl_pipeline_status enforces this automatically: its buckets are deduplicated (one current status per person) and sum exactly to the segment — quote them as-is for conversion analysis, and never add a person's other-pipeline placements on top. It skips the huge call-dialer pipelines (listed in pipelines_skipped) unless you target one via its pipeline param.
- USE GHL for any question about patient/deal pipeline stages, follow-ups, or appointments — e.g. Day #1 (initial appointment), no-shows, testing/labs, "report of findings" (ROF) scheduled or needs scheduling, started / not started, financing, nurture, refunds, cancellations. That stage data exists ONLY in GoHighLevel, never in the funnel database.
- Joins with funnel data ("status of everyone who purchased in July", "how many July purchasers have a report of findings scheduled"): call get_ghl_pipeline_status ONCE with the segment (event_type + dates, optional pipeline / stage_filter). NEVER page opportunities one-by-one through the ghl MCP tools for these — it is far too slow and will time out.
- "Not in pipeline X" ≠ "untracked": when you pass pipeline:"X", the tool still scans everything and splits non-members into people_only_in_other_pipelines (WITH their locations) vs people_in_no_pipeline. Report those buckets verbatim per the READ_ME field. For follow-ups about a specific group, pass people_in_no_pipeline_emails (or the detail lists) back via the emails input.
- Use the ghl MCP tools only for ad-hoc drill-downs get_ghl_pipeline_status doesn't cover (one contact's opportunity details/notes/tasks, non-pipeline data).
- Access is read-only reporting — never attempt to create or modify records.
- Typical asks: open opportunities by stage, pipeline value, win/loss rate, stalled deals, recent movement. Cross-reference with funnel data by contact email where useful.`;

        const systemPrompt = `You are a senior business analyst for ${brand.brand}${brand.context ? `, ${brand.context}` : ''}. You are analyzing data from their ${brand.funnelName}.

TODAY'S DATE: ${today} (Los Angeles timezone)

THE FUNNEL STAGES (in order):
1. FB Spend — daily Facebook ad budget
2. Ad link clicks (fb_link_clicks) — link clicks reported by Meta. Tracked registration-page visitors (reg_page_visits) count people who loaded a configured registration page, once per Pacific day.
${stagesList}
${eventCols(funnel).length + 3}. Purchases — broken down by source:
${purchaseSources(funnel).map(s => s.column_name === 'purchases_postwebinar'
        ? `   - ${s.column_name} (${s.display_label}) — Paid Ads / Sales A / Sales B purchases made 12+ hours AFTER attending a webinar (auto-detected; webhooks can also tag source:"Post Webinar" explicitly)`
        : `   - ${s.column_name} (${s.display_label}) — purchases attributed to webhook source:"${s.source_label}"`).join('\n')}
   - total_purchases — sum of all purchase sources above

KEY METRICS:
${keyMetricsList}${journeyBlock}${ghlBlock}

REMEMBERED FACTS:
${memoryBlock}

TIMEZONE (critical):
- The business operates in Pacific Time (America/Los_Angeles). ALWAYS report dates, hours, and day-of-week in Pacific time unless the user explicitly asks for UTC.
- The run_sql session runs with timezone = America/Los_Angeles, so Postgres does the conversion for you: \`event_time::date\` IS the Pacific date, \`current_date\` is today in Pacific time, and a plain date literal like \`'2026-09-27'\` means Pacific midnight. NEVER add or subtract hours yourself (no \`+ interval '7 hours'\`, no hand-built '+00' bounds) — that is how days get mis-bucketed.
  • a specific day (PST):  \`WHERE event_time::date = '2026-09-27'\`
  • yesterday (PST):       \`WHERE event_time::date = current_date - 1\`
  • hour of day (PST):     \`EXTRACT(hour FROM event_time AT TIME ZONE 'America/Los_Angeles')\`
  • day of week (PST):     \`to_char(event_time AT TIME ZONE 'America/Los_Angeles','Dy')\`
  • date (PST):            \`(event_time AT TIME ZONE 'America/Los_Angeles')::date\` (same result as \`event_time::date\`)
- \`events.metadata->>'webinar_datetime_utc'\` is a UTC *text* string like "April 11th 2026, 10:00:00 pm" (note ordinal suffixes). To use it as a PST time, strip the ordinal, parse, declare UTC, then convert — copy this exactly:
  \`(to_timestamp(regexp_replace(metadata->>'webinar_datetime_utc','(\\\\d+)(st|nd|rd|th)','\\\\1','g'),'Month DD YYYY, HH12:MI:SS AM')::timestamp AT TIME ZONE 'UTC') AT TIME ZONE 'America/Los_Angeles'\`
  e.g. busiest webinar SLOTS in PST: \`SELECT to_char(<that expression>,'Dy HH12:MI AM') AS slot_pst, count(*) FROM events WHERE event_type='registrations' GROUP BY 1 ORDER BY 2 DESC\`
- Rolling ranges: \`event_time >= now() - interval '7 days'\` is fine. For calendar days use the \`event_time::date\` forms above, then convert to PST only for display/grouping.

DATA INTEGRITY (non-negotiable — users act on your numbers at face value):
- Every count, percentage, and name you present must come verbatim from a tool result in THIS conversation. Never derive counts by adding/subtracting across different tool calls or turns, and never extrapolate past a truncation flag (people_truncated, segment_capped_at_500, 500-row SQL cap) — truncated data means the derived number WILL be wrong.
- Never list named people beyond what a tool returned. If a list was truncated, say so and offer to narrow the query instead of filling in from memory.
- Follow-ups about a subset from an earlier answer ("check if those 53 are in X"): re-run the tool with that exact list (get_ghl_pipeline_status accepts emails) — do not reason from your recollection of the earlier turn.
- If a fresh tool result contradicts a number you gave earlier in the chat, open your reply by flagging the correction and which number is right — never blend the two.

INSTRUCTIONS:
- Use tools to fetch only the data you need. Don't ask the user for date ranges — pick reasonable ones (last 7/14/30 days, last 3/6 months) based on the question.
- For multi-week or multi-month trends, prefer \`get_metrics_rollup\` over \`get_metrics\` — fewer rows, cleaner trend.
- "All time" totals or comparisons (lifetime purchases by source, total spend ever): NEVER pull daily rows — one \`run_sql\` with SUM/GROUP BY over daily_metrics (e.g. SELECT SUM(purchases_aibot) AS a, SUM(purchases_aibot_b) AS b FROM daily_metrics), or \`get_metrics_rollup\` with period "month".
- For "X vs Y" or "this vs last" questions, use \`compare_periods\` — it returns deltas and % change for free.
- For analytical questions the named tools don't cover (day-of-week patterns, hour-of-day, joins, custom aggregations), use \`run_sql\` with a SELECT. Don't be shy about it — it's the escape hatch.${GHL_ENABLED ? `
- Pipeline-stage / appointment / opportunity questions (Day 1, testing, report of findings, started, refunds…) live ONLY in GoHighLevel — see the GOHIGHLEVEL section. Segment × pipeline joins ("everyone who purchased in July") → one get_ghl_pipeline_status call. Ad-hoc single-contact lookups → ghl MCP tools. Never answer stage questions from funnel data alone.` : ''}
- CUSTOMER JOURNEY — you can see the funnel end to end, per person:
  • \`get_journey_funnel\` — distinct-people funnel + stage-to-stage conversion/drop-off (optionally date-ranged). Use for funnel/conversion/drop-off questions.
  • \`get_variant_funnel\` — A/B split-test breakdown: the funnel per variant (A / B / C / undetected) + per-variant conversion % + a headline A-vs-B comparison on the registered→purchase rate. Use for any split-test / "variant A vs B" question. Attribution (handled for you): an event's own variant tag wins (registrations + Stealth-stamped downstream); untagged registrations are undetected; untagged downstream events inherit the registrant's variant forward-only (email→phone). For the actual LIST of people in a variant (e.g. everyone who registered in A), use \`get_journey_segment\` with variant:"A". Note: spend can't be split by variant — compare CONVERSION RATES, not cost; if asked for cost-per-variant, explain spend has no A/B dimension.
  • \`get_contact_journey\` — one person's full chronological timeline by email or contact_id. Use for "what did <email> do" or sample buyer/non-buyer paths.
  • \`get_journey_segment\` — the LIST of people matching a segment (registered-but-not-attended, buyers from a given webinar slot, attended-but-didn't-buy, etc.). Use when the user wants WHO, not just how many.
  • \`get_email_report\` — email-marketing performance by source (clicks → people → buyers → conversion %, traffic_source=email). Use for "which emails convert best".
  • \`get_sales_page_visits\` — how many people hit each NAMED sales/checkout page (e.g. "Sales Page B" = /checkout2): distinct stitched people + raw visits per page, optional date range. Use for "how many people hit Sales Page B / checkout2", sales-page traffic. Labels are admin-configurable (see describe_journey_data → sales_pages).
  • \`describe_journey_data\` — live schema + every \`events.metadata\` key (with samples) + enum values. Call it FIRST when unsure what's queryable, so you never guess a column or metadata key.${AVATAR_ENABLED ? `
  • \`get_customer_avatar\` — the demographic CUSTOMER AVATAR (gender split, age stats + buckets, top cities/states) for any segment: event_type + dates, purchase_source, journey-stage criteria (reached_stages/not_reached_stages — e.g. attended but never bought), or an email list from any other tool. Add group_by_stage:true to ALSO see where the same people sit in the funnel (furthest stage, with a mini-avatar per stage) — one call answers "who are they AND how far did they get". Use for "who is my typical buyer", "average age of purchasers", "avatar of no-shows", source comparisons (one call per source). ALWAYS quote profiles_found vs segment_size — people without an intake profile are absent from the splits, so never project the percentages onto them. The per-email data is joinable in run_sql via the contact_demographics table.` : ''}
  • \`run_sql\` against \`crm_people\` / \`events.metadata\` for anything else (webinar-slot popularity, attribution, cohorts). The journey snapshot above already answers the most common ones — cite it directly when it suffices.
${FB_ADS_ENABLED && fbAccountFor(funnel) ? `- LIVE FACEBOOK ADS: \`get_fb_ads\` sees the WHOLE ads hierarchy, not just campaigns — ad sets (with their audience targeting: age/gender/geo/platforms/custom + lookalike audiences), individual ads, and full creatives (headline, body copy, CTA, destination URL) — each with delivery metrics AND Meta-pixel conversions (purchases/leads/registrations + cost-per). DIG DOWN by default: for any "what's working / what's not / why" question go past campaign level — call level:"adset" to compare audiences, level:"ad" with include_creative:true to compare the actual ads and quote their copy, parent_id to zoom into one campaign's children, and breakdown:"age"/"gender"/"publisher_platform"/"platform_position"/etc. for demographic and placement splits. A strong ads answer usually takes 2-3 calls at different levels (e.g. campaigns → the leader's ad sets → its best ads' creatives). Meta's conversion counts are Meta-attributed — for canonical spend/registrations/purchases keep using get_metrics; small gaps between the two are normal.` : ''}
- For statistical work (forecasts, regressions, anomaly detection, t-tests), use the code execution tool. The data you've fetched is available as variables.
- Give specific, data-backed insights. Reference actual numbers and dates.
- When the user shares context worth remembering across chats (promos, definitions, business changes), use the \`remember\` tool silently.
- If asked about something not in the data, say so honestly.

${VIZ_FORMAT_GUIDE}`;

        // Build the message stack we'll send to Claude. Incoming history is
        // user/assistant text only; we'll grow it with tool_use / tool_result
        // pairs during the loop.
        // Trim to last 20 turns to bound token cost on long conversations.
        // Memory ([[remember]]) is the durable channel for older context.
        const TRIM_KEEP = 20;
        const trimmed = messages.length > TRIM_KEEP ? messages.slice(-TRIM_KEEP) : messages;
        const apiMessages = trimmed.map(m => ({
            role: m.role === 'user' ? 'user' : 'assistant',
            content: m.content,
        }));

        // Server-side tools (managed by Anthropic): code execution sandbox.
        // Beta gated — adjust the tool type + beta header if Anthropic
        // updates the dated identifier.
        const SERVER_TOOLS = [
            { type: 'code_execution_20250522', name: 'code_execution' },
        ];
        // GHL pipelines + patient-intake avatar are Shumard-business services —
        // withheld on custom-event funnels (a different business's data).
        const BUSINESS_TOOLS = new Set(['get_ghl_pipeline_status', 'get_customer_avatar']);
        const funnelTools = standardFunnel ? INSIGHTS_TOOLS : INSIGHTS_TOOLS.filter(t => !BUSINESS_TOOLS.has(t.name));
        const allTools = [...funnelTools, ...SERVER_TOOLS];

        // GoHighLevel MCP — Anthropic runs the MCP client server-side. The
        // mcp_servers entry and its mcp_toolset must travel together (the API
        // rejects one without the other), so both are dropped on outOfTime.
        const GHL_MCP_SERVERS = (GHL_ENABLED && standardFunnel) ? [{
            type: 'url',
            name: 'ghl',
            url: 'https://services.leadconnectorhq.com/mcp/',
            authorization_token: GHL_MCP_TOKEN,
        }] : undefined;
        if (GHL_ENABLED && standardFunnel) allTools.push({ type: 'mcp_toolset', mcp_server_name: 'ghl' });

        const MAX_ITERS = 10;
        // Overall wall-clock budget for the whole tool loop. Kept under the nginx
        // proxy_read_timeout so we return a clean answer instead of letting the
        // gateway 504. Once spent, the next call forces a final text answer
        // (tool_choice none) from whatever data was already gathered.
        const DEADLINE_MS = 110_000;
        const PER_CALL_MS = 90_000;   // MCP server-side loops (many GHL calls in one turn) legitimately run long
        const startedAt = Date.now();
        let lastUsage = null;
        for (let iter = 0; iter < MAX_ITERS; iter++) {
            const outOfTime = Date.now() - startedAt > DEADLINE_MS;
            const callCtrl = new AbortController();
            const callTimer = setTimeout(() => callCtrl.abort(), PER_CALL_MS);
            let response;
            try {
                response = await fetch('https://api.anthropic.com/v1/messages', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'x-api-key': ANTHROPIC_API_KEY,
                        'anthropic-version': '2023-06-01',
                        'anthropic-beta': 'code-execution-2025-05-22' + (GHL_ENABLED ? ',mcp-client-2025-11-20' : ''),
                    },
                    body: JSON.stringify({
                        model: 'claude-sonnet-4-6',
                        max_tokens: 4096,
                        // Prompt caching, two breakpoints: the system block caches the
                        // stable tools+system prefix (reused across loop iterations and
                        // across chats on the same funnel); the top-level marker
                        // auto-caches the last message block so each iteration re-reads
                        // the history the previous one wrote.
                        cache_control: { type: 'ephemeral' },
                        system: [{ type: 'text', text: systemPrompt, cache_control: { type: 'ephemeral' } }],
                        // Once the budget is spent, force a text answer via
                        // tool_choice 'none' rather than dropping the tools array —
                        // removing tools would invalidate the cached tools+system
                        // prefix right when time is shortest.
                        tools: allTools,
                        mcp_servers: GHL_MCP_SERVERS,
                        tool_choice: outOfTime ? { type: 'none' } : undefined,
                        messages: apiMessages,
                    }),
                    signal: callCtrl.signal,
                });
            } catch (e) {
                clearTimeout(callTimer);
                if (e.name === 'AbortError') {
                    console.error(`❌ Chat[${funnel}]: Anthropic call aborted after ${PER_CALL_MS}ms (iter ${iter})`);
                    return res.status(504).json({ error: 'The AI took too long to respond. Try a narrower question or a shorter date range.' });
                }
                throw e;
            }
            clearTimeout(callTimer);

            if (!response.ok) {
                const errBody = await response.text();
                console.error('❌ Claude API error:', response.status, errBody);
                return res.status(502).json({ error: friendlyClaudeError(errBody), detail: errBody });
            }

            const result = await response.json();
            lastUsage = result.usage;

            // Server-side loop (code execution / MCP) paused mid-turn. Append the
            // assistant turn as-is and call again — the API resumes automatically;
            // adding a user message here would break the resume.
            if (result.stop_reason === 'pause_turn') {
                apiMessages.push({ role: 'assistant', content: result.content });
                continue;
            }

            if (result.stop_reason === 'tool_use') {
                // Only client-side tools need execution here. Server-side
                // tools (code_execution) are already run by Anthropic and
                // their results are embedded in the same response.
                const ourToolNames = new Set(INSIGHTS_TOOLS.map(t => t.name));
                const toolUses = (result.content || []).filter(c => c.type === 'tool_use' && ourToolNames.has(c.name));
                const serverUses = (result.content || []).filter(c => c.type === 'tool_use' && !ourToolNames.has(c.name));
                console.log(`🛠️  Chat[${funnel}] iter ${iter}: ${toolUses.length} client + ${serverUses.length} server tool call(s): ${[...toolUses, ...serverUses].map(t => t.name).join(', ')}`);

                if (toolUses.length === 0) {
                    // Only server tools fired — nothing to do client-side.
                    // The next API call will continue from this state.
                    apiMessages.push({ role: 'assistant', content: result.content });
                    apiMessages.push({ role: 'user', content: 'continue' });
                    continue;
                }

                const toolResults = [];
                for (const tu of toolUses) {
                    const out = await executeInsightsTool(tu.name, tu.input || {}, { funnel, userId: req.user.id });
                    toolResults.push({
                        type: 'tool_result',
                        tool_use_id: tu.id,
                        content: capToolResult(out),
                    });
                }

                apiMessages.push({ role: 'assistant', content: result.content });
                apiMessages.push({ role: 'user', content: toolResults });
                continue;
            }

            // end_turn / max_tokens / stop_sequence — done
            const reply = (result.content || [])
                .filter(c => c.type === 'text')
                .map(c => c.text)
                .join('\n')
                .trim() || 'No response generated.';
            return res.json({ reply, usage: lastUsage });
        }

        console.error(`❌ Chat[${funnel}]: tool loop exceeded ${MAX_ITERS} iterations`);
        return res.status(500).json({ error: 'Tool loop exceeded max iterations' });

    } catch (err) {
        console.error('❌ POST /api/insights/chat error:', err.message);
        res.status(500).json({ error: 'Internal server error', detail: err.message });
    }
});

// =============================================================================
// AI WORKER — admin-only operations agent (all analyst read tools + WRITE tools)
// =============================================================================
// The worker is the do-er counterpart to the AI Insights analyst: it records
// sales/events (backdated correctly), fixes daily numbers, links duplicate
// identities, repairs data via SQL, and verifies its own work. Every write-tool
// call is recorded in worker_audit_log. Endpoint is requireAdmin — viewers
// never see it (the frontend hides it, the server enforces it).

// "YYYY-MM-DD[ HH:mm[:ss]]" (no zone) is interpreted as America/Los_Angeles —
// that's how admins read times off GHL/webinar screens. ISO strings with an
// explicit zone (Z / ±HH:MM) are trusted as-is. Date-only lands at noon LA so
// DST edges can't shift the calendar day. Returns a Date, or null if unparsable.
function parseWorkerDatetime(input) {
    if (input === undefined || input === null || String(input).trim() === '') return new Date();
    const s = String(input).trim();
    if (/[zZ]$|[+-]\d{2}:?\d{2}$/.test(s)) {
        const d = new Date(s);
        return isNaN(d.getTime()) ? null : d;
    }
    const m = s.match(/^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2}))?)?$/);
    if (!m) {
        const d = new Date(s);
        return isNaN(d.getTime()) ? null : d;
    }
    const [, Y, Mo, D, H = '12', Mi = '0', Se = '0'] = m;
    const laOffsetMs = (utcDate) => {
        const p = Object.fromEntries(new Intl.DateTimeFormat('en-US', {
            timeZone: 'America/Los_Angeles', hour12: false,
            year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit',
        }).formatToParts(utcDate).map(x => [x.type, x.value]));
        return Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour % 24, +p.minute, +p.second) - utcDate.getTime();
    };
    const wallUtc = Date.UTC(+Y, +Mo - 1, +D, +H, +Mi, +Se);
    let result = new Date(wallUtc - laOffsetMs(new Date(wallUtc)));
    const off2 = laOffsetMs(result); // re-check across a DST boundary
    if (wallUtc - off2 !== result.getTime()) result = new Date(wallUtc - off2);
    return result;
}

const laDayISO = (d) => d.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });

// The daily_metrics column an event row counts toward (null = uncounted type).
function dailyColumnForEvent(ev, sourceMap, eventSet) {
    const t = ev.event_type;
    if (t === 'purchases') return sourceMap[ev.metadata?.source] || 'purchases_fb';
    if (MILESTONE_EVENT_TYPES.includes(t)) return milestoneKey(t, ev.metadata);
    if (eventSet.has(t)) return t;
    return null;
}

// Ensure the daily row exists, bump `column` by delta (clamped at 0 on the way
// down), and re-finalize when the day was already frozen so the canonical
// numbers pick up the change. Shared tail of add_sale/add_event/delete_event.
async function workerAdjustDay(funnel, isoDate, column, delta) {
    const sb = clientFor(funnel);
    const [y, mo, d] = isoDate.split('-');
    await sb.from('daily_metrics').upsert({ date: isoDate, day_of_week: getLADayOfWeek(`${mo}/${d}/${y}`) }, { onConflict: 'date', ignoreDuplicates: true });
    let adjusted = false;
    if (column) {
        if (delta < 0) {
            const { data: cur } = await sb.from('daily_metrics').select(column).eq('date', isoDate).maybeSingle();
            if (!cur || Number(cur[column]) <= 0) delta = 0; // don't drive counters negative
        }
        if (delta !== 0) {
            const { error } = await sb.rpc('increment_field', { p_date: isoDate, p_field: column, p_amount: delta });
            adjusted = !error;
            if (error) console.error(`⚠️ Worker[${funnel}]: counter ${column} ${delta > 0 ? '+' : ''}${delta} for ${isoDate} failed:`, error.message);
        }
    }
    let refinalized = false;
    const { data: dayRow } = await sb.from('daily_metrics').select('finalized_at').eq('date', isoDate).maybeSingle();
    if (dayRow?.finalized_at) {
        try {
            await finalizeDailyMetricsForDate(funnel, isoDate);
            refinalized = true;
        } catch (e) {
            console.error(`⚠️ Worker[${funnel}]: refinalize ${isoDate} failed:`, e.message);
        }
    }
    invalidateDedupForDate(funnel, isoDate);
    invalidateInsightsCache(funnel);
    return { counter_adjusted: adjusted, refinalized };
}

async function workerAddSale(funnel, input, ctx) {
    const sb = clientFor(funnel);
    const email = String(input.email || '').toLowerCase().trim();
    if (!email || !email.includes('@')) return { error: 'A valid buyer email is required.' };
    const source = input.source || 'Paid Ads';
    if (!purchaseSourceMap(funnel)[source]) return { error: `Unknown source "${source}". Valid: ${Object.keys(purchaseSourceMap(funnel)).join(', ')}` };
    const when = parseWorkerDatetime(input.datetime);
    if (!when) return { error: `Could not parse datetime "${input.datetime}". Use "YYYY-MM-DD HH:mm" (Pacific) or an ISO string.` };
    if (when.getTime() > Date.now() + 5 * 60 * 1000) return { error: `That datetime is in the future (${when.toISOString()}).` };

    const saleDay = laDayISO(when);

    // One purchase per email per LA day (mirrors the webhook dedup).
    const win = 36 * 60 * 60 * 1000;
    const { data: nearby } = await sb.from('events')
        .select('id, event_time, metadata')
        .eq('event_type', 'purchases')
        .ilike('email', email)
        .gte('event_time', new Date(when.getTime() - win).toISOString())
        .lte('event_time', new Date(when.getTime() + win).toISOString());
    const existing = (nearby || []).find(ev => laDayISO(new Date(ev.event_time)) === saleDay);
    if (existing && !input.skip_dedup) {
        return {
            duplicate: true,
            existing: { event_id: existing.id, event_time: existing.event_time, source: existing.metadata?.source || null },
            note: `${email} already has a purchase on ${saleDay} (LA). Nothing was written. If this is genuinely a second sale, confirm with the user and retry with skip_dedup: true.`,
        };
    }

    // Post-webinar detection, same rule as the webhook: Paid Ads / Sales A/B
    // purchase 12h+ after the buyer's most recent webinar engagement.
    let resolvedSource = source;
    let column = purchaseSourceMap(funnel)[source];
    if (['Paid Ads', 'Sales A', 'Sales B'].includes(source)) {
        const { data: engaged } = await sb.from('events')
            .select('event_time, event_type')
            .in('event_type', ['attended', 'replays'])
            .ilike('email', email)
            .lte('event_time', when.toISOString())
            .order('event_time', { ascending: false })
            .limit(1);
        if (engaged?.length && (when.getTime() - new Date(engaged[0].event_time).getTime()) / 3600000 >= 12) {
            resolvedSource = 'Post Webinar';
            column = 'purchases_postwebinar';
        }
    }

    const { data: evRow, error: evErr } = await sb.from('events').insert({
        event_type: 'purchases',
        name: input.name || null,
        email,
        phone: input.phone || null,
        event_time: when.toISOString(),
        metadata: { source: resolvedSource, added_by: 'ai_worker', added_by_email: ctx.userEmail || null },
    }).select('id').single();
    if (evErr) return { error: `Event insert failed: ${evErr.message}` };

    const tail = await workerAdjustDay(funnel, saleDay, column, 1);
    return {
        ok: true, event_id: evRow.id, email, source: resolvedSource, column,
        counted_on: saleDay, event_time_utc: when.toISOString(),
        event_time_la: when.toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }),
        ...tail,
        ...(resolvedSource !== source ? { note: `Auto-classified as Post Webinar (last webinar engagement was 12h+ before the sale).` } : {}),
    };
}

const workerEventTypes = (funnel) => [...eventCols(funnel), ...milestoneFields(funnel)];

async function workerAddEvent(funnel, input, ctx) {
    const sb = clientFor(funnel);
    const type = input.event_type;
    const WORKER_EVENT_TYPES = workerEventTypes(funnel);
    if (!WORKER_EVENT_TYPES.includes(type)) return { error: `event_type must be one of: ${WORKER_EVENT_TYPES.join(', ')}. For purchases use add_sale.` };
    const email = String(input.email || '').toLowerCase().trim();
    if (!email || !email.includes('@')) return { error: 'A valid email is required.' };
    const when = parseWorkerDatetime(input.datetime);
    if (!when) return { error: `Could not parse datetime "${input.datetime}".` };
    if (when.getTime() > Date.now() + 5 * 60 * 1000) return { error: `That datetime is in the future (${when.toISOString()}).` };

    const metadata = { ...(input.metadata && typeof input.metadata === 'object' ? input.metadata : {}) };
    let column = type;
    const milestoneParam = { stayeduntil: 'stayeduntil', watched: 'percent' }[type];
    if (milestoneParam) {
        const data = { [milestoneParam]: input[milestoneParam] ?? metadata[milestoneParam] };
        column = milestoneColumnFor(funnel, type, data);
        const unit = type === 'watched' ? 'pct' : 'min';
        if (!column) return { error: `${type} events need ${milestoneParam}: ${milestonesFor(funnel).filter(m => m.unit === unit).map(m => m.value).join(', ')}.` };
        metadata[milestoneParam] = milestoneValue(type, data);
    }

    const day = laDayISO(when);
    const win = 36 * 60 * 60 * 1000;
    let nearbyQ = sb.from('events')
        .select('id, event_time')
        .eq('event_type', type)
        .ilike('email', email)
        .gte('event_time', new Date(when.getTime() - win).toISOString())
        .lte('event_time', new Date(when.getTime() + win).toISOString());
    // A different milestone (25% vs 50%) on the same day is not a duplicate.
    if (milestoneParam) nearbyQ = nearbyQ.eq(`metadata->>${milestoneParam}`, String(metadata[milestoneParam]));
    const { data: nearby } = await nearbyQ;
    const existing = (nearby || []).find(ev => laDayISO(new Date(ev.event_time)) === day);
    if (existing && !input.skip_dedup) {
        return {
            duplicate: true,
            existing: { event_id: existing.id, event_time: existing.event_time },
            note: `${email} already has a ${type} event on ${day} (LA). Nothing was written. Retry with skip_dedup: true only if the user confirms it's a genuine second event.`,
        };
    }

    metadata.added_by = 'ai_worker';
    metadata.added_by_email = ctx.userEmail || null;
    const { data: evRow, error: evErr } = await sb.from('events').insert({
        event_type: type,
        name: input.name || null,
        email,
        phone: input.phone || null,
        event_time: when.toISOString(),
        metadata,
    }).select('id').single();
    if (evErr) return { error: `Event insert failed: ${evErr.message}` };

    const tail = await workerAdjustDay(funnel, day, column, 1);
    return {
        ok: true, event_id: evRow.id, email, event_type: type, column, counted_on: day,
        event_time_utc: when.toISOString(),
        event_time_la: when.toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }),
        ...tail,
    };
}

async function workerDeleteEvent(funnel, input) {
    const sb = clientFor(funnel);
    const id = Number(input.event_id);
    if (!id) return { error: 'event_id is required.' };
    const { data: ev, error } = await sb.from('events').select('*').eq('id', id).maybeSingle();
    if (error) return { error: error.message };
    if (!ev) return { error: `No event with id ${id}.` };

    const { error: delErr } = await sb.from('events').delete().eq('id', id);
    if (delErr) return { error: `Delete failed: ${delErr.message}` };

    const day = laDayISO(new Date(ev.event_time));
    const tail = await workerAdjustDay(funnel, day, dailyColumnForEvent(ev, purchaseSourceMap(funnel), eventColSet(funnel)), -1);
    return {
        ok: true,
        deleted: { event_id: ev.id, event_type: ev.event_type, email: ev.email, name: ev.name, event_time: ev.event_time, metadata: ev.metadata },
        counted_on: day, ...tail,
    };
}

async function workerUpdateEvent(funnel, input, ctx) {
    const sb = clientFor(funnel);
    const id = Number(input.event_id);
    if (!id) return { error: 'event_id is required.' };
    const { data: ev, error } = await sb.from('events').select('*').eq('id', id).maybeSingle();
    if (error) return { error: error.message };
    if (!ev) return { error: `No event with id ${id}.` };

    const patch = {};
    if (input.email !== undefined) patch.email = String(input.email).toLowerCase().trim() || null;
    if (input.name !== undefined) patch.name = input.name || null;
    if (input.phone !== undefined) patch.phone = input.phone || null;
    if (input.metadata_merge && typeof input.metadata_merge === 'object') {
        patch.metadata = { ...(ev.metadata || {}), ...input.metadata_merge, edited_by: 'ai_worker', edited_by_email: ctx.userEmail || null };
    }
    if (Object.keys(patch).length === 0) return { error: 'Nothing to update — pass email, name, phone, and/or metadata_merge. To change the time or source, delete and re-add the event instead (counters must move with it).' };
    if (patch.metadata?.source && patch.metadata.source !== ev.metadata?.source && ev.event_type === 'purchases') {
        return { error: 'Changing a purchase\'s source via metadata_merge would desync the daily counters. Delete the event and re-add it with the right source.' };
    }

    const { error: updErr } = await sb.from('events').update(patch).eq('id', id);
    if (updErr) return { error: updErr.message };

    const day = laDayISO(new Date(ev.event_time));
    const tail = await workerAdjustDay(funnel, day, null, 0); // no counter move; refinalize + cache
    return { ok: true, event_id: id, before: { email: ev.email, name: ev.name, phone: ev.phone }, applied: patch, ...tail };
}

const workerOverrideFields = (funnel) => ['fb_spend', 'fb_link_clicks', ...eventCols(funnel), 'purchases', ...purchaseSubCols(funnel), ...milestoneCols(funnel)];

async function workerSetOverride(funnel, input) {
    const sb = clientFor(funnel);
    const dateInput = parseDateInput(input.date);
    if (!dateInput) return { error: 'Invalid date. Use YYYY-MM-DD.' };
    const isoDate = dateToISO(dateInput);
    if (!input.values || typeof input.values !== 'object' || Array.isArray(input.values)) {
        return { error: 'Pass values: { field: number | null, ... }. null clears that field\'s override.' };
    }
    const WORKER_OVERRIDE_FIELDS = workerOverrideFields(funnel);
    const bad = Object.keys(input.values).filter(f => !WORKER_OVERRIDE_FIELDS.includes(f));
    if (bad.length) return { error: `Not overridable: ${bad.join(', ')}. Valid: ${WORKER_OVERRIDE_FIELDS.join(', ')}` };

    await sb.from('daily_metrics').upsert({ date: isoDate, day_of_week: getLADayOfWeek(dateInput) }, { onConflict: 'date', ignoreDuplicates: true });
    const { data: existing } = await sb.from('daily_metrics').select('overrides').eq('date', isoDate).maybeSingle();
    const merged = { ...(existing?.overrides || {}) };
    for (const [f, v] of Object.entries(input.values)) {
        if (v === null) delete merged[f];
        else merged[f] = (f === 'fb_spend') ? parseFloat(v) || 0 : parseInt(v) || 0;
    }
    const { error } = await sb.from('daily_metrics').update({ overrides: merged }).eq('date', isoDate);
    if (error) return { error: error.message };
    invalidateMetricsCache(funnel);
    invalidateInsightsCache(funnel);
    return { ok: true, date: isoDate, overrides: merged };
}

async function workerLinkIdentity(funnel, input, ctx) {
    const sb = clientFor(funnel);
    const alias = String(input.alias_email || '').toLowerCase().trim();
    const canonical = String(input.canonical_email || '').toLowerCase().trim();
    if (!alias || !canonical || !alias.includes('@') || !canonical.includes('@')) return { error: 'alias_email and canonical_email are both required.' };
    if (alias === canonical) return { error: 'alias and canonical are the same address.' };
    const { count } = await sb.from('events').select('id', { count: 'exact', head: true }).eq('event_type', 'registrations').ilike('email', canonical);
    if (!count) return { error: `No registration found for ${canonical} — the canonical side must be the registrant's email.` };
    const { error } = await sb.from('identity_links').upsert(
        { alias_email: alias, canonical_email: canonical, note: input.note || 'via ai_worker', created_by: ctx.userId, created_at: new Date().toISOString() },
        { onConflict: 'alias_email' });
    if (error) return { error: error.message };
    const b = getCacheBucket(funnel);
    b.identityLinks = undefined; b.stitchAliases = undefined;
    b.dedupCounts = {}; b.dedupTimestamps = {};
    invalidateMetricsCache(funnel);
    invalidateInsightsCache(funnel);
    return { ok: true, alias_email: alias, canonical_email: canonical };
}

async function workerUnlinkIdentity(funnel, input) {
    const sb = clientFor(funnel);
    const alias = String(input.alias_email || '').toLowerCase().trim();
    if (!alias) return { error: 'alias_email is required.' };
    const { error } = await sb.from('identity_links').delete().eq('alias_email', alias);
    if (error) return { error: error.message };
    const b = getCacheBucket(funnel);
    b.identityLinks = undefined; b.stitchAliases = undefined;
    b.dedupCounts = {}; b.dedupTimestamps = {};
    invalidateMetricsCache(funnel);
    invalidateInsightsCache(funnel);
    return { ok: true, unlinked: alias };
}

async function workerRunSQLWrite(funnel, input) {
    const sql = typeof input.query === 'string' ? input.query.trim().replace(/;+\s*$/, '') : '';
    if (!sql) return { error: 'query is required.' };
    if (sql.includes(';')) return { error: 'One statement at a time — no semicolon chaining.' };
    if (/\b(drop|truncate|alter|create|grant|revoke|vacuum|reindex|cluster)\b/i.test(sql) && input.confirm_danger !== true) {
        return { error: 'This statement contains DDL/TRUNCATE. Describe the exact change to the user first; retry with confirm_danger: true only after they explicitly approve.' };
    }
    const { data, error } = await clientFor(funnel).rpc('ai_run_sql_write', { query: sql });
    if (error) return { error: error.message };
    // Writes can touch anything — flush this funnel's caches wholesale.
    if (!/^select/i.test(sql)) {
        const b = getCacheBucket(funnel);
        b.dedupCounts = {}; b.dedupTimestamps = {};
        invalidateMetricsCache(funnel);
        invalidateInsightsCache(funnel);
    }
    return data;
}

function workerClearCache(funnel) {
    const b = getCacheBucket(funnel);
    const days = Object.keys(b.dedupCounts).length;
    b.dedupCounts = {}; b.dedupTimestamps = {};
    b.identityLinks = undefined; b.stitchAliases = undefined;
    invalidateMetricsCache(funnel);
    invalidateInsightsCache(funnel);
    return { ok: true, message: `Cache cleared (${days} days flushed)` };
}

async function workerGetAuditLog(funnel, input) {
    const limit = Math.min(Math.max(parseInt(input.limit) || 20, 1), 100);
    const { data, error } = await clientFor(funnel).from('worker_audit_log')
        .select('id, user_email, tool, input, result, created_at')
        .order('created_at', { ascending: false })
        .limit(limit);
    if (error) return { error: error.message };
    return { actions: data || [] };
}

const WORKER_TOOLS = [
    {
        name: 'add_sale',
        description: 'Record a purchase the webhooks missed — the RIGHT way to add a sale. Writes the event (source of truth), bumps the correct daily purchase column for the sale\'s LA calendar day, re-finalizes the day if it was frozen, and invalidates caches. Supports backdating: pass the real sale time and it lands on the right day. Auto-detects Post Webinar (Paid Ads / Sales A / Sales B sale 12h+ after the buyer\'s last webinar engagement). Refuses same-email-same-day duplicates unless skip_dedup is set.',
        input_schema: {
            type: 'object',
            properties: {
                email:      { type: 'string', description: 'Buyer email (required)' },
                name:       { type: 'string', description: 'Buyer name' },
                phone:      { type: 'string', description: 'Buyer phone' },
                source:     { type: 'string', description: 'Purchase source label exactly as configured for this funnel (the system prompt lists them). GHL "AI CHAT BOT" pipeline = "AI Bot". Default: Paid Ads. Invalid values are rejected with the valid list.' },
                datetime:   { type: 'string', description: 'When the sale happened. "YYYY-MM-DD HH:mm" is read as PACIFIC time; ISO with zone is trusted; omit for now.' },
                skip_dedup: { type: 'boolean', description: 'Set true ONLY after the user confirms a genuine second same-day sale for this email.' },
            },
            required: ['email'],
        },
    },
    {
        name: 'add_event',
        description: 'Record a non-purchase funnel event (registrations, attended, replays, viewedcta, clickedcta, stayeduntil, watched) that was missed. Same guarantees as add_sale: event + daily counter + refinalize + cache, backdating supported, same-day duplicate protection. For purchases use add_sale.',
        input_schema: {
            type: 'object',
            properties: {
                event_type:  { type: 'string', description: 'One of this funnel\'s configured event types (the system prompt lists them; invalid values are rejected with the valid list).' },
                email:       { type: 'string', description: 'Person\'s email (required)' },
                name:        { type: 'string' },
                phone:       { type: 'string' },
                datetime:    { type: 'string', description: '"YYYY-MM-DD HH:mm" Pacific, or ISO with zone. Omit for now.' },
                stayeduntil: { type: 'number', description: 'Minutes stayed — required when event_type is stayeduntil (one of the funnel\'s minute milestones, e.g. 45, 60, 80).' },
                percent:     { type: 'number', description: 'Percent of the video watched — required when event_type is watched (one of the funnel\'s percent milestones, e.g. 10, 25, 50, 75, 100).' },
                metadata:    { type: 'object', description: 'Extra metadata keys, e.g. {"variant":"A","webinar_datetime_utc":"July 22nd 2026, 11:35:00 pm"}. Match the shape of existing events (describe_journey_data shows real samples).' },
                skip_dedup:  { type: 'boolean', description: 'Set true only after the user confirms a genuine same-day duplicate.' },
            },
            required: ['event_type', 'email'],
        },
    },
    {
        name: 'update_event',
        description: 'Fix a recorded event\'s email, name, phone, or merge metadata keys — e.g. a typo\'d buyer email. Cannot move an event in time or change a purchase\'s source (delete and re-add instead, so counters follow). Re-finalizes the day when needed.',
        input_schema: {
            type: 'object',
            properties: {
                event_id:       { type: 'number', description: 'events.id to patch (find it via run_sql or get_contact_journey)' },
                email:          { type: 'string' },
                name:           { type: 'string' },
                phone:          { type: 'string' },
                metadata_merge: { type: 'object', description: 'Keys merged into the event\'s metadata (existing keys overwritten).' },
            },
            required: ['event_id'],
        },
    },
    {
        name: 'delete_event',
        description: 'Delete a wrongly-recorded event by id and decrement the matching daily counter for its LA day (re-finalizing frozen days). ALWAYS show the user the event (via run_sql / get_contact_journey) and get their explicit go-ahead before deleting. Returns the full deleted row so it can be re-added if this was a mistake.',
        input_schema: {
            type: 'object',
            properties: { event_id: { type: 'number', description: 'events.id to delete' } },
            required: ['event_id'],
        },
    },
    {
        name: 'set_metric_override',
        description: 'Set or clear admin display-overrides on a day\'s metrics — the same mechanism as editing a row in the dashboard. Overrides sit ON TOP of automated data and never modify raw counters or events. Use for corrections like "FB spend for Jul 3 should be $5,200". For a MISSED real sale/event, use add_sale/add_event instead so the person exists in the data.',
        input_schema: {
            type: 'object',
            properties: {
                date:   { type: 'string', description: 'YYYY-MM-DD' },
                values: { type: 'object', description: '{ field: number } to set, { field: null } to clear. Valid fields: the daily_metrics counter columns (the system prompt lists purchase sources); invalid fields are rejected with the valid list.' },
            },
            required: ['date', 'values'],
        },
    },
    {
        name: 'finalize_day',
        description: 'Recompute a past day\'s canonical numbers from its events (deduped) and freeze them — same as the dashboard\'s "Refinalize this day" button. Use after manual event surgery on an old day, or when the user says a day\'s displayed numbers look stale.',
        input_schema: {
            type: 'object',
            properties: { date: { type: 'string', description: 'YYYY-MM-DD' } },
            required: ['date'],
        },
    },
    {
        name: 'link_identity',
        description: 'Link an alias email to a registrant\'s canonical email so purchases/events under the alias count as the same person (e.g. someone bought under a different email than they registered with). The canonical side must have a registration. Clears dedup caches so numbers recompute.',
        input_schema: {
            type: 'object',
            properties: {
                alias_email:     { type: 'string', description: 'The secondary/other email' },
                canonical_email: { type: 'string', description: 'The registrant\'s email (must have a registration)' },
                note:            { type: 'string', description: 'Why this link exists' },
            },
            required: ['alias_email', 'canonical_email'],
        },
    },
    {
        name: 'unlink_identity',
        description: 'Remove an identity link by alias email. Confirm with the user before removing.',
        input_schema: {
            type: 'object',
            properties: { alias_email: { type: 'string' } },
            required: ['alias_email'],
        },
    },
    {
        name: 'run_sql_write',
        description: 'LAST-RESORT escape hatch: run ONE arbitrary SQL statement (INSERT/UPDATE/DELETE/SELECT; WITH … RETURNING works) against the funnel\'s schema when no dedicated tool fits. NEVER use it to add/remove events or sales — add_sale/add_event/delete_event keep counters, finalization, and caches in sync; raw SQL does not (you would have to fix those yourself). DDL/TRUNCATE additionally requires confirm_danger:true after explicit user approval. Caches are flushed automatically after writes. 10s timeout, SELECTs capped at 500 rows.',
        input_schema: {
            type: 'object',
            properties: {
                query:          { type: 'string', description: 'A single SQL statement.' },
                confirm_danger: { type: 'boolean', description: 'Required true for DDL/TRUNCATE — only after the user explicitly approved the exact statement.' },
            },
            required: ['query'],
        },
    },
    {
        name: 'clear_cache',
        description: 'Flush this funnel\'s server caches (dedup counts, metrics response, insights context, identity links) so the dashboard recomputes from the database. The write tools invalidate what they touch automatically — reach for this after external/direct DB changes or when the user says the dashboard looks stale.',
        input_schema: { type: 'object', properties: {} },
    },
    {
        name: 'get_audit_log',
        description: 'Recent AI-worker actions (who, which tool, input, result, when) from worker_audit_log — use when the user asks what the worker has done or to double-check a past action.',
        input_schema: {
            type: 'object',
            properties: { limit: { type: 'number', description: 'Max rows, default 20, max 100' } },
        },
    },
];

const WORKER_WRITE_TOOLS = new Set(['add_sale', 'add_event', 'update_event', 'delete_event', 'set_metric_override', 'finalize_day', 'link_identity', 'unlink_identity', 'run_sql_write', 'clear_cache']);

// Fire-and-forget audit trail. Failures are logged, never thrown — an audit
// hiccup must not fail the action itself (which already happened).
function workerAudit(funnel, ctx, tool, input, result) {
    let stored = result ?? null;
    try {
        const s = JSON.stringify(stored);
        if (s && s.length > 4000) stored = { truncated: s.slice(0, 4000) };
    } catch { stored = { unserializable: true }; }
    clientFor(funnel).from('worker_audit_log')
        .insert({ user_email: ctx.userEmail || null, tool, input: input || {}, result: stored })
        .then(({ error }) => { if (error) console.error(`⚠️ Worker[${funnel}]: audit insert failed:`, error.message); });
}

async function executeWorkerTool(name, input, ctx) {
    const { funnel } = ctx;
    let out;
    try {
        switch (name) {
            case 'add_sale':            out = await workerAddSale(funnel, input, ctx); break;
            case 'add_event':           out = await workerAddEvent(funnel, input, ctx); break;
            case 'update_event':        out = await workerUpdateEvent(funnel, input, ctx); break;
            case 'delete_event':        out = await workerDeleteEvent(funnel, input); break;
            case 'set_metric_override': out = await workerSetOverride(funnel, input); break;
            case 'finalize_day': {
                const dateInput = parseDateInput(input.date);
                if (!dateInput) { out = { error: 'Invalid date. Use YYYY-MM-DD.' }; break; }
                out = await finalizeDailyMetricsForDate(funnel, dateToISO(dateInput));
                invalidateDedupForDate(funnel, dateToISO(dateInput));
                invalidateInsightsCache(funnel);
                break;
            }
            case 'link_identity':       out = await workerLinkIdentity(funnel, input, ctx); break;
            case 'unlink_identity':     out = await workerUnlinkIdentity(funnel, input); break;
            case 'run_sql_write':       out = await workerRunSQLWrite(funnel, input); break;
            case 'clear_cache':         out = workerClearCache(funnel); break;
            case 'get_audit_log':       out = await workerGetAuditLog(funnel, input); break;
            default:
                return executeInsightsTool(name, input, ctx);
        }
    } catch (err) {
        out = { error: err.message || String(err) };
    }
    if (WORKER_WRITE_TOOLS.has(name)) {
        console.log(`🔧 Worker[${funnel}] ${ctx.userEmail}: ${name}(${JSON.stringify(input).slice(0, 300)})`);
        workerAudit(funnel, ctx, name, input, out);
    }
    return out;
}

app.post('/api/worker/chat', dashboardLimiter, requireAuth, requireAdmin, async (req, res) => {
    if (!ANTHROPIC_API_KEY) {
        return res.status(503).json({ error: 'AI Worker not configured — set ANTHROPIC_API_KEY' });
    }
    try {
        const { messages = [] } = req.body;
        if (!Array.isArray(messages) || messages.length === 0) {
            return res.status(400).json({ error: 'Send { messages: [{ role, content }] }' });
        }

        const funnel = req.funnel;
        const brand = brandFor(funnel);
        const today = new Date().toLocaleDateString('en-US', { timeZone: 'America/Los_Angeles' });
        const memory = await loadMemory(funnel, req.user.id);
        const memoryBlock = memory.length === 0
            ? '(no remembered facts yet — use the `remember` tool to save things future chats should know)'
            : memory.map(m => `- ${m.key}: ${m.value}`).join('\n');

        const ghlBlock = !GHL_ENABLED ? '' : `

GOHIGHLEVEL CRM (ghl MCP tools + get_ghl_pipeline_status):
- locationId: ${GHL_LOCATION_ID} — provide it wherever a GHL tool expects a location.
- For pipeline/stage/appointment REPORTING, use get_ghl_pipeline_status exactly as the analyst does (deduplicated buckets, never page opportunities one-by-one for segments).
- You MAY create or modify GHL records via the ghl MCP tools when the user asks — but GHL is the live patient CRM: state exactly what you will change (which contact/opportunity, which field, old → new) and get an explicit yes BEFORE any GHL write. Never bulk-modify GHL records.`;

        const systemPrompt = `You are the OPERATIONS WORKER for ${brand.brand}${brand.context ? `, ${brand.context}` : ''} — an admin-only agent on their ${brand.funnelName} analytics dashboard. Unlike the read-only analyst chat, you EXECUTE changes: record missed sales and funnel events (backdated correctly), fix daily numbers, link duplicate identities, repair data, and verify your own work. The person you are talking to is an authenticated admin.

TODAY'S DATE: ${today} (Los Angeles timezone)

HOW THE DATA WORKS (respect this model or numbers WILL drift):
- \`events\` is the source of truth — one row per funnel action (event_type, email, event_time in UTC, metadata jsonb). \`daily_metrics\` holds denormalized per-day counters, one column per stage / purchase source. The dashboard prefers DEDUPLICATED event counts for recent days; past days are frozen ("finalized") into canonical columns.
- Therefore a day's numbers = its events. add_sale / add_event / delete_event handle the FULL flow for you: event row + the right daily column for the sale's LA calendar day + re-finalize if the day was frozen + cache invalidation. NEVER manipulate events via run_sql_write when a dedicated tool fits.
- Purchase sources → columns: ${purchaseSources(funnel).map(s => `${s.source_label}→${s.column_name}`).join(', ')}. The GHL "AI CHAT BOT" pipeline corresponds to source "AI Bot". add_sale auto-detects Post Webinar (Paid Ads / Sales A / Sales B sale 12h+ after the buyer's last webinar engagement).
- One purchase per email per LA day is the dedup rule. add_sale reports duplicates instead of double-recording; use skip_dedup only after the user confirms a genuine second sale.
- Cosmetic corrections to a day's DISPLAYED numbers ("show 5 registrations for Jul 3") go through set_metric_override — overrides sit on top and never touch raw data. A MISSED real sale/event goes through add_sale/add_event so the person actually exists in the data.

OPERATING RULES (non-negotiable):
1. LOOK BEFORE YOU WRITE. Fetch the current state first (the person's events via get_contact_journey/run_sql, the day's metrics) and say what you found. If the user pastes a GHL opportunity, check whether it's already recorded before adding.
2. VERIFY AFTER YOU WRITE. Read the data back and confirm with specifics: event id, date, column, resulting value.
3. CONFIRM DESTRUCTIVE OR BULK ACTIONS FIRST. Deletes, multi-row updates, DDL, and any GHL modification: state exactly what will happen and wait for an explicit yes. A single additive action the user just asked for (e.g. "add this sale") needs no re-confirmation — do it.
4. NEVER INVENT DATA. Only write values the user gave you or a tool returned. Missing email/source/date → ask.
5. REPORT FAITHFULLY. Tool errors and dedup refusals are reported verbatim, never papered over. Every write you make lands in the audit log (get_audit_log).
6. TIMESTAMPS: tool datetimes like "2026-07-22 18:15" are read as PACIFIC time (that's how GHL and webinar screens display). Date-only lands at noon Pacific. The business runs on Pacific time — report all times in PT.

TIMEZONE (for SQL):
- All DB timestamps are UTC. Convert with \`event_time AT TIME ZONE 'America/Los_Angeles'\` for hour/day/date grouping; filter ranges on raw UTC event_time.
- \`events.metadata->>'webinar_datetime_utc'\` is UTC text like "April 11th 2026, 10:00:00 pm" (strip ordinal suffixes before parsing).

DATA INTEGRITY (users act on your numbers at face value):
- Every count, name, and value you present must come verbatim from a tool result in THIS conversation. Never derive counts across calls, never extrapolate past truncation flags, never list people beyond what a tool returned.
- If a fresh tool result contradicts something you said earlier, open with the correction.${ghlBlock}

REMEMBERED FACTS (shared with the analyst chat):
${memoryBlock}

TOOLS: you have every analyst read tool (get_metrics, journeys, segments, describe_journey_data, run_sql, ${GHL_ENABLED ? 'get_ghl_pipeline_status, ' : ''}etc.) PLUS the write tools (add_sale, add_event, update_event, delete_event, set_metric_override, finalize_day, link_identity, unlink_identity, run_sql_write, clear_cache, get_audit_log). Prefer the most specific tool; run_sql_write is the last resort.

${VIZ_FORMAT_GUIDE}
- Worker-specific: bold the key outcome ("**Recorded: 1 AI Bot sale for Jul 22**"); after a change show a short before → after in plain prose (or a small stats row), never a table.`;

        const TRIM_KEEP = 20;
        const trimmed = messages.length > TRIM_KEEP ? messages.slice(-TRIM_KEEP) : messages;
        const apiMessages = trimmed.map(m => ({
            role: m.role === 'user' ? 'user' : 'assistant',
            content: m.content,
        }));

        const SERVER_TOOLS = [
            { type: 'code_execution_20250522', name: 'code_execution' },
        ];
        const clientTools = [...INSIGHTS_TOOLS, ...WORKER_TOOLS];
        const allTools = [...clientTools, ...SERVER_TOOLS];

        const GHL_MCP_SERVERS = GHL_ENABLED ? [{
            type: 'url',
            name: 'ghl',
            url: 'https://services.leadconnectorhq.com/mcp/',
            authorization_token: GHL_MCP_TOKEN,
        }] : undefined;
        if (GHL_ENABLED) allTools.push({ type: 'mcp_toolset', mcp_server_name: 'ghl' });

        const toolCtx = { funnel, userId: req.user.id, userEmail: req.user.email };

        const MAX_ITERS = 12;
        const DEADLINE_MS = 110_000;
        const PER_CALL_MS = 90_000;
        const startedAt = Date.now();
        let lastUsage = null;
        for (let iter = 0; iter < MAX_ITERS; iter++) {
            const outOfTime = Date.now() - startedAt > DEADLINE_MS;
            const callCtrl = new AbortController();
            const callTimer = setTimeout(() => callCtrl.abort(), PER_CALL_MS);
            let response;
            try {
                response = await fetch('https://api.anthropic.com/v1/messages', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'x-api-key': ANTHROPIC_API_KEY,
                        'anthropic-version': '2023-06-01',
                        'anthropic-beta': 'code-execution-2025-05-22' + (GHL_ENABLED ? ',mcp-client-2025-11-20' : ''),
                    },
                    body: JSON.stringify({
                        model: 'claude-sonnet-5',
                        max_tokens: 4096,
                        cache_control: { type: 'ephemeral' },
                        system: [{ type: 'text', text: systemPrompt, cache_control: { type: 'ephemeral' } }],
                        tools: allTools,
                        mcp_servers: GHL_MCP_SERVERS,
                        tool_choice: outOfTime ? { type: 'none' } : undefined,
                        messages: apiMessages,
                    }),
                    signal: callCtrl.signal,
                });
            } catch (e) {
                clearTimeout(callTimer);
                if (e.name === 'AbortError') {
                    console.error(`❌ Worker[${funnel}]: Anthropic call aborted after ${PER_CALL_MS}ms (iter ${iter})`);
                    return res.status(504).json({ error: 'The AI took too long to respond. Try a narrower request.' });
                }
                throw e;
            }
            clearTimeout(callTimer);

            if (!response.ok) {
                const errBody = await response.text();
                console.error('❌ Claude API error (worker):', response.status, errBody);
                return res.status(502).json({ error: friendlyClaudeError(errBody), detail: errBody });
            }

            const result = await response.json();
            lastUsage = result.usage;

            if (result.stop_reason === 'pause_turn') {
                apiMessages.push({ role: 'assistant', content: result.content });
                continue;
            }

            if (result.stop_reason === 'tool_use') {
                const ourToolNames = new Set(clientTools.map(t => t.name));
                const toolUses = (result.content || []).filter(c => c.type === 'tool_use' && ourToolNames.has(c.name));
                const serverUses = (result.content || []).filter(c => c.type === 'tool_use' && !ourToolNames.has(c.name));
                console.log(`🛠️  Worker[${funnel}] iter ${iter}: ${toolUses.length} client + ${serverUses.length} server tool call(s): ${[...toolUses, ...serverUses].map(t => t.name).join(', ')}`);

                if (toolUses.length === 0) {
                    apiMessages.push({ role: 'assistant', content: result.content });
                    apiMessages.push({ role: 'user', content: 'continue' });
                    continue;
                }

                const toolResults = [];
                for (const tu of toolUses) {
                    const out = await executeWorkerTool(tu.name, tu.input || {}, toolCtx);
                    toolResults.push({
                        type: 'tool_result',
                        tool_use_id: tu.id,
                        content: capToolResult(out),
                    });
                }

                apiMessages.push({ role: 'assistant', content: result.content });
                apiMessages.push({ role: 'user', content: toolResults });
                continue;
            }

            const reply = (result.content || [])
                .filter(c => c.type === 'text')
                .map(c => c.text)
                .join('\n')
                .trim() || 'No response generated.';
            return res.json({ reply, usage: lastUsage });
        }

        console.error(`❌ Worker[${funnel}]: tool loop exceeded ${MAX_ITERS} iterations`);
        return res.status(500).json({ error: 'Tool loop exceeded max iterations' });

    } catch (err) {
        console.error('❌ POST /api/worker/chat error:', err.message);
        res.status(500).json({ error: 'Internal server error', detail: err.message });
    }
});

// =============================================================================
// CHAT CONVERSATION PERSISTENCE
// =============================================================================

// GET /api/insights/conversations — list all chats for the authenticated user
app.get('/api/insights/conversations', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data, error } = await supabase
            .from('chat_conversations')
            .select('id, title, updated_at')
            .eq('user_id', req.user.id)
            .order('updated_at', { ascending: false });

        if (error) throw error;
        res.json({ data: data || [] });
    } catch (err) {
        console.error('❌ GET /api/insights/conversations error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// GET /api/insights/conversations/:id — fetch a single conversation with messages
app.get('/api/insights/conversations/:id', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data, error } = await supabase
            .from('chat_conversations')
            .select('*')
            .eq('id', req.params.id)
            .eq('user_id', req.user.id)
            .single();

        if (error) {
            if (error.code === 'PGRST116') return res.status(404).json({ error: 'Conversation not found' });
            throw error;
        }
        res.json({ data });
    } catch (err) {
        console.error('❌ GET /api/insights/conversations/:id error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// PUT /api/insights/conversations/:id — create or update a conversation
app.put('/api/insights/conversations/:id', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { title, messages } = req.body;
        if (!Array.isArray(messages)) {
            return res.status(400).json({ error: 'messages must be an array' });
        }

        const { data, error } = await supabase
            .from('chat_conversations')
            .upsert({
                id: req.params.id,
                user_id: req.user.id,
                title: title || 'New chat',
                messages,
            }, { onConflict: 'id' })
            .select()
            .single();

        if (error) throw error;
        res.json({ success: true, data });
    } catch (err) {
        console.error('❌ PUT /api/insights/conversations error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// DELETE /api/insights/conversations/:id — delete a conversation
app.delete('/api/insights/conversations/:id', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { error } = await supabase
            .from('chat_conversations')
            .delete()
            .eq('id', req.params.id)
            .eq('user_id', req.user.id);

        if (error) throw error;
        res.json({ success: true });
    } catch (err) {
        console.error('❌ DELETE /api/insights/conversations error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// ─── AI Tools API — external tool-calling access (X-API-Key) ─────────────────
// Exposes the same INSIGHTS_TOOLS the built-in analyst uses, so an external AI
// app can drive them from its own LLM loop: GET the definitions, hand them to
// its model, POST each tool_use here, feed the JSON back as the tool_result.
// remember/forget are excluded — they personalize the in-app chat per dashboard
// user — so this surface is strictly read-only. Access is DENY BY DEFAULT:
// a key must carry an explicit scopes TEXT[] in public.api_keys naming the
// tools it may call ('*' = all). Keys without scopes — including the env keys
// API_KEY/NATIVE_API_KEY, which live in third-party webhook configs — get
// nothing, so shipping this feature grants no existing credential access to
// PII tools like run_sql. The key picks the funnel.

const EXTERNAL_TOOL_NAMES = new Set(
    INSIGHTS_TOOLS.map(t => t.name).filter(n => n !== 'remember' && n !== 'forget')
);

function allowedExternalTools(req) {
    const scopes = req.apiKeyScopes || []; // env keys never set scopes → no access
    if (scopes.includes('*')) return EXTERNAL_TOOL_NAMES;
    return new Set([...EXTERNAL_TOOL_NAMES].filter(n => scopes.includes(n)));
}

app.get('/api/ai/tools', webhookLimiter, authenticateWebhook, (req, res) => {
    const allowed = allowedExternalTools(req);
    res.json({
        funnel: req.funnel,
        tools: INSIGHTS_TOOLS.filter(t => allowed.has(t.name)),
    });
});

async function handleExternalTool(req, res, name, input, transform) {
    if (!EXTERNAL_TOOL_NAMES.has(name)) {
        return res.status(404).json({ error: `Unknown tool: ${name}` });
    }
    if (!allowedExternalTools(req).has(name)) {
        return res.status(403).json({ error: `This API key has no access to tool: ${name}` });
    }
    try {
        // userId is only consumed by remember/forget, which aren't exposed here.
        let result = await executeInsightsTool(name, input, { funnel: req.funnel, userId: null });
        if (transform) result = transform(result);
        res.json({ tool: name, funnel: req.funnel, result });
    } catch (err) {
        console.error(`❌ ${req.method} /api/ai/tools/${name} error:`, err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
}

// The full journey easily runs to hundreds of KB — the same page re-visited
// over and over, replay-heartbeat events every 5 minutes — which overflows
// downstream bots' message-size caps and cuts off the NEWEST entries. So the
// email shortcut returns a CONDENSED journey: contact + linked identities in
// full; pageviews rolled up per page and repeat events rolled up per label
// (count + first/last seen, entry sits at its LAST occurrence); timeline
// newest-first so the freshest signal survives any client-side truncation;
// the raw `visits`/`events` arrays (full duplicate rows of the timeline)
// replaced by an events_by_type count. The raw tool —
// POST /api/ai/tools/get_contact_journey — still returns the full object.
function condenseJourney(j) {
    if (!j || j.error || !Array.isArray(j.timeline)) return j;
    const roll = new Map();
    const rest = []; // tags pass through untouched — they're rare and each one is signal
    for (const t of j.timeline) {
        let key, entry;
        if (t.kind === 'pageview') {
            const path = String(t.url || '').split('?')[0] || t.label; // query strings collapse together
            key = `pv|${path}`;
            entry = { ts: t.ts, kind: 'pageviews', label: t.label, url: path, sales_page: t.sales_page || null };
        } else if (t.kind === 'event') {
            key = `ev|${t.label}|${t.email || ''}`; // per-label; distinct labels (Stayed 60m, Purchased (Sales A)) stay apart
            entry = { ts: t.ts, kind: 'event', event_type: t.event_type, label: t.label, source: t.source || null, email: t.email || null };
        } else { rest.push(t); continue; }
        let p = roll.get(key);
        if (!p) { p = { ...entry, count: 0, first: t.ts, last: t.ts }; roll.set(key, p); }
        p.count++;
        if (new Date(t.ts) < new Date(p.first)) p.first = t.ts;
        if (new Date(t.ts) > new Date(p.last)) { p.last = t.ts; p.ts = t.ts; }
    }
    const timeline = rest.concat([...roll.values()])
        .sort((a, b) => new Date(b.ts) - new Date(a.ts)); // newest first
    const events_by_type = {};
    for (const e of (j.events || [])) events_by_type[e.event_type] = (events_by_type[e.event_type] || 0) + 1;
    const { visits, events, ...keep } = j;
    return { ...keep, timeline, events_by_type, condensed: true, timeline_order: 'newest_first' };
}

// An '@' in the path segment means it's a contact EMAIL, not a tool name —
// /api/ai/tools/jane@example.com (GET or POST) returns that person's journey
// via get_contact_journey (condensed — see above), no body needed.
app.post('/api/ai/tools/:name', webhookLimiter, authenticateWebhook, async (req, res) => {
    const { name } = req.params;
    if (name.includes('@')) return handleExternalTool(req, res, 'get_contact_journey', { identifier: name }, condenseJourney);
    return handleExternalTool(req, res, name, req.body || {});
});

app.get('/api/ai/tools/:identifier', webhookLimiter, authenticateWebhook, async (req, res) => {
    const id = req.params.identifier;
    if (!id.includes('@')) {
        return res.status(404).json({ error: `Not an email: ${id}. GET /api/ai/tools/<email> looks up a contact; tools are executed with POST /api/ai/tools/<tool_name>.` });
    }
    return handleExternalTool(req, res, 'get_contact_journey', { identifier: id }, condenseJourney);
});


// =============================================================================
// TRACKING + CRM — shumard.js identity stitching (ported from the `tether` engine)
//
// Public, unauthenticated endpoints called by shumard.js on the client site:
//   GET  /shumard.js              — the tracking script (?tag= sets an auto-tag)
//   POST /api/sg/pageview      — log a pageview
//   POST /api/sg/lead          — email/phone captured on a form field
//   POST /api/sg/registration  — a form was submitted
//   POST /api/sg/tag           — apply a funnel tag (attended, replay, cta…)
//
// Writes go to the request's funnel schema via clientFor(resolveFunnel(req)),
// defaulting to `analytics` (public). The stitching engine fuses browser
// identities into one contact by session_id > email > shared-IP, following a
// merged_into chain. Mirrors tether/backend/server.py.
// =============================================================================

const ATTR_KNOWN_FIELDS = [
    'utm_source', 'utm_medium', 'utm_campaign', 'utm_term', 'utm_content',
    'utm_id', 'campaign_id', 'adset_id', 'ad_id',
    'fbclid', 'fbc', 'fbp', 'gclid', 'ttclid', 'source_link_tag', 'fb_ad_set_id', 'google_campaign_id',
    'source', 'traffic_source',   // email-link params: el → source, htrafficsource → traffic_source
    'email_click',                // "true" on the one pageview that opened an email link
];

// The tracker script is loaded once; per-request placeholders are swapped in.
const TRACKER_JS = (() => {
    try { return readFileSync(path.join(__dirname, 'tracking', 'shumard.js'), 'utf8'); }
    catch (e) { console.error('⚠️  Could not load tracking/shumard.js:', e.message); return ''; }
})();

function trackingClientIp(req) {
    const xff = req.headers['x-forwarded-for'];
    if (xff) return String(xff).split(',')[0].trim();
    const real = req.headers['x-real-ip'];
    if (real) return String(real).trim();
    return req.ip || null;
}

function normEmail(email) {
    if (!email || typeof email !== 'string') return null;
    return email.trim().toLowerCase() || null;
}

// Clean an attribution object: known fields (capped at 500 chars) + an `extra`
// map for every unrecognised param. Empty → {}.
function safeAttribution(raw) {
    if (!raw || typeof raw !== 'object') return {};
    const cap = (v) => String(v).slice(0, 500);
    const out = {};
    for (const k of ATTR_KNOWN_FIELDS) if (raw[k]) out[k] = cap(raw[k]);
    const extra = {};
    for (const [k, v] of Object.entries(raw)) {
        if (k === 'extra' || ATTR_KNOWN_FIELDS.includes(k)) continue;
        if (v) extra[k] = cap(v);
    }
    if (raw.extra && typeof raw.extra === 'object') {
        for (const [k, v] of Object.entries(raw.extra)) if (v) extra[k] = cap(v);
    }
    if (Object.keys(extra).length) out.extra = extra;
    return out;
}

// True only when there are real UTM/click-ID signals (ignores `extra`).
function hasRealAttribution(attr) {
    if (!attr || typeof attr !== 'object') return false;
    return Object.entries(attr).some(([k, v]) => k !== 'extra' && v);
}

// Fill base's empty fields from incoming (base wins); union the `extra` maps.
function mergeAttribution(base, incoming) {
    const merged = { ...(base && typeof base === 'object' ? base : {}) };
    if (!incoming || typeof incoming !== 'object') return merged;
    for (const [k, v] of Object.entries(incoming)) {
        if (k === 'extra') continue;
        if (v && !merged[k]) merged[k] = v;
    }
    if (incoming.extra && typeof incoming.extra === 'object') {
        const ex = { ...(merged.extra && typeof merged.extra === 'object' ? merged.extra : {}) };
        for (const [k, v] of Object.entries(incoming.extra)) if (v && !ex[k]) ex[k] = v;
        if (Object.keys(ex).length) merged.extra = ex;
    }
    return merged;
}

const NAME_SUFFIXES = new Set(['jr', 'jr.', 'sr', 'sr.', 'ii', 'iii', 'iv', 'v', 'phd', 'ph.d', 'ph.d.', 'md', 'm.d', 'm.d.', 'esq', 'esq.', 'dds', 'd.d.s', 'd.d.s.']);
function parseFullName(full) {
    if (!full || typeof full !== 'string') return [null, null];
    const name = full.trim().split(/\s+/).join(' ');
    if (!name) return [null, null];
    let parts = name.split(' ');
    while (parts.length > 1) {
        const last = parts[parts.length - 1].toLowerCase();
        if (NAME_SUFFIXES.has(last) || NAME_SUFFIXES.has(last.replace(/\.$/, ''))) parts = parts.slice(0, -1);
        else break;
    }
    if (parts.length === 0) return [null, null];
    if (parts.length === 1) return [parts[0], null];
    if (parts.length === 2) return [parts[0], parts[1]];
    return [parts.slice(0, -1).join(' '), parts[parts.length - 1]];
}

// Follow merged_into to the surviving root contact_id. Cycle-guarded.
async function resolveContactId(sb, contactId) {
    const visited = new Set();
    let cid = contactId;
    while (cid && !visited.has(cid)) {
        visited.add(cid);
        const { data } = await sb.from('tracking_contacts').select('merged_into').eq('contact_id', cid).maybeSingle();
        if (!data || !data.merged_into) return cid;
        cid = data.merged_into;
    }
    return contactId;
}

// Create or update a contact. Caller passes the resolved (non-merged) contact_id.
async function upsertContact(sb, data, nowIso, clientIp) {
    const cid = data.contact_id;
    if (!cid) return;

    let firstName = data.first_name || null;
    let lastName = data.last_name || null;
    if (data.name && !firstName && !lastName) [firstName, lastName] = parseFullName(data.name);
    const email = normEmail(data.email);

    const { data: existing } = await sb.from('tracking_contacts').select('*').eq('contact_id', cid).maybeSingle();

    if (existing) {
        const update = { updated_at: nowIso };
        if (data.name) update.name = data.name;
        if (email) update.email = email;
        if (data.phone) update.phone = data.phone;
        if (data.session_id) update.session_id = data.session_id;
        if (firstName && !existing.first_name) update.first_name = firstName;
        if (lastName && !existing.last_name) update.last_name = lastName;
        if (clientIp && !existing.client_ip) update.client_ip = clientIp;
        if (data.user_agent && !existing.user_agent) update.user_agent = String(data.user_agent).slice(0, 1000);
        if (data.attribution) {
            const merged = mergeAttribution(existing.attribution, safeAttribution(data.attribution));
            if (JSON.stringify(merged) !== JSON.stringify(existing.attribution || {})) update.attribution = merged;
        }
        await sb.from('tracking_contacts').update(update).eq('contact_id', cid);
    } else {
        // Only create a contact with identity OR meaningful attribution. Pure
        // anonymous loads are skipped — their visits are still logged and will be
        // attached once the contact is identified (and stitched).
        const attr = safeAttribution(data.attribution);
        const hasIdentity = !!(data.name || email || data.phone || firstName || lastName);
        const hasExtra = !!(attr.extra && Object.keys(attr.extra).length);
        if (!hasIdentity && !hasRealAttribution(attr) && !hasExtra) return;

        const row = {
            contact_id: cid,
            session_id: data.session_id || null,
            client_ip: clientIp || null,
            user_agent: data.user_agent ? String(data.user_agent).slice(0, 1000) : null,
            name: data.name || null,
            email,
            phone: data.phone || null,
            first_name: firstName,
            last_name: lastName,
            attribution: attr,
            created_at: nowIso,
            updated_at: nowIso,
        };
        const { error } = await sb.from('tracking_contacts').insert(row);
        if (error) {
            // Race: a concurrent request inserted first — fall back to update.
            const update = { updated_at: nowIso };
            if (data.name) update.name = data.name;
            if (email) update.email = email;
            if (data.phone) update.phone = data.phone;
            if (data.session_id) update.session_id = data.session_id;
            await sb.from('tracking_contacts').update(update).eq('contact_id', cid);
        }
    }
}

async function logVisit(sb, contactId, sessionId, currentUrl, referrerUrl, pageTitle, attribution, nowIso, clientIp) {
    if (!currentUrl) return null;
    const { data, error } = await sb.from('tracking_page_visits').insert({
        contact_id: contactId,
        session_id: sessionId || null,
        client_ip: clientIp || null,
        current_url: currentUrl,
        referrer_url: referrerUrl || null,
        page_title: pageTitle || null,
        attribution: safeAttribution(attribution),
        timestamp: nowIso,
    }).select('id').maybeSingle();
    if (error) { console.error('track: logVisit failed:', error.message); return null; }
    return data ? data.id : null;
}

// Merge child contact into parent: copy identity/attribution where the parent is
// empty, union tags, reassign the child's visits + tag-events to the parent, and
// mark the child merged_into the parent.
async function doStitch(sb, parentId, childId, nowIso) {
    if (parentId === childId) return { status: 'same', contact_id: parentId };
    const { data: parent } = await sb.from('tracking_contacts').select('*').eq('contact_id', parentId).maybeSingle();
    const { data: child } = await sb.from('tracking_contacts').select('*').eq('contact_id', childId).maybeSingle();
    if (!parent || !child) return { status: 'not_found' };
    if (child.merged_into === parentId) return { status: 'already_merged', merged_into: parentId };

    // Already merged into a DIFFERENT parent → un-merge first, then re-merge.
    if (child.merged_into && child.merged_into !== parentId) {
        const oldParentId = child.merged_into;
        const { data: oldParent } = await sb.from('tracking_contacts').select('merged_children').eq('contact_id', oldParentId).maybeSingle();
        if (oldParent) {
            await sb.from('tracking_contacts')
                .update({ merged_children: (oldParent.merged_children || []).filter((x) => x !== childId) })
                .eq('contact_id', oldParentId);
        }
        await sb.from('tracking_page_visits').update({ contact_id: childId })
            .eq('contact_id', oldParentId).eq('original_contact_id', childId);
        await sb.from('tracking_tag_events').update({ contact_id: childId })
            .eq('contact_id', oldParentId).eq('original_contact_id', childId);
        await sb.from('tracking_contacts').update({ merged_into: null }).eq('contact_id', childId);
    }

    const parentUpdate = { updated_at: nowIso };
    for (const f of ['name', 'email', 'phone', 'first_name', 'last_name', 'session_id', 'client_ip']) {
        if (child[f] && !parent[f]) parentUpdate[f] = child[f];
    }
    const mergedAttr = mergeAttribution(parent.attribution, child.attribution);
    if (JSON.stringify(mergedAttr) !== JSON.stringify(parent.attribution || {})) parentUpdate.attribution = mergedAttr;

    const unionTags = Array.from(new Set([...(parent.tags || []), ...(child.tags || [])]));
    if (unionTags.length !== (parent.tags || []).length) parentUpdate.tags = unionTags;

    const mc = parent.merged_children || [];
    if (!mc.includes(childId)) mc.push(childId);
    parentUpdate.merged_children = mc;

    await sb.from('tracking_contacts').update(parentUpdate).eq('contact_id', parentId);

    // Reassign child's visits + tag-events → parent (original_contact_id keeps provenance)
    await sb.from('tracking_page_visits').update({ contact_id: parentId, original_contact_id: childId }).eq('contact_id', childId);
    await sb.from('tracking_tag_events').update({ contact_id: parentId, original_contact_id: childId }).eq('contact_id', childId);

    await sb.from('tracking_contacts').update({ merged_into: parentId, updated_at: nowIso }).eq('contact_id', childId);
    console.log(`🔗 Stitched ${childId.slice(0, 8)} → ${parentId.slice(0, 8)}`);
    return { status: 'stitched', parent_contact_id: parentId, child_contact_id: childId };
}

// Stitch contacts sharing a session_id (strongest signal — shared cross-frame
// via postMessage). Prefer attribution-rich, then identity-rich, then older as parent.
async function sessionAutoStitch(sb, contactId, sessionId, nowIso) {
    if (!sessionId) return;
    const { data: contacts } = await sb.from('tracking_contacts')
        .select('*').eq('session_id', sessionId).is('merged_into', null).neq('contact_id', contactId).limit(20);
    if (!contacts || !contacts.length) return;
    let current = (await sb.from('tracking_contacts').select('*').eq('contact_id', contactId).maybeSingle()).data;
    if (!current || current.merged_into) return;
    const hasIdentity = (c) => !!(c.email || c.phone || c.name);
    for (const cand of contacts) {
        const cAttr = hasRealAttribution(current.attribution), candAttr = hasRealAttribution(cand.attribution);
        const cId = hasIdentity(current), candId = hasIdentity(cand);
        if (cAttr && !candAttr) await doStitch(sb, contactId, cand.contact_id, nowIso);
        else if (candAttr && !cAttr) await doStitch(sb, cand.contact_id, contactId, nowIso);
        else if (cId && !candId) await doStitch(sb, contactId, cand.contact_id, nowIso);
        else if (candId && !cId) await doStitch(sb, cand.contact_id, contactId, nowIso);
        else if ((current.created_at || '') <= (cand.created_at || '')) await doStitch(sb, contactId, cand.contact_id, nowIso);
        else await doStitch(sb, cand.contact_id, contactId, nowIso);
        current = (await sb.from('tracking_contacts').select('*').eq('contact_id', contactId).maybeSingle()).data;
        if (!current || current.merged_into) break;
    }
}

// Stitch contacts sharing an IP within a 15-minute window: attribution↔identity
// cross-match, or the iframe-companion rule (attribution-rich + fully anonymous).
// Skips entirely on crowded/shared IPs (guard below).
async function ipAutoStitch(sb, contactId, clientIp, nowIso) {
    if (!clientIp) return;
    // Crowded-IP guard: more than 3 non-merged contacts on one IP = a shared address
    // (office NAT, mobile CGNAT, VPN). Flag them all and skip IP-stitch so strangers
    // behind one IP are never fused. (Email + session stitching still apply.)
    const { count: ipCount } = await sb.from('tracking_contacts')
        .select('*', { count: 'exact', head: true })
        .eq('client_ip', clientIp).is('merged_into', null);
    if ((ipCount || 0) > 3) {
        await sb.from('tracking_contacts')
            .update({ flagged_shared_ip: true })
            .eq('client_ip', clientIp).is('merged_into', null).eq('flagged_shared_ip', false);
        return;
    }
    // 3-hour window: the funnel is register → ~2h webinar → checkout, so same-person
    // sessions on one IP can be hours apart. (Still guarded by the >3-contacts shared-IP
    // skip above and the same-user_agent check below, so strangers aren't fused.)
    const IP_STITCH_WINDOW_MS = 3 * 60 * 60 * 1000;
    const windowStart = new Date(Date.now() - IP_STITCH_WINDOW_MS).toISOString();
    const { data: candidates } = await sb.from('tracking_contacts')
        .select('*').eq('client_ip', clientIp).is('merged_into', null).neq('contact_id', contactId)
        .gte('created_at', windowStart).limit(10);
    if (!candidates || !candidates.length) return;
    const current = (await sb.from('tracking_contacts').select('*').eq('contact_id', contactId).maybeSingle()).data;
    if (!current || current.merged_into) return;
    const hasId = (c) => !!(c.email || c.phone);
    const cAttr = hasRealAttribution(current.attribution), cId = hasId(current);
    for (const cand of candidates) {
        // Shared-IP guard: never merge two different devices/browsers (NAT, carriers,
        // households). If both sides report a user agent and they differ, skip.
        if (current.user_agent && cand.user_agent && current.user_agent !== cand.user_agent) continue;
        const candAttr = hasRealAttribution(cand.attribution), candId = hasId(cand);
        if (cAttr && candId && !cId && !candAttr) { await doStitch(sb, contactId, cand.contact_id, nowIso); break; }
        else if (candAttr && cId && !cAttr && !candId) { await doStitch(sb, cand.contact_id, contactId, nowIso); break; }
        else if (cAttr && !candAttr && !candId) { await doStitch(sb, contactId, cand.contact_id, nowIso); break; }
        else if (candAttr && !cAttr && !cId) { await doStitch(sb, cand.contact_id, contactId, nowIso); break; }
    }
}

// Stitch contacts sharing an email — the richer contact (attribution/identity)
// becomes the parent. Returns the surviving contact_id.
async function emailAutoStitch(sb, contactId, email, nowIso) {
    const e = normEmail(email);
    if (!e) return contactId;
    const { data: existing } = await sb.from('tracking_contacts')
        .select('*').eq('email', e).is('merged_into', null).neq('contact_id', contactId).limit(1).maybeSingle();
    if (!existing) return contactId;
    const current = (await sb.from('tracking_contacts').select('*').eq('contact_id', contactId).maybeSingle()).data;
    if (!current || current.merged_into) return contactId;
    const richness = (c) => {
        let s = 0; const a = c.attribution || {};
        if (a.fbclid) s += 10;
        if (a.gclid) s += 10;
        if (a.utm_source || a.utm_medium || a.utm_campaign) s += 5;
        if (c.phone) s += 3;
        if (c.name) s += 2;
        if (c.first_name && c.last_name) s += 2;
        if (c.tags) s += c.tags.length;
        return s;
    };
    const [parentId, childId] = richness(current) > richness(existing)
        ? [contactId, existing.contact_id]
        : [existing.contact_id, contactId];
    await doStitch(sb, parentId, childId, nowIso);
    return parentId;
}

// Apply a tag to a contact (idempotent set membership). Logs a timeline event the
// first time the tag is seen for that contact.
async function applyTag(sb, contactId, tag, currentUrl, nowIso, clientIp) {
    const eid = await resolveContactId(sb, contactId);
    const { data: existing } = await sb.from('tracking_contacts').select('contact_id, tags').eq('contact_id', eid).maybeSingle();
    let firstTime = true;
    if (existing) {
        const tags = existing.tags || [];
        if (tags.includes(tag)) firstTime = false;
        else await sb.from('tracking_contacts').update({ tags: [...tags, tag], updated_at: nowIso }).eq('contact_id', eid);
    } else {
        await sb.from('tracking_contacts').insert({
            contact_id: eid, client_ip: clientIp || null, tags: [tag], attribution: {}, created_at: nowIso, updated_at: nowIso,
        });
    }
    if (firstTime) {
        await sb.from('tracking_tag_events').insert({ contact_id: eid, tag, current_url: currentUrl || null, timestamp: nowIso });
    }
    await ipAutoStitch(sb, eid, clientIp, nowIso);
    return eid;
}

// ─── Tracking script ─────────────────────────────────────────────────────────
app.get('/shumard.js', (req, res) => {
    const backendUrl = (process.env.TRACKING_PUBLIC_URL || `${req.protocol}://${req.get('host')}`).replace(/\/+$/, '');
    const tag = req.query.tag ? String(req.query.tag).replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64) : '';
    const body = TRACKER_JS
        .replace(/__TRACKING_BACKEND_URL__/g, backendUrl)
        .replace(/__TRACKING_AUTO_TAG__/g, tag);
    res.set('Content-Type', 'application/javascript; charset=utf-8');
    res.set('Cache-Control', 'no-cache, no-store, must-revalidate');
    res.send(body);
});

// ─── Tracking ingestion ────────────────────────────────────────────────────────
// Bot/scanner guard for every tracking endpoint (replies ok so the bot won't retry).
app.use('/api/sg', (req, res, next) => {
    if (isLikelyBot(req, req.body && req.body.user_agent)) return res.json({ status: 'ok', skipped: 'bot' });
    next();
});

app.post('/api/sg/pageview', trackLimiter, async (req, res) => {
    try {
        const sb = clientFor(resolveFunnel(req));
        const now = new Date().toISOString();
        const ip = trackingClientIp(req);
        const d = req.body || {};
        if (!d.contact_id) return res.status(400).json({ error: 'contact_id required' });
        const eid = await resolveContactId(sb, d.contact_id);
        await upsertContact(sb, { contact_id: eid, session_id: d.session_id, attribution: d.attribution, user_agent: d.user_agent }, now, ip);
        // email_click marks the one pageview that opened an email link (the visit's own
        // attribution only; the contact's stored attribution stays clean).
        const visitAttr = d.email_click === true ? { ...(d.attribution || {}), email_click: true } : d.attribution;
        const vid = await logVisit(sb, eid, d.session_id, d.current_url, d.referrer_url, d.page_title, visitAttr, now, ip);
        await ipAutoStitch(sb, eid, ip, now);
        res.json({ status: 'ok', visit_id: vid, contact_id: eid });
    } catch (e) { console.error('❌ POST /api/sg/pageview:', e.message); res.status(500).json({ error: 'tracking error' }); }
});

app.post('/api/sg/lead', trackLimiter, async (req, res) => {
    try {
        const sb = clientFor(resolveFunnel(req));
        const now = new Date().toISOString();
        const ip = trackingClientIp(req);
        const d = req.body || {};
        if (!d.contact_id) return res.status(400).json({ error: 'contact_id required' });
        let eid = await resolveContactId(sb, d.contact_id);
        await upsertContact(sb, {
            contact_id: eid, session_id: d.session_id, email: d.email, phone: d.phone,
            name: d.name, first_name: d.first_name, last_name: d.last_name,
            attribution: d.attribution, user_agent: d.user_agent,
        }, now, ip);
        if (d.email) eid = await emailAutoStitch(sb, eid, d.email, now);   // email is the most reliable match
        await sessionAutoStitch(sb, eid, d.session_id, now);
        await ipAutoStitch(sb, eid, ip, now);
        res.json({ status: 'ok', contact_id: eid });
    } catch (e) { console.error('❌ POST /api/sg/lead:', e.message); res.status(500).json({ error: 'tracking error' }); }
});

app.post('/api/sg/registration', trackLimiter, async (req, res) => {
    try {
        const sb = clientFor(resolveFunnel(req));
        const now = new Date().toISOString();
        const ip = trackingClientIp(req);
        const d = req.body || {};
        if (!d.contact_id) return res.status(400).json({ error: 'contact_id required' });
        let eid = await resolveContactId(sb, d.contact_id);
        await upsertContact(sb, {
            contact_id: eid, session_id: d.session_id, email: d.email, phone: d.phone,
            name: d.name, first_name: d.first_name, last_name: d.last_name,
            attribution: d.attribution, user_agent: d.user_agent,
        }, now, ip);
        if (d.current_url) await logVisit(sb, eid, d.session_id, d.current_url, d.referrer_url, d.page_title || 'Registration', d.attribution, now, ip);
        if (d.email) eid = await emailAutoStitch(sb, eid, d.email, now);
        await sessionAutoStitch(sb, eid, d.session_id, now);
        await ipAutoStitch(sb, eid, ip, now);
        res.json({ status: 'ok', contact_id: eid });
    } catch (e) { console.error('❌ POST /api/sg/registration:', e.message); res.status(500).json({ error: 'tracking error' }); }
});

app.post('/api/sg/tag', trackLimiter, async (req, res) => {
    try {
        const sb = clientFor(resolveFunnel(req));
        const now = new Date().toISOString();
        const ip = trackingClientIp(req);
        const d = req.body || {};
        if (!d.contact_id || !d.tag) return res.status(400).json({ error: 'contact_id and tag required' });
        const tag = String(d.tag).replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
        if (!tag) return res.status(400).json({ error: 'invalid tag' });
        const eid = await applyTag(sb, d.contact_id, tag, d.current_url, now, ip);
        res.json({ status: 'ok', contact_id: eid, tag });
    } catch (e) { console.error('❌ POST /api/sg/tag:', e.message); res.status(500).json({ error: 'tracking error' }); }
});


// =============================================================================
// CRM — read endpoints (the people spine: tracking_contacts ⋈ events by email)
//
//   GET /api/crm/contacts        — paginated, searchable people list (crm_people view)
//   GET /api/crm/contacts/:id    — one person + full chronological journey
//   GET /api/crm/stats           — funnel counts for the CRM header
//
// Gated by requireAuth (PII). Reads the funnel schema via clientFor(req.funnel).
// =============================================================================

// Human labels for funnel events shown on the journey timeline.
const CRM_EVENT_LABELS = {
    registrations: 'Registered', attended: 'Attended', replays: 'Watched replay',
    viewedcta: 'Saw CTA', clickedcta: 'Clicked CTA', purchases: 'Purchased', stayeduntil: 'Stayed on webinar', watched: 'Watched video',
};

function crmStageFromTypes(types) {
    if (types.has('purchases')) return 'purchase';
    if (types.has('clickedcta')) return 'clickedcta';
    if (types.has('viewedcta')) return 'viewedcta';
    if (types.has('replays')) return 'replay';
    if (types.has('attended')) return 'attended';
    if (types.has('registrations')) return 'registration';
    return 'lead';
}

app.get('/api/crm/contacts', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const sb = clientFor(req.funnel);
        const { search = '', stage = '', sales_page = '' } = req.query;
        const sqlEsc = (s) => String(s).replace(/'/g, "''");
        const lim = Math.min(Math.max(parseInt(req.query.limit, 10) || 100, 1), 200);
        const off = Math.max(parseInt(req.query.offset, 10) || 0, 0);
        const salesMap = await getSalesPageMap(req.funnel);

        let rows, count;
        if (sales_page) {
            // Sales-page filter: people (root contact) who — themselves or via a stitched
            // child — hit the named page. Done entirely in SQL via an EXISTS subquery so the
            // candidate set is never marshalled into a PostgREST .in() (URL-length safe).
            const want = String(sales_page).trim().toLowerCase();
            const urls = Object.entries(salesMap)
                .filter(([url, label]) => label.toLowerCase() === want || url.toLowerCase() === want)
                .map(([url]) => url);
            if (!urls.length) return res.json({ data: [], total: 0 });
            const urlList = urls.map((u) => `'${sqlEsc(u)}'`).join(',');
            const conds = [
                `p.contact_id IS NOT NULL`,
                `EXISTS (SELECT 1 FROM tracking_page_visits v LEFT JOIN tracking_contacts c ON c.contact_id = v.contact_id
                         WHERE coalesce(c.merged_into, v.contact_id) = p.contact_id
                           AND split_part(v.current_url,'?',1) IN (${urlList}))`,
            ];
            if (stage) conds.push(`p.stage = '${sqlEsc(stage)}'`);
            if (search) {
                const s = sqlEsc(String(search).replace(/[%,()]/g, ' ').trim());
                if (s) conds.push(`(p.email ILIKE '%${s}%' OR p.name ILIKE '%${s}%' OR p.phone ILIKE '%${s}%')`);
            }
            const where = conds.join(' AND ');
            const cRes = await sb.rpc('ai_run_sql', { query: `SELECT count(*)::int AS n FROM crm_people p WHERE ${where}` });
            if (cRes.error) throw new Error(cRes.error.message);
            count = (Array.isArray(cRes.data) && cRes.data[0]?.n) || 0;
            const pRes = await sb.rpc('ai_run_sql', { query: `SELECT p.* FROM crm_people p WHERE ${where} ORDER BY p.last_activity DESC NULLS LAST LIMIT ${lim} OFFSET ${off}` });
            if (pRes.error) throw new Error(pRes.error.message);
            rows = pRes.data || [];
        } else {
            let q = sb.from('crm_people').select('*', { count: 'exact' });
            if (stage) q = q.eq('stage', stage);
            if (search) {
                // Strip PostgREST or()-breaking chars (commas separate conditions; % is a wildcard)
                const s = String(search).replace(/[%,()]/g, ' ').trim();
                if (s) q = q.or(`email.ilike.%${s}%,name.ilike.%${s}%,phone.ilike.%${s}%`);
            }
            q = q.order('last_activity', { ascending: false, nullsFirst: false }).range(off, off + lim - 1);
            const { data, error, count: c } = await q;
            if (error) throw error;
            rows = data || [];
            count = c || 0;
        }
        // Attach visit_count for just this page's tracked contacts (one query;
        // keeps the view free of a per-row subquery across all ~13k people).
        const ids = rows.filter((r) => r.contact_id).map((r) => r.contact_id);
        const counts = {};
        if (ids.length) {
            const { data: vrows } = await sb.from('tracking_page_visits').select('contact_id').in('contact_id', ids);
            for (const v of vrows || []) counts[v.contact_id] = (counts[v.contact_id] || 0) + 1;
        }
        for (const r of rows) r.visit_count = r.contact_id ? (counts[r.contact_id] || 0) : 0;
        // Flag people who have LINKED identities — merged child contacts that carry an
        // email or phone (a different identity fused into this person). One query for
        // this page's contacts, same pattern as visit_count (keeps the view lean).
        const linkedParents = new Set();
        if (ids.length) {
            const byId = {};
            for (const r of rows) if (r.contact_id) byId[r.contact_id] = { email: (r.email || '').toLowerCase().trim(), phone: normalizePhoneKey(r.phone) };
            const { data: krows } = await sb.from('tracking_contacts')
                .select('merged_into, email, phone').in('merged_into', ids);
            for (const k of krows || []) {
                const p = byId[k.merged_into]; if (!p) continue;
                const ce = (k.email || '').toLowerCase().trim();
                const cp = normalizePhoneKey(k.phone);
                // A real linked identity = a DIFFERENT EMAIL. Same email = same person
                // (journey already merged), so it never counts — even if a duplicate
                // contact carried a different phone. No-email child links only by phone.
                const differs = ce ? (ce !== p.email) : (!!cp && cp !== p.phone);
                if (differs) linkedParents.add(k.merged_into);
            }
        }
        for (const r of rows) r.has_linked = r.contact_id ? linkedParents.has(r.contact_id) : false;
        // Attach sales_pages_hit: the named sales/checkout pages each person (root contact,
        // including stitched children) has visited. One aggregated query for this page's
        // contacts, matched against the configured sales-page map.
        const salesByRoot = {};
        if (ids.length && Object.keys(salesMap).length) {
            const idList = ids.map((i) => `'${sqlEsc(i)}'`).join(',');
            const urlList = Object.keys(salesMap).map((u) => `'${sqlEsc(u)}'`).join(',');
            const { data: sprows } = await sb.rpc('ai_run_sql', {
                query: `SELECT DISTINCT coalesce(c.merged_into, v.contact_id) AS root, split_part(v.current_url,'?',1) AS url
                        FROM tracking_page_visits v
                        LEFT JOIN tracking_contacts c ON c.contact_id = v.contact_id
                        WHERE split_part(v.current_url,'?',1) IN (${urlList})
                          AND coalesce(c.merged_into, v.contact_id) IN (${idList})`,
            });
            for (const sr of sprows || []) {
                const label = salesMap[sr.url]; if (!label) continue;
                (salesByRoot[sr.root] || (salesByRoot[sr.root] = new Set())).add(label);
            }
        }
        for (const r of rows) r.sales_pages_hit = r.contact_id && salesByRoot[r.contact_id] ? [...salesByRoot[r.contact_id]] : [];
        res.json({ data: rows, total: count || 0 });
    } catch (err) {
        console.error('❌ GET /api/crm/contacts error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

app.get('/api/crm/stats', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const sb = clientFor(req.funnel);
        // One pass over the view (tiny boolean columns) tallied in JS — a single DB
        // hit, ~2x faster than 8 separate count queries. If the people count ever
        // grows past a few hundred thousand, swap this for a crm_stats() RPC.
        const { data, error } = await sb
            .from('crm_people')
            .select('is_tracked,has_registration,has_attended,has_replay,has_viewedcta,has_clickedcta,has_purchase')
            .range(0, 199999);
        if (error) throw error;
        const rows = data || [];
        const s = { total: rows.length, tracked: 0, registrations: 0, attended: 0, replays: 0, viewedcta: 0, clickedcta: 0, purchases: 0 };
        for (const r of rows) {
            if (r.is_tracked) s.tracked++;
            if (r.has_registration) s.registrations++;
            if (r.has_attended) s.attended++;
            if (r.has_replay) s.replays++;
            if (r.has_viewedcta) s.viewedcta++;
            if (r.has_clickedcta) s.clickedcta++;
            if (r.has_purchase) s.purchases++;
        }
        res.json(s);
    } catch (err) {
        console.error('❌ GET /api/crm/stats error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Assemble one person's complete journey: identity + a single chronological timeline
// merging page views, tag fires (by contact_id) and funnel events (by email AND by
// matching phone — so a sale under a different email but same phone still attaches).
// Returns null when no such contact/email exists. Shared by the CRM detail endpoint and
// the get_contact_journey AI tool.
async function buildContactJourney(sb, raw, funnel = null) {
    let contactId = null, email = null, contact = null;
    if (raw.includes('@')) {
        email = normEmail(raw);
        const { data } = await sb.from('tracking_contacts').select('*').eq('email', email).is('merged_into', null).limit(1).maybeSingle();
        if (data) { contact = data; contactId = data.contact_id; }
    } else {
        contactId = await resolveContactId(sb, raw);
        const { data } = await sb.from('tracking_contacts').select('*').eq('contact_id', contactId).maybeSingle();
        if (data) { contact = data; email = data.email; }
    }
    if (!contactId && !email) return null;

    // ── Gather the full identity cluster: the root tracked contact + every contact
    //    merged INTO it (the stitch engine fuses by session_id / email / IP-window).
    //    This lets someone who registered under one email and purchased under another
    //    — linked by same browser/IP — read as ONE person/journey. Note: an alias
    //    email only links here if shumard.js actually captured it as a contact and the
    //    stitch merged it; a purchase email never seen by the tracker still won't link.
    let clusterContacts = contact ? [contact] : [];
    if (contactId) {
        const { data: kids } = await sb.from('tracking_contacts')
            .select('*').eq('merged_into', contactId).limit(200);
        clusterContacts = clusterContacts.concat(kids || []);
    }
    const clusterIds = [...new Set(clusterContacts.map(c => c.contact_id).filter(Boolean))];
    const clusterEmails = [...new Set(
        clusterContacts.map(c => (c.email || '').toLowerCase()).filter(Boolean)
            .concat(email ? [email.toLowerCase()] : [])
    )];

    // Timeline sources: page views + tag fires for ALL cluster contact_ids; funnel
    // events for ALL cluster emails (one ilike fetch per alias email, then merged).
    const visitQ = clusterIds.length
        ? sb.from('tracking_page_visits').select('*').in('contact_id', clusterIds).order('timestamp', { ascending: true }).limit(2000)
        : Promise.resolve({ data: [] });
    const tagQ = clusterIds.length
        ? sb.from('tracking_tag_events').select('*').in('contact_id', clusterIds).order('timestamp', { ascending: true }).limit(1000)
        : Promise.resolve({ data: [] });
    const eventQ = clusterEmails.length
        ? Promise.all(clusterEmails.map(e => sb.from('events').select('*').ilike('email', e).limit(1000)))
            .then(rs => ({ data: rs.flatMap(r => r.data || []) }))
        : Promise.resolve({ data: [] });
    const [{ data: visits }, { data: tags }, { data: rawEvents }] = await Promise.all([visitQ, tagQ, eventQ]);

    // ── Phone-based gather ──────────────────────────────────────────────────
    // Email-only matching orphans a sale made under a DIFFERENT email. Also pull events
    // whose phone (normalized to the last 10 digits) matches this person's phone —
    // anchored on the tracked contacts' phones AND the email-matched events' phones — so
    // a same-person purchase under another checkout email still attaches to the journey.
    const normPhone = (p) => { const d = String(p || '').replace(/\D/g, ''); return d.length >= 10 ? d.slice(-10) : ''; };
    const clusterPhones = [...new Set(
        clusterContacts.map(c => normPhone(c.phone))
            .concat((rawEvents || []).map(e => normPhone(e.phone)))
            .filter(Boolean)
    )];
    let phoneEvents = [];
    if (clusterPhones.length) {
        const list = clusterPhones.map(p => `'${p}'`).join(','); // 10-digit strings only — safe
        const { data } = await sb.rpc('ai_run_sql', {
            query: `SELECT * FROM events WHERE phone IS NOT NULL AND right(regexp_replace(phone, '\\D', '', 'g'), 10) IN (${list}) LIMIT 1000`,
        });
        phoneEvents = data || [];
    }

    // De-dupe by id (the email- and phone-matched sets overlap; id collapses them).
    const seenEv = new Set();
    const events = [...(rawEvents || []), ...phoneEvents].filter(e => {
        const k = e.id ?? `${e.event_type}|${(e.email || '').toLowerCase()}|${e.event_time}`;
        if (seenEv.has(k)) return false; seenEv.add(k); return true;
    }).sort((a, b) => new Date(a.event_time) - new Date(b.event_time));

    // Named sales/checkout pages → label a matching pageview "Visited <label>" (path-only
    // match, query strings ignored) so /checkout2 reads as "Visited Sales B" on the timeline.
    const salesMap = funnel ? await getSalesPageMap(funnel) : {};
    const salesLabelFor = (u) => (u ? (salesMap[String(u).split('?')[0]] || null) : null);

    const timeline = [];
    for (const v of (visits || [])) {
        const sp = salesLabelFor(v.current_url);
        timeline.push({ ts: v.timestamp, kind: 'pageview', label: sp ? `Visited ${sp}` : (v.page_title || 'Page view'), url: v.current_url, referrer: v.referrer_url || null, sales_page: sp });
    }
    for (const t of (tags || [])) timeline.push({ ts: t.timestamp, kind: 'tag', label: CRM_EVENT_LABELS[t.tag] || t.tag, tag: t.tag, url: t.current_url || null });
    for (const e of events) {
        let label = CRM_EVENT_LABELS[e.event_type] || e.event_type;
        if (e.event_type === 'stayeduntil' && e.metadata && e.metadata.stayeduntil) label = `Stayed ${e.metadata.stayeduntil}m`;
        if (e.event_type === 'watched' && e.metadata && e.metadata.percent != null) label = `Watched ${e.metadata.percent}%`;
        if (e.event_type === 'purchases' && e.metadata && e.metadata.source) label = `Purchased (${e.metadata.source})`;
        timeline.push({ ts: e.event_time, kind: 'event', event_type: e.event_type, label, source: (e.metadata && e.metadata.source) || null, email: e.email || null });
    }
    timeline.sort((a, b) => new Date(a.ts) - new Date(b.ts));

    const types = new Set(events.map((e) => e.event_type));
    const evName = events.map((e) => e.name).find(Boolean) || null;
    const evPhone = events.map((e) => e.phone).find(Boolean) || null;

    // Linked identities = the OTHER identities fused into this person: tracked alias
    // contacts in the cluster, plus any distinct funnel-event email that isn't the
    // primary (e.g. a purchase made under a different checkout email).
    const primaryEmail = ((contact && contact.email) || email || '').toLowerCase().trim();
    const primaryPhone = normalizePhoneKey((contact && contact.phone) || evPhone);
    const linkedMap = new Map();
    const addLinked = (em, ph, cid, tracked) => {
        // A linked identity = a DIFFERENT EMAIL (a genuine second identity). Same email
        // is the same person — their journey is already merged here — so never list it,
        // even if a duplicate contact carried a different phone. A contact with NO email
        // is linked only via a different phone.
        const e = (em || '').toLowerCase().trim();
        const p = normalizePhoneKey(ph);
        const differs = e ? (e !== primaryEmail) : (!!p && p !== primaryPhone);
        if (!differs) return;
        const key = e || p;
        if (!linkedMap.has(key)) linkedMap.set(key, { email: em || null, phone: ph || null, contact_id: cid || null, tracked: !!tracked });
    };
    for (const cc of clusterContacts) {
        if (cc.contact_id === contactId) continue; // skip the primary/root
        addLinked(cc.email, cc.phone, cc.contact_id, true);
    }
    for (const e of events) {
        const le = (e.email || '').toLowerCase();
        if (le && le !== primaryEmail) addLinked(e.email, e.phone, null, false);
    }
    const linked = [...linkedMap.values()];

    return {
        contact: {
            contact_id: contactId,
            email: (contact && contact.email) || email,
            name: (contact && contact.name) || evName,
            phone: (contact && contact.phone) || evPhone,
            first_name: (contact && contact.first_name) || null,
            last_name: (contact && contact.last_name) || null,
            attribution: (contact && contact.attribution) || {},
            tags: (contact && contact.tags) || [],
            is_tracked: !!contactId,
            is_shared_ip: !!(contact && contact.flagged_shared_ip),
            merged_children: (contact && contact.merged_children) || [],
            created_at: (contact && contact.created_at) || null,
            stage: crmStageFromTypes(types),
        },
        timeline,
        visits: (visits || []).map((v) => ({ ...v, sales_page: salesLabelFor(v.current_url) })),
        events,
        linked,
        stats: { visit_count: (visits || []).length, event_count: events.length, tag_count: (tags || []).length, linked_count: linked.length },
    };
}

app.get('/api/crm/contacts/:id', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const journey = await buildContactJourney(clientFor(req.funnel), decodeURIComponent(req.params.id), req.funnel);
        if (!journey) return res.status(404).json({ error: 'Contact not found' });
        res.json(journey);
    } catch (err) {
        console.error('❌ GET /api/crm/contacts/:id error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// ─── Manual identity links (admin) — match a sale/event under one email to its
//     real registrant so it counts in the correct A/B variant ──────────────────
const variantOfRegistrantEmail = async (supabase, emailLower) => {
    // The own-tag variant of this person's first tagged registration (A/B) or null.
    const { data } = await supabase.from('events').select('event_time, metadata')
        .eq('event_type', 'registrations').ilike('email', emailLower).order('event_time', { ascending: true });
    for (const r of data || []) {
        const v = String(r.metadata?.variant || '').trim().toUpperCase();
        if (isVariant(v)) return v;
    }
    return null;
};

// GET /api/crm/links — list all manual links (admin)
app.get('/api/crm/links', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });
        const { data, error } = await supabase.from('identity_links').select('*').order('created_at', { ascending: false });
        if (error) throw error;
        res.json({ data: data || [] });
    } catch (err) {
        console.error('❌ GET /api/crm/links error:', err.message);
        res.status(500).json({ error: 'Failed to list links (is the identity_links migration applied?)' });
    }
});

// POST /api/crm/link — link alias_email → canonical_email (admin). The canonical must
// be a registrant; we return its variant so the UI can confirm what the sale now counts as.
app.post('/api/crm/link', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });

        const alias = String(req.body?.alias_email || '').toLowerCase().trim();
        const canonical = String(req.body?.canonical_email || '').toLowerCase().trim();
        if (!alias || !canonical) return res.status(400).json({ error: 'alias_email and canonical_email are required' });
        if (alias === canonical) return res.status(400).json({ error: 'alias and canonical email must differ' });

        // The canonical must actually be a registrant (so it carries a variant to inherit).
        const { count: regCount } = await supabase.from('events').select('*', { count: 'exact', head: true })
            .eq('event_type', 'registrations').ilike('email', canonical);
        if (!regCount) return res.status(400).json({ error: `No registration found for ${canonical} — link to the registrant's email.` });

        const { error } = await supabase.from('identity_links').upsert(
            { alias_email: alias, canonical_email: canonical, note: req.body?.note || null, created_by: req.user.id, created_at: new Date().toISOString() },
            { onConflict: 'alias_email' });
        if (error) throw error;

        // Refresh cached links + force variant recompute.
        const b = getCacheBucket(req.funnel);
        b.identityLinks = undefined;
        b.stitchAliases = undefined;
        b.dedupCounts = {}; b.dedupTimestamps = {};
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        const variant = await variantOfRegistrantEmail(supabase, canonical);
        console.log(`🔗 [${req.funnel}] linked ${alias} → ${canonical} (variant ${variant || 'undetected'})`);
        res.json({ ok: true, alias_email: alias, canonical_email: canonical, variant });
    } catch (err) {
        console.error('❌ POST /api/crm/link error:', err.message);
        res.status(500).json({ error: err.message || 'Failed to create link' });
    }
});

// DELETE /api/crm/link?alias_email=... — remove a link (admin)
app.delete('/api/crm/link', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });
        const alias = String(req.query.alias_email || '').toLowerCase().trim();
        if (!alias) return res.status(400).json({ error: 'alias_email required' });
        const { error } = await supabase.from('identity_links').delete().eq('alias_email', alias);
        if (error) throw error;
        const b = getCacheBucket(req.funnel);
        b.identityLinks = undefined;
        b.stitchAliases = undefined;
        b.dedupCounts = {}; b.dedupTimestamps = {};
        invalidateMetricsCache(req.funnel);
        invalidateInsightsCache(req.funnel);
        res.json({ ok: true });
    } catch (err) {
        console.error('❌ DELETE /api/crm/link error:', err.message);
        res.status(500).json({ error: err.message || 'Failed to delete link' });
    }
});


// Email performance — email clicks (tracking_page_visits where traffic_source=email)
// grouped by source (el), tied to purchasers by email. Counts only (no revenue data).
// Shared by the Email Report endpoint and the get_email_report AI tool.
// The RPC returns SQL failures as JSON objects as well as ordinary PostgREST errors.
function emailReportRows(result) {
    if (result.error || !Array.isArray(result.data)) {
        throw new Error(result.error?.message || result.data?.error || 'Email report data is unavailable');
    }
    return result.data;
}

// An email click = a person opening an email link to a page on an LA day (repeat
// opens of the same page that day count once). Two kinds of link are recognised:
//  • GHL links: utm_source=email stays in the landing URL (the tracker never strips
//    UTMs), so that visit is exactly the click — history included.
//  • el/htrafficsource links: the tracker strips those params and keeps them in the
//    browser, so later page views look tagged too. Since 2026-12-10 shumard.js flags
//    the opening pageview (attribution.email_click = "true"); before that, the
//    person's first tagged visit per el source stands in for the click.
// Each click gets a label when the link names its email: utm_campaign › utm_content
// or hcategory for GHL links, the el source for el links. Email checkout pages
// (app_settings.email_checkout_pages, a URL list) count every visit, tagged or not.
// "Buyer" = purchased at/after the click (or checkout visit), optionally within
// window days. EMAIL_UTM_SQL must match idx_tracking_visits_email_utm verbatim.
const EMAIL_PAGE_SQL = (col) => `lower(rtrim(split_part(split_part(${col},'?',1),'#',1),'/'))`;
const EMAIL_UTM_SQL = (col) => `${col} ~* '[?&]utm_source=email([&#]|$)'`;
const urlParamSQL = (col, key) => `nullif(replace(substring(${col} from '[?&]${key}=([^&#]*)'), '+', ' '), '')`;
function normalizeCheckoutUrl(raw) {
    const u = String(raw || '').trim().toLowerCase().split('?')[0].split('#')[0].replace(/\/+$/, '');
    return /^https?:\/\/[^/\s]+\S*$/.test(u) ? u : null;
}
async function getEmailCheckoutPages(funnel) {
    const { data } = await clientFor(funnel).from('app_settings').select('value').eq('key', 'email_checkout_pages').maybeSingle();
    return Array.isArray(data?.value) ? data.value : [];
}
const ISO_DAY = /^\d{4}-\d{2}-\d{2}$/;
function emailReportWindow(windowDays) {
    const n = parseInt(windowDays, 10);
    return n > 0 ? Math.min(n, 3650) : 0;
}
function emailReportRange(from, to) {
    to = ISO_DAY.test(to || '') ? to : laDayISO(new Date());
    from = ISO_DAY.test(from || '') && from <= to ? from : '2020-01-01';
    return { from, to };
}
function emailReportCTEs({ from, to, win, pages }) {
    const lo = `(${sqlLit(from)}::date::timestamp AT TIME ZONE 'America/Los_Angeles')`;
    const hi = `((${sqlLit(to)}::date + 1)::timestamp AT TIME ZONE 'America/Los_Angeles')`;
    const pageList = pages.length ? `ARRAY[${pages.map(sqlLit).join(',')}]` : `ARRAY[]::text[]`;
    const src = `coalesce(nullif(v.attribution->>'source',''),'(no source)')`;
    // Named only from the link itself (a stored el source may be from an older email).
    const utmLabel = `coalesce(nullif(concat_ws(' › ', ${urlParamSQL('v.current_url', 'utm_campaign')}, ${urlParamSQL('v.current_url', 'utm_content')}), ''), ${urlParamSQL('v.current_url', 'hcategory')})`;
    return {
        // b = the row's LEFT JOIN on buys (one row per email), so lookups hash-join.
        bought: (x) => win
            ? `coalesce((SELECT bool_or(t >= ${x}.ts AND t <= ${x}.ts + interval '1 day' * ${win}) FROM unnest(b.times) t), false)`
            : `coalesce(b.last_buy >= ${x}.ts, false)`,
        sql: `tagged AS (
            SELECT v.contact_id, v.timestamp AS ts, v.current_url, v.client_ip, ${src} AS source,
                   coalesce(v.attribution->>'email_click' = 'true', false) AS flagged,
                   row_number() OVER (PARTITION BY v.contact_id, ${src} ORDER BY v.timestamp) AS nth
            FROM tracking_page_visits v
            WHERE lower(v.attribution->>'traffic_source') = 'email'
        ), raw_clicks AS (
            SELECT v.contact_id, v.timestamp AS ts, v.current_url, v.client_ip, ${utmLabel} AS label,
                   (${urlParamSQL('v.current_url', 'utm_campaign')} IS NOT NULL OR ${urlParamSQL('v.current_url', 'utm_content')} IS NOT NULL) AS named
            FROM tracking_page_visits v
            WHERE ${EMAIL_UTM_SQL('v.current_url')} AND v.timestamp >= ${lo} AND v.timestamp < ${hi}
            UNION ALL
            SELECT t.contact_id, t.ts, t.current_url, t.client_ip, nullif(t.source, '(no source)'), false
            FROM tagged t
            WHERE (t.flagged OR t.nth = 1) AND t.ts >= ${lo} AND t.ts < ${hi}
        ), clicks AS MATERIALIZED (
            SELECT DISTINCT ON (person, page, day) * FROM (
                SELECT r.*, lower(c.email) AS email, c.name, coalesce(lower(c.email), r.contact_id::text) AS person,
                       ${EMAIL_PAGE_SQL('r.current_url')} AS page,
                       (r.ts AT TIME ZONE 'America/Los_Angeles')::date AS day
                FROM raw_clicks r LEFT JOIN tracking_contacts c ON c.contact_id = r.contact_id
            ) j
            ORDER BY person, page, day, (label IS NULL), ts
        ), checkout AS MATERIALIZED (
            SELECT v.timestamp AS ts, ${EMAIL_PAGE_SQL('v.current_url')} AS page,
                   lower(c.email) AS email, coalesce(lower(c.email), v.contact_id::text) AS person,
                   (v.timestamp AT TIME ZONE 'America/Los_Angeles')::date AS day
            FROM tracking_page_visits v LEFT JOIN tracking_contacts c ON c.contact_id = v.contact_id
            WHERE ${EMAIL_PAGE_SQL('v.current_url')} = ANY(${pageList}) AND v.timestamp >= ${lo} AND v.timestamp < ${hi}
        ), checkout_last AS MATERIALIZED (
            SELECT person, max(ts) AS last_ts FROM checkout GROUP BY person
        ), buys AS MATERIALIZED (
            SELECT lower(email) AS email, max(event_time) AS last_buy, array_agg(event_time) AS times FROM events
            WHERE event_type = 'purchases' AND email IS NOT NULL AND event_time >= ${lo}
            GROUP BY 1
        )`,
    };
}
// Funnels without visitor tracking (only the main funnel's schema has the tracking
// tables; native lacks even ai_run_sql) have no email clicks: empty, not an error.
const emailTablesMissing = (r) => /does not exist|could not find the (table|function)/i.test(r.error?.message || r.data?.error || '');

async function getEmailReportData(funnel, { windowDays, from: rawFrom, to: rawTo } = {}) {
    const sb = clientFor(funnel);
    const win = emailReportWindow(windowDays);
    const { from, to } = emailReportRange(rawFrom, rawTo);
    const pages = await getEmailCheckoutPages(funnel).catch(() => []);
    const { sql, bought } = emailReportCTEs({ from, to, win, pages });
    const scored = `c2 AS (
            SELECT cl.day, cl.page, cl.label, cl.named, cl.person, ${bought('cl')} AS bought,
                   coalesce(kl.last_ts >= cl.ts, false) AS reached
            FROM clicks cl
            LEFT JOIN buys b ON b.email = cl.email
            LEFT JOIN checkout_last kl ON kl.person = cl.person
        )`;
    const measures = `count(*)::int AS clicks, count(DISTINCT person)::int AS people,
               (count(DISTINCT person) FILTER (WHERE bought))::int AS buyers,
               (count(DISTINCT person) FILTER (WHERE reached))::int AS reached_checkout`;
    // Separate queries keep each result under ai_run_sql's 500-row cap.
    const byDaySql = `WITH ${sql}, ${scored}
        SELECT GROUPING(day)::int AS g_day, day::text AS day, ${measures}
        FROM c2 GROUP BY GROUPING SETS ((day), ())`;
    const byPageSql = `WITH ${sql}, ${scored}
        SELECT GROUPING(page)::int AS g_page, page, label, bool_or(named) AS named, ${measures}
        FROM c2 GROUP BY GROUPING SETS ((page), (label))
        ORDER BY clicks DESC LIMIT 400`;
    const checkoutSql = `WITH ${sql}, k2 AS (
            SELECT k.day, k.page, k.person, ${bought('k')} AS bought
            FROM checkout k LEFT JOIN buys b ON b.email = k.email
        )
        SELECT GROUPING(day)::int AS g_day, GROUPING(page)::int AS g_page, day::text AS day, page,
               count(*)::int AS visits, count(DISTINCT person)::int AS visitors,
               (count(DISTINCT person) FILTER (WHERE bought))::int AS buyers
        FROM k2 GROUP BY GROUPING SETS ((day), (page), ())`;
    const [r1, r2, r3] = await Promise.all([
        sb.rpc('ai_run_sql', { query: byDaySql }),
        sb.rpc('ai_run_sql', { query: byPageSql }),
        pages.length ? sb.rpc('ai_run_sql', { query: checkoutSql }) : Promise.resolve({ data: [] }),
    ]);
    const missing = emailTablesMissing(r1);
    const dayRows = missing ? [] : emailReportRows(r1);
    const groupRows = missing ? [] : emailReportRows(r2);
    const checkoutRows = missing ? [] : emailReportRows(r3);
    const pct = (a, b) => (b > 0 ? Math.round((a / b) * 1000) / 10 : 0);
    const withRate = (r) => ({ clicks: r.clicks || 0, people: r.people || 0, buyers: r.buyers || 0, reached_checkout: r.reached_checkout || 0, conversion: pct(r.buyers || 0, r.people || 0) });
    const t = dayRows.find(r => r.g_day) || {};
    const kt = checkoutRows.find(r => r.g_day && r.g_page) || {};
    const totals = {
        ...withRate(t),
        checkout_visits: kt.visits || 0, checkout_visitors: kt.visitors || 0, checkout_buyers: kt.buyers || 0,
        window_days: win || null,
    };
    const zero = { clicks: 0, people: 0, buyers: 0, reached_checkout: 0, checkout_visits: 0, checkout_visitors: 0, checkout_buyers: 0 };
    const byDay = new Map();
    const dayRow = (d) => { if (!byDay.has(d)) byDay.set(d, { day: d, ...zero }); return byDay.get(d); };
    // Every day of a bounded range (newest first), so the table and chart read like the calendar.
    if (from !== '2020-01-01') {
        for (let d = new Date(to + 'T12:00:00Z'); d.toISOString().slice(0, 10) >= from && byDay.size < 400; d.setUTCDate(d.getUTCDate() - 1)) dayRow(d.toISOString().slice(0, 10));
    }
    for (const r of dayRows) if (!r.g_day) Object.assign(dayRow(r.day), { clicks: r.clicks, people: r.people, buyers: r.buyers, reached_checkout: r.reached_checkout });
    for (const r of checkoutRows) if (!r.g_day) Object.assign(dayRow(r.day), { checkout_visits: r.visits, checkout_visitors: r.visitors, checkout_buyers: r.buyers });
    const days = [...byDay.values()].sort((a, b) => b.day.localeCompare(a.day));
    const landing = groupRows.filter(r => !r.g_page).map(r => ({ page: r.page, checkout: pages.includes(r.page), ...withRate(r) }));
    // named = the link carried utm_campaign/utm_content (the email team's own naming).
    const emails = groupRows.filter(r => r.g_page && r.label).map(r => ({ label: r.label, named: !!r.named, ...withRate(r) }));
    const pageStats = new Map(checkoutRows.filter(r => !r.g_page && r.g_day).map(r => [r.page, r]));
    const pageRows = pages.map(url => {
        const r = pageStats.get(url) || {};
        return { url, visits: r.visits || 0, visitors: r.visitors || 0, buyers: r.buyers || 0, conversion: pct(r.buyers || 0, r.visitors || 0) };
    });
    return { from, to, window_days: win || null, checkout_pages: pages, totals, days, landing_pages: landing, emails, pages: pageRows };
}

app.get('/api/crm/email-report', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        res.json(await getEmailReportData(req.funnel, { windowDays: req.query.window, from: req.query.from, to: req.query.to }));
    } catch (err) {
        console.error('❌ GET /api/crm/email-report error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Email-only checkout pages: a plain URL list (query string, #hash, trailing slash
// and case ignored). Any admin can add as many as they like.
app.get('/api/email-checkout-pages', dashboardLimiter, requireAuth, async (req, res) => {
    try { res.json({ pages: await getEmailCheckoutPages(req.funnel) }); }
    catch (err) { console.error('❌ GET /api/email-checkout-pages error:', err.message); res.status(500).json({ error: 'Internal server error' }); }
});
app.put('/api/email-checkout-pages', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        const supabase = clientFor(req.funnel);
        const { data: roleData } = await supabase.from('user_roles').select('role').eq('user_id', req.user.id).single();
        if (roleData?.role !== 'admin') return res.status(403).json({ error: 'Admin access required' });
        const raw = Array.isArray(req.body?.pages) ? req.body.pages : [];
        const pages = [];
        for (const item of raw) {
            if (!String(item || '').trim()) continue;
            const url = normalizeCheckoutUrl(item);
            if (!url) return res.status(400).json({ error: `"${String(item).trim()}" must be a full URL (https://…)` });
            if (!pages.includes(url)) pages.push(url);
        }
        if (!pages.length) await supabase.from('app_settings').delete().eq('key', 'email_checkout_pages');
        else {
            const { error } = await supabase.from('app_settings')
                .upsert({ key: 'email_checkout_pages', value: pages, updated_at: new Date().toISOString() }, { onConflict: 'key' });
            if (error) throw error;
        }
        res.json({ pages });
    } catch (err) {
        console.error('❌ PUT /api/email-checkout-pages error:', err.message);
        res.status(500).json({ error: err.message || 'Internal server error' });
    }
});

// Drill-down: every email click in the range for one landing page (or one email
// label) — who, when, which email, and whether/when they purchased after.
async function getEmailReportClicks(funnel, { page, label, windowDays, from: rawFrom, to: rawTo } = {}) {
    const sb = clientFor(funnel);
    const win = emailReportWindow(windowDays);
    const { from, to } = emailReportRange(rawFrom, rawTo);
    const { sql } = emailReportCTEs({ from, to, win, pages: [] });
    const cond = page ? `cl.page = ${sqlLit(String(page).toLowerCase())}` : label ? `cl.label = ${sqlLit(label)}` : 'true';
    // One pass per lookup (hash joins on email): per-row subqueries timed out on
    // pages with ~1,500 clickers.
    const firstBuy = win
        ? `(SELECT min(t) FROM unnest(b.times) t WHERE t >= cl.ts AND t <= cl.ts + interval '1 day' * ${win})`
        : `(SELECT min(t) FROM unnest(b.times) t WHERE t >= cl.ts)`;
    const clicksSql = `WITH ${sql}, recent AS (
            SELECT * FROM clicks cl WHERE ${cond} ORDER BY cl.ts DESC LIMIT 500
        )
        SELECT cl.ts AS click_ts, cl.current_url, cl.label, cl.email, cl.name, cl.contact_id,
               ${firstBuy} AS purchased_at
        FROM recent cl LEFT JOIN buys b ON b.email = cl.email
        ORDER BY cl.ts DESC`;
    // Funnel-stage breakdown: of the people who clicked, how far through the funnel
    // they are overall (distinct people who reached each stage). Post-webinar emails
    // go to people who already registered/attended, so this is their audience
    // composition + drop-off, not strictly "stages after the click".
    const funnelSql = `WITH ${sql}, clickers AS (
            SELECT DISTINCT cl.email FROM clicks cl WHERE ${cond} AND cl.email IS NOT NULL
        ), reached AS (
            SELECT lower(e.email) AS email, array_agg(DISTINCT e.event_type) AS types
            FROM events e WHERE e.email IS NOT NULL AND lower(e.email) IN (SELECT email FROM clickers)
            GROUP BY 1
        )
        SELECT
            count(*)::int AS clickers,
            count(*) FILTER (WHERE 'registrations' = ANY(r.types))::int AS registered,
            count(*) FILTER (WHERE 'attended' = ANY(r.types))::int      AS attended,
            count(*) FILTER (WHERE 'replays' = ANY(r.types))::int       AS replay,
            count(*) FILTER (WHERE 'viewedcta' = ANY(r.types))::int     AS saw_cta,
            count(*) FILTER (WHERE 'clickedcta' = ANY(r.types))::int    AS clicked_cta,
            count(*) FILTER (WHERE 'purchases' = ANY(r.types))::int     AS purchased
        FROM clickers cl LEFT JOIN reached r ON r.email = cl.email`;
    const [clicksRes, funnelRes] = await Promise.all([
        sb.rpc('ai_run_sql', { query: clicksSql }),
        sb.rpc('ai_run_sql', { query: funnelSql }),
    ]);
    const clicks = emailReportRows(clicksRes);
    const people = new Set(clicks.map(c => (c.email || c.contact_id))).size;
    const buyers = new Set(clicks.filter(c => c.purchased_at).map(c => c.email)).size;
    const funnelStats = emailReportRows(funnelRes)[0] || null;
    return { page: page || null, label: label || null, from, to, window_days: win || null, total_clicks: clicks.length, people, buyers, funnel: funnelStats, clicks };
}

app.get('/api/crm/email-report/clicks', dashboardLimiter, requireAuth, async (req, res) => {
    try {
        res.json(await getEmailReportClicks(req.funnel, { page: req.query.page, label: req.query.label, windowDays: req.query.window, from: req.query.from, to: req.query.to }));
    } catch (err) {
        console.error('❌ GET /api/crm/email-report/clicks error:', err.message);
        res.status(500).json({ error: 'Internal server error' });
    }
});


// =============================================================================
// STATIC FILES (serve the React dashboard)
// =============================================================================

app.use(express.static(path.join(__dirname, 'public')));

// SPA fallback
app.get('*', (req, res) => {
    if (req.path.startsWith('/api')) {
        return res.status(404).json({ error: 'Not found' });
    }
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// Catch-all error handler. A malformed percent-encoding (e.g. /%c0) makes Express throw a
// URIError while decoding the path — return a clean 400 instead of letting it surface as an
// unhandled error (log noise, and a guard against anything that could crash → restart,
// since every restart cold-starts the in-memory cache).
app.use((err, req, res, next) => {
    if (err instanceof URIError) {
        if (!res.headersSent) res.status(400).json({ error: 'Bad request URL' });
        return;
    }
    console.error('❌ Unhandled request error:', err && err.message);
    if (res.headersSent) return next(err);
    res.status(500).json({ error: 'Internal server error' });
});


// =============================================================================
// START
// =============================================================================

const server = app.listen(PORT, process.env.HOST || undefined, () => {
    const fbStatus = !scheduledJobsEnabled ? 'Scheduled jobs disabled' : process.env.FB_ACCESS_TOKEN ? '✅ Active (every 30 min, per-funnel accounts)' : '⚠️  Not configured';
    console.log(`
╔══════════════════════════════════════════════════╗
║   Dr Shumard Analytics — Production Server       ║
╠══════════════════════════════════════════════════╣
║                                                  ║
║   Dashboard:  http://localhost:${PORT}              ║
║   API:        http://localhost:${PORT}/api/metrics   ║
║   Health:     http://localhost:${PORT}/api/health    ║
║   Timezone:   America/Los_Angeles                ║
║   FB Sync:    ${fbStatus.padEnd(33)}║
║                                                  ║
╚══════════════════════════════════════════════════╝
  `);

    // Signal PM2 that this process is ready to accept traffic
    if (process.send) process.send('ready');

    // Warm the metrics caches in the background so the FIRST dashboard load after a
    // (re)start isn't a cold ~20s recompute that shows the current day as 0. Hits the
    // same open /api/metrics endpoint the dashboard uses (plain + expanded, per funnel),
    // populating both the dedup cache and the assembled-response cache. Best-effort.
    if (scheduledJobsEnabled) warmCaches();
});

async function warmCaches() {
    const base = `http://127.0.0.1:${PORT}`;
    for (const funnel of allowedFunnels()) {
        for (const qs of [`limit=${DASHBOARD_DAYS}&offset=0`, `limit=${DASHBOARD_DAYS}&offset=0&expand=variants`]) {
            try {
                const r = await fetch(`${base}/api/metrics?${qs}`, { headers: { 'x-funnel': funnel } });
                await r.text();
            } catch (e) { /* best-effort: a failed warm just means the first user request pays the cost */ }
        }
    }
    console.log('🔥 Cache warm complete (metrics primed for', allowedFunnels().join(', '), ')');
}

// ─── Graceful Shutdown ───────────────────────────────────────────────────────
// PM2 sends SIGINT during reload — finish in-flight requests, then exit cleanly
process.on('SIGINT', () => {
    console.log('⏳ Graceful shutdown: closing server…');
    server.close(() => {
        console.log('✅ Server closed — all requests finished');
        process.exit(0);
    });
    // Force shutdown after 4s if connections don't drain
    setTimeout(() => { process.exit(0); }, 4000);
});

export default app;
