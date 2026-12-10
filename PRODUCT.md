# Dr Shumard Analytics — Product & Architecture Document

> **Purpose of this file:** the complete map of the product — foundation, features,
> data flows, conventions, and operational rules — so a handover or a future
> working session can find the right place to make a change **without reading the
> codebase end-to-end**. Keep it updated when architecture or features change.
> Last full revision: **2026-09-10**.

---

## 1. What this product is

A multi-funnel marketing analytics platform + lightweight CRM, originally built for
Dr Shumard's Facebook-ads webinar funnel and since generalized so that **new funnels
(other businesses, other event models) are provisioned from the admin UI** —
schema, dashboard, webhook key, AI tools and all.

Per funnel it provides:

- **Daily brief** opens on the current Pacific day. The light desktop navbar links the brief, records and period analysis. A compact header menu serves phones. The day strip, previous/next controls and calendar share one selected date. Select a headline metric to inspect its 14-day series. Today's partial report, recorded zeros, missing dates and unattributed spend have distinct presentations.
- **Daily records** provides a searchable list or board, saved lenses, column ordering, per-day actions and selection across records. Selected days feed period analysis.
- **Period analysis** compares the active reporting window with its preceding window. The day inspector opens the corresponding Daily brief. Variant comparisons retain weighted rates, test-start cutoffs, coverage and partial-day handling. Funnel metadata supplies event labels and available metrics.
- **AI Insights chat** — a Claude-powered analyst with ~15 tools over the funnel's
  data (metrics, rollups, journeys, segments, live Facebook Ads API, GHL pipelines
  for the main funnel), with per-user durable memory.
- **AI Worker chat** (admin-only) — the "do-er": records missed sales/events with
  correct backdating, fixes daily numbers, links duplicate identities, audited in
  `worker_audit_log`.
- **Webhook ingestion** — n8n (or anything) POSTs events; identity-deduped,
  counted, and finalized nightly.
- **Facebook spend sync** — per-funnel ad account, every 30 min + a 4 AM final
  re-fetch of yesterday.
- Main (Shumard) funnel only: **CRM/people view, email report, first-party
  tracking (shumard.js), GHL pipeline joins, patient-avatar demographics**.

**Live funnels (2026-09):** `analytics` (Main FB-ads webinar funnel, schema
`public`), `native` (Taboola, schema `native`), `eboov` (client funnel, schema
`eboov`, custom events).

---

## 2. System architecture

```
 funnel pages ── shumard.js ──▶ /api/sg/*            ┐
 n8n / GHL ─── webhooks ─────▶ /api/metrics/increment ├─▶ Express monolith (server.js, ~7.6k lines)
 Meta Graph API ◀── spend sync + get_fb_ads ──────────┤        │
 Anthropic API ◀── AI Insights / AI Worker ───────────┘        ▼
                                                    Supabase Postgres (via PostgREST)
                                                      ├─ public  schema = analytics funnel (+ shared control tables)
                                                      ├─ native  schema = native funnel
                                                      └─ <key>   schema = each provisioned funnel
 React workspace (frontend/App.jsx and frontend/v4, Vite build → public/)
```

- **One Express server** (`server.js`) serves API + the built frontend from
  `public/`. No ORM: `@supabase/supabase-js` clients, one per schema
  (`clientForSchema` / `clientFor(funnel)`).
- **Funnel resolution:** every request carries `X-Funnel` (default `analytics`).
  Webhooks resolve the funnel from their API key instead.
- **The DB is reached only through PostgREST** (Supabase REST). There is no direct
  pg connection from the app. Consequences in §10.

### 2.1 The config registry (the heart of multi-funnel)

Nothing funnel- or column-shaped is hardcoded anymore. Two config sources drive
**everything** (server maps, dedup, finalize, dashboard columns, editors, AI
prompts/tools):

| Table | Scope | Drives |
|---|---|---|
| `public.funnels` | one row per funnel: `key`, `schema_name`, `label`, `brand`, `brand_context`, `fb_ad_account_id`, `webinar_milestones`, `milestones`, `is_active` | funnel list, workspace switcher, per-funnel FB sync, AI branding |
| `<schema>.event_types` | `column_name` (= webhook `field` = events.event_type = daily_metrics column), `display_label`, `sort_order` | the funnel's event columns end-to-end |
| `<schema>.purchase_sources` | `source_label` (webhook `source` value) → `column_name` → `display_label` | purchase routing + purchase columns end-to-end |

Server loads this into `funnelConfig` (refreshed every 60 s + forced on admin
writes; hardcoded fallbacks if the registry is unreachable). Getters:
`allowedFunnels() funnelExists() brandFor() fbAccountFor() purchaseSources()
purchaseSourceMap() purchaseSubCols() eventTypes() eventCols() hasMilestones()
milestoneCols() hasStandardEvents()`. Frontend gets the same via
`/api/me/funnels` → `meta[]` and rebuilds `MK`/`COL_LABELS` in place
(`applyFunnelColumns`).

**Universal columns** every funnel has: `fb_spend`, `fb_link_clicks`,
`purchases` (+ per-source `purchases_*`), `overrides`, `variant_splits`,
`finalized_at`. **The webinar stages** (registrations/attended/replays/
viewedcta/clickedcta) and stay-time milestones (`stayed_45/60/80`,
`webinar_milestones` flag) are just the seeded preset for analytics/native —
custom funnels define their own events (e.g. eboov: `registered`).

**Watch milestones** are per funnel: `funnels.milestones` jsonb =
`[{ "unit": "min"|"pct", "value": N }]` (NULL = legacy 45/60/80 min when
`webinar_milestones` is on). Minutes: webhook `"field": "stayeduntil",
"stayeduntil": N` → column `stayed_N` (options 15/30/45/60/80/90). Percent of
video watched: `"field": "watched", "percent": N` (25, "25" or "25%") → column
`watched_Npct` (options 10/20/25/50/75/100). Picked per funnel in New funnel;
`milestonesFor()/milestoneCols()/milestoneColumnFor()/milestoneKey()` in
`server.js` drive webhook validation, dedup (value is part of the 5-min key),
finalize, the AI worker's add_event, and `/api/me/funnels` → `meta.milestones`.
Migration: `db/migration_funnel_milestones.sql`.

`hasStandardEvents(funnel)` gates webinar-specific behavior: the hand-written AI
prompt stages/metrics, GHL + patient-avatar tools, webinar-day registration
dedup semantics. Custom funnels get generated prompt text and generic tools only.

---

## 3. Data model (per funnel schema)

| Table | Role |
|---|---|
| `daily_metrics` | one row per LA calendar day; denormalized counters per column; `reg_page_visits` (tracked reg-page visitors, stored at finalize — NULL = unknown/pre-tracking, shown "—"; tracking began 2026-05-30; refill gaps via `POST /api/admin/backfill-reg-page-visits`, one day per query); `overrides` jsonb (admin display overrides, sit ON TOP of automated data); `variant_splits` jsonb (persisted A/B splits at finalize); `finalized_at` |
| `events` | source of truth. One row per funnel action: `event_type`, `name/email/phone`, `metadata` jsonb, `event_time` (UTC), `execution_id` (n8n) |
| `event_types`, `purchase_sources` | column config (§2.1) |
| `custom_metrics` | formula columns (`clickedcta / viewedcta * 100` style; variables = any MK column or other custom metric) |
| `dashboard_lenses` | saved column sets; `default-all` is the seeded one |
| `user_roles` | `admin`/`viewer` per funnel (absent row = viewer) |
| `chat_conversations`, `ai_memory` | AI Insights history + per-user durable facts (`remember` tool) |
| `worker_audit_log` | every AI-worker write |
| `app_settings` | misc funnel settings (A/B test start, sales-page URL maps…) |
| `webhook_log` | FB-sync errors etc. |
| `identity_links` | alias email → canonical email (counts merged people correctly) |
| `contact_demographics` | cached patient-intake demographics (avatar tool) |

Main funnel (`public`) additionally: `tracking_contacts`, `tracking_page_visits`,
`tracking_tag_events` (shumard.js), `crm_people` view (one row per person joining
tracking + events), and shared control tables `api_keys` (webhook keys, sha256
`key_hash`, `funnel` column FK→funnels, optional `scopes`), `user_funnel_access`
(user × funnel, FK→funnels).

---

## 4. The metrics pipeline (how a number gets on the dashboard)

1. **Ingest** — `POST /api/metrics/increment` (auth: `X-API-Key`; the key's row
   determines the funnel). Body: `{ "field": <event or 'purchases' or
   'stayeduntil' or 'fb_spend'...>, "email", "name", "phone", ... }`.
   - Valid `field`s = the funnel's `event_types` + `purchases` (+ `stayeduntil`
     if milestones). Purchases route by `source` via `purchase_sources`
     (unknown source → `purchases_fb`). `'Post Webinar'` may be sent explicitly.
   - **Ingest dedup:** registrations = one per email per *webinar day*
     (`metadata.webinar_datetime_utc`); purchases = one per email per LA day
     (36 h lookback); everything else = 5-minute window (webhook-retry guard).
   - Event row is written FIRST, then the counter via `increment_field` RPC
     (atomic, column-dynamic).
2. **Display (recent days)** — the dashboard does NOT show raw counters: it counts
   **distinct people per LA day** from `events` (identity key: email → phone →
   name, lowercased, alias-merged via `identity_links` + tracking stitches).
   Events with no identity are stored but never displayed. Cached in-memory per
   funnel (`cache.byFunnel`, ~60 s metrics TTL; past days cached forever).
3. **Finalize (nightly 4:05 AM LA cron, every funnel)** — yesterday's dedup counts
   are written into the canonical `daily_metrics` columns + `variant_splits`,
   `finalized_at` set. Finalized days render from columns (durable even if events
   are pruned). Admin `overrides` always win at display time.
4. **Post-webinar auto-detect** (standard funnels): a Paid Ads / Sales A / Sales B
   purchase 12 h+ after the buyer's last attended/replay is re-routed to
   `purchases_postwebinar`. Explicit `source:"Post Webinar"` skips detection.
   Retargeting/Promo/AI-bot sources are never re-routed.

**Timezone rules:** the business runs on **America/Los_Angeles**; days bucket by
LA date. `events.event_time` is UTC. Live webhook events are stamped at arrival
(no timestamp field accepted) — timezone bugs can only enter via manual backfills
(the app convention reads zoneless datetimes as LA; **eboov's CRM exports are
UTC** — shift accordingly).

**A/B variants** (any funnel with `funnels.split_test` on — toggled in Funnel
settings or at New Funnel; analytics + native are on): `metadata.variant` on
registrations (webhook `"variant": "A"|"B"|"C"`; Stealth-stamped on the main funnel),
inherited forward-only to downstream events via email/phone; `app_settings` A/B
start cutoff; dashboard All/A/B/(C)/Undetected toggle + A/B settings menu shown only
when `split_test`; `get_variant_funnel` AI tool does the math correctly.
**A letter means one page, permanently** (`VARIANTS` in `server.js`) — a new page
gets the next letter, never a reused one, so history keeps its meaning. Main
funnel: A = `/webinar`, B = `/webinar-page` (GHL split test 2026-06-03 → 2026-11-23),
C = `/registration` (own campaign since 2026-11-23 ~17:35 UTC; the first 19 events
were re-stamped B→C from pageviews, marker `metadata.variant_fixed_from`). The C
toggle appears once a funnel has C data.

**Per-variant ad spend:** when each variant runs under its own campaigns,
`app_settings` key `campaign_variants` = `{ "since": "YYYY-MM-DD", "map":
{ "<campaign id>": "A"|"B"|"C" } }` (set via SQL — no UI yet). Every spend sync
then also stores each mapped variant's spend + link clicks for dates ≥ `since`
in `variant_splits.fb_spend` / `.fb_link_clicks` (`syncVariantSpend`). In a
variant view the spend columns show on those days ("—" elsewhere, with a divider
row where the split starts); spend-based summary cards are computed over the
split days only and say so ("since Nov 25 · 3 of 30 days"); a variant with no
split days (e.g. B) hides them. Backfill a day with
Recalculate spend (`POST /api/refresh-date`). Main funnel: split runs from
2026-11-24 (lookalike → A, `1 | 02/13` → C; the new `12/01/26 - lookalike
pruchases` campaign `120254399403700725` → C as well, added 2026-12-03 with
Dec 1–3 re-pulled). 2026-11-23 carries a hand-set C
value ($477.47 / 289 clicks = that campaign's hourly spend after its ~9:35 AM LA
switch to `/registration`) and a hand-set A value ($3,647.05 / 3,965 clicks =
the lookalike campaign's whole day, at Raymond's request — its morning traffic
was still split across A and B); the sync never rewrites days before `since`.

**Mistake window 2026-11-23 21:20 → 2026-11-24 11:45 UTC:** the GHL split was
turned off to `/webinar-page` instead of `/webinar`. Because the test is now
measured by campaign, that traffic counts as A: 43 events (19 registrations)
re-stamped B→A (`variant_fixed_from`), and page views via `app_settings`
`reg_page_variant_overrides` = `[{ url, variant, from, to }]` — time-boxed
exceptions to the page → variant map, applied in `getRegPageVisits`.

**Page Views** (`reg_page_visits`): distinct tracked visitors (`contact_id`) per
LA day who loaded any URL in the funnel's counted-page list (`app_settings`
`reg_page_variants`, `{url: "A"|"B"|"undetected"}`), read from the shared
`public.tracking_page_visits` for every funnel, one query per day. Only analytics
has a built-in default list; other funnels show "—" until pages are added (Funnel
settings → Edit counted pages). Saving can recount past days in the background
(`POST /api/admin/backfill-reg-page-visits {recount:true}`). Iframes: list only
the outer page — a cross-domain iframe gets its own visitor id.

**Startup:** requests naming a funnel the registry hasn't loaded yet wait for it
(`ensureFunnelKnown`) instead of falling back to analytics; unknown funnels → 400.

---

## 5. Facebook spend sync

`fb-sync.js` + crons in `server.js`. For **every registry funnel with
`fb_ad_account_id`**: account-level Graph insights (`spend`,
`inline_link_clicks`) written to that funnel's `daily_metrics`
(`fb_spend`, `fb_link_clicks`) — absolute overwrite, not increment.
- Every 30 min (today) + 4:00 AM LA (yesterday's settled numbers).
- `POST /api/refresh-date {date}` re-pulls any single date (funnel via
  `X-Funnel`) — the backfill tool.
- One system-user token (`FB_ACCESS_TOKEN` env) must have access to every linked
  ad account (same Business Manager).
- **Campaign scope** (`funnels.fb_campaign_ids text[]`): a funnel
  with ids counts only those campaigns; a funnel without counts its whole ad
  account *minus* campaigns claimed by other funnels on the same account
  (`fbCampaignsFor` in `server.js`). So funnels may share one ad account.
  `get_fb_ads` applies the same scope at every level.
- **Funnel settings** (account menu, admin): edit the current funnel's label,
  split-test switch, Page Views counted pages, ad account and campaign ids (`GET`/`PATCH /api/admin/funnel`). Campaign ids
  are checked against Meta (must belong to the account) and can't be claimed
  by two funnels. The New Funnel form also takes campaign ids. The FB cron only
  writes *today*, so after a scope change use **Re-pull spend**
  (`POST /api/admin/funnel/resync {since}`, ≤120 days) — it re-pulls every
  funnel sharing the ad account.
- `get_fb_ads` AI tool: live campaign/adset/ad + creatives + Meta-pixel
  conversions + breakdowns, per the funnel's linked account.

### 5.1 Ad reports (Reports tab, main funnel only)

Campaign › ad set › ad tree with spend, link clicks, registrations, cost/reg,
attended, show rate, clicked CTA, purchases, cost/purchase — per date range and
variant. Main funnel only (needs `tracking_page_visits`). Code: `ad-reports.js`,
`buildAdReport` + routes in `server.js`, `frontend/v4/AdReport.jsx`. Tables
(`db/migrate_ad_reports.sql`, public): `fb_ad_catalog` (every campaign/ad set/ad
of the account), `fb_ad_daily` (Meta spend per ad per LA day), `reg_attribution`
(one row per registration event) + SQL `attribute_registrations(from, to)` and
`reg_attribution_for(emails)`.
- **Attribution rule:** a registration is credited to the registrant's LAST
  Facebook ad click (visit with fb/ig/an/th UTMs or fbclid) in the 7 days before
  it, across every tracked contact with that email (+ merged children). UTMs are
  either ids (`utm_campaign`/`utm_term`/`utm_content` = campaign/ad set/ad id) or
  names (`utm_id` = campaign id, `utm_term` = ad set name, `utm_content` = ad
  name) — names resolve through the catalog within the campaign/ad set, `+` ≡
  space, falling back to a "… - Copy" duplicate (Meta copies keep the
  original's literal UTM text). `match` = id | name | partial | unresolved |
  no_click | no_tracking.
- **Counting:** people are bucketed by the dashboard's own `makeEventBucketer`
  (same day/variant/identity rules as `computeDedupFromEvents`), so a range's
  rows + "Not credited" add up to the dashboard exactly. Non-registration events
  take the ad of the person's latest registration at/before them.
- **Spend:** `fb_ad_daily` within the funnel's campaign scope. In a variant view
  only campaigns mapped in `campaign_variants` show spend, and only days ≥ its
  `since`.
- **Freshness:** the 30-min FB cron also syncs the catalog, today's per-ad
  spend and re-attributes the last 2 days; the 4 AM cron settles yesterday's
  per-ad spend; viewing a range that touches the last 2 days re-attributes
  (throttled to 2 min). Report responses are cached 60 s (ranges with today) /
  1 h (past).
- **Backfill:** `POST /api/admin/ad-reports/backfill {since, until?}` (admin,
  background; poll `GET` same path). Backfilled 2026-06-01 → 2026-12-03: 88–95%
  of each month's registrations credited to an exact ad.

---

### 5.2 Email report (Workspace › Email report, main funnel only)

- **Click** = a person opening an email link to a page on an LA day (repeat opens
  of that page that day count once). Two link kinds:
  - **GHL**: `utm_source=email` stays in the landing URL (UTMs aren't stripped),
    so that visit is the click, history included. Partial index
    `idx_tracking_visits_email_utm` (`db/migration_email_utm_index.sql`); the
    query must repeat its predicate verbatim (`EMAIL_UTM_SQL`).
  - **el/htrafficsource**: the tracker strips these and keeps them in
    localStorage, so later views look tagged too. Since 2026-12-10 shumard.js sends
    `email_click: true` on the opening pageview (stored on that visit only);
    before that, the person's first tagged visit per `el` source stands in.
    Partial index `idx_tracking_visits_email_clicks`.
  Don't count raw tagged visits (one browser produced 335 "clicks").
- **Names**: `utm_campaign › utm_content` (shown as "Named emails"), else
  `hcategory`, else the `el` source. Most GHL links carry none, and no `he=`, so
  ~90% of clickers are anonymous and their purchases can't be matched — the
  report tells the team to add `utm_campaign`, `utm_content`, `he={{contact.email}}`.
- **Email checkout pages**: `app_settings.email_checkout_pages` = URL array
  (`GET/PUT /api/email-checkout-pages`, admin). Matched by `EMAIL_PAGE_SQL`
  (normalised URL), index `idx_tracking_visits_page`. Every visit counts.
- **API**: `GET /api/crm/email-report?from&to[&window]` → totals, `days`,
  `landing_pages`, `emails` (with `named`), `pages`. Bought = purchased after the
  click (purchases hash-joined per email; per-row subqueries time out). Drill:
  `/api/crm/email-report/clicks?page|label&from&to` (500 most recent + funnel
  reach). AI tool `get_email_report` (optional from/to).
- **UI**: `frontend/v4/EmailReport.jsx` + `email-report.css`: totals, clicks
  chart (day/week/month bars, buyers overlaid), click→purchase funnel, landing
  pages, named emails, checkout pages, day table; period picker + stepper.

## 6. Auth & access

- **Supabase Auth** (email+password, Google OAuth). Frontend uses supabase-js;
  server verifies JWTs (`requireAuth`) → funnel access via `user_funnel_access`
  → role via `<schema>.user_roles` (`requireAdmin`).
- **Password flows** (no reliable email delivery — Resend domain is
  `analytics.drshumard.com`, Microsoft recipients may junk it):
  - Login screen has **Forgot password?** (modal → reset email).
  - Recovery links open an in-app **set-a-new-password** screen.
  - Admin: **Password reset link** (account menu) mints a single-use ~1 h link to
    hand over directly — no email needed.
- **Funnel access UI** (account menu → *Funnel access*, admin): per-funnel user
  list with access checkbox + viewer/admin role; **invite by email** creates the
  auth user and sends Supabase's invite email; the link opens the in-app
  create-password screen (`#type=invite`, same screen as recovery). Re-sending
  to a pending invitee re-sends the email; an existing confirmed account just
  gets access (no email). A fallback set-password link is returned only when the
  email failed to send (minting one otherwise would void the emailed token).
  Self-lockout guarded.
- **Webhook auth:** `X-API-Key` → env keys (`API_KEY`=analytics,
  `NATIVE_API_KEY`) or `public.api_keys` (sha256 hash, per-funnel, minted at
  provisioning / by hand).

---

## 7. Admin self-service (account menu)

| Item | What it does |
|---|---|
| **New funnel** | Full provisioning: name → auto-slug key; optional FB ad account (validated live via Graph API, shows account name) + campaign ids; events = pick any of the standard stages individually, stay-time milestones as a separate toggle, plus custom events; purchase-source picker offers every source known across all funnels (+ new ones). Each option shows its webhook `field`/`source` value, and the created screen lists the full webhook setup. Executes `db/funnel_template.sql` statement-by-statement via the `ai_run_sql_write` RPC, ALTERs in chosen event/source columns, seeds config + default lens, grants creator admin, mints a **once-shown webhook API key**. Failure auto-drops the schema. **One manual step:** add the schema to Supabase Dashboard → Data API → *Exposed schemas* (automatic if `SUPABASE_ACCESS_TOKEN` env is set — Management API). |
| **Columns** | Add event columns (`field` name + label) or purchase sources to the current funnel — DB column + config + lens updated; webhooks accept immediately. |
| **Funnel access** | §6. |
| **Password reset link** | §6. |
| Also: New entry / day editor, Edit Columns + lenses, custom metrics, A/B settings, finalize, cache clear. |

**AI Worker tools** (admin chat): `add_sale` / `add_event` (correct backdating +
counters + refinalize + cache), `set_metric_override`, `link_identity`,
`run_sql_write` (last resort), `finalize_day`, `clear_cache`, audit log.

---

## 8. AI Insights (per-funnel analyst)

- `POST /api/insights/chat` — Claude with tool loop (10 iters, ~110 s budget,
  prompt caching, tool results capped ~100 KB with truncation markers;
  `get_metrics` refuses >6-month ranges → rollups/SQL).
- Tools: `get_metrics(_rollup)`, `compare_periods`, `get_event_counts`,
  `run_sql` (read-only RPC, 500-row cap), `remember/forget`, journey suite
  (funnel/variant/contact/segment/email-report/sales-pages — standard funnels),
  `get_fb_ads`, `get_ghl_pipeline_status` + `get_customer_avatar`
  (Shumard-only, withheld on custom funnels), code execution, GHL MCP.
- System prompt is built per funnel from the registry (stages, key metrics,
  purchase sources, branding). Frontend renders ```stats / ```chart fences.

---

## 9. Infra & operations

- **Prod:** single server, SSH alias **`LWD`** (use `/usr/bin/ssh` — plain `ssh`
  is shadowed by a broken wrapper). App at `/var/www/analytics`, PM2 app name
  `analytics`, port **5401**, nginx in front, domain
  `https://analytics.drshumard.com`.
- **Deploy:** push `main` → `/usr/bin/ssh LWD "cd /var/www/analytics &&
  ./deploy.sh"` (pulls, builds frontend, zero-downtime PM2 reload). **Process
  rule: new features/architecture go on a branch, verified locally
  (`PORT=5402 node server.js` against the live DB is safe), demoed, deployed
  only on explicit approval. Small fixes may ship directly.**
- **Crons (LA):** :00/:30 FB sync per funnel · 4:00 yesterday's final FB numbers ·
  4:05 finalize per funnel. Registry refresh every 60 s.
- **Migrations:** `db/*.sql`, applied manually. Preferred executor: the
  `ai_run_sql_write` RPC over HTTPS, one statement per call (DO blocks fine;
  `ALTER ROLE authenticator` is NOT permitted). Direct pg alternative: host
  `db.oxsuecigbzljwvpggcws.supabase.co` (IPv6-only; works from LWD, sometimes
  not from the Mac; `.env DATABASE_URL` host is wrong — swap it).
- Frontend build artifacts in `public/` are git-tracked; deploy.sh rebuilds
  server-side anyway.

---

## 10. Operational rules & sharp edges (read before touching prod)

1. **NEVER `DROP SCHEMA` while it is listed in Supabase "Exposed schemas"** — it
   bricks the *entire* REST API (PGRST002 503s, including the SQL RPCs). Order:
   remove from Exposed schemas first (verify: `Accept-Profile: <schema>` returns
   PGRST106), then drop + delete `funnels` / `user_funnel_access` / `api_keys`
   rows. Emergency unbrick: recreate an empty stub schema via direct pg from LWD.
2. **Dashboard counts people, not webhook hits.** Raw `events` row counts can
   overstate (e.g. duplicate n8n senders until 2026-08-25 were absorbed by
   dedup); no-contact events never display; finalize reconciles counters nightly.
3. **PostgREST exposure** is required before a new funnel's dashboard works
   (config reads fall back to the `ai_run_sql` RPC meanwhile, so the switcher/
   columns already look right).
4. **Timezones:** LA everywhere for bucketing; manual imports must convert
   (eboov CRM = UTC).
5. `ai_run_sql` caps at 500 rows / 5 s; `ai_run_sql_write` 10 s, one statement.
   `ai_run_sql` (public + eboov) runs with `TimeZone=America/Los_Angeles`, so
   inside AI `run_sql` queries `event_time::date`, `current_date` and plain
   date literals are already Pacific (server-side SQL still uses explicit
   offsets / `AT TIME ZONE`). Set via `db/migration_ai_run_sql_timezone.sql`
   after the AI mis-bucketed "yesterday's sales" by hand-shifting UTC (2026-09-28).
6. Registration webhooks may carry `webinar_datetime_utc` (quirky text format,
   UTC) — events bucket to the *webinar's* LA day, not arrival day.
7. Purchase dedup blocks a genuine second same-day purchase by the same email —
   accepted tradeoff; `add_sale skip_dedup` for real doubles.
8. Env keys of note: `SUPABASE_URL/SERVICE_KEY/ANON_KEY`, `API_KEY`,
   `NATIVE_API_KEY`, `FB_ACCESS_TOKEN`, `FB_AD_ACCOUNT_ID` (legacy fallback for
   analytics), `ANTHROPIC_API_KEY`, `GHL_MCP_TOKEN/LOCATION_ID/PIPELINE`,
   optional `SUPABASE_ACCESS_TOKEN` (enables automatic schema exposure).

---

## 11. Common tasks — recipes

- **New funnel** → admin UI (§7). Nothing manual except the exposure click.
- **New purchase source / event column** → admin UI → Columns. No migrations.
- **Give someone access / onboard someone new** → admin UI → Funnel access.
- **Missed sale/event** → AI Worker chat (`add_sale` / `add_event`) — it
  backdates, updates counters, refinalizes, clears cache.
- **Historic import** (CSV/CRM dump) → insert `events` rows (mind timezone),
  set `daily_metrics` counters to distinct counts, clear cache. See
  session pattern: metadata `{"imported": "<label>"}` for traceability.
  Done once for Jan 1 – Mar 27 2026 from the "Webinar Mastersheet - 2026" sheet:
  day totals live in `overrides` (tagged `imported: sheet-2026`); 694 buyer
  `purchases` events carry `metadata.imported = 'sheet-2026'`. Jan 1 – Feb 13
  spend includes a second ad account, so Meta re-pulls would understate it.
- **Backfill FB spend for a date** → `POST /api/refresh-date` with `X-Funnel`.
- **Wire n8n for a funnel** → HTTP Request node → POST
  `https://analytics.drshumard.com/api/metrics/increment`, headers
  `X-API-Key: <funnel key>` + JSON body `{"field": "<event>", "email": …,
  "name": …, "phone": …}`; purchases add `"source"`. Server stamps arrival time.
- **Remove a funnel** → follow §10.1 order exactly.

---

## 12. File map

| Path | What lives there |
|---|---|
| `server.js` (~7.6k) | everything server: config registry (~line 30-200), auth (~540-700), webhook ingest (~840-1100), dedup engine (~1560-1750), finalize (~1850-1980), dashboard API (~2100-2300), admin endpoints (reset-link, funnel-users/invite, provisioning, columns ~2500-2900), FB cron wiring (~2850-3000), insights metrics assembly (~3300-3700), AI tools + chat (~4300-5450), AI worker (~5450-6100), static serving + boot (~7300+) |
| `frontend/App.jsx` | Authentication, API client, funnel configuration, data and workflow controllers |
| `frontend/v4/` | Daily brief, records, analysis, workspace shell, authentication, reports, conversations, editors and workflow panels |
| `frontend/components/ui/` | Local shadcn/ui registry components, with Radix primitives underneath |
| `frontend/reporting-period.js`, `frontend/variant-comparison-data.js` | Calendar alignment, comparisons and reporting coverage |
| `fb-sync.js` | Graph insights fetch + per-schema write |
| `tracking/shumard.js` | first-party tracker (main site) |
| `hyros.js` | legacy import tooling |
| `db/` | schema references + migrations; `funnel_template.sql` = provisioning template (`-- @statement` separated, `{{schema}}` placeholder) |
| `APIs.md` | endpoint reference (webhook contract details) |
| `DEPLOYMENT.md` | server setup notes |
| `README.md` | short intro (predates registry era — this file is canonical) |

## 13. Recent architecture history (why things look this way)

- **2026-09-09/10:** funnels + event columns + purchase sources became
  registry-driven and admin-provisionable (previously hardcoded; webinar stages
  were the only shape). Funnel access UI added. eboov funnel launched (custom
  `registered` event, UTC-source CRM import, own FB ad account).
- **2026-08/09:** auth overhaul (recovery screen, forgot-password modal, admin
  reset links — email delivery unreliable), AI insights hardening (tool-result
  caps, range guards), mobile date-picker fixes, Retargeting/Promo sources,
  `get_fb_ads` full-hierarchy tool.
- **2026-08-25:** duplicate n8n sender era ended (see §10.2).
