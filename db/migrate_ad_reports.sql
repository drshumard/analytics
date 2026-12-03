-- Ad reports (Reports tab): which Facebook ad each registrant came from.
-- Main funnel only (public schema) — it is the only schema with visitor tracking.
-- Run once against public via the session pooler (deploy.sh never touches the DB).

-- Every campaign / ad set / ad in the funnel's ad account, synced from Meta.
-- Resolves both ID-style UTMs ({{ad.id}}) and older name-style ones ({{ad.name}}).
CREATE TABLE IF NOT EXISTS public.fb_ad_catalog (
    id            text PRIMARY KEY,
    level         text NOT NULL CHECK (level IN ('campaign', 'adset', 'ad')),
    name          text,
    campaign_id   text,
    adset_id      text,
    ad_account_id text NOT NULL,
    status        text,
    created_time  timestamptz,
    updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_fb_ad_catalog_lookup ON public.fb_ad_catalog (level, campaign_id, adset_id, name);

-- Meta spend per ad per LA day (Meta reports in the ad account's timezone = LA).
CREATE TABLE IF NOT EXISTS public.fb_ad_daily (
    date          date NOT NULL,
    ad_id         text NOT NULL,
    adset_id      text,
    campaign_id   text,
    ad_account_id text NOT NULL,
    spend         numeric(12,2) NOT NULL DEFAULT 0,
    link_clicks   integer NOT NULL DEFAULT 0,
    impressions   integer NOT NULL DEFAULT 0,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (date, ad_id)
);
CREATE INDEX IF NOT EXISTS idx_fb_ad_daily_account ON public.fb_ad_daily (ad_account_id, date);

-- One row per registration event: the last Facebook ad click before it.
-- match: 'id' (UTMs carried ad ids) | 'name' (resolved by name through the catalog)
--        | 'partial' (campaign/ad set known, ad not) | 'unresolved' (a click we
--        couldn't map) | 'no_click' (tracked, no ad click in the 7 days before)
--        | 'no_tracking' (no tracked visitor with this email).
CREATE TABLE IF NOT EXISTS public.reg_attribution (
    event_id      bigint PRIMARY KEY REFERENCES public.events(id) ON DELETE CASCADE,
    email         text,
    event_time    timestamptz NOT NULL,
    click_time    timestamptz,
    visit_id      text,
    utm           jsonb,
    campaign_id   text,
    adset_id      text,
    ad_id         text,
    match         text NOT NULL,
    attributed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_reg_attribution_email ON public.reg_attribution (email, event_time);
CREATE INDEX IF NOT EXISTS idx_reg_attribution_time ON public.reg_attribution (event_time);

ALTER TABLE public.fb_ad_catalog   ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.fb_ad_daily     ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.reg_attribution ENABLE ROW LEVEL SECURITY;

-- (Re)attribute every registration with event_time in [p_from, p_to).
-- Rule: the person's LAST Facebook ad click in the 7 days before registering
-- (2-minute grace after, for clock skew). Clicks are page visits whose UTMs say
-- Facebook/Instagram/Audience Network/Threads or that carry an fbclid. The
-- person's visits = every tracked contact with the registration's email, plus
-- contacts merged into them. Idempotent: re-running overwrites.
CREATE OR REPLACE FUNCTION public.attribute_registrations(p_from timestamptz, p_to timestamptz)
RETURNS integer
LANGUAGE sql
SECURITY DEFINER
SET search_path = public
AS $$
WITH regs AS (
    SELECT e.id, lower(e.email) AS email, e.event_time
    FROM events e
    WHERE e.event_type = 'registrations'
      AND e.event_time >= p_from AND e.event_time < p_to
),
contacts AS (
    SELECT r.id AS event_id, c.contact_id
    FROM regs r
    JOIN tracking_contacts c ON lower(c.email) = r.email
    WHERE r.email IS NOT NULL AND r.email <> ''
    UNION
    SELECT r.id, k.contact_id
    FROM regs r
    JOIN tracking_contacts c ON lower(c.email) = r.email
    JOIN tracking_contacts k ON k.merged_into = c.contact_id
    WHERE r.email IS NOT NULL AND r.email <> ''
),
clicks AS (
    SELECT DISTINCT ON (r.id) r.id AS event_id, v.id AS visit_id, v."timestamp" AS click_time, v.attribution AS utm
    FROM regs r
    JOIN contacts c ON c.event_id = r.id
    JOIN tracking_page_visits v ON v.contact_id = c.contact_id
    WHERE v."timestamp" >= r.event_time - interval '7 days'
      AND v."timestamp" <= r.event_time + interval '2 minutes'
      AND (v.attribution ? 'fbclid'
           OR lower(v.attribution->>'utm_source') IN ('fb', 'facebook', 'ig', 'instagram', 'an', 'th', 'threads', 'msg', 'messenger'))
    ORDER BY r.id, v."timestamp" DESC
),
ids AS (
    SELECT k.*,
        -- Campaign: an id in utm_campaign, else utm_id (name-style links carry the
        -- campaign id there), else the campaign's name.
        COALESCE(
            CASE WHEN k.utm->>'utm_campaign' ~ '^\d{8,}$' THEN k.utm->>'utm_campaign' END,
            CASE WHEN k.utm->>'utm_id' ~ '^\d{8,}$' THEN k.utm->>'utm_id' END,
            (SELECT id FROM fb_ad_catalog WHERE level = 'campaign'
               AND replace(name, '+', ' ') = replace(k.utm->>'utm_campaign', '+', ' ')
             ORDER BY created_time DESC LIMIT 1)
        ) AS camp
    FROM clicks k
),
ids2 AS (
    SELECT i.*,
        CASE WHEN i.utm->>'utm_term' ~ '^\d{8,}$' THEN i.utm->>'utm_term'
             ELSE (SELECT id FROM fb_ad_catalog
                   WHERE level = 'adset' AND campaign_id = i.camp
                     AND (replace(name, '+', ' ') = replace(i.utm->>'utm_term', '+', ' ')
                          OR replace(name, '+', ' ') LIKE replace(i.utm->>'utm_term', '+', ' ') || ' - Copy%')
                   ORDER BY replace(name, '+', ' ') = replace(i.utm->>'utm_term', '+', ' ') DESC, length(name), created_time DESC
                   LIMIT 1)
        END AS adset
    FROM ids i
),
ids3 AS (
    SELECT i.*,
        CASE WHEN i.utm->>'utm_content' ~ '^\d{8,}$' THEN i.utm->>'utm_content'
             -- Exact name first; else a duplicate of it (Meta copies keep the
             -- original's literal UTM text but are named "… - Copy").
             ELSE (SELECT id FROM fb_ad_catalog
                   WHERE level = 'ad'
                     AND (adset_id = i.adset OR (i.adset IS NULL AND campaign_id = i.camp))
                     AND (replace(name, '+', ' ') = replace(i.utm->>'utm_content', '+', ' ')
                          OR replace(name, '+', ' ') LIKE replace(i.utm->>'utm_content', '+', ' ') || ' - Copy%')
                   ORDER BY replace(name, '+', ' ') = replace(i.utm->>'utm_content', '+', ' ') DESC, length(name), created_time DESC
                   LIMIT 1)
        END AS ad,
        i.utm->>'utm_content' ~ '^\d{8,}$' AS by_id
    FROM ids2 i
),
resolved AS (
    -- The catalog is the authority on an ad's parents when we know the ad.
    SELECT i.event_id, i.visit_id, i.click_time, i.utm, i.ad, i.by_id,
           COALESCE(a.adset_id, i.adset) AS adset,
           COALESCE(a.campaign_id, i.camp) AS camp
    FROM ids3 i
    LEFT JOIN fb_ad_catalog a ON a.id = i.ad AND a.level = 'ad'
),
rows AS (
    SELECT r.id AS event_id, r.email, r.event_time, x.click_time, x.visit_id, x.utm,
           x.camp AS campaign_id, x.adset AS adset_id, x.ad AS ad_id,
           CASE
               WHEN x.event_id IS NOT NULL AND x.ad IS NOT NULL AND x.by_id THEN 'id'
               WHEN x.event_id IS NOT NULL AND x.ad IS NOT NULL THEN 'name'
               WHEN x.event_id IS NOT NULL AND (x.camp IS NOT NULL OR x.adset IS NOT NULL) THEN 'partial'
               WHEN x.event_id IS NOT NULL THEN 'unresolved'
               WHEN EXISTS (SELECT 1 FROM contacts c WHERE c.event_id = r.id) THEN 'no_click'
               ELSE 'no_tracking'
           END AS match
    FROM regs r
    LEFT JOIN resolved x ON x.event_id = r.id
),
up AS (
    INSERT INTO reg_attribution AS t (event_id, email, event_time, click_time, visit_id, utm, campaign_id, adset_id, ad_id, match, attributed_at)
    SELECT event_id, email, event_time, click_time, visit_id, utm, campaign_id, adset_id, ad_id, match, now() FROM rows
    ON CONFLICT (event_id) DO UPDATE SET
        email = EXCLUDED.email, event_time = EXCLUDED.event_time, click_time = EXCLUDED.click_time,
        visit_id = EXCLUDED.visit_id, utm = EXCLUDED.utm, campaign_id = EXCLUDED.campaign_id,
        adset_id = EXCLUDED.adset_id, ad_id = EXCLUDED.ad_id, match = EXCLUDED.match,
        attributed_at = now()
    RETURNING 1
)
SELECT count(*)::int FROM up;
$$;

REVOKE ALL ON FUNCTION public.attribute_registrations(timestamptz, timestamptz) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.attribute_registrations(timestamptz, timestamptz) TO service_role;

-- Attribution rows for a set of emails (one round trip; jsonb return dodges the
-- PostgREST 1000-row page cap). Used by GET /api/reports/ads.
CREATE OR REPLACE FUNCTION public.reg_attribution_for(p_emails text[])
RETURNS jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
    SELECT COALESCE(jsonb_agg(jsonb_build_object(
        'email', email, 't', event_time, 'c', campaign_id, 's', adset_id, 'a', ad_id, 'm', match)
        ORDER BY event_time), '[]'::jsonb)
    FROM reg_attribution
    WHERE email = ANY (p_emails);
$$;

REVOKE ALL ON FUNCTION public.reg_attribution_for(text[]) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.reg_attribution_for(text[]) TO service_role;

NOTIFY pgrst, 'reload schema';
