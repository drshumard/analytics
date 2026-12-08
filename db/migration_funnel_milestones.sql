-- Per-funnel watch milestones (minutes stayed and/or percent of video watched).
-- [{ "unit": "min" | "pct", "value": N }]  → columns stayed_N / watched_Npct.
-- NULL = legacy: 45/60/80 minutes when webinar_milestones is on, none when off,
-- so existing funnels (analytics, native) are unchanged.
-- Run once against public (deploy.sh never touches the DB).
ALTER TABLE public.funnels ADD COLUMN IF NOT EXISTS milestones jsonb;
