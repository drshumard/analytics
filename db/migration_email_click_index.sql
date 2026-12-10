-- Email report: email clicks are a tiny slice (~0.1%) of tracking_page_visits,
-- which outgrew the 5 s ai_run_sql limit when scanned in full (Dec 2026, ~1 GB).
-- Partial index over just those rows. Build CONCURRENTLY (session pooler, outside
-- a transaction) so the live table is never locked.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tracking_visits_email_clicks
    ON public.tracking_page_visits ("timestamp")
    WHERE lower(attribution->>'traffic_source') = 'email';
