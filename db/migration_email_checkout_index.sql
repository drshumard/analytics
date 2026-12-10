-- Email report: visits to admin-listed email checkout pages, by LA day. Matches the
-- normalised page expression in server.js (EMAIL_PAGE_SQL) so range queries stay
-- under ai_run_sql's 5 s limit (a year scanned 5.5 s without it, Dec 2026).
-- Build CONCURRENTLY (session pooler, outside a transaction): no table lock.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tracking_visits_page
    ON public.tracking_page_visits (lower(rtrim(split_part(split_part(current_url,'?',1),'#',1),'/')), "timestamp");
