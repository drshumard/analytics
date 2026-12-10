-- Email report: GHL email links carry utm_source=email in the landing URL (the
-- tracker doesn't strip UTMs), so that visit IS the click. Partial index over
-- just those rows (~0.3% of tracking_page_visits). The report's WHERE must repeat
-- this predicate verbatim (EMAIL_UTM_SQL in server.js) for the planner to use it.
-- Build CONCURRENTLY (session pooler, outside a transaction): no table lock.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tracking_visits_email_utm
    ON public.tracking_page_visits ("timestamp")
    WHERE current_url ~* '[?&]utm_source=email([&#]|$)';
