-- Run once as the schema owner using psql with ON_ERROR_STOP=1.
-- Set search_path to the application schema first. Run outside a transaction.
CREATE FUNCTION fastpath_history_peak_100_v1(history[]) RETURNS timestamp[]
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN (SELECT max(ARRAY[h.update_time]) FROM pg_catalog.unnest($1[1:100]) AS h);

CREATE INDEX CONCURRENTLY fastpath_history_peak_100_v1_all
    ON alerts (fastpath_history_peak_100_v1(history) DESC, id)
    WHERE fastpath_history_peak_100_v1(history) IS NOT NULL;

CREATE INDEX CONCURRENTLY fastpath_history_peak_100_v1_customer
    ON alerts (customer, fastpath_history_peak_100_v1(history) DESC, id)
    WHERE fastpath_history_peak_100_v1(history) IS NOT NULL;

ANALYZE alerts;
