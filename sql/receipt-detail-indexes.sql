-- Optional DBA-run PostgreSQL indexes for FASTPATH_RECEIPT_ID_DETAIL.
-- Review existing object definitions first. Execute statements individually outside a transaction.
CREATE INDEX CONCURRENTLY fastpath_detail_unusual_id ON alerts
    ((lower(left(id COLLATE pg_catalog."C",36))))
    WHERE length(id)>36 OR id COLLATE pg_catalog."C"<>lower(id COLLATE pg_catalog."C");

CREATE INDEX CONCURRENTLY fastpath_detail_changed_receipt ON alerts
    ((lower(left(last_receive_id COLLATE pg_catalog."C",36))))
    WHERE last_receive_id COLLATE pg_catalog."C" IS DISTINCT FROM id COLLATE pg_catalog."C";
