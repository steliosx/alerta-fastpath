CREATE TABLE IF NOT EXISTS fastpath_ack_receipts (
    key bytea PRIMARY KEY,
    payload bytea NOT NULL,
    expires bigint NOT NULL,
    complete boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS fastpath_ack_receipts_expiry ON fastpath_ack_receipts (expires);
