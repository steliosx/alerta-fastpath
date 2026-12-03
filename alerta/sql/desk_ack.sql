SELECT pg_advisory_xact_lock(hashtext(current_schema()::text), hashtext('fastpath_ack_receipts_schema'));
CREATE TABLE IF NOT EXISTS fastpath_ack_receipts (
    key bytea PRIMARY KEY,
    payload bytea NOT NULL,
    expires bigint NOT NULL,
    outcome text NOT NULL DEFAULT 'pending' CHECK (outcome IN ('pending', 'completed', 'rejected'))
);
CREATE INDEX IF NOT EXISTS fastpath_ack_receipts_expiry ON fastpath_ack_receipts (expires);

-- Upgrade receipts created by the original experimental two-state writer.
-- Changing the column name makes old workers fail closed during a mixed rollout.
DO $migration$
BEGIN
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'fastpath_ack_receipts'::regclass
             AND attname = 'complete' AND NOT attisdropped) THEN
        ALTER TABLE fastpath_ack_receipts ALTER COLUMN complete DROP DEFAULT;
        ALTER TABLE fastpath_ack_receipts ALTER COLUMN complete TYPE text
            USING CASE WHEN complete THEN 'completed' ELSE 'pending' END;
        ALTER TABLE fastpath_ack_receipts RENAME COLUMN complete TO outcome;
        ALTER TABLE fastpath_ack_receipts ALTER COLUMN outcome SET DEFAULT 'pending',
            ADD CHECK (outcome IN ('pending', 'completed', 'rejected'));
    END IF;
END
$migration$;
