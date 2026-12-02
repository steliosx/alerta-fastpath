-- Optional treatment for a disposable, populated benchmark clone.
-- Run once on the tuned and candidate arms, as the owner of the alerts table.
-- An existing object by the same name raises an error to prevent false attribution.
CREATE INDEX alerts_id_pattern ON alerts (id text_pattern_ops);
ANALYZE alerts;
