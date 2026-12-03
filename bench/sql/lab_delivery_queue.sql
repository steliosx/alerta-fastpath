-- For fresh disposable fixtures only. This trigger models delivery at the
-- PostgreSQL ingest mutation, with one explicitly configured synthetic tenant.
CREATE SCHEMA outbox_lab;
CREATE TABLE outbox_lab.outbox (
    tenant text NOT NULL,
    delivery_id text NOT NULL,
    payload jsonb NOT NULL,
    attempt integer NOT NULL DEFAULT 0,
    due_at timestamptz NOT NULL DEFAULT now(),
    leased boolean NOT NULL DEFAULT false,
    delivered boolean NOT NULL DEFAULT false,
    PRIMARY KEY(tenant, delivery_id)
);
CREATE INDEX ready ON outbox_lab.outbox(tenant, due_at, delivery_id) WHERE NOT delivered;

CREATE FUNCTION outbox_lab.capture_ingest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.customer = 'east' AND
       (TG_OP = 'INSERT' OR OLD.last_receive_id IS DISTINCT FROM NEW.last_receive_id) THEN
        INSERT INTO outbox_lab.outbox(tenant, delivery_id, payload)
        VALUES(NEW.customer, NEW.last_receive_id, jsonb_build_object(
            'customer', NEW.customer, 'id', NEW.id, 'lastReceiveId', NEW.last_receive_id,
            'event', NEW.event, 'resource', NEW.resource, 'severity', NEW.severity,
            'status', NEW.status, 'duplicateCount', NEW.duplicate_count));
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER notify_ingest AFTER INSERT OR UPDATE OF last_receive_id ON alerts
FOR EACH ROW EXECUTE FUNCTION outbox_lab.capture_ingest();
