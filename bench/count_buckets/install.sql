-- Lab-only, installed explicitly into a disposable clone in one transaction.
-- 'SHARD_MASK' is replaced only by the driver integer 0 or 15.
DO $$ BEGIN
  IF current_database() !~ '^bucket_lab_[0-9]+$' OR current_user <> session_user THEN
    RAISE EXCEPTION 'count-bucket fixture requires a dedicated benchmark clone';
  END IF;
END $$;
LOCK TABLE public.alerts IN SHARE ROW EXCLUSIVE MODE;
CREATE SCHEMA lab_count;
CREATE TYPE lab_count.bucket AS (customer text, severity text, status text, shard integer);
CREATE TABLE lab_count.totals (key lab_count.bucket PRIMARY KEY, n bigint NOT NULL CHECK (n >= 0)) WITH (fillfactor=80);
CREATE FUNCTION lab_count.key_for(text, text, text, text) RETURNS lab_count.bucket
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT ROW($2,$3,$4,(pg_catalog.hashtextextended($1,0) & SHARD_MASK)::integer)::lab_count.bucket
$$;
INSERT INTO lab_count.totals
SELECT lab_count.key_for(id,customer,severity,status),count(*) FROM public.alerts GROUP BY 1;
CREATE FUNCTION lab_count.apply(k lab_count.bucket, delta integer) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  IF delta=1 THEN
    INSERT INTO lab_count.totals VALUES (k,1)
      ON CONFLICT (key) DO UPDATE SET n=lab_count.totals.n+1;
  ELSE
    UPDATE lab_count.totals SET n=n-1 WHERE key=k;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing count bucket'; END IF;
  END IF;
END $$;
CREATE FUNCTION lab_count.move() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE before_key lab_count.bucket; after_key lab_count.bucket;
BEGIN
  IF TG_OP<>'INSERT' THEN before_key=lab_count.key_for(OLD.id,OLD.customer,OLD.severity,OLD.status); END IF;
  IF TG_OP<>'DELETE' THEN after_key=lab_count.key_for(NEW.id,NEW.customer,NEW.severity,NEW.status); END IF;
  IF TG_OP='INSERT' THEN PERFORM lab_count.apply(after_key,1);
  ELSIF TG_OP='DELETE' THEN PERFORM lab_count.apply(before_key,-1);
  ELSIF before_key<after_key THEN
    PERFORM lab_count.apply(before_key,-1);
    PERFORM lab_count.apply(after_key,1);
  ELSIF before_key>after_key THEN
    PERFORM lab_count.apply(after_key,1);
    PERFORM lab_count.apply(before_key,-1);
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER lab_insert AFTER INSERT ON public.alerts FOR EACH ROW EXECUTE FUNCTION lab_count.move();
CREATE TRIGGER lab_delete AFTER DELETE ON public.alerts FOR EACH ROW EXECUTE FUNCTION lab_count.move();
CREATE TRIGGER lab_update AFTER UPDATE ON public.alerts FOR EACH ROW
  WHEN ((OLD.customer,OLD.severity,OLD.status,OLD.id) IS DISTINCT FROM (NEW.customer,NEW.severity,NEW.status,NEW.id))
  EXECUTE FUNCTION lab_count.move();
CREATE FUNCTION lab_count.empty() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN TRUNCATE lab_count.totals; RETURN NULL; END $$;
CREATE TRIGGER lab_truncate AFTER TRUNCATE ON public.alerts FOR EACH STATEMENT EXECUTE FUNCTION lab_count.empty();
