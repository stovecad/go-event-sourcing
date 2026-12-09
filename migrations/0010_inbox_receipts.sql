CREATE TABLE es_inbox_receipts (
 org_id text COLLATE pg_catalog."C" NOT NULL CHECK(octet_length(org_id) BETWEEN 1 AND 128),
 consumer text COLLATE pg_catalog."C" NOT NULL CHECK(octet_length(consumer) BETWEEN 1 AND 128),
 source text COLLATE pg_catalog."C" NOT NULL CHECK(octet_length(source) BETWEEN 1 AND 128),
 message_id text COLLATE pg_catalog."C" NOT NULL CHECK(octet_length(message_id) BETWEEN 1 AND 128),
 fingerprint_version integer NOT NULL CHECK(fingerprint_version > 0),
 fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32 AND fingerprint<>decode(repeat('00',32),'hex')),
 outcome bytea CHECK(outcome IS NULL OR octet_length(outcome) BETWEEN 1 AND 65536),
 PRIMARY KEY(org_id,consumer,source,message_id)
);
CREATE FUNCTION es_inbox_require_complete() RETURNS trigger
 LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
DECLARE complete boolean;
BEGIN
 EXECUTE format(
  'SELECT outcome IS NOT NULL AND fingerprint_version=$5 AND fingerprint=$6 FROM %I.es_inbox_receipts WHERE org_id=$1 AND consumer=$2 AND source=$3 AND message_id=$4',
  TG_TABLE_SCHEMA)
 INTO complete USING NEW.org_id,NEW.consumer,NEW.source,NEW.message_id,NEW.fingerprint_version,NEW.fingerprint;
 IF complete IS DISTINCT FROM TRUE THEN
  RAISE EXCEPTION USING ERRCODE='23514', CONSTRAINT='es_inbox_complete_at_commit',
   MESSAGE='inbox receipt must be completed before commit';
 END IF;
 RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER es_inbox_complete_at_commit
 AFTER INSERT OR UPDATE ON es_inbox_receipts
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
 EXECUTE FUNCTION es_inbox_require_complete();
