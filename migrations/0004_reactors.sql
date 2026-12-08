-- ES-GO-01d1: named reactor deliveries for committed outbox events.
-- Apply explicitly with PLT migration runner after 0001 (no automatic DDL).
-- Each reactor has its own at-least-once retry/DLQ state.
CREATE TABLE es_reactor_deliveries (
 reactor text NOT NULL CHECK (length(reactor) BETWEEN 1 AND 128),
 event_id bigint NOT NULL REFERENCES es_outbox(event_id),
 status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','inflight','delivered','dead')),
 attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
 next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 lease_token text,
 lease_until timestamptz,
 last_error_code text NOT NULL DEFAULT '',
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (reactor,event_id),
 CHECK ((status = 'inflight') = (lease_token IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX es_reactor_deliveries_due_idx
 ON es_reactor_deliveries(reactor,status,next_attempt_at,event_id);
CREATE INDEX es_reactor_seed_org_type_idx ON es_stored_events(org_id,event_type,event_id);
