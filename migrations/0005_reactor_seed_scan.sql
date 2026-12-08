-- ES-GO-01n: bounded cyclic discovery per trusted (organization, reactor).
-- Apply explicitly via the PLT migration runner AFTER 0004, before enabling
-- Reactor.TickOnce using the new cursor. Never auto-run DDL on library import.
-- after_event_id is a position in a CYCLIC SCAN, NOT a commit watermark.
-- It must wrap to 0 after the visible end so later commits of smaller IDs
-- are eventually discovered. It is never used to delete/ACK source history.
CREATE TABLE es_reactor_seed_cursors (
 org_id text NOT NULL,
 reactor text NOT NULL CHECK(length(reactor) BETWEEN 1 AND 128),
 after_event_id bigint NOT NULL DEFAULT 0 CHECK(after_event_id >= 0),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(org_id,reactor)
);
-- The scan consumes at most 2048 committed event identities per tick,
-- irrespective of the size of the prior outbox/receipt history.
-- event_type is INCLUDE-only. Subscription filtering is after bounded scan.
CREATE INDEX es_reactor_seed_scan_idx
 ON es_stored_events(org_id,event_id) INCLUDE (event_type);
