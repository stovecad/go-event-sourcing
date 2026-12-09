CREATE TABLE es_timers (
 producer_context text NOT NULL CHECK(octet_length(producer_context) BETWEEN 1 AND 128),
 org_id text NOT NULL CHECK(octet_length(org_id) BETWEEN 1 AND 128),
 timer_id text NOT NULL CHECK(octet_length(timer_id) BETWEEN 1 AND 128),
 generation bigint NOT NULL CHECK(generation > 0),
 aggregate_type text NOT NULL CHECK(octet_length(aggregate_type) BETWEEN 1 AND 128),
 aggregate_id text NOT NULL CHECK(octet_length(aggregate_id) BETWEEN 1 AND 128),
 command_type text NOT NULL CHECK(octet_length(command_type) BETWEEN 1 AND 128),
 command_schema_version integer NOT NULL CHECK(command_schema_version > 0),
 payload bytea NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 65536),
 due_at timestamptz NOT NULL CHECK(isfinite(due_at)),
 next_attempt_at timestamptz NOT NULL CHECK(isfinite(next_attempt_at) AND next_attempt_at >= due_at),
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','inflight','completed','cancelled','superseded','dead')),
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts >= 0),
 max_attempts integer NOT NULL CHECK(max_attempts BETWEEN 1 AND 32 AND attempts <= max_attempts),
 lease_token text,
 lease_until timestamptz,
 last_error_code text NOT NULL DEFAULT '' CHECK(last_error_code IN ('','handler_failure','lease_exhausted')),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(producer_context,org_id,timer_id,generation),
 CHECK((status='inflight' AND lease_token IS NOT NULL AND octet_length(lease_token)=32 AND lease_until IS NOT NULL AND isfinite(lease_until) AND attempts>0)
    OR (status<>'inflight' AND lease_token IS NULL AND lease_until IS NULL)),
 CHECK(status<>'pending' OR attempts<max_attempts),
 CHECK(status<>'dead' OR attempts=max_attempts)
);
CREATE UNIQUE INDEX es_timers_active_idx ON es_timers(producer_context,org_id,timer_id)
 WHERE status IN ('pending','inflight','dead');
CREATE INDEX es_timers_due_idx ON es_timers(producer_context,org_id,next_attempt_at,timer_id,generation)
 WHERE status='pending';
CREATE INDEX es_timers_lease_idx ON es_timers(producer_context,org_id,lease_until,timer_id,generation)
 WHERE status='inflight';
