-- StoveCAD Event Sourcing Core foundation — managed by PLT migration runner.
-- This migration is not executed on import and never resets existing data.
CREATE TABLE es_stream_heads (
 org_id text NOT NULL, aggregate_type text NOT NULL, aggregate_id text NOT NULL,
 head_version bigint NOT NULL DEFAULT 0 CHECK(head_version >= 0),
 PRIMARY KEY(org_id,aggregate_type,aggregate_id));
CREATE TABLE es_stored_events (
 event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 org_id text NOT NULL, aggregate_type text NOT NULL, aggregate_id text NOT NULL,
 stream_version bigint NOT NULL CHECK(stream_version > 0),
 event_type text NOT NULL, event_schema_version integer NOT NULL CHECK(event_schema_version>0),
 payload jsonb NOT NULL, commit_id text NOT NULL, event_ordinal integer NOT NULL,
 command_id text NOT NULL,actor_id text NOT NULL,
 correlation_id text NOT NULL DEFAULT '', causation_id text NOT NULL DEFAULT '',
 server_occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(org_id,aggregate_type,aggregate_id,stream_version), UNIQUE(commit_id,event_ordinal));
CREATE TABLE es_receipts (
 org_id text NOT NULL, aggregate_type text NOT NULL,aggregate_id text NOT NULL,
 command_id text NOT NULL,actor_id text NOT NULL,digest text NOT NULL,
 original_expected_version bigint NOT NULL,outcome jsonb NOT NULL,
 PRIMARY KEY(org_id,aggregate_type,aggregate_id,command_id));
CREATE TABLE es_outbox (
 outbox_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 event_id bigint NOT NULL UNIQUE REFERENCES es_stored_events(event_id),
 attempts integer NOT NULL DEFAULT 0, delivered boolean NOT NULL DEFAULT false);
CREATE TABLE es_checkpoints (
 projector text NOT NULL,generation integer NOT NULL,org_id text NOT NULL,
 aggregate_type text NOT NULL,aggregate_id text NOT NULL,
 last_version bigint NOT NULL DEFAULT 0 CHECK(last_version>=0),
 PRIMARY KEY(projector,generation,org_id,aggregate_type,aggregate_id));
