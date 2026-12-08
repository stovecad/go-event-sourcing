-- ES-GO-01b3: additive snapshot cache, managed by the PLT migration runner.
-- No destructive DDL, no automatic import-time execution, no source-of-truth rewrite.
CREATE TABLE es_snapshots (
 org_id text NOT NULL,
 aggregate_type text NOT NULL,
 aggregate_id text NOT NULL,
 stream_version bigint NOT NULL CHECK (stream_version > 0),
 state_schema_version integer NOT NULL CHECK (state_schema_version > 0),
 state_payload bytea NOT NULL CHECK (octet_length(state_payload) BETWEEN 1 AND 4194304),
 checksum bytea NOT NULL CHECK (octet_length(checksum) = 32),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (org_id, aggregate_type, aggregate_id, stream_version),
 FOREIGN KEY (org_id, aggregate_type, aggregate_id)
   REFERENCES es_stream_heads (org_id, aggregate_type, aggregate_id) ON DELETE RESTRICT
);
