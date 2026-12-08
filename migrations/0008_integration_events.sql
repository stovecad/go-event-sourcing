CREATE TABLE es_integration_events (
 source_event_id bigint NOT NULL REFERENCES es_outbox(event_id) ON DELETE RESTRICT,
 integration_ordinal integer NOT NULL CHECK(integration_ordinal BETWEEN 0 AND 63),
 producer_context text NOT NULL CHECK(octet_length(producer_context) BETWEEN 1 AND 128),
 event_type text NOT NULL CHECK(octet_length(event_type) BETWEEN 1 AND 128),
 event_schema_version integer NOT NULL CHECK(event_schema_version > 0),
 payload bytea NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 65536),
 PRIMARY KEY(source_event_id,integration_ordinal)
);
