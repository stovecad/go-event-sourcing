-- ES-GO-01c2: atomic active projection generation pointer.
-- Projection tables and their generation-separated data are domain-owned.
-- Apply only through the PLT migration runner, with no automatic DDL.
CREATE TABLE es_projection_active_generations (
 projector text NOT NULL,
 org_id text NOT NULL,
 aggregate_type text NOT NULL,
 generation integer NOT NULL CHECK(generation > 0),
 switched_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(projector,org_id,aggregate_type)
);
