-- ES-REL-01: durable finite pass boundary, not a commit watermark.
-- Quiesce old seed workers before activating bounded-pass binaries.
ALTER TABLE es_reactor_seed_cursors
 ADD COLUMN pass_ceiling bigint,
 ADD CONSTRAINT es_reactor_seed_pass_ceiling_check
 CHECK (pass_ceiling IS NULL OR (pass_ceiling >= 0 AND after_event_id <= pass_ceiling));
