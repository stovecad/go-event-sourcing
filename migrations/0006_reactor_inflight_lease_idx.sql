-- ES-GO-01u / #156. Apply explicitly after 0005 via PLT migration tooling.
-- Partial index excludes delivered/dead/pending history from lease ranges.
-- Ordinary CREATE INDEX may block writers. Production rollout requires an
-- approved maintenance/online-build procedure, never library startup DDL.
CREATE INDEX es_reactor_deliveries_inflight_lease_idx
 ON es_reactor_deliveries(reactor,lease_until,event_id) WHERE status='inflight';
