# Limitations

This initial library is not a complete production platform or a claim of full feature parity with another framework.

- Application-side authentication, tenant and resource authorization, revocation fences, protected audit, privacy and retention are required. Tenant keys and structural integrity checks do not prove authorization.
- Snapshot digests detect corruption, not forged state. Only trusted producers may save committed domain state; validate schema/codec and replay parity. Fallback history may be expensive.
- Legacy unbounded reads and whole-stream projection are retained for compatibility. Use bounded APIs for new integrations; JSON transfer bounds do not bound all memory, metadata, PostgreSQL work or reducer expansion. Qualify hot-stream write latency, catch-up scheduling, sparse historical query scans, dense reactor discovery and lease churn on representative workloads. Diagnostic indexes/query shapes are not automatically production migrations.
- Shadow generations need application-specific parity, fresh operator authorization, and explicit cutover. EndOfPass does not guarantee catch-up.
- External effects are at least once, not exactly once. Provider idempotency and poison-schema quarantine/redrive policies need deployment-specific verification.
- PostgreSQL namespaces are caller-selected through actual connection search_path, not an authorization boundary. A valid wrong schema can route operations to another context, temporary relations can shadow tables, identical projector scopes share the database-wide historical advisory key, and identical reactor identities collide in the v1 effect key across schemas. See [schema deployment contract](API.md#postgresql-bounded-contexts-in-separate-schemas). No automatic schema creation, migration coordination, or pool manager.
- CLI is read-only, not an authorization or audit service. Use least-privilege credentials.
- Backup/PITR, live retention, migration rollback policy, workload limits and operational SLOs belong to deployment qualification.
- Three historical internal protocol namespaces are preserved byte-exact for mixed-version advisory locking, reactor effect identity and snapshot checksums. They are compatibility identifiers, not secrets; renaming them would require a separate compatibility migration.

### JSONB representation

PostgreSQL JSONB can reorder keys, collapse duplicate object keys and normalize numeric spellings. The original append output is preserved for AcceptCommitted, but replay consumes stored JSONB. Domain validators/codecs/reducers must be invariant to that representation (or reject ambiguous/noncanonical inputs before recording). Do not infer byte-identical round trips or normalize through float64. Large integers require exact typed decoding or json.Number. Representation-sensitive callbacks can produce different working and replayed states; this is not a transaction failure or an automatic normalization contract.

- Opt-in integration events persist immutable publication intents only. They do not implement transport, delivery, a receipt lookup service or global producer namespace enforcement. See [integration event identity, recovery and rollout](API.md#integration-events-opt-in). Old writers omit intents; do not enable a completeness promise before all relevant writers are upgraded.
- Durable timers are opt-in (0009), not an application scheduler or command bus. The application owns tick, authorization, final completion fence and original receipt recovery. Database wall time is not monotonic; claim/sweep row bounds are not latency or scan bounds. Retain generations and outstanding obligations; no automatic GC, backfill, external exactly-once or real network-fault/host-clock-reversal guarantee. See [Durable Timers](DURABLE_TIMERS.md) and [upgrade/rollback](DURABLE_TIMERS_UPGRADE.md).
