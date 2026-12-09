# Go Event Sourcing v0.4.0 — Bounded Contexts & Integration Events

Published on 2026-12-09: [v0.4.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.4.0). These are historical eight-migration release notes; use the [tagged documentation](https://github.com/stovecad/go-event-sourcing/tree/v0.4.0).

## What's new

**Keep bounded contexts separate without duplicating the event-sourcing engine.** The library's existing Store, Projector and Reactor can operate in separate PostgreSQL schemas through correctly routed, context-dedicated pools and caller-owned migrations. New real PostgreSQL tests exercise identical logical IDs in two schemas, local CAS and foreign keys, projection generations, reactor leases and retry, reconnect and search-path failure controls. The deployment contract is explicit: schema routing is trusted, not automatic authorization. Database advisory locks and historical external effect keys do not gain a new schema namespace. Same-name projector cutover locks can contend across schemas; use stable context-qualified projector names for new deployments and context-qualified provider deduplication. Do not silently rename existing locks or change historical effect keys.

**Persist independent integration contracts from domain events.** An opt-in append method and typed aggregate bridge let applications map each newly appended domain event to zero, one or many integration messages. The mapper is pure and ordered; message type, schema version and exact UTF-8 JSON bytes are independent of the domain event registry. Domain events, the original one-per-event outbox, integration message rows, application changes and command receipt can all commit in the same caller-owned PostgreSQL transaction. There is no second event store, transport worker, broker adapter or transaction manager.

**Recover the original message identity after a duplicate command.** Each committed message has a stable tuple (trusted producer context, canonical organization ID, source event ID, zero-based ordinal). Recover the original ordered rows and exact payload using an authorized durable receipt and its original commit/source scope; never remap a confirmed commit. A receipt alone is not authority, and its absence while a command is unresolved is not proof of rollback. The application owns the command fence and external deduplication.

## Compatibility and upgrade

Go 1.25.0 minimum; PostgreSQL 16 tested. Existing Store/Append/Receipt/Outbox/Reactor behavior, dependency pins and migrations 0001–0007 are unchanged. New migration 0008 adds only an integration-event child relation with an FK to the existing outbox and RESTRICT deletion. Apply it before using either new append API, even if a mapper returns no messages. Legacy append continues to work without 0008. Fresh v0.4.0 installations should apply 0001–0008 in order.

Old writers continue to work with 0008 but produce no integration intents. Quiesce and upgrade all relevant writers before promising complete integration output. No historical backfill. Keep committed integration rows when rolling back binaries; dropping a nonempty table would lose publication intent. See the [migration 0008 upgrade and rollback guide](INTEGRATION_EVENTS_UPGRADE.md) and [API contract](API.md#integration-events-opt-in). For v0.1.x, the separate 0007 reactor upgrade requirements still apply.

Install the published version:
```sh
go get github.com/stovecad/go-event-sourcing@v0.4.0
```
For later versions use the documentation matching the installed module.

## Qualification and limits

The candidate's real PG16/race tests cover zero/one/many mappings, exact bytes and separate contexts, failed mapper/partial insert/receipt/CAS rollback, concurrent command recovery, replay/snapshot/projector/reactor compatibility, populated-schema upgrade, empty-only reverse rehearsal and retention. An independently compiled public v0.3.0 writer/reader was run against the upgraded schema. The lost-ACK case uses a real physical COMMIT followed by a synthetic error, not a real network fault. The repository's required qualification builds the pinned legacy executable through `scripts/qualify.sh`; external application tests using `pgtest.Open(t)` do not require that repository-only compatibility probe.

These are qualified persistence and compatibility paths, not production security, provider idempotency, exactly-once delivery, throughput or zero-downtime guarantees. Integration messages are publication intents; there is no built-in dispatch, retry, polling or delivery acknowledgement for them. Research discovery experiments, durable timers and Process Managers are not part of this release. Final exact master qualification passed ([CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48195696386)); v0.4.0 was subsequently published.
