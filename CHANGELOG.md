# Changelog

## Unreleased changes after v0.8.0

- Snapshot bytes remain immutable at a given stream version. Verify codec compatibility and the ability to replay legacy events within the target binary's budget before upgrading or rolling back. [Snapshot schema changes](API.md#snapshot-schema-changes)
- Append distinguishes normalized JSONB budget refusal from suppressed event inserts. Typed appends verify PostgreSQL replay parity when an object has case-folding aliases. [Append compatibility](API.md#append-and-history-query-compatibility-notes)
- A committed reactor dead-letter transition can report zero claims when a lower attempt limit exhausts a pending retry. [Reactor observations](observe/README.md)
- Projection page errors can carry stream context in `*ProjectionStreamError`. Use `errors.Is` for sentinel errors and `errors.As` for typed causes. Code using direct equality or direct type assertions must adapt. [Projection diagnostics](API.md#diagnose-background-work)

## Unreleased — v0.8.0 candidate

- **Operational Observability:** optional stdlib-only [observe recorder](observe/README.md), fixed validated operation/outcome schema and numeric deltas; Capture/Emit separation preserves caller-owned physical transaction truth and lease boundaries. No root runtime change, new dependency, SDK, exporter or migration.
- All ten migrations unchanged from v0.7.0. Both original [PR](https://github.com/stovecad/go-event-sourcing/actions/runs/48335153371) and [functional master](https://github.com/stovecad/go-event-sourcing/actions/runs/48339465712) CI passed. See [release notes](RELEASE_NOTES_v0.8.0.md) for actual benchmark medians and limits; no causal regression or zero-overhead claim. #47 deferred, nonblocking. Final release qualification/publication separate.

## v0.7.0 — 2026-12-09

Published: [v0.7.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.7.0). Saga / Compensation.

- **Saga / Compensation:** application-owned fulfillment example and [recipe](SAGA_COMPENSATION.md), composing the existing typed aggregate, Store/CAS, receipts, Inbox, Outbox/intents and timers. Reverse dependency compensation, retained possible and confirmed effects, bounded semantic retries and explicit intervention. Receipt-absent timer recovery requires the original expected version; fail closed if unavailable.
- No new public API, runtime, dependency, DDL or migration. All ten migrations unchanged; no new migration from v0.6.0. Preserve durable obligations and identities on binary rollback; reconcile external effects before resuming. No generic engine, external exactly-once or autonomous liveness.
- [Implementation PG16/race CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48266100611) passed V01–V12, exact scoped inventories, rollback, competing transitions, original-version regression, pinned v0.3/v0.4 and locked consumer. Physical COMMIT synthetic lost ACK exercised; actual wire loss and live providers NOT_RUN. [Release notes](RELEASE_NOTES_v0.7.0.md). Final release [PR CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48271509930) and [master CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48307028161) passed; public Go acquisition verified.

## v0.6.0 — 2026-12-09

Published: [v0.6.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.6.0). Durable Process Management.

- **Process Manager State:** application-owned process-as-aggregate recipe and reservation example; no new process store, migration or runtime for this recipe. Compose typed transitions, bounded replay, existing CAS, command receipt, mapped intents and exact timer generations with original-command recovery.
- **Durable Inbox:** add InboxKey, InboxFingerprint, InboxReceipt, transaction-bound InboxClaim and Store.ClaimInboxWithinTx / ReadInboxWithinTx / InboxClaim.CompleteWithinTx; unique claim before effects, exact original outcome, mismatch/inconsistency errors, caller-owned bounded READ COMMITTED transaction and rollback on every error. Deferred completion guard rejects incomplete claim COMMIT. No worker, lease, purge, transport or external exactly-once.
- Additive `0010_inbox_receipts.sql`: one scoped identity table with PK and deferred trigger/function, no backfill. Prior nine migration bytes, legacy runtime APIs, Receipt semantics and dependencies unchanged. Fresh schema/pgtest apply ten; legacy labels example retains its nine-migration subset. See [upgrade and safe rollback](DURABLE_INBOX_UPGRADE.md).
- Real PG16.16/race qualification of process recipe and Inbox passed, including observed unique-key competition, exact stored 65,537-byte corruption rejection, full rollback, original outcome and synthetic lost ACK after physical COMMIT. Actual wire-protocol loss NOT_RUN. Pinned v0.3/v0.4 compatibility, ten migrations and locked consumer passed. [Release notes](RELEASE_NOTES_v0.6.0.md); [Process Manager State master](https://github.com/stovecad/go-event-sourcing/actions/runs/48232323373); [Inbox master](https://github.com/stovecad/go-event-sourcing/actions/runs/48237506529). [Final release CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48242315210) passed; v0.6.0 public Go acquisition verified.

## v0.5.0 — 2026-12-09

Published: [v0.5.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.5.0). Durable Timers & Scheduled Commands.

### Added

- Opt-in transactional schedule, cancel, reschedule and dead-generation redrive (#30/#31); retained immutable generation/command identities, bounded claim and expiry sweep, capped retry and fresh post-lock database-time fencing. The application owns ticks, authority, audit, command transactions and receipts.
- Additive `0009_durable_timers.sql`: timer table and indexes only, required before any valid timer API including empty claim; migrations 0001–0008 unchanged. No history backfill or timer GC.

### Compatibility and safety

- Legacy APIs and dependencies unchanged; actual pinned v0.3.0 integration-event compatibility probe and v0.4.0 expanded-0009 upgrade probe passed. Old writers omit timers. Last-mutation completion fence, full rollback on any error, original authorized receipt recovery, no repair or substituted acknowledgment. Preserve all identities/history/obligations on binary rollback; reverse DDL only empty, never activated under migration and exclusive locks.
- Actual [functional master PG16/race CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48219224190) passed. Synthetic lost ACK and controlled SQL clock sample do not establish real network-fault or host-clock-reversal behavior. No scheduler service, Process Manager State, Inbox, Saga, transport, external exactly-once or production claim. See [release notes](RELEASE_NOTES_v0.5.0.md) and [0009 upgrade/rollback](DURABLE_TIMERS_UPGRADE.md). Final [release CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48222456556) passed; [v0.5.0 was published](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.5.0) on 2026-12-09.

## v0.4.0 — 2026-12-09

Published: [v0.4.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.4.0). Bounded Contexts & Integration Events.

### Added

- Trusted schema-routing contract and real two-schema PostgreSQL tests for Store, Projector, Reactor, migration scope, pool reuse and reconnect (#25). Same-name advisory locks and legacy external effect keys retain their existing scope; schema routing is not authorization.
- Opt-in `Store.AppendWithIntegrationWithinTx` and `AppendAggregatePendingWithIntegrationWithinTx` (#27): pure ordered mapping of each newly appended domain event to 0..N independently versioned integration intents, exact UTF-8 JSON bytes, stable producer-context/source identity and caller-owned atomic persistence. No transport or historical remapping.
- Additive `0008_integration_events.sql`: one child relation of the original outbox, FK RESTRICT and per-source ordinal identity. Required before opt-in even for zero outputs; 0001–0007 unchanged.

### Compatibility and safety

- Go 1.25.0 minimum, dependency pins and legacy Store/Append/Receipt/Outbox/Reactor behavior unchanged. Actual independently built v0.3.0 writer/reader tested on the upgraded schema. Old writers omit intents; fence and upgrade all relevant writers before promising completeness.
- Caller owns authorization, full rollback on any error, receipt/fence recovery and external deduplication. Retain committed integration rows on binary rollback; empty-only reverse DDL under lock. No broker, exactly-once delivery, automatic schema authorization, real network-fault or production rollout claim.
- Real PG16/race and locked consumer qualification passed on [functional master](https://github.com/stovecad/go-event-sourcing/actions/runs/48133678953). Final release CI [48195696386](https://github.com/stovecad/go-event-sourcing/actions/runs/48195696386) passed. See [release notes](RELEASE_NOTES_v0.4.0.md) and [0008 upgrade/rollback](INTEGRATION_EVENTS_UPGRADE.md). Discovery research and future Durable Timers/Process Managers excluded.

## v0.3.0 — 2026-12-08

Published: [v0.3.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.3.0). Testing & Developer Experience.

### Added

- Runnable pure-Go projector and reactor handler testing recipes (#13), using ordinary Go tests, the application's actual domain callback and an injected intent port. No additional handler-testing API or simulated SQL guarantees.
- `estest/pgtest.Open(t)` (#19), a real PostgreSQL 16 test fixture for a dedicated disposable local database. Applies the seven existing embedded migrations to a random owned schema, returns a fixture-owned pool, and registers guarded cleanup.
- External-package integration tests for Store transactions/CAS/receipt/outbox, projector page/checkpoint rollback and competing workers/generation isolation, and reactor claim/retry/renewal/fencing/dead-letter behavior.

### Compatibility and safety

- Go 1.25.0 minimum, dependency pins, production APIs and all seven migration files unchanged from v0.2.0. No additional migration for a v0.2.0 database.
- Pure tests prove callback behavior only; real PostgreSQL tests prove the exercised durable paths, not production deployment, provider idempotency, exactly-once delivery or real network faults. Fixture cleanup fails closed on leaks/ownership refusal; it cannot force a blocked pool Close to finish.
- See [testing guide](estest/README.md), [handler recipes](estest/HANDLER_TESTING_CONTRACT.md), [PG fixture](estest/pgtest/README.md) and [release notes](RELEASE_NOTES_v0.3.0.md). Discovery research is excluded.

## v0.2.0 — 2026-12-08

Published: [v0.2.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.2.0).

### Added

- `estest` aggregate Given/When/Then testing: synthetic History, real aggregate replay/upcasting and command execution, typed state/event/error assertions and pure-Go race tests (#5). No durable transaction claims.
- `MaxEventQueryEventTypes = 32` names the existing filter entry bound (#10); repeated names count toward the bound, each name is nonempty and at most 128 bytes.

### Fixed

- Reactor seeding uses a persisted finite pass ceiling per tenant/reactor so continued tail writes cannot indefinitely extend a pass. Late lower-ID commits can be discovered on later passes under continued successful committed ticks and retained eligibility (#8). Retains the 2048 scanned-source and 64 delivery insertion caps; these are not hard I/O or latency limits.
- Additive migration `0007_reactor_seed_pass_ceiling.sql` adds nullable ceiling and integrity constraint; 0001–0006 unchanged. Explicit [upgrade and rollback procedure](REACTOR_SEED_UPGRADE.md), including old-worker quiescence, is required. No mixed-version seeding promise.

### Clarified

- Nil Registry with otherwise valid append input returns the existing `ErrUnsupportedSchema` before SQL.
- `AcceptCommitted` after physical COMMIT accepts exact original append-returned envelopes; JSONB readback may reorder keys, normalize number spelling and collapse duplicate keys. Domain callbacks must be representation-invariant or reject ambiguous input. Resolve uncertain outcomes using durable receipt/history; never acknowledge guessed commits.
- Go minimum 1.25.0 and dependency pins unchanged. Seven migrations distributed explicitly. Actual PG16/race and pure-Go qualification passed for the combined functional master ([CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48057932347)); final release CI also passed ([CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48061164594)). No production rollout, performance or real network-failure claim. Research discovery and later projector/reactor/PG harness DX work are excluded.

## v0.1.1 — 2026-12-08

- Improve installation, architecture and transaction onboarding documentation.
- Add a runnable synthetic PostgreSQL labels example with physical COMMIT, receipt/outbox, bounded replay, durable readback, and race-enabled integration tests.
- Released tag: [v0.1.1](https://github.com/stovecad/go-event-sourcing/tree/v0.1.1). Six migrations; no runtime API change.

## v0.1.0 — 2026-12-08

Initial standalone release of the existing Go Event Sourcing implementation. Retains the package API, PostgreSQL schema, migration bytes and regression suite. The public module requires Go 1.25.0 and pins pgx/v5 v5.9.2 and golang.org/x/text v0.41.0. Adds read-only embedded migration distribution for installed consumers. Module path: `github.com/stovecad/go-event-sourcing`.

- Caller-owned transactions, stream-version CAS, command receipts and atomic outbox.
- Typed event codecs, aggregates, snapshots, bounded replay and upcasters.
- Projection checkpoints, catch-up and shadow generations; fenced at-least-once reactors, retry and quarantine.
- Read-only `esctl` diagnostics and explicit migration distribution.

No automatic migrations or production activation. See [limitations](LIMITATIONS.md). Released tag: [v0.1.0](https://github.com/stovecad/go-event-sourcing/tree/v0.1.0). Standalone qualification: [public CI](https://github.com/stovecad/go-event-sourcing/actions/runs/47973505071).
