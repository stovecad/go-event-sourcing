# Go Event Sourcing

A framework-agnostic PostgreSQL event-sourcing library for Go. It is a library, not a service, ORM or authorization framework. This documentation describes v0.8.0 — Operational Observability. At preparation the latest published version is [v0.7.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.7.0). Use the v0.8.0 pin only after tag and public module publication are verified; until then use the [v0.7.0 tagged documentation](https://github.com/stovecad/go-event-sourcing/tree/v0.7.0). See [release availability](https://github.com/stovecad/go-event-sourcing/releases) and [limitations](LIMITATIONS.md).

## Features

Immutable events and optimistic stream-version CAS; transaction-scoped receipts and outbox; typed event codecs, aggregate roots and partials; bounded replay, snapshots and upcasters; historical queries; projection checkpoints, catch-up and shadow generations; at-least-once reactors, leases, retries, quarantine and dead letters; read-only diagnostics with `esctl`. v0.2.0 introduced [aggregate testing with estest](estest/README.md) and finite-pass reactor discovery under sustained writes. v0.3.0 introduced [handler testing recipes](estest/HANDLER_TESTING_CONTRACT.md) and a [real PostgreSQL testing fixture](estest/pgtest/README.md). v0.4.0 documented [trusted schema isolation](API.md#postgresql-bounded-contexts-in-separate-schemas) and added [atomic integration-event intents](API.md#integration-events-opt-in): opt-in 0..N mapping with independently versioned payloads, no built-in transport. v0.5.0 introduced [Durable Timers & Scheduled Commands](DURABLE_TIMERS.md): transactional scheduling, retained generations, bounded claims, lease-fenced completion and original-receipt recovery. Applications own worker ticks and command execution; no scheduler service is included. v0.6.0 adds the [Process Manager State recipe](PROCESS_MANAGER_STATE.md) and [Durable Inbox](DURABLE_INBOX.md): model a long-running process as an ordinary typed aggregate and claim stable incoming-message identities before effects, returning the original outcome on matching redelivery. No separate process store, workflow engine or external exactly-once guarantee. v0.7.0 adds the application-owned [Saga / Compensation recipe](SAGA_COMPENSATION.md): preserve possible and confirmed effects, compensate in reverse dependency order, bound retries and retain unresolved obligations for intervention. No new API, engine, migration or dependency.

See [Quickstart](QUICKSTART.md), [API and integration contract](API.md), [limitations](LIMITATIONS.md), and [security](SECURITY.md).

v0.8.0 adds [opt-in operational observability](observe/README.md): compose existing results with a typed bounded standard-library-only recorder. Capture and Emit are separate; emit outside the enclosing physical transaction and lease-sensitive path. No automatic instrumentation, runtime, exporter or dependency. See [release notes and actual benchmark evidence](RELEASE_NOTES_v0.8.0.md). This feature is not included in v0.7.0.

## Installation

From your application's Go module, install the published release:

```sh
go get github.com/stovecad/go-event-sourcing@v0.7.0
```

After v0.8.0 is published and verified, upgrade with `go get github.com/stovecad/go-event-sourcing@v0.8.0`. Until then use v0.7.0 and its tagged documentation. Do not deploy an unqualified branch as a released version.

Import `github.com/stovecad/go-event-sourcing` as package `eventsourcing` (or alias `es`). Minimum Go version: 1.25.0; pgx/v5 v5.9.2. Use a supported, patched Go toolchain. PostgreSQL 16 is the tested database baseline.

## Architecture

```mermaid
flowchart TD
    C["Domain command"] --> A["Private aggregate: validate and stage events"]
    A --> T["Caller-owned PostgreSQL transaction"]
    subgraph TX["Atomic command transaction"]
        T --> F["Fresh authorization and command identity checks"]
        F --> CAS["Expected-version CAS"]
        CAS --> E["Immutable events and outbox rows"]
        E --> R["Application authority writes and command receipt"]
    end
    R --> K["Physical COMMIT"]
    K --> ACK["AcceptCommitted on the private aggregate"]
    K --> P["Projection: read model and checkpoint"]
    K --> D["Reactor: fenced at-least-once delivery"]
    D --> I["External effect with provider-side idempotency"]
    K --> H["Bounded replay / snapshots"]
    H --> A
```

The application owns transaction boundaries and authorization. Replay and projections must not emit external effects. A failed or unknown COMMIT is not a successful acknowledgment; resolve the original receipt under fresh authorization. Delivery is at least once, not exactly once. See [API and integration contract](API.md).

## Ownership

Applications resolve trusted actors and tenant/resource authorization, own command transactions and scheduling, and explicitly apply migrations. The command transaction must encompass append, domain authority writes and receipt. Acknowledge a private aggregate only after physical COMMIT; discard it on uncertain outcome and resolve the original receipt. Event IDs are not commit cursors. Replay and projection callbacks must be free of external effects. Reactors need provider-side idempotency.

v0.2.0 and v0.3.0 distribute seven numbered SQL migrations; v0.4.0 distributes eight. v0.5.0 distributes nine; fresh v0.6.0, v0.7.0 and v0.8.0 application installations apply 0001–0010 in order. Upgrading from v0.6.0 or v0.7.0 to v0.8.0 requires no new migration or backfill; verify all ten recorded migrations. Preserve saga history, identities and obligations on binary rollback; fence writers and consumers and reconcile external effects before resuming. Verify the nine recorded migrations on v0.5.0 databases and apply additive 0010 once before using Inbox, including reads. Follow the [migration 0010 upgrade and rollback guide](DURABLE_INBOX_UPGRADE.md). Old consumers omit Inbox; fence affected writers before promising coverage. No backfill or automatic purge; retain identities on binary rollback. Existing v0.4.0 databases verify all eight recorded migrations and apply additive 0009 once before any valid timer API, even an empty claim. Follow the [migration 0009 upgrade and rollback guide](DURABLE_TIMERS_UPGRADE.md). Old writers omit scheduling; fence and upgrade all relevant writers before promising completeness. No timer backfill. Preserve timer generations and obligations on binary rollback. For v0.6.0, v0.7.0 and v0.8.0, continue with 0010 after 0009. Existing v0.2.0/v0.3.0 databases verify the seven original checksums, apply additive 0008 exactly once, then follow the 0009 guide above before opting into timers, then 0010 before Inbox. Apply 0008 before opting into integration mapping, including zero-output mapping. Legacy append still works without 0008. Follow the [migration 0008 upgrade and rollback guide](INTEGRATION_EVENTS_UPGRADE.md); old writers omit integration intents, so fence and upgrade all relevant writers before promising completeness. No historical backfill. See [integration events](API.md#integration-events-opt-in). Use `MigrationSQL(name)` to obtain exact bytes even from an installed module. Apply through your own migration runner; the library never runs migrations automatically. For upgrades from v0.1.x, apply additive 0007 and quiesce all old historical seed workers before activating new ones. Read the [mandatory reactor upgrade and rollback procedure](REACTOR_SEED_UPGRADE.md), then follow the 0008, 0009 and 0010 guides in order. No mixed-version seeding or zero-downtime guarantee.

## Test your application

- For aggregate commands, use database-free [estest Given/When/Then](estest/README.md).
- For pure projection and reactor handler behavior, use ordinary Go tests and the [handler recipes](estest/HANDLER_TESTING_CONTRACT.md). An intent fake records requests, not provider execution.
- For real database behavior, use [pgtest.Open(t)](estest/pgtest/README.md) (introduced in v0.3.0; the v0.6.0, v0.7.0 and v0.8.0 fixtures apply ten migrations) in a test importing `github.com/stovecad/go-event-sourcing/estest/pgtest`. It uses the real Store, Projector, Reactor and opt-in Inbox APIs, with an isolated schema on an explicitly disposable local PostgreSQL 16 instance.

The fixture owns the pool; the caller owns transactions, workers and borrowed resources. Join workers, close rows, release connections and finish transactions before cleanup. A drain timeout fails the test and retains the schema; it is not forced Close. Never use shared or production databases. See [v0.8.0 release notes](RELEASE_NOTES_v0.8.0.md) for the release scope. The [labels-postgres example](examples/labels-postgres/README.md) intentionally applies only 0001–0009 in its own disposable schema; the [reservation process example](examples/process-manager/README.md) uses existing aggregate/timer APIs and real pgtest tests. Neither example is a production command handler or Inbox worker. The [fulfillment Saga/Compensation example](SAGA_COMPENSATION.md) composes these public APIs without a new engine or schema.

## Development

Use GOWORK=off and locked dependencies. See [CONTRIBUTING.md](CONTRIBUTING.md) and the [disposable PostgreSQL walkthrough](QUICKSTART.md#4-run-the-real-postgresql-transaction-test). Real-PG tests require a disposable PostgreSQL 16 database; never run tests on shared or production data.

## License

Licensed under the [MIT License](LICENSE). Copyright (c) 2026 phoenix-lib. Dependencies retain their respective licenses; see [third-party notices](THIRD_PARTY_NOTICES.txt).
