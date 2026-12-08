# Go Event Sourcing

A framework-agnostic PostgreSQL event-sourcing library for Go. It is a library, not a service, ORM or authorization framework. The initial release is under preparation.

## Features

Immutable events and optimistic stream-version CAS; transaction-scoped receipts and outbox; typed event codecs, aggregate roots and partials; bounded replay, snapshots and upcasters; historical queries; projection checkpoints, catch-up and shadow generations; at-least-once reactors, leases, retries, quarantine and dead letters; read-only diagnostics with `esctl`.

See [Quickstart](QUICKSTART.md), [API and integration contract](API.md), [limitations](LIMITATIONS.md), and [security](SECURITY.md).

## Installation

After a release is available, pin its exact version in your application's Go module. Import `github.com/stovecad/go-event-sourcing` as package `eventsourcing` (or alias `es`). Minimum Go version: 1.25.0; pgx/v5 v5.9.2. Use a supported, patched Go toolchain. PostgreSQL 16 is the tested database baseline.

## Ownership

Applications resolve trusted actors and tenant/resource authorization, own command transactions and scheduling, and explicitly apply migrations. The command transaction must encompass append, domain authority writes and receipt. Acknowledge a private aggregate only after physical COMMIT; discard it on uncertain outcome and resolve the original receipt. Event IDs are not commit cursors. Replay and projection callbacks must be free of external effects. Reactors need provider-side idempotency.

The six numbered SQL migrations are unchanged. Use `MigrationSQL(name)` to obtain the original bytes even from an installed module. Apply through your own migration runner; the library never runs migrations automatically.

## Development

Use GOWORK=off and locked dependencies. See [CONTRIBUTING.md](CONTRIBUTING.md). Real-PG tests require a disposable PostgreSQL 16 database; never run tests on shared or production data.

## License

Licensed under the [MIT License](LICENSE). Copyright (c) 2026 phoenix-lib. Dependencies retain their respective licenses; see [third-party notices](THIRD_PARTY_NOTICES.txt).
