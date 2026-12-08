# Changelog

## Unreleased

- Improve installation, architecture and transaction onboarding documentation.
- Add a runnable synthetic PostgreSQL labels example with physical COMMIT, receipt/outbox, bounded replay, durable readback, and race-enabled integration tests.

## v0.1.0 — 2026-12-08

Initial standalone release of the existing Go Event Sourcing implementation. Retains the package API, PostgreSQL schema, migration bytes and regression suite. The public module requires Go 1.25.0 and pins pgx/v5 v5.9.2 and golang.org/x/text v0.41.0. Adds read-only embedded migration distribution for installed consumers. Module path: `github.com/stovecad/go-event-sourcing`.

- Caller-owned transactions, stream-version CAS, command receipts and atomic outbox.
- Typed event codecs, aggregates, snapshots, bounded replay and upcasters.
- Projection checkpoints, catch-up and shadow generations; fenced at-least-once reactors, retry and quarantine.
- Read-only `esctl` diagnostics and explicit migration distribution.

No automatic migrations or production activation. See [limitations](LIMITATIONS.md). Released tag: [v0.1.0](https://github.com/stovecad/go-event-sourcing/tree/v0.1.0). Standalone qualification: [public CI](https://github.com/stovecad/go-event-sourcing/actions/runs/47973505071).
