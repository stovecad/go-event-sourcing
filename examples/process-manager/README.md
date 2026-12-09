# Reservation process example

See [Process Manager State](../../PROCESS_MANAGER_STATE.md) for the full application contract. The example uses only public library API and caller-owned PostgreSQL transactions. The command-line demo stages a pure event; no durable write is claimed. Run from repository root:

```sh
go run ./examples/process-manager
go test ./examples/process-manager -run TestPM01BDomain -count=1
```

To exercise actual Start, Reschedule, Confirm, Expire, receipt recovery and rollback, configure the explicitly disposable PostgreSQL 16 fixture using [pgtest](../../estest/pgtest/README.md) and run:

```sh
go test -race -count=1 -v ./examples/process-manager
```

The example-local transaction helpers are not a production authorization system or new public API. Supply fresh trusted authority, canonical schema routing and deadlines; keep the exact lock order and rollback on every error. Never use a shared or production database for these tests.

This recipe is included since v0.6.0 and uses the previously published v0.5.0 public runtime APIs, including 0008/0009. Its real PG tests use the version-matched pgtest fixture (all ten migrations in v0.6.0, v0.7.0 and v0.8.0). The example does not handle incoming messages through Inbox; see [Durable Inbox](../../DURABLE_INBOX.md) and [0010 upgrade/rollback](../../DURABLE_INBOX_UPGRADE.md) for that separate opt-in boundary. The separate [Saga / Compensation example](../saga-compensation/README.md) introduced in v0.7.0 composes these existing APIs; this reservation example is unchanged.
