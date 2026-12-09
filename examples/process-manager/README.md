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
