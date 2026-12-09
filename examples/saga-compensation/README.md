# Fulfillment Saga: compensation with the existing public API

This is a finite application example, not a generic engine. See the [Saga/Compensation recipe](../../SAGA_COMPENSATION.md) for the provider contract, state invariants, atomicity and recovery. A stock reservation is followed by a carrier reservation; failure or cancellation releases carrier then stock. Late or uncertain effects remain obligations until authenticated proof resolves them.

Run the pure illustrative program (no database connection or provider calls):

```sh
go run ./examples/saga-compensation
```

Run domain tests:

```sh
go test ./examples/saga-compensation -run '^TestSagaDomain|^TestSagaScopedIdentities'
```

The real tests use the existing guarded disposable PostgreSQL 16 fixture and do not connect to production. Follow [pgtest setup](../../estest/pgtest/README.md) and use the existing qualification environment. In an explicitly consented fixture:

```sh
ES105_DISPOSABLE_ONLY=1 ES105_REQUIRE_PG=1 go test -race -count=1 -v -timeout=6m ./examples/saga-compensation
```

The PG vectors use the real 30-second watchdog due times and real lease failures; the full suite takes several minutes. Tests cover V01–V12, exact scoped rows, original receipt recovery, both serialized winner orders, rollback checkpoints, final timer fence, provider/namespace isolation and authorization revocation, concurrent Inbox arbitration observed through `pg_blocking_pids`, and restart/replay without redispatch. Synthetic lost ACK tests perform actual physical COMMIT first; they are not tests of wire/network loss. There are no real provider credentials, calls or external exactly-once claims.

`domain.go` is a pure typed transition model with retained obligation facts. `transaction.go` is the application-owned transaction recipe using the existing public APIs. The fixture authorization callback is not a production policy. The caller must bind scope to a trusted schema and validate real provider evidence, implement current authority locking, publish committed intents, and retain/reconcile identities. The previous Process Manager State example is unchanged.
