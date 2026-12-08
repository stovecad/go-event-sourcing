# Go Event Sourcing v0.3.0 — Testing & Developer Experience

Published on 2026-12-08: [v0.3.0](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.3.0). These notes describe the historical seven-migration release; use its [tagged documentation](https://github.com/stovecad/go-event-sourcing/tree/v0.3.0).

## What's new

**Test projection and reactor logic without a database.** New runnable recipes
show how to exercise application-owned projection functions and reactor
handlers using ordinary Go tests, synthetic event history and an injected
intent port. Check ordered results, repeated invocation, stable effect keys,
errors and cancellation without a fake database or provider. The existing
aggregate Given/When/Then toolkit remains available and unchanged.

**Test against real PostgreSQL with less setup code.** Import
`github.com/stovecad/go-event-sourcing/estest/pgtest` and call
`pool := pgtest.Open(t)` in your integration test. On an explicitly
disposable local PostgreSQL 16 instance, it creates a random owned schema,
applies the seven existing embedded migrations and returns a fixture-owned
pgx pool. Use actual Store, Projector and Reactor APIs, not simulated commits.

The fixture's real integration tests cover Store CAS, receipts and outbox;
projector page/checkpoint rollback, competing workers and generation isolation;
and reactor claim, retry, stable intent keys, lease renewal/fencing and
dead letters. See the [testing guide](estest/README.md),
[handler recipes](estest/HANDLER_TESTING_CONTRACT.md) and
[PostgreSQL fixture guide](estest/pgtest/README.md).

## Compatibility and upgrade

- Go 1.25.0 minimum; PostgreSQL 16 tested.
- Existing runtime APIs, dependency pins and seven migration files unchanged
  from v0.2.0. No new database migration for v0.2.0 users. For upgrades from
  v0.1.x, follow the existing [migration 0007 upgrade and rollback guide](REACTOR_SEED_UPGRADE.md).
- No discovery performance research or experimental algorithms in this release.

Install the published module:

```sh
go get github.com/stovecad/go-event-sourcing@v0.3.0
```

For the later integration-event migration, see the documentation of the version you intend to install; 0008 is not part of v0.3.0.

## Important test boundaries

Use only a dedicated disposable local PG16 database named es105_test,
role es105, with PG_URL, ES105_DISPOSABLE_ONLY=1 and ES105_REQUIRE_PG=1 for
the required lane. Each fixture has up to four pool connections plus one
independent setup/cleanup connection. End transactions, close rows, join
workers and release borrowed connections before cleanup. Do not close or
reconfigure the fixture-owned pool. A drain failure fails the test and
retains the schema; it does not force a blocked Close to return. Discard the
disposable instance after process exit if cleanup fails.

Pure tests prove domain behavior, not persistence. Real-PG tests exercise
specific durable paths; they do not guarantee production deployment safety,
real network-fault recovery, provider idempotency or exactly-once delivery.
Applications retain ownership of authorization, command transactions,
production migration tracking and external-effect idempotency.

## Qualification

DX-02B and DX-02C were independently accepted and merged. Final
release qualification, tag/publication and public module acquisition
were completed for v0.3.0. See [changelog](CHANGELOG.md)
and [release tracking issue #22](https://github.com/stovecad/go-event-sourcing/issues/22).
