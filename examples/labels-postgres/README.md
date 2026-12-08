# Runnable PostgreSQL labels example

This is a synthetic, one-command demonstration using the library's public Go
API. It complements the database-free [labels example](../labels). It is not
an application command handler or a production migration runner.

## Run against a dedicated PostgreSQL 16 instance

From the repository root, with a supported Go toolchain (minimum Go 1.25.0):

```sh
docker run --rm -d --name go-es-labels-pg \
  -e POSTGRES_USER=es105 -e POSTGRES_PASSWORD=es105_demo_only \
  -e POSTGRES_DB=es105_test -p 127.0.0.1:55432:5432 postgres:16
docker exec go-es-labels-pg pg_isready -U es105 -d es105_test
# Repeat pg_isready if PostgreSQL is still starting.
export PG_URL='postgresql://es105:es105_demo_only@127.0.0.1:55432/es105_test?sslmode=disable'
export ES105_DISPOSABLE_ONLY=1 ES105_REQUIRE_PG=1 GOWORK=off
go run -mod=readonly ./examples/labels-postgres
go test -mod=readonly -race -count=1 -v ./examples/labels-postgres
docker stop go-es-labels-pg
unset PG_URL ES105_DISPOSABLE_ONLY ES105_REQUIRE_PG
```

Expected successful executable output:

```text
committed version: 1; replayed labels: [example]; receipt: 1; outbox: 1
```

Never use a shared or production database. The example refuses non-loopback
configuration, the wrong database/role, missing disposable consent or a server
other than PostgreSQL 16. It creates a randomly named schema and explicitly
applies all six original migrations via `MigrationSQL` in order. Each
transaction sets its own search path with no public-schema fallback. Cleanup
drops only the schema's known tables using RESTRICT, not CASCADE. If setup or
cleanup has an uncertain outcome, discard the disposable database; never
blindly retry DDL on shared data. This fixture isolation is not a library
schema-management feature.

## What actually happens

1. Register a typed event codec and a pure aggregate reducer.
2. Stage a label on a private, new aggregate (expected stream version zero).
3. Open a caller-owned physical PostgreSQL transaction and append the event
   using CAS. The library inserts its corresponding outbox row. Insert the
   command receipt in that transaction; pending events are still unacknowledged.
4. Execute SQL COMMIT and only then call AcceptCommitted.
5. Connect again, in a read-only transaction, and verify the stored event
   identity and decoded payload, reconstruct state using budgeted replay,
   and check the matching receipt and undelivered outbox row. No effects run.
6. Clean up the isolated fixture. Report success only after verification
   and cleanup succeed.

The integration tests also inject a duplicate receipt after an append and
verify rollback, and attempt a stale-version CAS. Both verify that no ghost
events, receipts or outbox rows persist. Tests use independent schemas, so
the example does not reset tables shared by another test package. With
ES105_REQUIRE_PG=1, missing PG_URL is a failure, not an integration-test skip.

Real applications must implement fresh authorization, canonical command
identity (including all relevant fields), duplicate-receipt resolution,
authoritative writes in the same transaction and durable migration tracking.
An uncertain COMMIT or failed postcommit acknowledgment requires discarding
the private aggregate and resolving the original command, not retrying
blindly. The example uses only trusted fixed synthetic IDs; it does not
deliver an outbox message, promise exactly-once effects or implement a
general-purpose command bus. See [API](../../API.md) and
[limitations](../../LIMITATIONS.md).
