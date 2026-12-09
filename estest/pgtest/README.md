# pgtest — real PostgreSQL test fixture

Use an explicitly disposable local PostgreSQL 16 instance, database es105_test,
role es105, and set PG_URL, ES105_DISPOSABLE_ONLY=1 and ES105_REQUIRE_PG=1
in the required integration-test lane. See the disposable Docker setup in
[the PostgreSQL example](../../examples/labels-postgres/README.md).
Never point this helper at a production/shared instance. Missing PG_URL
skips only outside the required lane. Invalid/unsafe configuration fails.

Import the fixture from your application's test package (introduced in v0.3.0; this guide describes v0.8.0):

```go
package integration_test

import (
    "context"
    "testing"
    "time"

    "github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func TestMyIntegration(t *testing.T) {
    pool := pgtest.Open(t)
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := pool.Ping(ctx); err != nil {
        t.Fatal("fixture ping failed")
    }
    // Use actual es.Store, es.Projector, es.Reactor and caller-owned tx.
    // Join workers, close rows and release all borrowed resources.
}
```

For a required lane, set PG_URL to the disposable instance (loopback TCP,
database es105_test, role es105, no caller-supplied runtime parameters),
ES105_DISPOSABLE_ONLY=1 and ES105_REQUIRE_PG=1. The fixture checks the
actual peer, PostgreSQL major version, database, session/current role and
schema. The role must be able to create and remove its own fixture schema.
Use a process-wide test timeout; never reuse the disposable password for
a shared or production service.

The v0.6.0, v0.7.0 and v0.8.0 fixtures apply the exact ten embedded migrations in a random owned
schema. This test-only DDL is not a production migration runner. No migration tracking,
replay/dispatch/persistence wrapper or provider is supplied. The pool is fixture-owned (max 4
connections plus one independent setup/cleanup connection per fixture).
Do not Close it, modify its configuration/search_path/role/application_name,
or leak resources. Caller manages application DDL, context and worker
lifetime; obtain current_schema(), sanitize identifiers and register
bounded application RESTRICT cleanup AFTER Open. Each fixture has an
independent pool; parallel fixtures add their connection budgets.

Setup context 15s plus at most 2s rollback and 2s connection close. Cleanup
uses one 8s wait/DDL context (3s maximum Close wait), plus bounded rollback
and connection close (2s each). Timeout is NOT cancellation of Close.
A blocked Close goroutine may remain until the borrower releases. Test
fails with safe schema ID and retains schema; discard dedicated database
after process exit if cleanup failed. Only known tables and the exact schema-local Inbox completion function are removed in
reverse dependency order under marker/role and tagged-session checks,
RESTRICT in one transaction; unknown objects roll back teardown. No
backend termination or privilege elevation. Setup marker is independent
random identity, registered cleanup before setup commit; unknown outcome
resolved through independent guarded connection, collision not adopted.
These controls assume a cooperative caller and dedicated disposable
instance, not a security boundary against code that can issue arbitrary SQL.

Run from checkout:
```sh
ES105_REQUIRE_PG=1 go test -mod=readonly -race -count=1 -timeout=3m -v ./estest/pgtest
```
See external package tests for actual Store append/receipt/outbox/CAS,
projector page/checkpoint rollback/competing workers/generation isolation,
reactor committed claim/retry/stable intent key/renew/fence/DLQ. The fake
intent port records requests, not provider execution. No exactly-once,
network fault injection or production deployment guarantee.

The repository's full required qualification (`scripts/qualify.sh`) additionally builds an isolated consumer pinned to public v0.3.0 from verified cached module bytes, then passes its executable to the BC02 upgrade test. A direct optional local PG run without `ES_BC02_LEGACY_BIN` exercises the legacy method but reports the pinned binary check NOT_RUN; the required repository BC02 lane fails if it is absent. The CI acquisition step fetches the exact pin before offline qualification. Ordinary external application tests using pgtest.Open(t) do not run the repository-only BC02 compatibility probe and do not need ES_BC02_LEGACY_BIN. The published v0.3.0 fixture applies seven migrations; use its tagged guide when pinned to that release.

The published v0.4.0 fixture applies eight migrations. The published v0.5.0 fixture applies nine including 0009; v0.6.0 adds 0010 and cleans up its Inbox table/owned trigger and function with RESTRICT. v0.7.0 and v0.8.0 retain the same ten migrations and fixture behavior. The [observability composition tests](observability_pg_test.go) exercise explicit transaction outcomes with the optional recorder. Inbox real-PG tests cover concurrent resolution, incomplete COMMIT, corruption, exact receipt outcomes and migration reverse. Actual network loss NOT_RUN. The repository qualification builds a separate pinned v0.4.0 consumer in addition to the existing v0.3.0 probe; external pgtest.Open(t) tests need neither executable.
