# Quickstart

Start here if you are integrating a Go domain for the first time. The module is
`github.com/stovecad/go-event-sourcing` (Go 1.25.0 or later; use a supported patch release).
It is a PostgreSQL library, not an HTTP service, command bus or authorization
provider. Read [Developer contract](API.md) before adopting.

## 1. Prepare the environment

These instructions describe v0.8.0. At preparation the published version is v0.7.0.
Use the v0.8.0 pin and tagged checkout only after its [tag and module publication](https://github.com/stovecad/go-event-sourcing/releases)
are verified. Until then, install v0.7.0 and follow its [tagged Quickstart](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/QUICKSTART.md) (ten migrations).

In your application's Go module:

```sh
go get github.com/stovecad/go-event-sourcing@v0.8.0
```

For a fresh v0.8.0 database, the application explicitly applies all ten numbered
migrations in order. From v0.6.0 or v0.7.0 verify the ten recorded migrations; no new DDL
or backfill is needed. On rollback fence writers and consumers and retain all
saga identities, events, receipts, timers and obligations; reconcile external
effects before resuming. From v0.5.0 verify all nine recorded migrations and apply
additive 0010 once before any Inbox operation. Follow the [0010 upgrade and rollback guide](DURABLE_INBOX_UPGRADE.md). No backfill; fence old consumers and retain identities on binary rollback.
From v0.4.0 verify all eight recorded migrations and apply additive
0009 exactly once before any valid timer API (even an empty claim). Follow the
[0009 upgrade and rollback guide](DURABLE_TIMERS_UPGRADE.md). Old writers omit scheduling; no historical backfill. Then follow the 0010 guide.
When upgrading from v0.2.0 or v0.3.0, first verify the seven recorded
checksums and follow the [0008 upgrade and rollback guide](INTEGRATION_EVENTS_UPGRADE.md)
to apply additive 0008 exactly once. Then follow the [0009 guide](DURABLE_TIMERS_UPGRADE.md) and 0010.
Apply 0008 before opt-in integration mapping, even for a zero-output mapper.
Legacy append remains compatible without 0008.
For upgrades from v0.1.x, preserve the existing six and apply additive 0007 exactly once;
follow the [reactor upgrade/rollback guide](REACTOR_SEED_UPGRADE.md) before activating
new historical seed workers. Then follow the [0008 upgrade and rollback guide](INTEGRATION_EVENTS_UPGRADE.md). No historical backfill; old writers omit integration intents. Then follow the 0009 and 0010 guides.
Use `es.MigrationSQL(name)` to retrieve the exact bytes (see the
[ordered migration list](API.md#migration-distribution)); execute them using
your own migration runner and record their applied versions. The library
does not connect or run DDL on import. Never apply fixture resets to shared
or production databases.

For the repository's original database-free example and real-PG transaction
tests below, check out the v0.8.0 source separately after verified publication:

```sh
git clone --branch v0.8.0 --depth 1 https://github.com/stovecad/go-event-sourcing.git
cd go-event-sourcing
export GOWORK=off
```

Use a supported patched Go toolchain and a separate disposable PostgreSQL 16
instance. See [CONTRIBUTING.md](CONTRIBUTING.md) for the fixture contract.

For pure Go tests, from the module directory:

```sh
env -u PG_URL -u ES105_DISPOSABLE_ONLY -u ES105_REQUIRE_PG go test -mod=readonly -count=1 ./...
go vet -mod=readonly ./...
```

## 2. Define the domain

Example: an aggregate of named labels. A trusted application resolves
the stream key; the domain defines payload types, invariants, pure reducers
and deep copying. Each event has a stable type and its own schema version.

```go
package labels

import (
    "errors"
    es "github.com/stovecad/go-event-sourcing"
)

type State struct { Labels []string }
type Added struct { Label string `json:"label"` }

var AddedV1 = es.TypedEventCodec[Added]{
    Type: "LabelAdded", SchemaVersion: 1,
    Validate: func(e Added) error {
        if e.Label == "" { return errors.New("empty label") }
        return nil
    },
}

// Call once during trusted startup, before starting any readers.
func Register(registry *es.Registry) error {
    return AddedV1.Register(registry)
}

func New(key es.AggregateKey, registry *es.Registry) (*es.AggregateRoot[State], error) {
    root, err := es.NewAggregateRoot(key, State{}, func(s State) (State, error) {
        return State{Labels: append([]string(nil), s.Labels...)}, nil
    }, registry)
    if err != nil { return nil, err }
    handler, err := es.TypedAggregateReducer(AddedV1, func(s *State, e Added) error {
        s.Labels = append(s.Labels, e.Label)
        return nil
    })
    if err != nil { return nil, err }
    err = root.AddPartial(es.AggregatePartial[State]{
        Name: "labels",
        Handlers: map[es.EventSignature]es.AggregateReducer[State]{
            AddedV1.Signature(): handler,
        },
    })
    if err != nil { return nil, err }
    return root, nil
}

// Domain command: check invariants here; Record only stages events.
func Add(root *es.AggregateRoot[State], label string) error {
    state, err := root.State()
    if err != nil { return err }
    for _, existing := range state.Labels {
        if existing == label { return nil } // domain-defined no-op
    }
    event, err := AddedV1.Encode(Added{Label: label})
    if err != nil { return err }
    return root.Record(event)
}
```

## 3. Connect persistence

Create a shared registry and Store at startup:

```go
registry := es.NewRegistry()
if err := labels.Register(registry); err != nil { return err }
store := es.Store{Registry: registry}
```

For each command, create a private root. Use bounded history or snapshot restore
until complete, evaluate the domain command, and append pending events in
the authoritative application transaction. The application checks fresh
permissions, expected version, command identity and writes a receipt together
with its authoritative mutations. Only acknowledge the root after actual
COMMIT, passing the original append-returned envelopes to AcceptCommitted,
not history reloaded from PostgreSQL JSONB. See [the integration contract](API.md).

Do not share a mutable root across concurrent requests. Registry/upcaster
configuration must be complete before use. A projector or snapshot is not
a substitute for current authorization.

The transaction sequence below uses the actual public APIs. It is a
**single new-stream synthetic command** fragment, not a production command
handler: the caller supplies a private root with staged events, trusted
metadata, a canonical command digest, and an already-open transaction in
which it has checked fresh authorization and command identity. Production
callers also write any required domain authority changes in that same
transaction and resolve duplicate receipts before attempting a new append.

```go
// Imports: context, encoding/json, time, github.com/jackc/pgx/v5,
// github.com/stovecad/go-event-sourcing (alias es).
func commitStaged[S any](
    ctx context.Context, tx pgx.Tx, store es.Store,
    root *es.AggregateRoot[S], meta es.EventMetadata, digest string,
) error {
    // Bounded detached cleanup, including if the request is canceled.
    defer func() {
        cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        _ = tx.Rollback(cleanup)
    }()

    expected := es.ExpectedVersion(root.Version())
    stored, err := es.AppendAggregatePendingWithinTx(ctx, tx, store, root, meta)
    if err != nil { return err }
    // Insert application-owned authority changes here, if required.
    if err := store.InsertReceiptWithinTx(ctx, tx, es.Receipt{
        Key: root.Key(), CommandID: meta.CommandID, ActorID: meta.ActorID,
        CanonicalDigest: digest, OriginalExpectedVersion: expected,
        Outcome: json.RawMessage(`{"ok":true}`),
    }); err != nil { return err }

    if err := tx.Commit(ctx); err != nil { return err }
    return root.AcceptCommitted(stored)
}
```

Discard the private root on error. If COMMIT is uncertain or postcommit
acknowledgment fails, do not blindly retry or reuse the root; resolve the
original receipt/history under fresh authorization. The example does not
implement authorization or duplicate-command resolution. No-op commands
need their own receipt-only path with current authorization/version fences.

## 4. Run the real PostgreSQL transaction test

These commands run against a fresh, dedicated local container. The password
is a disposable fixture value only. The repository's test fixture creates,
resets and drops its own tables, so **never reuse an existing database**.
Run the entire block in the released source directory from step 1. It requires Bash and a local Docker daemon, allocates a loopback port dynamically, and cleans up only the newly created container. Do not split the block into independent commands.

```bash
bash <<'BASH'
set -euo pipefail
# Use a local Docker daemon (not a remote TCP/SSH context).
unset DOCKER_HOST
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
case "$endpoint" in unix://*) ;; *) echo 'Local Unix-socket Docker required' >&2; exit 1 ;; esac
cid=$(docker run --rm -d \
  -e POSTGRES_USER=es105 -e POSTGRES_PASSWORD=es105_demo_only \
  -e POSTGRES_DB=es105_test -p 127.0.0.1::5432 postgres:16)
[[ "$cid" =~ ^[0-9a-f]{64}$ ]]
cleanup() {
  rc=$?
  trap - EXIT
  if ! docker stop "$cid" >/dev/null; then
    echo 'Fixture cleanup failed; discard this container' >&2
    if [ "$rc" -eq 0 ]; then rc=1; fi
  fi
  exit "$rc"
}
trap cleanup EXIT
mapping=$(docker port "$cid" 5432/tcp)
[[ "$mapping" =~ ^127\.0\.0\.1:([0-9]+)$ ]]
port=${BASH_REMATCH[1]}
ready=0
for ((i=0; i<60; i++)); do
  if docker exec "$cid" pg_isready -h 127.0.0.1 -U es105 -d es105_test >/dev/null 2>&1 \
    && (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    ready=1
    break
  fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo 'PostgreSQL TCP readiness failed' >&2; exit 1; }
[[ $(docker inspect --format '{{.State.Running}}' "$cid") == true ]]
[[ $(docker port "$cid" 5432/tcp) == "$mapping" ]]
export PG_URL="postgresql://es105:es105_demo_only@127.0.0.1:$port/es105_test?sslmode=disable"
export ES105_DISPOSABLE_ONLY=1 ES105_REQUIRE_PG=1 GOWORK=off
go test -mod=readonly -race -count=1 -v -run '^TestESGO01j_(TypedAggregateAppendInCallerOwnedTransaction|FailedReceiptRollsBackEventsAndPendingCanDiscard|CASAndEmptyCommandGuards)$' .
BASH
```

The existing [transaction integration tests](typed_integration_pg_test.go)
exercise actual COMMIT, persisted history, receipt/outbox counts, failed
receipt rollback and CAS/no-op guards. A PASS requires a real PostgreSQL
connection; missing PostgreSQL is not a substitute for that evidence.
The pure-Go labels example below stages events without a database and does
not demonstrate a successful SQL commit:

```sh
go run -mod=readonly ./examples/labels
```

## 5. Run the complete PostgreSQL example

The [runnable PostgreSQL labels example](examples/labels-postgres/README.md)
demonstrates the full caller-owned transaction, receipt/outbox, physical
COMMIT and independent read-only bounded replay. It includes guarded
disposable PostgreSQL 16 setup and race-enabled tests for successful
readback, duplicate-receipt rollback and stale CAS.

The example was introduced in v0.1.1 and is included in v0.8.0. Use the same
versioned checkout from step 1. Its own disposable fixture intentionally applies
0001–0009 only: it demonstrates the original labels transaction, not Inbox.
Fresh application schemas and the separate pgtest fixture use 0001–0010.

Follow the [example's run instructions](examples/labels-postgres/README.md#run-against-a-dedicated-postgresql-16-instance)
from that repository root. The example is synthetic; it does not provide
production authorization, receipt resolution or external-effect delivery.

## 6. Choose the appropriate testing layer

Use [estest](estest/README.md) for aggregate behavior and [handler recipes](estest/HANDLER_TESTING_CONTRACT.md) for projection functions and reactor intent logic. These database-free tests do not simulate commits, checkpoints, claims or provider execution.

For integration tests against a real database, use the [pgtest fixture](estest/pgtest/README.md). In an application test file:

```go
package integration_test

import (
    "context"
    "testing"
    "time"

    "github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func TestDatabase(t *testing.T) {
    pool := pgtest.Open(t)
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := pool.Ping(ctx); err != nil {
        t.Fatal("fixture ping failed")
    }
    // Exercise real Store, Projector or Reactor APIs here.
}
```

Set PG_URL for a dedicated disposable local PostgreSQL 16 database named
es105_test, role es105, and set ES105_DISPOSABLE_ONLY=1 and
ES105_REQUIRE_PG=1. Use the [disposable Docker setup](examples/labels-postgres/README.md#run-against-a-dedicated-postgresql-16-instance)
as the setup/cleanup pattern, replacing the example's Go commands with your
test command in the owned container block. Use a process-wide test timeout.
Missing PG_URL skips only outside the required lane; invalid configuration fails.

Each v0.6.0, v0.7.0 and v0.8.0 pgtest fixture applies all ten embedded migrations to a unique owned schema.
The v0.5.0 fixture applies nine, v0.4.0 eight and v0.3.0 seven; use documentation matching your module version.
The fixture-owned pool allows four connections plus one independent setup/cleanup
connection. Do not close or reconfigure the pool; join workers, end transactions,
close rows and release borrowers. Register bounded application-owned DDL cleanup
after Open. A drain/ownership/cleanup failure retains or requires discarding the
disposable instance, not forced Close or destructive recovery.

## 7. Next steps

To opt into durable timers, first apply [migration 0009](DURABLE_TIMERS_UPGRADE.md). See the [Durable Timers contract](DURABLE_TIMERS.md) for caller-owned scheduling, application-owned ticks, exact-generation claim and final completion fence. CompleteWithinTx must be the last mutation before immediate physical COMMIT; roll back the whole transaction on every error, even a healthy SQL transaction. Resolve uncertain commits through the original authorized receipt and exact generation; never repair or substitute it. No timer scheduling during replay or external I/O before commit.

To opt into integration events, see the [API contract](API.md#integration-events-opt-in) and [0008 upgrade/rollback guide](INTEGRATION_EVENTS_UPGRADE.md). Keep the existing caller-owned authorization, command fence, receipt and transaction. Roll back the entire transaction on any error, acknowledge only after physical COMMIT, and recover original committed messages rather than remapping after an uncertain outcome. Integration intents are not transport delivery.

For long-running processes see [Process Manager State](PROCESS_MANAGER_STATE.md) and the [reservation example](examples/process-manager/README.md). The process is an ordinary typed aggregate, not a new process engine. The executable demo stages events; its actual transaction recipe is exercised by real PG tests.

For incoming messages apply [0010](DURABLE_INBOX_UPGRADE.md) and follow [Durable Inbox](DURABLE_INBOX.md). Authorize in a bounded caller-owned READ COMMITTED transaction; claim the exact key/fingerprint before effects; on a match skip the handler and return the original receipt. On a new claim stage existing Store/CAS/receipt/outbox/timer and caller SQL, then complete the Inbox outcome; preserve any final timer/reactor completion fence immediately before physical COMMIT. Roll back on every error even if SQL remains healthy. Acknowledge only after confirmed durability. For unknown COMMIT discard provisional state and reconcile with fresh authorization on the authoritative primary; an absent receipt while in flight is not rollback proof. Retry the same claim before effects. No automatic purge or external exactly-once.

For compensation, see [Saga / Compensation](SAGA_COMPENSATION.md) and the [fulfillment example](examples/saga-compensation/README.md). From the version-matched source, `go run ./examples/saga-compensation` runs a pure demonstration. The recipe retains unresolved effects, compensates in reverse dependency order, bounds retries and requires verified intervention evidence. It uses the existing APIs; no new schema or orchestration engine. A receipt-absent timer recovery without its original expected version fails closed.

See [API and integration contract](API.md), [limitations](LIMITATIONS.md), and the synthetic example in [examples/labels](examples/labels).

## Optional operational observability (v0.8.0)

After verified v0.8.0 publication, import `github.com/stovecad/go-event-sourcing/observe` if needed. Start at the selected logical invocation, capture the typed existing result, and emit only after the outer physical transaction and lease-sensitive path end. The application owns outcome classification, the bounded sink and authorization. See the [guide](observe/README.md), [compiled example](observe/example_test.go) and [benchmark results](RELEASE_NOTES_v0.8.0.md). No automatic exporter or instrumentation; existing calls work unchanged.
