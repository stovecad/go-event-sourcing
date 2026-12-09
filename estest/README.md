# estest — application testing

## Aggregate command tests

Pure Go test helpers over the library's actual public aggregate API. No new
dependencies, database, service or network access at test runtime. Use a
fresh factory that registers the domain's real codecs, reducers and deep
clone policy before replay. See the runnable [external-package example and
tests](aggregate_test.go).

```go
// Inside a test using the domain's real newRoot, add, codec and key:
old, err := codec.Encode(Added{Label: "red"})
if err != nil { t.Fatal(err) }
next, err := codec.Encode(Added{Label: "blue"})
if err != nil { t.Fatal(err) }

s, err := estest.Given(newRoot, estest.History(key, old)...)
if err != nil { t.Fatal(err) }
r, err := s.When(func(root *es.AggregateRoot[State]) error {
    return add(root, "blue")
})
if err != nil { t.Fatal(err) }
r.Then(t, estest.Expect[State]{
    Events: []es.Event{next},
    GivenState: State{Labels: []string{"red"}},
    State: State{Labels: []string{"red", "blue"}},
    Version: 1,
})
```

`History` creates synthetic envelopes with versions 1..N and copied JSON;
it does not fabricate event/commit IDs, timestamps or actor metadata.
Supply explicit envelopes instead to test wrong keys, gaps, duplicates,
out-of-order or unsupported history. `GivenUpcast` uses the core's
explicit upcaster chain with the factory's exact registry. It never
rewrites historical input or upcasts new pending events automatically.

Given returns setup/replay errors; When returns harness errors separately
from the command's original error. Then requires all dimensions to match.
Use `Expect.Err` for nil or errors.Is matching; for typed wrapped errors use
`errors.As(r.CommandError(), &target)` and ordinary Go assertions. Capture
extra command return values in the typed caller closure. A command error
does not trigger automatic discard: if the first Record succeeded and the
second failed, assert the first pending event and resulting working state.

Version is the historical stream version, not the count including pending.
GivenState is the snapshot taken immediately after replay; State is the
working state after When. Neither is evidence of physical persistence.
Event count, order, type and schema must match exactly; valid JSON payloads
are compared after compacting whitespace, without reordering keys or
rounding numbers. This is not JSONB semantic equality. State uses
reflect.DeepEqual (nil and empty differ; functions, NaN and identity-sensitive
types have the normal DeepEqual limitations). Diagnostics omit raw payloads,
states and command error strings.

One scenario, one When attempt, even if the command fails or panics.
Copies share consumption state; never reuse or concurrently access the
same scenario. Independent fresh scenarios may run in parallel. A trusted
factory must return a fresh configured root with a correct deep clone;
the toolkit cannot prove arbitrary domain cloning or sandbox a command
that retains a root. The result snapshots do not alias a correctly cloned
root. Treat original error objects as immutable. Do not use replay, discard,
acknowledgment, SQL or external effects in When.

Run targeted tests (including the executable Go Example and negative
assertion subprocesses), from the module root:

```sh
env -u PG_URL -u ES105_DISPOSABLE_ONLY -u ES105_REQUIRE_PG go test -mod=readonly -race -count=1 -v ./estest
```

This tests domain behavior only. Real CAS, physical COMMIT, durable
receipts/outbox, authorization, bounded SQL replay and external effects
require the existing real PostgreSQL integration paths; estest does not
simulate any of them.

## Projection and reactor handler tests

The [handler recipes](HANDLER_TESTING_CONTRACT.md) and [runnable external-package tests](handler_recipes_test.go) show how to exercise the same application-owned projection function and reactor handler with synthetic inputs and an injected intent port. No new helper API is needed. The example SQL adapter is compile-checked only and single-generation; the intent fake does not execute providers or simulate a claim.

## Real PostgreSQL integration tests

Use [pgtest.Open(t)](pgtest/README.md) with the real Store, Projector and Reactor APIs when a test needs durable database evidence. Introduced in published v0.3.0 (seven migrations); the published v0.4.0 fixture applies eight and the published v0.5.0 fixture applies nine and the v0.6.0, v0.7.0 and v0.8.0 fixtures apply ten. Use the documentation matching your installed module. A dedicated disposable local PG16 instance is mandatory; the fixture owns its pool and schema. See the fixture's lifecycle, connection budget and fail-closed cleanup rules before use. Pure tests and real-PG tests are complementary, not interchangeable.
