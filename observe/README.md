# Operational observability (opt-in)

The `observe` subpackage is an optional, standard-library-only value and recorder contract. It does not instrument existing calls automatically, modify the Store/Projector/Reactor/TimerWorker, own transactions, start a worker, read a database, export metrics or require an SDK. Applications select a logical invocation and compose existing API results. See the [accepted contract](https://github.com/stovecad/go-event-sourcing/issues/45#issuecomment-7553418307) and [numeric-shape addendum](https://github.com/stovecad/go-event-sourcing/issues/45#issuecomment-7554773101). This guide describes v0.8.0; use that pin only after verified publication. The published v0.7.0 module does not contain it. See the [release notes and benchmark limits](../RELEASE_NOTES_v0.8.0.md) and [compiled recorder example](example_test.go).

## API and placement

`NewRecorder(func(Observation)) Recorder` takes a trusted, concurrency-safe, bounded in-memory sink. The zero value or `NewRecorder(nil)` is disabled: `Enabled()` false, `Start()` zero, `Capture(...)` zero, `Emit(...)` no-op. Disabled recorder methods do not read a clock or invoke the sink; caller argument evaluation is separate. Guard expensive result extraction with `Enabled()` if necessary. There is no global recorder or runtime registration.

`Start() Stamp` takes an opaque monotonic start instant. `Capture(stamp, Operation, Outcome, Deltas) Observation` validates the whole value and freezes elapsed time at the selected operation's return; it never calls the sink. `Observation.Values()` returns copies of the fixed operation/outcome, `time.Duration` and ten numeric deltas. `Emit(observation)` invokes the sink synchronously once for a valid captured value. The zero observation is invalid, unknown enum `String()` returns empty, and invalid shape is dropped whole (no partial count, clamp or relabel). Stamps and observations are process-local; no timestamp, raw error, arbitrary attribute, context, tx, envelope or payload is sent. The application pairs and publishes each selected invocation once; there is no automatic deduplication or exactly-once delivery of telemetry.

**Capture and Emit are separate.** Capture is safe to call in a caller-owned transaction or active lease because it only checks primitives and reads the monotonic clock. Emit MUST be outside the entire enclosing physical transaction (including after discard of a handle with unknown outcome), and outside the lease-sensitive path. For timer claims/renewals, hold fixed local samples until the enclosing firing settles or the lease is no longer active; do not run a sink between claim and handler/final ACK. For a library-owned projector/worker invocation, capture at the outer return; emit only if no caller transaction or active lease encloses it. Use a few fixed local slots, choose an outer boundary or drop diagnostics rather than build an unbounded buffer. Do not measure the wait for publication as operation duration. Never use a sink in `BeforeCheckpoint`, a handler or a mapper.

For example, in an application's existing authorized command transaction (fragment; **the application still owns serialization, authorization, receipt insertion and every error/rollback path**):

```go
rec := observe.NewRecorder(sink)
start := rec.Start()
stored, err := store.AppendWithinTx(ctx, tx, key, expected, meta, events)
out, deltas := observe.OutcomeError, observe.Deltas{}
if err == nil {
    out = observe.OutcomeStaged
    deltas.EventsStaged = int64(len(stored))
} else if errors.Is(err, es.ErrVersionConflict) { // existing trusted classification
    out = observe.OutcomeConflict
}
appendSample := rec.Capture(start, observe.OpAppend, out, deltas)
// Continue existing command logic (including receipt in this same tx),
// or roll back on ANY error. Never emit here or let telemetry decide.
```

At the existing **outer physical** commit/rollback branch, take a separate `Start()` immediately before `Commit` or `Rollback`. On return choose `OutcomeCommitted` only when trusted physical Commit acknowledged success, `OutcomeRolledBack` only when rollback is known (including a trusted physical `pgx.ErrTxCommitRollback`), otherwise `OutcomeUnknown` for an ambiguous finish. Capture `OpTxFinish` with empty deltas. After the outer transaction is resolved or the uncertain handle discarded, and any enclosing lease-sensitive scope has ended, emit `appendSample` and the finish sample. The former remains `staged` even after rollback/unknown. A savepoint `Commit` is a release, not a physical COMMIT. `AcceptCommitted`, receipt visibility, cancellation and generic errors are not independent evidence of physical commit or rollback. Never infer rollback from an attempted cleanup after ambiguous COMMIT. A fresh, authorized primary reconciliation uses `OpTxReconcile` (`found`, `not_visible`, `conflict`, `error`) separately; do not emit the same finish or count the same staged events again. Absence is not rollback proof. See the real PG composition tests in [estest/pgtest](../estest/pgtest/observability_pg_test.go) for explicit outer commit/rollback, savepoint and synthetic lost-ACK examples. No actual wire-loss claim is made.

For `Reactor.TickOnce`, inspect `err` first. If nonnil, choose `lease_lost` only on the trusted lease-lost classification, otherwise `error`. Preserve `Seed.Scanned`, `Seed.Inserted`, and `Claimed` (0/1) from the returned acknowledged prefix. If nil, choose `acknowledged` for `Delivered`, `retry_scheduled` for `RetryScheduled`, `dead_lettered` for `DeadLettered`, `quarantined` for `SchemaQuarantined`, or `no_due` when the tick selected no due delivery. Set `ReactorClaims` from `Claimed` for every outcome. A tick can report `dead_lettered` with zero claims when it commits the move of a pending retry that already exhausted `MaxAttempts`. In this case it consumes no new attempt and runs no handler. Continue draining due deliveries when any of `Claimed`, `DeadLettered`, or `SchemaQuarantined` is true. Backlog and committed seeding can coexist with `no_due`.

`acknowledged` reports a local fenced DB acknowledgment. Provider effects have their own idempotency contract. A failed finish can hide the handler outcome, and a failed or ambiguous claim commit returns no confirmed progress. Treat a `TimerClaim.Fail` false with an error as an error outcome. `caught_up` refers only to the returned statement observation.

## Exact closed signal schema

Operation and Outcome are `uint8` enums, zero invalid, with stable values in contract order. Only the 87 legal pairs below are accepted. Delta field names denote the permitted nonzero fields (all others must be zero); all nonnegative signed 64-bit values. The same returned result must not be counted in nested layers: append vs integration append; stream/replay vs restore; projection page vs sweep/catch-up/shadow; InboxRead vs the same reconciliation. Report once at the chosen logical boundary. The caller owns classification of existing trusted error sentinels; unknown or hidden phase is generic error (never pass raw errors to observe).

| Operation | Outcomes | Numeric deltas and boundary |
|---|---|---|
| append | staged/conflict/error | EventsStaged on staged: >=1, no artificial cap |
| integration_append | staged/conflict/error | EventsStaged 1..256, IntegrationIntentsStaged 0..min(256,64*source) on full outer success |
| receipt_insert | staged/error | none |
| stream_read | ok/error | EventsRead on ok, no artificial cap |
| replay_page | complete/more/error | ReplayEvents <=256 and ReplayPayloadBytes on successful page; more requires positive count, empty implies zero bytes, nonempty bytes >= events; no new byte upper limit |
| snapshot_save | staged/conflict/error | none |
| snapshot_restore | snapshot_used/snapshot_fallback/error | ReplayEvents, SnapshotRejected <=15 used / <=16 fallback on success |
| projection_page | committed/error | ProjectionEvents <=256 on acknowledged commit |
| projection_sweep | ok/error | ProjectionEvents <=16384 including acknowledged error prefix |
| projection_catchup | caught_up/budget_exhausted/error | ProjectionEvents <=1048576 including acknowledged error prefix |
| shadow_replay | caught_up/budget_exhausted/error | ProjectionEvents <=16777216 including acknowledged error prefix |
| reactor_tick | acknowledged/retry_scheduled/dead_lettered/quarantined/no_due/lease_lost/error | ReactorSeedScanned <=2048, ReactorSeedInserted <=64 and <=scanned. ReactorClaims is 1 for acknowledged/retry_scheduled, 0 for quarantined/no_due, and 0 or 1 for dead_lettered/error/lease_lost. Retain the acknowledged prefix. |
| reactor_redrive | staged/not_eligible/error | none |
| reactor_resume | staged/not_eligible/error | none |
| timer_schedule | staged/conflict/error | none |
| timer_cancel | staged/conflict/error | none |
| timer_reschedule | staged/conflict/error | none |
| timer_redrive | staged/conflict/error | none |
| timer_claim | claimed/no_due/lease_lost/error | none |
| timer_complete | staged/lease_lost/error | none |
| timer_renew | committed/lease_lost/error | none |
| timer_fail | retry_scheduled/dead_lettered/lease_lost/error | none |
| inbox_claim | staged/duplicate/conflict/inconsistent/error | none |
| inbox_read | found/not_visible/conflict/inconsistent/error | none |
| inbox_complete | staged/error | none |
| tx_finish | committed/rolled_back/unknown | none; outer physical boundary only |
| tx_reconcile | found/not_visible/conflict/error | none; separately authorized fresh read |

These bounds follow existing returned results and necessary relationships, not additional business constraints or proof of the caller's report. Errors have zero deltas except the acknowledged projection sweep/catch-up/shadow and reactor tick prefix. Snapshot error does not expose partial reject counts. Do not scan payloads or issue extra SQL to infer additional numbers. Unknown outcome is explicit for actual physical boundary, not a fabricated classification for internal hidden phases. Operator lag, expiration sweep counts, handler subphases on failed finish, per-lease timing and live tracing are deliberately not inferred by this slice.

## Metrics, privacy and lifecycle

Adapter mapping (application-owned): `es_operations_total{operation,outcome}` counts each accepted observation once; `es_operation_duration_seconds{operation,outcome}` observes that invocation's elapsed seconds. Add positive allowed deltas once to ten unlabelled counters: `es_events_staged_total`, `es_integration_intents_staged_total`, `es_events_read_total`, `es_replay_events_applied_total`, `es_replay_payload_bytes_total`, `es_snapshot_candidates_rejected_total`, `es_projection_events_applied_total`, `es_reactor_seed_scanned_total`, `es_reactor_seed_inserted_total`, `es_reactor_claims_total`. Zero is zero increment. Counters are observed work, not unique event identities or a committed event ledger. Classic histogram with B finite boundaries: at most `87*(B+4)+10` series (1228 if B=10), excluding exporter/runtime metadata and optional created series. B=10 is an illustration, not a required bucket choice. Prebind legal pairs, not arbitrary or Cartesian-product labels. Numeric representation/precision, buckets, registry, sampling, provider, exporter and shutdown are owned by the application. OpenTelemetry or Prometheus can be used by the application; no adapter dependency, server, global registration or exporter is installed by this package. Avoid dual export counting and exemplars/baggage by default. Live spans must be explicitly started by the application; post-return duration is not a live parent span.

Never add org/tenant, actor, aggregate/event/command/receipt/trace ID, type/name, schema/version/generation, payload, fingerprint or hash of identity, SQL/args/DSN, raw error/panic text or exact timestamp as default labels or trace attributes. No event ID subtraction, fleet lag gauge, hidden poll or privileged operator query. The caller passes its original context to the domain API unchanged; a cancellation can be measured afterward as error and known prefix. Do not let telemetry skip/retry/acknowledge work.

Emit contains ordinary sink panics, without logging/retry or changing the original return result. It cannot preempt an arbitrary sink hang, Goexit or side effects. The sink must be bounded, nonblocking, concurrency-safe, trusted, in-memory, and never drive business decisions or reenter the business path. If strict latency is required use a controlled bounded sink or disable it. No context is retained, no background goroutine, unbounded queue, exporter or DB/network I/O is supplied. Approximate local diagnostics can be dropped on crashes, saturation or caller misuse. They are not audit, transaction authority, proof of durable/external delivery or retry permission.

## Qualification

The normal CI includes pure enum/shape/boundary/privacy/copy/panic/concurrency tests and targeted real PG16/race composition. Benchmarks compare the same business work in Baseline (no instrumentation), Disabled and Enabled (bounded in-memory sink), with identical fixtures, fixed event/page workloads, no growing committed append history, and a separately named no-due reactor tick (not handler throughput). See `scripts/qualify.sh` for the bounded non-race invocation. Record actual repeated ns/op, B/op, allocs/op and differences; no performance threshold is asserted in advance. The PG tests/benchmarks must use the existing guarded disposable fixture, never a shared/production database.
