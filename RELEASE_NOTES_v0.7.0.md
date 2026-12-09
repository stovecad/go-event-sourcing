# Go Event Sourcing v0.7.0 — Saga / Compensation

Long-running business operations can partially succeed before a cancellation,
timeout or rejection arrives. This release shows how to preserve those
obligations and compensate safely using the library you already have.

Use the v0.7.0 pin only after its tag, GitHub Release and public Go module
have been verified. Until then, use the published
[v0.6.0 documentation](https://github.com/stovecad/go-event-sourcing/tree/v0.6.0).

## What's new

- **A practical fulfillment Saga:** reserve stock, then carrier capacity.
  Finalize only after both succeed. If the process aborts, compensate in
  reverse dependency order: carrier before stock. The process is an ordinary
  typed event-sourced aggregate, not a separate orchestration engine.
- **Durable compensation obligations:** preserve both confirmed reservations
  and possible external effects, including late replies after cancellation or
  a deadline. A timeout is not proof that an external reservation failed.
  Unresolved work blocks lower-priority compensation.
- **Bounded retries and explicit intervention:** use stable logical release
  identities and exact reservation references across up to three semantic
  dispatch attempts. Keep failed or ambiguous obligations until verified
  evidence resolves them. Intervention is not successful compensation.
- **Atomic local progress and exact recovery:** compose Store/CAS, command
  receipts, Durable Inbox, integration-event intents/Outbox and Durable Timers
  in one authorized caller-owned transaction. Replay never redispatches or
  schedules effects. A recovered timer command without a receipt must carry
  its original expected version; if unavailable, fail closed. A matching
  existing receipt returns the original historical outcome, and a genuinely
  new eligible firing may observe the current version under the saga fence.

## Compatibility and upgrade

**No new migration, public library API, dependency or runtime change.**
All ten existing SQL migration files are byte-identical to v0.6.0.
Go 1.25.0 remains the minimum; PostgreSQL 16 is the tested database
baseline. Dependency pins remain unchanged.

- From v0.6.0: verify the ten recorded migrations; no new DDL or backfill
  is required. Fresh installations still apply 0001–0010 in order using
  the application's own migration runner.
- From earlier releases: follow the sequential
  [reactor](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/REACTOR_SEED_UPGRADE.md),
  [integration events](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/INTEGRATION_EVENTS_UPGRADE.md),
  [timers](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/DURABLE_TIMERS_UPGRADE.md)
  and [Inbox](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/DURABLE_INBOX_UPGRADE.md)
  upgrade guides as applicable. Do not reapply migrations already recorded.
- Rollback: fence affected writers and consumers, reconcile in-flight commands
  and external effects, and retain all saga events, identities, receipts,
  timers and compensation obligations. A binary downgrade does not undo
  business actions. Do not delete or recreate durable identities or resume
  older application code that cannot honor outstanding obligations. Restore
  the local history consistently and reconcile external effects before writes.

## Reliability and limits

The accepted implementation in [PR #42](https://github.com/stovecad/go-event-sourcing/pull/42)
passed mandatory real PostgreSQL 16/race qualification, including all twelve
domain and database vectors, competing transitions, exact scoped inventories,
full transaction rollback, restart, final timer fences and original-version
timer recovery. The pinned v0.3.0 and v0.4.0 compatibility probes and locked
standalone consumer passed. See the
[implementation CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48266100611).
Physical COMMIT followed by synthetic lost acknowledgement was exercised;
actual wire-protocol loss and live providers were NOT_RUN. These tests do not
certify all workloads or a production deployment.

Applications own provider authentication, durable idempotency and evidence.
Definitive no-effect must be irrevocable; release success must identify the
exact reservation. Compensation is a new business action, not erasure of
history. No generic Saga engine, broker, autonomous worker, distributed
transaction, external exactly-once or autonomous liveness guarantee is added.

## Install

After verified publication, in your application module:

```sh
go get github.com/stovecad/go-event-sourcing@v0.7.0
```

Read the version-matched
[Quickstart](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/QUICKSTART.md),
[Saga / Compensation recipe](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/SAGA_COMPENSATION.md),
[fulfillment example](https://github.com/stovecad/go-event-sourcing/tree/v0.7.0/examples/saga-compensation)
and [limitations](https://github.com/stovecad/go-event-sourcing/blob/v0.7.0/LIMITATIONS.md).

The example's pure demo can be run from the tagged source with
`go run ./examples/saga-compensation`. It does not connect to a database
or call real providers.

[Compare v0.6.0 to v0.7.0](https://github.com/stovecad/go-event-sourcing/compare/v0.6.0...v0.7.0)
once the tag is published.
