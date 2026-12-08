# API and integration contract

## Public API by responsibility

| Responsibility | Preferred entry point | Boundary |
| --- | --- | --- |
| Configure schemas | NewRegistry, TypedEventCodec.Register, NewUpcasters | Configure/pin before workers; share the same registry |
| Domain commands | NewAggregateRoot, AddPartial, TypedAggregateReducer, Record, PendingEvents | Non-concurrent root; pure domain reducers and deep clone |
| Rehydrate | ReplayAggregatePageBudgetedWithinTx, RestoreAggregateBudgetedWithinTx | Private state until complete; caller owns read transaction |
| Authoritative append | AppendAggregatePendingWithinTx, Store.AppendWithinTx, InsertReceiptWithinTx | Caller owns authorization, CAS, transaction and receipt policy |
| Postcommit | AcceptCommitted, SaveAggregateSnapshotWithinTx | Actual successful physical commit first; snapshot in separate tx |
| Projection | ProjectStreamPage, SweepPendingPage, CatchUpProjectionPages | Explicit scope and bounded policies; domain read model |
| Rebuild | ProjectionReplayController.Run, ProjectionGenerationStore.ActivateWithinTx | Separate generation; explicit guarded activation |
| Effects | Reactor.TickOnce, ReactorDelivery.Renew, ReactorIdempotencyKey | Committed claim, at-least-once; provider/domain deduplication |
| Inspection | QueryEventsPageBudgetedWithinTx, InspectProjectionLagWithinTx, CLI | Trusted scope; application authorization outside ES |

## Command integration contract

Construct a private root from trusted domain configuration. Restore using bounded reads, possibly from a committed snapshot. Complete is an observation of source head, not fresh authorization. Stage domain events. In the final authoritative transaction, verify current grant/fence, command idempotency and expected version; append pending events, required authoritative mutations and receipt together. Roll back on a known failure. Only after physical COMMIT acknowledge the root. An unknown COMMIT outcome or failed postcommit acknowledgment requires discarding the entire local root and resolving the original receipt/history under current authorization, not blindly issuing another append. Snapshot only committed state. Never use projector or snapshot state as an authority substitute.

## Compatibility decisions

Keep the existing package, exported signatures, named error identities and transaction ownership. Do not introduce command bus, repository facade, reflection-based event dispatch, service locator or a competing store. Count-only/full-stream legacy entry points remain documented compatibility paths, not recommended defaults for large histories. The `EventPageBudget` alias is identical to `AggregateReplayBudget`; both names and existing constants remain compatible. New consumers may use the neutral alias. Direct integration requires direct upcasters to share the root registry and performs identity/version preflight before callbacks. Projection progress distinguishes EndOfPass from verified catch-up and reports only committed cursor/pass progress; Reactor claims report claim progress only after physical COMMIT. The canonical budgeted reader suppresses cumulative excess JSON on the SQL side, including rows drained after an error; metadata, PostgreSQL computation, reducer expansion and total process RSS are not covered by a JSON transfer limit. These are intended library behaviors. This is not a production-readiness or full API-parity claim.

The external-package test exercises typed registration, upcast replay, independent state, pending-event isolation and committed snapshot codec through exported APIs only; it does not simulate successful SQL COMMIT. Existing real PG tests validate the actual caller transaction, CAS, receipt, outbox and postcommit path. Updated typed PG integration test explicitly uses READ ONLY for the canonical reader. Standalone verification of the extracted candidate is required.


## Migration distribution

`MigrationSQL(name string) ([]byte, error)` returns exact SQL bytes for the following supported basenames:

- `0001_init.sql`
- `0002_snapshots.sql`
- `0003_projection_generations.sql`
- `0004_reactors.sql`
- `0005_reactor_seed_scan.sql`
- `0006_reactor_inflight_lease_idx.sql`
- `0007_reactor_seed_pass_ceiling.sql` (see [reactor seeding upgrade](REACTOR_SEED_UPGRADE.md))

Unknown names return an error wrapping fs.ErrNotExist. Returned bytes can be modified by the caller without affecting subsequent calls. No migration is executed, no connection is opened, and no migration ledger is maintained by the library. Keep ordered migrations, transaction boundaries and checksums in your application-controlled tooling.

## Operational contracts

- Configure and pin validators/upcasters before readers and workers. Reject unknown event schemas; use deterministic, side-effect-free reducers and deep state clones. Aggregate roots are not concurrent.
- Use bounded replay with private state, explicit total time/event/byte limits and READ ONLY transactions. A completed page is an observed head, not fresh authorization. Release canceled transactions with bounded detached cleanup. Discard private state on failure.
- A receipt-only no-op still needs application-owned fresh grant and expected-version fences; a rejected command emits no domain events. A duplicate command resolves its original receipt under current authorization.
- Projection model and contiguous per-stream checkpoint commit atomically. Rebuild in an inactive generation; explicitly verify parity and activate under the guarded generation lock. EndOfPass is not catch-up. Never emit effects from replay or projection.
- Reactors handle committed deliveries at least once, with fenced claims, renewals, retries and dead-letter/quarantine handling. Preserve stable effect identities across retries. A provider must independently deduplicate; a lease does not prove an external effect did or did not occur.
- Historical query scope, schema, cursor and JSON budget are not authorization. Use trusted resource checks before returning events. An event ID identifies a row, not a safe global commit high-water mark.
- esctl supports history/check/lag/dead with trusted tenant input, a read-only role and bounded metadata pages; structural checks are not domain validation. Do not expose it as an unauthenticated HTTP endpoint.

Prefer additive changes; preserve exported types, aliases, error identities, transaction ownership and documented semantics. Document any correctness/security fix with downstream and real-PG regressions. Do not freeze physical query plans or deployment permissions.

### Append and history-query compatibility notes

- With valid append arguments and a nil Registry, AppendWithinTx returns ErrUnsupportedSchema before SQL. Other invalid arguments may return ErrInvalidEvent. Preserve error identity; changing this sentinel would be a compatibility decision.
- EventQueryFilter accepts at most MaxEventQueryEventTypes (32) entries, including repeats; each name is nonempty and at most 128 bytes. Empty selects all types. The same validation applies to budgeted history queries.
- After physical COMMIT, AcceptCommitted takes the original append-returned envelopes, not JSONB readback. It compares compact bytes, not semantic JSON equality. Resolve uncertain outcomes via durable receipt/history and rehydrate a fresh root; never acknowledge a guessed commit.
