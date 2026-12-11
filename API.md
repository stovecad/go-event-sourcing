# API and integration contract

## Public API by responsibility

| Responsibility | Preferred entry point | Boundary |
| --- | --- | --- |
| Configure schemas | NewRegistry, TypedEventCodec.Register, NewUpcasters | Configure/pin before workers; share the same registry |
| Domain commands | NewAggregateRoot, AddPartial, TypedAggregateReducer, Record, PendingEvents | Non-concurrent root; pure domain reducers and deep clone |
| Rehydrate | ReplayAggregatePageBudgetedWithinTx, RestoreAggregateBudgetedWithinTx | Private state until complete; caller owns read transaction |
| Authoritative append | AppendAggregatePendingWithinTx, Store.AppendWithinTx, InsertReceiptWithinTx | Caller owns authorization, CAS, transaction and receipt policy |
| Command receipt recovery | Store.ReadReceiptWithinTx | Caller owns authorization, the command fence and verification of the original request |
| Incoming messages (opt-in) | Store.ClaimInboxWithinTx, InboxClaim.CompleteWithinTx, Store.ReadInboxWithinTx | Claim before effects; caller-owned bounded READ COMMITTED tx, original receipt, rollback and physical COMMIT |
| Process state (recipe) | Existing typed aggregate, Store, Receipt and Durable Timers APIs | Application-owned process state/fence/authorization; no new process store |
| Postcommit | AcceptCommitted, SaveAggregateSnapshotWithinTx | Actual successful physical commit first; snapshot in separate tx |
| Projection | ProjectStreamPage, SweepPendingPage, CatchUpProjectionPages | Explicit scope and bounded policies; domain read model |
| Rebuild | ProjectionReplayController.Run, ProjectionGenerationStore.ActivateWithinTx | Separate generation; explicit guarded activation |
| Effects | Reactor.TickOnce, ReactorDelivery.Renew, ReactorIdempotencyKey | Committed claim, at-least-once; provider/domain deduplication |
| Inspection | QueryEventsPageBudgetedWithinTx, InspectProjectionLagWithinTx, CLI | Trusted scope; application authorization outside ES |

## Command integration contract

Construct a private root from trusted domain configuration. Restore using bounded reads, possibly from a committed snapshot. Complete is an observation of source head, not fresh authorization. Stage domain events. In the final authoritative transaction, verify current grant/fence, command idempotency and expected version; append pending events, required authoritative mutations and receipt together. Roll back on a known failure. Only after physical COMMIT acknowledge the root. An unknown COMMIT outcome or failed postcommit acknowledgment requires discarding the entire local root and resolving the original receipt/history under current authorization, not blindly issuing another append. Snapshot only committed state. Never use projector or snapshot state as an authority substitute.

### Read the original command receipt

Call `store.ReadReceiptWithinTx(ctx, tx, key, commandID, maxOutcomeBytes)` in an authorized transaction. A positive `maxOutcomeBytes` limits the JSONB text returned by PostgreSQL. The method returns the receipt visible to the current statement, `(nil, nil)` if there is no visible row, or `ErrReceiptOutcomeTooLarge` if the outcome exceeds the limit. As with other JSONB reads, the returned bytes use PostgreSQL's representation. The read works in a read-only transaction and uses the existing receipts table.

For a duplicate command or an uncertain COMMIT, reauthorize in a fresh transaction on the authoritative database. Compare the original actor, digest and expected version before returning the outcome. A read in the original write transaction can see tentative rows. If the original COMMIT is still in doubt, acquire the application's command or stream fence and recheck the receipt before treating absence as grounds for a retry. See the [process manager example](examples/process-manager/transaction.go).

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
- `0008_integration_events.sql` (required for opt-in integration mapping)
- `0009_durable_timers.sql` (required before any valid timer API, including an empty claim; see [upgrade and rollback](DURABLE_TIMERS_UPGRADE.md))
- `0010_inbox_receipts.sql` (required before Inbox operations; see [Inbox upgrade and rollback](DURABLE_INBOX_UPGRADE.md))

Unknown names return an error wrapping fs.ErrNotExist. Returned bytes can be modified by the caller without affecting subsequent calls. No migration is executed, no connection is opened, and no migration ledger is maintained by the library. Keep ordered migrations, transaction boundaries and checksums in your application-controlled tooling.

## Operational contracts

- Configure and pin validators/upcasters before readers and workers. Reject unknown event schemas; use deterministic, side-effect-free reducers and deep state clones. Aggregate roots are not concurrent.
- Use bounded replay with private state, explicit total time/event/byte limits and READ ONLY transactions. A completed page is an observed head, not fresh authorization. Release canceled transactions with bounded detached cleanup. Discard private state on failure.
- A receipt-only no-op still needs application-owned fresh grant and expected-version fences; a rejected command emits no domain events. A duplicate command resolves its original receipt under current authorization.
- Projection model and contiguous per-stream checkpoint commit atomically. Rebuild in an inactive generation; explicitly verify parity and activate under the guarded generation lock. EndOfPass is not catch-up. Never emit effects from replay or projection.
- Reactors handle committed deliveries at least once. Workers validate before starting a lease and check it again before dispatch. Renewal and completion check expiry after acquiring the delivery row lock. A due pending retry exhausted by a lower MaxAttempts reports a committed `DeadLettered` transition with its event ID and prior attempt count, with `Claimed=false`. Drain loops continue on `Claimed || DeadLettered || SchemaQuarantined`, subject to the seed policy. Quarantined deliveries remain parked pending explicit resume. Preserve stable effect identities across retries. Providers must independently deduplicate external effects.
- Historical query scope, schema, cursor and JSON budget are not authorization. Use trusted resource checks before returning events. An event ID identifies a row, not a safe global commit high-water mark.
- `esctl` supports `history`, `check`, `lag`, `dead` and `quarantine` with trusted tenant input, a read-only role and bounded metadata pages. Keep the CLI behind the application's operator authorization.

Prefer additive changes; preserve exported types, aliases, error identities, transaction ownership and documented semantics. Document any correctness/security fix with downstream and real-PG regressions. Do not freeze physical query plans or deployment permissions.

### Diagnose background work

Use `ListReactorSchemaQuarantinesWithinTx` or `esctl -command quarantine -org ORG -reactor NAME -limit 50` to read metadata for deliveries waiting on a schema repair. Use the last event ID as `-after` for the next page. Start again at zero to discover any rows parked behind the cursor. After the repair is deployed, the authorized application can use the event ID with `ResumeReactorSchemaQuarantineWithinTx`.

When a stream page fails during sweep, catch-up or shadow replay, use `errors.As` with `*ProjectionStreamError` to read the failed stream's `Key`. The wrapper preserves the cause text and supports `Unwrap`. Replace direct sentinel equality with `errors.Is(err, sentinel)` and direct assertions on the cause (for example, `*pgconn.PgError`) with `errors.As(err, &target)`. The progress cursor remains at the last stream page whose transaction committed.

### Append and history-query compatibility notes

- With valid append arguments and a nil Registry, AppendWithinTx returns ErrUnsupportedSchema before SQL. Other invalid arguments may return ErrInvalidEvent. Preserve error identity; changing this sentinel would be a compatibility decision.
- AppendWithinTx rejects an event whose stored JSONB text would exceed MaxEventPageEventBytes (8 MiB) with ErrReplayBudgetExceeded. This applies to aggregate and integration appends as well. Roll back the full transaction on this error. Count-only readers remain available for previously committed events over this limit.
- An append groups up to 256 events per statement and inserts their outbox rows in a following statement in the same transaction. Event and outbox statements interleave by chunk. The 16 MiB raw target controls chunk splitting. A single larger raw event can still be processed on its own if the normalized JSONB is within the admission limit. Application-defined statement-level triggers must handle multi-row inserts. A batch that inserts zero event rows for reasons such as row-trigger suppression returns `pgx.ErrNoRows`. Partial inserts and ordinal mismatches return `ErrEventGap`. Roll back the whole caller transaction on any error, including a library error that leaves the SQL transaction usable.
- EventQueryFilter accepts at most MaxEventQueryEventTypes (32) entries, including repeats; each name is nonempty and at most 128 bytes. Empty selects all types. The same validation applies to budgeted history queries.
- After physical COMMIT, AcceptCommitted takes the original append-returned envelopes, not JSONB readback. It compares compact bytes, not semantic JSON equality. Resolve uncertain outcomes via durable receipt/history and rehydrate a fresh root; never acknowledge a guessed commit.
- TypedEventCodec rejects repeated JSON object keys at any depth. If distinct keys in a typed append object compare equal under Go's Unicode case folding, the caller transaction issues one bounded JSONB normalization query for that event. Append returns `ErrInvalidEvent` if the decoded value differs, normalized validation fails, or the input also contains a negative number that can decode as signed zero. Distinct case-sensitive map keys are preserved when their decoded values survive normalization. Byte-sensitive fields such as `json.RawMessage` can differ after normalization. The original envelope is returned on success, and historical reads keep decoding the stored JSONB. Custom codecs, raw validators and reducers must remain invariant to JSONB representation across all paths.

### Snapshot schema changes

A snapshot occupies one immutable slot per stream version. Any later save to that slot returns `ErrSnapshotConflict`, regardless of the state schema version. The save uses INSERT on the snapshot table without adding SELECT or UPDATE requirements. A newer codec may save its representation at an available stream version after successfully restoring committed state.

Before upgrading or rolling back codecs, verify that the target binary can read an existing snapshot or can replay the required history within its budget. A legacy event can exceed the current 8 MiB default even if an earlier binary admitted it. A compatible snapshot covering such an event can allow restore while default fallback replay fails. An earlier build that already replaced the only compatible snapshot requires a trusted recovery path. Preserve authoritative event history.

RestoreAggregateWithinTx reduces its page size when the default cumulative byte budget is exceeded. Explicitly budgeted replay and restore calls continue to reject pages that exceed the chosen budget.

## PostgreSQL bounded contexts in separate schemas

PostgreSQL schema isolation is a deployment contract, not a new Store type or authorization system. Store, receipts, snapshots, history, projections, reactors and operator SQL resolve unqualified relations using the actual connection/transaction search_path. The same Go Store value may be used with distinct trusted schema-bound pools. A transaction passed to a WithinTx method selects its schema; the library cannot detect a valid but unintended schema. Event codec schemas are unrelated to PostgreSQL namespaces.

- Bind one pool to each trusted bounded context before opening connections. Pin a single application schema with no public or other context fallback; configure and verify every physical connection (including reconnects), including actual database, role, current_schema and search_path. Restrict CREATE and TEMP to prevent untrusted relation/function shadowing; ensure pg_catalog resolution is trusted and explicitly place pg_temp after the intended schema if TEMP is permitted. Do not change session search_path/role on pooled connections or within handlers. Do not rely on current_schema alone: a temp relation or other path entry can shadow a relation. Verify relation identity and the intended schema exists before serving traffic. A missing schema/path can otherwise fall through. A dedicated trusted role/pool per context with least privilege, schema USAGE and object grants only for that context is recommended; arbitrary SQL or shared privileged roles are outside the isolation guarantee.
- Resolve identifiers from trusted configuration/allowlists, reject empty, NUL, overlong (PostgreSQL default 63 bytes), system/reserved or unintended names; use pgx.Identifier{schema}.Sanitize() for identifier quoting (not validation), and parameters for values. Do not interpolate untrusted search_path text. The library has no schema-name parameter or automatic schema validation.
- Run the required exact numbered migrations separately in each intended schema in a caller-owned migration transaction with explicit schema selection, verified relation/sequence/FK namespace, and migration ledger/lock scoped by database and context. MigrationSQL returns bytes only; it does not create schemas or acquire a migration lock. No edits to published migrations. Keep untrusted roles out of the migration search_path. Application read-model tables and domain transactions must use the same intended schema as the checkpoints. Caller-owned transaction rollback covers events, receipts, outbox and model/checkpoint writes, not external effects.
- Projector, Reactor.TickOnce, lease renewal, completion and CLI use the supplied pool/connection configuration. Reactor claim, callback and ACK can use different physical connections, so SET LOCAL on one transaction is not sufficient for workers. Do not move a worker or a delivery handle to another context. Use unique stable context-qualified projector names if independent cutover locking is required: the historical v1 advisory key is database-wide and includes projector/org/type, NOT schema. Equal names in two schemas may serialize cutovers, but do not share generation rows. Keep existing names/lock bytes stable during upgrades; changing names on an existing deployment requires a coordinated migration of checkpoints and generation pointers.
- Event IDs and outbox IDs are local to a schema; identical org/stream/command/reactor/event IDs can exist independently. Historical ReactorIdempotencyKey and ReactorDelivery.IdempotencyKey intentionally retain v1 bytes and omit schema/database. A shared external deduplication provider must use a stable context namespace together with the returned key (e.g. separate provider account or atomic composite context/key ledger); do not use the unqualified key globally across contexts. Keep that namespace stable on retries/rename/restore. Do not silently change dedup identity for already-issued effects. Same role grants permit cross-schema SQL; neither schema routing, keys nor leases replace resource authorization.

See [real PostgreSQL schema tests](estest/pgtest/schema_isolation_pg_test.go). These tests establish data isolation under trusted schema routing and explicitly exercise wrong-schema, temporary-shadow, database-wide lock and external-key limitations; they do not establish malicious-role isolation or promise independent performance.

## Integration events (opt-in)

Use `Store.AppendWithIntegrationWithinTx` or `AppendAggregatePendingWithIntegrationWithinTx` with a trusted `IntegrationMapping{ProducerContext: ..., Map: ...}` to persist zero or more independently versioned integration publication intents for each newly appended domain event. The wrapper delegates canonical Append exactly once, preserving one legacy outbox row per event, CAS, original append-returned envelopes and Reactor behavior. Migration 0008 is required even for zero outputs: the wrapper probes the child relation/columns in the same transaction before append. The probe is not a migration checksum or schema security guard; caller grants must allow SELECT as well as INSERT. No historical remapping, transport, dispatch, polling, ACK or delivery guarantee is introduced.

Mapped messages are inserted in one SQL statement in mapping order. Application-defined statement-level triggers on the integration table must handle multi-row inserts.

A mapper is pure, deterministic, bounded and trusted; it receives an independent copy of the newly appended domain envelope. Return ordered messages with independent type, positive int32 version and exact valid UTF-8 JSON bytes; the application owns pinned integration-schema semantic validation. No implicit domain payload exposure, domain Registry reuse or incoming-metadata authorization. Limits: 256 domain events/call, 64 messages/source, 256 messages/call, 64 KiB each, 1 MiB total output bytes, nonempty UTF-8 type/context at most 128 bytes and no NUL. Existing domain payload limits are unchanged; this does not bound arbitrary callback memory/CPU. Caller owns deadlines and the mapper must return promptly.

The identity tuple is (stored ProducerContext, canonical OrganizationID, SourceEventID, zero-based Ordinal), independent of type/version/payload/attempt/lease. Assign a durable globally distinct producer namespace through trusted deployment configuration, not physical schema name/DSN/request/actor. Preserve it across rename/restart/non-divergent failover only if committed identity history and sequence nonreuse are guaranteed. Divergent writable forks or restore behind externally published events require a new namespace for future writes before enablement; preserve existing copied identities and reconcile obligations, never relabel or blindly republish them. There is no global database namespace registry or automatic binding. The external consumer/provider must enforce its own atomic deduplication, including context and destination as appropriate. Legacy v1 ReactorIdempotencyKey remains unchanged.

Authorize and resolve duplicate receipts first under the existing serialized command/fence policy. In one caller-owned transaction, append domain events + legacy outbox + mapped children, required authority writes, and InsertReceiptWithinTx. On ANY error, including a mapper/validation error leaving SQL transaction usable, rollback the ENTIRE transaction. Neither method starts/commits/rolls back a tx or calls AcceptCommitted; success envelopes are tentative. Only after physical COMMIT pass the original domain envelopes to AcceptCommitted. On unknown commit discard the root and resolve original receipt under fresh authorization; no blind retry, no mapper rerun on confirmed commit. A no-pending or receipt-only no-op emits no integration message. Replay, snapshots, projections and existing Reactor never invoke this mapper.

### Authorized receipt recovery

Use the application's existing receipt outcome to retain original commit ID or exact authorized source identities. In a fresh trusted transaction, authorize and look up the original receipt by (org, aggregate type, aggregate ID, command ID), verify actor/digest/original expected version and recover the original commit ID. A missing receipt while original COMMIT is unresolved is not proof of rollback: acquire the existing command/stream fence and recheck the receipt under current authorization before a permitted retry. A concurrent loser rolls back and freshly resolves the winning receipt. Then retrieve the original immutable ordered messages, without remapping, using parameterized SQL for each authorized source scope (multi-stream commands require explicit authorization of every scope):

```sql
SELECT i.producer_context, e.org_id, i.source_event_id,
       i.integration_ordinal, i.event_type, i.event_schema_version, i.payload
FROM es_stored_events e
JOIN es_integration_events i ON i.source_event_id = e.event_id
WHERE e.org_id=$1 AND e.aggregate_type=$2 AND e.aggregate_id=$3
  AND e.command_id=$4 AND e.commit_id=$5
ORDER BY e.event_ordinal, i.integration_ordinal;
```

Use trusted receipt-derived scope, command and original commit parameters (or exact original source identities). For large/multi-append commands the caller bounds its reads by authorized source identity batches; this is not a general polling or receipt API. Zero messages returns empty; old writers intentionally produce no mapped intent. Preserve exact bytea payloads and stored producer context, do not upcast them during recovery or AcceptCommitted with reconstructed JSONB. Incoming integration metadata confers no authority.

### Upgrade and rollback

Follow the [migration 0008 upgrade and rollback checklist](INTEGRATION_EVENTS_UPGRADE.md). Apply additive 0008 per intended schema through the caller's migration ledger/lock before new opt-in use. Original 0001..0007 bytes and legacy outbox/reactor/receipt semantics remain unchanged; old binaries may still use legacy append/read, but omit integration intents. For completeness quiesce/upgrade all relevant writers before enablement; no automatic historical backfill. FK RESTRICT retains source/outbox lineage and child records have no mutable status, automatic deletion or library update/delete API. Restrict UPDATE/DELETE by trusted grants; owner/direct SQL is outside the supported isolation claim. Roll back binaries by disabling mapping and retaining all committed child rows and obligations. A reverse DDL drop is safe only for an empty unactivated table: quiesce writers, take the caller migration lock plus ACCESS EXCLUSIVE on the child table, verify zero rows and DROP TABLE RESTRICT in the same transaction. Refuse nonempty drop; retain/archive by explicit operator policy, never destroy committed messages or rewrite old migrations. No automatic down migration.

## Durable timers (opt-in v0.5.0 API)

See [Durable Timers](DURABLE_TIMERS.md) for the caller-owned transaction, exact generation/lease fence, command receipt recovery and migration 0009 contract. The published v0.4.0 module has eight migrations; published v0.5.0 adds 0009; v0.6.0, v0.7.0 and v0.8.0 preserve its bytes. See the [migration 0009 upgrade and rollback guide](DURABLE_TIMERS_UPGRADE.md).

## Process Manager State (application recipe)

The [Process Manager State](PROCESS_MANAGER_STATE.md) contract and
[reservation example](examples/process-manager/README.md) use existing
public typed aggregate, bounded replay, CAS, command Receipt, integration
intents and timer APIs. One process is an ordinary versioned stream; no
separate state store or runtime. Fresh authority and canonical process fence
precede receipt lookup, stream CAS and timer operations. Duplicate commands
resolve original historical receipts, not latest state; replay does not emit
effects or schedule timers. The example uses 0008/0009; Inbox is a separate
opt-in incoming-message boundary, not the command receipt.

## Durable Inbox (opt-in v0.6.0 API)

```go
type InboxKey struct {
    OrganizationID, Consumer, Source, MessageID string
}
type InboxFingerprint struct {
    Version int
    Digest [32]byte
}
type InboxReceipt struct {
    Key InboxKey
    Fingerprint InboxFingerprint
    Outcome json.RawMessage
}
func (Store) ClaimInboxWithinTx(ctx context.Context, tx pgx.Tx, key InboxKey, fingerprint InboxFingerprint) (*InboxClaim, *InboxReceipt, error)
func (*InboxClaim) CompleteWithinTx(ctx context.Context, outcome json.RawMessage) error
func (Store) ReadInboxWithinTx(ctx context.Context, tx pgx.Tx, key InboxKey, fingerprint InboxFingerprint) (*InboxReceipt, error)
```

Apply [0010](DURABLE_INBOX_UPGRADE.md) first. Trust the physical namespace
and authorized organization/consumer/source/message identity (1–128 UTF-8
bytes each, no NUL). Fingerprint version is positive int32; digest is a
nonzero caller-computed canonical SHA-256. Match exact version and digest.
Outcome is valid UTF-8 JSON, 1–65,536 bytes, preserved byte-for-byte.
Claim returns exactly one non-nil claim or original receipt on success;
a duplicate must skip the handler. The private claim captures the caller's
transaction; Complete stages the outcome once. Read returns nil on absence,
not proof of rollback. ErrInboxConflict means fingerprint mismatch;
ErrInboxInconsistent means corrupt/incomplete/missing-after-collision or
unavailable completion; ErrInvalidEvent means invalid arguments, deadline
or isolation. Context and SQL errors propagate. Errors return no claim/result.

Authorize first; require bounded READ COMMITTED, fixed trusted schema and
finite timeouts. One key per physical transaction, no savepoints/direct
Inbox DML or nested processing. Claim before effects, then use existing
process/stream locks, Store/CAS, command Receipt, outbox/intents/timers and
caller writes in the same tx. Complete Inbox before any existing final
timer/reactor fence; physical COMMIT immediately after the final mutation.
Roll back the entire tx on every error even after Complete or healthy SQL.
The deferred constraint rejects unfinished claim COMMIT, not application
business failure. No hidden COMMIT or callback. Acknowledge only after
confirmed durable COMMIT. Discard provisional state after unknown COMMIT,
reauthorize in a fresh authoritative transaction, reconcile exact original
receipt; absence in flight is not proof of rollback. Retry same key and
fingerprint through Claim before effects. Retain all identities/outcomes;
no automatic purge, lease, worker or external exactly-once. See
[Durable Inbox](DURABLE_INBOX.md) for the full contract.

## Saga / Compensation (application recipe, v0.7.0)

See [Saga / Compensation](SAGA_COMPENSATION.md) for a finite fulfillment
process built on the existing APIs. Persist possible-effect and confirmed
obligations, compensate in reverse dependency order and retain unresolved
work for explicit intervention. Inbox claim precedes the canonical saga
fence; append, mapped intents, timers and original receipts share the
caller-owned transaction. Complete a firing last, then physically COMMIT.
Receipt-present recovery uses the original historical version; receipt-absent
recovery without the original expected version fails closed. No new public
API, scheduler, DDL or dependency; all ten migrations remain unchanged.
Provider durable idempotency and irrevocable no-effect evidence are application
requirements, not external exactly-once or autonomous liveness guarantees.

## Operational observability (opt-in v0.8.0 API)

The optional standard-library-only `observe` package exposes `NewRecorder`, `Enabled`, `Start`, `Capture`, `Emit` and `Observation.Values`. See [the exact typed schema, allowed pairs and placement contract](observe/README.md). Capture existing results with a monotonic stamp; invalid shapes drop whole. Emit only outside the enclosing physical transaction and lease-sensitive path. Caller authorization, physical commit/rollback/unknown classification, bounded samples and separate authorized reconciliation remain mandatory. No automatic instrumentation, exporter, runtime or migration. Observations never authorize retry or establish durable effects. See the [compiled example](observe/example_test.go) and [release notes](RELEASE_NOTES_v0.8.0.md).
