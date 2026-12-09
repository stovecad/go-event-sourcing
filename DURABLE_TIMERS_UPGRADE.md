# Migration 0009 — Durable Timers Upgrade & Rollback Guide

## 1. Before upgrading

Use a qualified, published checkout or module. Rehearse backup/restore, the migration runner, role grants, trusted schema routing, caller transaction/receipt fencing and worker shutdown in a disposable environment. The library supplies SQL with MigrationSQL; the application owns migration execution and the durable ledger. Plan bounded lock/statement timeouts and possible downtime. No automatic backfill or zero-downtime promise.

Fresh installation: apply 0001–0009 in order. From v0.4.0: verify all eight prior applied migrations, then apply 0009 exactly once. From v0.2.0/v0.3.0: verify the seven recorded migrations, follow [0008](INTEGRATION_EVENTS_UPGRADE.md) to apply 0008 exactly once, then follow this guide to verify all eight and apply 0009 exactly once. From v0.1.x: first follow [0007](REACTOR_SEED_UPGRADE.md) including old-seeder quiescence, then 0008 and 0009. Never edit/replay recorded migrations or reset prior ledger checksums.

Verify the exact release migration bytes using `git hash-object -- migrations/<filename>` from a qualified checkout (Git blob SHA-1, **not** plain file SHA-1). If the application's ledger uses another checksum format, validate that ledger with its own algorithm and independently compare source bytes to these blobs:

| Migration | Git blob SHA-1 |
|---|---|
| 0001_init.sql | a1df3cc913a566203714c8cc3f71082aea314fed |
| 0002_snapshots.sql | cb2d2eaa2cfa4ed95f87e89294b8817f30bfec2f |
| 0003_projection_generations.sql | e8146e112af5ca75a87c8009ab61b9252ed5156a |
| 0004_reactors.sql | 8f3c8e0ef03bea8af2b347ff93069d6ebca5d4cc |
| 0005_reactor_seed_scan.sql | 3245d84a9463e13afb31ad7d48e301988d92164c |
| 0006_reactor_inflight_lease_idx.sql | 7b0c047a233657b079926ae59889e26ff46b99be |
| 0007_reactor_seed_pass_ceiling.sql | a08ce09e4ea2ec335fa0c6d7e73bfa5e19285c72 |
| 0008_integration_events.sql | 05cca4736dae686ae78825370e81b3c19fcd22b8 |
| 0009_durable_timers.sql | abd41887b6131368490da58eaa5ccd0584dc6392 |

## 2. Expand the schema

Keep scheduling disabled. For each intended schema use a trusted migration connection and the existing migration lock and ledger. Verify database, role, schema, search_path (including temporary shadowing) and relation resolution; exclude untrusted CREATE/TEMP privileges. Use correctly quoted trusted schema identifiers, no fallback schema, and bounded deadlines.

Within one caller-owned migration transaction, acquire the migration lock, confirm earlier migration ledger entries and 0009 absence, execute the exact file or bytes returned by `MigrationSQL("0009_durable_timers.sql")`, and verify the catalog. It creates only `es_timers`, primary key (producer_context, org_id, timer_id, generation), partial unique `es_timers_active_idx` for pending/inflight/dead, pending `es_timers_due_idx` and inflight `es_timers_lease_idx`, with column/status/lease/attempt/time constraints. Verify all definitions against the exact migration, not merely relation existence. Record 0009 in the same transaction and commit. On any error roll back; reconcile unknown migration commit against the authoritative ledger and catalog before retrying. Grant the trusted timer application role SELECT/INSERT/UPDATE on the new table; restrict DELETE and DDL. No old row is rewritten and no existing history is converted into timers.

## 3. Activate deliberately

Resolve producer context and organization from trusted configuration/authorization, not request-selected schema or per-attempt identities. Preserve namespace across restart/non-divergent failover only if committed identity history and nonreuse are assured. A divergent writable restore that cannot guarantee identity history/nonreuse needs a distinct producer namespace for new timers; retain existing identities and reconcile outstanding obligations. Reserve the timer command namespace; IDs are not authorization. Schema isolation is not a security boundary against privileged SQL.

Drain/fence old writers for affected commands where timer completeness is required (including jobs, replicas, rollback automation), resolve outstanding transactions, deploy the timer-aware binary and verify routing. The app owns worker ticks and deadlines. Use the same caller transaction for schedule/cancel/reschedule/redrive, authorization, authority/audit writes, events/outbox and receipt. Resolve operation duplicates under the existing serialization fence and return the original operation receipt/ref, not the latest generation. Redrive only dead generations and reconcile conflicting firing receipts first. No replay/rehydrate/snapshot/projector scheduling.

For firing, use the immutable claim command and exact ref/ID. Acquire existing command/stream fence and fresh authorization; check original scoped receipt before execution. A new command requires absence under the fence. Persist exact original target, timer ref, immutable command digest, actor, expected version and result in the existing receipt. Finish with CompleteWithinTx as LAST mutation before immediate physical commit; on ANY error roll back all tentative work even if the transaction is SQL-healthy. The row lock and post-lock database clock sample establish the fence, not the wall-clock time of commit. Cancel/reschedule and completion serialize; a losing stale worker must not commit anything. No external I/O before commit. Acknowledge only after physical commit.

Unknown command commit: discard root and tentative result. Under fresh authorization, the original command fence and exact authoritative generation row lock/read, validate target, reserved ID, immutable command/digest, actor, original expected version and stored receipt outcome. Return only the original stored result if the exact generation is completed and receipt matches. Missing/mismatched receipt on completed, or any firing receipt on active/dead, fails closed for reconciliation. No receipt repair, remapping, alternate receipt or guessed acknowledgment. Definitive rollback permits still-valid claim or eligible same-generation reclaim; never revive cancelled/superseded/completed. Unknown claim commit returns no handle; allow expiry/reclaim. Unknown Renew/Fail requires exact-state observation; Fail only after definitive domain rollback. Database time is authoritative but can move backwards, delaying work/extending apparent lease. Use deadlines; per-call limits are not runtime guarantees.

## 4. Verify activation

Check ledger/catalog, trusted context/org routing, unchanged preexisting history, and representative authorized schedule/receipt atomicity and worker completion with the actual application. Validate recovery and operator workflow in rehearsal. Track due, retry, inflight and dead obligations using trusted scoped reads; never assume worker availability or exactly-once delivery. There is no automatic historical backfill: old binaries and ordinary legacy writers omit scheduling.

## 5. Roll back safely

**Preferred — binary rollback with schema retained.** Disable scheduling and claims; stop/drain/fence all affected timer-aware commands, workers and automation so they cannot resume. Resolve in-flight command/claim outcomes and receipts under existing fences before switching binaries. Revert binaries as required but keep 0009 and its ledger entry, every timer generation, original payload/identity, due/retry state, terminal history and pending/dead obligations. Do not delete rows, rewind generation, remap receipts, reset attempts indiscriminately, or replay history to manufacture missing timers. Old writers omit scheduling; suspend completeness and arrange explicit business handling of overdue or unresolved obligations. Reconcile external delivery/dedup under application policy. Before reactivation reverify namespace, ledger, authority, receipts, obligations and writer fencing.

**Optional reverse DDL — only an empty, never-activated schema.** Emptiness alone does not prove never activated. Establish that no writer/worker has ever activated timers in this schema and no obligations or identities exist; if uncertain, retain the table. Take a verified backup, disable/fence all timer-capable processes and acquire the existing migration lock in the trusted schema. In one caller-owned transaction, with bounded lock and statement timeouts, acquire ACCESS EXCLUSIVE on the exact schema-qualified es_timers; verify count(*)=0 while holding the lock. Abort/rollback if nonempty or activation is uncertain. Only then execute `DROP TABLE <trusted-schema>.es_timers RESTRICT` (no CASCADE) and remove/reverse only the 0009 ledger entry in the same transaction. The runner must use properly quoted schema identifiers and abort on failed checks. COMMIT and reconcile ambiguous outcome from the ledger/catalog; do not restart timer-capable writers. Never reverse 0001–0008 as part of this downgrade. No automatic destructive down migration. A populated or previously activated table must be retained.

For v0.6.0, v0.7.0 and v0.8.0, this guide remains the procedure for 0009. After verifying 0001–0009, follow [0010 Inbox upgrade and rollback](DURABLE_INBOX_UPGRADE.md) before using Inbox. The v0.6.0 process recipe uses existing timer APIs; 0010 is independent and does not change 0009 or its retention obligations.
