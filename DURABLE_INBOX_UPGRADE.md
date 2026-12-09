# Migration 0010 — Durable Inbox Upgrade & Rollback Guide

This is the opt-in v0.6.0 Inbox migration. It does not modify the previous
nine migrations, the command receipt schema or existing runtime.
Use a qualified published module and your own migration runner. Rehearse
the procedure on a disposable PostgreSQL 16 instance with application roles,
writer fencing, ledger and tested backup/restore process.

## 1. Before upgrading

- Fresh v0.6.0, v0.7.0 or v0.8.0 schema: apply 0001–0010 in order.
- From v0.6.0 or v0.7.0 to v0.8.0 (and from v0.6.0 to v0.7.0): verify all ten recorded migrations; no new migration, DDL or backfill. Retain Inbox identities and all saga obligations; fence writers and consumers and reconcile external effects before resuming after rollback.
- From v0.5.0: verify all nine applied migrations, then apply additive
  0010 exactly once before the Inbox API (including a read of an absent key).
- From v0.4.0: verify eight and follow [0009](DURABLE_TIMERS_UPGRADE.md),
  then 0010. From v0.2.0/v0.3.0: verify seven and follow
  [0008](INTEGRATION_EVENTS_UPGRADE.md), 0009, then 0010. From v0.1.x:
  follow [0007](REACTOR_SEED_UPGRADE.md), including old-seeder quiescence,
  then 0008, 0009, 0010. Never skip/rewrite applied ledger entries.
- Identify every trusted physical UTF-8 schema and logical consumer/source/org
  identity. Fence relevant non-Inbox consumers before claiming coverage.
  Take a verified consistent backup of receipts, events, projections,
  outbox, integration intents, timers and application state.

Verify exact bytes using `git hash-object -- migrations/<filename>` in the
qualified checkout. Values are Git blob SHA-1, not raw file SHA-1;
independently verify the application's ledger using its own algorithm.

| Migration | Exact Git blob SHA-1 |
| --- | --- |
| 0001_init.sql | a1df3cc913a566203714c8cc3f71082aea314fed |
| 0002_snapshots.sql | cb2d2eaa2cfa4ed95f87e89294b8817f30bfec2f |
| 0003_projection_generations.sql | e8146e112af5ca75a87c8009ab61b9252ed5156a |
| 0004_reactors.sql | 8f3c8e0ef03bea8af2b347ff93069d6ebca5d4cc |
| 0005_reactor_seed_scan.sql | 3245d84a9463e13afb31ad7d48e301988d92164c |
| 0006_reactor_inflight_lease_idx.sql | 7b0c047a233657b079926ae59889e26ff46b99be |
| 0007_reactor_seed_pass_ceiling.sql | a08ce09e4ea2ec335fa0c6d7e73bfa5e19285c72 |
| 0008_integration_events.sql | 05cca4736dae686ae78825370e81b3c19fcd22b8 |
| 0009_durable_timers.sql | abd41887b6131368490da58eaa5ccd0584dc6392 |
| 0010_inbox_receipts.sql | a39b64884955cc0e307efe9558ba3a6b2c9c3e23 |

Obtain exact installed bytes with `es.MigrationSQL("0010_inbox_receipts.sql")`.
It returns bytes only; no connection, DDL or ledger changes. No backfill
of previously consumed messages is supplied.

## 2. Expand the schema

For each intended schema, use a trusted migration role, fixed schema/search
path (no untrusted CREATE, temporary shadowing or public fallback), bounded
lock/statement timeouts and the existing migration lock. Inbox and all
atomic effects must use the same physical namespace.

1. In one caller-owned migration transaction verify earlier ledger entries,
   expected namespace and absence of 0010. Refuse inconsistent catalog/ledger
   or partial schema rather than blindly creating objects.
2. Execute exact 0010 bytes. Verify full definitions against the migration:
   table `es_inbox_receipts`; C-collated composite primary key
   (org_id, consumer, source, message_id); key-length, positive fingerprint
   version, nonzero 32-byte fingerprint and outcome byte-length CHECKs;
   bytea outcome (NULL only for provisional claim); schema-local
   `es_inbox_require_complete()` SECURITY INVOKER function with pinned
   pg_catalog search_path and escaped TG_TABLE_SCHEMA; deferred
   `es_inbox_complete_at_commit` AFTER INSERT/UPDATE constraint trigger,
   initially deferred. No secondary index, expiry partition or old-row rewrite.
3. Grant only required SELECT/INSERT/UPDATE on the table and required
   function execution/schema usage; restrict DELETE, TRUNCATE, ALTER, DROP
   and trigger changes. Verify grants with the actual application role.
   This is not a DB-owner security boundary. The trigger checks the current
   final row, rejecting unfinished claims with SQLSTATE 23514, but cannot
   attest business success.
4. Record 0010 in the same transaction, physically COMMIT and verify
   authoritative ledger/catalog. On any error roll back. For uncertain
   migration COMMIT reconcile ledger/catalog on the primary before retry.

## 3. Activate deliberately

Keep delivery paused/fenced until relevant writers use the same trusted
namespace, stable delivery-independent key and semantic fingerprint.
Prior consumption is not inferred from the new empty table: reconcile
pre-upgrade delivery/replay boundaries through application policy. Do not
replay old messages merely to populate Inbox. Stable consumer/source
identity is an application decision, not a credential.

Follow [Durable Inbox](DURABLE_INBOX.md) and [API](API.md#durable-inbox-opt-in-v060-api):
authorize first inside a bounded caller-owned READ COMMITTED transaction;
one incoming identity per physical transaction, claim before process
fences/stream CAS and effects, complete the Inbox result in that transaction.
No savepoints, nested inbox processing, namespace changes or direct Inbox
writes. Roll back the entire transaction on **every** error, even a healthy
SQL transaction or error after Complete. Preserve any existing timer/reactor
final fence immediately before physical COMMIT. Only after confirmed
durability acknowledge the message or accept staged aggregate envelopes.
Never perform external effects in that transaction; use existing outbox
and receiver/provider idempotency.

Matching duplicates return the original bounded byte-exact JSON outcome,
without executing the handler. Mismatch or corrupt/incomplete state fails
closed; never repair by overwriting the original. For unknown COMMIT discard
tentative state, reauthorize and read the exact original key/fingerprint on
the authoritative primary in a fresh bounded transaction. Absence while in
flight is not proof of rollback; retry the exact claim before effects,
allowing unique arbitration. No ACK of an uncertain result.

## 4. Verify activation

On a disposable clone using actual application migration/authority policy,
verify a new delivery, exact duplicate, fingerprint conflict, rollback after
effects, incomplete-claim COMMIT rejection, competing deliveries, restart
and original-outcome recovery. Verify the migration ledger and all existing
data except intended effects. Confirm independent outbox/provider
idempotency and no acknowledgment before durable COMMIT.

Monitor receipt counts/storage, transaction timeouts, conflicts,
inconsistent outcomes and unresolved deliveries. Rows are retained without
automatic expiry/purge. No lease/heartbeat, takeover, cleanup worker or
external exactly-once guarantee. Do not change consumer identity to evade
duplicate detection or silently reuse identity on a divergent restore.
Restore receipts and effects consistently.

## 5. Roll back safely

**Preferred: binary rollback with 0010 retained.** Pause and fence all
affected incoming writers, retries and deliveries; drain or resolve in-flight
transactions under fresh authorization using original key/fingerprint.
Keep 0010, its ledger entry and every receipt identity/fingerprint/outcome,
together with corresponding effects. Revert binaries if needed, but do not
resume consumption through old non-idempotent handlers. Keep affected
deliveries suspended or arrange explicitly reviewed compatible handling.
Before reactivation verify ledger, scope, receipt/effect consistency,
writer fences and outstanding obligations. Do not discard receipt history
or automatically replay past messages.

**Optional reverse DDL: only proven empty, never-activated Inbox.** A zero
row count alone does not prove no prior consumption. If prior activation
or retained identity is uncertain, retain the schema. Verify backup and
quiesce/fence affected writers and consumers. Use the existing migration
lock and one bounded transaction in the exact trusted schema:

```sql
-- Illustrative SQL inside a caller-owned migration transaction.
-- Replace trusted_schema with the safely quoted, verified schema identifier.
LOCK TABLE "trusted_schema".es_inbox_receipts IN ACCESS EXCLUSIVE MODE;
-- Runner must already have proved never activated; otherwise abort.
DO $inbox_guard$
BEGIN
  IF EXISTS (SELECT 1 FROM "trusted_schema".es_inbox_receipts) THEN
    RAISE EXCEPTION 'Inbox retains receipts: reverse refused';
  END IF;
END;
$inbox_guard$;
DROP TABLE "trusted_schema".es_inbox_receipts RESTRICT;
DROP FUNCTION "trusted_schema".es_inbox_require_complete() RESTRICT;
-- Runner MUST reverse only the 0010 ledger entry in this same transaction.
-- Physical COMMIT only after all checks and ledger update succeed.
```

Use schema-qualified identifiers, never interpolate untrusted input. No
CASCADE, TRUNCATE or DELETE to make the check pass. Do not run statements
as independent autocommit commands. Unknown commit requires authoritative
ledger/catalog reconciliation; do not restart Inbox writers until their
schema is verified. Do not reverse 0001–0009 as part of this procedure.
For previously used Inbox any exceptional destructive recovery requires a
separate accepted plan preserving exact retained identity and effects;
it is not this reverse procedure.

## 6. Qualification and limits

The merged Process Manager State recipe passed real PG16/race
[master qualification](https://github.com/stovecad/go-event-sourcing/actions/runs/48232323373).
The accepted Inbox candidate passed [mandatory PG16/race CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48236484190);
the merged [master run](https://github.com/stovecad/go-event-sourcing/actions/runs/48237506529)
passed independent qualification (8 new top-level tests, 13 leaf outcomes,
including the exact 65,537-byte stored corruption probe). Ten migration
hashes, pinned v0.3/v0.4 compatibility probes and locked consumer passed;
not a universal mixed-version or zero-downtime guarantee. Physical COMMIT
followed by synthetic lost acknowledgement passed; actual wire-protocol
loss of COMMIT reply was NOT_RUN. Final release CI/public acquisition
are separate. No production migration was performed.
