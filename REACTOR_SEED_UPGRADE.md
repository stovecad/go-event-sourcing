# Reactor finite-pass migration (0007) — v0.2.0 upgrade

Apply numbered migrations explicitly, in order, using the application's
migration runner; the library does not execute DDL. 0007 adds a nullable
bigint pass_ceiling and a check constraint. Existing cursor positions and
delivery rows are unchanged. No rewrite of earlier migrations.

For fresh v0.2.0 installations apply 0001–0007 in order. For v0.1.x
installations with 0001–0006 recorded, verify their migration history and
apply 0007 exactly once using `MigrationSQL("0007_reactor_seed_pass_ceiling.sql")`
or the identical numbered SQL file. Do not reapply prior migrations or
edit their recorded checksums. Before deployment, verify the v0.2.0
release is available and qualify the upgrade in a disposable environment.

**Expand / quiesce / activate:** plan an exclusive table-lock window for
ALTER TABLE; use a bounded lock timeout and transactional migration. Apply
0007 before starting the new binary. Old binaries may run on the expanded
schema before activation (all ceilings NULL). Stop and drain **all old seed
workers** for affected tenants/reactors before any new seeder starts; this
is an operator deployment fence, not a mixed-version protocol. Disable
historical seeding if needed while existing due delivery processing continues.
New workers lock the cursor row, restart legacy NULL-ceiling positions from
zero, capture the maximum visible tenant ID via the existing index, and
persist a fixed ceiling with cursor and deliveries in the claim transaction.
Do not run old/new seeders concurrently; the check can reject an old write
but cannot prevent all old writes within an active range. Verify that all
old seeding transactions have ended and cannot restart (including schedulers,
replicas and rollback automation). Activate only after migration COMMIT and
that deployment fence. The DDL lock and worker drain may require downtime;
no zero-downtime upgrade is promised.

**Rollback:** quiesce/drain new seeders first, then transactionally reset
cursor positions and ceilings to 0/NULL (scoped or all affected rows, under
row locks). Keep the additive schema and delivery rows; old workers can
resume with NULL ceilings. Old behavior does not guarantee finite passes.
For example, **only after all affected new seeders are drained and cannot
restart**, an operator may reset all cursor rows in a caller-owned transaction
on the correct schema (use a bounded lock timeout):

```sql
BEGIN;
SET LOCAL lock_timeout = '5s';
UPDATE es_reactor_seed_cursors
SET after_event_id = 0, pass_ceiling = NULL, updated_at = clock_timestamp();
COMMIT;
```

For a scoped downgrade, restrict the update to the complete affected tenant
and reactor set and fence those workers. On lock/transaction failure roll
back and do not resume old workers. Verify committed reset before restarting
old binaries; leave 0007 recorded and do not drop delivery rows. Before
reactivation, repeat the quiescence fence. Never delete delivery
receipts or rewind source sequences. Do not drop the column while new
workers are active. Backup/restore and migration tracking remain application
responsibilities.

The ceiling is a finite scan bound, NOT a commit watermark. Each successful
advancing tick strictly increases the cursor within a fixed finite range;
at exhaustion or reaching the ceiling, reset both values atomically. The
next pass revisits late lower IDs. Conditional eventual discovery assumes
retained source/outbox, fixed subscription identity and continued successful
committed ticks. No time-based guarantee, no claim of handler throughput or
exactly-once effects. Unknown COMMIT outcome: retry from durable state;
delivery identity and cursor/ceiling transaction remain authoritative.
Existing 2048 source / 64 insertion caps and per-source LATERAL probes
remain; these are not hard bounds on disk reads or latency. Initial cursor
creation may wait on another transaction; existing-row locking skips
locked cursors. Poison claim rollback, disabled seeding and worker outage
can prevent progress.
