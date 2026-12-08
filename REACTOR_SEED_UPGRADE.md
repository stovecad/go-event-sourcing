# Reactor finite-pass migration (0007)

Apply numbered migrations explicitly, in order, using the application's
migration runner; the library does not execute DDL. 0007 adds a nullable
bigint pass_ceiling and a check constraint. Existing cursor positions and
delivery rows are unchanged. No rewrite of earlier migrations.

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
but cannot prevent all old writes within an active range.

**Rollback:** quiesce/drain new seeders first, then transactionally reset
cursor positions and ceilings to 0/NULL (scoped or all affected rows, under
row locks). Keep the additive schema and delivery rows; old workers can
resume with NULL ceilings. Old behavior does not guarantee finite passes.
Before reactivation, repeat the quiescence fence. Never delete delivery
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
