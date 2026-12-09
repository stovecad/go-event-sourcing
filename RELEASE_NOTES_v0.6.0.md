# Go Event Sourcing v0.6.0 — Durable Process Management

Build long-running business processes that survive restarts, and safely handle
redelivered messages without a separate workflow service. This release combines
an application-owned Process Manager State recipe with a transactional Durable
Inbox, building on the Durable Timers introduced in v0.5.0.

Release preparation: use the v0.6.0 pin only after its annotated tag, GitHub
Release and public Go module have been verified. Until then, use the published
[v0.5.0 documentation](https://github.com/stovecad/go-event-sourcing/tree/v0.5.0).

## What's new

- **Process Manager State:** model a process as an ordinary typed event-sourced
  aggregate. The reservation example demonstrates start, reschedule, confirm,
  expire and receipt-only observe operations, version checks, retained timer
  generations and original-command recovery. Events, integration intents,
  command receipts and timer operations share the application's transaction.
  There is no separate process-state store or orchestration runtime.
- **Durable Inbox:** claim an incoming message before running its handler.
  A stable organization/consumer/source/message identity and versioned
  fingerprint distinguish redelivery from conflicting content. A matching
  duplicate returns the original byte-exact result, not today's state.
  Different fingerprints or inconsistent stored receipts fail closed.
- **Atomic completion:** stage the Inbox outcome with existing Store operations,
  command receipts, outbox, integration intents, timers and application SQL.
  An unfinished claim cannot be committed through the supported API: a deferred
  database constraint rejects it. The application still owns authorization,
  rollback and physical COMMIT, and must roll back on every error, even if SQL
  remains healthy.
- **Recovery after uncertainty:** on unknown COMMIT discard tentative state,
  reauthorize and reconcile the exact original receipt on the authoritative
  primary. Absence while the original transaction is in flight is not proof
  of rollback. Retry the same identity through claim arbitration before
  effects; acknowledge delivery only after confirmed durability.

## Compatibility and upgrade

The existing APIs, command-receipt semantics, dependency pins and previous
nine migration bytes are preserved. Go 1.25.0 minimum; PostgreSQL 16 is the
tested baseline. Inbox is additive and opt-in; the process example uses
existing public APIs. Migration `0010_inbox_receipts.sql` adds one table
with its primary key and deferred completion trigger/function. There is no
historical backfill. Fresh v0.6.0 application schemas apply 0001–0010 in
order. From v0.5.0 verify the nine recorded migrations and apply 0010 once
before using Inbox. Earlier releases follow the sequential upgrade guides.
The library does not execute DDL or maintain a migration ledger.

Fence relevant writers and consumers before relying on Inbox coverage.
Prefer binary rollback with the new schema and all receipt identities retained;
do not resume non-idempotent consumption using older code. Reverse DDL is
only safe for a quiesced, proven empty, never-activated Inbox under the
documented migration/exclusive locks and atomic ledger update. Retain
populated or previously activated history and restore it consistently with
its effects. See the
[Inbox upgrade and rollback guide](https://github.com/stovecad/go-event-sourcing/blob/v0.6.0/DURABLE_INBOX_UPGRADE.md)
after publication.

## Reliability and limits

Real PostgreSQL 16.16/race qualification exercised competing transactions,
receipt-only no-ops, bounded process replay, atomic rollback, timer completion
fences, exact original outcomes, Inbox uniqueness and corruption rejection
(including a deliberately stored 65,537-byte outcome), and migration upgrade
and safe reverse. The independently pinned v0.3.0 and v0.4.0 compatibility
probes, migration inventory and locked standalone consumer passed. These
probes do not certify every legacy workload. Physical COMMIT followed by
synthetic lost acknowledgement was tested; actual wire-protocol loss of a
COMMIT reply was NOT_RUN. No network-fault, production rollout, performance
or external exactly-once guarantee is claimed. Inbox identities are retained
without automatic purge; row count grows with consumption. There is no
broker, autonomous worker, lease service, Saga engine or compensation
framework in this release.

## Install

After verified publication, in your application module:

```sh
go get github.com/stovecad/go-event-sourcing@v0.6.0
```

Read the version-matched
[Quickstart](https://github.com/stovecad/go-event-sourcing/blob/v0.6.0/QUICKSTART.md),
[Process Manager State](https://github.com/stovecad/go-event-sourcing/blob/v0.6.0/PROCESS_MANAGER_STATE.md),
[reservation example](https://github.com/stovecad/go-event-sourcing/tree/v0.6.0/examples/process-manager),
[Durable Inbox](https://github.com/stovecad/go-event-sourcing/blob/v0.6.0/DURABLE_INBOX.md)
and [limitations](https://github.com/stovecad/go-event-sourcing/blob/v0.6.0/LIMITATIONS.md).
[Compare v0.5.0 to v0.6.0](https://github.com/stovecad/go-event-sourcing/compare/v0.5.0...v0.6.0)
once the tag is published.
