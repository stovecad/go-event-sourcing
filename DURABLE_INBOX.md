# Durable Inbox (ES-PM-01C)

Inbox is a caller-owned transaction primitive, not a transport, worker or
workflow engine. The Store still owns persistence only. Command Receipt keeps
its existing aggregate/command identity and API. Inbox adds one relation for
incoming-message identity; migration 0010 must be installed by the caller. Introduced in v0.6.0; see [migration 0010 upgrade and rollback](DURABLE_INBOX_UPGRADE.md).

## Identity and authorization

Use trusted physical PostgreSQL namespace and OrganizationID, Consumer, Source
and MessageID (each 1..128 UTF-8 bytes, no NUL). Consumer is a stable logical
handler lineage, Source is a canonical producer lineage, and MessageID is
delivery-independent (e.g. unambiguously encode source event ID and ordinal).
Do not alias, rename or recycle identities on retry. Authorize every attempt,
including duplicates and recovery. Receipts are not credentials.

The application computes InboxFingerprint{Version, Digest}, where Version
is positive int32 and Digest is a nonzero SHA-256 digest of its unambiguous,
domain-separated, versioned canonical semantic input (kind/schema/payload
and all effect-relevant routing/authority input; exclude delivery attempts
and tracing). Version and digest must match exactly. This library does not
canonicalize arbitrary application data or provide collision-free hashes.
Outcome is opaque valid UTF-8 JSON (1..65536 bytes), preserved byte-for-byte
including whitespace; application validates its semantic schema.

## Transaction recipe

Use a bounded context with deadline, READ COMMITTED, finite server lock,
statement and idle-in-transaction timeouts, trusted fixed schema/search_path
(no temporary shadowing or untrusted CREATE), same primary for all effects.
Use one incoming key per physical transaction; no savepoints, nested processing,
direct inbox DML, trigger changes or namespace changes. The library cannot
preempt arbitrary application work.

1. Reauthorize and acquire authority locks.
2. Store.ClaimInboxWithinTx(ctx, tx, key, fingerprint) returns exactly one
   non-nil claim or original receipt. A receipt means skip the handler.
   ErrInboxConflict means fingerprint mismatch; ErrInboxInconsistent means
   missing-after-conflict, incomplete/corrupt receipt or unavailable completion.
   ErrInvalidEvent denotes invalid input/isolation/deadline. Context/SQL errors
   propagate. Roll back the entire transaction on EVERY error, even if SQL
   remains healthy; never retry a deadlocked transaction in place.
3. For a new claim, acquire existing canonical process/stream locks in their
   established order. Use Store CAS/appends/integration/outbox, command Receipt,
   timers and caller SQL within that same transaction; do not perform external
   I/O. Stage the original application result with claim.CompleteWithinTx.
4. If an existing timer/reactor final completion fence is required, it remains
   the last mutation immediately before physical COMMIT. Otherwise commit
   immediately after Complete. Only after confirmed durable COMMIT accept
   staged aggregate envelopes and acknowledge delivery. The duplicate path
   also commits its authorized read transaction before reporting/ACK.

The composite primary key arbitrates before effects. INSERT ON CONFLICT DO
NOTHING RETURNING followed by a separate READ COMMITTED SELECT sees the
resolved winner. A rollback allows the contender to claim; a commit yields
the original receipt or mismatch. Completed rows are retained and immutable
through this API. The deferred constraint trigger rejects accidental COMMIT
of an unfinished claim with SQLSTATE 23514 (also if forced early).
It does not attest business success; the caller must roll back all effects
on every error, including after Complete. Claims are private transaction-bound
handles, not transferable, concurrently usable or reusable after resolution.

## Unknown COMMIT

Discard provisional claim/root/envelopes on an uncertain COMMIT. No ACK.
Reauthorize in a fresh bounded READ COMMITTED transaction on the same
authoritative writable primary/namespace. Store.ReadInboxWithinTx returns
the original matching receipt or nil if not visible at that statement.
Absence is NOT proof of rollback while the original transaction is in flight.
Retry only the exact key/fingerprint via Claim before effects, allowing the
unique key to arbitrate. Never re-ACK a discarded tentative root or repeat
external I/O. Mismatch/corruption fails closed. No external exactly-once
guarantee; durability depends on PostgreSQL commit/replication configuration.

## Migration, retention and rollback

All previous nine migrations remain byte-identical. Install 0010 atomically
after 0009, with a trusted UTF8 schema and migration role. No backfill. Keep
all inbox identity/outcome rows initially: growth is unbounded in row count,
bounded per row. No TTL, purge, lease, heartbeat, takeover, retry worker or
redrive API. Restore Inbox and effects consistently; divergent restores or
namespace aliases must not silently replay previously consumed messages.
Changing consumer semantics requires an explicit operator policy, not a retry.

Rolling back application code can leave the additive relation intact; do
not consume incoming messages via old non-idempotent code. Reverse DDL is
safe only after quiescing all Inbox writers/deliveries and proving the table
empty/never used, or a separately accepted recovery plan preserving identities
and effects. Under one transaction: LOCK TABLE es_inbox_receipts IN ACCESS
EXCLUSIVE MODE; prove no rows, otherwise abort; DROP TABLE es_inbox_receipts
RESTRICT; DROP FUNCTION es_inbox_require_complete() RESTRICT. No CASCADE or
automatic deletion. The caller owns deployment and migration records.

## Qualification

Existing guarded pgtest PG16 and ordinary race CI cover actual unique waits,
rollback/commit arbitration, exact byte results, pending-commit rejection,
healthy SQL rollback, isolation and upgrade. Physical COMMIT followed by a
synthetic lost acknowledgement is not a simulated network failure.
Actual wire-protocol lost COMMIT reply: NOT_RUN; no new fault-proxy or network
infrastructure is introduced in this slice.
