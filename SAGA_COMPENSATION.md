# Saga / compensation: an application-owned recipe

This example composes the existing public typed aggregate, Store/CAS, integration-event outbox, command Receipt, [Durable Inbox](DURABLE_INBOX.md) and [Durable Timers](DURABLE_TIMERS.md) APIs. It adds no library API, persistence schema, migration, scheduler, broker or generic Saga engine. The prior [Process Manager State recipe](PROCESS_MANAGER_STATE.md) remains independent.

See [examples/saga-compensation](examples/saga-compensation/README.md) for the executable illustration and real PostgreSQL tests. Compensation is a new business action, not removal or reversal of event history.

## Concrete process and provider protocol

One fulfillment process reserves stock (A), then carrier capacity (B). A successful local `Finalize` commits the business decision only after both reservations are confirmed. An authorized `Cancel`, eligible serialized deadline firing, or definitive forward no-effect can decide abort. Decision is monotone. A deadline is not remote cancellation or an exact wall-clock cutoff: whichever eligible serialized transaction commits first decides the local process.

The application must authenticate and validate evidence and associate each provider with its configured step before entering the transaction. This example uses deterministic trusted fixtures, not live providers. A real provider must:

- deduplicate effects by the stable logical action ID, independent of delivery ID or application dispatch attempt, and return durable original success;
- create at most one immutable reservation reference for each forward action;
- classify definitive no-effect only when it is irrevocable, including on later redelivery;
- prove release of the exact reservation, including an idempotent already-released result. Permanent/ambiguous release failures are attempt-level evidence, not proof of release.

Without authoritative no-effect or success evidence, the forward obligation remains unresolved. Conflicting final facts, mismatched references or unsolicited lower-step release evidence inconsistent with dependency order fail closed (no new receipt or ACK); reconcile with the provider outside the transaction. The application must not use a negative transient result or a timeout as proof that no effect happened. This library does not guarantee external exactly-once, remote cancellation, autonomous liveness or a distributed transaction.

## Finite transitions and retained obligations

A and B have forward states unsent, awaiting, succeeded or definitive no-effect. A succeeded forward reservation retains its immutable resource/evidence even after compensation. On abort, every sent but unresolved forward is a possible-effect obligation; every known success immediately records a required release, including A while B blocks it. Process phases are derived from the durable state.

| Input / condition | Local decision and effect |
| --- | --- |
| Start | A awaiting, one reserve intent, one deadline. |
| A succeeds before abort | A success; B awaiting, one reserve intent. |
| B succeeds before abort | Both success; wait for local Finalize. |
| Finalize after both successes | Commit; cancel deadline; no releases. |
| Cancel, deadline or definitive forward no-effect | Abort; cancel deadline unless completing its own firing. Record all known obligations. |
| Abort while B unresolved | Retain possible B effect and known A obligation. No A release. |
| Late A success after abort | Record A success/obligation; release A, never dispatch B. |
| Late B success after abort | Record B success/obligation; release B before A. |
| Definitive B no-effect | No B release; A may now be released. |
| Matching release success, any dispatched attempt | Mark exact obligation released; retire current watchdog; drive next lower dependency. |
| Retryable/ambiguous current release failure | Await watchdog; at most one transition to retry-wait while actionable. |
| Watchdog firing | At most three semantic dispatches total per step, same logical release ID and resource, new intent and immutable watchdog slot for each attempt. Complete firing last. |
| Permanent failure, exhausted/dead watchdog | Intervention; retain obligations and all identities. Same-attempt late failure cannot revive a watchdog or reset counters. |
| Dead deadline inspection | Abort, retain uncertain work, cancel exact dead generation. |
| Authorized Resolve | Only validated definitive forward or durable release evidence; no blind resolution, no automated attempt four or requeue. B blocks normal A manual/operator release too. |

A `completed` process has a committed decision and both reservations confirmed; no automatic release is performed. `compensated` means every sent forward is definitively resolved and every successful reservation released, with no active timers. `intervention_required` is **not** compensated. A late valid release success can resolve intervention. Exact and semantic duplicates do not repeat effects or erase history. A new start on an existing stream is invalid.

## Identities, attempts and replay

The trusted application binds one canonical Context to one physical namespace and reserves stream family `process.fulfillment-saga` for this writer. Scope includes context, organization, type and aggregate ID. Use length-delimited SHA-256 domains for advisory fence, action, command/commit, timer and fingerprints. Names and evidence references are bounded to 128 UTF-8 bytes without NUL. Input schema and event schema are independently pinned to v1. The example uses fixed source lineages `stock` and `carrier`, not caller-selected source/consumer headers.

Forward A and B each have one logical dispatch. Compensation retries use the same logical action ID and semantic resource payload; the attempt number is dispatch metadata. A new event/ordinal identifies a new committed intent. Delivery retries of that intent retain its envelope identity. Inbox is keyed by organization, fixed consumer, provider source, delivery-independent result ID; its fingerprint covers the complete canonical typed input, trusted scope and source. Normal command receipts bind original command ID, actor, expected version and input digest. Reserved timer firing IDs bind exact immutable timer refs and scheduled commands. A new eligible firing observes the version under the saga fence, not the version at scheduling. Its historical receipt retains the original version; never substitute the current one for recovery.

Each state-changing input creates one typed v1 transition event and zero or one mapped integration intent; a semantic no-op creates only the appropriate original receipt. The pure reducer requires the exact predecessor and recomputes the transition, including the planned intent and timer identity. Replay never maps, dispatches or schedules. The example retains the deadline and last watchdog state and all older references in the event history. Deadline and watchdog generations are never reused. Watchdog due time is 30 seconds after a trusted database clock sample; three semantic dispatch attempts are independent from the existing timer worker's three lease/handler attempts. Monitor dead timer rows; no automatic dead requeue or new scheduler loop is included.

## Caller-owned transaction

Use a trusted schema-bound primary connection, bounded READ COMMITTED transaction, context deadline and finite lock, statement and idle-in-transaction timeouts. Supply an authorization callback that locks authoritative grants, reauthorizes the exact scope/input and validates schema binding; the callback must not perform external I/O. Neither a receipt, timer claim nor message correlation is authority. All saga writers must share the same fence. One saga and at most one Inbox key per physical transaction.

1. Authorize first. For incoming replies, claim the exact Inbox key/fingerprint before acquiring the saga fence. Resolve exact duplicates without invoking the transition handler again.
2. Acquire canonical transaction advisory fence, inspect applicable original command receipt, then lock stream head. Reconstruct a fresh aggregate using complete bounded replay (256 events, 2 MiB, 5 seconds total; page limits 32 events, 64 KiB/event, 256 KiB/page, 1 second). Reject orphan/zero heads and contradictory evidence; do not fall back to empty state. Local command original expected version must match; incoming/new timer derives version under fence.
3. Pure transition and CAS append using `AppendAggregatePendingWithIntegrationWithinTx`. No external I/O; mapper produces only the deterministic committed intent. Bound admitted event and outcome to 16 KiB canonical JSON.
4. Verify immutable timer evidence and take timer locks in deterministic key order after the stream head. Schedule new slots or cancel exact pending/inflight/dead generations; retain completed/cancelled generations. A valid firing completes its own row, never cancels it. A dead inspection checks exact dead status. A retryable failure cannot revive a dead watchdog.
5. Insert command Receipt or complete Inbox claim in this transaction. For a firing, `TimerClaim.CompleteWithinTx` is the last write. On **every** error, including Go-only errors after healthy SQL or a lost final lease fence, roll back the entire transaction using independent bounded cleanup.
6. Physical COMMIT, then accept the exact returned envelopes and return/ACK the result. External dispatch occurs only from committed integration intents. The application owns publication, delivery retry, provider deduplication and evidence verification.

## Uncertain COMMIT and intervention

Discard tentative root, claim, envelopes and result on unknown COMMIT; do not ACK. Use a new bounded authorized primary READ COMMITTED transaction. For an incoming message, read the original matching Inbox receipt first; absence is a statement snapshot, not proof of rollback. Retry the exact Claim before acquiring the saga fence to arbitrate an in-flight insertion. For a local/timer command acquire the same saga fence and check the original command receipt before stale-version checks. Corroborate the exact original historical event/version/commit, original input, scoped metadata, persisted intent bytes and timer evidence (including completed firing); receipt-only no-ops must still be no-ops at their original historical state and must not have their own event. Return original Inbox bytes, not a new result at the latest state. Missing receipt plus contradictory event/timer evidence fails closed; no repair by remapping. Exact original command/expected retry is permitted only after fresh authorization and absence of contradictory evidence, with an eligible fresh timer claim if a new firing is needed. If the receipt is absent, timer recovery with an unbound expected version (-1) fails closed; the caller must supply the original under-fence expected version retained independently of the tentative result. If that binding is unavailable, do not re-execute or relabel an uncertain retry as a fresh invocation. A genuinely new eligible firing may still observe the current version under the fence; receipt-present recovery with -1 uses only the corroborated historical version. Never wait on Inbox while holding the saga fence or reuse an uncertain transaction.

For unresolved compensation, inspect the retained obligations and immutable timer/intent identities, reconcile provider evidence and perform any separately authorized manual compensation outside the DB transaction in reverse dependency order. Submit verified evidence through Resolve; without proof remain in intervention. There is no attempt-counter reset, automatic requeue, direct timer/Inbox DML or blind terminal override. Retain all identities, receipts, events and timer rows; restore local state consistently and reconcile external effects before allowing writes. Never recreate an aggregate/identity in a divergent restored namespace.

The example is deliberately finite and does not promise hard RSS or latency bounds. The library primitives keep their existing guarantees; the application must preserve this protocol in its own production authorization, transport and retention policies.
