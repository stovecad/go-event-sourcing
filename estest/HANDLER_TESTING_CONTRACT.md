# ES-DX-02B — handler testing boundary (proposal for independent review)

Status: design + runnable proof-of-concept recipes only; no new public API.
Qualified baseline: 0b0bdd143207c4e74b19e98e30797e0c14ef8fdb. Issue #12.
Do not include this work in the initial reliability release.

## Minimal contract

Use ordinary Go tests and existing estest.History (synthetic full-stream
envelopes, copied payload, no commit identity). Reuse the existing domain
codec and call the same application-owned function used in the actual
handler. No new estest scenario/result types, dispatch loop, replay,
persistence fake, dependency, runtime changes or migration. Reconsider
helpers only if a second real consumer demonstrates repeatable boilerplate.

Projection: the existing es.ProjectionApply takes context, real pgx.Tx,
aggregate key and an already selected page. Extract the domain's pure
page-to-state function. Its transactional adapter loads the read model,
calls that function and writes using the supplied tx; never commits,
advances checkpoints, dispatches effects or opens another transaction.
The example adapter is compile-checked against es.ProjectionApply; its
illustrative application-owned table is not a library migration or a
runnable SQL fixture. This SQL recipe is **single-generation only**: its
keys omit generation. Do not use it unchanged for shadow rebuild or cutover.
For multiple generations, bind the generation in an application-owned
closure and include it in every read, write and conflict key, with a
matching application schema. Pure tests call precisely its domain function,
including a nonempty initial state, two pages, exact ordered results,
repeat invocation and wrong-key/schema/payload/canceled input. The
example clones its slice and returns no partial result on error; this
is domain code, not a general rollback contract. A duplicate page
appends twice: the test deliberately does not invent checkpoint dedup.

Reactor: bind the actual domain closure to es.ReactorHandler. Inject a
narrow application-owned intent port. For synthetic identity explicitly
set a positive EventID on a copied fixture envelope; use
es.ReactorIdempotencyKey with trusted tenant and configured reactor name.
The fake records each requested intent in order, including failed
attempts; it never calls a provider, deduplicates or simulates a claim.
Call the exact handler directly with caller-supplied context; repeat the
same event and assert two intents with the same key. Verify different
event identity produces a different key, typed wrapped error with
errors.Is/As, pre-canceled and cancellation during port call, malformed
input and no unintended port calls. No fabricated ReactorDelivery or
lease renewal: lease-aware handlers may factor out their pure intent
logic, but a valid delivery can only be issued by the real runtime.

Diagnostics: assert exact ordered typed outputs (reflect.DeepEqual with
normal nil/empty distinction), errors.Is/As, no payload, state, identifiers,
keys or error strings printed by assertions. Negative subprocess checks
that mismatches really fail and omit synthetic secret markers. No claim
that arbitrary domain callbacks, panic messages or application logging
are automatically redacted. No concurrency promise for one mutable fake;
fresh independent tests can run concurrently.

## Evidence boundary

Pure tests prove callback behavior for supplied synthetic inputs only.
They do not prove durable source existence, registry/upcast scheduling,
tenant authorization, delivery selection/order, checkpoint continuity,
transactional read model+checkpoint rollback, physical COMMIT, retry
scheduling, lease ownership/renewal, DLQ, external provider idempotency or
exactly-once delivery. DX-02C requires real disposable PG16/race and
existing Projector/Reactors/Store APIs, with independent durable readback,
transaction failure and competing worker tests; external provider
atomic idempotency is a separate application/provider obligation.

## Acceptance gate

External-package runnable examples and targeted tests under the existing
pure race gate. Design review first: approve the no-new-API boundary and
the examples; only then implement any accepted follow-up (if no helpers
are justified, the examples/documentation are the implementation).
Existing estest contracts remain unchanged. No production migration or
release change. No merge without PLATFORM disposition.
