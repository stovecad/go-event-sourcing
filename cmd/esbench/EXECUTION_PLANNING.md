# P0b1: Execution Planning (dry only)

This candidate adds a fixed offline execution plan and validation. **No real
executor exists and `run` remains unsupported.** Neither command connects to
PostgreSQL, starts a process, accesses the network, or acquires resources.
No fixture manifest, credentials, arbitrary command, path substitution,
profile override or consent flag can enable execution.

```sh
esbench plan --scenario obs-replay-v1 --profile paired-v1 --out /private/new-plan.json
esbench validate-plan --input /private/new-plan.json
```

Both commands return 0 for successful planning/validation, 1 for invalid
input, unsupported profile, I/O failure or an existing output. Validation
reports isolation=not_verified and execution_status=not_run. It never
authenticates a manifest or grants execution authority. Use a private
caller-controlled directory; P0a's atomic no-overwrite writer is reused.

The separate closed schema esbench.execution_plan v1 is not esbench.result
v1. All fields must exactly match the canonical plan; unknown fields,
versions, profiles, duplicate keys, changed argv/order/limits or extra
slots fail closed. The existing grouped-only result, import, list and
compare v1 formats and corpus are unchanged. A plan cannot be imported as
measurement evidence. Paired results and analysis require a separately
qualified versioned result boundary; no fake measurements, percentile,
pairing of grouped rows or performance gate are produced.

The only profile uses the existing BenchmarkObservabilityReplay binary:
Go1.27.4 linux/amd64, pinned PG16.16 image, GOMAXPROCS=2, non-race.
Fixed environment GOWORK=off, GOENV=off, GOTOOLCHAIN=local, GOPROXY=off;
locked dependencies must already be available. The required consent is
ES105_DISPOSABLE_ONLY=1 and ES105_REQUIRE_PG=1, not values the planner sets.
Expected fixture database es105_test and role es105. Build
once, outside checkout, using fixed argv with a symbolic owned-scratch
path; the placeholder is not shell syntax or a usable path in this stage.
Future trusted adapter must resolve it only to its private owned directory.
Warmup 1000x once per mode per session, then measured 5000x per slot.
C=Baseline, A=Disabled, B=Enabled. Session 1: CAB, BCA, ABC, CBA, ACB,
BAC. Session 2: reverse block order. Six warmups and 36 measured slots,
sequential, no retries. Warmup does not prove identical warmed schemas.

The internal simulation seam accepts a fixed plan and an injected executor.
States: planned -> preflight -> building -> guarding -> warming/measuring ->
cleaning_session -> (second session) -> cleaning_build -> simulated.
Invalid plan, failed step, cancellation, timeout and unconfirmed cleanup
are distinct terminal outcomes. Failure stops further work, and cleanup
failure dominates the terminal state while retaining the original failure.
Cleanup is called only for guard-accepted session resources and attempted
owned build scratch, not rejected targets; no global deletion. Caller
cancellation is detached for cleanup but the session/total deadline still
bounds it, and expired or failed cleanup requires operator reconciliation.
The simulator never emits benchmark values. A future real adapter must
honor context, implement bounded process-group kill/reap and exact-resource
verification. The synchronous seam itself cannot forcibly stop an
uncooperative adapter.

45s per step, 15min per session including guard and cleanup, 30min overall
including build; the overall bound is conservative relative to the research
session-only budget. Deadlines nest, so no slot extends the remaining
budget. Timeouts are tested by injecting expired contexts, not waiting for
real wall-time limits. No actual P0b benchmark or connection is authorized
by successful dry validation or a simulated outcome.

Required future gates are listed in every plan: explicit authorization,
reserved exclusive host, exact clean source/locked dependencies/toolchain,
verified binary, offline measurement, explicit disposable consent, two
fresh distinct operator-owned loopback PG instances, image/version,
database/role, container/system/data-directory identity, no shared or
persistent data, read-only guard before workload DDL, private scratch and
bounded outputs, cancel/kill/reap and owned-resource cleanup verification.
These are requirements, not claims that the stand exists. Actual adapters,
connection/guard implementation, provisioning and paired measurement
artifacts remain outside P0b1 and must not be enabled until independent
targeted acceptance and verified isolated stand. Existing pgtest guard is
unchanged. No automatic provisioning or deletion of operator containers.
