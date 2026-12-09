# Go Event Sourcing v0.8.0 — Operational Observability

This release adds optional operational observations composed from existing public API results. The `github.com/stovecad/go-event-sourcing/observe` package is standard-library-only. It is not included in v0.7.0. Use the v0.8.0 pin only after the annotated tag, normal GitHub Release and public Go module acquisition have been verified; until then use the [published v0.7.0 documentation](https://github.com/stovecad/go-event-sourcing/tree/v0.7.0).

## What's new

- A zero-value or nil-sink recorder is disabled; opaque monotonic `Start`, validated `Capture`, separate `Emit` and typed `Observation.Values`. Invalid shape is dropped whole. There are 27 operations, 25 outcomes, 87 legal pairs and ten nonnegative typed deltas with source-derived limits. No raw identities, errors, SQL, payloads, contexts or dynamic labels. Under the documented classic-histogram assumptions, the bound is 87*(B+4)+10 series for B finite bucket boundaries.
- Compose existing results at one logical invocation boundary. The caller owns authorization, physical transaction truth, and once-per-invocation reporting. Capture during an operation is distinct from emitting after the entire enclosing physical transaction and lease-sensitive path end. Staged events never become durable success by telemetry; a savepoint release is not physical COMMIT, receipt visibility is not ACK, no_due is not empty backlog and caught_up is an observation. Preserve acknowledged prefixes on errors and report fresh authorized reconciliation separately. Do not duplicate nested counts.
- The trusted, concurrency-safe, bounded in-memory sink runs synchronously. Ordinary sink panics are contained; arbitrary hangs, Goexit and external side effects cannot be preempted. There is no new worker, runtime, hidden I/O, mandatory SDK, automatic tracing, exporter or global registration. Observations are approximate diagnostics, not audit, retry permission, transaction authority or proof of external delivery.

See the [observability guide](observe/README.md), [compiled recorder example](observe/example_test.go) and [real PostgreSQL composition tests](estest/pgtest/observability_pg_test.go).

## Compatibility and upgrade

The optional package is additive; existing root public APIs and runtime semantics are unchanged. Go 1.25.0 minimum, pgx/v5 v5.9.2 unchanged; PostgreSQL 16 tested. All ten SQL migrations are byte-identical to v0.7.0. Fresh installations apply 0001–0010 in order. From v0.7.0 verify all ten recorded migrations; no new DDL or backfill. Earlier versions follow the sequential [reactor](REACTOR_SEED_UPGRADE.md), [integration events](INTEGRATION_EVENTS_UPGRADE.md), [timers](DURABLE_TIMERS_UPGRADE.md) and [Inbox](DURABLE_INBOX_UPGRADE.md) guides as applicable. Remove optional instrumentation/imports before pinning an older module. Preserve durable events, receipts, identities, timers, Inbox and saga obligations; fence affected writers and consumers and reconcile external effects before resuming. Metrics are not rollback or restoration evidence.

## Functional qualification and benchmark evidence

The original [PR #46 CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48335153371/job/148416674308) and [functional master CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48339465712/job/148429563688) both passed all 12 steps, 515 PASS test/subtest lines in eight packages, four observability PostgreSQL markers, and the four expected optional skips. No test FAIL or DATA RACE; locked consumer and compatibility checks passed. Synthetic lost ACK after physical COMMIT was exercised; actual wire loss and live providers NOT_RUN. Neither run is a deployment certification.

Both runs measured 36 actual benchmark rows (four scenarios, three modes, three repeats). Raw evidence: [pre-merge](https://github.com/stovecad/go-event-sourcing/pull/46#issuecomment-7556373080) and [post-merge](https://github.com/stovecad/go-event-sourcing/issues/48#issuecomment-7557761324). Go 1.27.4 linux/amd64, PostgreSQL 16.16, Intel Xeon 6975P-C, GOMAXPROCS=2, -p=1, -benchtime=100ms, -count=3, non-race benchmarks. B/D/E denote uninstrumented baseline / disabled / enabled bounded in-memory sink. Independent per-column medians; time delta is relative to baseline.

| Run / scenario | ns/op B / D / E | B/op B / D / E | allocs/op B / D / E | D vs B | E vs B |
|---|---|---|---|---:|---:|
| PR Micro | 0.8942 / 6.863 / 97.55 | 0 / 0 / 0 | 0 / 0 / 0 | +667.50% | +10809.19% |
| PR Append | 764073 / 756769 / 763582 | 5413 / 5411 / 5407 | 99 / 99 / 99 | -0.96% | -0.06% |
| PR Replay | 227172 / 220348 / 308867 | 14899 / 14896 / 14898 | 188 / 188 / 188 | -3.00% | +35.96% |
| PR ReactorNoDue | 338040 / 341966 / 344954 | 2199 / 2198 / 2198 | 39 / 39 / 39 | +1.16% | +2.05% |
| master Micro | 0.8912 / 6.819 / 97.41 | 0 / 0 / 0 | 0 / 0 / 0 | +665.15% | +10830.21% |
| master Append | 776238 / 754591 / 747418 | 5410 / 5413 / 5410 | 99 / 99 / 99 | -2.79% | -3.71% |
| master Replay | 313831 / 289640 / 305044 | 14898 / 14896 / 14896 | 188 / 188 / 188 | -7.71% | -2.80% |
| master ReactorNoDue | 334737 / 331033 / 328707 | 2198 / 2199 / 2204 | 39 / 39 / 39 | -1.11% | -1.80% |

Micro absolute disabled overhead in these measurements: +5.9688/+5.9278 ns (PR/master); enabled +96.6558/+96.5188 ns. No additional allocs/op observed in these 72 rows; not a general zero-cost or zero-allocation guarantee. Replay enabled vs disabled +40.17%/+5.32%, vs baseline +35.96%/-2.80%. PR Replay enabled range 304644–315043 ns/op, master 204921–306129; baseline median moved 227172→313831, enabled 308867→305044. The first magnitude was not reproduced. Three short sequential repeats per mode, uncontrolled DB/system/cache variability, no paired randomized estimate: neither causation, speedup nor zero overhead is established. No latency percentiles or production throughput claim. Append rolls back/reset; Replay uses a fixed history/page and fresh root; ReactorNoDue is idle with seeding disabled, not handler/ACK throughput. No backend exporter, network or live-provider benchmark. [#47](https://github.com/stovecad/go-event-sourcing/issues/47) tracks controlled follow-up separately (deferred, NOT_RUN, nonblocking).

See [Quickstart](QUICKSTART.md), [API](API.md) and [limitations](LIMITATIONS.md). Release documentation qualification, final release master CI and publication are separate from the accepted functional runs above.
