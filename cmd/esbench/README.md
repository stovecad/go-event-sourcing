# esbench P0a — offline operational benchmark artifacts

This optional, standard-library-only CLI imports already recorded Go benchmark evidence and compares compatible recorded results descriptively. It is separate from the library runtime and from read-only `esctl`. It does not run benchmarks, open databases, start child processes, make network requests, fetch releases, or certify a runner. It does not implement a policy gate, paired statistics, consumer ingestion, HTML or TUI.

## Usage

Build from this checkout using its supported Go toolchain:

```sh
go build -mod=readonly -o /tmp/esbench ./cmd/esbench
/tmp/esbench list
/tmp/esbench import --format go-bench-v1 --input internal/esbench/testdata/48335153371.log --manifest internal/esbench/testdata/48335153371.json --out /tmp/esbench-base.json
/tmp/esbench import --format go-bench-v1 --input internal/esbench/testdata/48339465712.log --manifest internal/esbench/testdata/48339465712.json --out /tmp/esbench-candidate.json
/tmp/esbench compare --baseline /tmp/esbench-base.json --candidate /tmp/esbench-candidate.json --out /tmp/esbench-comparison.json
```

Use new output filenames in a private, caller-controlled directory on a filesystem supporting hard links. Existing files, directories and symlinks are not overwritten. Output is first fully encoded and synced in a private temporary file, then atomically linked at the destination. Unsupported flags (including `--policy`), commands and formats fail explicitly. No automatic upload; stderr is a fixed diagnostic code, not raw errors or input text.

| Command | Exit 0 | Exit 1 | Exit 3 |
|---|---|---|---|
| list | registry printed | invalid arguments / I/O | not used |
| import | structurally complete recorded artifact | invalid / failed / I/O | incomplete / not_run |
| compare | reserved, not emitted | FAIL | MISSING / INCOMPARABLE / INCONCLUSIVE |

A complete import is not proof of genuine provenance or performance. Comparison cannot return PASS or REGRESSION in P0a; exit 2 is reserved for future proven regression. Verdict priority is FAIL > MISSING > INCOMPARABLE > INCONCLUSIVE. The comparison example above normally exits 3, even for compatible recorded metadata. Do not interpret it as a failed benchmark run or bypass it in a regression gate.

## Registry and units

The sole profile `obs-grouped-100ms-count3-v1` describes the existing non-race grouped benchmark suite: GOMAXPROCS=2, -p=1, -benchtime=100ms, -count=3; four scenarios, each Baseline/Disabled/Enabled with three measured repetitions (36 rows). Profile and scenario revision are fixed together, not chosen by input. Scope is whole_benchmark; sample kind benchmark_aggregate. No iteration is treated as a separate sample.

| Scenario | Scenario revision | Workload |
|---|---|---|
| Micro | obs-micro-v1 | append-shaped recorder observation |
| Append | obs-append-v1 | append and rollback/reset |
| Replay | obs-replay-v1 | fixed four-event history, fresh root, read committed rollback |
| ReactorNoDue | obs-reactornodue-v1 | idle no_due, seeding disabled |

Raw ns/op is a positive bounded decimal number, preserving decimal lexeme including trailing zeros. Iterations positive integral, B/op and allocs/op nonnegative integral. Exact integral values bounded to 2^53−1 to permit faithful numeric summaries in JSON readers. ns/op also bounded to that value and at most 64 characters; positive finite values only. The summary is per mode, per metric, over recorded measured rows, count/min/max/median (even count midpoint). No IQR, inferred p95/p99, raw latency reconstruction, synthetic elapsed time, stage timing, warmup or paired blocks.

## Closed JSON v1 schemas

Every field is required even when null is valid. Unknown keys, duplicate keys, unsupported versions, trailing JSON, invalid UTF-8, overflow and incorrect types are rejected. Manifest and result validation use a bounded 8 MiB per-file limit, maximum 32 nesting levels, 128 object members, 1,000 array entries and the tighter fixed four-group/36-row registry. Environment keys are closed; metadata uses bounded safe identifiers, not arbitrary attributes. The input is a regular local file. See [types and validators](../../internal/esbench/artifact.go) and [comparison types](../../internal/esbench/compare.go) for the exact field set.

**esbench.manifest** (schema_version 1): `run_id`, `evidence_kind` (full_job/extracted), `source_url` (nullable, exact GitHub Actions job URL for this repository), `source_commit` and `source_tree` (nullable 40-digit lowercase git hashes), `module_version` and `module_sum` (nullable), `checkout_recorded` and `isolation_recorded` (nullable bool), `exit_code` (nullable integer 0..255), `recorded_status` (complete/incomplete/failed/not_run), `source_first_line` (nullable positive original one-based line, only for a contiguous extracted block with a source URL), `environment`. Complete requires declared exit_code 0; not_run has no exit code or measurements. Missing claims are null. See [actual fixture manifest](../../internal/esbench/testdata/48335153371.json).

Environment keys (all present, nullable strings): go_version, goos, goarch, cpu_model, gomaxprocs, race, pg_version, fixture_revision, fixture_kind, runner_class, resource_limit, pg_image, pg_settings, migration_revision. The recorded values are assertions; omit information not established by writing null. Fixed GOMAXPROCS 2, race false or null (true contradicts the fixed non-race profile), validated platform and hash identifiers. CPU normalization only collapses whitespace. Do not place tenant/actor IDs, secrets, DSNs, payloads, paths, SQL or free-form error text in any metadata.

**esbench.result** (schema_version 1): manifest, input_sha256 of actual input bytes, observed_environment (only actually parsed CPU/Go/platform/GOMAXPROCS headers and full-job PostgreSQL startup version), environment (merged declared/observed; contradictions fail), missing_metadata, profile, measurement_scope, sample_kind, module_path, status, reason_code, block_complete, groups. Fixed result reason codes RECORDED_COMPLETE, RECORDED_FAILURE, NOT_RUN, INCOMPLETE_EVIDENCE. Every group has scenario, scenario_revision, status, samples and summary; missing measurements are represented by an incomplete group with fewer rows, not invented zero. Sample: mode, occurrence (1..3 within scenario/mode), input_line, source_line, timestamp (actual RFC3339Nano or null), session/block/slot (null), iterations, ns_per_op, bytes_per_op, allocs_per_op. Each summary has mode and ns_per_op/bytes_per_op/allocs_per_op statistics or null; each statistics object has count/min/max/median. Recompute all summaries and statuses on read; inconsistent artifacts fail. The raw order and duplicate numeric values at distinct repetitions are retained.

Full-job import identifies one emitted benchmark ENV/EVIDENCE block, with actual package headers, not shell echo. Completion additionally requires the emitted standalone success marker, the dependency-lock check group and its end, and final runner cleanup in that order, with a terminated log. Missing terminal evidence or rows is incomplete; duplicate or misordered markers are invalid. Actual Go/Actions failure markers anywhere invalidate input regardless of declared status. Observed checkout SHA from the supported checkout/preflight commands and PostgreSQL startup version must not contradict declarations or each other. The declared source_commit is not filled from a log or authenticated; absent declarations stay null, PostgreSQL evidence is separately recorded in observed_environment, and absent race metadata stays null. Rows outside the selected block, malformed or unsupported benchmark names/units/suffixes, extra/mixed blocks and contradictory headers are rejected. Extracted input can be ordinary Go stdout or a timestamped contiguous CI extract; it uses the same row validation and the manifest-declared source status. Hashing an extracted input does not hash the original full job. Source locators are null unless known or explicitly declared for a contiguous extract. Do not claim independent checkout or isolation verification from a caller-supplied manifest, URL or checksum.

**esbench.comparison** (schema_version 1): baseline_sha256, candidate_sha256 (hashes of supplied result bytes, null if unavailable), baseline_provenance/candidate_provenance (manifest or null), baseline_environment/candidate_environment (merged metadata or null), status, groups, limitations. Each group: scenario/revision, verdict, reasons, metrics; metrics are like-mode ns_per_op (ns/op), bytes_per_op (B/op) and allocs_per_op (allocs/op), with separate baseline/candidate statistics and absolute_delta / relative_delta_pct, nullable. For compatible recorded data delta=candidate−baseline and relative=100*(candidate/baseline−1); zero denominator yields null relative. No delta for an incompatible or missing pair. Required known equal Go/toolchain, OS/arch, CPU, GOMAXPROCS and race; PG scenarios additionally require PG version, fixture revision and kind. Known runner/resource/PG image/settings/migration mismatches are also incompatible; unknown supplementary metadata is a limitation, not evidence of equality. Different CPU models are incompatible. Missing required metadata yields INCOMPARABLE even on the same CPU. Reasons include BASELINE_/CANDIDATE_ FAIL or MISSING, MISSING_METADATA_<field>, MISMATCH_<field>, DESCRIPTIVE_ONLY. Global limitations explicitly record nonpaired descriptive evidence and unavailable supplementary fields.

The four [test fixtures](../../internal/esbench/testdata/) are contiguous extracts of four previously successful original CI benchmark blocks, with original timestamps and source line offsets. They are not rerun measurements or full job logs. The two benchmark implementation blobs and fixture.go blob were identical across the four checked-out trees. Fixture revision denotes the fixture.go blob; the historical profile revision fixes the scenario semantics described above, not an independently authenticated runtime configuration. Final AMD and earlier Intel results must not be compared as cross-host regression evidence. Matching recorded metadata is not proof of a controlled experiment.

Run the existing pure test lane (`go test -mod=readonly ./internal/esbench`) for importer/compare acceptance. The golden corpus checks all 144 raw rows, medians and incompatible/compatible outcomes; negative tests cover malformed input, strict JSON, duplicate slots, summary tampering, zero baseline, unsupported commands and no-overwrite. Ordinary mandatory CI remains unchanged.
