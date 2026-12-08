# ES-DISC-02 research driver — initial serial slice

**Original C0 calibration executed; no new measured execution authorized yet.** Pinned baseline
e9072a5d3a799c355de1d9be16598c84127d8f93 and exact prototype source blob
ce22ae6b3b4540e58eb951470ec55a880ba34d20 from a6ee226f. The accepted
algorithm files are unmodified. This branch must not merge.

The driver supports serial C0–C6 (including C3a/b) and phased multitenant
C7/C8, discovery-only
and kernel lanes, actual Store append/receipt/outbox, fixed 256-byte
synthetic payload, deterministic 256 streams, precovered history using
identical bounded fixture SQL, native seeding vs capture/discovery,
real TickOnce for kernel, independent EXCEPT oracle and streaming paired
canonical source/receipt/delivery hashes, distinct append,
idle-cycle, drain and observer times, raw append commit samples.
C7/C8 share exact source identities: 80% hot tenant, round-robin cold
batches, disjoint stream writer assignments and rotating concurrent worker
cycles. Writers join before drain; continuous overlapping load is separate.
C9 now uses an actual writer barrier after the first 64 live events,
registration of a second subscriber, independent exact historical backfill
coverage, and a low-ID transaction held while 64 higher IDs commit and
one native discovery cycle runs before the low commit. Its immutable
pre-live history high-water is never advanced during the trial. Separate
registration/backfill and late-commit receipts; per-pair latency intervals
remain conservative post-writer observations. No measured execution yet.
Unsupported C10 churn, representative EXPLAIN, baseline candidate attempt/conflict
counters, PG RSS and continuous lock sampling remain **NOT_RUN / NOT_IMPLEMENTED**.
The serial slice now records raw PostgreSQL WAL/database/table/lock/activity
snapshots (cumulative stats can lag), Go CPU/peak RSS/allocations and
bounded per-live-pair discovery latency intervals with sample counts.
The added observer work is included in observer time; high-water filtering
is fixed before any live transaction; it must never advance past a late commit. Prototype native candidate/prefix/completion counters and baseline wraps/deferred ticks are retained separately; exact conflicts remain unavailable. These additions are
unqualified until exact-head review and real execution; no
general protocol qualification or performance comparison is claimed.
Idle result is one scheduler cycle, not a full idle pass. The serial
observer's repeated full EXCEPT overhead is measured but may be costly;
review before enabling even calibration.

## Build (no execution)
Use trusted Linux amd64 Go 1.27.4, locked dependency acquisition and
exact reviewed clean research checkout:
```sh
export GOWORK=off GOTOOLCHAIN=local GOENV=off
go mod download all
git diff --exit-code -- go.mod go.sum
CGO_ENABLED=0 go test -mod=readonly -c -o /absolute/build/disc02.test .
```
Copy the manifest to the same read-only build mount as manifest.json.
The default test suite does not enter measured driver mode.

## Dedicated stand (operator provisions; never shared data)
Two disposable containers, pinned PostgreSQL 16.16 image from ci.yml,
PG network none, driver shares PG network namespace. No exposed port,
privileged container or added capabilities. Mount a dedicated actual
filesystem at PGDATA (hard capacity at most 20 GiB, enough free space,
stop at 15 GiB or <25% free), distinct dedicated output filesystem
<=200 MiB, read-only build mount at /work; verify backing storage
capacity separately, not merely a sparse virtual file. PG hard CPU
4, memory8GiB and no swap, driver hard CPU<=4, memory2GiB and no swap.
max_connections=12 (all clients including observer and admin),
autovacuum on, listen on loopback. Example provisioning commands only
for empty dedicated filesystems, not production:
```sh
image=docker.io/library/postgres@sha256:e8a7960781a4aeb21928aa4565124f0e469bd27e0bcc4321d8b9102145312f84
docker run -d --name es-disc02-pg --network none --cpus 4 \
  --memory 8g --memory-swap 8g \
  --mount "type=bind,src=$PGDATA_MOUNT,dst=/var/lib/postgresql/data" \
  -e POSTGRES_DB=es105_test -e POSTGRES_USER=es105 \
  -e POSTGRES_PASSWORD=es105_disc02_fixture_only "$image" \
  -c listen_addresses=127.0.0.1 -c max_connections=12
docker run -d --name es-disc02-driver --network container:es-disc02-pg \
  --cpus 4 --memory 2g --memory-swap 2g --read-only \
  --mount "type=bind,src=$BUILD_MOUNT,dst=/work,readonly" \
  --mount "type=bind,src=$OUT_MOUNT,dst=/out" \
  --mount "type=bind,src=$PGDATA_MOUNT,dst=/pgdata-cap,readonly" \
  --entrypoint sleep "$image" infinity
bash research/disc02/preflight.sh es-disc02-pg es-disc02-driver
```
Preflight checks actual Docker configuration and in-container cgroup
limits, independent bind filesystem capacity and actual container df,
PG version/identity/connection cap/dedicated state. The driver checks
actual PGDATA/output stop thresholds before append batches and drain
cycles. If missing, refuse.
This is cooperative trusted operator tooling, not a security sandbox.
Run after setup ready; no DDL or timings during preflight. A local
inspection without these actual containers is deliberately refused:
```sh
bash research/disc02/preflight.sh --local
```

## Execution commands prepared, not authorized
Only after independent exact-driver and actual stand safety qualification,
set ES_DISC02_REVIEW_RECEIPT to actual approval permalink and
ES_DISC02_APPROVED_SHA to approved exact driver commit. Keep git tree clean.
Then (C0 calibration first):
```sh
bash research/disc02/run-series.sh es-disc02-pg es-disc02-driver C0 discovery "$OUT_MOUNT"
```
The receipt is an operator gate, not cryptographic verification of review.
One warmup and three pairs for C0, five pairs for other serial cells.
Alternating AB/BA, fresh owned schema each trial. 120s workload, 120s
drain, 10s cleanup with outer Go test deadline250s, 60min batch reserve.
Any failure or timeout stops batch; retain evidence, no extrapolation;
docker exec client timeout alone is not a remote kill guarantee. Discard
dedicated instance after failure/process exit. Never forcibly terminate
a server backend or drop an unowned schema. Output filesystem limits
total logs/artifacts; individual JSON max8MiB and exclusive file creation.
Retain preflight, exact SHA, manifest, append samples, run/cleanup
receipts, raw logs. Before actual runs the remaining artifact/metric
coverage and driver safety must be independently reviewed. No performance
results until approved execution and paired oracle/evidence validation.

### Dispatch 13 additions (unqualified research only)
C7/C8 use fixed per-tenant batches (80% hot), independent workers, and paired tenant/subscriber identity. C9 uses transaction barriers, native registration/backfill and explicit late-COMMIT evidence. Concurrent and late cells observe explicit logical commit IDs; serial-only high water is not reused. C10a/b offer 64-event batches at 25/s for 300s or 100/s for 100s, with concurrent native worker, post-commit independent observation, conservative sampled backlog caps, and censored evidence on failure. C10 requires separately accepted C0-C9 and ES_DISC02_CHURN_ACCEPTED=1; this flag is operator attestation, not review by itself. Trial deadline 550/350s, batch 60min. Do not compare censored windows as complete. No execution approved by this code. Existing C0 approval is for 07091384 only. Exact conflicts not exposed, separate EXPLAIN ANALYZE, continuous lock samples and full idle pass remain unimplemented. All added cells require independent exact-head qualification.

## Dispatch 16 — comparable C0 candidate

Preserve calibration run 48095599060 / artifact 16184191243, exact original driver 07091384. Do not rerun it. Only C0 discovery uses the new measurement path: unchanged native seeding/fanout calls and 2048/64 vs 64/64 budgets; same H10k/B1k/S1 manifest, source and terminal canonical digests. Fixed 100ms monotonic poll grid at committed transaction boundaries (skip missed slots, no sleeps or catch-up); exact observed IDs excluded from the bounded live query, no per-cycle EXCEPT. Native inserted counts and wrap/completion nominate terminal boundary, then independently require full two-way EXCEPT, 11000 exact pairs, terminal latency observation, empty queue and invariant. Report periodic/terminal observer and oracle costs separately; no naive subtraction. Actual BEGIN/acquire, native body (including its SQL), COMMIT and tail durations via existing native hooks; count committed transactions and pgx query/prepare calls. These calls are not physical wire round-trip counts; exact wire RTT remains unavailable. Raw stats snapshots retained. Baseline completes an idle fixed-H pass at actual H10k before live append; prototype idle queue is not a historical pass. Separate untimed correctness controls use a fresh schema for each variant, H2050 and one committed tail beyond H, native backfill or seed, rollback and retry with independent durable readback. Controls execute in the capped hosted stand; not timed comparative trials. No changes to other cell algorithms or their unqualified observers.

New activation uses only one added file research/disc02/c0-comparable.activate, exact reviewed parent (wrapper and measured source are the same clean commit), three lines: wrapper=<parent SHA>, review=<actual #21 independent wrapper receipt>, driver_review=<actual #16 independent exact-driver receipt>. Original activation file remains historical and no longer triggers. First attempt only; no automatic retries. Same hosted stand, caps, artifact staging and hash checks. New candidate not authorized until independent exact-head acceptance.
