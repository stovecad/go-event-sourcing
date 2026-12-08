# DISC-02 independent host resource audit (research only)

Pinned baseline e9072a5d3a799c355de1d9be16598c84127d8f93; qualified prototype a6ee226ff30a52582b29b597790d1f1d2977e196 is unchanged. This is a supplemental read-only verifier for the accepted protocol, not a measurement driver or an authorization to run experiments.

On the trusted Linux host with cgroup v2 and actual PostgreSQL and driver processes already started in separate capped cgroups, use:
```sh
ES105_DISPOSABLE_ONLY=1 python3 scripts/disc02_cap_audit.py \
  --pg-pid "$PG_PID" --driver-pid "$DRIVER_PID" \
  --pg-data "$PG_DATA_MOUNT" --output-dir "$OUTPUT_MOUNT"
```

Checks actual PID cgroup membership and kernel memory.max/cpu.max, actual mountinfo and filesystem capacities. Conservatively supports dedicated whole-filesystem mounts, with separate bounded output filesystem and combined capacity <=20 GiB, not arbitrary project quotas. Does not create or alter cgroups, disks, containers, processes or databases. A different enforceable quota mechanism must be reviewed separately, not bypass this audit. The trusted runner must verify the supplied PIDs/data/output paths are the real processes/paths, all descendants and observers remain inside enforced limits, no unrelated workload shares the volumes, and repeat the checks during execution. Snapshot evidence cannot prove future limits remain unchanged.

HOST_CAPS_PASS is only one preflight component. The actual driver must independently verify pinned SHAs, PG16 guard and connection limits, row/identity/correctness oracle, deadlines, disk stop monitoring and cleanup reserve, output, and all agreed remaining gates. The protocol and independent driver review remain required. Exit 2 means NOT_RUN. No benchmarks are launched.

Actual local negative control: Python syntax check PASS; kernel cgroup / had cpu.max=400000 100000, memory.max=4294967296, shared by the shell; no Docker, psql or dedicated volumes, Go1.23.2. Running the command with both PIDs set to the current shell and both paths /mnt/data returned exit 2 / NOT_RUN, reporting wrong/non-distinct process, shared cgroup, driver memory above 2 GiB, and missing dedicated volumes. Positive capped PostgreSQL/driver environment NOT_RUN.
