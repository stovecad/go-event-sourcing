#!/usr/bin/env python3
"""Read-only DISC-02 host-cap audit. Not a benchmark launcher or full safety gate."""
import argparse
import json
import os
from pathlib import Path
import re
import sys

GIB = 1024 ** 3
MIB = 1024 ** 2


def unescape(value):
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), value)


def read(path):
    return Path(path).read_text().strip()


def process_caps(pid):
    root = Path('/proc') / str(pid)
    exe = Path(os.readlink(root / 'exe')).name
    paths = [line[3:] for line in read(root / 'cgroup').splitlines() if line.startswith('0::')]
    if len(paths) != 1 or '..' in Path(paths[0]).parts:
        raise ValueError('cgroup v2 membership unavailable')
    cg = Path('/sys/fs/cgroup') / paths[0].lstrip('/')
    # This audit requires the host cgroup v2 mount, not a remapped subtree.
    if str(pid) not in read(cg / 'cgroup.procs').split():
        raise ValueError('PID membership not visible in host cgroup')
    memory = read(cg / 'memory.max')
    quota, period = read(cg / 'cpu.max').split()
    return dict(pid=pid, executable=exe, cgroup=paths[0],
                memory_bytes=None if memory == 'max' else int(memory),
                cpu_count=None if quota == 'max' else int(quota) / int(period),
                swap_limit=read(cg / 'memory.swap.max'))


def volume(pid, path):
    if not path.startswith('/') or '..' in Path(path).parts:
        raise ValueError('absolute mount path required')
    entries = []
    for line in read(Path('/proc') / str(pid) / 'mountinfo').splitlines():
        left, right = line.split(' - ', 1)
        fields = left.split()
        if unescape(fields[4]) == path:
            entries.append((fields, right.split()))
    if len(entries) != 1:
        raise ValueError('path is not a unique dedicated mountpoint')
    fields, tail = entries[0]
    if unescape(fields[3]) != '/' or tail[0] not in ('ext4', 'xfs', 'btrfs'):
        raise ValueError('requires a dedicated whole-filesystem mount')
    actual = Path('/proc') / str(pid) / 'root' / path.lstrip('/')
    st = os.statvfs(actual)
    total = st.f_blocks * st.f_frsize
    used = (st.f_blocks - st.f_bfree) * st.f_frsize
    available = st.f_bavail * st.f_frsize
    return dict(device=fields[2], filesystem=tail[0], total_bytes=total,
                used_bytes=used, available_bytes=available)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--pg-pid', type=int, required=True)
    p.add_argument('--driver-pid', type=int, required=True)
    p.add_argument('--pg-data', required=True)
    p.add_argument('--output-dir', required=True)
    args = p.parse_args()
    failures = []
    result = {'scope': 'host caps only; no benchmark authorization'}
    if os.environ.get('ES105_DISPOSABLE_ONLY') != '1':
        failures.append('explicit disposable consent missing')
    if args.pg_pid <= 1 or args.driver_pid <= 1 or args.pg_pid == args.driver_pid:
        failures.append('distinct actual PostgreSQL and driver PIDs required')
    for key, pid, cap in [('postgres', args.pg_pid, 8 * GIB), ('driver', args.driver_pid, 2 * GIB)]:
        try:
            sample = process_caps(pid)
            result[key] = sample
            if sample['memory_bytes'] is None or not 0 < sample['memory_bytes'] <= cap:
                failures.append(key + ': finite memory cap missing or too high')
            if key == 'postgres' and (sample['cpu_count'] is None or not 0 < sample['cpu_count'] <= 4):
                failures.append('postgres: finite CPU cap missing or too high')
            if key == 'postgres' and sample['executable'] != 'postgres':
                failures.append('postgres: PID is not postgres executable')
        except (OSError, ValueError):
            failures.append(key + ': actual cgroup evidence unavailable')
    if 'postgres' in result and 'driver' in result:
        a, b = result['postgres']['cgroup'].rstrip('/') + '/', result['driver']['cgroup'].rstrip('/') + '/'
        if a.startswith(b) or b.startswith(a):
            failures.append('PostgreSQL and driver require distinct non-nested cgroups')
    for key, pid, path, cap in [('pg_volume', args.pg_pid, args.pg_data, 20 * GIB),
                                 ('output_volume', args.driver_pid, args.output_dir, 200 * MIB)]:
        try:
            sample = volume(pid, path)
            result[key] = sample
            if not 0 < sample['total_bytes'] <= cap:
                failures.append(key + ': filesystem capacity exceeds cap')
            if key == 'pg_volume' and (sample['used_bytes'] >= 15 * GIB or sample['available_bytes'] < sample['total_bytes'] / 4):
                failures.append('pg_volume: disk stop threshold reached')
        except (OSError, ValueError):
            failures.append(key + ': dedicated volume evidence unavailable')
    if 'pg_volume' in result and 'output_volume' in result:
        a, b = result['pg_volume'], result['output_volume']
        if a['device'] == b['device'] or a['total_bytes'] + b['total_bytes'] > 20 * GIB:
            failures.append('distinct volumes within combined disk budget required')
    result['failures'] = failures
    result['status'] = 'HOST_CAPS_PASS' if not failures else 'NOT_RUN'
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0 if not failures else 2


if __name__ == '__main__':
    sys.exit(main())
