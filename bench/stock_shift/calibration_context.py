"""Host observations and a separate durable-commit calibration for disposable desk trials."""
from contextlib import closing
from datetime import UTC, datetime
import os
from pathlib import Path
import platform
import subprocess
from time import perf_counter_ns

import psycopg2

from pool_matrix import db_url

SETTINGS = ('fsync', 'synchronous_commit', 'full_page_writes', 'wal_sync_method',
            'wal_level', 'wal_compression', 'commit_delay', 'checkpoint_timeout',
            'shared_buffers', 'synchronous_standby_names', 'server_version')


def numbers(path):
    return {name: int(value) for name, value in (line.split() for line in path.read_text().splitlines())}


def pressure(path):
    if not path.is_file():
        return None
    return {line.split()[0]: int(next(part[6:] for part in line.split() if part.startswith('total=')))
            for line in path.read_text().splitlines()}


def cpu_model():
    names = {line.split(':', 1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
             if line.startswith('model name') and ':' in line}
    return sorted(names)


def cgroup_levels():
    root = Path('/sys/fs/cgroup')
    relative = next((line[3:] for line in Path('/proc/self/cgroup').read_text().splitlines() if line.startswith('0::')), None)
    if relative is None:
        return []
    # Some runner namespaces expose the local cgroup as the filesystem root.
    path = (root / relative.lstrip('/')).resolve()
    if not path.is_relative_to(root) or not (path/'cgroup.controllers').exists():
        path = root
    result = []
    while path.is_relative_to(root):
        current = {}
        for name in ('cpu.max', 'cpuset.cpus.effective', 'memory.max', 'memory.swap.max', 'pids.max', 'io.max'):
            file = path/name
            if file.is_file():
                current[name] = file.read_text().strip()
        if (path/'cpu.stat').is_file():
            current['cpu.stat'] = numbers(path/'cpu.stat')
        for kind in ('cpu','io','memory'):
            current[kind+'.pressure_us'] = pressure(path/(kind+'.pressure'))
        result.append(current)
        path = path.parent
    return result


def checkpoint():
    aggregate = Path('/proc/stat').read_text().splitlines()[0].split()
    assert aggregate[0] == 'cpu'
    categories = ('user','nice','system','idle','iowait','irq','softirq','steal','guest','guest_nice')
    return {'utc': datetime.now(UTC).isoformat(), 'kernel': platform.release(), 'cpu_models': cpu_model(),
            'affinity_cpus': len(os.sched_getaffinity(0)), 'cpu_jiffies': dict(zip(categories,map(int,aggregate[1:]))),
            'jiffies_per_second': os.sysconf('SC_CLK_TCK'), 'cgroup_levels_leaf_to_root': cgroup_levels(),
            'host_pressure_us': {kind: pressure(Path('/proc/pressure')/kind) for kind in ('cpu','io','memory')}}


def prepare(lab, cmd, sql):
    cmd('createdb', 'desk_write_calibration')
    sql('desk_write_calibration', '''CREATE TABLE commit_probe (
        probe text NOT NULL, seq integer NOT NULL, PRIMARY KEY (probe,seq))''')
    fs = subprocess.check_output(['stat','-f','--format=%T',lab/'pg'],text=True).strip()
    if fs in ('ramfs','tmpfs'):
        raise ValueError('Disk-backed PostgreSQL data is required for the durable-commit probe')
    return fs


def durable_commits(lab, env, label):
    """64 separate INSERT/COMMIT transactions on one connection; confirm rows on a new connection."""
    uri = db_url('desk_write_calibration', lab)
    options = dict(user=env['PGUSER'],password=env['PGPASSWORD'],connect_timeout=5)
    n = 64
    samples = []
    with closing(psycopg2.connect(uri,**options)) as conn, conn.cursor() as cur:
        cur.execute('SELECT name,setting FROM pg_settings WHERE name = ANY(%s)', (list(SETTINGS),))
        settings = dict(cur)
        if any(settings[k] != 'on' for k in ('fsync','synchronous_commit','full_page_writes')):
            raise ValueError('PostgreSQL durability settings changed')
        cur.execute("SELECT relpersistence FROM pg_class WHERE oid='commit_probe'::regclass")
        assert cur.fetchone()[0] == 'p'
        conn.commit()
        for seq in range(n):
            start = perf_counter_ns()
            cur.execute('INSERT INTO commit_probe(probe,seq) VALUES (%s,%s)',(label,seq))
            begin_commit = perf_counter_ns()
            conn.commit()
            end = perf_counter_ns()
            samples.append([(end-begin_commit)//1000,(end-start)//1000])
    with closing(psycopg2.connect(uri,**options)) as check, check.cursor() as cur:
        cur.execute('SELECT seq FROM commit_probe WHERE probe=%s ORDER BY seq',(label,))
        assert [r[0] for r in cur] == list(range(n))
    summary = {}
    for i, name in enumerate(('commit_us','insert_and_commit_us')):
        ordered = sorted(row[i] for row in samples)
        summary[name] = {f'p{p}': ordered[(n*p+99)//100-1] for p in (50,95,99)}
    return {'persisted':n, 'samples_us':samples,'summary':summary,'settings':settings}
