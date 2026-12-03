"""Calibrate direct I/O inside the exact resource scope used for the physical backup."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


def probe():
    proc_cgroups = Path('/proc/self/cgroup').read_text().splitlines()
    controls = {}
    for line in proc_cgroups:
        _, names, path = line.split(':',2)
        if not names:
            dirs = [Path('/sys/fs/cgroup') / path.lstrip('/'), Path('/sys/fs/cgroup/unified') / path.lstrip('/')]
            for d in dirs:
                for file in ('cpu.max','io.max'):
                    if (d/file).is_file():
                        controls[file] = (d/file).read_text().strip()
        for cg in names.split(','):
            for directory in (cg,names):
                d=Path('/sys/fs/cgroup') / directory / path.lstrip('/')
                for file in ('cpu.cfs_quota_us','cpu.cfs_period_us','blkio.throttle.read_bps_device','blkio.throttle.write_bps_device'):
                    if (d/file).is_file():
                        controls[file]=(d/file).read_text().strip()
    device=os.stat(os.environ['PG_BENCH_DEVICE']).st_rdev
    disk=f'{os.major(device)}:{os.minor(device)}'
    print('Backing device and active limits:', disk, controls, file=sys.stderr, flush=True)
    if 'cpu.max' in controls:
        quota,period=controls['cpu.max'].split()
    else:
        quota,period=controls['cpu.cfs_quota_us'],controls['cpu.cfs_period_us']
    assert int(quota)/int(period)==2
    if 'io.max' in controls:
        matching=[s.split() for s in controls['io.max'].splitlines() if s.split()[0]==disk]
        assert any('rbps=64000000' in row and 'wbps=32000000' in row or
                   'rbps=67108864' in row and 'wbps=33554432' in row for row in matching), matching
    else:
        assert any(row.split()[0]==disk and int(row.split()[1]) in (64000000,67108864)
                   for row in controls['blkio.throttle.read_bps_device'].splitlines())
        assert any(row.split()[0]==disk and int(row.split()[1]) in (32000000,33554432)
                   for row in controls['blkio.throttle.write_bps_device'].splitlines())
    size=128
    with TemporaryDirectory(prefix='cap-probe-') as d:
        sample=Path(d)/'payload'
        values={}
        for name,args in [('write',['if=/dev/zero',f'of={sample}','oflag=direct','conv=fdatasync']),
                          ('read',[f'if={sample}','of=/dev/null','iflag=direct'])]:
            start=perf_counter()
            subprocess.run(['dd','bs=1M',f'count={size}','status=none',*args],check=True,timeout=30)
            values[name]=round(size/(perf_counter()-start),2)
    print('Direct I/O MiB/s:',values,file=sys.stderr,flush=True)
    assert 12<=values['write']<=36 and 23<=values['read']<=72, values
    return {'disk_major_minor':disk,'cpu_cores':2,'kernel_controls':controls,'direct_128_MiB_per_second':values}


if __name__=='__main__':
    print(json.dumps(probe()))
