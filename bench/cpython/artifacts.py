"""Verify official release pins and record the actual wheels installed on this x64 host."""
from email.parser import BytesParser
from hashlib import sha256
from importlib import metadata
import json
from pathlib import Path
import platform
import sys
import sysconfig
from urllib.request import urlopen
from zipfile import ZipFile

HERE=Path(__file__).resolve().parent
MANIFEST=json.loads((HERE/'locks/artifacts.json').read_text())


def hashed(path):
    return sha256(path.read_bytes()).hexdigest()


def download(root):
    out=root/'upstream'
    out.mkdir()
    for arm,rows in MANIFEST['artifacts'].items():
        for row in rows.values():
            path=out/row['filename']
            if not path.exists():
                with urlopen(row['release'],timeout=20) as r:
                    files=json.load(r)['urls']
                actual=next(f for f in files if f['filename']==row['filename'])
                if (actual['digests']['sha256'],actual['url'],actual['yanked'])!=(row['sha256'],row['url'],False):
                    raise ValueError('PyPI release pin changed for '+row['name'])
                with urlopen(row['url'],timeout=40) as r:
                    path.write_bytes(r.read())
            if hashed(path)!=row['sha256']:
                raise ValueError('Artifact bytes did not match PyPI: '+row['filename'])


def wheels(root,arm):
    rows=MANIFEST['artifacts'][arm]
    private=next((root/arm/'local').glob('psycopg2-*.whl'))
    lines=[]
    for name,row in rows.items():
        digest=hashed(private) if name=='psycopg2' else row['sha256']
        lines.append(f"{name}=={row['version']} --hash=sha256:{digest}\n")
    (root/arm/'installed.lock').write_text(''.join(lines))


def compare_wheels(a,b):
    with ZipFile(a) as old, ZipFile(b) as new:
        if set(old.namelist())!=set(new.namelist()):
            raise ValueError('Application wheel members differ')
        keys=[]
        for name in old.namelist():
            if old.read(name)==new.read(name):
                continue
            if not (name.endswith('.dist-info/RECORD') or name.endswith('.dist-info/METADATA')):
                raise ValueError('Application code changed at '+name)
            keys.append(name.rsplit('/',1)[-1])
            if name.endswith('/METADATA'):
                base=old.read(name).splitlines()
                changed=new.read(name).splitlines()
                diff=[(x,y) for x,y in zip(base,changed) if x!=y]
                if len(base)!=len(changed) or len(diff)!=1 or not diff[0][0].startswith(b'Requires-Python:') or diff[0][0].replace(b'3.13',b'3.15')!=diff[0][1]:
                    raise ValueError('Unexpected project metadata delta')
        if sorted(keys)!=['METADATA','RECORD']:
            raise ValueError('Expected isolated Requires-Python change')


def environment(root,arm):
    import psycopg2
    from psycopg2 import extensions
    rows=MANIFEST['artifacts'][arm]
    for name,r in rows.items():
        if metadata.version(name)!=r['version']:
            raise ValueError('Wrong installed version for '+name)
    if arm=='312':
        from backports import zstd
    else:
        from compression import zstd
    sample=b'Fastpath synthetic compression test'*80
    if zstd.decompress(zstd.compress(sample))!=sample:
        raise ValueError('Interpreter zstd path failed')
    flags=sysconfig.get_config_var('Py_GIL_DISABLED')
    gil=getattr(sys,'_is_gil_enabled',lambda:True)()
    if not gil or flags or platform.machine()!='x86_64' or ''.join(map(str,sys.version_info[:2]))!=arm:
        raise ValueError('Wrong architecture, interpreter or GIL mode')
    actual={d.metadata['Name'].lower().replace('_','-'):d.version for d in metadata.distributions()}
    allowed={k.lower().replace('_','-') for k in rows}
    if set(actual)-allowed-{'pip','alerta-fastpath','synthetic-fastpath-site-hooks'}:
        raise ValueError('Unpinned package in interpreter environment')
    compiled=next((root/arm/'local').glob('psycopg2-*.whl'))
    flags=(sysconfig.get_config_var('CONFIG_ARGS') or '').split()
    jit=getattr(sys,'_jit',None)
    cpu_model=next((line.split(':',1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
                    if line.startswith('model name')),None)
    build=dict(pgo=any('--enable-optimizations' in text for text in flags),
               lto=any('--with-lto' in text for text in flags),
               tail_call=any('--with-tail-call-interp' in text for text in flags),
               jit_available=jit.is_available() if jit else None,jit_enabled=jit.is_enabled() if jit else None,
               executable_sha256=hashed(Path(sys.executable)),cpu_model=cpu_model)
    return dict(python=sys.version,build=build,abi=sysconfig.get_config_var('SOABI'),gil_enabled=gil,
        zstd=zstd.__name__,machine=platform.machine(),libc=platform.libc_ver(),libpq=extensions.libpq_version(),
        build_libpq=psycopg2.__libpq_version__,packages=actual,pg_wheel=compiled.name,
        pg_wheel_sha256=hashed(compiled),installed_lock=(root/arm/'installed.lock').read_text())


if __name__=='__main__':
    cmd=sys.argv[1]
    if cmd=='download':
        download(Path(sys.argv[2]))
    elif cmd=='wheels':
        wheels(Path(sys.argv[2]),sys.argv[3])
    elif cmd=='compare':
        compare_wheels(*map(Path,sys.argv[2:]))
    elif cmd=='environment':
        print(json.dumps(environment(Path(sys.argv[2]),sys.argv[3])))
