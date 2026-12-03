"""Pin both interpreter environments against the project's exact versions and the PyPI release API."""
import json
from pathlib import Path
import re
from packaging.specifiers import SpecifierSet
from packaging.requirements import Requirement
from urllib.request import Request, urlopen

from packaging.tags import cpython_tags, compatible_tags
from packaging.utils import parse_wheel_filename

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent.parent


def tags(version):
    platforms = [f'manylinux_2_{i}_x86_64' for i in range(39, 4, -1)]
    platforms += ['manylinux2014_x86_64', 'manylinux2010_x86_64', 'manylinux1_x86_64']
    abi = 'cp' + ''.join(map(str, version))
    all_tags = list(cpython_tags(version, [abi], platforms))
    all_tags += list(compatible_tags(version, abi, platforms))
    return {tag: i for i, tag in enumerate(all_tags)}


def release(name, version):
    url = f'https://pypi.org/pypi/{name}/{version}/json'
    with urlopen(Request(url,headers={'User-Agent':'Fastpath-synthetic-qualification/1'}),timeout=15) as response:
        doc = json.load(response)
    return url, doc


def main():
    manifest = {}
    conditional = {}
    for kind in ('build','runtime','server'):
        locks = {arm:[] for arm in ('312','314')}
        for line in (SOURCE/'locks'/f'{kind}.txt').read_text().splitlines():
            if not line or line.startswith('#'):
                continue
            name, version, digest = re.fullmatch(r'(\S+)==(\S+) --hash=sha256:([0-9a-f]{64})',line).groups()
            url, metadata = release(name,version)
            files = metadata['urls']
            baseline = next(f for f in files if f['digests']['sha256']==digest)
            for arm, ver in [('312',(3,12)),('314',(3,14))]:
                if not SpecifierSet(metadata['info']['requires_python'] or '').contains('.'.join(map(str,ver))):
                    if not (name=='backports.zstd' and arm=='314'):
                        raise ValueError(f'Incompatible pinned dependency {name} for {arm}')
                    parent_url, parent = release('Flask-Compress','1.23')
                    req=next(Requirement(x) for x in parent['info']['requires_dist'] if x.startswith('backports.zstd'))
                    if req.marker.evaluate({'python_version':'3.14'}) or not req.marker.evaluate({'python_version':'3.12'}):
                        raise ValueError('Unexpected zstd conditional')
                    conditional[arm]={'dependency':name, 'upstream_requires_python':metadata['info']['requires_python'],
                        'release':url, 'parent':parent_url, 'requirement':str(req),'replacement':'compression.zstd'}
                    continue
                available=tags(ver)
                choices=[]
                for f in files:
                    if f['yanked'] or f['packagetype']!='bdist_wheel':
                        continue
                    filetags=parse_wheel_filename(f['filename'])[3]
                    positions=[available[t] for t in filetags if t in available]
                    if positions:
                        choices.append((f is not baseline,min(positions),f['filename'],f))
                if arm=='312':
                    f=baseline
                elif choices:
                    f=min(choices)[3]
                elif baseline['packagetype']=='sdist':
                    f=baseline
                else:
                    raise ValueError(f'No verified candidate artifact for {name}=={version}')
                if not f['url'].startswith('https://files.pythonhosted.org/'):
                    raise ValueError('Unexpected artifact origin')
                row={'name':name, 'version':version, 'filename':f['filename'], 'sha256':f['digests']['sha256'],
                     'url':f['url'], 'package_type':f['packagetype'], 'release':url}
                manifest.setdefault(arm,{})[name]=row
                locks[arm].append(f"{name}=={version} --hash=sha256:{row['sha256']}\n")
        for arm,lines in locks.items():
            (HERE/'locks'/f'{arm}-{kind}.txt').write_text(''.join(lines))
    (HERE/'locks'/'artifacts.json').write_text(json.dumps({'artifacts':manifest,'conditional':conditional},indent=2,sort_keys=True)+'\n')
    for n,f in manifest['314'].items():
        if f['sha256']!=manifest['312'][n]['sha256'] or f['package_type']=='sdist':
            print(n, f['filename'])


if __name__=='__main__':
    main()
