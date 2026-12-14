"""Check the pinned source, seal the slim archives, then resume only identical uploads."""
import json
import os
import re
import subprocess
import sys
import tarfile
import tomllib
from pathlib import Path

from r2_release import PLATFORM_ORDER, sha256_file

DIST = Path('dist')
CANDIDATE = 'cli-candidate.json'
CANARY = 'cli-canary.json'


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def semver(value):
    require(isinstance(value, str) and re.fullmatch(r'(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}', value),
            f'Expected a final X.Y.Z version: {value!r}')
    return tuple(map(int, value.split('.')))


def check(version, root=Path('.')):
    semver(version)
    package = tomllib.loads((root / 'Cargo.toml').read_text())['package']
    locked = tomllib.loads((root / 'Cargo.lock').read_text())['package']
    require(package['version'] == version and
            [p['version'] for p in locked if p['name'] == package['name'] and 'source' not in p] == [version],
            'Cargo manifest or lockfile disagrees with release')
    require(json.loads((root / '.release-please-manifest.json').read_text())['.'] == version,
            'Release Please version mismatch')
    deps = {'@kindlingai/cli-' + p.replace('windows', 'win32'): version for p in PLATFORM_ORDER}
    for folder, name in [('cli', '@kindlingai/cli'), ('kindlingai', 'kindlingai')]:
        wrapper = json.loads((root / 'npm' / folder / 'package.json').read_text())
        require(wrapper['name'] == name and wrapper['version'] == version and wrapper['optionalDependencies'] == deps,
                f'Invalid wrapper or platform pins: {name}')
    size = (root / 'release-mldsa87.pub').stat().st_size
    require(size and size % 2592 == 0 and (root / 'release.pub').stat().st_size == 32, 'Missing release key material')
    pin = (root / 'TESSERAX_VERSION').read_text().strip()
    semver(pin)
    return pin


def sums(version):
    lines = []
    for platform in PLATFORM_ORDER:
        archive = DIST / f'kindling-{version}-{platform}.tar.gz'
        with tarfile.open(archive, 'r:gz') as tar:
            binary = 'kindling.exe' if platform == 'windows-x64' else 'kindling'
            require(tar.getnames() == [binary] and tar.getmember(binary).isfile() and tar.getmember(binary).size > 0,
                    f'Unexpected contents in {archive}')
        lines.append(f'{sha256_file(archive)}  {archive.name}\n')
    return ''.join(lines).encode()


def seal(version):
    pin = check(version)
    checksum = DIST / 'SHA256SUMS'
    checksum.write_bytes(sums(version))
    metadata = dict(version=version, sha=command('git', 'rev-parse', 'HEAD'), run=os.environ['GITHUB_RUN_ID'],
                    attempt=os.environ['GITHUB_RUN_ATTEMPT'], tesserax=pin, checksums=sha256_file(checksum))
    (DIST / CANDIDATE).write_text(json.dumps(metadata, sort_keys=True) + '\n')


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def api(route, *args):
    return json.loads(command('gh', 'api', 'repos/{owner}/{repo}/' + route, *args))


def release(version):
    semver(version)
    # REST's by-tag endpoint omits drafts. gh resolves both draft and published tags.
    url = command('gh', 'release', 'view', 'v' + version, '--json', 'apiUrl', '--jq', '.apiUrl')
    doc = api('releases/' + str(int(url.rsplit('/', 1)[-1])))
    require(doc['tag_name'] == 'v' + version and 'WITHDRAWN' not in (doc['body'] or '').upper(),
            'Wrong or withdrawn release')
    return doc


def verify_assets(doc, version, staging=False):
    expected = {f'kindling-{version}-{platform}.tar.gz' for platform in PLATFORM_ORDER} | {CANDIDATE, 'SHA256SUMS'}
    actual = {a['name']: a['digest'] for a in doc['assets'] if a['state'] == 'uploaded'}
    require(len(actual) == len(doc['assets']) and actual.keys() <= expected | {CANARY}, 'Unexpected release assets')
    for name in expected & actual.keys():
        require(actual[name] == 'sha256:' + sha256_file(DIST / name), f'Conflicting release asset: {name}')
    missing = expected - actual.keys()
    require((staging and doc['draft'] and CANARY not in actual) or not missing, 'Incomplete published release')
    return sorted(missing)


def publish(version):
    doc = release(version)
    require(doc['draft'] or doc['prerelease'], 'Cannot restage stable')
    missing = verify_assets(doc, version, staging=True)
    if missing:
        subprocess.run(['gh', 'release', 'upload', 'v' + version, *[DIST / name for name in missing]], check=True)
        verify_assets(release(version), version)
    if doc['draft']:
        api(f"releases/{doc['id']}", '-X', 'PATCH', '-F', 'draft=false', '-F', 'prerelease=true', '-f', 'make_latest=false')
    doc = release(version)
    require(not doc['draft'] and doc['prerelease'], 'Expected a non-default prerelease')
    verify_assets(doc, version)


if __name__ == '__main__':
    mode = sys.argv[1]
    if mode == 'check':
        check(json.loads(Path('.release-please-manifest.json').read_text())['.'])
    elif mode == 'seal':
        seal(os.environ['VERSION'])
    elif mode == 'publish':
        publish(os.environ['VERSION'])
    else:
        raise SystemExit('Expected check, seal or publish')
