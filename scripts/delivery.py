"""Resolve one release and correlate every channel write to a signed result."""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError

from candidate import (CANARY, CANDIDATE, DIST, api, check, command, release, require,
                       semver, sha256_file, sums, verify_assets)
from r2_release import BASE_DOWNLOAD_URL, ML_DSA_87_SIG_PREFIX, _download_to_file, verify_signature


def signed(path, version=None):
    with tempfile.TemporaryDirectory() as tmp:
        body, sig = Path(tmp) / 'document', Path(tmp) / 'signature'
        for dest, suffix in [(body, ''), (sig, '.sig')]:
            _download_to_file(f'{BASE_DOWNLOAD_URL}/{path}{suffix}', dest)
        key = 'release-mldsa87.pub' if sig.read_text().startswith(ML_DSA_87_SIG_PREFIX) else 'release.pub'
        verify_signature(Path(key), body, sig, expect_version=version)
        return json.loads(body.read_bytes()), sha256_file(body)


def receipt(record, phase):
    request = dict(record, phase=phase)
    version = record['version']
    require(record['request'].isdecimal() and record['attempt'].isdecimal(), 'Invalid receipt identity')
    name = f"{phase}-{record['request']}-{record['attempt']}.json"
    result, _ = signed(f'{version}/receipts/{name}')
    manifest, digest = signed(f'{version}/manifest.json', version)
    require(result == dict(request=request, result='success', manifest=digest), 'Wrong signed delivery receipt')
    require(manifest['tesserax_version'] == json.loads((DIST / CANDIDATE).read_text())['tesserax'],
            'Wrong Tesserax pin')
    if phase != 'prepare':
        require(signed(f'{phase}/manifest.json', version)[1] == digest, f'{phase} manifest differs from staged bytes')
    return digest


def dispatch(record, phase):
    payload = dict(event_type='cli-r2-publish', client_payload=dict(record, phase=phase))
    subprocess.run(['gh', 'api', 'repos/kindlingai/kindling-private/dispatches', '--input', '-'],
                   input=json.dumps(payload), text=True, check=True)
    deadline = time.monotonic() + 1200
    while True:
        try:
            digest = receipt(record, phase)
            print(f'Confirmed signed {phase} manifest {digest}')
            return
        except HTTPError as error:
            if error.code != 404 or time.monotonic() >= deadline:
                raise
            time.sleep(10)


def successful(run_id, workflow, job):
    require(run_id.isdecimal(), 'Invalid run ID')
    route = f'actions/runs/{run_id}'
    run = api(route)
    require(run['path'] == f'.github/workflows/{workflow}.yml' and run['head_branch'] == 'main' and
            run['head_repository']['full_name'] == os.environ['GITHUB_REPOSITORY'] and
            run['event'] in ('workflow_dispatch', 'push' if workflow == 'release' else 'workflow_run') and
            run['conclusion'] == 'success', f'Untrusted {workflow} run')
    jobs = api(route + '/jobs?per_page=100')['jobs']
    require(any(j['name'] == job and j['conclusion'] == 'success' for j in jobs), f'Missing successful {job}')


def latest():
    tag = api('releases/latest')['tag_name']
    require(tag.startswith('v'), 'Unexpected latest release tag')
    semver(tag[1:])
    return tag[1:]


def check_transition(channel, version, previous, github_latest):
    require(semver(version) > semver(previous), 'Expected a forward release')
    permitted = {previous} if channel == 'canary' else {previous, version}
    require(github_latest in permitted, 'Unexpected prior default; reconcile first')


def resolve(channel, version):
    semver(version)
    tag = 'v' + version
    doc = release(version)
    require(not doc['draft'] and (doc['prerelease'] or channel == 'stable'), 'Candidate is not published for this channel')
    sha = command('scripts/release-guard.sh', 'resolve', tag)
    subprocess.run(['gh', 'release', 'download', tag, '--dir', DIST], check=True)
    verify_assets(doc, version)
    meta = json.loads((DIST / CANDIDATE).read_text())
    require(meta['sha'] == sha and meta['version'] == version and meta['checksums'] == sha256_file(DIST / 'SHA256SUMS')
            and (DIST / 'SHA256SUMS').read_bytes() == sums(version), 'Candidate identity or checksums differ')
    if os.getenv('BUILD_RUN'):
        require(meta['run'] == os.environ['BUILD_RUN'], 'Candidate belongs to another build')
    successful(meta['run'], 'release', 'Publish GitHub Release')
    identity = dict(version=version, sha=sha, digest=sha256_file(DIST / CANDIDATE))
    # The writer checks the destination in storage and can repair an interrupted
    # signature/pointer pair. Require the other channel's signature even on retry.
    if channel == 'canary':
        previous = signed('stable/manifest.json')[0]['version']
    else:
        require(channel == 'stable', 'Unknown channel')
        proof = json.loads((DIST / CANARY).read_text())
        require(all(proof[k] == v for k, v in identity.items()), 'Canary identity differs')
        successful(proof['request'], 'npm-publish', 'Canary verified')
        receipt(proof, 'canary')
        previous = proof['previous']
    check_transition(channel, version, previous, latest())
    record = dict(identity, previous=previous, request=os.environ['GITHUB_RUN_ID'], attempt=os.environ['GITHUB_RUN_ATTEMPT'])
    with open(os.environ['GITHUB_OUTPUT'], 'a') as out:
        print(f'sha={sha}\nprevious={previous}\nrecord={json.dumps(record)}', file=out)
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as out:
        print(f"### {channel}: {previous} → {version}\n\nCommit `{sha}` · Candidate `{identity['digest']}`", file=out)


def download_verified(channel, record):
    version = record['version']
    doc = release(version)
    subprocess.run(['gh', 'release', 'download', 'v' + version, '--dir', DIST], check=True)
    verify_assets(doc, version)
    require(sha256_file(DIST / CANDIDATE) == record['digest'], 'Candidate changed')
    meta = json.loads((DIST / CANDIDATE).read_text())
    require(sha256_file(DIST / 'SHA256SUMS') == meta['checksums'], 'Checksums changed')
    receipt(record, channel)
    if channel == 'canary':
        require(doc['prerelease'] and latest() == record['previous'] and
                signed('stable/manifest.json')[0]['version'] == record['previous'], 'Default changed during canary')
    return doc


def finish(channel, record):
    version = record['version']
    doc = download_verified(channel, record)
    if channel == 'stable':
        require(latest() in (record['previous'], version), 'Latest changed during Promote')
        api(f"releases/{doc['id']}", '-X', 'PATCH', '-F', 'prerelease=false', '-f', 'make_latest=true')
        require(not release(version)['prerelease'] and latest() == version, 'GitHub latest did not advance')
    else:
        path = DIST / CANARY
        if path.exists():
            prior = json.loads(path.read_text())
            require(all(prior[k] == record[k] for k in ('version', 'sha', 'digest', 'previous')), 'Conflicting proof')
            receipt(prior, 'canary')
            if prior['request'] != record['request']:
                successful(prior['request'], 'npm-publish', 'Canary verified')
        else:
            path.write_text(json.dumps(record, sort_keys=True) + '\n')
            subprocess.run(['gh', 'release', 'upload', 'v' + version, path], check=True)
        require(any(a['name'] == CANARY and a['digest'] == 'sha256:' + sha256_file(path)
                    for a in release(version)['assets']), 'Missing verified canary proof')


if __name__ == '__main__':
    mode = sys.argv[1]
    if mode == 'resolve':
        resolve(os.environ['CHANNEL'], os.environ['VERSION'])
    elif mode == 'source':
        meta = json.loads((DIST / CANDIDATE).read_text())
        require(check(meta['version'], Path('source')) == meta['tesserax'], 'Source pin differs')
    elif mode == 'check-canary':
        download_verified('canary', json.loads(os.environ['RECORD']))
    elif mode == 'finish':
        finish(os.environ['CHANNEL'], json.loads(os.environ['RECORD']))
    elif mode in ('canary', 'prepare', 'stable'):
        dispatch(json.loads(os.environ['RECORD']), mode)
    else:
        raise SystemExit('Unknown delivery phase')
