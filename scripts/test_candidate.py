import contextlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import candidate
import delivery
import r2_release as r2


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(contextlib.chdir(self.root))

    def test_metadata_disagreement(self):
        version = '0.4.8'
        Path('Cargo.toml').write_text('[package]\nname="kindling"\nversion="0.4.8"')
        Path('Cargo.lock').write_text('[[package]]\nname="kindling"\nversion="0.4.8"')
        Path('.release-please-manifest.json').write_text('{".": "0.4.8"}')
        Path('TESSERAX_VERSION').write_text('0.7.6')
        Path('release.pub').write_bytes(bytes(32))
        Path('release-mldsa87.pub').write_bytes(bytes(2592))
        deps = {f'@kindlingai/cli-{p}': version for p in ('linux-x64', 'linux-arm64', 'win32-x64', 'darwin-arm64')}
        for folder, name in [('cli', '@kindlingai/cli'), ('kindlingai', 'kindlingai')]:
            path = Path('npm', folder, 'package.json')
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps(dict(name=name, version=version, optionalDependencies=deps)))
        self.assertEqual(candidate.check(version), '0.7.6')
        for file in [Path('Cargo.lock'), Path('Cargo.toml'), Path('.release-please-manifest.json'),
                     Path('npm/cli/package.json'), Path('npm/kindlingai/package.json')]:
            before = file.read_text()
            file.write_text(before.replace(version, '0.4.7', 1))
            with self.assertRaises(SystemExit):
                candidate.check(version)
            file.write_text(before)
        deps['@kindlingai/cli-linux-arm64'] = '0.4.7'
        path.write_text(json.dumps(dict(name='kindlingai', version=version, optionalDependencies=deps)))
        with self.assertRaises(SystemExit):
            candidate.check(version)

    def test_resume_uploads_only_missing_assets_and_reject_replacement(self):
        dist = Path('dist')
        dist.mkdir()
        Path('binary').write_bytes(b'candidate')
        for platform in r2.PLATFORM_ORDER:
            r2.package_release('0.4.8', platform, Path('binary'), dist)
        (dist / 'SHA256SUMS').write_bytes(candidate.sums('0.4.8'))
        (dist / candidate.CANDIDATE).write_text('{}')
        assets = [dict(name=p.name, state='uploaded', digest='sha256:' + r2.sha256_file(p)) for p in dist.iterdir()]
        doc = dict(assets=assets, draft=True)
        missing = assets.pop()
        self.assertEqual(candidate.verify_assets(doc, '0.4.8', staging=True), [missing['name']])
        with self.assertRaises(SystemExit):
            candidate.verify_assets(doc, '0.4.8')
        assets.append(missing)
        self.assertEqual(candidate.verify_assets(doc, '0.4.8'), [])
        assets[0]['digest'] = 'sha256:' + '0' * 64
        with self.assertRaises(SystemExit):
            candidate.verify_assets(doc, '0.4.8', staging=True)
        r2._write_release_tarball(dist / 'kindling-0.4.8-linux-x64.tar.gz', [('other', Path('binary'))])
        with self.assertRaises(SystemExit):
            candidate.sums('0.4.8')

    def test_replay_and_prior_default(self):
        for channel in ('canary', 'stable'):
            delivery.check_transition(channel, '0.4.10', '0.4.9', '0.4.9')
            for version, default in [('0.4.8', '0.4.9'), ('0.4.9', '0.4.9'), ('0.4.10', '0.5.0'),
                                     ('0.4.10-canary', '0.4.9')]:
                with self.assertRaises(SystemExit):
                    delivery.check_transition(channel, version, '0.4.9', default)
        delivery.check_transition('stable', '0.4.10', '0.4.9', '0.4.10')
        with self.assertRaises(SystemExit):
            delivery.check_transition('canary', '0.4.10', '0.4.9', '0.4.10')

    def test_signed_receipt_requires_matching_attempt_manifest_and_channel(self):
        self.enterContext(patch.object(delivery, 'BASE_DOWNLOAD_URL', self.root.as_uri()))
        key = Path('key.pem')
        subprocess.run(['openssl', 'genpkey', '-algorithm', 'ED25519', '-out', key], check=True)
        public = subprocess.check_output(['openssl', 'pkey', '-in', key, '-pubout', '-outform', 'DER'])
        Path('release.pub').write_bytes(public[-32:])

        def sign(path, data):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(data))
            r2.sign_manifest_file(key, path, Path(str(path) + '.sig'))

        record = dict(version='0.4.8', previous='0.4.7', sha='a' * 40, digest='b' * 64, request='67', attempt='2')
        Path('dist').mkdir()
        Path('dist/cli-candidate.json').write_text('{"tesserax":"0.7.6"}')
        manifest = dict(version='0.4.8', tesserax_version='0.7.6')
        staged, channel = Path('0.4.8/manifest.json'), Path('canary/manifest.json')
        sign(staged, manifest)
        sign(channel, manifest)
        digest = r2.sha256_file(staged)
        proof = Path('0.4.8/receipts/canary-67-2.json')
        sign(proof, dict(request=dict(record, phase='canary'), result='success', manifest=digest))
        self.assertEqual(delivery.receipt(record, 'canary'), digest)
        for change in [dict(sha='d' * 40), dict(digest='c' * 64), dict(previous='0.4.6')]:
            with self.assertRaises(SystemExit):
                delivery.receipt(record | change, 'canary')
        sign(channel, manifest | dict(assets={}))
        with self.assertRaises(SystemExit):
            delivery.receipt(record, 'canary')
        sign(channel, manifest)
        proof.write_text(proof.read_text() + ' ')
        with self.assertRaises(SystemExit):
            delivery.receipt(record, 'canary')
        sign(proof, dict(request=dict(record, phase='canary', attempt='1'), result='success', manifest=digest))
        with self.assertRaises(SystemExit):
            delivery.receipt(record, 'canary')
