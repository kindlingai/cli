#!/usr/bin/env python3
"""Release manifest, Ed25519 verification, and Cloudflare R2 S3 helper for daemon-release.yml.

Zero external dependencies (Python 3 standard library + openssl CLI).
"""

from __future__ import annotations

import argparse
import base64
import datetime
import hashlib
import hmac
import http.client
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request

ED25519_SPKI_PREFIX = bytes.fromhex("302a300506032b6570032100")
PLATFORM_ORDER = ("linux-x64", "linux-arm64", "darwin-arm64", "windows-x64")
REQUIRED_PLATFORMS = ("linux-x64", "linux-arm64")
COMPONENT_NAMES = ("tesserax", "model-loader", "mentat", "exlr8enc", "realmark")
COMPONENT_BACKENDS = ("cuda", "rocm", "metal", "intel")
COMPONENT_VERSION_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
SAFE_BIN_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
SEMVER_RE = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+([+-][A-Za-z0-9._-]+)?$")
BASE_DOWNLOAD_URL = "https://app.kindlingai.dev/dl"
CHUNK = 1 << 20


def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def _uri_quote(s: str) -> str:
    return urllib.parse.quote(s, safe="-_.~")


class R2Client:
    """Minimal SigV4 S3 client for Cloudflare R2 (path-style addressing)."""

    def __init__(self, endpoint: str, bucket: str, access_key: str, secret_key: str, region: str = "auto"):
        self.endpoint = endpoint.rstrip("/")
        self.bucket = bucket.strip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region

    def _object_url(self, key: str) -> str:
        clean_key = key.lstrip("/")
        encoded_key = "/".join(_uri_quote(part) for part in clean_key.split("/"))
        return f"{self.endpoint}/{_uri_quote(self.bucket)}/{encoded_key}"

    def _sign_headers(
        self,
        method: str,
        url: str,
        payload_sha256: str,
        extra_headers: dict[str, str] | None = None,
    ) -> dict[str, str]:
        parsed = urllib.parse.urlsplit(url)
        now = datetime.datetime.now(datetime.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")

        headers: dict[str, str] = {k.lower(): v.strip() for k, v in (extra_headers or {}).items()}
        headers["host"] = parsed.netloc
        headers["x-amz-content-sha256"] = payload_sha256
        headers["x-amz-date"] = amz_date

        signed_names = sorted(headers)
        canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in signed_names)
        signed_headers = ";".join(signed_names)
        query = "&".join(
            sorted(
                f"{_uri_quote(k)}={_uri_quote(v)}"
                for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
            )
        )
        canonical_request = "\n".join(
            [
                method,
                parsed.path,
                query,
                canonical_headers,
                signed_headers,
                payload_sha256,
            ]
        )

        scope = f"{date_stamp}/{self.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )

        signing_key = ("AWS4" + self.secret_key).encode("utf-8")
        for part in (date_stamp, self.region, "s3", "aws4_request"):
            signing_key = hmac.new(signing_key, part.encode("utf-8"), hashlib.sha256).digest()
        signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

        headers["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )
        del headers["host"]
        return headers

    def _request(
        self,
        method: str,
        key: str,
        body: bytes | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[int, bytes]:
        url = self._object_url(key)
        parsed = urllib.parse.urlsplit(url)
        data = body if body is not None else b""
        payload_hash = hashlib.sha256(data).hexdigest()

        last_err: Exception | None = None
        for attempt in range(3):
            headers = self._sign_headers(method, url, payload_hash, extra_headers)
            conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
            conn = conn_cls(parsed.netloc, timeout=300)
            try:
                path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
                conn.request(method, path, body=data if method == "PUT" else None, headers=headers)
                resp = conn.getresponse()
                resp_body = resp.read()
                status = resp.status
            except OSError as exc:
                last_err = exc
                status = 0
                resp_body = b""
            finally:
                conn.close()

            if 200 <= status < 300:
                return status, resp_body
            if status in (0, 429) or status >= 500:
                time.sleep(2**attempt)
                continue
            raise RuntimeError(f"R2 {method} {key} failed with HTTP {status}: {resp_body[:300]!r}")

        raise RuntimeError(f"R2 {method} {key} failed after retries: {last_err}")

    def put_file(self, key: str, path: pathlib.Path, content_type: str) -> None:
        data = path.read_bytes()
        self._request(
            "PUT",
            key,
            body=data,
            extra_headers={
                "content-length": str(len(data)),
                "content-type": content_type,
            },
        )

    def get_file(self, key: str, dest: pathlib.Path) -> None:
        _, data = self._request("GET", key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)


def _write_release_tarball(tarball_path: pathlib.Path, files: list[tuple[str, pathlib.Path]]) -> None:
    tarball_path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tarball_path, mode="w:gz") as tf:
        for arcname, src_path in files:
            info = tf.gettarinfo(str(src_path), arcname=arcname)
            info.mode = 0o755
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = 0
            with src_path.open("rb") as f:
                tf.addfile(info, f)


def package_release(
    version: str,
    platform: str,
    kindling_bin: pathlib.Path,
    out_dir: pathlib.Path,
    tesserax_bin: pathlib.Path | None = None,
) -> list[pathlib.Path]:
    if not SEMVER_RE.fullmatch(version):
        raise SystemExit(f"Invalid release version: {version!r}")
    if platform not in PLATFORM_ORDER:
        raise SystemExit(f"Unsupported platform {platform!r}; expected one of {', '.join(PLATFORM_ORDER)}")
    if not kindling_bin.is_file():
        raise SystemExit(f"Kindling binary not found: {kindling_bin}")
    if tesserax_bin is not None and not tesserax_bin.is_file():
        raise SystemExit(f"Tesserax binary not found: {tesserax_bin}")

    created: list[pathlib.Path] = []
    exe = ".exe" if platform == "windows-x64" else ""
    slim_path = out_dir / f"kindling-{version}-{platform}.tar.gz"
    _write_release_tarball(slim_path, [(f"kindling{exe}", kindling_bin)])
    created.append(slim_path)
    print(f"{sha256_file(slim_path)}  {slim_path.name}")

    if tesserax_bin is not None:
        bundled_path = out_dir / f"kindling-{version}-{platform}-bundled.tar.gz"
        _write_release_tarball(
            bundled_path,
            [(f"kindling{exe}", kindling_bin), (f"tesserax{exe}", tesserax_bin)],
        )
        created.append(bundled_path)
        print(f"{sha256_file(bundled_path)}  {bundled_path.name}")

    return created


def build_manifest(
    version: str,
    tesserax_version: str,
    dist_dir: pathlib.Path,
    out_path: pathlib.Path,
    base_url: str,
    bundled_out_path: pathlib.Path | None = None,
    prefer_bundled: bool = False,
) -> None:
    if not SEMVER_RE.fullmatch(version):
        raise SystemExit(f"Invalid release version: {version!r}")
    if not SEMVER_RE.fullmatch(tesserax_version):
        raise SystemExit(f"Invalid tesserax version: {tesserax_version!r}")

    assets: dict[str, dict[str, str]] = {}
    bundled_assets: dict[str, dict[str, str]] = {}
    base = base_url.rstrip("/")
    for plat in PLATFORM_ORDER:
        if not prefer_bundled or plat == "windows-x64":
            tarball = dist_dir / f"kindling-{version}-{plat}.tar.gz"
            if tarball.is_file():
                assets[plat] = {
                    "url": f"{base}/{version}/{tarball.name}",
                    "sha256": sha256_file(tarball),
                }
        bundled = dist_dir / f"kindling-{version}-{plat}-bundled.tar.gz"
        if bundled.is_file():
            bundled_assets[plat] = {
                "url": f"{base}/{version}/{bundled.name}",
                "sha256": sha256_file(bundled),
            }

    if prefer_bundled:
        # Windows never bundles tesserax
        missing_bundled = [p for p in PLATFORM_ORDER if p != "windows-x64" and p not in bundled_assets]
        if missing_bundled:
            raise SystemExit(
                f"Missing required bundled platform tarballs in {dist_dir}: {', '.join(missing_bundled)}"
            )
        selected_assets = bundled_assets | assets
    else:
        missing = [p for p in REQUIRED_PLATFORMS if p not in assets]
        if missing:
            raise SystemExit(f"Missing required platform tarballs in {dist_dir}: {', '.join(missing)}")
        selected_assets = assets

    manifest: dict[str, object] = {
        "version": version,
        "tesserax_version": tesserax_version,
        "assets": selected_assets,
    }
    if bundled_assets:
        manifest["bundled_assets"] = bundled_assets
    out_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    if bundled_out_path is not None:
        missing_bundled = [p for p in REQUIRED_PLATFORMS if p not in bundled_assets]
        if missing_bundled:
            raise SystemExit(
                f"Missing required bundled tarballs in {dist_dir}: {', '.join(missing_bundled)}"
            )
        bundled_manifest = {
            "version": version,
            "tesserax_version": tesserax_version,
            "assets": bundled_assets,
        }
        bundled_out_path.write_text(json.dumps(bundled_manifest, indent=2) + "\n", encoding="utf-8")


ML_DSA_87_PUBKEY_LEN = 2592
ML_DSA_87_SIG_PREFIX = "ml-dsa-87:"


def _release_sign_cmd() -> list[str]:
    repo_root = pathlib.Path(__file__).resolve().parent.parent
    for profile in ("release", "debug"):
        candidate = repo_root / "target" / profile / "release-sign"
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return [str(candidate)]
    return [
        "cargo",
        "run",
        "--quiet",
        "--locked",
        "--manifest-path",
        str(repo_root / "Cargo.toml"),
        "--bin",
        "release-sign",
        "--",
    ]


def verify_signature(
    pubkey_path: pathlib.Path,
    manifest_path: pathlib.Path,
    sig_path: pathlib.Path,
    expect_version: str | None = None,
    expect_name: str | None = None,
) -> None:
    raw_pub = pubkey_path.read_bytes()
    sig_b64 = sig_path.read_text(encoding="utf-8").strip()

    if sig_b64.startswith(ML_DSA_87_SIG_PREFIX) or (
        len(raw_pub) > 0 and len(raw_pub) % ML_DSA_87_PUBKEY_LEN == 0
    ):
        cmd = [
            *_release_sign_cmd(),
            "verify",
            "--manifest",
            str(manifest_path),
            "--sig",
            str(sig_path),
            "--mldsa87-pubkey",
            str(pubkey_path),
        ]
        if expect_version is not None:
            cmd.extend(["--expect-version", expect_version])
        if expect_name is not None:
            cmd.extend(["--expect-name", expect_name])
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0:
            raise SystemExit(
                f"Manifest ML-DSA-87 signature verification failed: {(res.stderr or res.stdout).strip()}"
            )
        return

    if len(raw_pub) != 32:
        raise SystemExit(
            f"Expected 32-byte raw Ed25519 or {ML_DSA_87_PUBKEY_LEN}-byte ML-DSA-87 pubkey at {pubkey_path}, got {len(raw_pub)} bytes"
        )

    raw_sig = base64.b64decode(sig_b64, validate=True)
    if len(raw_sig) != 64:
        raise SystemExit(f"Expected 64-byte raw Ed25519 signature, got {len(raw_sig)} bytes")

    manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
    if expect_name is not None and manifest_data.get("name") != expect_name:
        raise SystemExit(
            f"Manifest name mismatch: expected {expect_name!r}, got {manifest_data.get('name')!r}"
        )
    if expect_version is not None and manifest_data.get("version") != expect_version:
        raise SystemExit(
            f"Manifest version mismatch: expected {expect_version!r}, got {manifest_data.get('version')!r}"
        )

    with tempfile.TemporaryDirectory() as td:
        td_path = pathlib.Path(td)
        pub_der = td_path / "release.der"
        pub_pem = td_path / "release.pem"
        sig_raw = td_path / "manifest.sig.raw"
        pub_der.write_bytes(ED25519_SPKI_PREFIX + raw_pub)
        sig_raw.write_bytes(raw_sig)

        subprocess.run(
            ["openssl", "pkey", "-pubin", "-inform", "DER", "-in", str(pub_der), "-out", str(pub_pem)],
            check=True,
            capture_output=True,
        )
        res = subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-verify",
                "-pubin",
                "-inkey",
                str(pub_pem),
                "-rawin",
                "-in",
                str(manifest_path),
                "-sigfile",
                str(sig_raw),
            ],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            raise SystemExit(
                f"Manifest Ed25519 signature verification failed: {(res.stderr or res.stdout).strip()}"
            )


def sign_manifest_file(signing_key_path: pathlib.Path, manifest_path: pathlib.Path, sig_path: pathlib.Path) -> None:
    key_text = signing_key_path.read_text(encoding="utf-8").strip()
    if "BEGIN " not in key_text and len(key_text) == 64:
        subprocess.run(
            [
                *_release_sign_cmd(),
                "sign",
                "--in",
                str(manifest_path),
                "--out",
                str(sig_path),
                "--seed-file",
                str(signing_key_path),
            ],
            check=True,
        )
        return

    with tempfile.TemporaryDirectory() as td:
        sig_raw = pathlib.Path(td) / "manifest.json.sig.raw"
        subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-sign",
                "-rawin",
                "-inkey",
                str(signing_key_path),
                "-in",
                str(manifest_path),
                "-out",
                str(sig_raw),
            ],
            check=True,
        )
        sig_b64 = base64.b64encode(sig_raw.read_bytes()).decode("ascii")
        sig_path.write_text(sig_b64 + "\n", encoding="utf-8")


def _validate_component_key(key: str, platform_only: bool = False) -> None:
    platform_keys = set(PLATFORM_ORDER)
    backend_keys = {f"{plat}-{be}" for plat in PLATFORM_ORDER for be in COMPONENT_BACKENDS}
    if platform_only:
        if key not in platform_keys:
            raise SystemExit(
                f"Invalid platform-only component asset key {key!r}; expected one of {', '.join(PLATFORM_ORDER)}"
            )
        return
    if key != "any" and key not in platform_keys and key not in backend_keys:
        raise SystemExit(
            f"Invalid component asset key {key!r}; expected 'any', <platform>, or <platform>-<backend>"
        )


def _download_to_file(url: str, dest: pathlib.Path) -> None:
    req = urllib.request.Request(url, headers={"User-Agent": "kindling-r2-release/1"})
    with urllib.request.urlopen(req, timeout=300) as resp, dest.open("wb") as out:
        shutil.copyfileobj(resp, out, length=CHUNK)


def _extract_binary_from_tarball(tarball_path: pathlib.Path, bin_name: str, dest: pathlib.Path) -> None:
    with tarfile.open(tarball_path, mode="r:gz") as tf:
        matched: tarfile.TarInfo | None = None
        for member in tf.getmembers():
            if not member.isfile():
                continue
            parts = pathlib.PurePosixPath(member.name).parts
            if any(p in ("..", "/") for p in parts):
                continue
            if parts and parts[-1] == bin_name:
                matched = member
                break
        if matched is None:
            raise SystemExit(f"Binary {bin_name!r} not found in tarball {tarball_path}")
        src = tf.extractfile(matched)
        if src is None:
            raise SystemExit(f"Failed to read {bin_name!r} from tarball {tarball_path}")
        with src, dest.open("wb") as out:
            shutil.copyfileobj(src, out, length=CHUNK)


def _hash_binaries_in_tarball(tarball_path: pathlib.Path, target_files: list[str]) -> dict[str, str]:
    found: dict[str, str] = {}
    wanted = set(target_files)
    with tarfile.open(tarball_path, mode="r:gz") as tf:
        for member in tf.getmembers():
            if not member.isfile():
                continue
            parts = pathlib.PurePosixPath(member.name).parts
            if any(p in ("..", "/") for p in parts):
                raise SystemExit(f"Unsafe path in tarball {tarball_path}: {member.name!r}")
            if parts and parts[-1] in wanted:
                name = parts[-1]
                if name in found:
                    raise SystemExit(f"Duplicate binary {name!r} in tarball {tarball_path}")
                src = tf.extractfile(member)
                if src is None:
                    raise SystemExit(f"Failed to read {name!r} from tarball {tarball_path}")
                h = hashlib.sha256()
                with src:
                    while chunk := src.read(CHUNK):
                        h.update(chunk)
                found[name] = h.hexdigest()
    missing = [f for f in target_files if f not in found]
    if missing:
        raise SystemExit(f"Tarball {tarball_path} missing expected binaries: {', '.join(missing)}")
    return found


def _top_level_dlls(tarball_path: pathlib.Path) -> list[str]:
    with tarfile.open(tarball_path, mode="r:gz") as tf:
        names = {
            m.name.removeprefix("./")
            for m in tf.getmembers()
            if m.isfile() and "/" not in m.name.removeprefix("./") and m.name.lower().endswith(".dll")
        }
    return sorted(names)


def publish_component(
    name: str,
    version: str,
    asset_specs: list[str],
    bin_name: str | None,
    base_url: str,
    signing_key_file: pathlib.Path | None,
    public_key_file: pathlib.Path,
    dry_run: bool,
    platform_only: bool = False,
    files: list[str] | None = None,
    preserve_archive: bool = False,
    channel: str | None = None,
) -> None:
    if name not in COMPONENT_NAMES:
        raise SystemExit(f"Unsupported component name: {name!r} (expected one of {', '.join(COMPONENT_NAMES)})")
    if channel is not None and channel not in ("none", "stable", "canary"):
        raise SystemExit(f"Unsupported component channel: {channel!r} (expected none, stable, or canary)")
    if not COMPONENT_VERSION_RE.fullmatch(version) or version in (".", "..") or ".." in version:
        raise SystemExit(f"Invalid component version: {version!r}")

    default_bin = "ripal.py" if name == "realmark" else name
    resolved_bin = bin_name or default_bin
    if not SAFE_BIN_RE.fullmatch(resolved_bin) or resolved_bin in (".", "..") or ".." in resolved_bin:
        raise SystemExit(f"Invalid component binary name: {resolved_bin!r}")

    resolved_files: list[str] = []
    if files:
        for f in files:
            f = f.strip()
            if not SAFE_BIN_RE.fullmatch(f) or f in (".", "..") or ".." in f:
                raise SystemExit(f"Invalid component file name: {f!r}")
            if f not in resolved_files:
                resolved_files.append(f)
        if resolved_bin not in resolved_files:
            resolved_files.insert(0, resolved_bin)

    if not asset_specs:
        raise SystemExit("At least one --asset KEY=URL is required")

    if not dry_run and signing_key_file is None:
        raise SystemExit("--signing-key-file is required unless --dry-run is set")

    parsed_assets: list[tuple[str, str]] = []
    seen_keys: set[str] = set()
    for spec in asset_specs:
        if "=" not in spec:
            raise SystemExit(f"Invalid --asset value {spec!r}; expected KEY=URL")
        key, src = spec.split("=", 1)
        key = key.strip()
        src = src.strip()
        _validate_component_key(key, platform_only=platform_only)
        if not src:
            raise SystemExit(f"Empty asset source for {key}")
        if key in seen_keys:
            raise SystemExit(f"Duplicate asset key: {key}")
        seen_keys.add(key)
        parsed_assets.append((key, src))

    base = base_url.rstrip("/")

    with tempfile.TemporaryDirectory() as td:
        td_path = pathlib.Path(td)
        download_cache: dict[str, pathlib.Path] = {}
        uploads: list[tuple[str, pathlib.Path, str]] = []
        manifest_assets: dict[str, dict[str, object]] = {}

        for idx, (key, src) in enumerate(parsed_assets):
            is_http = src.startswith("https://") or src.startswith("http://")
            if is_http:
                if src not in download_cache:
                    dl_path = td_path / f"dl-{idx}"
                    _download_to_file(src, dl_path)
                    download_cache[src] = dl_path
                raw_source = download_cache[src]
                src_path_part = urllib.parse.urlsplit(src).path
            else:
                raw_source = pathlib.Path(src)
                if not raw_source.is_file():
                    raise SystemExit(f"Local asset file not found: {src}")
                src_path_part = raw_source.name

            is_tarball = src_path_part.endswith(".tar.gz") or src_path_part.endswith(".tgz")
            win = key.startswith("windows-")
            key_bin = resolved_bin + ".exe" if win and "." not in resolved_bin else resolved_bin
            key_files = [f + ".exe" if win and "." not in f else f for f in resolved_files] or [key_bin]
            if win and is_tarball:
                # runtime DLLs shipped beside the exe
                for dll in _top_level_dlls(raw_source):
                    if not SAFE_BIN_RE.fullmatch(dll):
                        raise SystemExit(f"Invalid DLL name in {src_path_part}: {dll!r}")
                    if dll not in key_files:
                        key_files.append(dll)
            keep_tarball = is_tarball and (preserve_archive or len(key_files) > 1)
            asset_entry: dict[str, object]

            if keep_tarball:
                file_hashes = _hash_binaries_in_tarball(raw_source, key_files)
                if not is_http:
                    archive_name = f"{name}-{version}-{key}.tar.gz"
                    r2_key = f"components/{name}/{version}/{key}/{archive_name}"
                    uploads.append((r2_key, raw_source, "application/gzip"))
                    asset_url = f"{base}/{r2_key}"
                else:
                    asset_url = src
                asset_entry = {
                    "url": asset_url,
                    "sha256": sha256_file(raw_source),
                    "bin": key_bin,
                    "format": "tar.gz",
                    "files": key_files,
                    "file_sha256s": file_hashes,
                }
            elif is_tarball:
                extracted = td_path / f"bin-{key}"
                _extract_binary_from_tarball(raw_source, key_bin, extracted)
                final_bin_path = extracted
                r2_bin_key = f"components/{name}/{version}/{key}/{key_bin}"
                uploads.append((r2_bin_key, final_bin_path, "application/octet-stream"))
                asset_url = f"{base}/{r2_bin_key}"
                asset_entry = {
                    "url": asset_url,
                    "sha256": sha256_file(final_bin_path),
                    "bin": key_bin,
                }
            elif not is_http:
                final_bin_path = raw_source
                r2_bin_key = f"components/{name}/{version}/{key}/{key_bin}"
                uploads.append((r2_bin_key, final_bin_path, "application/octet-stream"))
                asset_url = f"{base}/{r2_bin_key}"
                asset_entry = {
                    "url": asset_url,
                    "sha256": sha256_file(final_bin_path),
                    "bin": key_bin,
                }
            else:
                final_bin_path = raw_source
                asset_url = src
                asset_entry = {
                    "url": asset_url,
                    "sha256": sha256_file(final_bin_path),
                    "bin": key_bin,
                }

            manifest_assets[key] = asset_entry

        manifest = {
            "name": name,
            "version": version,
            "assets": manifest_assets,
        }
        manifest_path = td_path / "manifest.json"
        sig_path = td_path / "manifest.json.sig"
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

        if signing_key_file is not None:
            sign_manifest_file(signing_key_file, manifest_path, sig_path)
            verify_signature(
                public_key_file,
                manifest_path,
                sig_path,
                expect_version=version,
                expect_name=name,
            )

        ptr_path: pathlib.Path | None = None
        ptr_sig_path: pathlib.Path | None = None
        if channel in ("stable", "canary"):
            ptr = {"name": name, "version": version}
            ptr_path = td_path / f"{channel}.json"
            ptr_sig_path = td_path / f"{channel}.json.sig"
            ptr_path.write_text(json.dumps(ptr, indent=2) + "\n", encoding="utf-8")
            if signing_key_file is not None:
                sign_manifest_file(signing_key_file, ptr_path, ptr_sig_path)
                verify_signature(
                    public_key_file,
                    ptr_path,
                    ptr_sig_path,
                    expect_version=version,
                    expect_name=name,
                )

        if dry_run:
            print(manifest_path.read_text(encoding="utf-8"), end="")
            if ptr_path is not None:
                print(ptr_path.read_text(encoding="utf-8"), end="")
            return

        client = client_from_env()
        # Upload extracted/local binaries first so manifest URLs are never dangling.
        for r2_key, file_path, content_type in uploads:
            client.put_file(r2_key, file_path, content_type)
            print(f"Uploaded {file_path.name} -> {r2_key}")

        prefix = f"components/{name}/{version}"
        client.put_file(f"{prefix}/manifest.json.sig", sig_path, "text/plain; charset=utf-8")
        client.put_file(f"{prefix}/manifest.json", manifest_path, "application/json")
        print(f"Published {prefix}/manifest.json ({len(manifest_assets)} assets)")
        if ptr_path is not None and ptr_sig_path is not None and channel in ("stable", "canary"):
            client.put_file(f"components/{name}/{channel}.json.sig", ptr_sig_path, "text/plain; charset=utf-8")
            client.put_file(f"components/{name}/{channel}.json", ptr_path, "application/json")
            print(f"Published components/{name}/{channel}.json -> {version}")
        print(manifest_path.read_text(encoding="utf-8"), end="")


def client_from_env() -> R2Client:
    endpoint = os.environ.get("R2_ENDPOINT", "").strip()
    bucket = os.environ.get("R2_BUCKET", "").strip()
    access_key = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    secret_key = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    if not all([endpoint, bucket, access_key, secret_key]):
        raise SystemExit("R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY_ID, and R2_SECRET_ACCESS_KEY must be set")
    return R2Client(endpoint, bucket, access_key, secret_key)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_pkg = sub.add_parser(
        "package",
        help="Package slim kindling-<ver>-<platform>.tar.gz and optional legacy bundled tarball",
    )
    p_pkg.add_argument("--version", required=True)
    p_pkg.add_argument("--platform", required=True, choices=PLATFORM_ORDER)
    p_pkg.add_argument("--kindling", type=pathlib.Path, required=True)
    p_pkg.add_argument("--tesserax", type=pathlib.Path, default=None)
    p_pkg.add_argument("--out-dir", type=pathlib.Path, required=True)

    p_manifest = sub.add_parser("manifest", help="Generate manifest.json from built tarballs")
    p_manifest.add_argument("--version", required=True)
    p_manifest.add_argument("--tesserax-version", required=True)
    p_manifest.add_argument("--dist-dir", type=pathlib.Path, required=True)
    p_manifest.add_argument("--out", type=pathlib.Path, required=True)
    p_manifest.add_argument("--bundled-out", type=pathlib.Path, default=None)
    p_manifest.add_argument(
        "--prefer-bundled",
        action="store_true",
        help="Use -bundled.tar.gz tarballs for manifest.json assets across all platforms",
    )
    p_manifest.add_argument("--base-url", default=BASE_DOWNLOAD_URL)

    p_verify = sub.add_parser("verify-sig", help="Verify manifest.json.sig against ML-DSA-87 or legacy Ed25519 pubkey")
    p_verify.add_argument("--pubkey", type=pathlib.Path, required=True)
    p_verify.add_argument("--manifest", type=pathlib.Path, required=True)
    p_verify.add_argument("--sig", type=pathlib.Path, required=True)
    p_verify.add_argument("--expect-version", default=None)

    p_put = sub.add_parser("put", help="Upload a file to R2")
    p_put.add_argument("--key", required=True)
    p_put.add_argument("--file", type=pathlib.Path, required=True)
    p_put.add_argument("--content-type", default="application/octet-stream")

    p_get = sub.add_parser("get", help="Download a file from R2")
    p_get.add_argument("--key", required=True)
    p_get.add_argument("--out", type=pathlib.Path, required=True)

    repo_root = pathlib.Path(__file__).resolve().parent.parent
    mldsa_pubkey = repo_root / "release-mldsa87.pub"
    default_pubkey = mldsa_pubkey if (mldsa_pubkey.is_file() and mldsa_pubkey.stat().st_size > 0) else (repo_root / "release.pub")
    p_comp = sub.add_parser("component", help="Build, sign, verify, and upload a component manifest to R2")
    p_comp.add_argument("--name", required=True, choices=COMPONENT_NAMES)
    p_comp.add_argument("--version", required=True)
    p_comp.add_argument("--asset", action="append", required=True, help="Asset mapping KEY=URL (or local path)")
    p_comp.add_argument("--bin", default=None, help="Executable filename inside manifest/tarball (defaults to --name)")
    p_comp.add_argument(
        "--file",
        dest="files",
        action="append",
        default=None,
        help="Additional executable filename to extract from a .tar.gz component archive (repeatable)",
    )
    p_comp.add_argument(
        "--platform-only",
        action="store_true",
        help="Require platform-only asset keys (linux-x64, linux-arm64, darwin-arm64, windows-x64) without backend suffix",
    )
    p_comp.add_argument(
        "--preserve-archive",
        action="store_true",
        help="Keep .tar.gz archive format in component manifest instead of extracting a single raw binary",
    )
    p_comp.add_argument("--base-url", default=BASE_DOWNLOAD_URL)
    p_comp.add_argument("--signing-key-file", type=pathlib.Path, default=None)
    p_comp.add_argument("--public-key-file", type=pathlib.Path, default=default_pubkey)
    p_comp.add_argument(
        "--channel",
        choices=("none", "stable", "canary"),
        default="none",
        help="Also sign and publish components/<name>/<channel>.json{,.sig} channel pointer",
    )
    p_comp.add_argument("--dry-run", action="store_true")

    args = parser.parse_args(argv)
    if args.cmd == "package":
        package_release(args.version, args.platform, args.kindling, args.out_dir, args.tesserax)
    elif args.cmd == "manifest":
        build_manifest(
            args.version,
            args.tesserax_version,
            args.dist_dir,
            args.out,
            args.base_url,
            bundled_out_path=args.bundled_out,
            prefer_bundled=args.prefer_bundled,
        )
    elif args.cmd == "verify-sig":
        verify_signature(args.pubkey, args.manifest, args.sig, args.expect_version)
    elif args.cmd == "put":
        client_from_env().put_file(args.key, args.file, args.content_type)
        print(f"Uploaded {args.file} -> {args.key}")
    elif args.cmd == "get":
        client_from_env().get_file(args.key, args.out)
        print(f"Downloaded {args.key} -> {args.out}")
    elif args.cmd == "component":
        publish_component(
            name=args.name,
            version=args.version,
            asset_specs=args.asset,
            bin_name=args.bin,
            base_url=args.base_url,
            signing_key_file=args.signing_key_file,
            public_key_file=args.public_key_file,
            dry_run=args.dry_run,
            platform_only=args.platform_only,
            files=args.files,
            preserve_archive=args.preserve_archive,
            channel=args.channel,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
