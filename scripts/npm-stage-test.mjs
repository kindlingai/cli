#!/usr/bin/env node
// Self-test for scripts/npm-stage.mjs and the npm launcher scripts.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const STAGE_SCRIPT = path.join(SCRIPT_DIR, "npm-stage.mjs");
const PLATFORMS = [
  { key: "darwin-arm64", os: "darwin", cpu: "arm64" },
  { key: "linux-x64", os: "linux", cpu: "x64" },
  { key: "linux-arm64", os: "linux", cpu: "arm64" },
  { key: "win32-x64", os: "win32", cpu: "x64", asset: "windows-x64", exe: ".exe" },
];
const TEST_VERSION = "1.2.3";

function makeFakeBinaryScript(marker) {
  return [
    "#!/bin/sh",
    "set -eu",
    'if [ "${1:-}" = "--exit" ]; then',
    '  exit "${2:-1}"',
    "fi",
    'if [ "${1:-}" = "--signal" ]; then',
    '  kill "-${2:-TERM}" "$$"',
    "  sleep 1",
    "  exit 1",
    "fi",
    `printf 'marker=%s origin=%s args=%s\\n' "${marker}" "\${KINDLING_INSTALL_ORIGIN:-unset}" "$*"`,
    "",
  ].join("\n");
}

function createTarball(distDir, version, platformKey, asset = platformKey, exe = "") {
  const stageDir = fs.mkdtempSync(path.join(os.tmpdir(), `kindling-fake-${platformKey}-`));
  try {
    const binPath = path.join(stageDir, `kindling${exe}`);
    fs.writeFileSync(binPath, makeFakeBinaryScript(platformKey), { mode: 0o755 });
    fs.chmodSync(binPath, 0o755);

    const tarball = path.join(distDir, `kindling-${version}-${asset}.tar.gz`);
    const tar = spawnSync("tar", ["-czf", tarball, "-C", stageDir, `kindling${exe}`], {
      encoding: "utf8",
      env: { ...process.env, COPYFILE_DISABLE: "1" },
    });
    assert.equal(tar.status, 0, `tar failed for ${platformKey}: ${tar.stderr}`);
  } finally {
    fs.rmSync(stageDir, { recursive: true, force: true });
  }
}

function runLauncher(launcherPath, args, envOverrides = {}) {
  const env = { ...process.env, ...envOverrides };
  delete env.KINDLING_BIN;
  delete env.KINDLING_INSTALL_ORIGIN;
  if (Object.prototype.hasOwnProperty.call(envOverrides, "KINDLING_BIN")) {
    env.KINDLING_BIN = envOverrides.KINDLING_BIN;
  }
  if (Object.prototype.hasOwnProperty.call(envOverrides, "KINDLING_INSTALL_ORIGIN")) {
    env.KINDLING_INSTALL_ORIGIN = envOverrides.KINDLING_INSTALL_ORIGIN;
  }
  return spawnSync(process.execPath, [launcherPath, ...args], {
    encoding: "utf8",
    env,
  });
}

function runLauncherWithMockPlatform(launcherPath, platform, arch, args = []) {
  const shim = [
    `Object.defineProperty(process, "platform", { value: ${JSON.stringify(platform)} });`,
    `Object.defineProperty(process, "arch", { value: ${JSON.stringify(arch)} });`,
    `process.argv = [process.execPath, ${JSON.stringify(launcherPath)}, ...${JSON.stringify(args)}];`,
    `require(${JSON.stringify(launcherPath)});`,
  ].join("\n");
  const env = { ...process.env };
  delete env.KINDLING_BIN;
  delete env.KINDLING_INSTALL_ORIGIN;
  return spawnSync(process.execPath, ["-e", shim], {
    encoding: "utf8",
    env,
  });
}

function main() {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "kindling-npm-stage-test-"));
  const isolatedRoot = fs.mkdtempSync(path.join(os.tmpdir(), "kindling-npm-isolated-"));
  try {
    const distDir = path.join(tmpRoot, "dist");
    const nodeModulesDir = path.join(tmpRoot, "node_modules");
    fs.mkdirSync(distDir, { recursive: true });

    for (const platform of PLATFORMS) {
      createTarball(distDir, TEST_VERSION, platform.key, platform.asset, platform.exe);
    }

    const stage = spawnSync(
      process.execPath,
      [STAGE_SCRIPT, "--version", TEST_VERSION, "--dist", distDir, "--out", nodeModulesDir],
      { encoding: "utf8" },
    );
    assert.equal(stage.status, 0, `npm-stage.mjs failed:\n${stage.stderr}\n${stage.stdout}`);

    // 1. Validate all staged platform packages.
    for (const platform of PLATFORMS) {
      const pkgDir = path.join(nodeModulesDir, "@kindlingai", `cli-${platform.key}`);
      const pkg = JSON.parse(fs.readFileSync(path.join(pkgDir, "package.json"), "utf8"));
      assert.equal(pkg.name, `@kindlingai/cli-${platform.key}`);
      assert.equal(pkg.version, TEST_VERSION);
      assert.equal(pkg.license, "MIT OR Apache-2.0");
      assert.equal(pkg.repository.url, "git+https://github.com/kindlingai/cli.git");
      assert.deepEqual(pkg.os, [platform.os]);
      assert.deepEqual(pkg.cpu, [platform.cpu]);
      assert.equal(
        Object.prototype.hasOwnProperty.call(pkg, "libc"),
        false,
        `platform package ${pkg.name} must not set libc`,
      );

      const binPath = path.join(pkgDir, "bin", `kindling${platform.exe ?? ""}`);
      const mode = fs.statSync(binPath).mode & 0o777;
      assert.equal(mode, 0o755, `${binPath} mode should be 0755, got 0${mode.toString(8)}`);

      const origin = JSON.parse(fs.readFileSync(path.join(pkgDir, "install-origin.json"), "utf8"));
      assert.equal(origin.origin, "npm");
      assert.equal(origin.package, pkg.name);
      assert.equal(origin.version, TEST_VERSION);
    }

    // 2. Validate both meta packages (@kindlingai/cli and kindlingai).
    const cliPkg = JSON.parse(
      fs.readFileSync(path.join(nodeModulesDir, "@kindlingai", "cli", "package.json"), "utf8"),
    );
    assert.equal(cliPkg.name, "@kindlingai/cli");
    assert.equal(cliPkg.version, TEST_VERSION);
    assert.deepEqual(cliPkg.bin, { kindling: "bin/kindling.js" });
    assert.deepEqual(cliPkg.optionalDependencies, {
      "@kindlingai/cli-darwin-arm64": TEST_VERSION,
      "@kindlingai/cli-linux-x64": TEST_VERSION,
      "@kindlingai/cli-linux-arm64": TEST_VERSION,
      "@kindlingai/cli-win32-x64": TEST_VERSION,
    });

    const aliasPkg = JSON.parse(
      fs.readFileSync(path.join(nodeModulesDir, "kindlingai", "package.json"), "utf8"),
    );
    assert.equal(aliasPkg.name, "kindlingai");
    assert.equal(aliasPkg.version, TEST_VERSION);
    assert.deepEqual(aliasPkg.bin, {
      kindling: "bin/kindling.js",
      kindlingai: "bin/kindling.js",
    });
    assert.deepEqual(aliasPkg.optionalDependencies, cliPkg.optionalDependencies);

    const launchers = [
      {
        name: "@kindlingai/cli",
        path: path.join(nodeModulesDir, "@kindlingai", "cli", "bin", "kindling.js"),
      },
      {
        name: "kindlingai",
        path: path.join(nodeModulesDir, "kindlingai", "bin", "kindling.js"),
      },
    ];

    for (const launcher of launchers) {
      const mode = fs.statSync(launcher.path).mode & 0o777;
      assert.equal(mode, 0o755, `${launcher.path} mode should be 0755`);

      // 3. Execute launcher for every supported platform (via real host or mocked platform/arch).
      const hostKey = `${process.platform}-${process.arch}`;
      const isSupportedHost = PLATFORMS.some((p) => p.key === hostKey);

      if (isSupportedHost) {
        const ok = runLauncher(launcher.path, ["serve", "--port", "8080"]);
        assert.equal(ok.status, 0, `${launcher.name} failed on ${hostKey}: ${ok.stderr}`);
        assert.equal(
          ok.stdout.trim(),
          `marker=${hostKey} origin=npm args=serve --port 8080`,
        );

        // 4. Non-zero exit code forwarding.
        const exit42 = runLauncher(launcher.path, ["--exit", "42"]);
        assert.equal(exit42.status, 42, `${launcher.name} should forward exit code 42`);

        // 5. Signal forwarding.
        const sig = runLauncher(launcher.path, ["--signal", "TERM"]);
        assert.ok(
          sig.signal === "SIGTERM" || sig.status === 143,
          `${launcher.name} should forward SIGTERM (got signal=${sig.signal} status=${sig.status})`,
        );
      }

      for (const platform of PLATFORMS) {
        const res = runLauncherWithMockPlatform(launcher.path, platform.os, platform.cpu, [
          "version",
        ]);
        assert.equal(
          res.status,
          0,
          `${launcher.name} failed for mocked ${platform.key}: ${res.stderr}`,
        );
        assert.equal(res.stdout.trim(), `marker=${platform.key} origin=npm args=version`);
      }

      // 6. KINDLING_BIN override works even on an unsupported host/platform.
      const overrideBin = path.join(tmpRoot, "custom-kindling");
      fs.writeFileSync(overrideBin, makeFakeBinaryScript("override"), { mode: 0o755 });
      fs.chmodSync(overrideBin, 0o755);
      const overrideRes = runLauncher(launcher.path, ["doctor"], {
        KINDLING_BIN: overrideBin,
      });
      assert.equal(overrideRes.status, 0, `${launcher.name} KINDLING_BIN failed: ${overrideRes.stderr}`);
      assert.equal(overrideRes.stdout.trim(), "marker=override origin=npm args=doctor");

      // 7. Unsupported platform prints a crisp error and exits 1.
      for (const [osName, archName] of [
        ["win32", "arm64"],
        ["darwin", "x64"],
      ]) {
        const unsupported = runLauncherWithMockPlatform(launcher.path, osName, archName);
        assert.equal(unsupported.status, 1, `${launcher.name} should fail on ${osName}-${archName}`);
        assert.match(
          unsupported.stderr,
          new RegExp(`unsupported platform ${osName}-${archName}`),
          `expected unsupported platform message, got: ${unsupported.stderr}`,
        );
        assert.match(unsupported.stderr, /darwin-arm64, linux-x64, linux-arm64, win32-x64/);
      }
    }

    // 8. Missing platform package reports reinstall guidance.
    const isolatedDir = path.join(isolatedRoot, "@kindlingai", "cli");
    fs.cpSync(path.join(nodeModulesDir, "@kindlingai", "cli"), isolatedDir, { recursive: true });
    const missing = runLauncherWithMockPlatform(
      path.join(isolatedDir, "bin", "kindling.js"),
      "linux",
      "x64",
    );
    assert.equal(missing.status, 1);
    assert.match(missing.stderr, /@kindlingai\/cli-linux-x64 is not installed/);
    assert.match(missing.stderr, /reinstall @kindlingai\/cli/);

    // 9. Version mismatch between meta package and platform package is rejected.
    const mismatchRoot = path.join(tmpRoot, "mismatch", "node_modules");
    fs.cpSync(nodeModulesDir, mismatchRoot, { recursive: true });
    const platPkgPath = path.join(mismatchRoot, "@kindlingai", "cli-linux-x64", "package.json");
    const platPkg = JSON.parse(fs.readFileSync(platPkgPath, "utf8"));
    platPkg.version = "0.0.1";
    fs.writeFileSync(platPkgPath, `${JSON.stringify(platPkg, null, 2)}\n`, "utf8");
    const mismatch = runLauncherWithMockPlatform(
      path.join(mismatchRoot, "@kindlingai", "cli", "bin", "kindling.js"),
      "linux",
      "x64",
    );
    assert.equal(mismatch.status, 1);
    assert.match(mismatch.stderr, /is 0\.0\.1 .* but @kindlingai\/cli is 1\.2\.3/);

    // 10. Single-platform staging (--only @kindlingai/cli-linux-x64) needs only that tarball.
    const singlePlatDist = path.join(tmpRoot, "single-plat-dist");
    const singlePlatOut = path.join(tmpRoot, "single-plat-out");
    fs.mkdirSync(singlePlatDist, { recursive: true });
    createTarball(singlePlatDist, TEST_VERSION, "linux-x64");
    const singlePlat = spawnSync(
      process.execPath,
      [
        STAGE_SCRIPT,
        "--version",
        TEST_VERSION,
        "--dist",
        singlePlatDist,
        "--out",
        singlePlatOut,
        "--only",
        "@kindlingai/cli-linux-x64",
      ],
      { encoding: "utf8" },
    );
    assert.equal(singlePlat.status, 0, `single platform stage failed:\n${singlePlat.stderr}`);
    assert.equal(
      fs.existsSync(path.join(singlePlatOut, "@kindlingai", "cli-linux-x64", "bin", "kindling")),
      true,
    );
    assert.equal(
      fs.existsSync(path.join(singlePlatOut, "@kindlingai", "cli-darwin-arm64")),
      false,
    );
    assert.equal(fs.existsSync(path.join(singlePlatOut, "@kindlingai", "cli")), false);
    assert.equal(fs.existsSync(path.join(singlePlatOut, "kindlingai")), false);

    // 11. Single-wrapper staging (--only @kindlingai/cli and kindlingai) requires no --dist.
    for (const [pkgName, relDir] of [
      ["@kindlingai/cli", path.join("@kindlingai", "cli")],
      ["kindlingai", "kindlingai"],
    ]) {
      const wrapperOut = path.join(tmpRoot, `wrapper-${pkgName.replace(/[^a-z0-9]/gi, "_")}`);
      const wrapperRes = spawnSync(
        process.execPath,
        [STAGE_SCRIPT, "--version", TEST_VERSION, "--out", wrapperOut, "--only", pkgName],
        { encoding: "utf8" },
      );
      assert.equal(
        wrapperRes.status,
        0,
        `wrapper stage for ${pkgName} failed:\n${wrapperRes.stderr}`,
      );
      const stagedPkg = JSON.parse(
        fs.readFileSync(path.join(wrapperOut, relDir, "package.json"), "utf8"),
      );
      assert.equal(stagedPkg.name, pkgName);
      assert.equal(stagedPkg.version, TEST_VERSION);
      assert.deepEqual(stagedPkg.optionalDependencies, cliPkg.optionalDependencies);
      assert.equal(
        fs.existsSync(path.join(wrapperOut, "@kindlingai", "cli-linux-x64")),
        false,
      );
    }

    // 12. Invalid --only and missing --dist for platform package fail cleanly.
    const badOnly = spawnSync(
      process.execPath,
      [STAGE_SCRIPT, "--version", TEST_VERSION, "--dist", distDir, "--out", singlePlatOut, "--only", "bogus"],
      { encoding: "utf8" },
    );
    assert.notEqual(badOnly.status, 0);
    assert.match(badOnly.stderr, /unknown package for --only: bogus/);

    const missingDist = spawnSync(
      process.execPath,
      [STAGE_SCRIPT, "--version", TEST_VERSION, "--out", singlePlatOut, "--only", "@kindlingai/cli-linux-x64"],
      { encoding: "utf8" },
    );
    assert.notEqual(missingDist.status, 0);
    assert.match(missingDist.stderr, /--dist is also required/);

    console.log("PASS: npm-stage and launcher self-tests succeeded.");
  } finally {
    fs.rmSync(tmpRoot, { recursive: true, force: true });
    fs.rmSync(isolatedRoot, { recursive: true, force: true });
  }
}

main();
