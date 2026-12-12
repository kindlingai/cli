#!/usr/bin/env node
// Runs the native kindling binary from the matching platform package.
"use strict";

const { spawnSync } = require("node:child_process");
const os = require("node:os");
const path = require("node:path");

const SUPPORTED_PLATFORMS = ["darwin-arm64", "linux-x64", "linux-arm64", "win32-x64"];

function runBinary(binPath) {
  const env = {
    ...process.env,
    KINDLING_INSTALL_ORIGIN: process.env.KINDLING_INSTALL_ORIGIN || "npm",
  };
  const result = spawnSync(binPath, process.argv.slice(2), {
    stdio: "inherit",
    env,
  });
  if (result.error) {
    console.error(`kindling: failed to execute ${binPath}: ${result.error.message}`);
    process.exit(1);
  }
  if (result.signal) {
    try {
      process.kill(process.pid, result.signal);
    } catch {
      // Fallback below when the signal cannot be re-raised.
    }
    const code = os.constants.signals[result.signal];
    process.exit(typeof code === "number" ? 128 + code : 1);
  }
  process.exit(result.status ?? 1);
}

const override = process.env.KINDLING_BIN;
if (override && override.trim().length > 0) {
  runBinary(override);
}

const platformKey = `${process.platform}-${process.arch}`;
if (!SUPPORTED_PLATFORMS.includes(platformKey)) {
  console.error(
    `kindling: unsupported platform ${platformKey}. Supported platforms: ${SUPPORTED_PLATFORMS.join(", ")}.`,
  );
  console.error("kindling: set KINDLING_BIN=/path/to/kindling to run a local binary.");
  process.exit(1);
}

const metaPkg = require("../package.json");
const metaName = metaPkg.name || "@kindlingai/cli";
const version = metaPkg.version;
const platformPkg = `@kindlingai/cli-${platformKey}`;

function fail(problem) {
  console.error(`kindling: ${problem}`);
  // npx can cache an install created before the platform package was served.
  const npx = __dirname.match(/^(.*[\\/]_npx[\\/][^\\/]+)[\\/]/);
  if (npx) {
    console.error(`kindling: if ${platformPkg}@${version} exists, delete ${npx[1]} and run npx again`);
  } else {
    console.error(`kindling: if ${platformPkg}@${version} exists, reinstall ${metaName}`);
  }
  console.error("kindling: set KINDLING_BIN=/path/to/kindling to run a local binary.");
  process.exit(1);
}

let found;
try {
  found = require.resolve(`${platformPkg}/package.json`);
} catch {
  fail(`no binary installed for ${platformKey} (${platformPkg} is not installed)`);
}

// Guard against a failed optional install resolving an older package in a parent node_modules.
const installedVersion = require(found).version;
if (installedVersion !== version) {
  fail(`${platformPkg} is ${installedVersion} at ${path.dirname(found)}, but ${metaName} is ${version}`);
}

const binPath = path.join(path.dirname(found), "bin", platformKey.startsWith("win32") ? "kindling.exe" : "kindling");
runBinary(binPath);
