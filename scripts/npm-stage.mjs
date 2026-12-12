#!/usr/bin/env node
// Stages all 5 publishable npm packages for kindling from built release artifacts.
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SEMVER_RE = /^[0-9]+\.[0-9]+\.[0-9]+([+-][A-Za-z0-9._-]+)?$/;

// Linux binaries are statically linked with musl, so omit `libc` and let npm
// install the package on both glibc and musl hosts.
export const PLATFORMS = [
  { key: "darwin-arm64", os: "darwin", cpu: "arm64" },
  { key: "linux-x64", os: "linux", cpu: "x64" },
  { key: "linux-arm64", os: "linux", cpu: "arm64" },
  // npm keys follow process.platform-process.arch; release assets use the kindling platform key.
  { key: "win32-x64", os: "win32", cpu: "x64", asset: "windows-x64", exe: ".exe" },
];

export const META_PACKAGES = [
  { name: "@kindlingai/cli", templateRelDir: "npm/cli", outRelDir: path.join("@kindlingai", "cli") },
  { name: "kindlingai", templateRelDir: "npm/kindlingai", outRelDir: "kindlingai" },
];

export const ALL_PACKAGES = [
  ...PLATFORMS.map((platform) => `@kindlingai/cli-${platform.key}`),
  ...META_PACKAGES.map((pkg) => pkg.name),
];

export const REPOSITORY_URL = "git+https://github.com/kindlingai/cli.git";
export const HOMEPAGE_URL = "https://kindlingai.dev";
export const LICENSE = "MIT OR Apache-2.0";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(SCRIPT_DIR, "..");

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (
      token === "--version" ||
      token === "--dist" ||
      token === "--out" ||
      token === "--only"
    ) {
      const value = argv[i + 1];
      if (!value || value.startsWith("--")) {
        throw new Error(`missing value for ${token}`);
      }
      args[token.slice(2)] = value;
      i += 1;
    } else if (token === "--help" || token === "-h") {
      args.help = true;
    } else {
      throw new Error(`unknown argument: ${token}`);
    }
  }
  return args;
}

function usage() {
  return [
    "Usage: node scripts/npm-stage.mjs --version <semver> [--dist <dir>] --out <dir> [--only <pkg>]",
    "",
    "Stages @kindlingai/cli-{darwin-arm64,linux-x64,linux-arm64,win32-x64}, @kindlingai/cli,",
    "and kindlingai into <out> from kindling-<version>-<platform>.tar.gz archives",
    "(or pre-extracted kindling-<platform> / <platform>/kindling binaries) in <dist>.",
    "",
    "When --only <pkg> is passed, only that package is staged. --dist is required",
    "unless --only selects a wrapper package (@kindlingai/cli or kindlingai).",
  ].join("\n");
}

function writeJson(filePath, obj) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, `${JSON.stringify(obj, null, 2)}\n`, "utf8");
}

function copyLicenses(targetDir) {
  for (const name of ["LICENSE-MIT", "LICENSE-APACHE"]) {
    const src = path.join(REPO_ROOT, name);
    if (fs.existsSync(src)) {
      fs.copyFileSync(src, path.join(targetDir, name));
    }
  }
}

function extractBinaryFromTarball(tarballPath, destBinaryPath, member) {
  const list = spawnSync("tar", ["-tzf", tarballPath], { encoding: "utf8" });
  if (list.error) {
    throw new Error(`failed to list ${tarballPath}: ${list.error.message}`);
  }
  if (list.status !== 0) {
    throw new Error(`tar -tzf failed for ${tarballPath}: ${(list.stderr || "").trim()}`);
  }

  const entries = list.stdout
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);

  let foundKindling = false;
  for (const raw of entries) {
    const cleaned = raw.replace(/^\.\//, "");
    if (cleaned.startsWith("/") || cleaned.split("/").includes("..")) {
      throw new Error(`unsafe archive entry in ${tarballPath}: ${raw}`);
    }
    if (cleaned === member) {
      foundKindling = true;
    }
  }

  if (!foundKindling) {
    throw new Error(`archive ${tarballPath} does not contain top-level '${member}' binary`);
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "kindling-npm-extract-"));
  try {
    const extract = spawnSync("tar", ["-xzf", tarballPath, "-C", tmpDir], {
      encoding: "utf8",
    });
    if (extract.error) {
      throw new Error(`failed to extract ${tarballPath}: ${extract.error.message}`);
    }
    if (extract.status !== 0) {
      throw new Error(`tar -xzf failed for ${tarballPath}: ${(extract.stderr || "").trim()}`);
    }

    const extracted = path.join(tmpDir, member);
    const stat = fs.lstatSync(extracted);
    if (!stat.isFile()) {
      throw new Error(`extracted '${member}' from ${tarballPath} is not a regular file`);
    }

    fs.mkdirSync(path.dirname(destBinaryPath), { recursive: true });
    fs.copyFileSync(extracted, destBinaryPath);
    fs.chmodSync(destBinaryPath, 0o755);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

function copyPlatformBinary(distDir, version, platform, destBinaryPath) {
  const platformKey = platform.asset ?? platform.key;
  const member = `kindling${platform.exe ?? ""}`;
  const tarball = path.join(distDir, `kindling-${version}-${platformKey}.tar.gz`);
  if (fs.existsSync(tarball)) {
    extractBinaryFromTarball(tarball, destBinaryPath, member);
    return tarball;
  }

  const candidates = [
    path.join(distDir, `kindling-${platformKey}`),
    path.join(distDir, platformKey, member),
  ];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      const stat = fs.lstatSync(candidate);
      if (!stat.isFile()) {
        throw new Error(`expected regular file at ${candidate}`);
      }
      fs.mkdirSync(path.dirname(destBinaryPath), { recursive: true });
      fs.copyFileSync(candidate, destBinaryPath);
      fs.chmodSync(destBinaryPath, 0o755);
      return candidate;
    }
  }

  throw new Error(
    `missing artifact for ${platformKey} in ${distDir}: expected ${path.basename(tarball)} (or kindling-${platformKey} / ${platformKey}/${member})`,
  );
}

function stagePlatformPackage(platform, version, distDir, outDir) {
  const pkgName = `@kindlingai/cli-${platform.key}`;
  const pkgDir = path.join(outDir, "@kindlingai", `cli-${platform.key}`);
  fs.rmSync(pkgDir, { recursive: true, force: true });
  fs.mkdirSync(path.join(pkgDir, "bin"), { recursive: true });

  const binName = `kindling${platform.exe ?? ""}`;
  const binPath = path.join(pkgDir, "bin", binName);
  const source = copyPlatformBinary(distDir, version, platform, binPath);

  const pkgJson = {
    name: pkgName,
    version,
    description: `Kindling CLI native binary for ${platform.key}`,
    license: LICENSE,
    homepage: HOMEPAGE_URL,
    repository: {
      type: "git",
      url: REPOSITORY_URL,
    },
    os: [platform.os],
    cpu: [platform.cpu],
    files: [
      `bin/${binName}`,
      "install-origin.json",
      "LICENSE-MIT",
      "LICENSE-APACHE",
    ],
    publishConfig: {
      access: "public",
      provenance: true,
    },
  };

  writeJson(path.join(pkgDir, "package.json"), pkgJson);
  writeJson(path.join(pkgDir, "install-origin.json"), {
    origin: "npm",
    package: pkgName,
    version,
  });
  copyLicenses(pkgDir);

  return { name: pkgName, dir: pkgDir, source };
}

function stageMetaPackage(templateRelDir, outRelDir, version, outDir) {
  const templateDir = path.join(REPO_ROOT, templateRelDir);
  const templatePkgPath = path.join(templateDir, "package.json");
  const templateLauncherPath = path.join(templateDir, "bin", "kindling.js");
  const templateReadmePath = path.join(templateDir, "README.md");

  const pkgJson = JSON.parse(fs.readFileSync(templatePkgPath, "utf8"));
  pkgJson.version = version;
  const optionalDependencies = {};
  for (const platform of PLATFORMS) {
    optionalDependencies[`@kindlingai/cli-${platform.key}`] = version;
  }
  pkgJson.optionalDependencies = optionalDependencies;

  const pkgDir = path.join(outDir, outRelDir);
  fs.rmSync(pkgDir, { recursive: true, force: true });
  fs.mkdirSync(path.join(pkgDir, "bin"), { recursive: true });

  writeJson(path.join(pkgDir, "package.json"), pkgJson);

  const destLauncher = path.join(pkgDir, "bin", "kindling.js");
  fs.copyFileSync(templateLauncherPath, destLauncher);
  fs.chmodSync(destLauncher, 0o755);

  if (fs.existsSync(templateReadmePath)) {
    fs.copyFileSync(templateReadmePath, path.join(pkgDir, "README.md"));
  }
  copyLicenses(pkgDir);

  return { name: pkgJson.name, dir: pkgDir };
}

export function stageAll({ version, distDir, outDir, only } = {}) {
  const normalizedVersion = version.startsWith("v") ? version.slice(1) : version;
  if (!SEMVER_RE.test(normalizedVersion)) {
    throw new Error(`invalid semver version: ${version}`);
  }

  let selectedPlatforms = PLATFORMS;
  let selectedMeta = META_PACKAGES;

  if (only) {
    const matchedPlatform = PLATFORMS.find((p) => `@kindlingai/cli-${p.key}` === only);
    const matchedMeta = META_PACKAGES.find((m) => m.name === only);
    if (!matchedPlatform && !matchedMeta) {
      throw new Error(
        `unknown package for --only: ${only} (expected one of: ${ALL_PACKAGES.join(", ")})`,
      );
    }
    selectedPlatforms = matchedPlatform ? [matchedPlatform] : [];
    selectedMeta = matchedMeta ? [matchedMeta] : [];
  }

  if (selectedPlatforms.length > 0) {
    if (!distDir || !fs.existsSync(distDir) || !fs.statSync(distDir).isDirectory()) {
      throw new Error(`dist directory does not exist: ${distDir || "(unset)"}`);
    }
  }

  fs.mkdirSync(outDir, { recursive: true });

  const staged = [];
  for (const platform of selectedPlatforms) {
    staged.push(stagePlatformPackage(platform, normalizedVersion, distDir, outDir));
  }
  for (const meta of selectedMeta) {
    staged.push(stageMetaPackage(meta.templateRelDir, meta.outRelDir, normalizedVersion, outDir));
  }

  return { version: normalizedVersion, packages: staged };
}

function main() {
  let args;
  try {
    args = parseArgs(process.argv.slice(2));
  } catch (err) {
    console.error(`npm-stage: ${err.message}`);
    console.error(usage());
    process.exit(1);
  }

  if (args.help) {
    console.log(usage());
    process.exit(0);
  }

  const isWrapperOnly = Boolean(args.only && META_PACKAGES.some((m) => m.name === args.only));
  if (!args.version || !args.out || (!args.dist && !isWrapperOnly)) {
    console.error(
      "npm-stage: --version and --out are required (--dist is also required unless --only selects a wrapper package)",
    );
    console.error(usage());
    process.exit(1);
  }

  const result = stageAll({
    version: args.version,
    distDir: args.dist ? path.resolve(args.dist) : undefined,
    outDir: path.resolve(args.out),
    only: args.only,
  });

  console.log(`Staged ${result.packages.length} npm package(s) for kindling ${result.version}:`);
  for (const pkg of result.packages) {
    console.log(`  - ${pkg.name} -> ${pkg.dir}`);
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}
