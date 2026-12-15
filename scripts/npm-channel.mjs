#!/usr/bin/env node
// Moves the six kindling npm packages through the canary and stable channels.
//
// Preflight packs once from the tagged source. Each canary job publishes one of those
// exact tarballs. Verification and promotion independently reproduce the candidate bytes.
import { spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const NODE_MAJOR = "24";
const NPM_VERSION = "11.21.3";
const REGISTRY = "https://registry.npmjs.org/";
const MODES = ["preflight", "canary", "verify-canary", "prepare", "stable", "verify-stable", "dry-run"];
const WRITES = ["canary", "stable"];

// Platform packages first, wrappers last. Release asset names differ for windows.
const PLATFORMS = [
  { pkg: "@kindlingai/cli-darwin-arm64", asset: "darwin-arm64" },
  { pkg: "@kindlingai/cli-linux-x64", asset: "linux-x64" },
  { pkg: "@kindlingai/cli-linux-arm64", asset: "linux-arm64" },
  { pkg: "@kindlingai/cli-win32-x64", asset: "windows-x64" },
];
const WRAPPERS = [
  { pkg: "@kindlingai/cli", bins: ["kindling"] },
  { pkg: "kindlingai", bins: ["kindling", "kindlingai"] },
];
const ALL = [...PLATFORMS.map((p) => p.pkg), ...WRAPPERS.map((w) => w.pkg)];

const [mode, VERSION, DIST, sourceOrPackage, packDir] = process.argv.slice(2);
const SOURCE = mode === "canary" ? undefined : sourceOrPackage;
const packageName = mode === "canary" ? sourceOrPackage : undefined;
const PREVIOUS = process.env.PREVIOUS || "";
const dryRun = mode === "dry-run";

class ChannelError extends Error {}
const fail = (msg) => {
  throw new ChannelError(msg);
};
const log = (msg) => console.log(`npm-channel: ${msg}`);

// Plain X.Y.Z only. Tags holding anything else are a state we refuse to reason about.
function parse(v) {
  const m = /^(\d+)\.(\d+)\.(\d+)$/.exec(v);
  if (!m) fail(`not a plain X.Y.Z version: ${v}`);
  return m.slice(1).map(Number);
}
function cmp(a, b) {
  const [x, y] = [parse(a), parse(b)];
  return x[0] - y[0] || x[1] - y[1] || x[2] - y[2];
}

function sleep(secs) {
  if (secs > 0) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, secs * 1000);
}

function waitFor(what, probe) {
  const attempts = Number(process.env.WAIT_ATTEMPTS ?? 60);
  const interval = Number(process.env.WAIT_INTERVAL_SECS ?? 5);
  for (let i = 1; i <= attempts; i += 1) {
    if (probe()) return;
    if (i < attempts) {
      log(`waiting for ${what} (attempt ${i}/${attempts})`);
      sleep(interval);
    }
  }
  fail(`timed out waiting for ${what}`);
}

// ---- environment and arguments ---------------------------------------------------------

function checkArgs() {
  if (!MODES.includes(mode)) fail(`MODE must be one of ${MODES.join(", ")} (got: ${mode})`);
  parse(VERSION ?? "");
  if (mode === "canary" && !ALL.includes(packageName)) fail(`unknown canary package: ${packageName}`);
  const dirs = mode === "canary" ? [["PACK_DIR", DIST]] : [["DIST", DIST], ["SOURCE", SOURCE]];
  for (const [label, dir] of dirs) {
    if (!dir || !path.isAbsolute(dir) || !fs.statSync(dir, { throwIfNoEntry: false })?.isDirectory()) {
      fail(`${label} must be an absolute existing directory (got: ${dir})`);
    }
  }
  if (mode !== "canary" && !fs.existsSync(path.join(SOURCE, "scripts", "npm-stage.mjs"))) {
    fail(`SOURCE has no scripts/npm-stage.mjs: ${SOURCE}`);
  }
  if (!dryRun && !mode.startsWith("verify-") && !PREVIOUS) fail("PREVIOUS (the prior stable version) is required");
  if (PREVIOUS && cmp(PREVIOUS, VERSION) >= 0) fail(`PREVIOUS ${PREVIOUS} must be older than ${VERSION}`);
  if (process.versions.node.split(".")[0] !== NODE_MAJOR) {
    fail(`Node ${NODE_MAJOR} is required (got ${process.versions.node})`);
  }
  // setup-node exports a placeholder NODE_AUTH_TOKEN when given a registry; that is not a credential.
  const placeholder = /^X{5}(-X{5}){3}$/;
  const nodeAuth = process.env.NODE_AUTH_TOKEN;
  if (process.env.NPM_TOKEN || (nodeAuth && !placeholder.test(nodeAuth))) {
    fail("npm credentials (NPM_TOKEN, NODE_AUTH_TOKEN) must not be set; npm uses OIDC");
  }
  if (WRITES.includes(mode)) {
    for (const k of ["ACTIONS_ID_TOKEN_REQUEST_URL", "ACTIONS_ID_TOKEN_REQUEST_TOKEN"]) {
      if (!process.env[k]) fail(`${k} is missing; npm trusted publishing needs id-token: write`);
    }
  }
}

// ---- npm -------------------------------------------------------------------------------

let work;
let npmEnv;

function setupWork() {
  work = fs.mkdtempSync(path.join(os.tmpdir(), "kindling-npm-channel-"));
  fs.writeFileSync(path.join(work, "npmrc"), `registry=${REGISTRY}\n`);
  fs.writeFileSync(path.join(work, "npmrc-global"), "");
  fs.mkdirSync(path.join(work, "cwd"));
  // No stray npm config or credentials: only OIDC (inherited ACTIONS_ID_TOKEN_*) can authenticate.
  npmEnv = Object.fromEntries(
    Object.entries(process.env).filter(([k]) => !/^npm_config_/i.test(k) && k !== "NODE_AUTH_TOKEN"),
  );
  Object.assign(npmEnv, {
    NPM_CONFIG_USERCONFIG: path.join(work, "npmrc"),
    NPM_CONFIG_GLOBALCONFIG: path.join(work, "npmrc-global"),
    NPM_CONFIG_REGISTRY: REGISTRY,
    NPM_CONFIG_CACHE: path.join(work, "cache"),
    NPM_CONFIG_PREFER_ONLINE: "true",
    NPM_CONFIG_UPDATE_NOTIFIER: "false",
    NPM_CONFIG_AUDIT: "false",
    NPM_CONFIG_FUND: "false",
  });
}

function npm(args, cwd = path.join(work, "cwd")) {
  const r = spawnSync("npm", args, { cwd, env: npmEnv, encoding: "utf8", maxBuffer: 1 << 26 });
  if (r.error) fail(`could not run npm: ${r.error.message}`);
  return r;
}

function npmOk(args, cwd) {
  const r = npm(args, cwd);
  if (r.status !== 0) fail(`npm ${args.slice(0, 2).join(" ")} failed:\n${r.stdout}${r.stderr}`);
  return r.stdout;
}

function checkNpmVersion() {
  const v = npmOk(["--version"]).trim();
  if (v !== NPM_VERSION) fail(`npm ${NPM_VERSION} is required (got ${v})`);
}

// Parsed `npm view` output, or undefined when the package or version does not exist.
function view(spec, field) {
  const r = npm(["view", spec, field, "--json"]);
  const out = (r.stdout || "").trim();
  if (r.status !== 0) {
    if (/E404/.test(out + r.stderr)) return undefined;
    fail(`npm view ${spec} ${field} failed:\n${out}${r.stderr}`);
  }
  if (!out) return undefined;
  const v = JSON.parse(out);
  // Some npm versions wrap a single match in an array.
  if (!Array.isArray(v)) return v;
  if (v.length > 1) fail(`npm view ${spec} ${field} matched ${v.length} results`);
  return v[0];
}

function state(name) {
  return {
    tags: view(name, "dist-tags") ?? {},
    integrity: view(`${name}@${VERSION}`, "dist.integrity"),
  };
}

function tag(s, name) {
  const v = s.tags[name];
  if (v !== undefined) parse(v);
  return v;
}

// ---- staging ---------------------------------------------------------------------------

function verifyDist() {
  const sums = path.join(DIST, "SHA256SUMS");
  if (!fs.existsSync(sums)) fail(`missing ${sums}`);
  const listed = new Map();
  for (const line of fs.readFileSync(sums, "utf8").split(/\r?\n/)) {
    const m = /^([0-9a-f]{64}) [ *](.+)$/.exec(line);
    if (m) listed.set(m[2], m[1]);
  }
  for (const { asset } of PLATFORMS) {
    const file = `kindling-${VERSION}-${asset}.tar.gz`;
    const full = path.join(DIST, file);
    if (!fs.existsSync(full)) {
      // dry-run replays old tags whose releases predate some platforms.
      if (dryRun) continue;
      fail(`missing release asset ${file}`);
    }
    const want = listed.get(file);
    if (!want) fail(`SHA256SUMS has no entry for ${file}`);
    const got = crypto.createHash("sha256").update(fs.readFileSync(full)).digest("hex");
    if (got !== want) fail(`${file} does not match SHA256SUMS`);
  }
}

// Stages with SOURCE's script (no publish credentials in its environment), then packs.
function stageAndPack() {
  const out = path.join(work, "stage");
  const env = Object.fromEntries(
    Object.entries(npmEnv).filter(([k]) => !k.startsWith("ACTIONS_ID_TOKEN_REQUEST_")),
  );
  // realpath: the stage script only runs main() when its argv path equals its real path.
  const source = fs.realpathSync(SOURCE);
  const r = spawnSync(
    process.execPath,
    [path.join(source, "scripts", "npm-stage.mjs"), "--version", VERSION, "--dist", DIST, "--out", out],
    { cwd: source, env, encoding: "utf8" },
  );
  if (r.status !== 0) fail(`staging failed:\n${r.stdout}${r.stderr}`);

  const pkgs = [];
  const packs = packDir ?? path.join(work, "packs");
  fs.mkdirSync(packs, { recursive: true });
  for (const name of ALL) {
    const dir = path.join(out, name);
    if (!fs.existsSync(dir)) continue;
    const meta = JSON.parse(fs.readFileSync(path.join(dir, "package.json"), "utf8"));
    if (meta.name !== name || meta.version !== VERSION) fail(`${dir} staged as ${meta.name}@${meta.version}`);
    for (const [dep, v] of Object.entries(meta.optionalDependencies ?? {})) {
      if (v !== VERSION) fail(`${name} depends on ${dep}@${v}, expected ${VERSION}`);
    }
    const packed = JSON.parse(npmOk(["pack", "--json", "--ignore-scripts", "--pack-destination", packs], dir));
    const tgz = path.join(packs, packed[0].filename);
    pkgs.push({ name, tgz, integrity: integrityOf(tgz) });
  }
  if (!dryRun && pkgs.length !== ALL.length) {
    fail(`staged ${pkgs.map((p) => p.name).join(", ")}; expected all of ${ALL.join(", ")}`);
  }
  if (!pkgs.some((p) => WRAPPERS.some((w) => w.pkg === p.name))) fail("staging produced no wrapper package");
  return pkgs;
}

// ---- plans -----------------------------------------------------------------------------

function requireMatch(p, s) {
  if (s.integrity !== undefined && s.integrity !== p.integrity) {
    fail(`${p.name}@${VERSION} is on npm with different bytes (npm ${s.integrity}, staged ${p.integrity})`);
  }
}

// publish | tag | keep. Never moves canary backwards. With PREVIOUS set, stable must not have moved.
function canaryPlan(p, s) {
  requireMatch(p, s);
  const l = tag(s, "latest");
  if (PREVIOUS && l !== PREVIOUS) fail(`${p.name}: latest is ${l ?? "unset"}, expected ${PREVIOUS}`);
  const c = tag(s, "canary");
  if (!dryRun && c !== undefined && cmp(c, VERSION) > 0) {
    fail(`${p.name}: canary is ${c}; publishing ${VERSION} would move it backwards`);
  }
  if (s.integrity === undefined) return "publish";
  return c === undefined || cmp(c, VERSION) < 0 ? "tag" : "keep";
}

// tag | keep. The exact tested bytes must be the current canary; latest only moves PREVIOUS -> VERSION.
function stablePlan(p, s) {
  if (s.integrity === undefined) fail(`${p.name}@${VERSION} is not on npm; run canary first`);
  requireMatch(p, s);
  const c = tag(s, "canary");
  if (c !== VERSION) fail(`${p.name}: canary is ${c ?? "unset"}, expected ${VERSION} (candidate superseded or not canaried)`);
  const l = tag(s, "latest");
  if (l === VERSION) return "keep";
  if (l === PREVIOUS) return "tag";
  fail(`${p.name}: latest is ${l ?? "unset"}, expected ${PREVIOUS} or ${VERSION}`);
}

function planAll(pkgs, planFn) {
  const errors = [];
  const plans = pkgs.map((p) => {
    const s = state(p.name);
    try {
      return { p, s, plan: planFn(p, s) };
    } catch (e) {
      if (!(e instanceof ChannelError)) throw e;
      errors.push(e.message);
      return { p, s };
    }
  });
  if (errors.length) fail(errors.join("\n"));
  return plans;
}

// ---- writes ----------------------------------------------------------------------------

function publish(p) {
  const args = ["publish", p.tgz, "--access", "public", "--tag", "canary"];
  if (process.env.REPO_VISIBILITY === "public") args.push("--provenance");
  log(`publishing ${p.name}@${VERSION} (tag canary)`);
  const r = npm(args);
  process.stdout.write(r.stdout);
  process.stderr.write(r.stderr);
  // A rerun can race a publish that already landed; accept it when npm serves our bytes.
  if (r.status !== 0 && state(p.name).integrity !== p.integrity) fail(`npm publish ${p.name} failed`);
  waitFor(`${p.name}@${VERSION} on npm`, () => {
    const s = state(p.name);
    requireMatch(p, s);
    const c = tag(s, "canary");
    return s.integrity === p.integrity && c === VERSION;
  });
}

function setTag(p, name) {
  log(`${p.name}: dist-tag ${name} -> ${VERSION}`);
  npmOk(["dist-tag", "add", `${p.name}@${VERSION}`, name]);
  waitFor(`${p.name} ${name} tag`, () => state(p.name).tags[name] === VERSION);
}

// ---- modes -----------------------------------------------------------------------------

function integrityOf(file) {
  return `sha512-${crypto.createHash("sha512").update(fs.readFileSync(file)).digest("base64")}`;
}

function preflight(pkgs) {
  planAll(pkgs, canaryPlan);
  if (!packDir) return;
  const packages = Object.fromEntries(pkgs.map(({ name, tgz, integrity }) =>
    [name, { filename: path.basename(tgz), integrity }]));
  fs.writeFileSync(path.join(packDir, "packages.json"), JSON.stringify(packages));
}

function canary() {
  const { filename, integrity } = JSON.parse(process.env.PACK || "null") ?? {};
  const expected = `${packageName.replace("@", "").replace("/", "-")}-${VERSION}.tgz`;
  if (filename !== expected) fail(`missing or wrong preflight entry for ${packageName}@${VERSION}`);
  const tgz = path.join(DIST, filename);
  if (integrityOf(tgz) !== integrity) fail(`${filename} differs from preflight`);
  const p = { name: packageName, tgz, integrity };
  const plan = canaryPlan(p, state(p.name));
  if (plan === "publish") publish(p);
  else if (plan === "tag") setTag(p, "canary");
  else log(`${p.name}: canary already at ${VERSION}`);
  readback(p);
  if (state(p.name).tags.latest !== PREVIOUS) fail(`${p.name}: latest moved during canary`);
}

function stable(pkgs) {
  const plans = planAll(pkgs, stablePlan);
  for (const { p, plan } of plans) {
    if (plan === "tag") setTag(p, "latest");
    else log(`${p.name}: latest is already ${VERSION}`);
  }
}

function runBin(bin, label, expected) {
  const hostKey = `${process.platform}-${process.arch}`;
  if (!PLATFORMS.some((p) => p.pkg.endsWith(hostKey))) {
    log(`skipping ${label}: no package for ${hostKey}`);
    return;
  }
  const env = { ...npmEnv };
  delete env.KINDLING_BIN;
  const r = spawnSync(bin, ["--version"], { env, encoding: "utf8" });
  if (r.status !== 0 || r.stdout.trim() !== `kindling ${expected}`) {
    fail(`${label} --version gave status ${r.status}, wanted ${expected}: ${r.stdout}${r.stderr}`);
  }
}

// Fresh install of each wrapper by name into its own prefix and cache, then runs every bin it
// ships. spec(pkg) is the install spec: stable installs the bare name, so npm resolves the
// default latest tag exactly as a user would.
function installCheck(spec, expected) {
  for (const { pkg, bins } of WRAPPERS) {
    const prefix = fs.mkdtempSync(path.join(work, "install-"));
    npmOk(["install", "--prefix", prefix, "--ignore-scripts", spec(pkg)]);
    const installed = JSON.parse(
      fs.readFileSync(path.join(prefix, "node_modules", ...pkg.split("/"), "package.json"), "utf8"),
    );
    const want = expected(pkg);
    if (installed.version !== want) fail(`${spec(pkg)} installed ${installed.version}, expected ${want}`);
    for (const bin of bins) runBin(path.join(prefix, "node_modules", ".bin", bin), `${pkg} ${bin}`, want);
  }
}

function readback(p) {
  const dir = fs.mkdtempSync(path.join(work, "readback-"));
  const spec = `${p.name}@${VERSION}`;
  waitFor(`${spec} tarball`, () => {
    const r = npm(["pack", spec, "--ignore-scripts", "--json", "--pack-destination", dir]);
    if (r.status !== 0) {
      if (mode === "canary" && /E404/.test(r.stdout + r.stderr)) return false;
      fail(`npm pack ${spec} failed:\n${r.stdout}${r.stderr}`);
    }
    const [remote] = JSON.parse(r.stdout);
    if (integrityOf(path.join(dir, remote.filename)) !== p.integrity) {
      fail(`${p.name}: downloaded npm tarball differs from candidate`);
    }
    return true;
  });
}

function verify(pkgs, tagName, ok, installSpec, installExpected) {
  const errors = [];
  for (const p of pkgs) {
    const s = state(p.name);
    try {
      if (s.integrity === undefined) fail(`${p.name}@${VERSION} is not on npm`);
      requireMatch(p, s);
      const t = tag(s, tagName);
      if (t === undefined || !ok(t)) fail(`${p.name}: ${tagName} is ${t ?? "unset"}`);
      readback(p);
    } catch (e) {
      if (!(e instanceof ChannelError)) throw e;
      errors.push(e.message);
    }
  }
  if (errors.length) fail(errors.join("\n"));
  installCheck(installSpec, installExpected);
}

function dryRunAll(pkgs) {
  for (const { p, s, plan } of planAll(pkgs, canaryPlan)) {
    if (plan === "publish") {
      log(`${p.name}@${VERSION}: not on npm; checking publish --dry-run`);
      const r = npm(["publish", p.tgz, "--access", "public", "--tag", "canary", "--dry-run"]);
      if (r.status !== 0) fail(`npm publish --dry-run ${p.name} failed:\n${r.stdout}${r.stderr}`);
    } else {
      log(`${p.name}@${VERSION}: on npm with matching bytes`);
    }
    let stableNote = "skipped (PREVIOUS unset)";
    if (PREVIOUS) {
      try {
        stableNote = stablePlan(p, s);
      } catch (e) {
        if (!(e instanceof ChannelError)) throw e;
        stableNote = `blocked: ${e.message}`;
      }
    }
    log(`${p.name}: canary plan: ${plan}; stable plan: ${stableNote}`);
  }
}

function main() {
  checkArgs();
  setupWork();
  try {
    checkNpmVersion();
    if (mode === "canary") return canary();
    verifyDist();
    const pkgs = stageAndPack();
    if (mode === "preflight") preflight(pkgs);
    else if (mode === "stable") stable(pkgs);
    else if (mode === "prepare") {
      planAll(pkgs, stablePlan);
      pkgs.forEach(readback);
    }
    else if (mode === "verify-canary") {
      verify(pkgs, "canary", (t) => t === VERSION, (pkg) => `${pkg}@canary`, () => VERSION);
    } else if (mode === "verify-stable") {
      verify(pkgs, "latest", (t) => t === VERSION, (pkg) => pkg, () => VERSION);
    }
    else dryRunAll(pkgs);
    log(`${mode} ${VERSION}: ok`);
  } finally {
    fs.rmSync(work, { recursive: true, force: true });
  }
}

try {
  main();
} catch (e) {
  if (!(e instanceof ChannelError)) throw e;
  console.error(`::error::npm-channel ${mode ?? ""}: ${e.message}`);
  process.exit(1);
}
