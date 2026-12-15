#!/usr/bin/env node
// Offline test for scripts/npm-channel.sh. A fake `npm` on PATH keeps a registry in a JSON file
// and logs every call, so each case can assert exactly which writes happened.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const CHANNEL = path.join(SCRIPT_DIR, "npm-channel.sh");
const SOURCE = path.resolve(SCRIPT_DIR, "..");
const V = "1.2.3";
const OLD = "1.2.2";
const ASSETS = ["darwin-arm64", "linux-x64", "linux-arm64", "windows-x64"];
const ALL = [
  "@kindlingai/cli-darwin-arm64",
  "@kindlingai/cli-linux-x64",
  "@kindlingai/cli-linux-arm64",
  "@kindlingai/cli-win32-x64",
  "@kindlingai/cli",
  "kindlingai",
];

const FAKE_NPM = String.raw`#!/usr/bin/env node
const fs = require("fs"), path = require("path"), crypto = require("crypto");
const dir = process.env.FAKE_REG, statePath = path.join(dir, "state.json"), opsPath = path.join(dir, "ops.log");
const args = process.argv.slice(2);
const st = JSON.parse(fs.readFileSync(statePath, "utf8"));
const save = () => fs.writeFileSync(statePath, JSON.stringify(st));
const op = (s) => fs.appendFileSync(opsPath, s + "\n");
const split = (spec) => { const i = spec.indexOf("@", 1); return i < 0 ? [spec, undefined] : [spec.slice(0, i), spec.slice(i + 1)]; };
const flag = (n) => args[args.indexOf(n) + 1];
const e404 = () => { console.log(JSON.stringify({ error: { code: "E404" } })); process.exit(1); };
const cmd = args[0];
if (cmd === "--version") console.log("11.21.3");
else if (cmd === "view") {
  const [name, ver] = split(args[1]);
  const pkg = st.pkgs[name];
  if (!pkg) e404();
  if (args[2] === "dist-tags") console.log(JSON.stringify(pkg.tags));
  else if (ver && pkg.versions[ver]) console.log(JSON.stringify(pkg.versions[ver]));
} else if (cmd === "pack" && !args[1].startsWith("-")) {
  if (process.env.FAKE_DELAY_BYTES && !st.delayed) { st.delayed = true; save(); e404(); }
  const bytes = fs.readFileSync(path.join(dir, encodeURIComponent(args[1])));
  fs.writeFileSync(path.join(flag("--pack-destination"), "remote.tgz"), process.env.FAKE_BAD_BYTES ? "wrong" : bytes);
  console.log(JSON.stringify([{ filename: "remote.tgz" }]));
} else if (cmd === "pack") {
  const meta = JSON.parse(fs.readFileSync("package.json", "utf8"));
  const files = [];
  (function walk(d) { for (const f of fs.readdirSync(d).sort()) { const p = path.join(d, f); fs.statSync(p).isDirectory() ? walk(p) : files.push(p); } })(".");
  const body = files.map((f) => f + "\0" + fs.readFileSync(f, "utf8")).join("\n");
  const filename = meta.name.replace("@", "").replace("/", "-") + "-" + meta.version + ".tgz";
  fs.writeFileSync(path.join(flag("--pack-destination"), filename), meta.name + "@" + meta.version + "\n" + body);
  console.log(JSON.stringify([{ filename }]));
} else if (cmd === "publish") {
  const bytes = fs.readFileSync(args[1]);
  const [name, ver] = split(bytes.toString().split("\n")[0]);
  if (args.includes("--dry-run")) { op("publish-dry-run " + name); process.exit(0); }
  const n = fs.existsSync(opsPath) ? fs.readFileSync(opsPath, "utf8").split("\n").filter((l) => l.startsWith("publish ")).length : 0;
  if (process.env.FAKE_FAIL_PUBLISH_AFTER && n >= Number(process.env.FAKE_FAIL_PUBLISH_AFTER)) { console.error("network down"); process.exit(1); }
  const pkg = st.pkgs[name];
  if (pkg.versions[ver]) { console.error("You cannot publish over the previously published versions"); process.exit(1); }
  pkg.versions[ver] = "sha512-" + crypto.createHash("sha512").update(bytes).digest("base64");
  fs.writeFileSync(path.join(dir, encodeURIComponent(name + "@" + ver)), bytes);
  pkg.tags[flag("--tag")] = ver;
  if (!pkg.tags.latest) pkg.tags.latest = ver;
  op("publish " + name + " " + flag("--tag"));
  save();
} else if (cmd === "dist-tag") {
  const [name, ver] = split(args[2]);
  if (!st.pkgs[name].versions[ver]) { console.error("no such version"); process.exit(1); }
  st.pkgs[name].tags[args[3]] = ver;
  op("dist-tag " + name + " " + args[3]);
  save();
} else if (cmd === "install") {
  const spec = args[args.length - 1];
  const [name, sel] = split(spec);
  op("install " + spec);
  const pkg = st.pkgs[name];
  const ver = pkg.versions[sel] ? sel : pkg.tags[sel || "latest"];
  const root = path.join(flag("--prefix"), "node_modules");
  fs.mkdirSync(path.join(root, name), { recursive: true });
  fs.mkdirSync(path.join(root, ".bin"), { recursive: true });
  fs.writeFileSync(path.join(root, name, "package.json"), JSON.stringify({ name, version: ver }));
  for (const bin of name === "kindlingai" ? ["kindling", "kindlingai"] : ["kindling"]) {
    const body = process.env.FAKE_BROKEN_BIN ? "exit 1" : "echo kindling " + ver;
    fs.writeFileSync(path.join(root, ".bin", bin), "#!/bin/sh\n" + body + "\n", { mode: 0o755 });
  }
} else { console.error("fake npm: unsupported " + args.join(" ")); process.exit(2); }
`;

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "kindling-npm-channel-test-"));
const reg = path.join(tmp, "reg");
const dist = path.join(tmp, "dist");
const packs = path.join(tmp, "packs");
const packages = () => JSON.parse(fs.readFileSync(path.join(packs, "packages.json"), "utf8"));
fs.mkdirSync(path.join(tmp, "bin"));
fs.writeFileSync(path.join(tmp, "bin", "npm"), FAKE_NPM, { mode: 0o755 });
fs.mkdirSync(dist);
const sums = [];
for (const asset of ASSETS) {
  const exe = asset.startsWith("windows") ? ".exe" : "";
  const stageDir = fs.mkdtempSync(path.join(tmp, "bin-"));
  fs.writeFileSync(path.join(stageDir, `kindling${exe}`), `#!/bin/sh\necho ${asset}\n`, { mode: 0o755 });
  const file = `kindling-${V}-${asset}.tar.gz`;
  const tar = spawnSync("tar", ["-czf", path.join(dist, file), "-C", stageDir, `kindling${exe}`], {
    env: { ...process.env, COPYFILE_DISABLE: "1" },
  });
  assert.equal(tar.status, 0);
  sums.push(`${crypto.createHash("sha256").update(fs.readFileSync(path.join(dist, file))).digest("hex")}  ${file}`);
}
fs.writeFileSync(path.join(dist, "SHA256SUMS"), `${sums.join("\n")}\n`);

// Fresh registry: every package has OLD as latest and canary.
function seed(edit) {
  fs.rmSync(reg, { recursive: true, force: true });
  fs.mkdirSync(reg);
  const pkgs = {};
  for (const n of ALL) pkgs[n] = { versions: { [OLD]: "sha512-old" }, tags: { latest: OLD, canary: OLD } };
  const s = { pkgs };
  edit?.(s);
  fs.writeFileSync(path.join(reg, "state.json"), JSON.stringify(s));
}
const read = () => JSON.parse(fs.readFileSync(path.join(reg, "state.json"), "utf8"));
const edit = (fn) => {
  const s = read();
  fn(s);
  fs.writeFileSync(path.join(reg, "state.json"), JSON.stringify(s));
};
const ops = () => (fs.existsSync(path.join(reg, "ops.log")) ? fs.readFileSync(path.join(reg, "ops.log"), "utf8").split("\n").filter(Boolean) : []);
const writes = () => ops().filter((l) => /^(publish|dist-tag) /.test(l));
const clearOps = () => fs.rmSync(path.join(reg, "ops.log"), { force: true });

function run(mode, env = {}, args = {}) {
  const base = { ...process.env };
  for (const k of ["NPM_TOKEN", "NODE_AUTH_TOKEN", "PREVIOUS", "REPO_VISIBILITY"]) delete base[k];
  const argv = [CHANNEL, mode, args.version ?? V];
  if (mode === "canary") {
    argv.push(packs, args.pkg);
    base.PACK = JSON.stringify(packages()[args.pkg]);
  } else {
    argv.push(args.dist ?? dist, args.source ?? SOURCE);
    if (mode === "preflight") argv.push(packs);
  }
  return spawnSync("bash", argv, {
    encoding: "utf8",
    env: {
      ...base,
      PATH: `${path.join(tmp, "bin")}${path.delimiter}${process.env.PATH}`,
      FAKE_REG: reg,
      ACTIONS_ID_TOKEN_REQUEST_URL: "https://oidc.invalid",
      ACTIONS_ID_TOKEN_REQUEST_TOKEN: "t",
      PREVIOUS: OLD,
      WAIT_ATTEMPTS: "2",
      WAIT_INTERVAL_SECS: "0",
      ...env,
    },
  });
}
function publishAll(env = {}) {
  ok(run("preflight"));
  for (const pkg of ALL) ok(run("canary", env, { pkg }));
}
function ok(r) {
  assert.equal(r.status, 0, `expected success:\n${r.stdout}\n${r.stderr}`);
  return r;
}
function bad(r, re) {
  assert.notEqual(r.status, 0, `expected failure:\n${r.stdout}`);
  assert.match(r.stderr, re);
}
const tags = (n) => read().pkgs[n].tags;

try {
  // canary publishes platforms then wrappers, sets canary only, never latest.
  seed();
  publishAll();
  assert.deepEqual(writes(), ALL.map((n) => `publish ${n} canary`));
  for (const n of ALL) assert.deepEqual(tags(n), { latest: OLD, canary: V });

  // verify-canary is read only and installs both wrapper names by the canary tag.
  clearOps();
  ok(run("verify-canary"));
  assert.deepEqual(writes(), []);
  assert.deepEqual(ops().filter((l) => l.startsWith("install ")), ["install @kindlingai/cli@canary", "install kindlingai@canary"]);

  // A rerun after the same canary changes nothing.
  clearOps();
  publishAll();
  assert.deepEqual(writes(), []);

  // Stable needs PREVIOUS, accepts PREVIOUS or VERSION per package.
  bad(run("prepare", { PREVIOUS: "" }), /PREVIOUS .* is required/);
  bad(run("prepare", { PREVIOUS: V }), /must be older/);
  ok(run("prepare"));
  edit((s) => (s.pkgs[ALL[0]].tags.latest = V));
  ok(run("prepare"));
  edit((s) => (s.pkgs[ALL[1]].tags.latest = "1.0.0"));
  bad(run("prepare"), /latest is 1\.0\.0, expected 1\.2\.2 or 1\.2\.3/);
  edit((s) => (s.pkgs[ALL[1]].tags.latest = OLD));

  // A superseded candidate (canary moved on, even for one package) is rejected before any write.
  edit((s) => ALL.forEach((n) => ((s.pkgs[n].versions["1.3.0"] = "sha512-new"), (s.pkgs[n].tags.canary = "1.3.0"))));
  clearOps();
  bad(run("prepare"), /canary is 1\.3\.0, expected 1\.2\.3/);
  bad(run("stable"), /candidate superseded/);
  bad(run("verify-canary"), /canary is 1\.3\.0/);
  assert.deepEqual(writes(), []);
  edit((s) => ALL.forEach((n) => (s.pkgs[n].tags.canary = V)));
  edit((s) => (s.pkgs[ALL[2]].tags.canary = "1.3.0"));
  bad(run("stable"), new RegExp(`${ALL[2]}: canary is 1\\.3\\.0`));
  assert.deepEqual(writes(), []);
  edit((s) => (s.pkgs[ALL[2]].tags.canary = V));

  // Stable (partial: first package already promoted) moves the rest in order, leaves canary alone.
  clearOps();
  ok(run("stable"));
  assert.deepEqual(writes(), ALL.slice(1).map((n) => `dist-tag ${n} latest`));
  for (const n of ALL) assert.deepEqual(tags(n), { latest: V, canary: V });

  // verify-stable installs the bare names (npm's default latest) and runs every bin.
  clearOps();
  ok(run("verify-stable"));
  assert.deepEqual(writes(), []);
  assert.deepEqual(ops().filter((l) => l.startsWith("install ")), ["install @kindlingai/cli", "install kindlingai"]);
  clearOps();
  ok(run("stable"));
  assert.deepEqual(writes(), []);

  ok(run("verify-canary"));

  // Stable refuses to downgrade and writes nothing.
  seed();
  publishAll();
  edit((s) => (s.pkgs.kindlingai.tags.latest = "1.4.0"));
  clearOps();
  bad(run("stable"), /kindlingai: latest is 1\.4\.0/);
  assert.deepEqual(writes(), []);
  bad(run("verify-stable"), /latest is 1\.4\.0/);

  // Registry bytes that differ from the staged bytes stop everything before any write.
  seed((s) => (s.pkgs["@kindlingai/cli-linux-x64"].versions[V] = "sha512-other"));
  for (const mode of ["preflight", "prepare", "stable", "verify-canary", "verify-stable", "dry-run"]) {
    bad(run(mode), /different bytes/);
  }
  assert.deepEqual(writes(), []);

  // Stop a new canary before it can supersede an interrupted promotion.
  seed((s) => (s.pkgs.kindlingai.tags.latest = "1.0.0"));
  bad(run("preflight"), /kindlingai: latest is 1\.0\.0, expected 1\.2\.2/);
  assert.deepEqual(writes(), []);
  bad(run("canary", { PREVIOUS: "" }, { pkg: ALL[0] }), /PREVIOUS .* is required/);
  edit((s) => (s.pkgs.kindlingai.tags.latest = V));
  bad(run("preflight"), /latest is 1\.2\.3/);
  assert.deepEqual(writes(), []);

  // Canary never moves backwards: an unpublished older version is refused, a published one is kept.
  seed((s) => ALL.forEach((n) => ((s.pkgs[n].versions["1.3.0"] = "sha512-new"), (s.pkgs[n].tags.canary = "1.3.0"))));
  bad(run("canary", {}, { pkg: ALL[0] }), /would move it backwards/);
  assert.deepEqual(writes(), []);

  // A failed leg can retry independently without repacking or publishing a sibling.
  seed();
  ok(run("preflight"));
  const leg = { pkg: ALL[2] };
  bad(run("canary", {}, { pkg: "unknown" }), /unknown canary package/);
  bad(run("canary", { PACK: JSON.stringify(packages()[ALL[1]]) }, leg), /wrong preflight entry/);
  bad(run("canary", { PACK: JSON.stringify({ ...packages()[leg.pkg], integrity: "wrong" }) }, leg), /differs from preflight/);
  assert.deepEqual(writes(), []);
  for (const pkg of ALL.slice(0, 2)) ok(run("canary", {}, { pkg }));
  bad(run("canary", { FAKE_FAIL_PUBLISH_AFTER: "2" }, leg), /npm publish .* failed/);
  assert.deepEqual(writes(), ALL.slice(0, 2).map((n) => `publish ${n} canary`));
  ok(run("canary", { FAKE_DELAY_BYTES: "1" }, leg));
  bad(run("canary", { FAKE_BAD_BYTES: "1" }, leg), /downloaded npm tarball differs/);
  ok(run("canary", {}, leg));
  assert.deepEqual(writes(), ALL.slice(0, 3).map((n) => `publish ${n} canary`));
  publishAll();
  assert.deepEqual(writes(), ALL.map((n) => `publish ${n} canary`));

  // A first publish might create latest. Require a known prior default.
  seed((s) => delete s.pkgs.kindlingai.tags.latest);
  bad(run("preflight"), /latest is unset/);
  assert.deepEqual(writes(), []);

  // Broken installed CLI fails verification.
  seed();
  publishAll();
  bad(run("verify-canary", { FAKE_BROKEN_BIN: "1" }), /--version gave status 1/);
  bad(run("prepare", { FAKE_BAD_BYTES: "1" }), /downloaded npm tarball differs/);

  // dry-run writes nothing, needs no OIDC or PREVIOUS, and reports the plan.
  seed();
  clearOps();
  const dry = ok(run("dry-run", { ACTIONS_ID_TOKEN_REQUEST_URL: "", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "", PREVIOUS: "" }));
  assert.deepEqual(writes(), []);
  assert.equal(ops().filter((l) => l.startsWith("publish-dry-run")).length, 6);
  assert.match(dry.stdout, /canary plan: publish; stable plan: skipped/);

  // Argument and environment guards.
  for (const mode of ["canary", "stable"]) {
    bad(run(mode, { ACTIONS_ID_TOKEN_REQUEST_URL: "" }, leg), /ACTIONS_ID_TOKEN_REQUEST_URL is missing/);
  }
  bad(run("canary", { NPM_TOKEN: "x" }, leg), /must not be set/);
  bad(run("canary", { NODE_AUTH_TOKEN: "x" }, leg), /must not be set/);
  ok(run("dry-run", { NODE_AUTH_TOKEN: "XXXXX-XXXXX-XXXXX-XXXXX" }));
  bad(run("bogus"), /MODE must be one of/);
  bad(run("canary", {}, { ...leg, version: "1.2.3-rc.1" }), /plain X\.Y\.Z/);
  bad(run("preflight", {}, { dist: "relative" }), /DIST must be an absolute/);
  bad(run("preflight", {}, { source: "/nonexistent" }), /SOURCE must be an absolute/);
  const tampered = path.join(tmp, "tampered");
  fs.cpSync(dist, tampered, { recursive: true });
  fs.appendFileSync(path.join(tampered, `kindling-${V}-linux-x64.tar.gz`), "x");
  bad(run("preflight", {}, { dist: tampered }), /does not match SHA256SUMS/);
  fs.rmSync(path.join(tampered, `kindling-${V}-windows-x64.tar.gz`));
  bad(run("verify-canary", {}, { dist: tampered }), /does not match SHA256SUMS|missing release asset/);

  console.log("PASS: npm-channel self-tests succeeded.");
} finally {
  fs.rmSync(tmp, { recursive: true, force: true });
}
