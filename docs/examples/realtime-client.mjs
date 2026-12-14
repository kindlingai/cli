#!/usr/bin/env node
// Voice conversation client for a Tessera live server (docs/realtime.md). Node 24+, no dependencies.
// Streams a WAV or raw PCM16 mono file (or stdin) as the microphone, prints transcripts,
// writes the reply audio to a WAV file and can pipe it to a player.
import { spawn } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { parseArgs } from "node:util";

const USAGE = `usage: realtime-client.mjs --model NAME (--input FILE|- | --text TEXT) [options]
  --url URL              server base, default ws://127.0.0.1:8080 (http:// and https:// also work)
  --model NAME           model name from GET /v1/models
  --key KEY              API key, default $TESSERA_API_KEY
  --input FILE|-         WAV (16-bit mono) or raw PCM16 mono file; - reads raw PCM16 from stdin
  --rate HZ              rate of raw PCM input, default 16000
  --text TEXT            send a text message instead of audio
  --text-only            ask for a text reply instead of audio
  --manual               no server turn detection: commit the buffer and ask for the reply
  --voice NAME           reply voice; --voices lists them
  --instructions TEXT    system instructions
  --tool                 declare a get_time function and answer its calls
  --out FILE             reply audio as WAV, default reply.wav
  --out-rate HZ          reply sample rate, default 24000
  --play CMD             pipe reply PCM16 to a player, {rate} is replaced, e.g. "play -q -t raw -r {rate} -e signed-integer -b 16 -c 1 -"
  --cancel-after-ms N    send response.cancel N ms after the reply starts
  --truncate-after-ms N  after N ms of reply audio, behave as if the user barged in
  --tail-ms N            silence sent after the input so turn detection can close the turn, default 1500
  --timeout-s N          give up after N seconds, default 60, 0 for none
  --voices               print the voices of the model and exit`;

let o;
try {
  o = parseArgs({
    options: {
      url: { type: "string", default: "ws://127.0.0.1:8080" },
      model: { type: "string" },
      key: { type: "string", default: process.env.TESSERA_API_KEY },
      input: { type: "string" },
      rate: { type: "string", default: "16000" },
      text: { type: "string" },
      "text-only": { type: "boolean" },
      manual: { type: "boolean" },
      voice: { type: "string" },
      instructions: { type: "string", default: "Answer in one short sentence." },
      tool: { type: "boolean" },
      out: { type: "string", default: "reply.wav" },
      "out-rate": { type: "string", default: "24000" },
      play: { type: "string" },
      "cancel-after-ms": { type: "string" },
      "truncate-after-ms": { type: "string" },
      "tail-ms": { type: "string", default: "1500" },
      "timeout-s": { type: "string", default: "60" },
      voices: { type: "boolean" },
    },
  }).values;
} catch (e) {
  die(`${e.message}\n${USAGE}`);
}
function die(msg) {
  console.error(msg);
  process.exit(2);
}

const log = (...a) => console.error(...a);
const sleep = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms)));
const outRate = Number(o["out-rate"]);
if (!Number.isInteger(outRate) || outRate < 8000 || outRate > 48000) die("--out-rate must be 8000 to 48000");

const wsUrl = new URL(o.url);
wsUrl.protocol = wsUrl.protocol.replace("http", "ws");
const httpUrl = new URL(wsUrl);
httpUrl.protocol = wsUrl.protocol.replace("ws", "http");
const headers = o.key ? { authorization: `Bearer ${o.key}` } : {};
const at = (base, path, query) => {
  const u = new URL(base);
  u.pathname = path;
  for (const [k, v] of Object.entries(query)) if (v !== undefined) u.searchParams.set(k, v);
  return u;
};

if (o.voices) {
  const r = await fetch(at(httpUrl, "/v1/audio/voices", { model: o.model }), { headers });
  if (!r.ok) die(`${r.status} ${await r.text()}`);
  for (const v of (await r.json()).voices) console.log(v.name);
  process.exit(0);
}
if ((o.input === undefined) === (o.text === undefined)) die(`give exactly one of --input and --text\n${USAGE}`);

// Input audio: WAV or raw PCM16 mono. Stereo must be downmixed before it gets here.
let pcm = Buffer.alloc(0);
let inRate = Number(o.rate);
if (o.input && o.input !== "-") {
  const b = readFileSync(o.input);
  if (b.toString("latin1", 0, 4) !== "RIFF") pcm = b;
  else {
    let fmt, data;
    for (let p = 12; p + 8 <= b.length && !data; ) {
      const id = b.toString("latin1", p, p + 4);
      const len = b.readUInt32LE(p + 4);
      if (id === "fmt ") fmt = { tag: b.readUInt16LE(p + 8), ch: b.readUInt16LE(p + 10), rate: b.readUInt32LE(p + 12), bits: b.readUInt16LE(p + 22) };
      if (id === "data") data = b.subarray(p + 8, p + 8 + len);
      p += 8 + len + (len & 1);
    }
    if (!fmt || !data) die(`${o.input}: not a WAV file`);
    if (fmt.tag !== 1 || fmt.bits !== 16 || fmt.ch !== 1) {
      die(`${o.input}: need 16-bit PCM mono, got ${fmt.bits}-bit, ${fmt.ch} channel(s). Convert: ffmpeg -i in.wav -ac 1 -ar 16000 -c:a pcm_s16le out.wav`);
    }
    pcm = data;
    inRate = fmt.rate;
  }
}
if (!Number.isInteger(inRate) || inRate < 8000 || inRate > 48000) die("input rate must be 8000 to 48000");
pcm = pcm.subarray(0, pcm.length & ~1); // whole samples only

const TOOL = {
  type: "function",
  name: "get_time",
  description: "Returns the current UTC time as an ISO 8601 string.",
  parameters: { type: "object", properties: {} },
};
const tools = { get_time: () => new Date().toISOString() };

const ws = new WebSocket(at(wsUrl, "/v1/realtime", { model: o.model, intent: "conversation" }), { protocols: ["realtime"], headers });
const send = (ev) => ws.send(JSON.stringify(ev));

let opened = false, ready = false, done = false, inputDone = o.text !== undefined;
let owed = 0; // replies we expect: one per response.create sent and one per transcribed turn
let active = 0, finished = 0, calls = [], idle, cancelTimer = false;
let item = null, cut = null, chunks = [], recvSamples = 0, queueEnd = 0, player = null;
const heard = []; // reply PCM that was played, for the output file

// What the speaker has rendered: audio received minus audio still queued. Replace with your device clock.
function playedMs() {
  const received = (recvSamples / outRate) * 1000;
  return Math.floor(Math.max(0, received - Math.max(0, queueEnd - performance.now())));
}
function keep(limitMs) {
  let b = Buffer.concat(chunks);
  chunks = [];
  if (limitMs !== undefined) b = b.subarray(0, 2 * Math.floor((limitMs * outRate) / 1000));
  heard.push(b);
}
// Only a reply that is still arriving or playing can be cut; truncating a finished one would mark it interrupted.
function truncate(why) {
  if (!item || cut === item || (active === 0 && queueEnd <= performance.now())) return;
  const ms = playedMs();
  log(`truncate ${item} at ${ms} ms (${why})`);
  player?.kill("SIGKILL");
  player = null;
  keep(ms);
  cut = item;
  send({ type: "conversation.item.truncate", item_id: item, content_index: 0, audio_end_ms: ms });
}
function audio(e) {
  if (e.item_id === cut) return; // already in flight when we cut
  if (e.item_id !== item) {
    item = e.item_id;
    recvSamples = queueEnd = 0;
    if (o.play) {
      const [cmd, ...args] = o.play.replaceAll("{rate}", String(outRate)).split(/\s+/);
      player = spawn(cmd, args, { stdio: ["pipe", "inherit", "inherit"] });
      player.on("error", (err) => (log(`player: ${err.message}`), (player = null)));
      player.stdin.on("error", () => {});
    }
  }
  const b = Buffer.from(e.delta, "base64");
  queueEnd = Math.max(queueEnd, performance.now()) + (b.length / 2 / outRate) * 1000;
  recvSamples += b.length / 2;
  chunks.push(b);
  player?.stdin.write(b);
}
function started() {
  if (cancelTimer) return;
  cancelTimer = true;
  if (o["cancel-after-ms"]) setTimeout(() => send({ type: "response.cancel" }), Number(o["cancel-after-ms"]));
  if (o["truncate-after-ms"]) setTimeout(() => truncate("simulated barge-in"), Number(o["truncate-after-ms"]));
}

function wav(b, rate) {
  const h = Buffer.alloc(44);
  h.write("RIFF", 0); h.writeUInt32LE(36 + b.length, 4); h.write("WAVEfmt ", 8);
  h.writeUInt32LE(16, 16); h.writeUInt16LE(1, 20); h.writeUInt16LE(1, 22);
  h.writeUInt32LE(rate, 24); h.writeUInt32LE(rate * 2, 28); h.writeUInt16LE(2, 32); h.writeUInt16LE(16, 34);
  h.write("data", 36); h.writeUInt32LE(b.length, 40);
  return Buffer.concat([h, b]);
}
function finish(code) {
  if (done) return;
  done = true;
  clearTimeout(idle);
  player?.stdin.end();
  const reply = Buffer.concat(heard);
  if (reply.length) {
    writeFileSync(o.out, wav(reply, outRate));
    log(`wrote ${o.out} (${((reply.length / 2 / outRate)).toFixed(2)} s)`);
  }
  if (ws.readyState === WebSocket.OPEN) ws.close(1000, "done");
  setTimeout(() => process.exit(code), 500);
}
// The run ends when the input is sent, every expected reply is done and the server has been quiet.
function settle() {
  clearTimeout(idle);
  if (inputDone && owed === 0 && active === 0 && finished > 0 && calls.length === 0) idle = setTimeout(() => finish(0), 1000);
}

// Streams `b` as 20 ms appends. Paced input arrives at the speed of a microphone.
async function append(b, paced) {
  const size = 2 * Math.round(inRate * 0.02);
  const t0 = performance.now();
  for (let i = 0, k = 0; i < b.length && !done; i += size, k++) {
    if (paced) await sleep(t0 + k * 20 - performance.now());
    send({ type: "input_audio_buffer.append", audio: b.subarray(i, i + size).toString("base64") });
  }
}
async function speak() {
  if (o.input === "-") {
    let rest = Buffer.alloc(0);
    for await (const b of process.stdin) {
      rest = Buffer.concat([rest, b]);
      const n = rest.length & ~1; // PCM16 needs whole samples
      await append(rest.subarray(0, n), false);
      rest = rest.subarray(n);
    }
  } else await append(pcm, true);
  if (o.manual) {
    send({ type: "input_audio_buffer.commit" });
    send({ type: "response.create" });
    owed++;
  } else await append(Buffer.alloc(2 * Math.round((inRate * Number(o["tail-ms"])) / 1000)), true);
  inputDone = true;
  settle();
}
function begin() {
  if (o.text !== undefined) {
    send({ type: "conversation.item.create", item: { type: "message", role: "user", content: [{ type: "input_text", text: o.text }] } });
    send({ type: "response.create" });
    owed++;
  } else speak();
}

const handlers = {
  "session.created"() {
    send({
      type: "session.update",
      session: {
        instructions: o.instructions,
        ...(o["text-only"] && { output_modalities: ["text"] }),
        ...(o.tool && { tools: [TOOL] }),
        audio: {
          input: {
            format: { type: "audio/pcm", rate: inRate },
            turn_detection: o.manual ? null : { type: "server_vad", create_response: true, interrupt_response: true },
          },
          output: { format: { type: "audio/pcm", rate: outRate }, ...(o.voice && { voice: o.voice }) },
        },
      },
    });
  },
  "session.updated"() {
    if (ready) return;
    ready = true;
    begin();
  },
  "input_audio_buffer.speech_started"(e) {
    log(`speech started at ${e.audio_start_ms} ms`);
    if (e.interrupt_response) truncate("user speech");
  },
  "input_audio_buffer.speech_stopped"(e) {
    log(`speech stopped at ${e.audio_end_ms} ms`);
  },
  "conversation.item.input_audio_transcription.delta"(e) {
    process.stderr.write(e.delta);
  },
  "conversation.item.input_audio_transcription.completed"(e) {
    log(`\nyou: ${e.transcript}`);
    if (!o.manual && e.transcript.trim()) owed++;
  },
  "response.created"() {
    owed--;
    active++;
  },
  "response.output_audio_transcript.delta"(e) {
    started();
    process.stdout.write(e.delta);
  },
  "response.output_text.delta"(e) {
    started();
    process.stdout.write(e.delta);
  },
  "response.output_audio.delta"(e) {
    started();
    audio(e);
  },
  "response.output_audio_transcript.done"() {
    process.stdout.write("\n");
  },
  "response.output_text.done"() {
    process.stdout.write("\n");
  },
  "response.function_call_arguments.done"(e) {
    calls.push(e);
  },
  "conversation.item.truncated"(e) {
    log(`server kept the reply up to ${e.audio_end_ms} ms`);
  },
  "response.done"(e) {
    const r = e.response;
    active--;
    finished++;
    if (cut !== item) keep();
    else chunks = [];
    player?.stdin.end();
    player = null;
    log(`response ${r.status}${r.metadata?.e2e_s != null ? `, first audio ${r.metadata.e2e_s} s after the last voiced append` : ""}`);
    if (calls.length) {
      for (const c of calls) {
        const out = tools[c.name]?.(JSON.parse(c.arguments)) ?? `unknown function ${c.name}`;
        log(`tool ${c.name}(${c.arguments}) -> ${out}`);
        send({ type: "conversation.item.create", item: { type: "function_call_output", call_id: c.call_id, output: String(out) } });
      }
      calls = [];
      send({ type: "response.create" });
      owed++;
    }
  },
  error(e) {
    const x = e.error;
    log(`error ${x.type}/${x.code}${x.param ? ` (${x.param})` : ""}: ${x.message}`);
    if (!ready) finish(1);
  },
};

ws.onopen = () => (opened = true);
ws.onmessage = ({ data }) => {
  const e = JSON.parse(data);
  handlers[e.type]?.(e);
  settle();
};
ws.onerror = async () => {
  if (opened || done) return;
  // The browser WebSocket API hides the HTTP status; a plain GET shows why the upgrade failed.
  const r = await fetch(at(httpUrl, "/v1/realtime", { model: o.model, intent: "conversation" }), { headers }).catch((e) => e);
  log(`connection failed: ${r instanceof Response ? `${r.status} ${await r.text()}` : r.message}`);
  finish(1);
};
ws.onclose = (e) => {
  if (!opened) return; // onerror reports failed handshakes
  if (!done) log(`socket closed (${e.code} ${e.reason})`);
  finish(done ? 0 : 1);
};
if (Number(o["timeout-s"]) > 0) setTimeout(() => (log("timed out"), finish(1)), Number(o["timeout-s"]) * 1000);
process.on("SIGINT", () => finish(0));
