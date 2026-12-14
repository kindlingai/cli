// Runs realtime-client.mjs against a scripted WebSocket server: node --test docs/examples
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

const CLIENT = new URL("realtime-client.mjs", import.meta.url).pathname;
const dir = mkdtempSync(join(tmpdir(), "realtime-client-"));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// A server that speaks just enough WebSocket. `script.event(ev, send, ctx)` answers each client event.
async function serve(script) {
  const ctx = { requests: [], events: [] };
  const srv = createServer((sock) => {
    let buf = Buffer.alloc(0), upgraded = false;
    const send = (ev) => {
      const p = Buffer.from(JSON.stringify(ev));
      assert.ok(p.length < 65536);
      const head = p.length < 126 ? [0x81, p.length] : [0x81, 126, p.length >> 8, p.length & 255];
      sock.write(Buffer.concat([Buffer.from(head), p]));
    };
    sock.on("error", () => {});
    sock.on("data", (d) => {
      buf = Buffer.concat([buf, d]);
      if (!upgraded) {
        const end = buf.indexOf("\r\n\r\n");
        if (end < 0) return;
        const [line, ...rest] = buf.subarray(0, end).toString().split("\r\n");
        const headers = Object.fromEntries(rest.map((l) => [l.slice(0, l.indexOf(":")).toLowerCase(), l.slice(l.indexOf(":") + 1).trim()]));
        buf = buf.subarray(end + 4);
        ctx.requests.push({ line, headers });
        const refuse = (status, body) =>
          sock.end(`HTTP/1.1 ${status}\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\nConnection: close\r\n\r\n${body}`);
        if (script.key && headers.authorization !== `Bearer ${script.key}`) return refuse("401 Unauthorized", '{"error":{"message":"invalid api key"}}');
        if (!headers.upgrade) return refuse("426 Upgrade Required", '{"error":{"message":"missing websocket upgrade headers"}}');
        const accept = createHash("sha1").update(headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
        sock.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: realtime\r\n\r\n`);
        upgraded = true;
        send({ type: "session.created", session: { id: "sess_1" } });
      }
      while (upgraded && buf.length >= 2) {
        const op = buf[0] & 15;
        let len = buf[1] & 127, off = 2;
        if (len === 126) (len = buf.readUInt16BE(2)), (off = 4);
        if (len === 127) (len = Number(buf.readBigUInt64BE(2))), (off = 10);
        if (buf.length < off + 4 + len) return;
        const mask = buf.subarray(off, off + 4);
        const payload = Buffer.from(buf.subarray(off + 4, off + 4 + len)).map((b, i) => b ^ mask[i % 4]);
        buf = buf.subarray(off + 4 + len);
        if (op === 8) return sock.end(Buffer.from([0x88, 0]));
        if (op !== 1) continue;
        const ev = JSON.parse(payload.toString());
        ctx.events.push(ev);
        if (ev.type === "session.update") send({ type: "session.updated", session: { id: "sess_1" } });
        script.event?.(ev, send, ctx);
      }
    });
  });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  ctx.port = srv.address().port;
  ctx.close = () => srv.close();
  return ctx;
}

// A reply of `ms` milliseconds of 24 kHz audio in 100 ms deltas, paced like a speech engine. Stops when ctx.stop is set.
async function reply(send, ctx, ms = 200) {
  const id = `resp_${ctx.events.length}`, item = `item_${id}`;
  send({ type: "response.created", response: { id, status: "in_progress" } });
  send({ type: "response.output_audio_transcript.delta", response_id: id, item_id: item, delta: "Hello there." });
  ctx.sentMs = 0;
  for (; ctx.sentMs < ms && !ctx.stop; ctx.sentMs += 100) {
    send({ type: "response.output_audio.delta", response_id: id, item_id: item, delta: Buffer.alloc(4800, 1).toString("base64") });
    await sleep(100);
  }
  if (ctx.stop) return send({ type: "response.done", response: { id, status: "cancelled" } });
  send({ type: "response.output_audio_transcript.done", item_id: item, transcript: "Hello there." });
  send({ type: "response.output_audio.done", item_id: item });
  send({ type: "response.done", response: { id, status: "completed", metadata: { e2e_s: 0.25 } } });
}

function run(ctx, args, stdin = []) {
  const out = join(dir, `reply-${Math.random().toString(36).slice(2)}.wav`);
  const p = spawn(process.execPath, [CLIENT, "--url", `ws://127.0.0.1:${ctx.port}`, "--model", "m", "--key", "k", "--out", out, "--timeout-s", "20", ...args]);
  let stdout = "", stderr = "";
  for (const b of stdin) p.stdin.write(b);
  p.stdin.end();
  p.stdout.on("data", (d) => (stdout += d));
  p.stderr.on("data", (d) => (stderr += d));
  return new Promise((r) => p.on("close", (code) => r({ code, stdout, stderr, out })));
}

function wav(pcm, rate, channels = 1) {
  const h = Buffer.alloc(44);
  h.write("RIFF", 0); h.writeUInt32LE(36 + pcm.length, 4); h.write("WAVEfmt ", 8);
  h.writeUInt32LE(16, 16); h.writeUInt16LE(1, 20); h.writeUInt16LE(channels, 22);
  h.writeUInt32LE(rate, 24); h.writeUInt32LE(rate * 2 * channels, 28); h.writeUInt16LE(2 * channels, 32); h.writeUInt16LE(16, 34);
  h.write("data", 36); h.writeUInt32LE(pcm.length, 40);
  return Buffer.concat([h, pcm]);
}

test("text turn: handshake, session.update, audio reply file", async () => {
  const ctx = await serve({
    key: "k",
    async event(ev, send, c) {
      if (ev.type !== "response.create") return;
      await reply(send, c, 200);
      await sleep(300); // the reply has finished playing: speech now must not truncate it
      send({ type: "input_audio_buffer.speech_started", audio_start_ms: 0, interrupt_response: true });
    },
  });
  const r = await run(ctx, ["--text", "hi", "--play", "wc -c"]);
  ctx.close();
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /\b9600\b/); // the player received both deltas
  assert.ok(!ctx.events.some((e) => e.type === "conversation.item.truncate"));
  const { line, headers } = ctx.requests[0];
  assert.match(line, /^GET \/v1\/realtime\?model=m&intent=conversation HTTP/);
  assert.equal(headers.authorization, "Bearer k");
  assert.equal(headers["sec-websocket-protocol"], "realtime");
  const update = ctx.events.find((e) => e.type === "session.update").session;
  assert.deepEqual(update.audio.output.format, { type: "audio/pcm", rate: 24000 });
  assert.equal(update.audio.input.turn_detection.interrupt_response, true);
  const item = ctx.events.find((e) => e.type === "conversation.item.create").item;
  assert.deepEqual([item.role, item.content[0].text], ["user", "hi"]);
  assert.match(r.stdout, /Hello there\./);
  assert.equal(readFileSync(r.out).length, 44 + 2 * 4800); // two 100 ms deltas
});

test("function call: output goes back with the same call_id, then a new response.create", async () => {
  let n = 0;
  const ctx = await serve({
    key: "k",
    event(ev, send) {
      if (ev.type !== "response.create") return;
      send({ type: "response.created", response: { id: `r${++n}` } });
      if (n === 1) send({ type: "response.function_call_arguments.done", call_id: "call_1", item_id: "call_1", name: "get_time", arguments: "{}" });
      else send({ type: "response.output_text.delta", delta: "Noon." }), send({ type: "response.output_text.done", text: "Noon." });
      send({ type: "response.done", response: { id: `r${n}`, status: "completed" } });
    },
  });
  const r = await run(ctx, ["--text", "time?", "--text-only", "--tool"]);
  ctx.close();
  assert.equal(r.code, 0, r.stderr);
  const update = ctx.events.find((e) => e.type === "session.update").session;
  assert.deepEqual([update.output_modalities, update.tools[0].name], [["text"], "get_time"]);
  const types = ctx.events.map((e) => e.type).filter((t) => t !== "session.update");
  assert.deepEqual(types, ["conversation.item.create", "response.create", "conversation.item.create", "response.create"]);
  const output = ctx.events[3].item;
  assert.deepEqual([output.type, output.call_id], ["function_call_output", "call_1"]);
  assert.match(output.output, /^\d{4}-\d\d-\d\dT/);
  assert.match(r.stdout, /Noon\./);
});

test("audio input: 20 ms appends at the file rate", async () => {
  let bytes = 0, chunks = new Set(), replied = false;
  const ctx = await serve({
    key: "k",
    event(ev, send, c) {
      if (ev.type !== "input_audio_buffer.append") return;
      const n = Buffer.from(ev.audio, "base64").length;
      bytes += n;
      chunks.add(n);
      if (bytes === 16000 + 6400 && !replied) {
        replied = true;
        send({ type: "input_audio_buffer.speech_started", audio_start_ms: 0, interrupt_response: true });
        send({ type: "conversation.item.input_audio_transcription.delta", delta: "hel" });
        send({ type: "conversation.item.input_audio_transcription.completed", transcript: "hello" });
        reply(send, c, 100);
      }
    },
  });
  const input = join(dir, "in.wav");
  writeFileSync(input, wav(Buffer.alloc(16000), 16000)); // 0.5 s
  const r = await run(ctx, ["--input", input, "--tail-ms", "200"]);
  ctx.close();
  assert.equal(r.code, 0, r.stderr);
  assert.deepEqual([...chunks], [640]);
  assert.equal(bytes, 22400);
  const update = ctx.events.find((e) => e.type === "session.update").session;
  assert.deepEqual(update.audio.input.format, { type: "audio/pcm", rate: 16000 });
  assert.match(r.stderr, /you: hello/);
});

test("truncate reports the audio that was played and the file keeps only that", async () => {
  const ctx = await serve({
    key: "k",
    event(ev, send, c) {
      if (ev.type === "response.create") reply(send, c, 3000);
      if (ev.type === "conversation.item.truncate") {
        c.stop = true;
        send({ type: "conversation.item.truncated", item_id: ev.item_id, content_index: 0, audio_end_ms: ev.audio_end_ms });
      }
    },
  });
  const r = await run(ctx, ["--text", "talk", "--truncate-after-ms", "450"]);
  ctx.close();
  assert.equal(r.code, 0, r.stderr);
  const cut = ctx.events.find((e) => e.type === "conversation.item.truncate");
  assert.equal(cut.content_index, 0);
  assert.match(cut.item_id, /^item_resp_/);
  assert.ok(cut.audio_end_ms >= 300 && cut.audio_end_ms <= ctx.sentMs, `${cut.audio_end_ms} of ${ctx.sentMs}`);
  assert.equal(readFileSync(r.out).length, 44 + 2 * Math.floor((cut.audio_end_ms * 24000) / 1000));
});

test("response.cancel after the reply starts", async () => {
  const ctx = await serve({
    key: "k",
    event(ev, send, c) {
      if (ev.type === "response.create") reply(send, c, 3000);
      if (ev.type === "response.cancel") c.stop = true;
    },
  });
  const r = await run(ctx, ["--text", "talk", "--cancel-after-ms", "250"]);
  ctx.close();
  assert.equal(r.code, 0, r.stderr);
  assert.ok(ctx.events.some((e) => e.type === "response.cancel"));
  assert.match(r.stderr, /response cancelled/);
});

test("a refused upgrade reports the HTTP status", async () => {
  const ctx = await serve({ key: "other" });
  const r = await run(ctx, ["--text", "hi"]);
  ctx.close();
  assert.equal(r.code, 1);
  assert.match(r.stderr, /connection failed: 401 .*invalid api key/);
});

test("stereo input is refused before connecting", async () => {
  const input = join(dir, "stereo.wav");
  writeFileSync(input, wav(Buffer.alloc(3200), 16000, 2));
  const r = await run({ port: 1 }, ["--input", input]);
  assert.equal(r.code, 2);
  assert.match(r.stderr, /need 16-bit PCM mono/);
});

test("stdin PCM with manual turns: odd reads stay sample aligned, then commit and response.create", async () => {
  const ctx = await serve({ key: "k", event: (ev, send, c) => ev.type === "response.create" && reply(send, c, 100) });
  const r = await run(ctx, ["--input", "-", "--rate", "8000", "--manual"], [Buffer.alloc(1001), Buffer.alloc(2999)]);
  ctx.close();
  assert.equal(r.code, 0, r.stderr);
  const appends = ctx.events.filter((e) => e.type === "input_audio_buffer.append");
  assert.equal(appends.reduce((n, e) => n + Buffer.from(e.audio, "base64").length, 0), 4000);
  assert.ok(appends.every((e) => Buffer.from(e.audio, "base64").length % 2 === 0));
  assert.deepEqual(ctx.events.slice(-2).map((e) => e.type), ["input_audio_buffer.commit", "response.create"]);
  const update = ctx.events.find((e) => e.type === "session.update").session;
  assert.deepEqual([update.audio.input.format.rate, update.audio.input.turn_detection], [8000, null]);
});
