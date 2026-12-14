# Realtime voice sessions

A Tessera server that runs speech recognition, a text model and (optionally) speech synthesis in one process serves a full voice conversation over a WebSocket. Kindling calls this workload Live Voice (`live` in recipes and in `kindling_workload`). The protocol is a subset of the OpenAI Realtime API, so most Realtime clients connect after a URL change.

This page is the wire reference for the direct Tessera connection. [live.md](live.md) covers choosing and starting a Live Voice model. Audio, transcripts and replies go only to the Tessera process you connect to.

Requirements:

- Tessera engine 0.8.0 or newer, serving a model started with `task = live` (a streaming speech recognizer plus a text model; a speech model is optional).
- A client that can open a WebSocket and send base64 PCM16 audio. The [example client](examples/realtime-client.mjs) needs only Node 24 or newer and has no dependencies.

## Try it

```sh
# 1. List models. A Live Voice model has realtime and conversation set to true,
#    and speech set to true when it can talk.
curl -s -H "Authorization: Bearer $TESSERA_API_KEY" http://HOST:PORT/v1/models \
  | jq '.data[] | {id, realtime, conversation, speech}'

# 2. Text in, spoken reply out (written to hello.wav).
node docs/examples/realtime-client.mjs --url ws://HOST:PORT --model NAME \
  --text "Say hello." --out hello.wav

# 3. A recording as the microphone. The file must be 16-bit mono.
ffmpeg -i question.m4a -ac 1 -ar 16000 -c:a pcm_s16le question.wav
node docs/examples/realtime-client.mjs --url ws://HOST:PORT --model NAME \
  --input question.wav --out reply.wav
```

Leave out `--key` when the server has no API key, or set `TESSERA_API_KEY`. The client prints the transcript of what it heard on stderr and the reply text on stdout. Run `node --test docs/examples/realtime-client.test.mjs` to check the client against a scripted local server without a model.

### Microphone and speaker

Use headphones. Tessera does not cancel echo, so a speaker that feeds the microphone makes the model hear itself and interrupt its own reply.

```sh
# macOS or Linux with SoX (brew install sox, apt install sox)
rec -q -t raw -r 16000 -c 1 -b 16 -e signed-integer - \
  | node docs/examples/realtime-client.mjs --url ws://HOST:PORT --model NAME \
      --input - --rate 16000 --timeout-s 0 \
      --play "play -q -t raw -r {rate} -e signed-integer -b 16 -c 1 -"

# Linux with ALSA
arecord -q -f S16_LE -r 16000 -c 1 -t raw \
  | node docs/examples/realtime-client.mjs --url ws://HOST:PORT --model NAME \
      --input - --rate 16000 --timeout-s 0 --play "aplay -q -t raw -f S16_LE -r {rate} -c 1"
```

`--input -` reads raw PCM16 mono from stdin and forwards it as it arrives. Press Ctrl-C to stop. `--play` starts the command once per reply, writes raw PCM16 mono to its stdin and replaces `{rate}` with the output rate. When the server reports that you interrupted a reply, the client kills the player and sends the playback offset described under [Playback offsets and truncation](#playback-offsets-and-truncation). `--truncate-after-ms 1500` exercises that path without speaking, `--cancel-after-ms 1500` exercises `response.cancel`, `--text-only` asks for a text reply, `--manual` turns server turn detection off, `--tool` declares a `get_time` function, and `--voices` lists voices.

The client's playback position is an estimate: audio received minus audio still queued. A real application should report the position of its output device.

## Connect

```text
GET /v1/realtime?model=NAME&intent=conversation
GET /v1/realtime?model=NAME&intent=transcription
```

| Query | Meaning |
| --- | --- |
| `model` | Model name from `/v1/models`. Always send it. |
| `intent` | `conversation` runs recognizer, text model and speech. `transcription` runs the recognizer alone on the same server and never calls the text model. Without `intent`, a model with a text model gets `conversation`. |
| `lookahead` | Optional recognizer lookahead. Conversations default to the smallest supported value (80 ms steps for the default recognizer). |

The upgrade needs the usual WebSocket headers. A `Sec-WebSocket-Protocol: realtime` request header is accepted and echoed but not required. Use `ws://` on a trusted network and `wss://` behind a TLS terminator. Any proxy between client and server has to forward the upgrade, the `Authorization` header and the query string unchanged.

### Authentication

If the server was started with an API key, send it in one of these ways. Without a key on the server, no header is needed.

| Where | Value |
| --- | --- |
| `Authorization` header | `Bearer KEY` |
| `x-api-key` header | `KEY` |
| `Sec-WebSocket-Protocol` | `realtime, openai-insecure-api-key.KEY` (for browsers, which cannot set headers on a WebSocket) |

Node 24 accepts headers as the second constructor argument: `new WebSocket(url, { protocols: ["realtime"], headers: { authorization: "Bearer KEY" } })`. A missing or wrong key answers `401` before the upgrade. `/health` needs no key.

### Discovering capabilities

`GET /v1/models` lists one card per model:

| Field | Meaning |
| --- | --- |
| `realtime: true` | Streaming speech recognition. Transcription sessions work. An ASR-only model sets this too. |
| `conversation: true` | Recognizer and text model are both loaded, so `intent=conversation` works. |
| `speech: true` | A speech model is loaded, so replies can be audio and `/v1/audio/voices` works. |

Engine 0.8.0 does not send `conversation`. For those servers, treat a Kindling card with `kindling_workload` equal to `live` and `realtime: true` as a conversation model, and use `speech` alone to decide whether audio replies are possible. Do not treat `realtime` by itself as a conversation, because transcription-only models set it as well.

Voices come from `GET /v1/audio/voices?model=NAME`:

```json
{"object":"list","voices":[{"name":"ada","text":"...","frames":412,"sample_rate":44100}]}
```

The name `default` is always valid. A model without a speech model answers `400`.

## Event flow

Every message is a JSON text frame with a `type`. Binary frames are rejected. A message can be up to 32 MiB.

```text
client                                   server
                                         session.created
session.update                      ->
                                         session.updated
input_audio_buffer.append (many)    ->
                                         input_audio_buffer.speech_started
                                         conversation.item.input_audio_transcription.delta (many)
                                         input_audio_buffer.speech_stopped
                                         input_audio_buffer.committed
                                         conversation.item.input_audio_transcription.completed
                                         response.created
                                         response.output_audio_transcript.delta / response.output_audio.delta (many)
                                         response.output_audio_transcript.done
                                         response.output_audio.done
                                         response.done
```

Details of the order are not fixed. The server can start a reply before the turn closes and holds all of its events until the turn is confirmed. If you keep talking, that reply is withdrawn and none of its events are sent.

### Events from the client

| Event | Use |
| --- | --- |
| `session.update` | Change settings. Fields you omit keep their value. See [Session settings](#session-settings). |
| `input_audio_buffer.append` | `audio` is base64 PCM16. See [Audio format](#audio-format). |
| `input_audio_buffer.commit` | End the current turn now. Produces `committed` and the transcript. Does not start a reply by itself. |
| `input_audio_buffer.clear` | Drop buffered audio and reset the audio timeline. Answered with `input_audio_buffer.cleared`. |
| `conversation.item.create` | Add a `user`, `assistant` or `system` text message, or a `function_call_output`. Nothing is sent back. |
| `response.create` | Ask for a reply. Optional `response.instructions` replace the session instructions for this reply. |
| `response.cancel` | Stop the active reply. Optional `response_id`. |
| `conversation.item.truncate` | Report how much reply audio was played. See [Playback offsets and truncation](#playback-offsets-and-truncation). |

Add an `event_id` string to any client event to find it again in an `error`. Other event types answer with `error` code `invalid_value`, param `type`.

Events that arrive while a reply is active wait their turn: items are added and `response.create` starts a reply after the current one ends. `response.cancel` and `conversation.item.truncate` act at once. A `system` item never starts a reply.

### Events from the server

| Event | Content |
| --- | --- |
| `session.created`, `session.updated` | `session` with `id`, `input_audio_format`, `input_audio_transcription`, `turn_detection` and `audio.input`. Instructions, tools, voice and output settings are not echoed. |
| `input_audio_buffer.speech_started` | `audio_start_ms`, `item_id`, and in a conversation `interrupt_response` (whether this speech also stops a reply). |
| `input_audio_buffer.speech_stopped` | `audio_end_ms`, `item_id`. |
| `input_audio_buffer.committed` | `item_id` of the user turn, `previous_item_id`. |
| `conversation.item.input_audio_transcription.delta` | `item_id`, `content_index` 0, `delta` (text to append), optional `speaker`. |
| `conversation.item.input_audio_transcription.completed` | `transcript`, optional `words` and `speaker`. |
| `response.created` | `response` with `id`, `status` `in_progress`. |
| `response.output_audio_transcript.delta`, `.done` | The spoken text, a clause at a time, ahead of that clause's audio. `.done` has the full `transcript`. |
| `response.output_audio.delta`, `.done` | `delta` is base64 PCM16 reply audio. |
| `response.output_text.delta`, `.done` | Reply text when the reply is text only. `.done` has the full `text`. |
| `response.function_call_arguments.done` | A tool call. See [Tools](#tools). |
| `response.done` | `response.status` is `completed`, `incomplete`, `cancelled` or `failed`. `response.metadata` has timings. |
| `conversation.item.truncated` | A playback report was accepted. |
| `error` | See [Errors](#errors). |

Audio replies send their text as `output_audio_transcript` events and no `output_text` events. Text replies send no audio events. Reply events carry `response_id`, `item_id` (of the assistant message), `output_index` 0 and `content_index` 0. The server does not send `conversation.item.created`, `response.output_item.*`, `response.content_part.*`, `rate_limits.updated` or argument deltas.

`input_audio_transcription.delta` events begin while the user is still talking and continue while a reply plays. The `item_id` matches `speech_started`, `committed` and `completed` of the same turn. `audio_start_ms` and `audio_end_ms` are positions on the input timeline: milliseconds of audio appended since the connection or the last `clear`. Word `start` and `end` are seconds from the start of the turn.

`response.done.response.metadata` has `turn_id`, `status`, `version`, and timings in seconds such as `e2e_s` (last voiced append to first reply audio sent), `stt_s`, `ttft_s`, `tts_ttfa_s` and `llm_s`, plus counters. Fields can be `null` or absent.

## Session settings

Send `session.update` once after `session.created`. A bad value rejects the whole update with an `error`, and no `session.updated` follows. This example sets everything a voice client needs:

```json
{
  "type": "session.update",
  "event_id": "set-1",
  "session": {
    "instructions": "You are a concise voice assistant.",
    "output_modalities": ["audio"],
    "tools": [],
    "audio": {
      "input": {
        "format": { "type": "audio/pcm", "rate": 16000 },
        "transcription": { "language": "en" },
        "turn_detection": {
          "type": "server_vad",
          "threshold": 0.5,
          "prefix_padding_ms": 300,
          "silence_duration_ms": 200,
          "create_response": true,
          "interrupt_response": true,
          "min_interruption_words": 1
        }
      },
      "output": { "format": { "type": "audio/pcm", "rate": 24000 }, "voice": "default" }
    }
  }
}
```

| Setting | Values |
| --- | --- |
| `instructions` | System prompt string. |
| `tools` | Array of `{ "type": "function", "name", "description", "parameters" }`. Replaces the list. |
| `output_modalities` (or `modalities`) | `["audio"]` or `["text"]`. The default is audio when a speech model is loaded, text otherwise. Asking for audio without a speech model fails the reply. |
| `audio.output.voice` (or `voice`) | A name from `/v1/audio/voices`, or `default`. |
| `audio.output.format` (or `output_audio_format`) | PCM16 only. See below. |
| `audio.input.format` (or `input_audio_format`) | See below. |
| `audio.input.transcription` (or `input_audio_transcription`) | `language`, `prompt`, `lookahead`, `speaker_diarization`. Changing the recognizer settings restarts the recognizer stream and drops text of the turn in progress. |
| `audio.input.turn_detection` (or `turn_detection`) | `server_vad` settings, or `null` to turn server turn detection off. |

Turn detection keys:

| Key | Default | Range |
| --- | --- | --- |
| `threshold` | 0.5 | 0 to 1 |
| `prefix_padding_ms` | 300 | 0 to 5000 |
| `silence_duration_ms` | 200 in a conversation, 500 in a transcription session | 1 to 30000 |
| `create_response` | true | Start a reply when the turn closes. |
| `interrupt_response` | true | Stop the reply when you speak over it. |
| `min_interruption_words` | 1 | Recognized words needed to count as an interruption. Positive integer. |

With the default settings the server can wait longer than `silence_duration_ms` after an unfinished sentence when the loaded model supports it. Set `silence_duration_ms` yourself to fix the window.

### Manual turns

With `turn_detection: null` the server sends no speech events and never closes a turn on its own. Send `input_audio_buffer.commit`, then `response.create`. Committing an empty buffer gives `input_audio_buffer_commit_empty`. A commit while server turn detection is on closes the turn and returns the transcript but starts no reply.

## Audio format

Input, in `input_audio_buffer.append.audio`:

| Property | Requirement |
| --- | --- |
| Encoding | PCM16: signed 16-bit little-endian, base64. `g711_ulaw` and `g711_alaw` (8 kHz) are also accepted. |
| Channels | One. The server does not detect stereo, so downmix first (`ffmpeg -ac 1`). |
| Rate | `{ "type": "audio/pcm", "rate": N }` with N from 8000 to 48000. The strings `pcm16` (24 kHz, the default) and `pcm16_16k` also work. The recognizer uses 16 kHz, so sending 16 kHz skips a resampling step. |
| Length | Whole samples. An odd byte count gives `invalid_audio`. |
| Chunking | Any length per append. 20 to 100 ms per message keeps latency low. |
| Pacing | Send at the speed of a microphone and keep sending during silence. Turn detection counts audio time, so it needs the silence at the end of an utterance, and replay faster than real time distorts latency measurements. |

Output, in `response.output_audio.delta.delta`:

| Property | Value |
| --- | --- |
| Encoding | PCM16 little-endian, base64, one channel. |
| Rate | `audio.output.format.rate`, 8000 to 48000, default 24000. G.711 is refused for output. |
| Delivery | The server keeps synthesis only a short lead ahead of real-time playback, so deltas arrive about as fast as they play. Start playback on the first delta and buffer a few hundred milliseconds to absorb network jitter. |

Offsets in `audio_end_ms` count samples at the output rate.

## Text mode

Text works in the same session. Use `output_modalities: ["text"]` for a text reply, or leave audio on to get a spoken reply for a typed message.

```json
{"type":"conversation.item.create","item":{"type":"message","role":"user","content":[{"type":"input_text","text":"What is 2 + 2?"}]}}
{"type":"response.create"}
```

Message content parts must be `input_text`, `output_text` or `text`. The reply arrives as `response.output_text.delta` events, then `response.output_text.done` and `response.done`. Add `assistant` messages to seed history. A server with no speech model replies in text without any setting.

## Tools

Declare functions in `session.update`. When the model calls one, the reply ends with one event per call, and `response.done` follows with status `completed`:

```json
{"type":"response.function_call_arguments.done","response_id":"resp_sess_000007_2","item_id":"call_resp_sess_000007_2_0","output_index":0,"call_id":"call_resp_sess_000007_2_0","name":"get_time","arguments":"{}"}
```

Run the function, then return the result and ask for the next reply:

```json
{"type":"conversation.item.create","item":{"type":"function_call_output","call_id":"call_resp_sess_000007_2_0","output":"2026-12-14T09:30:00Z"}}
{"type":"response.create"}
```

`arguments` is a JSON string and arrives whole. There is no `tool_choice`. A call to a function you did not declare fails the reply with an `error`, and a model whose chat template has no tool support fails any reply while `tools` is non-empty.

## Cancellation and interruption

Send `response.cancel` to stop the active reply. The server stops generation and synthesis and sends `response.done` with status `cancelled`. With no active reply, or a `response_id` that is not the active one, it does nothing. Audio already sent cannot be recalled, so drop your playback queue yourself.

When the user speaks over a reply, the server transcribes continuously. After `min_interruption_words` recognized words it sends `input_audio_buffer.speech_started` with `interrupt_response: true` and cancels the reply. This follows the recognizer, so it lags the first sound. Stop your speaker when you receive it, or earlier if you have your own voice detection. With `interrupt_response: false` the reply continues and `speech_started` still arrives.

A cancelled reply keeps the text generated so far in the conversation. That text can be longer than what the user heard. Correct it with a playback report.

## Playback offsets and truncation

The server knows how much audio it sent and where each spoken clause ends. It cannot know what the speaker played. After an interruption, report the played position so the model's history matches what the user heard:

```json
{"type":"conversation.item.truncate","item_id":"item_resp_sess_000007_3","content_index":0,"audio_end_ms":1840}
```

`item_id` is the `item_id` of the reply's audio events. `audio_end_ms` is the milliseconds of that reply's audio the output device played, counted from the first sample of its first delta and across all of its deltas, at the output rate.

A full interruption looks like this. The reply item is `item_resp_sess_000007_3` and the client has received 3200 ms of its audio.

```text
<- {"type":"input_audio_buffer.speech_started","audio_start_ms":8420,"item_id":"item_sess_000007_4","interrupt_response":true}
   client stops the speaker. 1840 ms had played.
<- {"type":"response.done","response":{"id":"resp_sess_000007_3","status":"cancelled", ...}}
-> {"type":"conversation.item.truncate","item_id":"item_resp_sess_000007_3","content_index":0,"audio_end_ms":1840}
<- {"type":"conversation.item.truncated","item_id":"item_resp_sess_000007_3","content_index":0,"audio_end_ms":1840}
```

The server keeps the text of the clauses that finished within `audio_end_ms`, followed by ` [interrupted]`. It works at clause granularity, so a half-played clause is dropped. A report on a reply that is still generating also cancels it.

Rules:

- `content_index` must be 0 and `audio_end_ms` a non-negative integer.
- Only the latest spoken reply can be truncated, and once per reply.
- `audio_end_ms` cannot exceed the audio the server sent, rounded up to a millisecond.
- A rejected report gives `error` code `invalid_truncation`, param `audio_end_ms`, and leaves the conversation as it was.
- Send a report only when playback was cut short. A reply that played to the end needs none.
- Discard deltas that arrive after you stopped playback.

For the offset, count the samples your audio API says it rendered. Counting the samples you handed to the driver overestimates by the size of the device buffer. The example client keeps the queue end time of what it has received and subtracts what is still queued.

## Errors

Before the upgrade, failures are plain HTTP responses with `{"error":{"message","type","param","code"}}`:

| Status | Cause |
| --- | --- |
| 400 | Bad `intent`, `lookahead` or `speaker_diarization`, or the model cannot hold a conversation (no chat template). |
| 401 | Missing or wrong API key. |
| 404 | The model has no streaming recognizer. |
| 426 | The request is not a valid WebSocket upgrade. |
| 503 | The model is still loading. Retry. |
| 500 | Server error. |

Browsers and Node hide the status of a failed upgrade. Reproduce it with curl, which answers `101` when the upgrade is accepted:

```sh
curl -i -m 2 -H "Authorization: Bearer $TESSERA_API_KEY" \
  -H "Connection: Upgrade" -H "Upgrade: websocket" \
  -H "Sec-WebSocket-Version: 13" -H "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" \
  "http://HOST:PORT/v1/realtime?model=NAME&intent=conversation"
```

After the upgrade, a failed event gives an `error` event and the session stays open:

```json
{"type":"error","event_id":"evt_sess_000007_41","error":{"type":"invalid_request_error","code":"invalid_value","message":"expected a boolean","param":"session.speaker_diarization","event_id":"set-1"}}
```

`error.event_id` repeats the `event_id` you sent. `type` is `invalid_request_error` or `server_error`.

| `code` | Cause |
| --- | --- |
| `invalid_json`, `missing_required_parameter` | Bad JSON, no `type`, or a missing field such as `audio`. |
| `invalid_value` | A field has the wrong type or range, including an unsupported event type. `param` names it. |
| `invalid_audio` | Bad base64 or an odd number of PCM16 bytes. |
| `input_audio_buffer_commit_empty` | Commit with no audio. |
| `unsupported_frame` | A binary frame. |
| `unsupported_event` | A conversation event in a `transcription` session. |
| `diarizer_unavailable` | `speaker_diarization` without a diarizer on the server. |
| `invalid_truncation` | Unknown, stale or out-of-range playback report. |
| `server_error` | A failure while running a reply, such as an unknown voice, audio requested without a speech model, tools on a model without tool support, or a conversation larger than the model context. It is followed by `response.done` with status `failed`. |

The server closes the socket with code 1001 when it shuts down. Events queued behind an active reply are bounded by the model context length, and a connection that exceeds that is dropped.

## Limits

- One conversation per connection. History lives in the connection and ends with it.
- Output audio is PCM16 mono only. WebRTC and `/v1/realtime/calls` are not available.
- `conversation.item.delete`, `conversation.item.retrieve` and per-reply `modalities`, `voice` or `tools` overrides are not supported. Change them with `session.update`.
- Speaker labels need a server started with a diarizer.
