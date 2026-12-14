# Tessera Live quickstart

Tessera Live runs streaming speech recognition, a text model and optional speech synthesis in one `tesserax` process. A client opens a WebSocket at `/v1/realtime`, streams microphone audio, and receives transcripts, reply text and reply audio. Audio and transcripts travel directly between the client and the server.

This guide runs `tesserax` 0.8.0 or later directly, without the Kindling daemon. It uses three pinned public models and covers install, a local launch, model checks, the replay benchmark, known limits and troubleshooting.

## What the server exposes

| Route | Use |
| --- | --- |
| `GET /health` | `200` when every model is loaded, `503` with load progress before that. Needs no key. |
| `GET /v1/models` | One card for the live model with its speech and streaming fields. |
| `GET /v1/realtime?intent=conversation` (WebSocket) | Full voice session: speech in, transcripts, reply text and reply audio out. |
| `GET /v1/realtime?intent=transcription` (WebSocket) | Transcription only. The text model and speech are not used. |
| `GET /v1/audio/voices` | Stored reference voices. |
| `POST /v1/audio/speech` | One-shot speech synthesis. |
| `GET /metrics` | Counters and histograms, including the `tessera:realtime_*` series. |

Without an `intent` parameter a live server opens a conversation. See the [realtime protocol and Node client](realtime.md) for events, microphone input, playback and interruptions.

## Requirements

- `tesserax` 0.8.0 or later. Earlier releases do not know `--task live`.
- Memory for all three models at once. The weights come to about 80 GB: the text model at `k4` is about 21 GB on the GPU plus a 41 GB embedding table in host memory, and Drama-3 at `bit300` is about 13 GiB. The KV cache and scratch space come on top. The set fits a single NVIDIA GB10 with 128 GB of unified memory. Run the size check below on your machine before you download anything.
- At least 96 GB of free disk for the pinned files, plus room for temporary downloads. They go to `~/.cache/tessera/recipes`, or to `TESSERA_RECIPES` if you set it.
- Access to `huggingface.co` for the first start. The three repositories are public and need no token.
- `curl`, `jq` and `openssl`. `sha256sum` is used for the checks (`shasum -a 256` on macOS). The benchmark also needs `git` and a Rust toolchain.

The recipe in this guide sets `weight_dtype = "mxfp8"`, which targets NVIDIA Blackwell GPUs such as the GB10. Remove that line on other devices.

## Install tesserax

```sh
curl --proto '=https' --tlsv1.2 -LsSf https://tessera.kindlingai.dev/install | TESSERA_VERSION=0.8.0 sh
```

The installer downloads the release binary, checks it against the release `SHA256SUMS`, and writes `~/.local/bin/tesserax`. Set `TESSERA_INSTALL_DIR` to use another directory. Check the result:

```sh
tesserax --version
tesserax --help 2>&1 | grep -q -- '--task [^]]*live' && echo "live is supported"
```

The second command prints nothing on 0.7.7 and earlier.

## Pinned models

| Role | Repository at commit | Manifest | License |
| --- | --- | --- | --- |
| Streaming speech recognition | [`kindlingai/nemotron-3.5-asr-streaming-0.6b-exlr8`](https://huggingface.co/kindlingai/nemotron-3.5-asr-streaming-0.6b-exlr8/tree/0f935a2bf06653f2fa7e31000c612144d0dcf394) at `0f935a2bf06653f2fa7e31000c612144d0dcf394` | `k4` | OpenMDW 1.1 |
| Text | [`kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4`](https://huggingface.co/kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4/tree/73fae1d0c5861237fa3f8b046edf25f8b27bdb4f) at `73fae1d0c5861237fa3f8b046edf25f8b27bdb4f` | `k4` | Apache 2.0 |
| Speech synthesis | [`kindlingai/drama-3-exlr8`](https://huggingface.co/kindlingai/drama-3-exlr8/tree/95b21251662a72d6d0b10864c536d9bd4d627982) at `95b21251662a72d6d0b10864c536d9bd4d627982` | `bit300` | Fish Audio Community License |
| Voice activity detection (optional) | [`kindlingai/silero-vad-v5`](https://huggingface.co/kindlingai/silero-vad-v5/tree/746833e67a6aeb91d6beb8dcdd299e43181f3f1e) at `746833e67a6aeb91d6beb8dcdd299e43181f3f1e` | none | MIT |

Read each model card for its terms before you use the weights.

Each pin is a full 40-character commit, so every start loads the same files. `hf:<owner>/<name>` without `@<commit>` resolves to the newest commit, prints the commit it chose, and gives a different server whenever the repository changes.

### Choosing a manifest

A manifest selects one precision tier from a repository that stores several. The server downloads only the files that tier needs. The names below are the ones the pinned commits contain.

| Model | Manifests | Notes from the model card |
| --- | --- | --- |
| ASR | `k4`, `k3` | `k4` is the recommended tier at 373 MB active. `k3` uses 297 MB. |
| Drama-3 | `bit400`, `bit300`, `bit200` | `bit300` is the default and needs about 13.3 GiB on the GPU. `bit400` needs about 17.1 GiB and `bit200` about 9.6 GiB. |
| Qwen4 | `k2`, `k3`, `k4`, `k4.5` and seven `bit<NNN>` tiers | `k4` is the flagship tier. `k2` and `k3` take less memory. |

A name that the repository does not contain fails the download. Pick the manifest in the launch flags (`--asr-manifest`, `--tts-manifest`) and in the recipe (`manifest`). The size check below shows what a different tier costs on your machine.

## Check memory before downloading

Save this recipe as `live-text/recipe.toml`. It targets a single GB10 and leaves out chip-specific kernel tuning values, so latency on your machine can differ from a tuned setup.

```toml
name = "qwen4-35b-a3b-live"
about = "Qwen4-35B-A3B EXLR8 k4 as the text model of a Tessera live server"

[weights]
hf = "kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4@73fae1d0c5861237fa3f8b046edf25f8b27bdb4f"

[lower]
compute = "bf16"

[serve]
served_model_name = "live"
manifest = "k4"
weight_dtype = "mxfp8"
head_dtype = "int4_g32"
kv_dtype = "fp8"
max_model_len = 32768
slots = 2
max_batch_rows = 1024
reuse_prefix = true
sampling_defaults = "model"
```

`slots = 2` sets two concurrent conversations. `max_model_len` is the context in tokens for each of them.

Put the speech and recognition settings in a shell array so that the size check and the launch use the same values:

```sh
ASR=hf:kindlingai/nemotron-3.5-asr-streaming-0.6b-exlr8@0f935a2bf06653f2fa7e31000c612144d0dcf394
TTS=hf:kindlingai/drama-3-exlr8@95b21251662a72d6d0b10864c536d9bd4d627982

live=(
  --task live
  --asr "$ASR" --asr-manifest k4 --asr-batch 2 --asr-priority
  --tts "$TTS" --tts-manifest bit300 --tts-slots 2 --tts-context 4096 --live-tts-ahead-ms 100
)

tesserax --recipe ./live-text size "${live[@]}" | jq '{fits, need, headroom}'
```

`size` reads tensor headers only and does not download the weights. `need` and `headroom` are in bytes. When `fits` is `false`, choose smaller manifests or fewer slots before you launch. `serve` runs the same check first and refuses to start when the models do not fit.

`fits` compares the buffer estimate to available memory. The process can use more while loading. Before sharing a GPU with other workloads, run `tesserax --recipe ./live-text size --boot "${live[@]}"` on an idle machine. This downloads the weights, loads all three models and tries one generation step. Check that `boot.first_step` is `generate`. Reserve at least the larger of `need` and `boot.peak_device_used` (use `boot.peak_host_used` on unified memory when the device peak is null). Leave room for other processes.

## Launch locally

Create a private API key and a voice directory. The server binds to loopback by default. The key file has mode `0600`, and the server answers `401` to requests without the key.

```sh
mkdir -p ~/.config/tessera-live ~/.local/share/tessera-live/voices
chmod 700 ~/.config/tessera-live ~/.local/share/tessera-live
(umask 077; openssl rand -hex 32 > ~/.config/tessera-live/api-key)
export TESSERA_VOICES_DIR=$HOME/.local/share/tessera-live/voices
```

Start the server with the `live` array from the previous step:

```sh
tesserax --recipe ./live-text serve "${live[@]}" \
  --host 127.0.0.1 --port 18214 \
  --api-key-file ~/.config/tessera-live/api-key
```

The first start can take a long time. Finished downloads stay in the cache and later starts load them from there. Wait for the server in a second terminal:

```sh
until curl -fs http://127.0.0.1:18214/health; do sleep 5; done
```

While models load, `/health` answers `503` and lists the open load steps.

A `200` means the models loaded. The first conversation can still compile kernels. Warm up at the concurrency you plan to serve, and report cold starts separately.

Every route except `/health` needs the key. Send it as `Authorization: Bearer <key>`. A browser cannot set that header on a WebSocket, so it passes the key as the second subprotocol value, `Sec-WebSocket-Protocol: realtime, openai-insecure-api-key.<key>`.

### Flags

| Flag | Meaning |
| --- | --- |
| `--task live` | Run the ASR, text and speech models together in this process. |
| `--asr <dir or hf:...>` | Required. A local directory or `hf:<owner>/<name>@<commit>`. |
| `--asr-manifest <name>` | Manifest to download and load for the ASR model. |
| `--asr-batch <n>` | Most compatible ASR chunks from different sessions that share one launch. A positive integer, default `1`. |
| `--asr-priority` | Gives ASR chunks priority over speech synthesis and text generation. |
| `--vad <dir or hf:...>` | Optional Silero voice activity detector. The default is an energy detector. |
| `--tts <dir or hf:...>` | Optional speech model. |
| `--tts-manifest <name>` | Manifest for the speech model. |
| `--tts-slots <n>` | Concurrent speech sessions. Defaults to `--slots`. |
| `--tts-context <n>` | Speech context in tokens. Defaults to `--max-model-len`. |
| `--live-tts-ahead-ms <ms>` | Most audio synthesized ahead of real-time playback. Default `300`. |

`--tts-manifest`, `--tts-slots`, `--tts-context` and `--live-tts-ahead-ms` need `--tts`. The server refuses `--also`, multi-rank launches (`--rank`, `--peers`), `--tune`, `--bounded-kv`, and flags that belong to other tasks such as `--draft`. All three models stay loaded.

To keep conversations private, leave `--host` on `127.0.0.1` and do not set `--cors-origin`. To reach the server from another machine, forward the port over SSH:

```sh
ssh -N -L 18214:127.0.0.1:18214 user@gpu-host
```

The server speaks plain HTTP and WebSocket. It has no TLS listener, so put a TLS proxy in front of it if you must expose it beyond loopback.

## Verify the models

### Files

The repositories carry SHA-256 values for their large files. Compare the cache against them for each pin. Files that the chosen manifest does not need were never downloaded and are skipped. The Qwen4 check reads about 60 GB and takes a while.

```sh
cache=${TESSERA_RECIPES:-$HOME/.cache/tessera/recipes}

verify() {
  curl -fsSL "https://huggingface.co/api/models/$1/revision/$2?blobs=true" |
    jq -r '.siblings[] | select(.lfs) | "\(.lfs.sha256)  \(.rfilename)"' |
    (cd "$cache/hf/$1/$2" && sha256sum -c --ignore-missing -)
}

verify kindlingai/nemotron-3.5-asr-streaming-0.6b-exlr8 0f935a2bf06653f2fa7e31000c612144d0dcf394
verify kindlingai/drama-3-exlr8 95b21251662a72d6d0b10864c536d9bd4d627982
verify kindlingai/Qwen4-35B-A3B-exlr8-k2-k3-k4 73fae1d0c5861237fa3f8b046edf25f8b27bdb4f
```

Every line must end in `OK`. Delete any file reported as `FAILED` and start the server again to download it.

### Running server

```sh
key=$(cat ~/.config/tessera-live/api-key)
curl -s -H "Authorization: Bearer $key" http://127.0.0.1:18214/v1/models |
  jq '.data[0] | {id, realtime, conversation, speech, stream_asr_model, speech_model, stream_asr_default_lookahead, stream_asr_lookaheads}'
```

`id` is `live`. `realtime` means the model accepts streaming audio. `conversation` means it can also generate replies. Older cards omit this field, so check the server's `--task live` setting before you assume it can reply. `speech` means the model can speak. `stream_asr_lookaheads` lists the lookahead values a client can request. A lookahead of `n` makes the ASR chunk `80 * (n + 1)` ms long.

```sh
curl -s -H "Authorization: Bearer $key" http://127.0.0.1:18214/v1/audio/voices | jq .

curl -s -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
  -d '{"input": "The live voice check is working.", "response_format": "wav"}' \
  http://127.0.0.1:18214/v1/audio/speech -o check.wav
```

A fresh server lists no voices, and speech uses the default voice. Play `check.wav` to hear the speech model.

## Replay benchmark

`tessera-live-bench` replays a WAV file over the realtime WebSocket at real-time pace and times the replies. It is built from the Tessera repository and is not part of the release binaries. Build it at the release tag:

```sh
git clone --depth 1 --branch v0.8.0 https://github.com/kindlingai/tessera.git
cd tessera
cargo build --release --locked -p tessera-load --bin tessera-live-bench
export BENCH=$PWD/target/release/tessera-live-bench
cd ..
```

The input must be a 16 kHz mono 16-bit PCM WAV with speech in it. On macOS:

```sh
say -o clip.aiff "What is the capital of France, and why is it famous?"
afconvert -f WAVE -d LEI16@16000 -c 1 clip.aiff clip.wav
```

Any other recording converts with `ffmpeg -i recording.m4a -ar 16000 -ac 1 -c:a pcm_s16le clip.wav`. Record with `arecord -f S16_LE -r 16000 -c 1 -d 6 clip.wav` on Linux.

Check recognition alone first. Without `--conversation` the bench opens a transcription session:

```sh
"$BENCH" --url ws://127.0.0.1:18214 --api-key-file ~/.config/tessera-live/api-key \
  --wav clip.wav --reference "What is the capital of France, and why is it famous?" \
  --lookahead 0,3 --warmup 1 --runs 5 > transcription.json
```

Then time a full conversation. The session settings ask for a short spoken answer:

```sh
"$BENCH" --url ws://127.0.0.1:18214 --api-key-file ~/.config/tessera-live/api-key \
  --wav clip.wav --reference "What is the capital of France, and why is it famous?" \
  --conversation --lookahead 0 --warmup 1 --runs 8 \
  --session '{"instructions":"Reply in a single short sentence.","output_modalities":["audio"]}' > conversation.json
```

Use `"output_modalities":["text"]` to time text replies, or `--first-audio-only` to stop each turn at the first reply audio. Each run lasts at least as long as the clip plus a 2 second tail.

The report is JSON on standard output. The exit status is `1` when any run or turn failed. Summarize it:

```sh
jq '.profiles[] | {lookahead, asr_chunk_ms, failed_runs, failed_turns,
  wer: .summary.wer.p50, first_partial_ms: .summary.first_partial_ms,
  final_ms: .summary.final_ms, first_audio_ms: .summary.first_audio_ms,
  response_done_ms: .summary.response_done_ms, bad_responses: .summary.bad_responses}' conversation.json
```

| Field | Meaning |
| --- | --- |
| `first_partial_ms` | First voiced sample sent to the first transcript delta. |
| `final_ms` | Last voiced sample sent to the final transcript. |
| `first_text_ms`, `first_audio_ms` | Last voiced sample sent to the first reply text or reply audio. This is the voice-to-voice time seen by the client. |
| `response_done_ms` | Last voiced sample sent to the end of the reply. |
| `wer` | Word error rate of the final transcripts against `--reference`, as a fraction. |
| `summary.server` | The server's own per-turn breakdown, when the server reports one. |

Each distribution has `n`, `p50`, `p95` and `max` in milliseconds, with nearest-rank percentiles. A turn that fails counts under `failed_turns` and stays out of the latency distributions. The reasons include `no_final`, `no_first_audio`, `response_cancelled` and `reply_before_speech_end`. The last one means the server replied before the final voiced sample, which usually is an early end of turn. Keep the failures in what you report.

`--lookahead` takes a comma-separated list and runs each value as its own profile. Pass a value that `stream_asr_lookaheads` lists. `--turn-gap-ms` and `--voiced-db` control how the bench finds the user turns in the clip. Run `"$BENCH"` with no arguments to print every option.

## Known limits

- One clip says little about tail latency or answer quality. Replay clips that resemble your users, repeat the runs, and run at the number of sessions you plan to serve.
- Three models share one device. Under load an ASR chunk can miss its deadline, and speech can underrun. `--asr-priority` and `--live-tts-ahead-ms` trade one against the other. Test them with your client and its audio output.
- Server send time is not playback time. The bench measures when reply audio arrives at the client.
- Turn detection uses silence and ASR output. A long pause or a quiet continuation can end a turn early. The server cancels the pending answer when speech resumes, and a bad split costs a restarted reply.
- The server does not cancel echo from your speakers. Use a device or client that does, or the assistant can hear itself.
- The pinned configuration is sized for two concurrent sessions. More sessions need larger `--slots`, `--tts-slots` and `--asr-batch` values, and more memory.
- One process serves one node. There is no multi-node or multi-model live mode.
- Reference voices live in `TESSERA_VOICES_DIR`. The default is a temporary directory that the system can clear, so set the variable for any voice you want to keep.
- The key is one shared secret for the whole server. The server has no TLS listener and no per-user accounts.
- ASR languages and speech languages differ. The ASR card lists its supported languages. The Drama-3 card reports English and Chinese results.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `tesserax` prints its usage text and exits with status `2` at `serve --task live` | The binary is older than 0.8.0 or a flag value is invalid. Check `tesserax --version`. Values of `--asr-batch` and `--tts-slots` must be positive integers. |
| `--task live needs --asr` | Pass `--asr` with a directory or an `hf:` pin. |
| `--tts-manifest needs --tts` (or another speech flag) | Add `--tts`, or remove the speech flags to run without speech. |
| `--task live cannot combine with --also`, `cannot run over ranks`, or `<flag> does not apply to --task live` | Live runs as one process on one node and takes only the flags in the table above and the general server flags. |
| `recipe needs X GB but only Y GB is available` | The three models and their caches do not fit. Pick smaller manifests, fewer slots or a shorter `max_model_len`, then run the size check again. |
| `--asr <spec>: not a directory or hf:<owner>/<name>[@<revision>]` | The value is missing the `hf:` prefix, or the local path does not exist. |
| `fetching needs a recipe cache directory` | There is no home directory. Set `TESSERA_RECIPES` to a writable path. |
| `/health` stays at `503` | The server is still loading or downloading. The response body lists the open steps. A `500` means a load failed. Read the server log. |
| `401` from a client or `upgrade refused: HTTP/1.1 401` from the bench | The key is missing or different. Pass `--api-key-file` to the bench. A browser passes the key as a WebSocket subprotocol. |
| `connect: Connection refused` from the bench | The server is not listening on that URL. Check `--url` and `--port`. |
| `live sequence: no free slot` | All slots are occupied. A replay with `--first-audio-only` disconnects before the reply finishes. For back-to-back sessions, omit that flag and let each reply finish. The report still includes `first_audio_ms`. |
| `no_final` or `no_first_audio` on a cold start | Check the server log for kernel compilation. Try `--timeout-ms 60000` on the bench or `--timeout-s 180` on the Node client. Check warm runs separately before increasing concurrency. |
| `WAV must be PCM16 mono 16000 Hz` | Convert the file with the `afconvert` or `ffmpeg` command above. |
| `no voiced audio found; check --voiced-db` | The clip is silent or quiet. Use a louder clip or a lower `--voiced-db`, such as `-55`. |
| `failed_turns` above zero in the report | Read the `error` of each turn. `no_final` means the turn never got a transcript. `response_cancelled` means the answer was interrupted. |
| A `FAILED` line from `verify` | A file is incomplete or changed. Delete it from the cache and start the server again. |
| `unknown voice` from `/v1/audio/speech` | Use `default`, or upload the voice with `POST /v1/audio/voices` first. |
| Reply audio stutters | Try a larger `--live-tts-ahead-ms` and test again. |
| First reply audio arrives late under load | Try a smaller `--live-tts-ahead-ms`, check that `--asr-priority` is set, and check that `--slots` matches the sessions you run. |
