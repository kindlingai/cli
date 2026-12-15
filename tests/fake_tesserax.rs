use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{
    AUTHORIZATION, CONNECTION, CONTENT_TYPE, HeaderValue, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY,
    SEC_WEBSOCKET_PROTOCOL, UPGRADE,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use serde_json::json;
use std::convert::Infallible;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;

type RespBody = BoxBody<Bytes, Infallible>;

#[derive(Clone)]
struct ServerState {
    api_key: Option<String>,
    model_name: String,
    realtime: bool,
    prompt_tokens: Arc<AtomicU64>,
    gen_tokens: Arc<AtomicU64>,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();

    // Optionally record every invocation so tests can assert which flags tesserax received.
    if let Some(log) = std::env::var_os("FAKE_DUMP_ENV") {
        use std::io::Write;
        if let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(log) {
            let _ = writeln!(f, "{}", args.join(" "));
        }
    }

    // Parse optional leading `--recipe <dir>` and `--profile <name>`.
    let mut i = 0;
    let mut recipe_dir: Option<PathBuf> = None;
    while i + 1 < args.len() {
        match args[i].as_str() {
            "--recipe" => recipe_dir = Some(PathBuf::from(&args[i + 1])),
            "--profile" => {}
            _ => break,
        }
        i += 2;
    }

    let Some(subcmd) = args.get(i).map(String::as_str) else {
        // Invoked directly by `cargo test` with no subcommand.
        return;
    };

    match subcmd {
        "--version" => println!(
            "tesserax {} commit=test",
            std::env::var("FAKE_VERSION").unwrap_or_else(|_| kindling::tesserax_version().into())
        ),
        "machine" => cmd_machine(),
        "size" => cmd_size(recipe_dir.as_deref()),
        "fetch" => cmd_fetch(recipe_dir.as_deref()),
        "tune" => {
            let tune_args = &args[i + 1..];
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime");
            rt.block_on(cmd_tune(recipe_dir.as_deref(), tune_args));
        }
        "serve" => {
            let serve_args = &args[i + 1..];
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime");
            rt.block_on(cmd_serve(recipe_dir.as_deref(), serve_args));
        }
        _ => {
            // Invoked by cargo test runner with test flags like `--nocapture`.
        }
    }
}

fn cmd_machine() {
    if let Ok(raw) = std::env::var("FAKE_MACHINE")
        && !raw.trim().is_empty()
    {
        println!("{}", raw.trim());
        return;
    }
    let device_free_gb: f64 = std::env::var("FAKE_DEVICE_FREE_GB")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(100.0);
    let host_available_gb: f64 = std::env::var("FAKE_HOST_AVAILABLE_GB")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(100.0);
    let default = json!({
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "device": "Fake GPU 128GB",
        "backend": "cuda",
        "device_arch": "sm_121",
        "driver": "580.95",
        "shares_host_memory": true,
        "device_memory_gb": 128.0,
        "device_free_gb": device_free_gb,
        "host_memory_gb": 128.0,
        "host_available_gb": host_available_gb
    });
    println!("{default}");
}

fn cmd_fetch(recipe_dir: Option<&std::path::Path>) {
    use std::io::Write;
    if let Ok(raw) = std::env::var("FAKE_FETCH_STDERR")
        && !raw.is_empty()
    {
        let mut err = std::io::stderr().lock();
        let _ = writeln!(err, "{raw}");
        let _ = err.flush();
    }
    if let Ok(delay_ms) = std::env::var("FAKE_FETCH_DELAY_MS")
        && let Ok(ms) = delay_ms.trim().parse::<u64>()
        && ms > 0
    {
        std::thread::sleep(Duration::from_millis(ms));
    }
    if let Ok(msg) = std::env::var("FAKE_FETCH_FAIL")
        && !msg.is_empty()
    {
        eprintln!("{msg}");
        std::process::exit(1);
    }
    // Opt-in: mimic tesserax's `<TESSERA_RECIPES>/hf/<repo>/<commit>` snapshot with a
    // `.complete` marker written after the files land.
    if let Ok(bytes) = std::env::var("FAKE_FETCH_WRITE")
        && let (Some(dir), Ok(cache)) = (recipe_dir, std::env::var("TESSERA_RECIPES"))
        && let Ok(text) = fs::read_to_string(dir.join("recipe.toml"))
        && let Some(spec) = text
            .lines()
            .find_map(|l| l.strip_prefix("hf = \"")?.strip_suffix('"'))
        && let Some((repo, commit)) = spec.split_once('@')
    {
        let size: usize = bytes.trim().parse().unwrap_or(4096);
        println!("{{\"repo\":\"{repo}\",\"done\":0,\"total\":{size}}}");
        let snap = PathBuf::from(cache).join("hf").join(repo).join(commit);
        fs::create_dir_all(&snap).expect("create snapshot dir");
        let part = snap.join("model.safetensors.part");
        fs::write(&part, vec![0u8; size]).expect("write part");
        fs::rename(&part, snap.join("model.safetensors")).expect("rename part");
        fs::write(snap.join(".complete"), b"").expect("write marker");
    }
}

fn cmd_size(_recipe_dir: Option<&std::path::Path>) {
    let need: u64 = std::env::var("FAKE_NEED")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(1024 * 1024 * 1024);
    let backend = std::env::var("FAKE_SIZE_BACKEND")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "cuda".to_string());
    let total: u64 = 128 * (1u64 << 30);
    let free: u64 = std::env::var("FAKE_SIZE_DEVICE_FREE")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(100 * (1u64 << 30));
    let fits = need <= free;
    let headroom = free as i64 - need as i64;
    let out = json!({
        "model": "fake",
        "ctx": 32768,
        "slots": 4,
        "device": {
            "backend": backend,
            "name": "Fake GPU 128GB",
            "integrated": true,
            "total": total,
            "free": free
        },
        "host": {
            "total": total,
            "available": free
        },
        "weights": need,
        "kv": 0,
        "scratch": 0,
        "load_copy": 0,
        "need": need,
        "fits": fits,
        "headroom": headroom
    });
    println!("{out}");
}

async fn cmd_serve(recipe_dir: Option<&std::path::Path>, args: &[String]) {
    let mut host = "127.0.0.1".to_string();
    let mut port: u16 = 0;
    let mut port_file: Option<PathBuf> = None;
    let mut api_key: Option<String> = None;
    let mut served_model_name: Option<String> = None;
    let mut rank: Option<usize> = None;
    let mut peers: Vec<String> = Vec::new();
    let mut _verbs: Vec<String> = Vec::new();
    let home = std::env::var_os("HOME").map(PathBuf::from);

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--host" if i + 1 < args.len() => {
                host = args[i + 1].clone();
                i += 2;
            }
            "--port" if i + 1 < args.len() => {
                port = args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--port-file" if i + 1 < args.len() => {
                port_file = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--api-key" if i + 1 < args.len() => {
                api_key = Some(args[i + 1].clone());
                i += 2;
            }
            "--served-model-name" if i + 1 < args.len() => {
                served_model_name = Some(args[i + 1].clone());
                i += 2;
            }
            "--rank" if i + 1 < args.len() => {
                rank = args[i + 1].parse().ok();
                i += 2;
            }
            "--peers" if i + 1 < args.len() => {
                peers = args[i + 1]
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                i += 2;
            }
            "--verbs" if i + 1 < args.len() => {
                _verbs = args[i + 1]
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    // Record selected child environment variables inside the instance dir for integration tests.
    if let Some(dir) = recipe_dir {
        let env_dump = json!({
            "model_loader_store": std::env::var("MODEL_LOADER_STORE").ok(),
            "hf_token_set": std::env::var("HF_TOKEN").is_ok(),
            "ze_affinity_mask": std::env::var("ZE_AFFINITY_MASK").ok(),
            "oneapi_device_selector": std::env::var("ONEAPI_DEVICE_SELECTOR").ok(),
        });
        let _ = fs::write(dir.join("serve_env.json"), env_dump.to_string());
    }

    // Optional memory allocation for memory-guard testing.
    let _rss_balloon: Option<Vec<u8>> = std::env::var("FAKE_RSS_MB")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&mb| mb > 0)
        .map(|mb| vec![1u8; mb * 1024 * 1024]);

    let mut peer_loss_rx: Option<mpsc::Receiver<()>> = None;
    let mut _rank_listener: Option<TcpListener> = None;

    if !peers.is_empty() {
        let my_rank = rank.unwrap_or(0);
        if my_rank >= peers.len() {
            eprintln!("invalid rank {my_rank} for {} peers", peers.len());
            std::process::exit(1);
        }
        let join_ms: u64 = std::env::var("FAKE_JOIN_MS")
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(10_000);
        let deadline = Instant::now() + Duration::from_millis(join_ms);

        let rank_listener = match TcpListener::bind(&peers[my_rank]).await {
            Ok(l) => l,
            Err(err) => {
                eprintln!("failed to bind peer listener {}: {err}", peers[my_rank]);
                std::process::exit(1);
            }
        };

        if my_rank != 0
            && let Some(dir) = &home
        {
            fs::write(dir.join("follower.pid"), std::process::id().to_string()).unwrap();
        }
        if my_rank == 0 {
            let (loss_tx, loss_rx) = mpsc::channel::<()>(1);
            let mut peer_streams: Vec<TcpStream> = Vec::new();
            for peer_addr in peers.iter().skip(1) {
                loop {
                    let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                        eprintln!("timed out");
                        std::process::exit(1);
                    };
                    match tokio::time::timeout(remaining, TcpStream::connect(peer_addr)).await {
                        Ok(Ok(stream)) => {
                            peer_streams.push(stream);
                            break;
                        }
                        Ok(Err(_)) => {
                            let step = Duration::from_millis(25).min(remaining);
                            if step.is_zero() {
                                eprintln!("timed out");
                                std::process::exit(1);
                            }
                            tokio::time::sleep(step).await;
                        }
                        Err(_) => {
                            eprintln!("timed out");
                            std::process::exit(1);
                        }
                    }
                }
            }
            for mut stream in peer_streams {
                let tx = loss_tx.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => {
                                let _ = tx.send(()).await;
                                break;
                            }
                            Ok(_) => {}
                        }
                    }
                });
            }
            peer_loss_rx = Some(loss_rx);
            _rank_listener = Some(rank_listener);
        } else {
            // Follower: accept connection from rank 0 within join timeout, serve no HTTP,
            // and exit when the socket closes or on SIGTERM.
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                eprintln!("timed out");
                std::process::exit(1);
            };
            let mut stream = match tokio::time::timeout(remaining, rank_listener.accept()).await {
                Ok(Ok((s, _))) => s,
                _ => {
                    eprintln!("timed out");
                    std::process::exit(1);
                }
            };

            #[cfg(unix)]
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            let mut buf = [0u8; 64];
            loop {
                tokio::select! {
                    res = stream.read(&mut buf) => {
                        match res {
                            Ok(0) | Err(_) => std::process::exit(1),
                            Ok(_) => {}
                        }
                    }
                    _ = async {
                        #[cfg(unix)]
                        if let Some(ref mut sig) = sigterm {
                            sig.recv().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                        #[cfg(not(unix))]
                        let _ = tokio::signal::ctrl_c().await;
                    } => {
                        return;
                    }
                }
            }
        }
    }

    let model_name = served_model_name
        .or_else(|| recipe_dir.and_then(read_recipe_model_name))
        .unwrap_or_else(|| "fake-model".to_string());

    let realtime = home.is_some_and(|dir| dir.join("fake-realtime").exists())
        || std::env::var("FAKE_REALTIME")
            .ok()
            .is_some_and(|v| v.trim() == "1" || v.trim().eq_ignore_ascii_case("true"));

    let listener = TcpListener::bind(format!("{host}:{port}"))
        .await
        .expect("fake_tesserax bind failed");
    let bound_port = listener.local_addr().unwrap().port();

    if let Some(pf) = port_file {
        if let Some(parent) = pf.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let tmp = pf.with_extension("part");
        fs::write(&tmp, format!("{bound_port}\n")).expect("write port part");
        fs::rename(&tmp, &pf).expect("rename port file");
    }

    let state = ServerState {
        api_key,
        model_name,
        realtime,
        prompt_tokens: Arc::new(AtomicU64::new(0)),
        gen_tokens: Arc::new(AtomicU64::new(0)),
    };

    #[cfg(unix)]
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                let Ok((stream, _)) = accept_res else { continue; };
                let st = state.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        let s = st.clone();
                        async move { Ok::<_, Infallible>(handle_req(s, req).await) }
                    });
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection_with_upgrades(io, svc)
                        .await;
                });
            }
            _ = async {
                match peer_loss_rx {
                    Some(ref mut rx) => {
                        let _ = rx.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            } => {
                std::process::exit(1);
            }
            _ = async {
                #[cfg(unix)]
                if let Some(ref mut sig) = sigterm {
                    sig.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
                #[cfg(not(unix))]
                let _ = tokio::signal::ctrl_c().await;
            } => {
                break;
            }
        }
    }
}

fn read_recipe_model_name(dir: &std::path::Path) -> Option<String> {
    let raw = fs::read_to_string(dir.join("recipe.toml")).ok()?;
    let table: toml::Table = toml::from_str(&raw).ok()?;
    if let Some(serve) = table.get("serve").and_then(|v| v.as_table())
        && let Some(name) = serve.get("served_model_name").and_then(|v| v.as_str())
    {
        return Some(name.to_string());
    }
    table
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

async fn handle_req(state: ServerState, mut req: Request<Incoming>) -> Response<RespBody> {
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let saw_x_api_key = req.headers().contains_key("x-api-key");

    if let Some(ref expected) = state.api_key {
        let expected_hdr = format!("Bearer {expected}");
        if auth_header.as_deref() != Some(expected_hdr.as_str()) {
            return json_resp(StatusCode::UNAUTHORIZED, &json!({"error": "unauthorized"}));
        }
    }

    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if method == Method::GET && path == "/health" {
        // While this file exists, answer 503 with its raw contents so tests script load progress.
        if let Some(file) = std::env::var_os("FAKE_HEALTH_503_FILE")
            && let Ok(body) = fs::read_to_string(file)
        {
            return Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body)).boxed())
                .unwrap();
        }
        return json_resp(StatusCode::OK, &json!({"status": "ok"}));
    }

    if method == Method::GET && path == "/metrics" {
        let p = state.prompt_tokens.load(Ordering::Relaxed);
        let g = state.gen_tokens.load(Ordering::Relaxed);
        let text = format!(
            "# TYPE tessera:prompt_tokens_total counter\n\
             tessera:prompt_tokens_total {p}\n\
             # TYPE tessera:generation_tokens_total counter\n\
             tessera:generation_tokens_total {g}\n\
             # TYPE tessera:requests_running gauge\n\
             tessera:requests_running 0\n"
        );
        return Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/plain; version=0.0.4")
            .body(Full::new(Bytes::from(text)).boxed())
            .unwrap();
    }

    if method == Method::GET && path == "/v1/models" {
        let mut card = json!({
            "id": state.model_name,
            "object": "model",
            "owned_by": "tessera",
            "resident": true,
            "bytes": 1048576,
            "load_seconds": 0.42
        });
        if state.realtime
            && let Some(obj) = card.as_object_mut()
        {
            obj.insert("realtime".to_string(), json!(true));
        }
        let payload = json!({
            "object": "list",
            "data": [card]
        });
        return json_resp(StatusCode::OK, &payload);
    }

    if method == Method::GET && path == "/v1/realtime" {
        let is_ws = req
            .headers()
            .get(UPGRADE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
        let Some(ws_key) = req
            .headers()
            .get(SEC_WEBSOCKET_KEY)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
        else {
            return json_resp(
                StatusCode::BAD_REQUEST,
                &json!({"error": "missing sec-websocket-key"}),
            );
        };
        if !is_ws {
            return json_resp(
                StatusCode::UPGRADE_REQUIRED,
                &json!({"error": "upgrade required"}),
            );
        }
        // Assert the proxy stripped openai-insecure-api-key.* from Sec-WebSocket-Protocol.
        let chosen_proto = req
            .headers()
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').map(str::trim).find(|p| !p.is_empty()))
            .map(str::to_string);
        let saw_insecure_proto = req
            .headers()
            .get_all(SEC_WEBSOCKET_PROTOCOL)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|s| s.contains("openai-insecure-api-key."));
        if saw_insecure_proto {
            return json_resp(
                StatusCode::BAD_REQUEST,
                &json!({"error": "client api key subprotocol leaked upstream"}),
            );
        }

        let accept = derive_accept_key(ws_key.as_bytes());
        let upgrade_fut = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            if let Ok(upgraded) = upgrade_fut.await {
                let mut ws =
                    WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None)
                        .await;
                while let Some(Ok(msg)) = ws.next().await {
                    match msg {
                        Message::Text(text) => {
                            if ws.send(Message::Text(text)).await.is_err() {
                                break;
                            }
                        }
                        Message::Ping(data) => {
                            if ws.send(Message::Pong(data)).await.is_err() {
                                break;
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            }
        });

        let mut resp = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(UPGRADE, "websocket")
            .header(CONNECTION, "Upgrade")
            .header(SEC_WEBSOCKET_ACCEPT, accept);
        if let Some(proto) = chosen_proto {
            resp = resp.header(SEC_WEBSOCKET_PROTOCOL, proto);
        }
        return resp.body(Full::new(Bytes::new()).boxed()).unwrap();
    }

    if method == Method::GET && path == "/v1/audio/voices" {
        let mut resp = json_resp(
            StatusCode::OK,
            &json!({"voices": ["alloy"], "model": state.model_name}),
        );
        attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
        return resp;
    }

    if method == Method::POST {
        let _body = req.into_body().collect().await.ok().map(|c| c.to_bytes());

        if path == "/v1/embeddings" {
            state.prompt_tokens.fetch_add(4, Ordering::Relaxed);
            let mut resp = json_resp(
                StatusCode::OK,
                &json!({
                    "object": "list",
                    "model": state.model_name,
                    "data": [{
                        "object": "embedding",
                        "index": 0,
                        "embedding": [0.1, 0.2, 0.3]
                    }],
                    "usage": { "prompt_tokens": 4, "total_tokens": 4 }
                }),
            );
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        if path == "/v1/audio/transcriptions" {
            let mut resp = json_resp(
                StatusCode::OK,
                &json!({
                    "text": format!("transcript from {}", state.model_name),
                    "model": state.model_name
                }),
            );
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        if path == "/v1/diarize" {
            let mut resp = json_resp(
                StatusCode::OK,
                &json!({
                    "model": state.model_name,
                    "segments": [{ "speaker": "SPEAKER_00", "start": 0.0, "end": 1.0 }]
                }),
            );
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        if path == "/v1/images/generations" {
            let mut resp = json_resp(
                StatusCode::OK,
                &json!({
                    "created": 1,
                    "model": state.model_name,
                    "data": [{ "b64_json": "AA==" }]
                }),
            );
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        if path == "/v1/audio/speech" {
            let wav = Bytes::from_static(b"RIFF\x24\x00\x00\x00WAVEfmt ");
            let mut resp = Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "audio/wav")
                .body(Full::new(wav).boxed())
                .unwrap();
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        if path == "/v1/systemone" {
            let mut resp = json_resp(
                StatusCode::OK,
                &json!({
                    "model": state.model_name,
                    "answers": { "urgent": { "noul": 0.91 } }
                }),
            );
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        if path == "/v1/detect" {
            let mut resp = json_resp(
                StatusCode::OK,
                &json!({
                    "model": state.model_name,
                    "image": { "width": 640, "height": 480 },
                    "detections": [{
                        "label": "person",
                        "class_id": 0,
                        "confidence": 0.92,
                        "box": { "x1": 10.0, "y1": 20.0, "x2": 100.0, "y2": 200.0 }
                    }],
                    "timing_ms": {
                        "decode": 0.5,
                        "preprocess": 0.4,
                        "inference": 3.2,
                        "postprocess": 0.2,
                        "total": 4.3
                    }
                }),
            );
            attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
            return resp;
        }

        state.prompt_tokens.fetch_add(12, Ordering::Relaxed);
        state.gen_tokens.fetch_add(24, Ordering::Relaxed);

        let model = state.model_name.clone();
        let (tx, mut rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(8);
        tokio::spawn(async move {
            for idx in 1..=3 {
                let chunk = format!(
                    "data: {{\"id\":\"c-{idx}\",\"model\":\"{model}\",\"chunk\":{idx}}}\n\n"
                );
                if tx.send(Ok(Frame::data(Bytes::from(chunk)))).await.is_err() {
                    return;
                }
                if idx < 3 {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                }
            }
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(b"data: [DONE]\n\n"))))
                .await;
        });

        let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
        let body = BodyExt::boxed(StreamBody::new(stream));

        let mut resp = Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/event-stream")
            .body(body)
            .unwrap();
        attach_fake_headers(&mut resp, &state, &path, saw_x_api_key);
        return resp;
    }

    json_resp(StatusCode::NOT_FOUND, &json!({"error": "not found"}))
}

async fn cmd_tune(recipe_dir: Option<&std::path::Path>, args: &[String]) {
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    let mut output_path: Option<PathBuf> = None;
    let mut events_jsonl = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--events-jsonl" => {
                events_jsonl = true;
                i += 1;
            }
            "--output" if i + 1 < args.len() => {
                output_path = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--arg" | "--regime" | "--stages" | "--max-trials" | "--max-model-len" | "--slots"
            | "--kv-cache-tokens"
                if i + 1 < args.len() =>
            {
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    if let Some(log) = std::env::var_os("FAKE_TUNE_LOG")
        && let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(log)
    {
        let _ = writeln!(f, "{}", args.join(" "));
    }

    let now_ms = || -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    };
    let emit = |kind: &str, data: serde_json::Value| {
        if events_jsonl {
            let line = json!({
                "type": "event",
                "kind": kind,
                "ts_ms": now_ms(),
                "data": data,
            });
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "{line}");
            let _ = out.flush();
        }
    };

    let mode = std::env::var("FAKE_TUNE_MODE").unwrap_or_else(|_| "proven".to_string());
    let delay_ms: u64 = std::env::var("FAKE_TUNE_DELAY_MS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(20);
    let model_name = recipe_dir
        .and_then(read_recipe_model_name)
        .unwrap_or_else(|| "fake-model".to_string());

    #[cfg(unix)]
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut sleep_or_cancel = async |ms: u64| -> bool {
        if ms == 0 {
            return false;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(ms)) => false,
            _ = async {
                #[cfg(unix)]
                if let Some(ref mut sig) = sigterm {
                    sig.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
                #[cfg(not(unix))]
                let _ = tokio::signal::ctrl_c().await;
            } => true,
        }
    };

    emit(
        "init",
        json!({
            "model": model_name,
            "device": "Fake GPU 128GB",
            "backend": "cuda",
            "chip": "sm_121",
            "vram_bytes": 128u64 * (1u64 << 30),
            "tesserax_version": kindling::tesserax_version(),
            "base_hash": "basehash123",
            "schema_hash": "schemahash456",
            "ranked": false,
            "output": output_path.as_ref().map(|p| p.display().to_string()),
            "regimes": [
                { "target": "decode", "streams": 1, "prompt_tokens": 128, "tokens": 32 }
            ],
            "stages": ["rules", "launch", "shape"],
        }),
    );

    if mode == "fail" {
        eprintln!("fake tune simulated failure");
        std::process::exit(1);
    }

    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 0,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }

    emit(
        "phase",
        json!({ "name": "baseline", "detail": "Measuring starting speeds" }),
    );
    emit(
        "baseline",
        json!({
            "drafted": false,
            "regimes": [{ "score": 100.0, "spills": 0, "unit": "tok/s" }],
        }),
    );
    emit("parity", json!({ "enabled": true }));
    emit(
        "stage_start",
        json!({ "stage": "shape", "index": 0, "regime_index": 0 }),
    );

    if mode == "slow" {
        for step in 1..=200u64 {
            emit(
                "trying",
                json!({
                    "stage": "shape",
                    "regime_index": 0,
                    "knob": "gemm_q4:bm",
                    "value": 64,
                    "evaluated": step - 1,
                    "skipped": 0,
                }),
            );
            if sleep_or_cancel(delay_ms.max(25)).await {
                emit(
                    "cancelled",
                    json!({
                        "evaluated": step - 1,
                        "skipped": 0,
                        "verdict": "cancelled",
                        "final_verdict": "cancelled",
                    }),
                );
                std::process::exit(130);
            }
        }
    }

    emit(
        "trying",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 128,
            "evaluated": 0,
            "skipped": 0,
        }),
    );
    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 0,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }
    emit(
        "trial",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 128,
            "status": "spill",
            "gain_pct": 0.0,
            "evaluated": 1,
            "skipped": 0,
        }),
    );

    if mode == "unchanged" {
        emit(
            "stage_done",
            json!({ "stage": "shape", "index": 0, "kept": 0, "evaluated": 1, "skipped": 0 }),
        );
        emit(
            "done",
            json!({
                "verdict": "unchanged",
                "final_verdict": "unchanged",
                "primary_gain_pct": 0.0,
                "scorecard": [{
                    "label": "C1 decode",
                    "before": 100.0,
                    "after": 100.0,
                    "gain_pct": 0.0,
                    "spills_before": 0,
                    "spills_after": 0,
                    "unit": "tok/s",
                }],
                "wins": [],
                "pending": [],
                "guards": {
                    "parity_enabled": true,
                    "spill_blocks": 1,
                    "parity_blocks": 0,
                    "regression_blocks": 0,
                },
                "evaluated": 1,
                "skipped": 0,
                "base_hash": "basehash123",
                "schema_hash": "schemahash456",
                "chip": "sm_121",
                "backend": "cuda",
                "saved": null,
                "saved_text": null,
                "overlay": null,
            }),
        );
        return;
    }

    emit(
        "trying",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 64,
            "evaluated": 1,
            "skipped": 0,
        }),
    );
    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 1,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }
    emit(
        "trial",
        json!({
            "stage": "shape",
            "regime_index": 0,
            "knob": "gemm_q4:bm",
            "value": 64,
            "status": "accepted",
            "gain_pct": 12.5,
            "scores": [112.5],
            "evaluated": 2,
            "skipped": 0,
        }),
    );
    emit(
        "stage_done",
        json!({ "stage": "shape", "index": 0, "kept": 1, "evaluated": 2, "skipped": 0 }),
    );
    emit(
        "phase",
        json!({ "name": "final", "detail": "Verifying final speedup" }),
    );
    if sleep_or_cancel(delay_ms).await {
        emit(
            "cancelled",
            json!({
                "evaluated": 2,
                "skipped": 0,
                "verdict": "cancelled",
                "final_verdict": "cancelled",
            }),
        );
        std::process::exit(130);
    }

    let overlay_toml = "[lower]\nshape = [\n  [\"gemm_q4:bm\", 64],\n]\n";
    if let Some(ref out_path) = output_path {
        if let Some(parent) = out_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let tmp = out_path.with_extension("toml.part");
        fs::write(&tmp, overlay_toml).expect("write overlay part");
        fs::rename(&tmp, out_path).expect("rename overlay");
    }

    emit(
        "done",
        json!({
            "verdict": "proven",
            "final_verdict": "proven",
            "primary_gain_pct": 12.5,
            "scorecard": [{
                "label": "C1 decode",
                "before": 100.0,
                "after": 112.5,
                "gain_pct": 12.5,
                "spills_before": 0,
                "spills_after": 0,
                "unit": "tok/s",
            }],
            "wins": [{
                "regime": "C1",
                "knob": "gemm_q4:bm",
                "value": 64,
                "gain_pct": 12.5,
            }],
            "pending": [],
            "guards": {
                "parity_enabled": true,
                "spill_blocks": 1,
                "parity_blocks": 0,
                "regression_blocks": 0,
            },
            "evaluated": 2,
            "skipped": 0,
            "base_hash": "basehash123",
            "schema_hash": "schemahash456",
            "chip": "sm_121",
            "backend": "cuda",
            "saved": output_path.as_ref().map(|p| p.display().to_string()),
            "saved_text": overlay_toml,
            "overlay": {
                "lower": {
                    "shape": [["gemm_q4:bm", 64]]
                }
            },
        }),
    );
}

fn attach_fake_headers(
    resp: &mut Response<RespBody>,
    state: &ServerState,
    path: &str,
    saw_x_api_key: bool,
) {
    let headers = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&state.model_name) {
        headers.insert("x-fake-model", v);
    }
    if let Ok(v) = HeaderValue::from_str(path) {
        headers.insert("x-fake-route", v);
    }
    if let Ok(v) = HeaderValue::from_str(&std::process::id().to_string()) {
        headers.insert("x-fake-pid", v);
    }
    headers.insert(
        "x-saw-x-api-key",
        HeaderValue::from_static(if saw_x_api_key { "true" } else { "false" }),
    );
    if state.api_key.is_some() {
        headers.insert("x-auth-internal", HeaderValue::from_static("true"));
    }
}

fn json_resp<T: serde::Serialize>(status: StatusCode, val: &T) -> Response<RespBody> {
    let bytes = serde_json::to_vec(val).unwrap();
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(bytes)).boxed())
        .unwrap()
}
