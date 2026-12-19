#[cfg(unix)]
mod unix {
    use kindling_components::loader::LoaderCatalog;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use std::fs::{self, OpenOptions};
    use std::io::{Read, Write};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    pub fn main() {
        let args: Vec<String> = std::env::args().skip(1).collect();
        if args.first().map(String::as_str) != Some("serve") {
            // Invoked directly by `cargo test` without subcommand.
            return;
        }

        let mut store_dir = PathBuf::from(".");
        let mut catalog_path = PathBuf::new();
        let mut listen_addr = String::new();
        let mut local_listen = String::from("unix:model-loader.sock");
        let mut peers = String::new();

        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--store" if i + 1 < args.len() => {
                    store_dir = PathBuf::from(&args[i + 1]);
                    i += 2;
                }
                "--catalog" if i + 1 < args.len() => {
                    catalog_path = PathBuf::from(&args[i + 1]);
                    i += 2;
                }
                "--listen" if i + 1 < args.len() => {
                    listen_addr = args[i + 1].clone();
                    i += 2;
                }
                "--local-listen" if i + 1 < args.len() => {
                    local_listen = args[i + 1].clone();
                    i += 2;
                }
                "--peers" if i + 1 < args.len() => {
                    peers = args[i + 1].clone();
                    i += 2;
                }
                "--p2p-rate" | "--p2p-seed-rate" | "--p2p-port" if i + 1 < args.len() => {
                    i += 2;
                }
                "--no-p2p" | "--p2p-seed" | "--p2p-port-map" => {
                    i += 1;
                }
                _ => {
                    i += 1;
                }
            }
        }

        let _ = fs::create_dir_all(&store_dir);

        // Strictly validate catalog.toml against model-loader v0.2.0 deny_unknown_fields schema.
        let catalog_raw = fs::read_to_string(&catalog_path).unwrap_or_else(|e| {
            eprintln!("fake_model_loader: failed to read catalog: {e}");
            std::process::exit(2);
        });
        let catalog: LoaderCatalog = toml::from_str(&catalog_raw).unwrap_or_else(|e| {
            eprintln!("fake_model_loader: invalid catalog.toml: {e}");
            std::process::exit(3);
        });

        let meta = json!({
            "args": args,
            "listen": listen_addr,
            "local_listen": local_listen,
            "peers": peers,
            "has_hf_token": std::env::var("HF_TOKEN").is_ok(),
            "models_count": catalog.models.len(),
        });
        let _ = fs::write(store_dir.join("started.json"), meta.to_string());

        if local_listen.is_empty() {
            let arg = |flag: &str| &args[args.iter().position(|s| s == flag).unwrap() + 1];
            let mode = arg("--mode");
            let selection = fs::read_to_string(arg("--selection")).unwrap();
            let mut events = OpenOptions::new()
                .create(true)
                .append(true)
                .open(store_dir.parent().unwrap().join("root-requests.jsonl"))
                .unwrap();
            let listener = std::net::TcpListener::bind(&listen_addr).unwrap();
            let status = json!({"node_id": arg("--node-id"), "roles": ["root"]}).to_string();
            for mut stream in listener.incoming().flatten() {
                let mut buf = [0; 2048];
                let n = stream.read(&mut buf).unwrap();
                let request = String::from_utf8_lossy(&buf[..n]);
                let event = json!([mode, selection.trim(), request]);
                writeln!(events, "{event}").unwrap();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{status}",
                    status.len()
                )
                .unwrap();
            }
            return;
        }
        let sock_rel = local_listen
            .strip_prefix("unix:")
            .unwrap_or("model-loader.sock");
        let sock_path = if Path::new(sock_rel).is_absolute() {
            PathBuf::from(sock_rel)
        } else {
            store_dir.join(sock_rel)
        };
        let _ = fs::remove_file(&sock_path);

        let listener = UnixListener::bind(&sock_path).unwrap_or_else(|e| {
            eprintln!(
                "fake_model_loader: failed to bind unix socket {}: {e}",
                sock_path.display()
            );
            std::process::exit(4);
        });

        let requests: Arc<Mutex<BTreeMap<String, Value>>> = Arc::new(Mutex::new(BTreeMap::new()));
        let catalog = Arc::new(catalog);
        let store_dir = Arc::new(store_dir);

        for stream in listener.incoming().flatten() {
            let requests = Arc::clone(&requests);
            let catalog = Arc::clone(&catalog);
            let store_dir = Arc::clone(&store_dir);
            std::thread::spawn(move || {
                handle_conn(stream, &catalog, &requests, &store_dir);
            });
        }
    }

    fn handle_conn(
        mut stream: UnixStream,
        catalog: &LoaderCatalog,
        requests: &Mutex<BTreeMap<String, Value>>,
        store_dir: &Path,
    ) {
        let mut buf = [0u8; 16384];
        let Ok(n) = stream.read(&mut buf) else {
            return;
        };
        if n == 0 {
            return;
        }
        let raw = &buf[..n];
        let Some(header_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
            return;
        };
        let head = String::from_utf8_lossy(&raw[..header_end]);
        let body = &raw[header_end + 4..];
        let mut parts = head.lines().next().unwrap_or("").split_whitespace();
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("");
        let path_only = path.split('?').next().unwrap_or(path);

        let (status, resp_body) = match (method, path_only) {
            ("GET", "/catalog") => {
                let payload = json!({
                    "models": catalog.models.iter().map(|m| {
                        let mut source = serde_json::Map::new();
                        if let Some(ref kind) = m.source.kind {
                            source.insert("type".to_string(), json!(kind));
                        }
                        if let Some(ref repo) = m.source.repo {
                            source.insert("repo".to_string(), json!(repo));
                        }
                        if let Some(ref magnet) = m.source.magnet {
                            source.insert("magnet".to_string(), json!(magnet));
                        }
                        if let Some(ref url) = m.source.url {
                            source.insert("url".to_string(), json!(url));
                        }
                        json!({
                            "name": m.name,
                            "revision": m.revision,
                            "source": Value::Object(source),
                        })
                    }).collect::<Vec<_>>()
                });
                ("200 OK", payload.to_string())
            }
            ("GET", "/requests") => {
                let map = requests.lock().unwrap();
                let list: Vec<Value> = map.values().cloned().collect();
                ("200 OK", Value::Array(list).to_string())
            }
            ("PUT", p) if p.starts_with("/requests/") => {
                let name = p.trim_start_matches("/requests/").to_string();
                let req_json: Value = serde_json::from_slice(body).unwrap_or_else(|_| json!({}));
                let model = req_json
                    .get("model")
                    .and_then(Value::as_str)
                    .unwrap_or(&name)
                    .to_string();
                let status_obj = json!({
                    "name": name,
                    "model": model,
                    "state": "ready",
                    "bytes_total": 1024,
                    "bytes_done": 1024,
                });
                requests.lock().unwrap().insert(name, status_obj.clone());
                ("200 OK", status_obj.to_string())
            }
            ("DELETE", p) if p.starts_with("/requests/") => {
                let name = p.trim_start_matches("/requests/").to_string();
                if let Ok(mut f) = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(store_dir.join("deleted_requests.log"))
                {
                    let _ = writeln!(f, "{name}");
                }
                let existed = requests.lock().unwrap().remove(&name).is_some();
                let model_dir = store_dir.join("models").join(&name);
                let dir_removed = model_dir.exists() && fs::remove_dir_all(&model_dir).is_ok();
                if existed || dir_removed {
                    ("200 OK", json!({"deleted": true}).to_string())
                } else {
                    ("404 Not Found", json!({"error": "not found"}).to_string())
                }
            }
            _ => ("404 Not Found", json!({"error": "not found"}).to_string()),
        };

        let resp = format!(
            "HTTP/1.0 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
            resp_body.len()
        );
        let _ = stream.write_all(resp.as_bytes());
    }
}

#[cfg(unix)]
fn main() {
    unix::main()
}

#[cfg(not(unix))]
fn main() {}
