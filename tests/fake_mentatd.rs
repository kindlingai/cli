#[cfg(unix)]
mod unix {
    use serde_json::{Value, json};
    use std::fs;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::Arc;

    pub fn main() {
        let args: Vec<String> = std::env::args().skip(1).collect();
        if args.first().map(String::as_str) != Some("daemon") {
            // Invoked directly by `cargo test` without subcommand.
            return;
        }

        let mut port: u16 = 6379;
        let mut http_port: u16 = 6380;
        let mut node_ip = String::from("127.0.0.1");
        let mut head_json = String::new();
        let mut peers = String::new();

        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--port" if i + 1 < args.len() => {
                    port = args[i + 1].parse().unwrap_or(6379);
                    i += 2;
                }
                "--http-port" if i + 1 < args.len() => {
                    http_port = args[i + 1].parse().unwrap_or(6380);
                    i += 2;
                }
                "--node-ip" if i + 1 < args.len() => {
                    node_ip = args[i + 1].clone();
                    i += 2;
                }
                "--head-json" if i + 1 < args.len() => {
                    head_json = args[i + 1].clone();
                    i += 2;
                }
                "--peers" if i + 1 < args.len() => {
                    peers = args[i + 1].clone();
                    i += 2;
                }
                _ => {
                    i += 1;
                }
            }
        }

        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("."));
        let _ = fs::create_dir_all(&home);

        let secret_file = std::env::var("MENTAT_SECRET_FILE").unwrap_or_default();
        let (secret_val, secret_mode) = if !secret_file.is_empty() {
            let raw = fs::read_to_string(&secret_file).unwrap_or_else(|e| {
                eprintln!("fake_mentatd: failed to read MENTAT_SECRET_FILE {secret_file}: {e}");
                std::process::exit(2);
            });
            let mode = fs::metadata(&secret_file)
                .map(|m| m.permissions().mode() & 0o777)
                .unwrap_or(0);
            (raw.trim().to_string(), mode)
        } else {
            (String::new(), 0)
        };

        let secret_in_argv = !secret_val.is_empty() && args.iter().any(|a| a.contains(&secret_val));
        let has_secret_env = std::env::var("MENTAT_SECRET").is_ok();
        let universe = std::env::var("MENTAT_UNIVERSE").unwrap_or_default();

        let meta = json!({
            "args": args,
            "node_ip": node_ip,
            "port": port,
            "http_port": http_port,
            "peers": peers,
            "secret_file": secret_file,
            "secret_len": secret_val.len(),
            "secret_mode": secret_mode,
            "has_secret_env": has_secret_env,
            "secret_in_argv": secret_in_argv,
            "universe": universe,
        });
        let _ = fs::write(home.join("started.json"), meta.to_string());

        if !head_json.is_empty() {
            let head = json!({
                "address": format!("{node_ip}:{port}"),
                "node_ip": node_ip,
                "pid": std::process::id(),
            });
            let _ = fs::write(&head_json, head.to_string());
        }

        let listener = TcpListener::bind((node_ip.as_str(), http_port)).unwrap_or_else(|e| {
            eprintln!("fake_mentatd: failed to bind HTTP {node_ip}:{http_port}: {e}");
            std::process::exit(3);
        });

        let peers_json: Value = fs::read_to_string(home.join("mock_peers.json"))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| {
            let mut map = serde_json::Map::new();
            for (idx, p) in peers.split(',').filter(|s| !s.trim().is_empty()).enumerate() {
                let ip = p.split(':').next().unwrap_or(p);
                map.insert(
                    format!("peer-{idx}"),
                    json!({
                        "node_ip": ip,
                        "link_ip": ip,
                        "alive": true,
                        "records": {
                            "model-loader": {
                                "port": 7762,
                                "holdings": ["Qwen/Qwen3-0.6B@0123456789abcdef0123456789abcdef01234567"]
                            }
                        }
                    }),
                );
            }
            Value::Object(map)
        });

        let status_body = Arc::new(
            json!({
                "node_id": format!("mentat:{node_ip}"),
                "head": format!("mentat:{node_ip}"),
                "node_ip": node_ip,
                "peers": peers_json,
            })
            .to_string(),
        );

        for stream in listener.incoming().flatten() {
            let body = Arc::clone(&status_body);
            std::thread::spawn(move || handle_conn(stream, &body));
        }
    }

    fn handle_conn(mut stream: TcpStream, status_body: &str) {
        let mut buf = [0u8; 4096];
        let Ok(n) = stream.read(&mut buf) else {
            return;
        };
        if n == 0 {
            return;
        }
        let head = String::from_utf8_lossy(&buf[..n]);
        let mut parts = head.lines().next().unwrap_or("").split_whitespace();
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("");
        let path_only = path.split('?').next().unwrap_or(path);

        let (status, content_type, body) = match (method, path_only) {
            ("GET", "/healthz") => ("200 OK", "text/plain", "ok\n"),
            ("GET", "/status") => ("200 OK", "application/json", status_body),
            _ => ("404 Not Found", "text/plain", "not found\n"),
        };

        let resp = format!(
            "HTTP/1.0 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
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
