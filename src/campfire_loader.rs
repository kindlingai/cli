use crate::loader::{LoaderCatalog, catalog_from_pins, render_catalog_toml};
use crate::paths::{Paths, read_trimmed_secret, write_atomic};
use crate::recipe::parse_pinned_hf_parts;
use crate::supervisor::terminate_child;
use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde_json::Value;
use std::collections::BTreeSet;
use std::fs;
use std::net::TcpListener;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use tokio::process::{Child, Command};

fn catalog(jobs: &[Value], job: Option<&str>) -> LoaderCatalog {
    let mut pins = BTreeSet::new();
    for item in jobs {
        if job.is_some_and(|name| item["job"] != name)
            || ["kind", "job_kind"]
                .iter()
                .any(|&k| !item[k].is_null() && item[k] != "encode")
        {
            continue;
        }
        let weights = &item["weights"];
        if let (Some(repo), Some(rev)) = (weights["hf"].as_str(), weights["revision"].as_str())
            && parse_pinned_hf_parts(&format!("{repo}@{rev}")).is_some()
        {
            pins.insert((repo.to_owned(), rev.to_owned()));
        }
    }
    catalog_from_pins(pins)
}

pub(crate) struct CampfireLoader {
    child: Option<Child>,
    endpoint: String,
    encoder_gb: u64,
}

impl CampfireLoader {
    pub fn external(endpoint: &str, cache_gb: u64) -> Self {
        Self {
            child: None,
            endpoint: endpoint.trim_end_matches('/').to_string(),
            encoder_gb: cache_gb,
        }
    }

    pub async fn start(
        client: &Client,
        url: &str,
        job: Option<&str>,
        bin: &Path,
        dir: &Path,
        cache_gb: u64,
        foreground: Option<&Paths>,
    ) -> Result<Self> {
        let jobs = client
            .get(format!("{url}/api/jobs"))
            .header("X-Protocol-Version", crate::PROTOCOL_VERSION)
            .send()
            .await?
            .error_for_status()?
            .json::<Vec<Value>>()
            .await
            .context("invalid Campfire job list")?;
        let store = dir.join("loader");
        let catalog_path = store.join("catalog.toml");
        let selection = store.join("selection.toml");
        write_atomic(
            &catalog_path,
            render_catalog_toml(&catalog(&jobs, job))?.as_bytes(),
            false,
        )?;
        // Without a selection the root eagerly downloads every checkpoint in the catalog.
        write_atomic(&selection, b"wanted = []\n", false)?;

        // Retain the encoder's layer locality hints without spending the cache budget twice.
        let encoder_gb = cache_gb / 2;
        let addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let node = format!("campfire-{:016x}", rand::random::<u64>());
        let mut cmd = Command::new(bin);
        cmd.args([
            "serve",
            "--mode",
            "root",
            "--discovery",
            "static",
            "--local-listen",
            "",
        ])
        .arg("--store")
        .arg(&store)
        .arg("--catalog")
        .arg(catalog_path)
        .arg("--selection")
        .arg(selection)
        .arg("--disk-budget")
        .arg(format!("{}G", cache_gb - encoder_gb))
        .arg("--node-id")
        .arg(&node)
        .arg("--listen")
        .arg(addr.to_string())
        .env_clear()
        .stdin(Stdio::null())
        .kill_on_drop(true);
        if let Some(paths) = foreground
            && url == crate::donate::DEFAULT_CAMPFIRE_URL
        {
            if let Some(token) = std::env::var("HF_TOKEN")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| read_trimmed_secret(&paths.hf_token_file()))
            {
                cmd.env("HF_TOKEN", token);
            } else {
                for key in ["HF_HOME", "HOME"] {
                    if let Some(value) = std::env::var_os(key) {
                        cmd.env(key, value);
                    }
                }
            }
        }
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd.spawn().context("starting Campfire model-loader")?;
        let local = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let status = format!("http://{addr}/status");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(exit) = child.try_wait()? {
                    bail!("Campfire model-loader exited before startup: {exit}");
                }
                if let Ok(response) = local.get(&status).send().await {
                    let info = response.error_for_status()?.json::<Value>().await?;
                    if info["node_id"] != node
                        || !info["roles"]
                            .as_array()
                            .is_some_and(|r| r.iter().any(|v| v == "root"))
                    {
                        bail!("unexpected service on Campfire model-loader port");
                    }
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .context("Campfire model-loader readiness timed out")??;
        Ok(Self {
            child: Some(child),
            endpoint: format!("http://{addr}/hf"),
            encoder_gb,
        })
    }

    pub fn configure(
        &self,
        cmd: &mut Command,
        dir: &Path,
        hess: &Path,
        busy: &Path,
        idle: u64,
    ) -> Result<()> {
        let hf = dir.join("hf");
        let work = dir.join("work");
        fs::create_dir_all(&hf)?;
        fs::create_dir_all(&work)?;
        fs::create_dir_all(hess)?;
        cmd.env("HF_ENDPOINT", &self.endpoint)
            .arg("--hf-cache")
            .arg(hf)
            .arg("--cache-gb")
            .arg(self.encoder_gb.to_string())
            .arg("--work")
            .arg(work)
            .arg("--shared-hess-cache")
            .arg(hess)
            .args(["--batch", "auto", "--pause-on"])
            .arg(format!("file:{}", busy.display()))
            .args(["--pause-poll", "0.5", "--pause-idle"])
            .arg(idle.to_string());
        // exlr8enc also reads $HF_HOME/token or the user's login token when HF_TOKEN is absent.
        if self.endpoint != "https://huggingface.co" {
            cmd.env_remove("HF_TOKEN").env("HF_HOME", "/dev/null");
        }
        Ok(())
    }

    pub async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        match &mut self.child {
            Some(child) => child.wait().await,
            None => std::future::pending().await,
        }
    }

    pub fn exited(&mut self) -> bool {
        self.child
            .as_mut()
            .is_some_and(|child| !matches!(child.try_wait(), Ok(None)))
    }

    pub async fn stop(&mut self) {
        if let Some(child) = &mut self.child {
            terminate_child(child).await;
        }
    }
}
