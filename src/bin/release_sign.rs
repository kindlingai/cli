use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use kindling::update::{
    ML_DSA_87_PUBKEY_LEN, ReleaseKeyring, decode_hex_32, derive_mldsa87_pubkey,
    sign_manifest_mldsa87, verify_manifest_signature,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{self, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "release-sign",
    about = "Derive, sign, and verify FIPS 204 ML-DSA-87 release manifests"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Derive a 2,592-byte FIPS 204 ML-DSA-87 public key from a 32-byte hex seed.
    Pubkey {
        /// File containing the 64-hex-char seed (default: KINDLING_RELEASE_SIGNING_KEY env var).
        #[arg(long, conflicts_with = "stdin")]
        seed_file: Option<PathBuf>,
        /// Read the 64-hex-char seed from stdin (avoids shell history / env exposure).
        #[arg(long)]
        stdin: bool,
        /// Output path for the raw ML-DSA-87 public key bytes.
        #[arg(long)]
        out: PathBuf,
        /// Append to an existing multi-key ML-DSA-87 pubkey file for key rotation.
        #[arg(long)]
        append: bool,
    },
    /// Sign raw manifest bytes with FIPS 204 ML-DSA-87 (writes `ml-dsa-87:<base64>\n`).
    Sign {
        /// Manifest file to sign.
        #[arg(long = "in")]
        input: PathBuf,
        /// Output signature file.
        #[arg(long)]
        out: PathBuf,
        /// File containing the 64-hex-char seed (default: KINDLING_RELEASE_SIGNING_KEY env var).
        #[arg(long, conflicts_with = "stdin")]
        seed_file: Option<PathBuf>,
        /// Read the 64-hex-char seed from stdin.
        #[arg(long)]
        stdin: bool,
        /// Immediately verify the generated signature against this ML-DSA-87 pubkey file.
        #[arg(long)]
        verify_pubkey: Option<PathBuf>,
    },
    /// Verify a manifest signature against ML-DSA-87 and/or legacy Ed25519 public key files.
    Verify {
        /// Manifest JSON file.
        #[arg(long)]
        manifest: PathBuf,
        /// Signature file (`ml-dsa-87:<base64>` or legacy raw 64-byte base64 Ed25519).
        #[arg(long)]
        sig: PathBuf,
        /// Path to raw ML-DSA-87 public key file (one or more concatenated 2,592-byte keys).
        #[arg(long)]
        mldsa87_pubkey: Option<PathBuf>,
        /// Path to legacy raw Ed25519 public key file (one or more concatenated 32-byte keys).
        #[arg(long)]
        ed25519_pubkey: Option<PathBuf>,
        /// Expected `version` field in the manifest JSON.
        #[arg(long)]
        expect_version: Option<String>,
        /// Expected `name` field in the manifest JSON.
        #[arg(long)]
        expect_name: Option<String>,
    },
}

fn read_seed(seed_file: Option<&Path>, from_stdin: bool) -> Result<[u8; 32]> {
    let raw = if let Some(path) = seed_file {
        fs::read_to_string(path)
            .with_context(|| format!("failed to read seed file {}", path.display()))?
    } else if from_stdin {
        let mut buf = String::new();
        if io::stdin().is_terminal() {
            eprint!("Enter 64-hex-char ML-DSA-87 seed: ");
            io::stderr().flush().context("failed to flush stderr")?;
            io::stdin()
                .read_line(&mut buf)
                .context("failed to read seed from stdin")?;
        } else {
            io::stdin()
                .read_to_string(&mut buf)
                .context("failed to read seed from stdin")?;
        }
        buf
    } else {
        std::env::var("KINDLING_RELEASE_SIGNING_KEY")
            .context("KINDLING_RELEASE_SIGNING_KEY is not set (or pass --seed-file / --stdin)")?
    };

    let trimmed = raw.trim();
    if trimmed.contains("BEGIN ") {
        bail!("expected a 64-hex-char ML-DSA-87 seed (from `openssl rand -hex 32`), not a PEM key");
    }
    decode_hex_32(trimmed).context("invalid ML-DSA-87 seed: expected 64 hex characters (32 bytes)")
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

fn load_pubkey_bundle(path: &Path, key_len: usize, label: &str) -> Result<Vec<u8>> {
    let bytes = fs::read(path)
        .with_context(|| format!("failed to read {label} pubkey {}", path.display()))?;
    if bytes.is_empty() || !bytes.len().is_multiple_of(key_len) {
        bail!(
            "{label} pubkey file {} has {} bytes (expected non-empty multiple of {key_len})",
            path.display(),
            bytes.len()
        );
    }
    Ok(bytes)
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Pubkey {
            seed_file,
            stdin,
            out,
            append,
        } => {
            let mut seed = read_seed(seed_file.as_deref(), stdin)?;
            let pubkey = derive_mldsa87_pubkey(&seed);
            seed.fill(0);

            let mut final_bytes = if append && out.exists() {
                let existing = fs::read(&out)
                    .with_context(|| format!("failed to read existing {}", out.display()))?;
                let (chunks, rem) = existing.as_chunks::<ML_DSA_87_PUBKEY_LEN>();
                if !rem.is_empty() {
                    bail!(
                        "existing {} has {} bytes (not a multiple of {ML_DSA_87_PUBKEY_LEN})",
                        out.display(),
                        existing.len()
                    );
                }
                if chunks.iter().any(|k| k == pubkey.as_ref()) {
                    bail!(
                        "derived ML-DSA-87 public key is already present in {}",
                        out.display()
                    );
                }
                existing
            } else {
                Vec::new()
            };
            final_bytes.extend_from_slice(pubkey.as_slice());

            if let Some(parent) = out.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            fs::write(&out, &final_bytes)
                .with_context(|| format!("failed to write {}", out.display()))?;

            let count = final_bytes.len() / ML_DSA_87_PUBKEY_LEN;
            println!(
                "Wrote ML-DSA-87 pubkey ({ML_DSA_87_PUBKEY_LEN} bytes, sha256={}) -> {} ({count} key(s) total)",
                sha256_hex(pubkey.as_slice()),
                out.display()
            );
        }
        Command::Sign {
            input,
            out,
            seed_file,
            stdin,
            verify_pubkey,
        } => {
            let manifest_bytes = fs::read(&input)
                .with_context(|| format!("failed to read manifest {}", input.display()))?;
            let mut seed = read_seed(seed_file.as_deref(), stdin)?;
            let sig_text = sign_manifest_mldsa87(&seed, &manifest_bytes);
            seed.fill(0);

            if let Some(pubkey_path) = verify_pubkey {
                let raw = load_pubkey_bundle(&pubkey_path, ML_DSA_87_PUBKEY_LEN, "ML-DSA-87")?;
                let keyring = ReleaseKeyring::from_raw_bytes(&raw, &[])?;
                verify_manifest_signature(&manifest_bytes, &sig_text, &keyring).with_context(
                    || {
                        format!(
                            "generated signature does not match pubkey in {}",
                            pubkey_path.display()
                        )
                    },
                )?;
            }

            if let Some(parent) = out.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            fs::write(&out, sig_text.as_bytes())
                .with_context(|| format!("failed to write signature {}", out.display()))?;
            println!(
                "Signed {} -> {} (ml-dsa-87)",
                input.display(),
                out.display()
            );
        }
        Command::Verify {
            manifest,
            sig,
            mldsa87_pubkey,
            ed25519_pubkey,
            expect_version,
            expect_name,
        } => {
            if mldsa87_pubkey.is_none() && ed25519_pubkey.is_none() {
                bail!("supply at least one of --mldsa87-pubkey or --ed25519-pubkey");
            }
            let mldsa_raw = match &mldsa87_pubkey {
                Some(p) => load_pubkey_bundle(p, ML_DSA_87_PUBKEY_LEN, "ML-DSA-87")?,
                None => Vec::new(),
            };
            let ed_raw = match &ed25519_pubkey {
                Some(p) => load_pubkey_bundle(p, 32, "Ed25519")?,
                None => Vec::new(),
            };
            let keyring = ReleaseKeyring::from_raw_bytes(&mldsa_raw, &ed_raw)?;

            let manifest_bytes = fs::read(&manifest)
                .with_context(|| format!("failed to read manifest {}", manifest.display()))?;
            let sig_text = fs::read_to_string(&sig)
                .with_context(|| format!("failed to read signature {}", sig.display()))?;

            let alg = verify_manifest_signature(&manifest_bytes, &sig_text, &keyring)?;

            if expect_version.is_some() || expect_name.is_some() {
                let parsed: Value = serde_json::from_slice(&manifest_bytes)
                    .context("failed to parse manifest JSON")?;
                if let Some(expected) = expect_name {
                    let got = parsed.get("name").and_then(Value::as_str);
                    if got != Some(expected.as_str()) {
                        bail!("manifest name mismatch: expected `{expected}`, got `{got:?}`");
                    }
                }
                if let Some(expected) = expect_version {
                    let got = parsed.get("version").and_then(Value::as_str);
                    if got != Some(expected.as_str()) {
                        bail!("manifest version mismatch: expected `{expected}`, got `{got:?}`");
                    }
                }
            }

            println!("Verified {} ({})", manifest.display(), alg.as_str());
        }
    }
    Ok(())
}
