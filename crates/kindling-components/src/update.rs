use anyhow::{Context, Result, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use ml_dsa::{
    EncodedVerifyingKey, Keypair, MlDsa87, Seed, Signature as MlDsaSignature,
    SigningKey as MlDsaSigningKey, VerifyingKey as MlDsaVerifyingKey,
};
use sha2::{Digest, Sha256};
use std::sync::LazyLock;
use subtle::ConstantTimeEq;

pub const ML_DSA_87_PUBKEY_LEN: usize = 2592;
const ML_DSA_87_SIG_LEN: usize = 4627;
const ML_DSA_87_SIG_PREFIX: &str = "ml-dsa-87:";

pub const LEGACY_ED25519_PUBKEY: &[u8; 32] = include_bytes!("../../../release.pub");
pub const RELEASE_MLDSA87_PUBKEYS_RAW: &[u8] = include_bytes!("../../../release-mldsa87.pub");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureAlgorithm {
    MlDsa87,
    Ed25519,
}

impl SignatureAlgorithm {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MlDsa87 => "ml-dsa-87",
            Self::Ed25519 => "ed25519",
        }
    }
}

/// Rotatable ML-DSA-87. Legacy Ed25519 bridges the PQC cutover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseKeyring {
    pub mldsa87: Vec<Box<[u8; ML_DSA_87_PUBKEY_LEN]>>,
    pub ed25519: Vec<[u8; 32]>,
}

impl ReleaseKeyring {
    pub fn embedded() -> Self {
        Self::from_raw_bytes(RELEASE_MLDSA87_PUBKEYS_RAW, LEGACY_ED25519_PUBKEY)
            .expect("embedded release public keys must have valid byte lengths")
    }

    pub fn from_raw_bytes(mldsa87_raw: &[u8], ed25519_raw: &[u8]) -> Result<Self> {
        let (mldsa_chunks, mldsa_rem) = mldsa87_raw.as_chunks::<ML_DSA_87_PUBKEY_LEN>();
        if !mldsa_rem.is_empty() {
            bail!(
                "invalid ML-DSA-87 pubkey bundle length {} (must be a multiple of {ML_DSA_87_PUBKEY_LEN})",
                mldsa87_raw.len()
            );
        }
        let (ed_chunks, ed_rem) = ed25519_raw.as_chunks::<32>();
        if !ed_rem.is_empty() {
            bail!(
                "invalid Ed25519 pubkey bundle length {} (must be a multiple of 32)",
                ed25519_raw.len()
            );
        }

        let mldsa87 = mldsa_chunks.iter().map(|k| Box::new(*k)).collect();
        let ed25519 = ed_chunks.to_vec();

        Ok(Self { mldsa87, ed25519 })
    }

    pub fn from_mldsa87(pubkeys: Vec<Box<[u8; ML_DSA_87_PUBKEY_LEN]>>) -> Self {
        Self {
            mldsa87: pubkeys,
            ed25519: Vec::new(),
        }
    }

    pub fn from_ed25519(pubkey: [u8; 32]) -> Self {
        Self {
            mldsa87: Vec::new(),
            ed25519: vec![pubkey],
        }
    }
}

static EMBEDDED_KEYRING: LazyLock<ReleaseKeyring> = LazyLock::new(ReleaseKeyring::embedded);

pub fn release_keyring() -> &'static ReleaseKeyring {
    &EMBEDDED_KEYRING
}

/// Derives a FIPS 204 ML-DSA-87 public key from a seed.
pub fn derive_mldsa87_pubkey(seed: &[u8; 32]) -> Box<[u8; ML_DSA_87_PUBKEY_LEN]> {
    let sk = MlDsaSigningKey::<MlDsa87>::from_seed(&Seed::from(*seed));
    let encoded = sk.verifying_key().encode();
    let mut out = Box::new([0u8; ML_DSA_87_PUBKEY_LEN]);
    out.copy_from_slice(encoded.as_slice());
    out
}

/// Signs deterministically, formatted `ml-dsa-87:<base64>\n`.
pub fn sign_manifest_mldsa87(seed: &[u8; 32], manifest_bytes: &[u8]) -> String {
    let sk = MlDsaSigningKey::<MlDsa87>::from_seed(&Seed::from(*seed));
    let sig = ml_dsa::Signer::sign(&sk, manifest_bytes);
    let encoded = sig.encode();
    format!(
        "{ML_DSA_87_SIG_PREFIX}{}\n",
        STANDARD.encode(encoded.as_slice())
    )
}

pub fn current_platform() -> Result<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Ok("linux-x64"),
        ("linux", "aarch64") => Ok("linux-arm64"),
        ("macos", "aarch64") => Ok("darwin-arm64"),
        ("windows", "x86_64") => Ok("windows-x64"),
        (os, arch) => bail!("unsupported platform for self-update: {os}-{arch}"),
    }
}

/// ML-DSA-87 or legacy Ed25519 over exact bytes, any key.
pub fn verify_manifest_signature(
    manifest_bytes: &[u8],
    sig_text: &str,
    keyring: &ReleaseKeyring,
) -> Result<SignatureAlgorithm> {
    let trimmed = sig_text.trim();
    if let Some(b64) = trimmed.strip_prefix(ML_DSA_87_SIG_PREFIX) {
        if keyring.mldsa87.is_empty() {
            bail!("manifest has ML-DSA-87 signature, but no ML-DSA-87 release keys are configured");
        }
        let sig_raw = STANDARD
            .decode(b64.trim())
            .context("failed to decode base64 ML-DSA-87 manifest signature")?;
        let sig = MlDsaSignature::<MlDsa87>::try_from(sig_raw.as_slice()).map_err(|_| {
            anyhow::anyhow!(
                "invalid ML-DSA-87 manifest signature (expected {ML_DSA_87_SIG_LEN} bytes, got {})",
                sig_raw.len()
            )
        })?;
        for pubkey_bytes in &keyring.mldsa87 {
            let enc = EncodedVerifyingKey::<MlDsa87>::try_from(pubkey_bytes.as_slice())
                .map_err(|_| anyhow::anyhow!("invalid ML-DSA-87 public key"))?;
            let vk = MlDsaVerifyingKey::<MlDsa87>::decode(&enc);
            if ml_dsa::Verifier::verify(&vk, manifest_bytes, &sig).is_ok() {
                return Ok(SignatureAlgorithm::MlDsa87);
            }
        }
        bail!("manifest ML-DSA-87 signature verification failed");
    }

    if keyring.ed25519.is_empty() {
        bail!("manifest has legacy Ed25519 signature, but no Ed25519 release keys are trusted");
    }
    let sig_raw = STANDARD
        .decode(trimmed)
        .context("failed to decode base64 manifest signature")?;
    let sig = Signature::from_slice(&sig_raw).context("manifest signature must be 64 bytes")?;
    for pubkey_bytes in &keyring.ed25519 {
        let key = VerifyingKey::from_bytes(pubkey_bytes).context("invalid Ed25519 public key")?;
        if key.verify(manifest_bytes, &sig).is_ok() {
            return Ok(SignatureAlgorithm::Ed25519);
        }
    }
    bail!("manifest Ed25519 signature verification failed")
}

/// Constant-time SHA-256 check against 64 hex chars.
pub fn verify_sha256_hex(data: &[u8], expected_hex: &str) -> Result<()> {
    let expected = decode_hex_32(expected_hex.trim())
        .context("invalid sha256 hex digest in release manifest")?;
    let actual: [u8; 32] = Sha256::digest(data).into();
    if bool::from(actual.ct_eq(&expected)) {
        Ok(())
    } else {
        bail!("release asset sha256 mismatch")
    }
}

pub fn decode_hex_32(s: &str) -> Result<[u8; 32]> {
    if s.len() != 64 {
        bail!("expected 64 hex chars, got {}", s.len());
    }
    let bytes = s.as_bytes();
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2]).context("non-hex digit")?;
        let lo = hex_nibble(bytes[i * 2 + 1]).context("non-hex digit")?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn validate_asset_url(url: &str) -> Result<()> {
    if url.starts_with("https://") {
        return Ok(());
    }
    #[cfg(debug_assertions)]
    if url.starts_with("http://127.0.0.1") || url.starts_with("http://localhost") {
        return Ok(());
    }
    bail!("release asset URL must use https:// (got `{url}`)")
}
