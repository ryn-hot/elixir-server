//! Installation and device credentials for remote access. Account credentials stay local.
use std::{
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::diagnostics::{EndpointCandidate, MAX_CANDIDATES, parse_public_origin};

const KEY_FILENAME: &str = "remote-access-identity.key";
const INSTALLATION_NAMESPACE: Uuid = Uuid::from_u128(0xf8b11280_4045_4449_ba8f_4d83bf7dbddb);
const CLAIM_DOMAIN: &[u8] = b"elixir.remote-access.endpoint-claim.v1\0";
const GRANT_DOMAIN: &[u8] = b"elixir.remote-access.lookup-grant.v1\0";
const PROBE_DOMAIN: &[u8] = b"elixir.remote-access.probe-response.v1\0";
const DEVICE_PROOF_DOMAIN: &[u8] = b"elixir.remote-access.device-proof.v1\0";
const CLAIM_SECONDS: i64 = 20 * 60;
const GRANT_SECONDS: i64 = 30 * 24 * 60 * 60;
const PROBE_SECONDS: i64 = 60;
const MAX_CLOCK_SKEW_SECONDS: i64 = 30;

pub struct InstallationIdentity {
    key: SigningKey,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InstallationPublic {
    pub installation_id: String,
    pub public_key: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Signed<T> {
    pub payload: T,
    pub signature: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointClaim {
    pub installation_id: String,
    pub issued_at: i64,
    pub expires_at: i64,
    pub candidates: Vec<EndpointCandidate>,
}
pub type SignedEndpointClaim = Signed<EndpointClaim>;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LookupGrant {
    pub installation_id: String,
    pub grant_id: Uuid,
    pub device_public_key: String,
    pub issued_at: i64,
    pub expires_at: i64,
}
pub type SignedLookupGrant = Signed<LookupGrant>;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeResponse {
    pub installation_id: String,
    pub endpoint: String,
    pub nonce: String,
    pub issued_at: i64,
    pub expires_at: i64,
}
pub type SignedProbeResponse = Signed<ProbeResponse>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceProofPurpose {
    Lookup,
    RelayCheck,
    RelayAdmission,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceProofPayload {
    pub grant_id: Uuid,
    pub purpose: DeviceProofPurpose,
    pub audience: String,
    pub nonce: String,
    pub issued_at: i64,
}
pub type DeviceProof = Signed<DeviceProofPayload>;

impl InstallationIdentity {
    /// Call only when the server owner has opted in. A damaged existing key is refused.
    pub fn load_or_create(storage_root: &Path) -> Result<Self> {
        let path = storage_root.join(KEY_FILENAME);
        if let Some(key) = read_key(&path)? {
            return Ok(Self { key });
        }
        fs::create_dir_all(storage_root).context("creating remote access identity directory")?;
        let mut seed = Zeroizing::new([0u8; 32]);
        OsRng
            .try_fill_bytes(seed.as_mut())
            .context("generating a remote access identity")?;

        // Persist only a complete private key. Concurrent starts use the winner's key.
        let mut file = tempfile::Builder::new()
            .prefix(".remote-access-identity.")
            .tempfile_in(storage_root)
            .context("creating remote access identity file")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.as_file()
                .set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(seed.as_ref())
            .context("writing remote access identity")?;
        file.as_file()
            .sync_all()
            .context("saving remote access identity")?;
        let key = match file.persist_noclobber(&path) {
            Ok(_) => SigningKey::from_bytes(&seed),
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
                read_key(&path)?.context("remote access identity disappeared")?
            }
            Err(error) => return Err(error.error).context("installing remote access identity"),
        };
        Ok(Self { key })
    }

    pub fn public(&self) -> InstallationPublic {
        InstallationPublic::from_key(&self.key.verifying_key())
    }

    pub fn sign_endpoint_claim(
        &self,
        candidates: Vec<EndpointCandidate>,
        now: i64,
    ) -> Result<SignedEndpointClaim> {
        validate_candidates(&candidates)?;
        self.sign(
            CLAIM_DOMAIN,
            EndpointClaim {
                installation_id: self.public().installation_id,
                issued_at: now,
                expires_at: now.saturating_add(CLAIM_SECONDS),
                candidates,
            },
        )
    }

    pub fn issue_lookup_grant(
        &self,
        device_public_key: &str,
        now: i64,
    ) -> Result<SignedLookupGrant> {
        let device = decode_public_key(device_public_key)?;
        ensure!(
            device != self.key.verifying_key(),
            "device key must be separate from the installation"
        );
        self.sign(
            GRANT_DOMAIN,
            LookupGrant {
                installation_id: self.public().installation_id,
                grant_id: Uuid::new_v4(),
                device_public_key: device_public_key.to_owned(),
                issued_at: now,
                expires_at: now.saturating_add(GRANT_SECONDS),
            },
        )
    }

    pub fn sign_probe_response(
        &self,
        endpoint: &str,
        nonce: &str,
        now: i64,
    ) -> Result<SignedProbeResponse> {
        let endpoint = parse_public_origin(endpoint)?
            .origin()
            .ascii_serialization();
        validate_nonce(nonce)?;
        self.sign(
            PROBE_DOMAIN,
            ProbeResponse {
                installation_id: self.public().installation_id,
                endpoint,
                nonce: nonce.to_owned(),
                issued_at: now,
                expires_at: now.saturating_add(PROBE_SECONDS),
            },
        )
    }

    /// Sign an application request whose protocol defines a separate domain and context.
    pub fn sign_bytes(&self, message: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode(self.key.sign(message).to_bytes())
    }

    fn sign<T: Serialize>(&self, domain: &[u8], payload: T) -> Result<Signed<T>> {
        let signature = self.sign_bytes(&signature_message(domain, &payload)?);
        Ok(Signed { payload, signature })
    }
}

impl InstallationPublic {
    fn from_key(key: &VerifyingKey) -> Self {
        let key = key.to_bytes();
        Self {
            installation_id: Uuid::new_v5(&INSTALLATION_NAMESPACE, &key).to_string(),
            public_key: URL_SAFE_NO_PAD.encode(key),
        }
    }

    pub fn from_public_key(public_key: &str) -> Result<Self> {
        Ok(Self::from_key(&decode_public_key(public_key)?))
    }

    pub fn verify_endpoint_claim(&self, claim: &SignedEndpointClaim, now: i64) -> Result<()> {
        let payload = &claim.payload;
        validate_candidates(&payload.candidates)?;
        validate_time(payload.issued_at, payload.expires_at, CLAIM_SECONDS, now)?;
        ensure!(
            payload.installation_id == self.installation_id,
            "wrong endpoint claim installation"
        );
        self.verify(CLAIM_DOMAIN, claim)
    }

    pub fn verify_lookup_grant(&self, grant: &SignedLookupGrant, now: i64) -> Result<()> {
        let payload = &grant.payload;
        decode_public_key(&payload.device_public_key)?;
        validate_time(payload.issued_at, payload.expires_at, GRANT_SECONDS, now)?;
        ensure!(
            payload.installation_id == self.installation_id
                && !payload.grant_id.is_nil()
                && payload.device_public_key != self.public_key,
            "wrong installation or invalid device lookup grant"
        );
        self.verify(GRANT_DOMAIN, grant)
    }

    pub fn verify_probe_response(
        &self,
        response: &SignedProbeResponse,
        endpoint: &str,
        nonce: &str,
        now: i64,
    ) -> Result<()> {
        let endpoint = parse_public_origin(endpoint)?
            .origin()
            .ascii_serialization();
        validate_nonce(nonce)?;
        let payload = &response.payload;
        validate_time(payload.issued_at, payload.expires_at, PROBE_SECONDS, now)?;
        ensure!(
            payload.installation_id == self.installation_id
                && payload.endpoint == endpoint
                && payload.nonce == nonce,
            "remote probe response did not match its challenge"
        );
        self.verify(PROBE_DOMAIN, response)
    }

    /// The caller must consume the issued nonce and check grant revocation before accepting work.
    pub fn verify_device_proof(
        &self,
        grant: &SignedLookupGrant,
        proof: &DeviceProof,
        purpose: DeviceProofPurpose,
        audience: &str,
        nonce: &str,
        now: i64,
    ) -> Result<()> {
        self.verify_lookup_grant(grant, now)?;
        validate_nonce(nonce)?;
        let payload = &proof.payload;
        ensure!(
            payload.grant_id == grant.payload.grant_id
                && payload.purpose == purpose
                && !audience.is_empty()
                && audience.len() <= 128
                && payload.audience == audience
                && payload.nonce == nonce
                && payload.issued_at >= now.saturating_sub(PROBE_SECONDS)
                && payload.issued_at <= now.saturating_add(MAX_CLOCK_SKEW_SECONDS),
            "device proof did not match its challenge"
        );
        verify_device_signature(
            &grant.payload.device_public_key,
            &payload.signing_bytes()?,
            &proof.signature,
        )
    }

    fn verify<T: Serialize>(&self, domain: &[u8], signed: &Signed<T>) -> Result<()> {
        ensure!(
            Self::from_public_key(&self.public_key)? == *self,
            "pinned installation identity does not match its key"
        );
        verify_device_signature(
            &self.public_key,
            &signature_message(domain, &signed.payload)?,
            &signed.signature,
        )
    }
}

impl DeviceProofPayload {
    pub fn signing_bytes(&self) -> Result<Vec<u8>> {
        signature_message(DEVICE_PROOF_DOMAIN, self)
    }
}

pub fn verify_device_signature(public_key: &str, message: &[u8], signature: &str) -> Result<()> {
    let key = decode_public_key(public_key)?;
    let signature = decode_fixed::<64>(signature, "Ed25519 signature")?;
    key.verify_strict(message, &Signature::from_bytes(&signature))
        .context("invalid remote access signature")
}

fn read_key(path: &Path) -> Result<Option<SigningKey>> {
    let file_info = match fs::symlink_metadata(path) {
        Ok(file_info) => file_info,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("locating remote access identity"),
    };
    ensure!(
        file_info.file_type().is_file() && file_info.len() == 32,
        "damaged remote access identity file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            file_info.permissions().mode() & 0o077 == 0,
            "remote access identity file is not private"
        );
    }
    let mut bytes = Zeroizing::new([0u8; 32]);
    let mut file = File::open(path).context("opening remote access identity")?;
    file.read_exact(bytes.as_mut())
        .context("reading remote access identity")?;
    ensure!(
        file.read(&mut [0u8; 1])? == 0,
        "damaged remote access identity file"
    );
    Ok(Some(SigningKey::from_bytes(&bytes)))
}

fn validate_candidates(candidates: &[EndpointCandidate]) -> Result<()> {
    ensure!(
        candidates.len() <= MAX_CANDIDATES,
        "too many remote endpoint candidates"
    );
    for candidate in candidates {
        candidate.validate()?;
    }
    Ok(())
}

fn validate_time(issued_at: i64, expires_at: i64, max_life: i64, now: i64) -> Result<()> {
    ensure!(
        issued_at > 0
            && expires_at > now
            && issued_at <= now.saturating_add(MAX_CLOCK_SKEW_SECONDS)
            && expires_at > issued_at
            && expires_at.saturating_sub(issued_at) <= max_life,
        "remote access credential expired or has an invalid time"
    );
    Ok(())
}

fn validate_nonce(nonce: &str) -> Result<()> {
    ensure!(
        nonce.len() == 36
            && Uuid::parse_str(nonce).is_ok_and(|id| {
                id.get_version_num() == 4
                    && id.get_variant() == uuid::Variant::RFC4122
                    && id.to_string() == nonce
            }),
        "remote access challenge must be a canonical UUIDv4"
    );
    Ok(())
}

fn signature_message<T: Serialize>(domain: &[u8], payload: &T) -> Result<Vec<u8>> {
    let mut bytes = domain.to_vec();
    serde_json::to_writer(&mut bytes, payload)?;
    Ok(bytes)
}

fn decode_public_key(encoded: &str) -> Result<VerifyingKey> {
    let key = VerifyingKey::from_bytes(&decode_fixed::<32>(encoded, "Ed25519 public key")?)?;
    ensure!(!key.is_weak(), "weak Ed25519 public key");
    Ok(key)
}

fn decode_fixed<const SIZE: usize>(encoded: &str, label: &str) -> Result<[u8; SIZE]> {
    ensure!(
        encoded.len() == (SIZE * 4).div_ceil(3),
        "invalid {label} length"
    );
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded)
        .with_context(|| format!("invalid {label}"))?;
    ensure!(
        URL_SAFE_NO_PAD.encode(&decoded) == encoded,
        "noncanonical {label}"
    );
    decoded
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid {label} length"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_access::diagnostics::CandidateSource;

    #[test]
    fn persistent_key_and_enrolled_claim_reject_mismatches() -> Result<()> {
        let root = tempfile::tempdir()?;
        let other = tempfile::tempdir()?;
        let identity = InstallationIdentity::load_or_create(root.path())?;
        let reopened = InstallationIdentity::load_or_create(root.path())?;
        assert_eq!(identity.public(), reopened.public());
        assert_eq!(
            identity.public(),
            InstallationPublic::from_public_key(&identity.public().public_key)?
        );
        let other = InstallationIdentity::load_or_create(other.path())?.public();
        let candidate = EndpointCandidate::new(
            CandidateSource::ConfiguredHttps,
            "https://media.example.com",
        )?;
        let now = 30_000;
        let mut claim = identity.sign_endpoint_claim(vec![candidate], now)?;
        identity.public().verify_endpoint_claim(&claim, now)?;
        assert!(other.verify_endpoint_claim(&claim, now).is_err());
        assert!(
            identity
                .public()
                .verify_endpoint_claim(&claim, now + CLAIM_SECONDS)
                .is_err()
        );
        claim.payload.candidates[0].url = "https://other.example.com".into();
        assert!(
            identity
                .public()
                .verify_endpoint_claim(&claim, now)
                .is_err()
        );

        fs::write(root.path().join(KEY_FILENAME), b"damaged")?;
        assert!(InstallationIdentity::load_or_create(root.path()).is_err());
        Ok(())
    }

    #[test]
    fn challenge_checks_origin_and_device_proof_is_bound_to_its_grant() -> Result<()> {
        let root = tempfile::tempdir()?;
        let identity = InstallationIdentity::load_or_create(root.path())?;
        let public = identity.public();
        let device = SigningKey::from_bytes(&[7u8; 32]);
        let device_public = URL_SAFE_NO_PAD.encode(device.verifying_key().to_bytes());
        let now = 30_000;
        let nonce = Uuid::new_v4().to_string();
        let origin = "https://media.example.com";
        let proof = identity.sign_probe_response(origin, &nonce, now)?;
        public.verify_probe_response(&proof, origin, &nonce, now)?;
        assert!(
            public
                .verify_probe_response(&proof, "https://other.example.com", &nonce, now)
                .is_err()
        );
        assert!(
            public
                .verify_probe_response(&proof, origin, &Uuid::new_v4().to_string(), now)
                .is_err()
        );

        let grant = identity.issue_lookup_grant(&device_public, now)?;
        let payload = DeviceProofPayload {
            grant_id: grant.payload.grant_id,
            purpose: DeviceProofPurpose::Lookup,
            audience: "rendezvous.example.com".into(),
            nonce: nonce.clone(),
            issued_at: now,
        };
        let signature = URL_SAFE_NO_PAD.encode(device.sign(&payload.signing_bytes()?).to_bytes());
        let proof = DeviceProof { payload, signature };
        public.verify_device_proof(
            &grant,
            &proof,
            DeviceProofPurpose::Lookup,
            "rendezvous.example.com",
            &nonce,
            now,
        )?;
        assert!(
            public
                .verify_device_proof(
                    &grant,
                    &proof,
                    DeviceProofPurpose::RelayAdmission,
                    "rendezvous.example.com",
                    &nonce,
                    now
                )
                .is_err()
        );
        assert!(
            public
                .verify_lookup_grant(&grant, now + GRANT_SECONDS)
                .is_err()
        );
        let mut wrong = grant.clone();
        wrong.payload.device_public_key = URL_SAFE_NO_PAD.encode(
            SigningKey::from_bytes(&[8u8; 32])
                .verifying_key()
                .to_bytes(),
        );
        assert!(public.verify_lookup_grant(&wrong, now).is_err());
        Ok(())
    }
}
