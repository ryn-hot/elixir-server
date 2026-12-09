//! End-to-end relay messages. The public ingress handles opaque bytes and never holds these keys.

use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{Aead, KeyInit, Payload},
};
use anyhow::{Context, Result, anyhow, ensure};
use axum::http::Method;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::{agreement, rand::SystemRandom};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroizing;

pub const MAX_REQUEST_BYTES: usize = 16 * 1024;
pub const MAX_FRAME_BYTES: usize = 32 * 1024;
const ENVELOPE_OVERHEAD: usize = 12 + 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    Control,
    Paid,
}

impl Lane {
    fn tag(self) -> u8 {
        match self {
            Self::Control => 0,
            Self::Paid => 1,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RelayRequest {
    pub id: Uuid,
    pub issued_at: i64,
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub body: String,
}

#[derive(Deserialize, Serialize)]
pub struct RelayResponseHead {
    pub status: u16,
    pub headers: Vec<(String, String)>,
}

pub fn create_exchange() -> Result<(agreement::EphemeralPrivateKey, String)> {
    let key = agreement::EphemeralPrivateKey::generate(&agreement::X25519, &SystemRandom::new())
        .map_err(|_| anyhow!("failed to generate remote access exchange key"))?;
    let public = key
        .compute_public_key()
        .map_err(|_| anyhow!("failed to derive remote access public key"))?;
    Ok((key, URL_SAFE_NO_PAD.encode(public.as_ref())))
}

pub fn exchange_key(
    key: agreement::EphemeralPrivateKey,
    peer_public: &str,
    installation: Uuid,
    grant: Uuid,
) -> Result<Zeroizing<[u8; 32]>> {
    ensure!(peer_public.len() == 43, "invalid exchange public key");
    let peer = URL_SAFE_NO_PAD.decode(peer_public)?;
    let peer = agreement::UnparsedPublicKey::new(&agreement::X25519, peer);
    agreement::agree_ephemeral(key, &peer, |shared| {
        let hkdf = hkdf::Hkdf::<sha2::Sha256>::new(Some(installation.as_bytes()), shared);
        let mut info = b"elixir/remote-access/device/v1/".to_vec();
        info.extend_from_slice(grant.as_bytes());
        let mut result = Zeroizing::new([0u8; 32]);
        hkdf.expand(&info, result.as_mut())
            .map_err(|_| anyhow!("failed to derive remote access key"))?;
        Ok(result)
    })
    .map_err(|_| anyhow!("invalid peer exchange key"))?
}

fn context(installation: Uuid, grant: Uuid, lane: Lane) -> Vec<u8> {
    let mut associated = b"elixir/remote-access/1/".to_vec();
    associated.extend_from_slice(installation.as_bytes());
    associated.extend_from_slice(grant.as_bytes());
    associated.push(lane.tag());
    associated
}

pub fn pairing_transcript(
    installation: Uuid,
    grant: Uuid,
    device_exchange_key: &str,
    home_exchange_key: &str,
) -> Vec<u8> {
    let mut result = b"elixir/remote-access/pair/v1/".to_vec();
    result.extend_from_slice(installation.as_bytes());
    result.extend_from_slice(grant.as_bytes());
    result.extend_from_slice(device_exchange_key.as_bytes());
    result.push(0);
    result.extend_from_slice(home_exchange_key.as_bytes());
    result
}

pub fn seal_request(
    key: &[u8; 32],
    installation: Uuid,
    grant: Uuid,
    lane: Lane,
    request: &RelayRequest,
) -> Result<String> {
    let message = Zeroizing::new(serde_json::to_vec(request)?);
    ensure!(
        message.len() <= MAX_REQUEST_BYTES,
        "relay request too large"
    );
    let encoded = seal(key, &context(installation, grant, lane), &message)?;
    Ok(URL_SAFE_NO_PAD.encode(encoded))
}

pub fn open_request(
    key: &[u8; 32],
    installation: Uuid,
    grant: Uuid,
    lane: Lane,
    ciphertext: &str,
) -> Result<RelayRequest> {
    ensure!(
        ciphertext.len() <= (MAX_REQUEST_BYTES + ENVELOPE_OVERHEAD).div_ceil(3) * 4,
        "relay request too large"
    );
    let ciphertext = URL_SAFE_NO_PAD.decode(ciphertext)?;
    let message = open(key, &context(installation, grant, lane), &ciphertext)?;
    ensure!(
        message.len() <= MAX_REQUEST_BYTES,
        "relay request too large"
    );
    Ok(serde_json::from_slice(&message)?)
}

pub struct ResponseFrames {
    key: Zeroizing<[u8; 32]>,
    associated: Vec<u8>,
    sequence: u64,
}

impl ResponseFrames {
    pub fn new(
        key: Zeroizing<[u8; 32]>,
        installation: Uuid,
        grant: Uuid,
        lane: Lane,
        request: Uuid,
    ) -> Self {
        let mut associated = context(installation, grant, lane);
        associated.extend_from_slice(b"/response/");
        associated.extend_from_slice(request.as_bytes());
        Self {
            key,
            associated,
            sequence: 0,
        }
    }

    /// A complete length-prefixed frame. The first frame carries the response head,
    /// subsequent frames carry body fragments, and an empty final frame closes it.
    pub fn seal_frame(&mut self, plaintext: &[u8]) -> Result<Vec<u8>> {
        ensure!(plaintext.len() <= MAX_FRAME_BYTES, "relay frame too large");
        let mut associated = self.associated.clone();
        associated.extend_from_slice(&self.sequence.to_be_bytes());
        let sealed = seal(&self.key, &associated, plaintext)?;
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("frame limit exceeded")?;
        let mut frame = Vec::with_capacity(4 + sealed.len());
        frame.extend_from_slice(&(sealed.len() as u32).to_be_bytes());
        frame.extend(sealed);
        Ok(frame)
    }

    /// Pass one complete frame including its length prefix. An empty opened frame
    /// is the authenticated end marker, so a torn connection cannot look complete.
    pub fn open_frame(&mut self, frame: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let length: [u8; 4] = frame
            .get(..4)
            .context("incomplete relay frame header")?
            .try_into()?;
        let length = u32::from_be_bytes(length) as usize;
        ensure!(
            (ENVELOPE_OVERHEAD..=MAX_FRAME_BYTES + ENVELOPE_OVERHEAD).contains(&length)
                && frame.len() == length + 4,
            "invalid relay frame length"
        );
        let mut associated = self.associated.clone();
        associated.extend_from_slice(&self.sequence.to_be_bytes());
        let plaintext = open(&self.key, &associated, &frame[4..])?;
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("frame limit exceeded")?;
        Ok(plaintext)
    }
}

fn seal(key: &[u8; 32], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    use rand::RngCore;
    let cipher = Aes256Gcm::new(key.into());
    let mut nonce = [0; 12];
    rand::rngs::OsRng.fill_bytes(&mut nonce);
    let mut ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| anyhow!("sealing relay message failed"))?;
    let mut envelope = Vec::with_capacity(nonce.len() + ciphertext.len());
    envelope.extend_from_slice(&nonce);
    envelope.append(&mut ciphertext);
    Ok(envelope)
}

fn open(key: &[u8; 32], aad: &[u8], ciphertext: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    ensure!(
        ciphertext.len() >= ENVELOPE_OVERHEAD,
        "truncated relay message"
    );
    let cipher = Aes256Gcm::new(key.into());
    let plaintext = cipher
        .decrypt(
            Nonce::from_slice(&ciphertext[..12]),
            Payload {
                msg: &ciphertext[12..],
                aad,
            },
        )
        .map_err(|_| anyhow!("relay message authentication failed"))?;
    Ok(Zeroizing::new(plaintext))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paired_keys_and_frames_bind_both_directions_to_the_request() -> Result<()> {
        let installation = Uuid::new_v4();
        let grant = Uuid::new_v4();
        let (home, home_public) = create_exchange()?;
        let (device, device_public) = create_exchange()?;
        let home_key = exchange_key(home, &device_public, installation, grant)?;
        let device_key = exchange_key(device, &home_public, installation, grant)?;
        assert_eq!(home_key.as_ref(), device_key.as_ref());
        let request = RelayRequest {
            id: Uuid::new_v4(),
            issued_at: 20,
            method: "GET".into(),
            path: "/api/v1/library/browse".into(),
            headers: vec![],
            body: String::new(),
        };
        let sealed = seal_request(&device_key, installation, grant, Lane::Paid, &request)?;
        assert!(open_request(&home_key, installation, grant, Lane::Control, &sealed).is_err());
        let opened = open_request(&home_key, installation, grant, Lane::Paid, &sealed)?;
        assert_eq!(opened.id, request.id);
        let mut writer = ResponseFrames::new(home_key, installation, grant, Lane::Paid, request.id);
        let mut reader =
            ResponseFrames::new(device_key, installation, grant, Lane::Paid, request.id);
        let body = writer.seal_frame(b"segment")?;
        let end = writer.seal_frame(b"")?;
        assert!(reader.open_frame(&end).is_err());
        assert_eq!(reader.open_frame(&body)?.as_slice(), b"segment");
        assert!(reader.open_frame(&body).is_err());
        assert!(reader.open_frame(&end)?.is_empty());
        Ok(())
    }
}

pub(super) fn route_allowed(lane: Lane, method: &Method, path: &str) -> bool {
    let path: Vec<_> = path.trim_start_matches('/').split('/').collect();
    if path.iter().any(|part| matches!(*part, "" | "." | "..")) {
        return false;
    }
    if lane == Lane::Control {
        return match *method {
            Method::GET => matches!(
                path.as_slice(),
                ["api", "v1", "auth", "session"]
                    | ["api", "v1", "remote-access", "status" | "devices"]
                    | ["api", "v1", "remote-access", "billing", "plans"]
                    | ["api", "v1", "remote-access", "billing", "checkout", _]
            ),
            Method::POST => matches!(
                path.as_slice(),
                ["api", "v1", "auth", "login" | "refresh" | "logout"]
                    | ["api", "v1", "remote-access", "checks"]
                    | [
                        "api",
                        "v1",
                        "remote-access",
                        "billing",
                        "checkout" | "portal" | "consent"
                    ]
            ),
            Method::DELETE => matches!(
                path.as_slice(),
                ["api", "v1", "remote-access", "devices", _]
            ),
            _ => false,
        };
    }
    match *method {
        Method::GET | Method::HEAD => matches!(
            path.as_slice(),
            ["api", "v1", "auth", "session"]
                | ["api", "v1", "profiles"]
                | ["api", "v1", "libraries"]
                | ["api", "v1", "libraries", _, "folder-roots"]
                | ["api", "v1", "library", "items" | "browse" | "folders"]
                | ["api", "v1", "library", "items" | "seasons" | "episodes", _]
                | ["api", "v1", "library", "series", _, "seasons"]
                | ["api", "v1", "library", "seasons", _, "episodes"]
                | ["api", "v1", "artwork", _]
                | ["api", "v1", "library", "metadata-artwork", _]
                | ["api", "v1", "items", _, _, "segments" | "watch-state"]
                | ["api", "v1", "profile", "playback" | "playback-interactions"]
                | ["api", "v1", "sessions", _]
                | ["api", "v1", "sessions", _, "resume" | "poll"]
                | ["api", "v1", "sessions", _, "subtitle-tracks"]
                | ["stream", "direct", _]
                | ["stream", "subtitle", _, _]
                | ["sessions", _, _]
        ),
        Method::POST => matches!(
            path.as_slice(),
            ["api", "v1", "auth", "logout"]
                | ["api", "v1", "profiles", _, "select"]
                | ["api", "v1", "play"]
                | ["api", "v1", "sessions", _, "subtitles", "select"]
                | [
                    "api",
                    "v1",
                    "items",
                    _,
                    _,
                    "watch-state",
                    "watched" | "unwatched" | "reset"
                ]
                | [
                    "api",
                    "v1",
                    "sessions",
                    _,
                    "progress" | "heartbeat" | "end" | "seek"
                ]
        ),
        _ => false,
    }
}
