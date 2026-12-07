use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use rand_core::{OsRng, RngCore};
use sha2::Sha256;

use super::AuthService;

const PREFIX: &str = "elx_invite_v1_";
const HASH_DOMAIN: &[u8] = b"elixir.auth.home-invite.v1";

impl AuthService {
    pub(crate) fn new_invite_code(&self) -> anyhow::Result<(String, String)> {
        let mut entropy = [0_u8; 24];
        OsRng.fill_bytes(&mut entropy);
        let code = format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(entropy));
        let hash = self
            .invite_code_hash(&code)
            .ok_or_else(|| anyhow::anyhow!("invite signing key is unavailable"))?;
        Ok((code, hash))
    }

    pub(crate) fn invite_code_hash(&self, code: &str) -> Option<String> {
        let code = code.trim();
        let encoded = code.strip_prefix(PREFIX)?;
        if encoded.len() != 32
            || !encoded
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return None;
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.reset_code_key).ok()?;
        mac.update(HASH_DOMAIN);
        mac.update(code.as_bytes());
        Some(URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))
    }
}
