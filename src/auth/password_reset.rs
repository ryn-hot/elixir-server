//! Password reset codes. `POST /api/v1/auth/reset/start` hands nothing back;
//! the person who runs the server makes a code with the `password-reset`
//! command on the server's computer and gives it to the account's owner, who
//! types it at `POST /api/v1/auth/reset/complete`.
//!
//! The database keeps only a fingerprint of each code, keyed with a key
//! derived for this purpose from the server's signing key, as renewal keys
//! are kept (`sessions.rs`): the database alone gives no code.
use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use sqlx::AnyPool;
use uuid::Uuid;

use super::{AuthService, one_time_code::OneTimeCode};

pub const RESET_CODE_LIFETIME_MINUTES: i64 = 15;
pub(crate) const RESET_CODE_KEY_DOMAIN: &[u8] = b"elixir.auth.password-reset-code-key.v1";
const RESET_CODE_DOMAIN: &[u8] = b"elixir.auth.password-reset-code.v1";

#[derive(Debug)]
pub struct IssuedResetCode {
    pub code: OneTimeCode,
    pub expires_at: DateTime<Utc>,
}

impl AuthService {
    /// The keyed fingerprint stored in `password_resets.token`.
    pub(crate) fn password_reset_fingerprint(&self, code: &OneTimeCode) -> Result<String> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.reset_code_key)
            .map_err(|_| anyhow::anyhow!("preparing the reset code fingerprint failed"))?;
        for part in [RESET_CODE_DOMAIN, code.normalized().as_bytes()] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part);
        }
        Ok(URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))
    }
}

/// For the operator's local command only; no route reaches it. Makes a new
/// code for the account with this email and ends that account's earlier
/// unused codes. Returns `None`, writing nothing, when no account uses the
/// email.
pub async fn issue_password_reset_code(
    pool: &AnyPool,
    auth: &AuthService,
    email: &str,
) -> Result<Option<IssuedResetCode>> {
    let email = email.trim().to_lowercase();
    if email.is_empty() {
        bail!("an email is needed");
    }
    let code = OneTimeCode::generate();
    let fingerprint = auth.password_reset_fingerprint(&code)?;
    let expires_at = Utc::now() + chrono::Duration::minutes(RESET_CODE_LIFETIME_MINUTES);

    let mut transaction = pool.begin().await.context("opening the database")?;
    let user_id: Option<String> =
        sqlx::query_scalar("SELECT id FROM users WHERE email = $1 LIMIT 1")
            .bind(&email)
            .fetch_optional(&mut *transaction)
            .await
            .context("looking up the account")?;
    let Some(user_id) = user_id else {
        return Ok(None);
    };
    sqlx::query("UPDATE password_resets SET used = TRUE WHERE user_id = $1 AND used = FALSE")
        .bind(&user_id)
        .execute(&mut *transaction)
        .await
        .context("ending the account's earlier reset codes")?;
    sqlx::query(
        "INSERT INTO password_resets (id, user_id, token, expires_at, used) VALUES ($1, $2, $3, $4, FALSE)",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&user_id)
    .bind(&fingerprint)
    .bind(expires_at.to_rfc3339())
    .execute(&mut *transaction)
    .await
    .context("keeping the reset code")?;
    transaction
        .commit()
        .await
        .context("keeping the reset code")?;
    Ok(Some(IssuedResetCode { code, expires_at }))
}
