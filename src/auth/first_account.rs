//! The first account's set-up code (`auth.signup = first_account`). The
//! server makes it at its start while it has no account, keeps it in memory
//! only, and prints it once to the terminal it was started from. Whoever
//! makes the first account must type it; once an account exists, sign-up is
//! closed.
use std::sync::{Mutex, MutexGuard};

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use sqlx::AnyPool;

use super::{
    AuthService,
    one_time_code::{OneTimeCode, constant_time_eq},
};
use crate::config::SignupMode;

const SETUP_CODE_DOMAIN: &[u8] = b"elixir.auth.first-account-setup-code.v1";

/// Only a fingerprint of the code is kept, in memory, never on disk.
#[derive(Default)]
pub(crate) struct SetupCodeSlot(Mutex<Option<[u8; 32]>>);

impl SetupCodeSlot {
    fn lock(&self) -> MutexGuard<'_, Option<[u8; 32]>> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn setup_code_fingerprint(code: &OneTimeCode) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update((SETUP_CODE_DOMAIN.len() as u64).to_be_bytes());
    digest.update(SETUP_CODE_DOMAIN);
    digest.update((code.normalized().len() as u64).to_be_bytes());
    digest.update(code.normalized().as_bytes());
    digest.finalize().into()
}

impl AuthService {
    /// Keeps the code (only its fingerprint) for the router's sign-up.
    pub fn install_setup_code(&self, code: &OneTimeCode) {
        *self.setup_code.lock() = Some(setup_code_fingerprint(code));
    }

    pub fn clear_setup_code(&self) {
        *self.setup_code.lock() = None;
    }

    pub fn setup_code_pending(&self) -> bool {
        self.setup_code.lock().is_some()
    }

    /// The code as a person typed it, compared in constant time on its
    /// fingerprint. False when no code is kept.
    pub(crate) fn setup_code_matches(&self, typed: &str) -> bool {
        let Some(code) = OneTimeCode::parse(typed) else {
            return false;
        };
        let presented = setup_code_fingerprint(&code);
        match self.setup_code.lock().as_ref() {
            Some(kept) => constant_time_eq(kept, &presented),
            None => false,
        }
    }
}

/// Makes and keeps the set-up code when the server has no account and
/// sign-up is `first_account`. The caller prints it.
pub async fn prepare_first_account_setup_code(
    pool: &AnyPool,
    auth: &AuthService,
    mode: SignupMode,
) -> Result<Option<OneTimeCode>> {
    if mode != SignupMode::FirstAccount {
        auth.clear_setup_code();
        return Ok(None);
    }
    if any_account_exists(pool)
        .await
        .context("checking whether the server has an account")?
    {
        auth.clear_setup_code();
        return Ok(None);
    }
    let code = OneTimeCode::generate();
    auth.install_setup_code(&code);
    Ok(Some(code))
}

/// The one line printed at the start, with println and never the logger.
pub fn setup_code_announcement(code: &OneTimeCode) -> String {
    format!(
        "Set-up code for the first account on this server: {}. Type it in the app to make the first account. It works until that account exists.",
        code.display()
    )
}

pub(crate) async fn any_account_exists(pool: &AnyPool) -> Result<bool, sqlx::Error> {
    let account: Option<String> = sqlx::query_scalar("SELECT id FROM users LIMIT 1")
        .fetch_optional(pool)
        .await?;
    Ok(account.is_some())
}
