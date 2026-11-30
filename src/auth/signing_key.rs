//! The key that signs sign-ins (`auth.access_token_secret`). A key set in
//! the configuration wins. With none set, the server reads its own random key
//! from a file beside its other key file, `secrets.key`, and makes that file
//! at its first start. No run mode signs with a text written in the source,
//! and the text earlier versions used when no key was set is refused.
//!
//! The server's start calls [`resolve_signing_key`], which makes the key file
//! when there is none. The `password-reset` command calls
//! [`read_existing_signing_key`], which takes the same key the same way but
//! never makes one: run from elsewhere, or before the server's first start, it
//! stops instead of signing with a key the server does not have.
use std::{
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose};
use rand_core::{OsRng, RngCore};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::config::Settings;

pub const SIGNING_KEY_FILENAME: &str = "auth-signing.key";
const SIGNING_KEY_BYTES: usize = 32;

/// SHA-256 of the text earlier versions signed with when no key was set.
/// That text can be read in the source by anyone, so a server that still
/// names it is refused rather than trusted.
const RETIRED_BUILT_IN_KEY_SHA256: &str =
    "bc7363819126cf7acf8592a5c7da849c0c7e2c6358434d3e97e14abe9a05e35d";

pub(crate) const RETIRED_BUILT_IN_KEY_REFUSAL: &str = "auth.access_token_secret is set to the old built-in text, which anyone can read in the source. Remove that setting so the server makes its own key, or set a new random value of at least 32 characters.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SigningKeySource {
    /// `auth.access_token_secret` was set in the configuration.
    Configured,
    /// The key file was there and was read.
    ReadFromFile,
    /// There was no key file; a new random key was made and kept.
    MadeNewFile,
}

pub fn signing_key_path(storage_root: &str) -> PathBuf {
    Path::new(storage_root).join(SIGNING_KEY_FILENAME)
}

/// Settles `settings.auth.access_token_secret` before the sign-in service is
/// made. Never logs the key.
pub fn resolve_signing_key(settings: &mut Settings) -> Result<SigningKeySource> {
    ensure_not_retired_built_in_key(&settings.auth.access_token_secret)?;
    if !settings.auth.access_token_secret.is_empty() {
        return Ok(SigningKeySource::Configured);
    }
    let path = signing_key_path(&settings.extensions.storage_root);
    let (key, source) = load_or_create_signing_key(&path)?;
    settings.auth.access_token_secret = key.as_str().to_string();
    Ok(source)
}

/// For the `password-reset` command: the key set in the configuration, or the
/// key file that exists. Reads and never makes: without either it refuses with
/// plain words that say where it looked. Never logs the key.
pub fn read_existing_signing_key(settings: &mut Settings) -> Result<SigningKeySource> {
    ensure_not_retired_built_in_key(&settings.auth.access_token_secret)?;
    if !settings.auth.access_token_secret.is_empty() {
        return Ok(SigningKeySource::Configured);
    }
    let path = signing_key_path(&settings.extensions.storage_root);
    let Some(key) = read_signing_key(&path)? else {
        bail!(
            "No signing key was found at {}. Start the server once, or run this command from the server's folder with the server's settings.",
            path.display()
        );
    };
    settings.auth.access_token_secret = key.as_str().to_string();
    Ok(SigningKeySource::ReadFromFile)
}

pub(crate) fn is_retired_built_in_key(secret: &str) -> bool {
    let digest = Sha256::digest(secret.trim().as_bytes());
    let hex = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    hex == RETIRED_BUILT_IN_KEY_SHA256
}

pub(crate) fn ensure_not_retired_built_in_key(secret: &str) -> Result<()> {
    if is_retired_built_in_key(secret) {
        bail!(RETIRED_BUILT_IN_KEY_REFUSAL);
    }
    Ok(())
}

fn load_or_create_signing_key(path: &Path) -> Result<(Zeroizing<String>, SigningKeySource)> {
    if let Some(key) = read_signing_key(path)? {
        return Ok((key, SigningKeySource::ReadFromFile));
    }
    let directory = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    fs::create_dir_all(directory).context("making the folder for the signing key file")?;

    let mut bytes = Zeroizing::new([0u8; SIGNING_KEY_BYTES]);
    OsRng.fill_bytes(bytes.as_mut());
    let key = Zeroizing::new(general_purpose::STANDARD.encode(bytes.as_ref()));

    // Written whole to a file only its owner can read, then put in place in
    // one step that never replaces a key file another start made meanwhile.
    let mut file = tempfile::Builder::new()
        .prefix(".auth-signing.key.")
        .tempfile_in(directory)
        .context("making the signing key file")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(file.path(), fs::Permissions::from_mode(0o600))
            .context("setting the signing key file's permissions")?;
    }
    file.write_all(format!("{}\n", key.as_str()).as_bytes())
        .context("writing the signing key file")?;
    file.as_file()
        .sync_all()
        .context("writing the signing key file")?;
    match file.persist_noclobber(path) {
        Ok(_) => Ok((key, SigningKeySource::MadeNewFile)),
        Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
            let key = read_signing_key(path)?.context("reading the signing key file")?;
            Ok((key, SigningKeySource::ReadFromFile))
        }
        Err(error) => Err(error.error).context("writing the signing key file"),
    }
}

fn read_signing_key(path: &Path) -> Result<Option<Zeroizing<String>>> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => Zeroizing::new(raw),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("reading the signing key file"),
    };
    let key = raw.trim();
    let well_formed = general_purpose::STANDARD
        .decode(key)
        .map(|decoded| Zeroizing::new(decoded).len() == SIGNING_KEY_BYTES)
        .unwrap_or(false);
    if !well_formed {
        bail!(
            "the signing key file {} is damaged. Remove it and start the server again: a new key is made, and everyone signs in again.",
            path.display()
        );
    }
    Ok(Some(Zeroizing::new(key.to_string())))
}

/// Unit tests sign with a random key made once per test run, never with a
/// text from the source.
#[cfg(test)]
pub(crate) fn test_signing_key() -> String {
    static KEY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        let mut bytes = [0u8; SIGNING_KEY_BYTES];
        OsRng.fill_bytes(&mut bytes);
        general_purpose::STANDARD.encode(bytes)
    })
    .clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        auth::AuthService,
        config::{AuthConfig, RunEnvironment},
    };
    use tempfile::tempdir;
    use uuid::Uuid;

    fn settings_in(root: &Path) -> Settings {
        let mut settings = Settings::default();
        settings.extensions.storage_root = root.join("extensions").display().to_string();
        settings.auth.access_token_secret = String::new();
        settings
    }

    #[test]
    fn signing_key_first_start_makes_an_owner_only_file_and_the_next_start_reads_it()
    -> Result<()> {
        let directory = tempdir()?;
        let mut first = settings_in(directory.path());
        assert_eq!(
            resolve_signing_key(&mut first)?,
            SigningKeySource::MadeNewFile
        );
        let path = signing_key_path(&first.extensions.storage_root);
        assert!(path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        }
        assert!(first.auth.access_token_secret.len() >= 32);
        assert_eq!(
            fs::read_to_string(&path)?.trim(),
            first.auth.access_token_secret
        );
        let folder_entries = fs::read_dir(path.parent().unwrap())?.count();
        assert_eq!(folder_entries, 1, "no stray file is left beside the key");

        let mut second = settings_in(directory.path());
        assert_eq!(
            resolve_signing_key(&mut second)?,
            SigningKeySource::ReadFromFile
        );
        assert_eq!(
            second.auth.access_token_secret,
            first.auth.access_token_secret
        );
        let (signed, _) = AuthService::new(first.auth.clone())?
            .sign_access_token(Uuid::new_v4(), Uuid::new_v4())?;
        assert!(
            AuthService::new(second.auth.clone())?
                .verify_access_token(&signed)
                .is_ok(),
            "a sign-in made before a restart is still taken after it"
        );

        let other_directory = tempdir()?;
        let mut other = settings_in(other_directory.path());
        resolve_signing_key(&mut other)?;
        assert_ne!(other.auth.access_token_secret, first.auth.access_token_secret);
        Ok(())
    }

    #[test]
    fn signing_key_set_in_the_configuration_wins_and_makes_no_file() -> Result<()> {
        let directory = tempdir()?;
        let configured_key = "configured-signing-key-for-this-test-0123456789";
        let mut settings = settings_in(directory.path());
        settings.auth.access_token_secret = configured_key.to_string();
        assert_eq!(
            resolve_signing_key(&mut settings)?,
            SigningKeySource::Configured
        );
        assert_eq!(settings.auth.access_token_secret, configured_key);
        let path = signing_key_path(&settings.extensions.storage_root);
        assert!(!path.exists());

        let mut file_start = settings_in(directory.path());
        assert_eq!(
            resolve_signing_key(&mut file_start)?,
            SigningKeySource::MadeNewFile
        );
        let mut configured_again = settings_in(directory.path());
        configured_again.auth.access_token_secret = configured_key.to_string();
        assert_eq!(
            resolve_signing_key(&mut configured_again)?,
            SigningKeySource::Configured
        );
        assert_eq!(configured_again.auth.access_token_secret, configured_key);
        Ok(())
    }

    #[test]
    fn signing_key_old_built_in_text_is_refused_in_every_run_mode() -> Result<()> {
        let retired = ["dev", "change", "me", "access", "secret"].join("-");
        let directory = tempdir()?;
        let mut settings = settings_in(directory.path());
        settings.auth.access_token_secret = retired.clone();
        let error = resolve_signing_key(&mut settings).unwrap_err();
        assert!(error.to_string().contains("old built-in text"), "{error}");
        assert!(!error.to_string().contains(&retired));
        assert!(!signing_key_path(&settings.extensions.storage_root).exists());

        let development = AuthConfig {
            access_token_secret: retired.clone(),
            ..AuthConfig::default()
        };
        assert!(development.validate(&RunEnvironment::Development).is_err());
        assert!(AuthService::new(development).is_err());
        let production = AuthConfig {
            access_token_secret: retired.clone(),
            refresh_token_secret: Some("r".repeat(32)),
            csrf_secret: Some("c".repeat(32)),
            ..AuthConfig::default()
        };
        let error = production
            .validate(&RunEnvironment::Production)
            .unwrap_err();
        assert!(error.to_string().contains("old built-in text"), "{error}");
        assert!(!is_retired_built_in_key(
            &AuthConfig::default().access_token_secret
        ));
        Ok(())
    }

    #[test]
    fn signing_key_missing_or_damaged_is_refused() -> Result<()> {
        let unresolved = AuthConfig {
            access_token_secret: String::new(),
            ..AuthConfig::default()
        };
        assert!(AuthService::new(unresolved).is_err());

        let directory = tempdir()?;
        let mut settings = settings_in(directory.path());
        let path = signing_key_path(&settings.extensions.storage_root);
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(&path, "not a key\n")?;
        let error = resolve_signing_key(&mut settings).unwrap_err();
        assert!(error.to_string().contains("damaged"), "{error}");
        assert_eq!(fs::read_to_string(&path)?, "not a key\n");
        Ok(())
    }
}
