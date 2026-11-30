//! Local command for the person who runs the server: makes a password reset
//! code for one account and prints it here. Never starts a server, a worker
//! or a provider, and opens no network.
use anyhow::{Context, Result, bail, ensure};
use elixir_server::{
    auth::{
        AuthService, password_reset::issue_password_reset_code,
        signing_key::read_existing_signing_key,
    },
    config::Settings,
    marketplace::preferences::local_setup::connect_existing,
};
use std::{ffi::OsString, time::Duration};
use tokio::time::timeout;

const USAGE: &str = "usage: password-reset --email EMAIL\n\
Makes a password reset code for the account with that email and prints it here.\n\
Run it on the server's computer, from the folder you start the server from and\n\
with the same settings, so that it uses the server's database and signing key.\n\
It only reads the signing key and never makes one. No signing key found?\n\
Start the server once, or run this command from the server's folder with the\n\
server's settings.\n\
The code works once, for 15 minutes. Making a new code ends the earlier ones.";

fn arguments(values: impl Iterator<Item = OsString>) -> Result<Option<String>> {
    let mut values = values.peekable();
    let mut email = None;
    while let Some(flag) = values.next() {
        if flag == "--help" || flag == "-h" {
            ensure!(
                email.is_none() && values.peek().is_none(),
                "--help must be used alone"
            );
            return Ok(None);
        }
        ensure!(flag == "--email", "unknown argument\n{USAGE}");
        let value = values.next().context("--email needs an email")?;
        let value = value
            .into_string()
            .map_err(|_| anyhow::anyhow!("--email needs an email"))?;
        ensure!(!value.trim().is_empty(), "--email needs an email");
        ensure!(email.is_none(), "give --email once");
        email = Some(value.trim().to_string());
    }
    email.map(Some).context(format!("--email is needed\n{USAGE}"))
}

/// The same `.env` the server reads at its start (`src/main.rs`), so that a
/// key set there is the key this command uses too.
fn load_env() {
    if let Ok(cwd) = std::env::current_dir() {
        for dir in cwd.ancestors() {
            let candidate = dir.join(".env");
            if candidate.is_file() {
                let _ = dotenvy::from_path(&candidate);
                break;
            }
        }
    }
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        // Only the outer message: never a database address or a key.
        eprintln!("No reset code was made: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let Some(email) = arguments(std::env::args_os().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    load_env();
    let mut settings = Settings::load().context("the server's settings could not be read")?;
    let database = timeout(
        Duration::from_secs(10),
        connect_existing(&settings.database.url),
    )
    .await
    .context("the server's database did not answer in time")?
    .context("the server's database could not be opened")?;
    let issued = async {
        // Read only, never made; its refusal says where it looked, in plain words.
        read_existing_signing_key(&mut settings)?;
        let auth = AuthService::new(settings.auth.clone())
            .context("the server's signing key could not be used")?;
        timeout(
            Duration::from_secs(10),
            issue_password_reset_code(&database.pool, &auth, &email),
        )
        .await
        .context("the server's database did not answer in time")?
        .context("the code could not be kept in the server's database")
    }
    .await;
    let _ = timeout(Duration::from_secs(5), database.pool.close()).await;
    let Some(issued) = issued? else {
        bail!("no account uses the email {email}");
    };
    println!(
        "Password reset code for {email}: {}",
        issued.code.display()
    );
    println!(
        "Give it only to that person. They type it in the app with a new password. It works once, for 15 minutes."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(values: &[&str]) -> Result<Option<String>> {
        arguments(values.iter().map(OsString::from))
    }

    #[test]
    fn password_reset_command_takes_one_email_or_help_alone() -> Result<()> {
        assert_eq!(parse(&["--help"])?, None);
        assert_eq!(
            parse(&["--email", " person@example.test "])?,
            Some("person@example.test".to_string())
        );
        for invalid in [
            vec![],
            vec!["--email"],
            vec!["--email", "  "],
            vec!["--email", "a@example.test", "--email", "b@example.test"],
            vec!["--help", "--email", "a@example.test"],
            vec!["--user", "a@example.test"],
        ] {
            assert!(parse(&invalid).is_err(), "{invalid:?}");
        }
        Ok(())
    }
}
