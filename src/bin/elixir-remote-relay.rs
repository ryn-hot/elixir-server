//! Standalone hosted relay. TLS and public listening belong to the operator's HTTPS ingress.
use std::{
    env, fs,
    net::{IpAddr, SocketAddr},
    path::Path,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use elixir_server::remote_access::hosted::{Hosted, HostedConfig};
use sqlx::{AnyPool, any::AnyPoolOptions};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let bind = setting("ELIXIR_RELAY_BIND", "127.0.0.1:49321")?
        .parse::<SocketAddr>()
        .context("invalid relay bind address")?;
    ensure!(
        bind.ip().is_loopback(),
        "run the relay behind an HTTPS ingress on a loopback listener"
    );
    let trusted_proxy_ip = env::var("ELIXIR_RELAY_TRUSTED_PROXY_IP")
        .ok()
        .map(|address| address.parse::<IpAddr>())
        .transpose()
        .context("invalid trusted relay proxy address")?;
    ensure!(
        trusted_proxy_ip.is_none_or(|ip| ip.is_loopback()),
        "the relay can trust only a loopback HTTPS ingress"
    );
    let database = env::var("ELIXIR_RELAY_DATABASE_URL")
        .context("configure a separate hosted relay database")?;
    let token_path = env::var_os("ELIXIR_RELAY_PROVISIONING_KEY_FILE")
        .context("configure the relay provisioning key file")?;
    let provisioning_key = fs::read_to_string(Path::new(&token_path))
        .map_err(|_| anyhow!("cannot read the configured provisioning key file"))?
        .trim()
        .to_owned();

    sqlx::any::install_default_drivers();
    let pool = AnyPoolOptions::new()
        .max_connections(8)
        .connect(&database)
        .await
        .map_err(|_| anyhow!("cannot connect to the configured hosted relay database"))?;
    require_durable_storage(&pool, &database).await?;
    let relay = Hosted::initialize(
        pool,
        HostedConfig {
            provisioning_key,
            paid_enabled: setting("ELIXIR_RELAY_PAID_ENABLED", "false")?
                .parse()
                .context("paid relay setting must be true or false")?,
            max_active: setting("ELIXIR_RELAY_MAX_ACTIVE", "128")?
                .parse()
                .context("invalid relay concurrency")?,
            max_active_per_home: setting("ELIXIR_RELAY_PER_HOME", "6")?
                .parse()
                .context("invalid per-installation relay concurrency")?,
            relay_bitrate_bps: setting("ELIXIR_RELAY_BITRATE_BPS", "12000000")?
                .parse()
                .context("invalid relay bitrate")?,
            trusted_proxy_ip,
        },
    )
    .await?
    .with_environment_payments()
    .await?;
    let relay = match env::var("ELIXIR_RELAY_PROBE_REFERENCE") {
        Ok(reference) => relay.with_probe_reference(&reference)?,
        Err(env::VarError::NotPresent) => relay,
        Err(_) => return Err(anyhow!("invalid relay probe reference")),
    };
    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .context("cannot bind the relay loopback listener")?;
    tracing::info!(%bind, "hosted relay listening for its HTTPS ingress");
    let graceful = relay.clone();
    let stop = CancellationToken::new();
    let usage_task = {
        let relay = relay.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            'worker: loop {
                let mut drained = 0;
                for _ in 0..32 {
                    let result = tokio::select! {
                        _ = stop.cancelled() => break 'worker,
                        result = relay.flush_usage() => result,
                    };
                    match result {
                        Ok(0) => break,
                        Ok(receipts) => drained += receipts,
                        Err(error) => {
                            tracing::warn!(%error, "relay usage settlement will retry");
                            break;
                        }
                    }
                }
                if drained > 0 {
                    tracing::info!(receipts = drained, "relay usage settled");
                }
                let delay = if drained > 0 { 1 } else { 30 };
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(delay)) => {}
                }
            }
        })
    };
    let result = axum::serve(
        listener,
        relay
            .router()
            .into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown().await;
        graceful.shutdown();
    })
    .await;
    stop.cancel();
    let _ = usage_task.await;
    result.context("hosted relay stopped")
}

async fn require_durable_storage(pool: &AnyPool, database_url: &str) -> Result<()> {
    if database_url.starts_with("sqlite:") {
        // Named in-memory databases do not necessarily contain ":memory:" in
        // the URL. Check what SQLite actually opened before starting billing.
        let databases = sqlx::query_as::<_, (i64, String, String)>("PRAGMA database_list")
            .fetch_all(pool)
            .await
            .map_err(|_| anyhow!("cannot verify the hosted relay database file"))?;
        ensure!(
            databases
                .iter()
                .any(|(_, name, file)| name == "main" && !file.is_empty()),
            "the hosted relay requires a persistent SQLite database file"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn both_sqlite_memory_url_forms_are_rejected() -> Result<()> {
        sqlx::any::install_default_drivers();
        for database in [
            "sqlite::memory:",
            "sqlite://isolated_relay_storage_probe?mode=memory",
        ] {
            let pool = AnyPoolOptions::new()
                .max_connections(1)
                .connect(database)
                .await?;
            assert!(require_durable_storage(&pool, database).await.is_err());
            pool.close().await;
        }
        let scratch = tempfile::tempdir()?;
        let path = scratch.path().join("relay.sqlite");
        let database = format!("sqlite://{}?mode=rwc", path.display());
        let pool = AnyPoolOptions::new()
            .max_connections(1)
            .connect(&database)
            .await?;
        require_durable_storage(&pool, &database).await?;
        pool.close().await;
        assert!(path.is_file());
        Ok(())
    }
}

fn setting(name: &str, default: &str) -> Result<String> {
    match env::var(name) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Ok(default.to_owned()),
        Err(_) => Err(anyhow!("invalid relay setting {name}")),
    }
}

async fn shutdown() {
    #[cfg(unix)]
    if let Ok(mut signal) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = signal.recv() => {},
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
