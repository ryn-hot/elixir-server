use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};

use reqwest::Client;
use uuid::Uuid;

use crate::{
    http::handlers::control::{RegisterServerRequest, register_server},
    metrics::WAN_EVENTS,
    network::registry::ensure_server_instance,
    state::AppState,
};

/// Starts the server's own registration, at once and every 15 minutes, whatever
/// `network.wan_enabled` says: the server keeps its own row fresh. Only the
/// steps that ask the router and look up the public address hang on the setting
/// (see [`attempt_wan_registration`]).
pub fn start_wan_tasks(state: AppState) {
    // Initial attempt
    let init_state = state.clone();
    tokio::spawn(async move {
        if let Err(err) = attempt_wan_registration(&init_state).await {
            WAN_EVENTS.with_label_values(&["register", "error"]).inc();
            tracing::warn!("WAN setup failed: {err}");
        } else {
            WAN_EVENTS.with_label_values(&["register", "ok"]).inc();
            tracing::info!("WAN initial registration ok");
        }
    });

    // Periodic refresh
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(15 * 60));
        loop {
            interval.tick().await;
            if let Err(err) = attempt_wan_registration(&state).await {
                WAN_EVENTS.with_label_values(&["refresh", "error"]).inc();
                tracing::warn!("WAN refresh failed: {err}");
            } else {
                WAN_EVENTS.with_label_values(&["refresh", "ok"]).inc();
                tracing::info!("WAN refresh ok");
            }
        }
    });
}

/// Writes this server's own row: its name, its home-network address and, only
/// when `network.wan_enabled` is on, the outside address the router or a public
/// lookup gives. With the setting off it asks no router and looks up nothing,
/// and the row gets no outside address (one stored earlier is cleared).
pub async fn attempt_wan_registration(state: &AppState) -> anyhow::Result<()> {
    let port = state.settings.server.port;

    // The one place the setting decides: off, no router is asked and no public address looked up.
    let wan_endpoint = if state.settings.network.wan_enabled {
        outside_endpoint(port).await
    } else {
        None
    };

    // Choose a LAN address to advertise.
    let host = best_lan_ipv4().unwrap_or_else(|| {
        if state.settings.server.host == "0.0.0.0" {
            "127.0.0.1".to_string()
        } else {
            state.settings.server.host.clone()
        }
    });
    let lan_addresses = vec![format!("{}:{}", host, port)];

    // Grab any user to own this server instance; best-effort.
    let user_id_raw: Option<String> = sqlx::query_scalar("SELECT id FROM users LIMIT 1")
        .fetch_optional(&state.db_pool)
        .await?;
    let Some(user_id_raw) = user_id_raw else {
        tracing::info!("WAN: no users present yet; skipping auto-register");
        return Ok(());
    };
    let user_id = Uuid::parse_str(&user_id_raw)?;

    let server_id = ensure_server_instance(&state.db_pool, &state.settings, user_id).await?;

    // The same code the registration route runs, called directly: no request to this server.
    let request = RegisterServerRequest {
        server_id: Some(server_id.to_string()),
        device_name: state.settings.network.mdns_name.clone(),
        lan_addresses: lan_addresses.clone(),
        wan_direct_endpoint: wan_endpoint.clone(),
        overlay_endpoint: None,
    };
    register_server(&state.db_pool, user_id, request)
        .await
        .map_err(|error| anyhow::anyhow!("register failed: {error:?}"))?;

    tracing::info!(
        lan = ?lan_addresses,
        wan = ?wan_endpoint,
        server_id = %server_id,
        "WAN auto-registration complete"
    );

    Ok(())
}

/// Asks the router (UPnP, then NAT-PMP) to open the port and say the outside
/// address, falling back to a public lookup. Called only with the setting on.
async fn outside_endpoint(port: u16) -> Option<String> {
    // Try UPnP/NAT-PMP to open a port and learn external IP; fall back to HTTP public IP.
    let upnp_ip = try_upnp_map(port).await.unwrap_or_else(|e| {
        WAN_EVENTS.with_label_values(&["upnp", "error"]).inc();
        tracing::warn!("WAN: UPnP mapping failed: {e}");
        None
    });
    if upnp_ip.is_some() {
        WAN_EVENTS.with_label_values(&["upnp", "ok"]).inc();
    }

    let natpmp_ip = try_natpmp_map(port).await.unwrap_or_else(|e| {
        WAN_EVENTS.with_label_values(&["natpmp", "error"]).inc();
        tracing::warn!("WAN: NAT-PMP mapping failed: {e}");
        None
    });
    if natpmp_ip.is_some() {
        WAN_EVENTS.with_label_values(&["natpmp", "ok"]).inc();
    }

    let public_ip = upnp_ip
        .or(natpmp_ip)
        .or(fetch_public_ip().await.unwrap_or_else(|e| {
            WAN_EVENTS.with_label_values(&["public_ip", "error"]).inc();
            tracing::warn!("WAN: public IP fetch failed: {e}");
            None
        }));

    let wan_endpoint = public_ip.map(|ip| format!("{ip}:{port}"));
    if wan_endpoint.is_none() {
        tracing::info!("WAN: no public IP discovered; registering without wan_direct_endpoint");
    }
    wan_endpoint
}

async fn try_upnp_map(port: u16) -> anyhow::Result<Option<String>> {
    tokio::task::spawn_blocking(move || {
        let Ok(gateway) = igd::search_gateway(Default::default()) else {
            return Ok(None);
        };

        // Select the source address for this gateway without sending a packet.
        let route = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
        route.connect(gateway.addr)?;
        let SocketAddr::V4(local_addr) = route.local_addr()? else {
            anyhow::bail!("UPnP gateway route did not select an IPv4 address");
        };
        let local_ip = *local_addr.ip();
        if local_ip.is_loopback() || local_ip.is_unspecified() {
            anyhow::bail!("UPnP gateway route selected an unusable source address {local_ip}");
        }

        gateway.add_port(
            igd::PortMappingProtocol::TCP,
            port,
            SocketAddrV4::new(local_ip, port),
            3600,
            "elixir-media",
        )?;
        // Some gateways don't support external IP lookup.
        Ok(gateway.get_external_ip().ok().map(|ip| ip.to_string()))
    })
    .await?
}

async fn try_natpmp_map(port: u16) -> anyhow::Result<Option<String>> {
    let handle = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<String>> {
        let mut client = natpmp::Natpmp::new()?;
        client.send_public_address_request()?;
        std::thread::sleep(std::time::Duration::from_millis(300));
        let resp = client.read_response_or_retry()?;
        let public_ip = match resp {
            natpmp::Response::Gateway(gw) => gw.public_address().to_string(),
            _ => return Ok(None),
        };
        client.send_port_mapping_request(natpmp::Protocol::TCP, port, port, 3600)?;
        let _ = client.read_response_or_retry();
        Ok(Some(public_ip))
    });

    match handle.await {
        Ok(res) => Ok(res.unwrap_or(None)),
        Err(_) => Ok(None),
    }
}

async fn fetch_public_ip() -> anyhow::Result<Option<String>> {
    let client = Client::new();
    let endpoints = vec![
        "https://api.ipify.org",
        "https://ifconfig.me/ip",
        "https://checkip.amazonaws.com",
    ];

    for url in endpoints {
        let resp = client.get(url).send().await;
        match resp {
            Ok(r) => {
                if !r.status().is_success() {
                    continue;
                }
                let text = r.text().await.unwrap_or_default();
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Ok(Some(trimmed.to_string()));
                }
            }
            Err(_) => continue,
        }
    }
    Ok(None)
}

fn best_lan_ipv4() -> Option<String> {
    let addrs = local_ip_address::list_afinet_netifas().ok()?;
    for (_iface, ip) in addrs {
        if let std::net::IpAddr::V4(v4) = ip {
            let octets = v4.octets();
            let first = octets[0];
            let second = octets[1];
            if first == 10
                || (first == 172 && (16..=31).contains(&second))
                || (first == 192 && second == 168)
            {
                return Some(v4.to_string());
            }
        }
    }
    None
}
