use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket},
    time::{Duration, Instant},
};

use reqwest::Client;
use uuid::Uuid;

use crate::{
    http::handlers::control::{RegisterServerRequest, register_server},
    metrics::WAN_EVENTS,
    network::registry::ensure_server_instance,
    remote_access::diagnostics::{CandidateSource, EndpointCandidate},
    state::AppState,
};

const NAT_PMP_REPLY_BUDGET: Duration = Duration::from_secs(2);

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
    let (wan_endpoint, automatic, discovery_complete) = if state.settings.network.wan_enabled {
        outside_endpoints(port).await
    } else {
        (None, Vec::new(), false)
    };
    state
        .remote_access
        .replace_automatic_candidates(automatic, discovery_complete);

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
async fn outside_endpoints(port: u16) -> (Option<String>, Vec<EndpointCandidate>, bool) {
    let upnp = try_upnp_map(port).await.unwrap_or_else(|e| {
        WAN_EVENTS.with_label_values(&["upnp", "error"]).inc();
        tracing::warn!("WAN: UPnP mapping failed: {e}");
        None
    });
    if upnp.is_some() {
        WAN_EVENTS.with_label_values(&["upnp", "ok"]).inc();
    }

    let natpmp = try_natpmp_map(port).await.unwrap_or_else(|e| {
        WAN_EVENTS.with_label_values(&["natpmp", "error"]).inc();
        tracing::warn!("WAN: NAT-PMP mapping failed: {e}");
        None
    });
    if natpmp.is_some() {
        WAN_EVENTS.with_label_values(&["natpmp", "ok"]).inc();
    }

    // A public-IP lookup supplies a candidate for manual forwarding. It does
    // not say that this router leased a port or that outside traffic reaches it.
    let public_address = fetch_public_ip()
        .await
        .unwrap_or_else(|e| {
            WAN_EVENTS.with_label_values(&["public_ip", "error"]).inc();
            tracing::warn!("WAN: public IP fetch failed: {e}");
            None
        })
        .map(|ip| SocketAddr::new(ip, port));
    let wan_endpoint = upnp
        .map(SocketAddr::V4)
        .or(natpmp.map(SocketAddr::V4))
        .or(public_address)
        .map(|address| address.to_string());
    if wan_endpoint.is_none() {
        tracing::info!("WAN: no public IP discovered; registering without wan_direct_endpoint");
    }
    let mut candidates = Vec::<EndpointCandidate>::new();
    for (source, address) in [
        (CandidateSource::Upnp, upnp.map(SocketAddr::V4)),
        (CandidateSource::NatPmp, natpmp.map(SocketAddr::V4)),
        (CandidateSource::PublicAddress, public_address),
    ] {
        if let Some(address) = address
            && let Ok(candidate) = EndpointCandidate::new(source, &format!("http://{address}"))
            && !candidates.iter().any(|prior| prior.url == candidate.url)
        {
            candidates.push(candidate);
        }
    }
    // Discovery can be partial even when a router supplied a mapping. A
    // public lookup outage leaves existing manual forwarding unassessed.
    (wan_endpoint, candidates, public_address.is_some())
}

async fn try_upnp_map(port: u16) -> anyhow::Result<Option<SocketAddrV4>> {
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
        Ok(gateway
            .get_external_ip()
            .ok()
            .map(|ip| SocketAddrV4::new(ip, port)))
    })
    .await?
}

async fn try_natpmp_map(port: u16) -> anyhow::Result<Option<SocketAddrV4>> {
    tokio::task::spawn_blocking(move || {
        let Ok(mut client) = natpmp::Natpmp::new() else {
            return Ok(None);
        };
        client.send_public_address_request()?;
        let Some(natpmp::Response::Gateway(gateway)) = read_natpmp_reply(&mut client)? else {
            return Ok(None);
        };
        client.send_port_mapping_request(natpmp::Protocol::TCP, port, port, 3600)?;
        let reply = read_natpmp_reply(&mut client)?;
        let Some(natpmp::Response::TCP(mapping)) = reply else {
            return Ok(None);
        };
        let mapped_port = natpmp_external_port(
            port,
            mapping.private_port(),
            mapping.public_port(),
            *mapping.lifetime(),
        )?;
        Ok(Some(SocketAddrV4::new(
            *gateway.public_address(),
            mapped_port,
        )))
    })
    .await?
}

fn read_natpmp_reply(client: &mut natpmp::Natpmp) -> anyhow::Result<Option<natpmp::Response>> {
    let deadline = Instant::now() + NAT_PMP_REPLY_BUDGET;
    loop {
        match client.read_response_or_retry() {
            Ok(response) => return Ok(Some(response)),
            Err(natpmp::Error::NATPMP_TRYAGAIN) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(natpmp::Error::NATPMP_TRYAGAIN) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
    }
}

fn natpmp_external_port(
    requested: u16,
    internal: u16,
    external: u16,
    lifetime: Duration,
) -> anyhow::Result<u16> {
    anyhow::ensure!(
        internal == requested && external != 0 && !lifetime.is_zero(),
        "NAT-PMP router did not acknowledge the requested TCP lease"
    );
    Ok(external)
}

async fn fetch_public_ip() -> anyhow::Result<Option<IpAddr>> {
    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let endpoints = vec![
        "https://api.ipify.org",
        "https://ifconfig.me/ip",
        "https://checkip.amazonaws.com",
    ];

    for url in endpoints {
        let Ok(mut response) = client.get(url).send().await else {
            continue;
        };
        if response.status().is_success()
            && let Some(address) = read_public_ip(&mut response).await
        {
            return Ok(Some(address));
        }
    }
    Ok(None)
}

async fn read_public_ip(response: &mut reqwest::Response) -> Option<IpAddr> {
    const MAX_REPLY_BYTES: usize = 64;
    let mut bytes = Vec::with_capacity(MAX_REPLY_BYTES);
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > MAX_REPLY_BYTES - bytes.len() {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    std::str::from_utf8(&bytes).ok()?.trim().parse().ok()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nat_pmp_uses_the_router_assigned_port_only_with_a_matching_live_lease() -> anyhow::Result<()>
    {
        let lease = Duration::from_secs(3600);
        assert_eq!(natpmp_external_port(44301, 44301, 44401, lease)?, 44401);
        assert!(natpmp_external_port(44301, 44302, 44401, lease).is_err());
        assert!(natpmp_external_port(44301, 44301, 0, lease).is_err());
        assert!(natpmp_external_port(44301, 44301, 44401, Duration::ZERO).is_err());
        Ok(())
    }
}
