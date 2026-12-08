//! Checks a claimed origin from the hosted service's network. A candidate can
//! only be dialed at the public source IP of the authenticated installation.

use std::{
    error::Error,
    io::ErrorKind,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use chrono::Utc;
use uuid::Uuid;

use super::{
    diagnostics::{
        CandidateProbe, EndpointCandidate, ProbeOutcome, is_public_probe_ip, parse_public_origin,
        validate_resolved_addresses,
    },
    identity::{InstallationPublic, SignedEndpointClaim, SignedProbeResponse},
};

pub async fn check_claim(
    public: &InstallationPublic,
    claim: Option<&SignedEndpointClaim>,
    observed_ip: Option<IpAddr>,
    healthy_reference: bool,
) -> Vec<CandidateProbe> {
    let Some(claim) = claim.filter(|claim| {
        public
            .verify_endpoint_claim(claim, Utc::now().timestamp())
            .is_ok()
    }) else {
        return Vec::new();
    };
    let observed_ip = observed_ip
        .map(|ip| ip.to_canonical())
        .filter(|ip| is_public_probe_ip(*ip));
    futures_util::future::join_all(claim.payload.candidates.iter().map(|candidate| async move {
        let outcome = match observed_ip {
            Some(observed_ip) => {
                check_candidate(public, candidate, observed_ip, healthy_reference).await
            }
            None => ProbeOutcome::ProbeUnavailable,
        };
        CandidateProbe {
            endpoint: candidate.url.clone(),
            checked_at: Utc::now().timestamp(),
            outcome,
        }
    }))
    .await
}

/// The reference is an operator-configured outside HTTPS origin. Checking it
/// establishes observer egress before a silent drop is treated as evidence.
pub async fn reference_healthy(origin: &reqwest::Url) -> bool {
    if origin.scheme() != "https" || parse_public_origin(origin.as_str()).is_err() {
        return false;
    }
    let Some(port) = origin.port_or_known_default() else {
        return false;
    };
    let mut builder = reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(3));
    if let Some(domain) = origin.domain() {
        let resolved = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::net::lookup_host((domain, port)),
        )
        .await;
        let Ok(Ok(resolved)) = resolved else {
            return false;
        };
        let addresses: Vec<_> = resolved.take(33).map(|addr| addr.ip()).collect();
        if validate_resolved_addresses(&addresses).is_err() {
            return false;
        }
        builder = builder.resolve(domain, SocketAddr::new(addresses[0], port));
    }
    let Ok(client) = builder.build() else {
        return false;
    };
    let mut check = origin.clone();
    check.set_path("/health");
    client
        .get(check)
        .send()
        .await
        .is_ok_and(|response| response.status().is_success())
}

async fn check_candidate(
    identity: &InstallationPublic,
    candidate: &EndpointCandidate,
    observed_ip: IpAddr,
    healthy_reference: bool,
) -> ProbeOutcome {
    let Ok(mut url) = parse_public_origin(&candidate.url) else {
        return ProbeOutcome::ProbeUnavailable;
    };
    let Some(port) = url.port_or_known_default() else {
        return ProbeOutcome::ProbeUnavailable;
    };
    let mut client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5));
    if let Some(domain) = url.domain() {
        let resolved = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::net::lookup_host((domain, port)),
        )
        .await;
        let Ok(Ok(resolved)) = resolved else {
            return ProbeOutcome::ProbeUnavailable;
        };
        let addresses: Vec<_> = resolved.map(|addr| addr.ip()).take(33).collect();
        if validate_resolved_addresses(&addresses).is_err() || !addresses.contains(&observed_ip) {
            return ProbeOutcome::ProbeUnavailable;
        }
        client = client.resolve(domain, SocketAddr::new(observed_ip, port));
    } else if url
        .host_str()
        .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
        != Some(observed_ip)
    {
        return ProbeOutcome::ProbeUnavailable;
    }
    let Ok(client) = client.build() else {
        return ProbeOutcome::ProbeUnavailable;
    };

    let nonce = Uuid::new_v4().to_string();
    let secure = url.scheme() == "https";
    url.set_path("/api/v1/remote-access/probe");
    url.query_pairs_mut()
        .append_pair("endpoint", &candidate.url)
        .append_pair("nonce", &nonce);
    let response = match client.get(url).send().await {
        Ok(response) => response,
        Err(error) => {
            let mut cause: Option<&(dyn Error + 'static)> = Some(&error);
            while let Some(current) = cause {
                if current
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == ErrorKind::ConnectionRefused)
                {
                    return ProbeOutcome::Unreachable;
                }
                cause = current.source();
            }
            if healthy_reference && error.is_timeout() {
                return ProbeOutcome::Unreachable;
            }
            // A timeout alone cannot establish that the observer has a healthy outgoing path.
            return ProbeOutcome::ProbeUnavailable;
        }
    };
    if !response.status().is_success() {
        return ProbeOutcome::IdentityUnverified;
    }
    let mut response = response;
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if chunk.len() <= 4096usize.saturating_sub(body.len()) => {
                body.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            _ => return ProbeOutcome::IdentityUnverified,
        }
    }
    let Ok(proof) = serde_json::from_slice::<SignedProbeResponse>(&body) else {
        return ProbeOutcome::IdentityUnverified;
    };
    if identity
        .verify_probe_response(&proof, &candidate.url, &nonce, Utc::now().timestamp())
        .is_err()
    {
        return ProbeOutcome::IdentityUnverified;
    }
    if secure {
        ProbeOutcome::Verified
    } else {
        ProbeOutcome::SetupRequired
    }
}
