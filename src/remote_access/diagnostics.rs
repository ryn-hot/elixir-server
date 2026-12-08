//! Endpoint validation and evidence-based direct access status.
use std::net::{IpAddr, Ipv4Addr};

use anyhow::{Result, ensure};
use reqwest::Url;
use serde::{Deserialize, Serialize};

pub const MAX_CANDIDATES: usize = 16;
const MAX_ORIGIN_BYTES: usize = 512;
const MAX_DNS_ANSWERS: usize = 32;
pub(super) const PROBE_FRESHNESS_SECONDS: i64 = 15 * 60;
const FAILURE_SPACING_SECONDS: i64 = 30;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateSource {
    Upnp,
    NatPmp,
    PublicAddress,
    ConfiguredHttps,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointCandidate {
    pub source: CandidateSource,
    pub url: String,
}

impl EndpointCandidate {
    pub fn new(source: CandidateSource, url: &str) -> Result<Self> {
        let parsed = parse_public_origin(url)?;
        ensure!(
            source != CandidateSource::ConfiguredHttps || parsed.scheme() == "https",
            "configured remote endpoint must use HTTPS"
        );
        Ok(Self {
            source,
            url: parsed.origin().ascii_serialization(),
        })
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            Self::new(self.source, &self.url)? == *self,
            "remote endpoint is not canonical"
        );
        Ok(())
    }
}

/// Validate both literal addresses and named origins before resolving or probing.
/// Callers must separately validate DNS answers and pin the chosen answer in the
/// HTTP client, disable redirects and proxies, and authorize the installation.
pub fn parse_public_origin(raw: &str) -> Result<Url> {
    ensure!(
        raw.len() <= MAX_ORIGIN_BYTES
            && !raw
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
            && !raw.contains(['\\', '@'])
            && (raw.starts_with("https://") || raw.starts_with("http://")),
        "invalid remote endpoint origin"
    );
    let authority_and_path = raw.split_once("://").unwrap().1;
    let authority = authority_and_path
        .strip_suffix('/')
        .unwrap_or(authority_and_path);
    ensure!(
        !authority.is_empty() && !authority.contains('/'),
        "remote endpoint must be an HTTP origin"
    );
    let url = Url::parse(raw)?;
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.port_or_known_default().is_some_and(|port| port != 0),
        "remote endpoint must be an HTTP origin"
    );
    if let Some(domain) = url.domain() {
        validate_domain(domain)?;
    } else {
        let host = url.host_str().unwrap_or_default().trim_matches(['[', ']']);
        let address = host.parse::<IpAddr>()?;
        ensure!(
            is_public_probe_ip(address),
            "remote endpoint must use a publicly routable address"
        );
        if let IpAddr::V4(v4) = address {
            let original = authority.split(':').next().unwrap_or_default();
            ensure!(
                original.parse::<Ipv4Addr>().ok() == Some(v4),
                "remote endpoint must use dotted-decimal IPv4"
            );
        }
    }
    Ok(url)
}

fn validate_domain(domain: &str) -> Result<()> {
    let mut labels = domain.split('.').rev();
    let suffix = labels.next().unwrap_or_default();
    ensure!(
        domain.len() <= 253
            && domain.contains('.')
            && !matches!(
                suffix,
                "local" | "localhost" | "test" | "invalid" | "onion" | "example" | "internal"
            )
            && !domain.ends_with(".home.arpa")
            && domain != "home.arpa"
            && domain.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            }),
        "remote endpoint must use a public DNS name"
    );
    Ok(())
}

/// Probe policy excludes local, shared, documentation, transition and reserved addresses.
pub fn is_public_probe_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_v4(address),
        IpAddr::V6(address) => {
            let [first, second, ..] = address.segments();
            first & 0xe000 == 0x2000
                && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
                && first != 0x2002
                && !(first == 0x3fff && second & 0xf000 == 0)
        }
    }
}

fn is_public_v4(address: Ipv4Addr) -> bool {
    !matches!(
        address.octets(),
        [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 88, 99, _]
            | [192, 168, ..]
            | [198, 18 | 19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _]
    )
}

pub fn validate_resolved_addresses(addresses: &[IpAddr]) -> Result<()> {
    ensure!(
        !addresses.is_empty()
            && addresses.len() <= MAX_DNS_ANSWERS
            && addresses.iter().copied().all(is_public_probe_ip),
        "remote origin did not resolve exclusively to public addresses"
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectStatus {
    Verified,
    Unavailable,
    Unverified,
    Disabled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectReason {
    Reachable,
    RepeatedProbeFailures,
    NoEligibleCandidate,
    DiscoveryIncomplete,
    SecureTransportRequired,
    IdentityUnverified,
    ProbeUnavailable,
    StaleCheck,
    PendingChecks,
    Disabled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeOutcome {
    /// The probe authenticated its target and verified usable transport.
    Verified,
    /// A healthy outside probe could not complete the connection.
    Unreachable,
    SetupRequired,
    IdentityUnverified,
    ProbeUnavailable,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateProbe {
    pub endpoint: String,
    pub checked_at: i64,
    pub outcome: ProbeOutcome,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DirectDiagnostic {
    pub status: DirectStatus,
    pub reason: DirectReason,
    pub checked_at: Option<i64>,
    pub endpoint: Option<String>,
}

impl DirectDiagnostic {
    pub fn confirms_unavailable(&self, now: i64) -> bool {
        self.status == DirectStatus::Unavailable
            && matches!(
                self.reason,
                DirectReason::RepeatedProbeFailures | DirectReason::NoEligibleCandidate
            )
            && self.checked_at.is_some_and(|checked| {
                checked > 0 && checked <= now && now - checked <= PROBE_FRESHNESS_SECONDS
            })
    }
}

pub fn evaluate_direct(
    enabled: bool,
    discovery_complete: bool,
    candidates: &[EndpointCandidate],
    probes: &[CandidateProbe],
    now: i64,
) -> DirectDiagnostic {
    let summary = |status, reason, probe: Option<&CandidateProbe>| DirectDiagnostic {
        status,
        reason,
        checked_at: probe.map(|probe| probe.checked_at),
        endpoint: probe.map(|probe| probe.endpoint.clone()),
    };
    if !enabled {
        return summary(DirectStatus::Disabled, DirectReason::Disabled, None);
    }
    if candidates.is_empty() {
        return if discovery_complete {
            DirectDiagnostic {
                checked_at: Some(now),
                ..summary(
                    DirectStatus::Unavailable,
                    DirectReason::NoEligibleCandidate,
                    None,
                )
            }
        } else {
            summary(
                DirectStatus::Unverified,
                DirectReason::DiscoveryIncomplete,
                None,
            )
        };
    }

    // Only the latest observation of a still-current candidate can verify it.
    let latest_by_candidate: Vec<_> = candidates
        .iter()
        .map(|candidate| {
            probes
                .iter()
                .filter(|probe| probe.endpoint == candidate.url && probe.checked_at <= now)
                .max_by_key(|probe| probe.checked_at)
        })
        .collect();
    let fresh =
        |probe: &&CandidateProbe| now.saturating_sub(probe.checked_at) <= PROBE_FRESHNESS_SECONDS;
    let latest_fresh = |outcome| {
        latest_by_candidate
            .iter()
            .copied()
            .flatten()
            .filter(fresh)
            .filter(|probe| probe.outcome == outcome)
            .max_by_key(|probe| probe.checked_at)
    };
    if let Some(probe) = latest_fresh(ProbeOutcome::Verified) {
        return summary(DirectStatus::Verified, DirectReason::Reachable, Some(probe));
    }
    for (outcome, reason) in [
        (
            ProbeOutcome::SetupRequired,
            DirectReason::SecureTransportRequired,
        ),
        (
            ProbeOutcome::IdentityUnverified,
            DirectReason::IdentityUnverified,
        ),
        (
            ProbeOutcome::ProbeUnavailable,
            DirectReason::ProbeUnavailable,
        ),
    ] {
        if let Some(probe) = latest_fresh(outcome) {
            return summary(DirectStatus::Unverified, reason, Some(probe));
        }
    }
    let latest = latest_by_candidate
        .iter()
        .copied()
        .flatten()
        .max_by_key(|probe| probe.checked_at);
    if !discovery_complete {
        return summary(
            DirectStatus::Unverified,
            DirectReason::DiscoveryIncomplete,
            latest,
        );
    }

    let repeated_failures = latest_by_candidate.iter().all(|latest| {
        latest.is_some_and(|latest| {
            latest.outcome == ProbeOutcome::Unreachable
                && fresh(&latest)
                && probes
                    .iter()
                    .filter(|prior| {
                        prior.endpoint == latest.endpoint && prior.checked_at < latest.checked_at
                    })
                    .filter(fresh)
                    .max_by_key(|prior| prior.checked_at)
                    .is_some_and(|prior| {
                        prior.outcome == ProbeOutcome::Unreachable
                            && latest.checked_at.saturating_sub(prior.checked_at)
                                >= FAILURE_SPACING_SECONDS
                    })
        })
    });
    if repeated_failures {
        return summary(
            DirectStatus::Unavailable,
            DirectReason::RepeatedProbeFailures,
            latest,
        );
    }
    let stale = latest_by_candidate
        .iter()
        .copied()
        .flatten()
        .any(|probe| !fresh(&probe));
    let reason = if stale {
        DirectReason::StaleCheck
    } else {
        DirectReason::PendingChecks
    };
    summary(DirectStatus::Unverified, reason, latest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_probe_origins_and_dns_answers_are_public_and_canonical() -> Result<()> {
        let candidate = EndpointCandidate::new(
            CandidateSource::ConfiguredHttps,
            "https://Media.EXAMPLE.com:443/",
        )?;
        assert_eq!(candidate.url, "https://media.example.com");
        candidate.validate()?;
        for url in [
            "http://127.1.0.1",
            "http://001.000.000.001",
            "http://100.64.5.1",
            "http://169.254.169.254",
            "http://198.18.0.2",
            "http://192.0.2.1",
            "http://[::ffff:8.8.8.8]",
            "http://[2001:db8::1]",
            "http://[3fff::1]",
            "http://[2002:a00:1::1]",
            "http://x.home.arpa",
            "http://abc.local",
            "https://user@media.example.com",
            "https://media.example.com/private/..",
            "https:///media.example.com",
            "https://media.example.com/?secret=1",
            "https://media.example.com#x",
            "https://media.example.com:0",
        ] {
            assert!(parse_public_origin(url).is_err(), "accepted {url}");
        }
        assert!(validate_resolved_addresses(&["8.8.8.8".parse()?, "10.0.0.1".parse()?]).is_err());
        validate_resolved_addresses(&["8.8.8.8".parse()?, "2606:4700::1".parse()?])?;
        Ok(())
    }

    #[test]
    fn all_current_candidates_need_fresh_repeated_failures() -> Result<()> {
        let a = EndpointCandidate::new(CandidateSource::Upnp, "http://8.8.8.8:44301")?;
        let b = EndpointCandidate::new(CandidateSource::NatPmp, "http://8.8.8.8:44302")?;
        let candidates = vec![a.clone(), b.clone()];
        let failed = |candidate: &EndpointCandidate, checked_at| CandidateProbe {
            endpoint: candidate.url.clone(),
            checked_at,
            outcome: ProbeOutcome::Unreachable,
        };
        let mut probes = vec![failed(&a, 1000), failed(&a, 1100), failed(&b, 1000)];
        assert_eq!(
            evaluate_direct(true, true, &candidates, &probes, 1100).reason,
            DirectReason::PendingChecks
        );
        probes.push(failed(&b, 1100));
        assert_eq!(
            evaluate_direct(true, true, &candidates, &probes, 1100).status,
            DirectStatus::Unavailable
        );
        assert_eq!(
            evaluate_direct(true, true, &candidates, &probes, 3000).reason,
            DirectReason::StaleCheck
        );
        assert_eq!(
            evaluate_direct(true, false, &candidates, &probes, 1100).reason,
            DirectReason::DiscoveryIncomplete
        );
        probes.push(CandidateProbe {
            outcome: ProbeOutcome::SetupRequired,
            ..failed(&a, 1110)
        });
        assert_eq!(
            evaluate_direct(true, true, &candidates, &probes, 1110).reason,
            DirectReason::SecureTransportRequired
        );
        probes.push(CandidateProbe {
            outcome: ProbeOutcome::Verified,
            ..failed(&b, 1120)
        });
        assert_eq!(
            evaluate_direct(true, false, &candidates, &probes, 1120).status,
            DirectStatus::Verified
        );
        assert_eq!(
            evaluate_direct(true, true, &[], &[], 1120).reason,
            DirectReason::NoEligibleCandidate
        );
        Ok(())
    }
}
