use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{OnceLock, RwLock},
};

use anyhow::{Context, Result, ensure};
use reqwest::Url;
use serde::Deserialize;

use crate::config::Settings;

pub mod billing;
pub mod diagnostics;
pub mod hosted;
pub mod identity;
pub mod media_bridge;
pub mod payments;
pub mod public_probe;
pub mod route_policy;
pub mod viewer;
pub mod wire;

pub mod connector;
pub(crate) mod home;
pub(crate) mod origin;
#[cfg(test)]
mod roundtrip_tests;

use diagnostics::{
    CandidateProbe, CandidateSource, DirectDiagnostic, DirectReason, DirectStatus,
    EndpointCandidate, PROBE_FRESHNESS_SECONDS, evaluate_direct,
};
use identity::InstallationIdentity;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RemoteAccessConfig {
    pub enabled: bool,
    pub service_url: Option<String>,
    pub enrollment_token_file: Option<PathBuf>,
    pub max_bitrate_bps: i64,
}

impl Default for RemoteAccessConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            service_url: None,
            enrollment_token_file: None,
            max_bitrate_bps: 4_000_000,
        }
    }
}

impl RemoteAccessConfig {
    pub fn validate(&self) -> Result<()> {
        if self.enabled {
            self.service_origin()?;
            ensure!(
                self.max_bitrate_bps > 0,
                "remote access bitrate limit must be positive"
            );
        }
        Ok(())
    }

    pub fn service_origin(&self) -> Result<Url> {
        let url = Url::parse(
            self.service_url
                .as_deref()
                .context("remote_access.service_url is required")?,
        )?;
        ensure!(
            url.scheme() == "https"
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path() == "/",
            "remote_access.service_url must be an HTTPS origin"
        );
        Ok(url)
    }
}

pub struct RemoteAccess {
    pub(crate) config: RemoteAccessConfig,
    storage: PathBuf,
    identity: OnceLock<InstallationIdentity>,
    automatic: RwLock<Option<AutomaticDiscovery>>,
    configured: Vec<EndpointCandidate>,
    invalid_configured_origin: bool,
    probes: RwLock<Vec<CandidateProbe>>,
    automatic_wan_enabled: bool,
}

struct AutomaticDiscovery {
    candidates: Vec<EndpointCandidate>,
    checked_at: i64,
    complete: bool,
}

impl RemoteAccess {
    pub fn new(settings: &Settings) -> Self {
        let manual = settings.playback.remote_reverse_proxy_endpoint.as_deref();
        let candidate = manual
            .and_then(|url| EndpointCandidate::new(CandidateSource::ConfiguredHttps, url).ok());
        Self {
            config: settings.remote_access.clone(),
            storage: Path::new(&settings.extensions.storage_root).join("remote-access"),
            identity: OnceLock::new(),
            automatic: RwLock::new(None),
            invalid_configured_origin: manual.is_some() && candidate.is_none(),
            configured: candidate.into_iter().collect(),
            probes: RwLock::new(Vec::new()),
            automatic_wan_enabled: settings.network.wan_enabled,
        }
    }

    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    pub(crate) fn identity(&self) -> Result<&InstallationIdentity> {
        ensure!(self.enabled(), "remote access is disabled");
        if let Some(identity) = self.identity.get() {
            return Ok(identity);
        }
        let identity = InstallationIdentity::load_or_create(&self.storage)?;
        Ok(self.identity.get_or_init(|| identity))
    }

    pub fn replace_automatic_candidates(&self, candidates: Vec<EndpointCandidate>, complete: bool) {
        if !self.enabled() {
            return;
        }
        let mut previous = self.automatic.write().unwrap_or_else(|e| e.into_inner());
        let checked_at = chrono::Utc::now().timestamp();
        if let Some(previous) = previous.as_mut()
            && previous.candidates == candidates
        {
            previous.checked_at = checked_at;
            previous.complete = complete;
            return;
        }
        *previous = Some(AutomaticDiscovery {
            candidates,
            checked_at,
            complete,
        });
        self.probes
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub(crate) fn candidates(&self) -> (Vec<EndpointCandidate>, bool) {
        let (candidates, checked_at) = self.candidate_snapshot(chrono::Utc::now().timestamp());
        (
            candidates,
            !self.automatic_wan_enabled || checked_at.is_some(),
        )
    }

    fn candidate_snapshot(&self, now: i64) -> (Vec<EndpointCandidate>, Option<i64>) {
        let automatic = self.automatic.read().unwrap_or_else(|e| e.into_inner());
        let mut candidates = self.configured.clone();
        let observed = automatic.as_ref().filter(|snapshot| {
            snapshot.checked_at <= now && now - snapshot.checked_at <= PROBE_FRESHNESS_SECONDS
        });
        if let Some(snapshot) = observed {
            candidates.extend_from_slice(&snapshot.candidates);
        }
        let mut unique = HashSet::new();
        candidates.retain(|candidate| unique.insert(candidate.url.clone()));
        (
            candidates,
            observed
                .filter(|snapshot| snapshot.complete)
                .map(|snapshot| snapshot.checked_at),
        )
    }

    pub(crate) fn status(&self) -> DirectDiagnostic {
        let now = chrono::Utc::now().timestamp();
        let (candidates, checked_at) = self.candidate_snapshot(now);
        let mut result = evaluate_direct(
            self.enabled()
                && (self.automatic_wan_enabled
                    || !self.configured.is_empty()
                    || self.invalid_configured_origin),
            !self.automatic_wan_enabled || checked_at.is_some(),
            &candidates,
            &self.probes.read().unwrap_or_else(|e| e.into_inner()),
            now,
        );
        if result.reason == DirectReason::NoEligibleCandidate {
            result.checked_at = checked_at;
        }
        if self.invalid_configured_origin
            && !matches!(
                result.status,
                DirectStatus::Disabled | DirectStatus::Verified
            )
        {
            result.status = DirectStatus::Unverified;
            result.reason = DirectReason::SecureTransportRequired;
        }
        result
    }

    pub(crate) fn record_probes(
        &self,
        checked: &[EndpointCandidate],
        observations: Vec<CandidateProbe>,
    ) {
        if self.candidates().0 != checked {
            return;
        }
        let mut probes = self.probes.write().unwrap_or_else(|e| e.into_inner());
        probes.extend(
            observations
                .into_iter()
                .filter(|probe| checked.iter().any(|item| item.url == probe.endpoint)),
        );
        let drop = probes.len().saturating_sub(128);
        probes.drain(..drop);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_candidates_is_confirmed_only_while_discovery_evidence_is_fresh() {
        let mut settings = Settings::default();
        settings.network.wan_enabled = true;
        settings.remote_access.enabled = true;
        let remote = RemoteAccess::new(&settings);
        let now = chrono::Utc::now().timestamp();
        assert!(!remote.status().confirms_unavailable(now));
        remote.replace_automatic_candidates(Vec::new(), false);
        assert_eq!(remote.status().status, DirectStatus::Unverified);
        assert!(!remote.status().confirms_unavailable(now));
        *remote.automatic.write().unwrap() = Some(AutomaticDiscovery {
            candidates: Vec::new(),
            checked_at: now - 30,
            complete: true,
        });
        assert_eq!(remote.status().checked_at, Some(now - 30));
        assert!(remote.status().confirms_unavailable(now));
        remote
            .automatic
            .write()
            .unwrap()
            .as_mut()
            .unwrap()
            .checked_at = now - PROBE_FRESHNESS_SECONDS - 10;
        assert_eq!(remote.status().status, DirectStatus::Unverified);
        assert!(!remote.status().confirms_unavailable(now));
    }
}
