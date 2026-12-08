//! Reference route policy for paired viewers. Callers supply the current
//! device's outcomes independently of the outside observer's diagnostic.

use serde::{Deserialize, Serialize};

use super::{diagnostics::DirectDiagnostic, hosted::RelayAvailability};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewerDirect {
    Pending,
    Lan,
    Wan,
    TransportFailed,
    HomeRejected,
    IdentityUnverified,
    SecureSetupRequired,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewerRelay {
    Pending,
    Verified,
    Unreachable,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackAction {
    TryDirect,
    UseLan,
    UseWan,
    CheckRelayForFree,
    UseRelay,
    RecoverHomeRejection,
    VerifyHomeIdentity,
    RepairSecureSetup,
    RetryConnection,
    AskOwnerToSetUpRelay,
    RelayAllowanceExhausted,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingsAction {
    None,
    ViewRelayPlans,
    ManageRelayAllowance,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RouteDecision {
    pub playback: PlaybackAction,
    pub owner_settings: SettingsAction,
}

/// Apply only to a new playback attempt after the configured direct routes
/// have been considered. A working stream stays on its existing route.
pub fn decide(
    direct: ViewerDirect,
    relay: ViewerRelay,
    availability: RelayAvailability,
    diagnostic: Option<&DirectDiagnostic>,
    owner_can_manage: bool,
    now: i64,
) -> RouteDecision {
    let (playback, owner_settings) = match direct {
        ViewerDirect::Pending => (PlaybackAction::TryDirect, SettingsAction::None),
        ViewerDirect::Lan => (PlaybackAction::UseLan, SettingsAction::None),
        ViewerDirect::Wan => (PlaybackAction::UseWan, SettingsAction::None),
        ViewerDirect::HomeRejected => (PlaybackAction::RecoverHomeRejection, SettingsAction::None),
        ViewerDirect::IdentityUnverified => {
            (PlaybackAction::VerifyHomeIdentity, SettingsAction::None)
        }
        ViewerDirect::SecureSetupRequired => {
            (PlaybackAction::RepairSecureSetup, SettingsAction::None)
        }
        ViewerDirect::TransportFailed => match relay {
            ViewerRelay::Pending => (PlaybackAction::CheckRelayForFree, SettingsAction::None),
            ViewerRelay::Unreachable => (PlaybackAction::RetryConnection, SettingsAction::None),
            ViewerRelay::Verified => {
                let can_offer = owner_can_manage
                    && diagnostic.is_some_and(|value| value.confirms_unavailable(now));
                match availability {
                    RelayAvailability::Ready => (PlaybackAction::UseRelay, SettingsAction::None),
                    RelayAvailability::OwnerSetupRequired | RelayAvailability::FundingRequired => (
                        PlaybackAction::AskOwnerToSetUpRelay,
                        if can_offer {
                            SettingsAction::ViewRelayPlans
                        } else {
                            SettingsAction::None
                        },
                    ),
                    RelayAvailability::AllowanceExhausted => (
                        PlaybackAction::RelayAllowanceExhausted,
                        if can_offer {
                            SettingsAction::ManageRelayAllowance
                        } else {
                            SettingsAction::None
                        },
                    ),
                    RelayAvailability::OperatorDisabled
                    | RelayAvailability::HomeOffline
                    | RelayAvailability::Unverified => {
                        (PlaybackAction::RetryConnection, SettingsAction::None)
                    }
                }
            }
        },
    };
    RouteDecision {
        playback,
        owner_settings,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_access::diagnostics::{DirectReason, DirectStatus};

    #[test]
    fn verified_direct_and_trust_or_policy_failures_never_select_paid_relay() {
        for (direct, expected) in [
            (ViewerDirect::Lan, PlaybackAction::UseLan),
            (ViewerDirect::Wan, PlaybackAction::UseWan),
            (
                ViewerDirect::HomeRejected,
                PlaybackAction::RecoverHomeRejection,
            ),
            (
                ViewerDirect::IdentityUnverified,
                PlaybackAction::VerifyHomeIdentity,
            ),
            (
                ViewerDirect::SecureSetupRequired,
                PlaybackAction::RepairSecureSetup,
            ),
        ] {
            let result = decide(
                direct,
                ViewerRelay::Verified,
                RelayAvailability::Ready,
                None,
                true,
                1000,
            );
            assert_eq!(result.playback, expected);
            assert_eq!(result.owner_settings, SettingsAction::None);
        }
    }

    #[test]
    fn a_viewer_path_failure_can_use_previously_authorized_relay_after_free_check() {
        for (relay, playback) in [
            (ViewerRelay::Pending, PlaybackAction::CheckRelayForFree),
            (ViewerRelay::Verified, PlaybackAction::UseRelay),
            (ViewerRelay::Unreachable, PlaybackAction::RetryConnection),
        ] {
            let result = decide(
                ViewerDirect::TransportFailed,
                relay,
                RelayAvailability::Ready,
                None,
                true,
                1000,
            );
            assert_eq!(result.playback, playback);
            assert_eq!(result.owner_settings, SettingsAction::None);
        }
    }

    #[test]
    fn owner_offer_requires_fresh_home_failure_and_verified_relay_for_this_device() {
        let mut diagnostic = DirectDiagnostic {
            checked_at: Some(999),
            status: DirectStatus::Unavailable,
            reason: DirectReason::NoEligibleCandidate,
            endpoint: None,
        };
        let owner_action = |diagnostic: &DirectDiagnostic, relay, owner| {
            decide(
                ViewerDirect::TransportFailed,
                relay,
                RelayAvailability::FundingRequired,
                Some(diagnostic),
                owner,
                1000,
            )
            .owner_settings
        };
        assert_eq!(
            owner_action(&diagnostic, ViewerRelay::Verified, true),
            SettingsAction::ViewRelayPlans
        );
        assert_eq!(
            owner_action(&diagnostic, ViewerRelay::Verified, false),
            SettingsAction::None
        );
        assert_eq!(
            owner_action(&diagnostic, ViewerRelay::Unreachable, true),
            SettingsAction::None
        );
        diagnostic.checked_at = Some(5);
        assert_eq!(
            owner_action(&diagnostic, ViewerRelay::Verified, true),
            SettingsAction::None
        );
    }
}
