//! Whether the credentials of a run come of an SSO login, which the person
//! renews with `aws sso login` (ARCHITECTURE.md § Connecting, and why it fails).

use aws_config::profile::ProfileSet;

use super::Access;
use crate::credential_process::credential_profiles;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SsoLogin {
    Yes {
        /// The profile to log in with, where `aws sso login` by itself would
        /// take another.
        profile: Option<String>,
    },
    No,
    /// `~/.aws` can't be read.
    Unknown,
}

impl SsoLogin {
    /// The one decider: of the profile in use and those that it takes its
    /// credentials from, the first that signs in by SSO. `profiles` are those
    /// of `access`.
    pub(super) fn of(access: &Access, profiles: Option<&ProfileSet>) -> Self {
        let Some(profiles) = profiles else {
            return SsoLogin::Unknown;
        };
        let by_sso = credential_profiles(profiles).find(|profile| {
            let has = |key| profile.get(key).is_some();
            has("sso_session") || has("sso_start_url")
        });
        let Some(name) = by_sso.map(|profile| profile.name()) else {
            return SsoLogin::No;
        };
        // One that a role takes its keys from is never what the CLI has by
        // itself.
        let by_itself = access.profile().is_none() && name == profiles.selected_profile();
        SsoLogin::Yes {
            profile: (!by_itself).then(|| name.to_owned()),
        }
    }
}
