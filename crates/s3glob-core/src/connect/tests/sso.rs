//! Whose login `aws sso login` renews.

use super::super::sso::SsoLogin;
use super::region::set_of;
use super::*;

const PROFILES: &str = "[profile start]\nsso_start_url = https://sso.invalid\n\
    [profile session]\nsso_session = s\n[sso-session s]\nsso_region = us-east-1\n\
    [profile role]\nrole_arn = r\nsource_profile = link\n\
    [profile link]\nrole_arn = r\nsource_profile = session\n\
    [profile keys]\naws_access_key_id = K\naws_secret_access_key = s\n\
    [profile role-of-keys]\nrole_arn = r\nsource_profile = keys\n\
    [profile loop-a]\nsource_profile = loop-b\n[profile loop-b]\nsource_profile = loop-a\n\
    [profile lost]\nrole_arn = r\nsource_profile = nowhere\n";

/// By the profile in use, and by those that its credentials come from.
#[tokio::test]
async fn the_profile_that_signs_in_by_sso_is_found() {
    let yes = |profile: Option<&str>| SsoLogin::Yes {
        profile: profile.map(str::to_owned),
    };
    for (in_use, usual, picked) in [
        ("start", yes(None), yes(Some("start"))),
        ("session", yes(None), yes(Some("session"))),
        // `aws sso login` takes no source for the role's profile.
        ("role", yes(Some("session")), yes(Some("session"))),
        ("keys", SsoLogin::No, SsoLogin::No),
        ("role-of-keys", SsoLogin::No, SsoLogin::No),
        ("loop-a", SsoLogin::No, SsoLogin::No),
        ("lost", SsoLogin::No, SsoLogin::No),
        ("nowhere", SsoLogin::No, SsoLogin::No),
    ] {
        let profiles = set_of(PROFILES, Some(in_use)).await;
        let access = Access::Profile(in_use.to_owned());
        check!(
            SsoLogin::of(&Access::Usual, Some(&profiles)) == usual,
            "{in_use}"
        );
        check!(SsoLogin::of(&access, Some(&profiles)) == picked, "{in_use}");
        check!(SsoLogin::of(&access, None) == SsoLogin::Unknown);
    }
}
