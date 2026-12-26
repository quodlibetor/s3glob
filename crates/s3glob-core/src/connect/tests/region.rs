//! Which region is asked first, and that no request is made for one that can't
//! be a region.

use aws_config::profile::load as load_set;
use aws_config::profile::region::ProfileFileRegionProvider;
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_types::os_shim_internal::Fs;

use super::super::region::{UsableRegion, found_region};
use super::*;

const VALUES: [Option<&str>; 4] = [None, Some(""), Some(" "), Some(" set ")];

/// Over every combination of what may say one, for each sign-in.
#[test]
fn the_first_that_says_a_region_is_found() {
    let sign_ins = [
        (Access::Usual, "used"),
        (Access::Unsigned, "used"),
        (Access::Profile("picked".to_owned()), "picked"),
    ];
    for (access, in_use) in &sign_ins {
        for variable in VALUES {
            for default in VALUES {
                for of_profile in [None, Some("of-profile")] {
                    let env: Vec<_> = [("AWS_REGION", variable), ("AWS_DEFAULT_REGION", default)]
                        .into_iter()
                        .filter_map(|(name, value)| Some((name, value?)))
                        .collect();
                    let variables = Variables::of(&Env::from_slice(&env));
                    // The other profile's is never taken.
                    let others: Vec<_> = ["used", "picked"]
                        .map(|name| {
                            (
                                name,
                                if name == *in_use {
                                    of_profile
                                } else {
                                    Some("no")
                                },
                            )
                        })
                        .to_vec();
                    let profiles = Profiles::for_test("used", &others);
                    let found = found_region(access, &variables, Some(&profiles));
                    let set = |value: Option<&str>| value == Some(" set ");
                    let expected = if set(variable) {
                        ("set", RegionFrom::AwsRegion)
                    } else if set(default) {
                        ("set", RegionFrom::AwsDefaultRegion)
                    } else if let Some(region) = of_profile {
                        (region, RegionFrom::Profile((*in_use).to_owned()))
                    } else {
                        ("us-east-1", RegionFrom::Plain)
                    };
                    let case = format!("{access:?} {env:?} {of_profile:?}");
                    check!((&*found.name, found.from) == expected, "{case}");
                }
            }
        }
    }
    let nothing = Variables::default();
    let found = found_region(&Access::Usual, &nothing, None);
    check!(found.from == RegionFrom::Plain);
}

pub(super) async fn set_of(config: &str, in_use: Option<&str>) -> aws_config::profile::ProfileSet {
    let env = Env::from_slice(&[("HOME", "/home")]);
    let fs = Fs::from_slice(&[("/home/.aws/config", config)]);
    let in_use = in_use.map(|name| name.to_owned().into());
    load_set(&fs, &env, &EnvConfigFiles::default(), in_use)
        .await
        .unwrap()
}

/// A chain, two loops, and sources that aren't there.
const CHAINS: &str = "[default]\nregion = of-default\n\
    [profile own]\nregion = its-own\nsource_profile = default\n\
    [profile chain]\nsource_profile = link\n[profile link]\nsource_profile = own\n\
    [profile bare]\noutput = json\n\
    [profile to-bare]\nsource_profile = bare\n\
    [profile itself]\nsource_profile = itself\n\
    [profile loop-a]\nsource_profile = loop-b\n[profile loop-b]\nsource_profile = loop-a\n\
    [profile lost]\nsource_profile = nowhere\n";

#[tokio::test]
async fn a_profiles_region_is_what_the_sdk_finds() {
    let profiles = Profiles::of(&set_of(CHAINS, None).await);
    let region_of = |profiles: &Profiles, name: &str| {
        let access = Access::Profile(name.to_owned());
        let found = found_region(&access, &Variables::default(), Some(profiles));
        (found.from != RegionFrom::Plain).then_some(found.name)
    };
    let names = profiles.names();
    check!(names.len() == 10);
    let mut with_one = 0;
    for name in names {
        let files = EnvConfigFiles::builder()
            .with_contents(EnvConfigFileKind::Config, CHAINS)
            .build();
        let sdks = ProfileFileRegionProvider::builder()
            .profile_files(files)
            .profile_name(&name)
            .build();
        let sdks = aws_config::meta::region::ProvideRegion::region(&sdks).await;
        let ours = region_of(&profiles, &name);
        check!(ours == sdks.map(|region| region.to_string()), "{name}");
        with_one += usize::from(ours.is_some());
    }
    check!(with_one == 4);
    // Who has the line is who is named.
    let access = Access::Profile("chain".to_owned());
    let found = found_region(&access, &Variables::default(), Some(&profiles));
    check!(found.from == RegionFrom::Profile("own".to_owned()));

    // The SDK takes a blank one for a region.
    let blank = "[profile a]\nregion =\nsource_profile = b\n[profile b]\nregion = of-b\n\
        [profile c]\nregion =\n";
    let profiles = Profiles::of(&set_of(blank, None).await);
    check!(region_of(&profiles, "a").as_deref() == Some("of-b"));
    check!(region_of(&profiles, "c") == None);
}

const ROLE: &str = "[profile base]\naws_access_key_id = BASE\naws_secret_access_key = s\n\
    [profile role]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = base\n";

/// The start screen's side of a region that can't be one, whatever says it. With
/// the bucket in the path the SDK would take it, and the role's STS is asked
/// before S3 is: the server is both.
#[tokio::test]
async fn no_source_of_a_bad_region_gets_a_request() {
    let store = Store::new(opens).await;
    let url = store.url();
    let bad = "a.b";
    let of_profile = ROLE.replace("source_profile", "region = a.b\nsource_profile");
    let case = Case {
        access: "=role",
        bucket_in: "path",
        ..Case::of("b")
    };
    let row = Case {
        ran_in: bad,
        ..Case { ..case }
    };
    for (config, env, case, says) in [
        (ROLE, Some(("AWS_REGION", bad)), &case, "AWS_REGION says it"),
        (
            ROLE,
            Some(("AWS_DEFAULT_REGION", bad)),
            &case,
            "AWS_DEFAULT_REGION says it",
        ),
        (&of_profile, None, &case, "~/.aws says it for “role”"),
        (ROLE, None, &row, "The search that was picked says it"),
    ] {
        let env: Vec<_> = [("AWS_ENDPOINT_URL", &*url)]
            .into_iter()
            .chain(env)
            .collect();
        let home = Home::new(config, &env);
        let said = store.while_it(home.attempt(case, "0")).await;
        check!(said.starts_with("BadRegion {"), "{said}");
        check!(said.contains("“a.b” is not a region"), "{said}");
        check!(said.contains(says), "{said}");
        check!(store.heard().is_empty(), "{said}");
    }
    // The server is asked by the role when nothing is wrong.
    let home = Home::new(ROLE, &[("AWS_ENDPOINT_URL", &url)]);
    store.while_it(home.attempt(&case, "0")).await;
    check!(store.heard()[0].contains("/us-east-1/sts/aws4_request"));
}

/// AWS's Chinese partition has no FIPS endpoints, whoever asks for them.
#[tokio::test]
async fn a_region_with_no_fips_endpoint_is_named() {
    let store = Store::new(opens).await;
    let url = store.url();
    let config = "[profile fips]\naws_access_key_id = K\naws_secret_access_key = s\n\
        use_fips_endpoint = true\n";
    let region = ("AWS_REGION", "cn-north-1");
    let of_env = ("AWS_USE_FIPS_ENDPOINT", "true");
    for (env, access) in [
        (vec![region, of_env], "usual"),
        (vec![region, ("AWS_PROFILE", "fips")], "usual"),
        (vec![region], "=fips"),
    ] {
        let env: Vec<_> = KEYS.into_iter().chain(env).collect();
        let home = Home::new(config, &env);
        for endpoint in ["-", &url] {
            let case = Case {
                access,
                endpoint,
                ..Case::of("b")
            };
            let said = store.while_it(home.attempt(&case, "0")).await;
            check!(said.contains("why: NoFips"), "{said}");
            check!(said.contains("cn-north-1 has none"), "{said}");
        }
    }
    check!(store.heard().is_empty());
}

/// One that can't be a region counts as none named.
#[tokio::test]
async fn a_region_that_an_answer_names_is_judged() {
    let store = Store::new(|request| match request.starts_with("HEAD") {
        true => (301, "x-amz-bucket-region: a.b\r\n", String::new()),
        false => opens(request),
    })
    .await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let home = Home::new("", &env);
    let said = store.while_it(home.attempt(&Case::of("b"), "0")).await;
    check!(said == "opened");
    let heard = store.heard();
    check!(heard.len() == 2);
    check!(regions(&heard) == ["us-east-1", "us-east-1"]);
}

/// Which region each of `heard` was signed for.
fn regions(heard: &[String]) -> Vec<String> {
    let region = |head: &String| {
        let (_, credential) = head.split_once("Credential=")?;
        Some(credential.split('/').nth(2)?.to_owned())
    };
    heard.iter().filter_map(region).collect()
}

/// A `~/.aws` whose profiles, the default one and `work`, are in these regions.
fn profiles_in(default: &str, work: &str) -> String {
    let keys = "aws_access_key_id = K\naws_secret_access_key = s\n";
    format!("[default]\n{keys}region = {default}\n[profile work]\n{keys}region = {work}\n")
}

/// A row that ran in the region found at its pick is asked for there, though
/// `~/.aws` says another by the time it is opened, until the person has changed
/// what would find it.
#[tokio::test]
async fn a_row_runs_where_it_ran() {
    let store = Store::new(refuses_by_name).await;
    let url = store.url();
    let home = Home::new("", &[("AWS_ENDPOINT_URL", &url)]);
    std::fs::write(home.path("then"), profiles_in("then-1", "then-1")).unwrap();
    let line = super::options::line_at(&url, "a/*", r#""usual""#).replace("garage", "ran-1");
    std::fs::write(home.path("log"), line + "\n").unwrap();
    for (steps, asked) in [
        ("edit 0, enter", &["ran-1"][..]),
        // A refusal doesn't end it.
        ("edit 0, enter, enter", &["ran-1", "ran-1"]),
        ("edit 0, home, type x, backspace, enter", &["ran-1"]),
        // What is found has changed, so that the row's region is in the field.
        ("click 0, click 0", &["ran-1", "ran-1"]),
        ("edit 0, sign-in, enter", &["then-1"]),
        (
            "edit 0, options, region, type x, backspace, enter",
            &["then-1"],
        ),
        ("edit 0, home, type x, enter", &["then-1"]),
    ] {
        std::fs::write(home.path(".aws/config"), profiles_in("ran-1", "ran-1")).unwrap();
        let (pick, rest) = steps.split_once(", ").unwrap();
        let steps = format!("{pick}, profiles, {rest}");
        let said = store.while_it(home.screen("", &steps)).await;
        // Each attempt is a `HEAD` and a listing.
        let heard = store.heard();
        let heads: Vec<_> = heard.iter().step_by(2).cloned().collect();
        let first = usize::from(pick.starts_with("click"));
        check!(
            regions(&heads)[first..] == asked[first..],
            "{steps}: {said}"
        );
    }
    // Nor does the way back from the bucket end it, where `~/.aws` is read again.
    std::fs::write(home.path(".aws/config"), profiles_in("ran-1", "ran-1")).unwrap();
    let opens = std::fs::read_to_string(home.path("log")).unwrap();
    std::fs::write(home.path("log"), opens.replace("AccessDenied", "Listable")).unwrap();
    let steps = "edit 0, profiles, enter, back, enter";
    let said = store.while_it(home.screen("", steps)).await;
    check!(said.starts_with("opened"), "{said}");
    let heard = regions(&store.heard());
    check!(heard.iter().all(|region| region == "ran-1"), "{heard:?}");
}

/// The dim words before Open, for each that finds a region and each sign-in.
#[tokio::test]
async fn the_region_that_is_shown_is_asked() {
    let store = Store::new(refuses_by_name).await;
    let url = store.url();
    let config = profiles_in("default-1", "work-1");
    let mut seen = Vec::new();
    for env in [
        None,
        Some(("AWS_REGION", "first-1")),
        Some(("AWS_DEFAULT_REGION", "second-1")),
        Some(("AWS_PROFILE", "work")),
    ] {
        let env: Vec<_> = [("AWS_ENDPOINT_URL", &*url)]
            .into_iter()
            .chain(env)
            .collect();
        let home = Home::new(&config, &env);
        for steps in [
            "type AccessDenied, enter",
            "type AccessDenied, sign-in, enter",
        ] {
            store.while_it(home.screen("", steps)).await;
            let shown = std::fs::read_to_string(home.path("shown")).unwrap();
            let asked = regions(&store.heard());
            // The last choice of the control is to sign nothing.
            if asked.is_empty() {
                continue;
            }
            check!(
                asked.iter().all(|region| *region == shown),
                "{env:?} {steps}"
            );
            seen.push(shown);
        }
    }
    for region in ["default-1", "work-1", "first-1", "second-1"] {
        check!(seen.iter().any(|shown| shown == region), "{region}");
    }
}

/// The settings alone say none, which is no region for a line of the log.
#[tokio::test]
async fn a_line_has_the_region_that_was_found() {
    let store = Store::new(super::options::lists_two).await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.extend([("AWS_ENDPOINT_URL", &*url), ("AWS_REGION", "found-1")]);
    let home = Home::new("", &env);
    let said = store.while_it(home.screen("", "type b/a*, enter")).await;
    check!(said.starts_with("opened"));
    let log = std::fs::read_to_string(home.path("log")).unwrap();
    check!(log.contains(r#""region":"found-1""#), "{log}");
}

#[test]
fn a_usable_region_is_one_label() {
    let usable = |name, fips| UsableRegion::of(name, fips).is_some();
    check!(usable("garage", false) && usable("us-gov-west-1", true));
    check!(!usable("a.b", false) && !usable("", false));
    check!(usable("cn-north-1", false) && !usable("cn-north-1", true));
}
