//! The account's buckets, over the real SDK. What the screen does with them is
//! `app::tests::start::buckets`'.

use assert2::check;

use super::super::buckets::MOST;
use super::*;

/// What came, on a line: how many, whether there are more, how many can't be
/// shown, and the first three.
pub(super) fn words(buckets: &Buckets) -> String {
    let more = if buckets.has_more() { "+" } else { "" };
    format!(
        "{}{more}, {} unshown: {:?}",
        buckets.names().len(),
        buckets.unshown(),
        &buckets.names()[..buckets.names().len().min(3)],
    )
}

fn page(names: impl IntoIterator<Item = String>, token: &str) -> (u16, &'static str, String) {
    let bucket = |name| format!("<Bucket><Name>{name}</Name></Bucket>");
    let buckets: String = names.into_iter().map(bucket).collect();
    let body = format!(
        "<ListAllMyBucketsResult><Buckets>{buckets}</Buckets>{token}</ListAllMyBucketsResult>"
    );
    (200, "", body)
}

fn many(count: usize) -> impl Iterator<Item = String> {
    (0..count).map(|number| format!("b{number:05}"))
}

fn named(names: &[&str], token: Option<&str>) -> (u16, &'static str, String) {
    let token = token.map(|token| format!("<ContinuationToken>{token}</ContinuationToken>"));
    page(
        names.iter().map(|name| (*name).to_owned()),
        &token.unwrap_or_default(),
    )
}

/// The endpoint's own path says how the store behaves.
fn lists(request: &str) -> (u16, &'static str, String) {
    let most = usize::from(MOST);
    let sent = request
        .split(['?', '&', ' '])
        .find_map(|part| part.strip_prefix("continuation-token="));
    match (bucket_in(request), sent) {
        ("none", _) => named(&[], None),
        ("one", _) => named(&["c", "a", "b", "a"], None),
        ("several" | "refused", None) => named(&["d", "b"], Some("t1")),
        ("several", Some("t1")) => named(&["c"], Some("t2")),
        ("several", Some("t2")) => named(&["a"], None),
        ("empty-token", None) => named(&["a"], Some("")),
        ("repeats", None) => named(&["a"], Some("t")),
        ("repeats", Some("t")) => named(&["b"], Some("t")),
        ("nothing-new", None) => named(&["a"], Some("t1")),
        ("nothing-new", Some("t1")) => named(&["a"], Some("t2")),
        ("ignores-the-number", _) => page(many(most + 1), ""),
        ("just-as-many", _) => page(many(most), ""),
        ("one-more", None) => {
            let token = "<ContinuationToken>t1</ContinuationToken>";
            page(many(most), token)
        }
        ("hostile", _) => named(
            &["a/b", "", "s3:", "ok", "s3:/x", "a b", "&#10;c", "&#9;d"],
            None,
        ),
        (code, _) => (
            403,
            "",
            error(if code == "refused" {
                "AccessDenied"
            } else {
                code
            }),
        ),
    }
}

/// A part never looks like all, and the asking ends.
#[tokio::test]
async fn the_whole_list_or_its_reason() {
    let store = Store::new(lists).await;
    let home = Home::new("", &KEYS);
    for (path, asked, says) in [
        ("none", 1, "0, 0 unshown: []"),
        ("one", 1, r#"3, 0 unshown: ["a", "b", "c"]"#),
        ("several", 3, r#"4, 0 unshown: ["a", "b", "c"]"#),
        ("empty-token", 1, r#"1, 0 unshown: ["a"]"#),
        ("repeats", 2, "Other { detail: \"the server said"),
        ("nothing-new", 2, "Other { detail: \"the server said"),
        ("ignores-the-number", 1, "10000+, 0 unshown: [\"b00000\""),
        ("just-as-many", 1, "10000, 0 unshown: [\"b00000\""),
        ("one-more", 1, "10000+, 0 unshown: [\"b00000\""),
        ("refused", 2, "MayNotList"),
        // Not one with a `/`, which would open another bucket, nor with none, nor
        // with what the box takes out of a text.
        ("hostile", 1, r#"4, 4 unshown: ["\td", "a b", "ok"]"#),
    ] {
        let endpoint = &format!("{}/{path}/", store.url());
        let case = Case {
            endpoint,
            bucket_in: "path",
            ..Case::of(THE_BUCKETS)
        };
        let said = store.while_it(home.attempt(&case, "0")).await;
        check!(said.starts_with(says), "{path}: {said}");
        let heard = store.heard();
        check!(heard.len() == asked, "{path}: {said}");
        check!(heard.iter().all(|it| it.contains("max-buckets=10000")));
    }
}

/// None is a word about a bucket, which nobody named.
#[tokio::test]
async fn each_refusal_to_list_has_its_reason() {
    let store = Store::new(lists).await;
    let config = "[profile p]\ncredential_process = exit 3\n";
    let home = Home::new(config, &KEYS);
    let dead = "http://127.0.0.1:1";
    let at = |code: &str| format!("{}/{code}/", store.url());
    for (access, endpoint, reason, says) in [
        (
            "usual",
            at("AccessDenied"),
            "MayNotList",
            "may not list the buckets",
        ),
        (
            "usual",
            at("AllAccessDisabled"),
            "MayNotList",
            "may not list",
        ),
        (
            "usual",
            at("NoSuchBucket"),
            "Other {",
            "Could not list the buckets",
        ),
        (
            "usual",
            at("SlowDown"),
            "Other {",
            "Could not list the buckets",
        ),
        ("usual", at("ExpiredToken"), "Expired", "press Ctrl-L"),
        (
            "usual",
            at("InvalidAccessKeyId"),
            "Rejected {",
            "choose others",
        ),
        (
            "usual",
            at("PermanentRedirect"),
            "WrongRegion",
            "The store is in another",
        ),
        (
            "usual",
            dead.to_owned(),
            "Unreachable {",
            "Connection refused",
        ),
        (
            "usual",
            "http://a b".to_owned(),
            "BadEndpoint(Typed)",
            "Type one like",
        ),
        // Not with other credentials.
        (
            "=nobody",
            at("one"),
            "NoCredentials { profile: Some(",
            "no profile “nobody”",
        ),
        ("=p", at("one"), "helper, HelperFailed", "Could not sign in"),
    ] {
        let case = Case {
            access,
            endpoint: &endpoint,
            bucket_in: "path",
            ..Case::of(THE_BUCKETS)
        };
        let said = store.while_it(home.attempt(&case, "0")).await;
        check!(said.starts_with(reason), "{endpoint} {access}: {said}");
        check!(said.contains(says), "{endpoint} {access}: {said}");
        let heard = store.heard();
        check!(heard.iter().all(|it| it.starts_with("GET ")), "{said}");
        check!(heard.is_empty() == !endpoint.contains(&store.url()) || access != "usual");
    }
}

/// The store in force has the buckets `mine` and `team`, and no other request
/// opens there.
fn has_two(request: &str) -> (u16, &'static str, String) {
    if request.contains("ListBuckets") {
        named(&["mine", "team"], None)
    } else {
        refuses_by_name(request)
    }
}

/// Only the store in force is asked for them, signed as the control says, and one
/// that only the log named once the person has agreed. A picked one is asked for
/// where the list was, whatever `~/.aws` says by then.
#[tokio::test]
async fn the_list_is_of_the_store_in_force() {
    let (ours, theirs) = (Store::new(has_two).await, Store::new(has_two).await);
    let mut env = KEYS.to_vec();
    let our_url = ours.url();
    env.push(("AWS_ENDPOINT_URL", &our_url));
    let config = |region: &str| {
        format!(
            "[default]\nregion = {region}\n[profile work]\naws_access_key_id = WORKKEY\n\
             aws_secret_access_key = s\nregion = {region}\n"
        )
    };
    let home = Home::new("", &env);
    std::fs::write(home.path("then"), config("then-1")).unwrap();
    let work = super::options::line_at(&theirs.url(), "work/*", r#"{"profile":"work"}"#);
    let work = work
        .replace("AccessDenied", "team")
        .replace("garage", "ran-1");
    std::fs::write(home.path("log"), work + "\n").unwrap();
    let list = |key: &str, region: &str| format!("list {key} {region}");
    let open = |key: &str, region: &str| format!("team {key} {region}");
    for (steps, by_us, by_them) in [
        ("options", vec![], vec![]),
        ("list", vec![list("ENVKEY", "ran-1")], vec![]),
        (
            "options, endpoint, type THEIRS, list",
            vec![],
            vec![list("ENVKEY", "ran-1")],
        ),
        (
            "options, endpoint, type THEIRS/p, list",
            vec![],
            vec![list("ENVKEY", "ran-1")],
        ),
        (
            "options, region, type garage, list",
            vec![list("ENVKEY", "garage")],
            vec![],
        ),
        // The row's sign-in and region, at the store that this app uses.
        ("click 0, list", vec![list("WORKKEY", "ran-1")], vec![]),
        (
            "click 0, profiles, list",
            vec![list("WORKKEY", "ran-1")],
            vec![],
        ),
        ("click 0, tab, list", vec![], vec![list("WORKKEY", "ran-1")]),
        (
            "click 0, tab, list, wait, click 1",
            vec![],
            vec![list("WORKKEY", "ran-1"), open("WORKKEY", "ran-1")],
        ),
        // Its store is not expected of the bucket that has its name.
        (
            "click 0, list, wait, click 1",
            vec![list("WORKKEY", "ran-1"), open("WORKKEY", "ran-1")],
            vec![],
        ),
        (
            "list, wait, profiles, click 1",
            vec![list("ENVKEY", "ran-1"), open("ENVKEY", "ran-1")],
            vec![],
        ),
    ] {
        std::fs::write(home.path(".aws/config"), config("ran-1")).unwrap();
        let steps = &steps.replace("THEIRS", &theirs.url());
        let said = theirs.while_it(ours.while_it(home.screen("", steps))).await;
        check!(asked_of(&ours) == by_us, "{steps}: {said}");
        check!(asked_of(&theirs) == by_them, "{steps}: {said}");
        if steps.ends_with("list") {
            check!(said == "Buckets · 2", "{steps}");
        }
        // It is pinned for the bucket, and no search is why.
        if steps.contains("profiles, click 1") {
            check!(
                said.contains("asked in ran-1, where it was listed"),
                "{said}"
            );
        }
    }
}

/// The profile names another store once the buckets are listed. A picked one is
/// asked for at neither: not by a click, nor by Enter on what is in the box then.
/// To list again asks the new one, in the region that is found by now.
#[tokio::test]
async fn a_picked_bucket_is_not_opened_at_another_store() {
    let (ours, theirs) = (Store::new(has_two).await, Store::new(has_two).await);
    let config =
        |region: &str, url: &str| format!("[default]\nregion = {region}\nendpoint_url = {url}\n");
    let home = Home::new("", &KEYS);
    std::fs::write(home.path("then"), config("then-1", &theirs.url())).unwrap();
    std::fs::write(home.path("log"), "").unwrap();
    let refused = format!(
        "These buckets were listed at {}, and s3glob now uses {}\n\
         To list again, press Ctrl-L. Or type the endpoint to use in Options (Tab)",
        ours.url(),
        theirs.url()
    );
    let picked = "list, wait, profiles, click 1";
    for (then, by_them, says) in [
        ("", vec![], &*refused),
        (", enter", vec![], &refused),
        (", wait, list", vec!["list then-1"], "Buckets · 2"),
        (
            ", wait, list, wait, click 1",
            vec!["list then-1", "team then-1"],
            "Could not open s3://team",
        ),
        // An endpoint that the person types is their own word for it.
        (
            ", tab, type THEIRS, enter",
            vec!["team then-1"],
            "Could not open s3://team",
        ),
    ] {
        std::fs::write(home.path(".aws/config"), config("ran-1", &ours.url())).unwrap();
        let steps = format!("{picked}{then}").replace("THEIRS", &theirs.url());
        let said = theirs
            .while_it(ours.while_it(home.screen("", &steps)))
            .await;
        check!(said.starts_with(says), "{steps}: {said}");
        check!(asked_of(&ours) == ["list ENVKEY ran-1"], "{steps}: {said}");
        let by_them: Vec<_> = by_them
            .iter()
            .map(|it| it.replace(' ', " ENVKEY "))
            .collect();
        check!(asked_of(&theirs) == by_them, "{steps}: {said}");
    }
}

/// What `store` heard since the last call: what was asked for, whose key signed
/// it, and in which region.
fn asked_of(store: &Store) -> Vec<String> {
    let asked = store.heard().into_iter().map(|head| {
        let what = match head.contains("ListBuckets") {
            true => "list",
            false => bucket_in(&head),
        };
        let (_, credential) = head.split_once("Credential=").unwrap();
        let mut parts = credential.split('/');
        let (key, region) = (parts.next().unwrap(), parts.nth(1).unwrap());
        format!("{what} {key} {region}")
    });
    let mut asked: Vec<String> = asked.collect();
    // A bucket is asked twice, by a `HEAD` and a listing.
    asked.dedup();
    asked
}
