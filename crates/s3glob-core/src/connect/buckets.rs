//! The buckets of the account that is signed in to, for the start screen
//! (ARCHITECTURE.md § The account's buckets). What a store answers is untrusted:
//! [`Buckets`] has only names that the box can hold and gives back.

use std::collections::BTreeSet;

use super::prepared::prepared;
use super::refusal::{Request, What};
use super::region::Asked;
use super::{Access, Refusal, Refused, START_PATIENCE, START_RETRIES, Tried, WasAt};
use crate::app::line_edit::{LineBox, TextAct};
use crate::listing::{PageEnd, token_end};
use crate::options::{pattern_text, split_pattern};
use crate::retry::Retrier;
use crate::settings::{Endpoint, RegionSaid, Settings};

/// The most names that count, and that one request asks for: S3 gives no more.
pub(super) const MOST: u16 = 10_000;

/// What the buckets are asked for with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WantedBuckets {
    pub(crate) access: Access,
    pub(crate) settings: Settings,
    /// As `Wanted::ran_in`.
    pub(crate) ran_in: Option<Asked>,
}

/// What came.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Buckets {
    of: WantedBuckets,
    /// The region that they were asked for in.
    asked: Asked,
    /// The endpoint that listed them, as a `Place` has it; `None` is AWS.
    origin: Option<String>,
    /// Sorted, each once.
    names: Vec<String>,
    /// How many more there are that can't be shown.
    unshown: usize,
    /// Whether the store has more than [`MOST`].
    more: bool,
}

impl Buckets {
    /// Of what the store gave: the one decider of which names are shown. The box
    /// must hold one with a `/` after it, and give the same one back.
    pub(crate) fn of(
        of: WantedBuckets,
        asked: Asked,
        origin: Option<String>,
        given: BTreeSet<String>,
        more: bool,
    ) -> Self {
        let count = given.len();
        let opens = |name: &String| {
            let text = pattern_text(name, "");
            let mut text_box = LineBox::default();
            text_box.act(TextAct::Paste(text));
            split_pattern(text_box.value()).is_ok_and(|arg| {
                let glob = arg.glob.as_deref();
                arg.bucket == *name && glob == Some("")
            })
        };
        let names: Vec<String> = given.into_iter().filter(opens).collect();
        Buckets {
            of,
            asked,
            origin,
            unshown: count - names.len(),
            names,
            more,
        }
    }

    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }

    pub(crate) fn unshown(&self) -> usize {
        self.unshown
    }

    pub(crate) fn has_more(&self) -> bool {
        self.more
    }

    pub(crate) fn asked(&self) -> &Asked {
        &self.asked
    }

    /// Where a bucket of these is.
    pub(crate) fn was_at(&self) -> WasAt {
        WasAt::Buckets(self.origin.clone())
    }

    /// Whether they are those of what is set now: the one decider. The path of an
    /// endpoint counts. `ran_in` may have become the region that they were asked
    /// for in, as a pick makes it.
    pub(crate) fn is_of(
        &self,
        access: &Access,
        endpoint: &Endpoint,
        region: &RegionSaid,
        ran_in: Option<&str>,
    ) -> bool {
        let WantedBuckets {
            access: of_access,
            settings: of,
            ran_in: of_ran_in,
        } = &self.of;
        let of_ran_in = of_ran_in.as_ref().map(|ran_in| &*ran_in.name);
        let same_region = ran_in == of_ran_in || ran_in == Some(&*self.asked.name);
        access == of_access && *endpoint == of.endpoint && *region == of.region && same_region
    }
}

/// Ask for them all, or say why not: a part would look like all.
/// `before_helper` is awaited before a `credential_process` may run, and not
/// without one.
pub(crate) async fn buckets(
    wanted: WantedBuckets,
    retrier: Retrier,
    before_helper: impl Future<Output = ()>,
) -> Result<Buckets, Refused> {
    let WantedBuckets {
        access,
        settings,
        ran_in,
    } = &wanted;
    let prepared = prepared(settings, ran_in.as_ref(), access).await;
    let prepared = prepared.map_err(|why| Refused::before(Tried::Buckets, why))?;
    let lists = prepared.pass_to_list(before_helper).await;
    let refused_for = |why| Refused {
        why,
        tried: Tried::Buckets,
        asked: Some(Box::new(lists.asked().clone())),
    };
    let stuck = || {
        refused_for(Refusal::Other {
            detail: "the server said that there were more, but gave no new ones".to_owned(),
        })
    };

    let few = lists
        .retrier(&retrier)
        .with_retries_at_most(START_RETRIES, START_PATIENCE);
    let most = usize::from(MOST);
    let mut given = BTreeSet::new();
    let mut token: Option<String> = None;
    let more = loop {
        let request = || {
            let request = lists.request().max_buckets(MOST.into());
            request.set_continuation_token(token.clone()).send()
        };
        let page = few.send(request).await.map_err(|err| {
            refused_for(Refusal::of(
                &err,
                &Request {
                    what: What::Buckets,
                    access,
                    sso: lists.sso(),
                    endpoint: lists.origin(),
                },
            ))
        })?;
        let before = given.len();
        let next = token_end(page.continuation_token(), token.as_deref());
        // One without a name is a bucket that can't be opened, so it counts as one.
        let names = page.buckets.unwrap_or_default().into_iter();
        let mut names = names.map(|bucket| bucket.name.unwrap_or_default());
        let over = names.any(|name| {
            let over = given.len() == most && !given.contains(&name);
            if !over {
                given.insert(name);
            }
            over
        });
        break match next {
            _ if over => true,
            PageEnd::Done => false,
            PageEnd::More(_) | PageEnd::Stuck if given.len() == most => true,
            PageEnd::More(_) if given.len() == before => return Err(stuck()),
            PageEnd::Stuck => return Err(stuck()),
            PageEnd::More(next) => {
                token = Some(next);
                continue;
            }
        };
    };
    let (asked, origin) = (lists.asked().clone(), lists.origin().map(str::to_owned));
    Ok(Buckets::of(wanted, asked, origin, given, more))
}
