//! The options of the start screen (ARCHITECTURE.md § The options): what its
//! fields hold, what they say ([`Fields::read`]), and whose the endpoint is.
//! Only the person may say that a store named by the log is asked, and
//! [`Fields::agree`] is where they have.

use super::super::key::Key;
use super::super::line_edit::{Applied, Keymap, LineBox, TextAct};
use super::Turn;
use crate::connect::{Access, BadEndpoint, Refusal};
use crate::options::GlobalOpts;
use crate::query_log::Place;
use crate::settings::{Endpoint, PLAIN_REGION, Settings, TypedUrl};

/// What stands for AWS itself in the endpoint's field, in either case.
const AWS: &str = "AWS";

/// A field of the options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Endpoint,
    Region,
    /// Where the bucket goes: in the host name or in the path.
    BucketIn,
}

impl Field {
    /// In their order.
    pub const ALL: [Field; 3] = [Field::Endpoint, Field::Region, Field::BucketIn];

    /// The box of one that takes text. The others have choices.
    pub fn text_box(self) -> Option<StartBox> {
        match self {
            Field::Endpoint => Some(StartBox::Endpoint),
            Field::Region => Some(StartBox::Region),
            Field::BucketIn => None,
        }
    }
}

/// A text box of the start screen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartBox {
    /// The bucket, or the bucket and the glob.
    Bucket,
    Endpoint,
    Region,
}

/// Where the bucket is to go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Addressing {
    /// [`Endpoint::takes_path`] says.
    Auto,
    Path,
    Host,
}

impl Addressing {
    pub(crate) const ALL: [Addressing; 3] = [Addressing::Auto, Addressing::Path, Addressing::Host];
}

/// An endpoint that a row brought and a remedy put in the field.
#[derive(Debug, Clone)]
struct Offer {
    /// As a [`Place`] has it.
    endpoint: Option<String>,
    /// The sign-in that a bucket was opened with there, once one was.
    agreed: Option<Access>,
}

/// Which store the text in the endpoint's field names, to tell whether another
/// one is meant.
#[derive(PartialEq)]
enum Names {
    AsSet,
    Aws,
    /// As a [`Place`] has it.
    At(String),
    /// No address.
    None,
}

pub(crate) struct Fields {
    endpoint: LineBox,
    /// Each store that was offered since the app began. What the field names is
    /// the person's own only while it is none of these: no edit tells a slip
    /// that was corrected from an address that they brought.
    offers: Vec<Offer>,
    region: LineBox,
    addressing: Addressing,
    delimiter: char,
    cross_delim: bool,
    /// Where the row that was picked last was, until the person has said that
    /// another store is meant, or agreed to this one.
    expects: Option<Place>,
}

impl Fields {
    /// What the flags and variables start them with.
    pub(crate) fn of(opts: &GlobalOpts) -> Self {
        Fields {
            endpoint: LineBox::default(),
            offers: Vec::new(),
            region: LineBox::new(opts.region.clone()),
            addressing: if opts.force_path_style {
                Addressing::Path
            } else {
                Addressing::Auto
            },
            delimiter: opts.delimiter,
            cross_delim: opts.cross_delim(),
            expects: None,
        }
    }

    pub(crate) fn endpoint(&self) -> &LineBox {
        &self.endpoint
    }

    pub(crate) fn region(&self) -> &LineBox {
        &self.region
    }

    /// The text of `field`, if it takes any.
    pub(crate) fn text(&self, field: Field) -> Option<&LineBox> {
        match field {
            Field::Endpoint => Some(&self.endpoint),
            Field::Region => Some(&self.region),
            Field::BucketIn => None,
        }
    }

    pub(crate) fn addressing(&self) -> Addressing {
        self.addressing
    }

    fn endpoint_text(&self) -> &str {
        self.endpoint.value().trim()
    }

    fn names(&self) -> Names {
        match self.said_endpoint() {
            Endpoint::AsSet => Names::AsSet,
            Endpoint::Aws => Names::Aws,
            Endpoint::Typed(url) => url.origin().map_or(Names::None, Names::At),
        }
    }

    /// Whether the field names the store at `endpoint`, as a [`Place`] has it,
    /// whatever else is set.
    fn names_store(&self, endpoint: Option<&str>) -> bool {
        match (self.names(), endpoint) {
            (Names::Aws, None) => true,
            (Names::At(origin), Some(endpoint)) => origin == endpoint,
            (Names::AsSet | Names::Aws | Names::At(_) | Names::None, _) => false,
        }
    }

    fn said_endpoint(&self) -> Endpoint {
        match self.endpoint_text() {
            "" => Endpoint::AsSet,
            text if text.eq_ignore_ascii_case(AWS) => Endpoint::Aws,
            text => Endpoint::Typed(TypedUrl::of(text)),
        }
    }

    /// What the fields say, whether or not a store can be asked by it: for the
    /// words, which show no more of an endpoint than its place.
    pub(crate) fn said(&self) -> Settings {
        let endpoint = self.said_endpoint();
        let region = match self.region.value().trim() {
            "" => PLAIN_REGION,
            region => region,
        };
        Settings {
            path_style: match self.addressing {
                Addressing::Auto => endpoint.takes_path(),
                Addressing::Path => true,
                Addressing::Host => false,
            },
            endpoint,
            region: region.to_owned(),
            delimiter: self.delimiter,
            cross_delim: self.cross_delim,
        }
    }

    /// The settings to open a bucket with, or why there are none: the one
    /// decider. What it takes the SDK to know is `connect::checked`'s.
    pub(crate) fn read(&self) -> Result<Settings, Refusal> {
        let said = self.said();
        let endpoint = match said.endpoint {
            Endpoint::Typed(url) => {
                let usable = url.usable();
                Endpoint::Typed(usable.ok_or(Refusal::BadEndpoint(BadEndpoint::Typed))?)
            }
            other @ (Endpoint::AsSet | Endpoint::Aws) => other,
        };
        Ok(Settings { endpoint, ..said })
    }

    /// Where the picked row was, if `bucket` is that row's. What the text was in
    /// between doesn't matter.
    pub(crate) fn expects(&self, bucket: &str) -> Option<&Place> {
        self.expects.as_ref().filter(|it| it.bucket() == bucket)
    }

    /// A picked row was at `place`, and the control has `access` now. An
    /// endpoint stays only if it names that store and is the person's own, or
    /// was agreed to for that sign-in. Else it goes, with what an undo could
    /// bring back.
    pub(crate) fn take_row(&mut self, place: Place, access: &Access) {
        let mut offers = self.offers.iter();
        let offer = offers.find(|offer| self.names_store(offer.endpoint.as_deref()));
        let may_stay = offer.is_none_or(|offer| offer.agreed.as_ref() == Some(access));
        if !(may_stay && self.names_store(place.endpoint())) {
            self.endpoint = LineBox::default();
        }
        self.expects = Some(place);
    }

    /// Put the endpoint of `place` in its field, for the person to agree to.
    pub(crate) fn offer(&mut self, place: &Place) {
        let endpoint = place.endpoint().map(str::to_owned);
        self.endpoint = LineBox::new(endpoint.as_deref().unwrap_or(AWS).to_owned());
        self.offers.retain(|offer| offer.endpoint != endpoint);
        self.offers.push(Offer {
            endpoint,
            agreed: None,
        });
    }

    /// The person opens a bucket with what the fields and the control show.
    pub(crate) fn agree(&mut self, access: &Access) {
        let mut offers = self.offers.iter();
        let offered = offers.position(|offer| self.names_store(offer.endpoint.as_deref()));
        if let Some(offer) = offered.and_then(|index| self.offers.get_mut(index)) {
            offer.agreed = Some(access.clone());
            self.expects = None;
        }
    }

    /// Edit the text of `field`, if it takes any.
    fn edit(&mut self, field: Field, edit: impl FnOnce(&mut LineBox) -> Applied) -> Applied {
        match field {
            Field::Endpoint => {
                let before = self.names();
                let applied = edit(&mut self.endpoint);
                if self.names() != before {
                    self.expects = None;
                }
                applied
            }
            Field::Region => edit(&mut self.region),
            Field::BucketIn => Applied::Unbound,
        }
    }

    pub(crate) fn apply(&mut self, field: Field, key: &Key, keymap: Keymap) -> Applied {
        self.edit(field, |text| text.apply(key, keymap))
    }

    pub(crate) fn act(&mut self, field: Field, act: TextAct) -> Applied {
        self.edit(field, |text| text.act(act))
    }

    /// To the choice before or after the present one of `field`, if it has any.
    /// Whether it did.
    pub(crate) fn turn(&mut self, field: Field, turn: Turn) -> bool {
        match field {
            Field::Endpoint | Field::Region => false,
            Field::BucketIn => {
                self.addressing = turn.of(&Addressing::ALL, &self.addressing);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;
    use clap::Parser as _;

    use super::*;
    use crate::listing::BucketIdentity;
    use crate::options::GuiOpts;

    fn place(endpoint: &str) -> Place {
        let identity = BucketIdentity {
            name: "b".to_owned(),
            region: None,
            endpoint: (endpoint != AWS).then(|| endpoint.to_owned()),
        };
        Place::of(&identity).unwrap()
    }

    fn write(fields: &mut Fields, text: &str) {
        let act = TextAct::Replace {
            range: 0..usize::MAX,
            text: text.to_owned(),
        };
        fields.act(Field::Endpoint, act);
    }

    /// However the text came to name an offered store again, a row there keeps it
    /// only for the sign-in that was agreed to.
    #[test]
    fn what_was_offered_is_never_the_persons_own() {
        let work = Access::Profile("work".to_owned());
        for (at, ways) in [
            (
                "http://minio",
                &[
                    &["http://minio1", "http://minio"][..],
                    &["", "http://minio"],
                    &["", "HTTP://MINIO:80/"],
                    &["minio", " http://minio/store "],
                    &["http://other:9000", "http://minio"],
                    // Another row's, which is offered in between.
                    &["offer http://minio1", "http://minio"],
                    &["row http://minio1", "http://minio"],
                    &["AWS", "row AWS", "http://minio"],
                ][..],
            ),
            (AWS, &[&["AW", "aws"], &["http://minio", "AWS"]]),
        ] {
            for (steps, agreed) in ways
                .iter()
                .flat_map(|steps| [(steps, false), (steps, true)])
            {
                let opts = GuiOpts::parse_from(["s3glob-gui"]).global;
                let mut fields = Fields::of(&opts);
                fields.offer(&place(at));
                if agreed {
                    fields.agree(&Access::Unsigned);
                }
                for step in *steps {
                    match step.split_once(' ') {
                        Some(("offer", other)) => fields.offer(&place(other)),
                        Some(("row", other)) => fields.take_row(place(other), &work),
                        _ => write(&mut fields, step),
                    }
                }
                let text = fields.endpoint().value().to_owned();
                check!(fields.names_store(place(at).endpoint()), "{steps:?}");
                for (access, stays) in [(Access::Unsigned, agreed), (work.clone(), false)] {
                    write(&mut fields, &text);
                    fields.take_row(place(at), &access);
                    let left = fields.endpoint().value();
                    check!(
                        left == if stays { &text } else { "" },
                        "{steps:?} {access:?}"
                    );
                }
            }
        }
        // Another store that they name is their own, for any sign-in.
        let opts = GuiOpts::parse_from(["s3glob-gui"]).global;
        let mut fields = Fields::of(&opts);
        fields.offer(&place("http://minio"));
        write(&mut fields, "http://minio1");
        fields.take_row(place("http://minio1"), &work);
        check!(fields.endpoint().value() == "http://minio1");
    }
}
