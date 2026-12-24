//! The options of the start screen (ARCHITECTURE.md § The options): what its
//! fields hold, what they say ([`Fields::read`]), and whose the endpoint is.
//! Only the person may say that a store named by the log is asked, and
//! [`Fields::agree`] is where they have.

use super::super::key::Key;
use super::super::line_edit::{Applied, Keymap, LineBox, TextAct};
use crate::connect::{Access, Asked, BadEndpoint, Refusal, RegionFrom, WasAt};
use crate::options::GlobalOpts;
use crate::query_log::{Place, SavedSettings};
use crate::settings::{Endpoint, PLAIN_DELIMITER, RegionSaid, Settings, TypedUrl};

/// What stands for AWS itself in the endpoint's field, in either case.
const AWS: &str = "AWS";

/// A field of the options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Endpoint,
    Region,
    /// Where the bucket goes: in the host name or in the path.
    BucketIn,
    Delimiter,
    /// Whether `?` and `[!a]` match the delimiter.
    CrossDelim,
}

impl Field {
    /// In their order.
    pub const ALL: [Field; 5] = [
        Field::Endpoint,
        Field::Region,
        Field::BucketIn,
        Field::Delimiter,
        Field::CrossDelim,
    ];

    /// The box of one that takes text. The others have choices.
    pub fn text_box(self) -> Option<StartBox> {
        match self {
            Field::Endpoint => Some(StartBox::Endpoint),
            Field::Region => Some(StartBox::Region),
            Field::Delimiter => Some(StartBox::Delimiter),
            Field::BucketIn | Field::CrossDelim => None,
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
    Delimiter,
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

/// What is kept of the row that was picked last.
struct Expected {
    /// The row's.
    bucket: String,
    was_at: WasAt,
    /// Whether its bucket was in the path, until the person has set the field.
    /// `None` when its line doesn't say, and for one of the account's buckets.
    path_style: Option<bool>,
}

/// The region that the row which was picked last ran in, or was listed in, while
/// the field says none.
struct RanIn {
    /// The row's.
    bucket: String,
    region: Asked,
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
    delimiter: LineBox,
    cross_delim: bool,
    /// What the person last set, or what it started with: what a row that
    /// doesn't say gets, whatever an earlier one had put there.
    own_region: String,
    /// What the last pick left in its field, or what that started with. A text
    /// that differs is the person's own, so a slip that was corrected isn't.
    picked_region: String,
    /// Until the sign-in or the field is changed, or another row is picked.
    ran_in: Option<RanIn>,
    /// As `own_region`.
    own_addressing: Addressing,
    /// What these started with. A row that doesn't say gets this, and not what
    /// was set for another bucket.
    first_delimiter: char,
    first_cross_delim: bool,
    /// Until the person has said that another store is meant, or agreed to this
    /// one.
    expects: Option<Expected>,
}

/// Put `value` in `text`, unless it is there.
fn put(text: &mut LineBox, value: &str) {
    if text.value() != value {
        text.replace(value.to_owned());
    }
}

impl Fields {
    /// What the flags and variables start them with.
    pub(crate) fn of(opts: &GlobalOpts) -> Self {
        let addressing = if opts.force_path_style {
            Addressing::Path
        } else {
            Addressing::Auto
        };
        // Only what was said fills it: what is found stays the environment's.
        let region = opts.region.clone().unwrap_or_default();
        Fields {
            endpoint: LineBox::default(),
            offers: Vec::new(),
            region: LineBox::new(region.clone()),
            addressing,
            delimiter: LineBox::new(opts.delimiter.to_string()),
            cross_delim: opts.cross_delim(),
            own_region: region.clone(),
            picked_region: region,
            ran_in: None,
            own_addressing: addressing,
            first_delimiter: opts.delimiter,
            first_cross_delim: opts.cross_delim(),
            expects: None,
        }
    }

    pub(crate) fn endpoint(&self) -> &LineBox {
        &self.endpoint
    }

    pub(crate) fn region(&self) -> &LineBox {
        &self.region
    }

    pub(crate) fn delimiter(&self) -> &LineBox {
        &self.delimiter
    }

    /// The text of `field`, if it takes any.
    pub(crate) fn text(&self, field: Field) -> Option<&LineBox> {
        match field {
            Field::Endpoint => Some(&self.endpoint),
            Field::Region => Some(&self.region),
            Field::Delimiter => Some(&self.delimiter),
            Field::BucketIn | Field::CrossDelim => None,
        }
    }

    pub(crate) fn addressing(&self) -> Addressing {
        self.addressing
    }

    pub(crate) fn cross_delim(&self) -> bool {
        self.cross_delim
    }

    /// Whether the bucket goes in the path.
    pub(crate) fn path_style(&self) -> bool {
        self.path_style_of(self.addressing)
    }

    /// The same with `addressing` chosen.
    pub(crate) fn path_style_of(&self, addressing: Addressing) -> bool {
        match addressing {
            Addressing::Auto => self.said_endpoint().takes_path(),
            Addressing::Path => true,
            Addressing::Host => false,
        }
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
    /// words, which show no more of an endpoint than its place. Beside it, what
    /// is typed for a delimiter and is none.
    pub(crate) fn said(&self) -> (Settings, Option<&str>) {
        // Its spaces count: one can be the delimiter.
        let text = self.delimiter.value();
        let mut chars = text.chars();
        let (delimiter, bad) = match (chars.next(), chars.next()) {
            (None, _) => (PLAIN_DELIMITER, None),
            (Some(delimiter), None) => (delimiter, None),
            (Some(_), Some(_)) => (PLAIN_DELIMITER, Some(text)),
        };
        let settings = Settings {
            path_style: self.path_style(),
            endpoint: self.said_endpoint(),
            region: RegionSaid::of(self.region.value()),
            delimiter,
            cross_delim: self.cross_delim,
        };
        (settings, bad)
    }

    /// The settings to open a bucket with, or why there are none: the one
    /// decider. What it takes the SDK to know is `connect::checked`'s.
    pub(crate) fn read(&self) -> Result<Settings, Refusal> {
        let (said, bad_delimiter) = self.said();
        let (endpoint, region) = self.store()?;
        if bad_delimiter.is_some() {
            return Err(Refusal::BadDelimiter);
        }
        Ok(Settings {
            endpoint,
            region,
            ..said
        })
    }

    /// The part of [`Self::read`] that says which store is asked.
    pub(crate) fn store(&self) -> Result<(Endpoint, RegionSaid), Refusal> {
        let endpoint = match self.said_endpoint() {
            Endpoint::Typed(url) => {
                let usable = url.usable();
                Endpoint::Typed(usable.ok_or(Refusal::BadEndpoint(BadEndpoint::Typed))?)
            }
            other @ (Endpoint::AsSet | Endpoint::Aws) => other,
        };
        Ok((endpoint, RegionSaid::of(self.region.value())))
    }

    /// Where the picked row was, if `bucket` is that row's. What the text was in
    /// between doesn't matter.
    pub(crate) fn expects(&self, bucket: &str) -> Option<&WasAt> {
        let expected = self.expects.as_ref()?;
        (expected.bucket == bucket).then_some(&expected.was_at)
    }

    /// The region that the picked row ran in or was listed in, if it counts for
    /// `bucket`: it is asked, and not what is found by then.
    pub(crate) fn ran_in(&self, bucket: &str) -> Option<&Asked> {
        let ran_in = self.ran_in.as_ref()?;
        (ran_in.bucket == bucket).then_some(&ran_in.region)
    }

    /// The same for the account's buckets, which have no name to compare.
    pub(crate) fn ran_in_last(&self) -> Option<&Asked> {
        self.ran_in.as_ref().map(|ran_in| &ran_in.region)
    }

    /// The person signs in otherwise, and so finds another region.
    pub(crate) fn sign_in_changed(&mut self) {
        self.ran_in = None;
    }

    /// Another store than the one that listed the account's buckets is in force,
    /// for which their region says nothing. A picked one still expects its own.
    pub(crate) fn listed_elsewhere(&mut self) {
        self.ran_in = None;
    }

    /// A picked row was at `place` and ran with `settings`, and the control has
    /// `access` now, with which the region `found` would be asked, if that is
    /// known. An endpoint stays only if it names that store and is the
    /// person's own, or was agreed to for that sign-in. Else it goes, with what
    /// an undo could bring back.
    pub(crate) fn take_row(
        &mut self,
        place: Place,
        settings: SavedSettings,
        access: &Access,
        found: Option<&Asked>,
    ) {
        let mut offers = self.offers.iter();
        let offer = offers.find(|offer| self.names_store(offer.endpoint.as_deref()));
        let may_stay = offer.is_none_or(|offer| offer.agreed.as_ref() == Some(access));
        if !(may_stay && self.names_store(place.endpoint())) {
            self.endpoint = LineBox::default();
        }
        let SavedSettings {
            region,
            path_style,
            delimiter,
            cross_delim,
        } = settings;
        if self.region.value() != self.picked_region {
            self.own_region = self.region.value().to_owned();
        }
        self.ran_in = None;
        self.picked_region = match region {
            // Nothing is pinned for another sign-in.
            Some(region) if found.is_some_and(|found| found.name == region) => {
                let bucket = place.bucket().to_owned();
                let region = Asked {
                    name: region,
                    from: RegionFrom::Row,
                };
                self.ran_in = Some(RanIn { bucket, region });
                String::new()
            }
            Some(region) => region,
            None => self.own_region.clone(),
        };
        put(&mut self.region, &self.picked_region);
        let delimiter = delimiter.unwrap_or(self.first_delimiter);
        put(&mut self.delimiter, &delimiter.to_string());
        self.cross_delim = cross_delim.unwrap_or(self.first_cross_delim);
        self.addressing = self.own_addressing;
        self.expects = Some(Expected {
            bucket: place.bucket().to_owned(),
            was_at: WasAt::Search(place),
            path_style,
        });
        self.follow_path_style();
    }

    /// One of the account's buckets was picked, which were listed at `was_at` in
    /// the region `asked`. It is expected there, whatever a search of that name was
    /// at.
    pub(crate) fn take_bucket(&mut self, bucket: String, was_at: WasAt, asked: &Asked) {
        self.ran_in = match RegionSaid::of(self.region.value()) {
            RegionSaid::AsFound => Some(RanIn {
                bucket: bucket.clone(),
                region: Asked {
                    name: asked.name.clone(),
                    from: RegionFrom::Listed,
                },
            }),
            RegionSaid::Said(_) => None,
        };
        self.expects = Some(Expected {
            bucket,
            was_at,
            path_style: None,
        });
    }

    /// Put the bucket in the path if the expected row's was, unless the person's
    /// own setting does that at the endpoint that is there now: then nothing is
    /// pinned for one that is typed later. Else it is where the person has it, and
    /// never in the host's name because of a row: the name is the row's too, and
    /// would choose the host that a signed request goes to.
    fn follow_path_style(&mut self) {
        let expected = self.expects.as_ref();
        let Some(path_style) = expected.and_then(|it| it.path_style) else {
            return;
        };
        self.addressing = if !path_style || self.path_style_of(self.own_addressing) {
            self.own_addressing
        } else {
            Addressing::Path
        };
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
        self.follow_path_style();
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
            Field::Region => {
                let applied = edit(&mut self.region);
                match applied {
                    Applied::Changed | Applied::Killed(_) => self.ran_in = None,
                    Applied::Unchanged | Applied::Unbound | Applied::TooLong => {}
                }
                applied
            }
            Field::Delimiter => edit(&mut self.delimiter),
            Field::BucketIn | Field::CrossDelim => Applied::Unbound,
        }
    }

    pub(crate) fn apply(&mut self, field: Field, key: &Key, keymap: Keymap) -> Applied {
        self.edit(field, |text| text.apply(key, keymap))
    }

    pub(crate) fn act(&mut self, field: Field, act: TextAct) -> Applied {
        self.edit(field, |text| text.act(act))
    }

    /// The person says where the bucket goes.
    pub(crate) fn set_addressing(&mut self, addressing: Addressing) {
        self.addressing = addressing;
        self.own_addressing = addressing;
        if let Some(expected) = &mut self.expects {
            expected.path_style = None;
        }
    }

    pub(crate) fn set_cross_delim(&mut self, cross_delim: bool) {
        self.cross_delim = cross_delim;
    }

    /// The keys came to the delimiter or left it. It is `selected` if they came
    /// other than by a press in its text, so that the character typed takes its
    /// place.
    pub(crate) fn select_delimiter(&mut self, selected: bool) {
        let (anchor, head) = match (selected, self.delimiter.cursor()) {
            (true, _) => (0, usize::MAX),
            (false, cursor) => (cursor, cursor),
        };
        self.delimiter.act(TextAct::Select { anchor, head });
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

    /// Whatever is done and in whatever order, a row puts a bucket in the host's
    /// name only where the person's own setting does so by itself.
    #[test]
    fn no_row_puts_the_bucket_in_the_host() {
        const STORE: &str = "http://minio";
        let opts = GuiOpts::parse_from(["s3glob-gui"]).global;
        let steps: [&dyn Fn(&mut Fields); 10] = [
            &|fields| write(fields, STORE),
            &|fields| write(fields, ""),
            &|fields| write(fields, AWS),
            &|fields| drop(fields.act(Field::Endpoint, TextAct::Undo)),
            &|fields| fields.offer(&place(STORE)),
            &|fields| fields.offer(&place(AWS)),
            &|fields| fields.agree(&Access::Usual),
            &|fields| row(fields, STORE, false),
            &|fields| row(fields, STORE, true),
            &|fields| row(fields, AWS, false),
        ];
        fn row(fields: &mut Fields, at: &str, path_style: bool) {
            let settings = SavedSettings {
                path_style: Some(path_style),
                ..SavedSettings::default()
            };
            fields.take_row(place(at), settings, &Access::Usual, None);
        }
        let mut in_the_host = 0;
        for own in Addressing::ALL {
            // Each way to do four of them.
            for number in 0..steps.len().pow(4) {
                let mut fields = Fields::of(&opts);
                fields.set_addressing(own);
                let digits = (0..4).map(|place| number / steps.len().pow(place) % steps.len());
                for step in digits.clone() {
                    steps[step](&mut fields);
                    let host = !fields.path_style();
                    in_the_host += usize::from(host);
                    check!(
                        !host || !fields.path_style_of(own),
                        "{own:?} {:?}",
                        digits.clone().collect::<Vec<_>>()
                    );
                }
            }
        }
        check!(in_the_host > 0);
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
                        Some(("row", other)) => {
                            fields.take_row(place(other), SavedSettings::default(), &work, None);
                        }
                        _ => write(&mut fields, step),
                    }
                }
                let text = fields.endpoint().value().to_owned();
                check!(fields.names_store(place(at).endpoint()), "{steps:?}");
                for (access, stays) in [(Access::Unsigned, agreed), (work.clone(), false)] {
                    write(&mut fields, &text);
                    fields.take_row(place(at), SavedSettings::default(), &access, None);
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
        fields.take_row(
            place("http://minio1"),
            SavedSettings::default(),
            &work,
            None,
        );
        check!(fields.endpoint().value() == "http://minio1");
    }
}
