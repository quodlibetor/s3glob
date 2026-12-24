//! The download sheet: what a download takes and where it goes
//! (ARCHITECTURE.md § TUI § Downloading § The sheet).
//!
//! [`offer`] is the one decider for what a sheet is about and opens on, and
//! [`choices`] for what it offers. [`plan`] is the one decider for what a
//! start would do, or why it can't: the sheet draws it, and Enter starts it.
//! [`handle_key`] is the one decider for a key in the sheet,
//! [`Sheet::arrows_change`] for which field the arrows change, and
//! [`Plan::preview`] for what the list of local paths says.
//! [`refusal_words`] words every refusal, [`set_words`] what the matches are,
//! and [`destination`] reads the To box.

use std::borrow::Cow;
use std::path::{Path, PathBuf};

use super::downloads::{DownloadOf, SetOf};
use super::driver::{Matched, Outcome, PhaseView, QueryView, Rows, RowsState};
use super::input::{Hint, KeyClass, ResultsShow, leaves_box};
use super::key::{Key, KeyCode};
use super::line_edit::{Applied, Edit, Keymap, LineBox, TextAct, request};
use super::marks::{Mark, Marks};
use super::status::parse_error_words;
use crate::download::{CommonDir, KeyRefusal, local_path, prefix_to_strip};
use crate::glob_matcher::PrefixResult;
use crate::object::S3Object;
use crate::path_mode::PathMode;

/// What the sheet opens with: the last started download's, or before any the
/// defaults, whose To the app can set (`Config::saving_to`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SheetSettings {
    to: String,
    paths: PathMode,
    flatten: bool,
}

/// To's text for the directory that the app was started in.
pub const HERE: &str = ".";

impl Default for SheetSettings {
    fn default() -> Self {
        SheetSettings {
            to: HERE.to_owned(),
            paths: PathMode::FromFirstGlob,
            flatten: false,
        }
    }
}

impl SheetSettings {
    pub(super) fn set_to(&mut self, to: &str) {
        to.clone_into(&mut self.to);
    }
}

/// The sheet's fields, top to bottom.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Field {
    What,
    To,
    Paths,
    Flatten,
}

impl Field {
    pub const ALL: [Field; 4] = [Field::What, Field::To, Field::Paths, Field::Flatten];

    fn next(self) -> Self {
        match self {
            Field::What => Field::To,
            Field::To => Field::Paths,
            Field::Paths => Field::Flatten,
            Field::Flatten => Field::What,
        }
    }

    fn prev(self) -> Self {
        match self {
            Field::What => Field::Flatten,
            Field::To => Field::What,
            Field::Paths => Field::To,
            Field::Flatten => Field::Paths,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Field::What => "What",
            Field::To => "To",
            Field::Paths => "Paths",
            Field::Flatten => "Flatten",
        }
    }
}

/// Which files to take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum What {
    /// The matches there are.
    Matched,
    /// Those, and the ones the listing still finds.
    WithLater,
    /// The results' selected row.
    Row,
    /// The marked files.
    Marked,
    /// The one file that the sheet is about.
    File,
}

/// What an open sheet is about.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum About {
    /// The current query, whose glob is in the pattern box.
    Search,
    Marked,
    /// The file that was previewed, whatever the rows are by now.
    File(Mark),
}

/// How a sheet was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Opener {
    /// The Download button, or `d` over a search's rows: for the pattern
    /// box's glob, unless the marked files are shown.
    Box,
    /// `d` on a query's entry in the history.
    Entry,
    /// `d` in the marked list or on the Marked entry.
    Marks,
}

/// Whether the pattern box holds the current query's glob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BoxHolds {
    Issued,
    Other,
}

/// What a sheet opens as.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Offer {
    pub(crate) about: About,
    /// What What opens on.
    pub(crate) first: What,
}

/// What a sheet asked for by `opener` is about, and what it opens on
/// (ARCHITECTURE.md § TUI § Marking files § Downloading marked files has the
/// table). It opens on the marked files only when the person is working on
/// them, since Enter then downloads them all.
pub(crate) fn offer(
    opener: Opener,
    show: ResultsShow,
    in_box: &str,
    holds: BoxHolds,
    marks: &Marks,
) -> Offer {
    let marked = Offer {
        about: About::Marked,
        first: What::Marked,
    };
    let search = |first| Offer {
        about: About::Search,
        first,
    };
    match (opener, show, holds) {
        (Opener::Marks, _, _) | (Opener::Box, ResultsShow::MarkedList, BoxHolds::Issued) => marked,
        (Opener::Entry, _, _) => search(What::Matched),
        (Opener::Box, ResultsShow::Search, _)
        | (Opener::Box, ResultsShow::MarkedList, BoxHolds::Other) => {
            search(if marks.made_for(in_box) > 0 {
                What::Marked
            } else {
                What::Matched
            })
        }
    }
}

/// What What can be, in order.
pub(crate) fn choices(about: &About, listing: Listing, marks: &Marks) -> &'static [What] {
    use What::{File, Marked, Matched, Row, WithLater};
    match (about, listing, marks.is_empty()) {
        (About::File(_), _, _) => &[File],
        (About::Marked, _, _) => &[Marked],
        (About::Search, Listing::Yes, false) => &[Matched, WithLater, Row, Marked],
        (About::Search, Listing::Yes, true) => &[Matched, WithLater, Row],
        (About::Search, Listing::No, false) => &[Matched, Row, Marked],
        (About::Search, Listing::No, true) => &[Matched, Row],
    }
}

/// Whether the sheet's query is still listing, so that later matches can be
/// asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Listing {
    Yes,
    No,
}

impl Listing {
    pub(crate) fn of(view: &QueryView) -> Self {
        match view.phase().view() {
            PhaseView::Listing(_) => Listing::Yes,
            PhaseView::Idle
            | PhaseView::Ended {
                matched: _,
                outcome: _,
            } => Listing::No,
        }
    }
}

/// The open sheet.
#[derive(Debug)]
pub struct Sheet {
    about: About,
    field: Field,
    /// Read it through [`Sheet::what`].
    what: What,
    to: LineBox,
    /// To holds the text it opened with, which the first character typed
    /// replaces. Only in a terminal: elsewhere the text is selected.
    untouched: bool,
    paths: PathMode,
    flatten: bool,
}

impl Sheet {
    pub(super) fn open(settings: &SheetSettings, offer: Offer, keymap: Keymap) -> Self {
        let Offer { about, first } = offer;
        let SheetSettings { to, paths, flatten } = settings;
        // A terminal's sheet draws no selection.
        let (text, untouched) = match keymap {
            Keymap::Terminal => (LineBox::new(to.clone()), true),
            Keymap::Mac | Keymap::Windows | Keymap::Linux => (LineBox::selected(to.clone()), false),
        };
        Sheet {
            about,
            field: Field::What,
            what: first,
            to: text,
            untouched,
            paths: *paths,
            flatten: *flatten,
        }
    }

    pub fn field(&self) -> Field {
        self.field
    }

    /// What What can be now.
    pub(crate) fn choices(&self, view: &QueryView) -> &'static [What] {
        choices(&self.about, Listing::of(view), view.marks())
    }

    /// What is chosen of `choices`. Later matches stop being one when the
    /// listing ends: what it found is then all they could have added.
    pub(crate) fn what(&self, choices: &[What]) -> What {
        if choices.contains(&self.what) {
            self.what
        } else {
            What::Matched
        }
    }

    /// Whether Left and Right change the value of `field` now, so that an app
    /// draws it between arrows.
    pub fn arrows_change(&self, field: Field, view: &QueryView) -> bool {
        self.field == field && arrows_change(field, self.choices(view))
    }

    pub fn to(&self) -> &LineBox {
        &self.to
    }

    pub fn untouched(&self) -> bool {
        self.untouched
    }

    /// The whole path of the directory that To names, when that isn't what the
    /// box says. Only to be shown: a start goes by the text.
    pub fn directory(&self) -> Option<PathBuf> {
        let text = self.to.value();
        let whole = std::path::absolute(destination(text)?).ok()?;
        (whole != Path::new(text)).then_some(whole)
    }

    pub fn paths_words(&self) -> &'static str {
        match self.paths {
            PathMode::FromFirstGlob | PathMode::G => "from first glob",
            PathMode::Absolute | PathMode::Abs => "absolute",
            PathMode::Shortest | PathMode::S => "shortest",
        }
    }

    pub fn flatten_words(&self) -> &'static str {
        if self.flatten { "yes" } else { "no" }
    }

    /// Change the field's value to the next or the previous.
    fn change(&mut self, step: Step, choices: &[What]) {
        match self.field {
            Field::What => self.what = step.from(choices, self.what(choices)),
            // Its Left and Right move the cursor.
            Field::To => {}
            Field::Paths => {
                let modes = [
                    PathMode::FromFirstGlob,
                    PathMode::Absolute,
                    PathMode::Shortest,
                ];
                self.paths = step.from(&modes, self.paths);
            }
            Field::Flatten => self.flatten = !self.flatten,
        }
    }

    /// Apply `key` to To as a line edit. The text the box opened with goes
    /// at the first character typed; any other edit keeps it.
    fn edit_to(&mut self, key: &Key, keymap: Keymap) -> SheetOutcome {
        let Some(edit) = request(key, keymap) else {
            return SheetOutcome::Stay;
        };
        if self.untouched && matches!(edit, Edit::Insert(_)) {
            self.to.replace(String::new());
        }
        self.untouched = false;
        match self.to.apply(key, keymap) {
            Applied::Killed(text) => SheetOutcome::Copy(text),
            Applied::TooLong => SheetOutcome::TooLong,
            Applied::Changed | Applied::Unchanged | Applied::Unbound => SheetOutcome::Stay,
        }
    }

    /// Do what an app's box did to To. A paste takes the place of the text the box
    /// opened with, as the first character typed does.
    pub(super) fn act(&mut self, act: TextAct) -> Applied {
        if self.untouched && matches!(act, TextAct::Paste(_)) {
            let (anchor, head) = (self.to.anchor(), self.to.cursor());
            let all = TextAct::Select {
                anchor: 0,
                head: usize::MAX,
            };
            self.to.act(all);
            let applied = self.to.act(act);
            // The whole is still selected only if nothing was put in. `applied`
            // doesn't tell: a paste of the very same text changes nothing either.
            if self.to.selection().is_empty() {
                self.untouched = false;
            } else {
                self.to.act(TextAct::Select { anchor, head });
            }
            return applied;
        }
        self.untouched = false;
        self.to.act(act)
    }

    /// Give To the keys.
    pub(super) fn go_to_to(&mut self) {
        self.field = Field::To;
    }
}

/// Whether Left and Right give `field`, when it has the keys, another value,
/// What being any of `choices`.
fn arrows_change(field: Field, choices: &[What]) -> bool {
    match field {
        Field::What => choices.len() > 1,
        // They move its cursor.
        Field::To => false,
        Field::Paths | Field::Flatten => true,
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Next,
    Previous,
}

impl Step {
    /// The value one step from `at` in `values`, wrapping; `at` if it isn't
    /// one of them.
    fn from<T: Copy + PartialEq>(self, values: &[T], at: T) -> T {
        let Some(i) = values.iter().position(|v| *v == at) else {
            return at;
        };
        let by = match self {
            Step::Next => 1,
            Step::Previous => values.len() - 1,
        };
        values[(i + by) % values.len()]
    }
}

/// What a start would take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannedSet {
    Fixed(SetOf),
    /// The matches there are, and the later ones as they arrive.
    Growing,
}

impl PlannedSet {
    /// What the sheet's choice takes.
    pub(crate) fn of(sheet: &Sheet, view: &QueryView) -> Self {
        let listing = Listing::of(view);
        match sheet.what(sheet.choices(view)) {
            What::Marked => PlannedSet::Fixed(SetOf::Marked),
            What::Row | What::File => PlannedSet::Fixed(SetOf::Row),
            What::WithLater => PlannedSet::Growing,
            What::Matched => PlannedSet::Fixed(match (current_rows(view), listing) {
                (Some(rows), _) => SetOf::of_rows(rows.state()),
                (None, Listing::Yes) => SetOf::of_rows(RowsState::Live),
                // A glob that doesn't parse.
                (None, Listing::No) => SetOf::ListingStopped,
            }),
        }
    }
}

/// What the matches are: the words the set line adds, and the name that the
/// choice to take them has. `None` for the row, whose name is its key, and
/// for the marked files, whose name counts them.
pub(crate) fn set_words(set: PlannedSet) -> (Option<&'static str>, Option<&'static str>) {
    match set {
        PlannedSet::Fixed(SetOf::Whole) => (None, Some("all matches")),
        PlannedSet::Fixed(SetOf::SoFar) => (Some("still listing"), Some("matches so far")),
        PlannedSet::Fixed(SetOf::Incomplete) => (Some("listing incomplete"), Some("matches found")),
        PlannedSet::Fixed(SetOf::ListingStopped) => {
            (Some("listing stopped early"), Some("matches found"))
        }
        PlannedSet::Fixed(SetOf::Row | SetOf::Marked) => (None, None),
        PlannedSet::Growing => (
            Some("later matches join until you run another glob"),
            Some("all, with later matches"),
        ),
    }
}

/// The objects a plan takes.
#[derive(Debug)]
enum Objects<'a> {
    /// The objects among these.
    All(&'a [PrefixResult]),
    One(Cow<'a, S3Object>),
    /// In the order of their keys.
    Marked(&'a Marks),
}

/// What Enter would start. Making one costs the same for any number of
/// matches, and of marks.
#[derive(Debug)]
pub struct Plan<'a> {
    of: DownloadOf,
    objects: Objects<'a>,
    strip: String,
    to: PathBuf,
    flatten: bool,
    total: Matched,
    set: PlannedSet,
    elsewhere: usize,
    settings: SheetSettings,
}

/// The sheet's list of local paths, for a room of so many lines.
#[derive(Debug, PartialEq, Eq)]
pub struct Preview {
    pub lines: Vec<PreviewLine>,
    /// How many paths the list has no line for, which its last line counts.
    /// `None` when there are none, or no line to say it on.
    pub more: Option<usize>,
}

/// Where one object goes.
#[derive(Debug, PartialEq, Eq)]
pub enum PreviewLine {
    Path(String),
    /// Why it can't be downloaded.
    Refused(String),
}

impl PreviewLine {
    fn new(path: Result<PathBuf, KeyRefusal>) -> Self {
        match path {
            Ok(path) => {
                let path = path.strip_prefix(".").unwrap_or(&path);
                PreviewLine::Path(path.to_string_lossy().into_owned())
            }
            Err(refusal) => PreviewLine::Refused(refusal.to_string()),
        }
    }

    pub fn words(&self) -> &str {
        match self {
            PreviewLine::Path(words) | PreviewLine::Refused(words) => words,
        }
    }

    /// Whether words too long for their line lose their start: a path keeps
    /// its end, the file name, and a refusal its start.
    pub fn keeps_end(&self) -> bool {
        match self {
            PreviewLine::Path(_) => true,
            PreviewLine::Refused(_) => false,
        }
    }
}

impl Plan<'_> {
    pub fn total(&self) -> Matched {
        self.total
    }

    pub fn set(&self) -> PlannedSet {
        self.set
    }

    /// How many of the marked files that it takes were marked in searches
    /// for another glob than the sheet's.
    pub fn elsewhere(&self) -> usize {
        self.elsewhere
    }

    /// Where the first objects go, as many as `room` lines hold beside the
    /// count of the others.
    pub fn preview(&self, room: usize) -> Preview {
        let objects = self.total.objects;
        let shown = if objects <= room {
            objects
        } else {
            room.saturating_sub(1)
        };
        let paths = self.first_paths(shown);
        Preview {
            lines: paths.into_iter().map(PreviewLine::new).collect(),
            more: (objects > shown && room > 0).then_some(objects - shown),
        }
    }

    /// Where the first `n` objects go, or why one can't be downloaded.
    fn first_paths(&self, n: usize) -> Vec<Result<PathBuf, KeyRefusal>> {
        let path = |object: &S3Object| local_path(&self.to, &object.key, &self.strip, self.flatten);
        match &self.objects {
            Objects::All(items) => objects(items).take(n).map(path).collect(),
            Objects::One(object) => [&**object].into_iter().take(n).map(path).collect(),
            Objects::Marked(marks) => marks.objects().take(n).map(path).collect(),
        }
    }

    /// The request to start this. The only way to make one, so what starts
    /// is what the sheet showed.
    pub(super) fn take(self) -> StartRequest {
        let Plan {
            of,
            objects: from,
            strip,
            to,
            flatten,
            total,
            set,
            elsewhere: _,
            settings,
        } = self;
        StartRequest(Request {
            of,
            objects: match from {
                Objects::All(items) => objects(items).cloned().collect(),
                Objects::One(object) => vec![object.into_owned()],
                Objects::Marked(marks) => marks.objects().cloned().collect(),
            },
            strip,
            to,
            flatten,
            total,
            set,
            settings,
        })
    }
}

fn objects(items: &[PrefixResult]) -> impl Iterator<Item = &S3Object> {
    items.iter().filter_map(|item| match item {
        PrefixResult::Object(object) => Some(object),
        PrefixResult::Prefix(_) => None,
    })
}

/// A download to start. Outside tests only [`Plan::take`] makes one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StartRequest(Request);

impl StartRequest {
    pub(super) fn into_parts(self) -> Request {
        self.0
    }

    /// One that takes nothing, for a list of every `KeyOutcome`.
    #[cfg(test)]
    pub(super) fn sample() -> Self {
        StartRequest(Request {
            of: DownloadOf::Marked,
            objects: Vec::new(),
            strip: String::new(),
            to: PathBuf::new(),
            flatten: false,
            total: Matched::default(),
            set: PlannedSet::Growing,
            settings: SheetSettings::default(),
        })
    }
}

/// What a [`StartRequest`] says: a [`Plan`] with its objects copied.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Request {
    pub(super) of: DownloadOf,
    pub(super) objects: Vec<S3Object>,
    pub(super) strip: String,
    pub(super) to: PathBuf,
    pub(super) flatten: bool,
    pub(super) total: Matched,
    pub(super) set: PlannedSet,
    /// For the next sheet.
    pub(super) settings: SheetSettings,
}

/// Why a download can't start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartRefusal {
    /// The query has sent none and is still listing.
    NoMatchesYet,
    /// It ended with none.
    NoMatches,
    /// The matches so far hold no object.
    OnlyPrefixes {
        prefixes: usize,
    },
    /// The selected row is a common prefix.
    RowIsPrefix,
    /// The marked files are asked for, and there are none.
    NoMarks,
    /// Later matches are asked for, and what `shortest` strips depends on
    /// them.
    ShortestNeedsAll,
    BadGlob {
        message: String,
    },
    NoDestination,
}

/// The rows, if they are the current query's.
fn current_rows(view: &QueryView) -> Option<&Rows> {
    view.rows()
        .filter(|rows| Some(rows.owner()) == view.phase().id())
}

/// What a start would do, or why it can't: the one decider.
pub fn plan<'a>(sheet: &Sheet, view: &'a QueryView) -> Result<Plan<'a>, StartRefusal> {
    let shortest = matches!(sheet.paths, PathMode::Shortest | PathMode::S);
    let set = PlannedSet::of(sheet, view);
    let finish = |of, objects, strip, total, elsewhere| {
        let to = destination(sheet.to.value()).ok_or(StartRefusal::NoDestination)?;
        Ok(Plan {
            of,
            objects,
            strip,
            to,
            flatten: sheet.flatten,
            total,
            set,
            elsewhere,
            settings: SheetSettings {
                to: sheet.to.value().to_owned(),
                paths: sheet.paths,
                flatten: sheet.flatten,
            },
        })
    };
    let of_one = |object: &S3Object| {
        let (mut total, mut common) = (Matched::default(), CommonDir::default());
        total.add_object(object);
        common.add(&object.key);
        (total, common)
    };
    // This and the marks need no query, so nothing that is wrong with it matters.
    if let About::File(Mark { object, source }) = &sheet.about {
        let (total, common) = of_one(object);
        let strip = prefix_to_strip(&source.lead, sheet.paths, &common);
        let of = DownloadOf::Glob(source.glob.clone());
        // A key may change the sheet while the plan is there.
        let object = Cow::Owned(object.clone());
        return finish(of, Objects::One(object), strip, total, 0);
    }
    if set == PlannedSet::Fixed(SetOf::Marked) {
        let marks = view.marks();
        let lead = marks.lead().ok_or(StartRefusal::NoMarks)?;
        let strip = prefix_to_strip(&lead, sheet.paths, &marks.common());
        let total = marks.total();
        let elsewhere = match &sheet.about {
            About::Search => {
                let glob = view.phase().pattern().unwrap_or_default();
                total.objects - marks.made_for(glob)
            }
            About::Marked | About::File(_) => 0,
        };
        return finish(
            DownloadOf::Marked,
            Objects::Marked(marks),
            strip,
            total,
            elsewhere,
        );
    }
    let matched = match view.phase().view() {
        PhaseView::Idle => Matched::default(),
        PhaseView::Listing(progress) => progress.matched,
        PhaseView::Ended {
            matched: _,
            outcome: Outcome::ParseError { message },
        } => {
            return Err(StartRefusal::BadGlob {
                message: message.clone(),
            });
        }
        PhaseView::Ended {
            matched,
            outcome: Outcome::Complete | Outcome::Incomplete { .. } | Outcome::Cancelled,
        } => matched,
    };
    let rows = current_rows(view).and_then(|rows| Some((rows, rows.selected()?)));
    let Some((rows, selected)) = rows else {
        return Err(match Listing::of(view) {
            Listing::Yes => StartRefusal::NoMatchesYet,
            Listing::No => StartRefusal::NoMatches,
        });
    };
    if set == PlannedSet::Growing && shortest {
        return Err(StartRefusal::ShortestNeedsAll);
    }
    let strip = |common| prefix_to_strip(rows.literal_lead(), sheet.paths, common);
    let (objects, total, strip) = match (set, selected) {
        (PlannedSet::Fixed(SetOf::Row), PrefixResult::Prefix(_)) => {
            return Err(StartRefusal::RowIsPrefix);
        }
        (PlannedSet::Fixed(SetOf::Row), PrefixResult::Object(object)) => {
            let (total, common) = of_one(object);
            (Objects::One(Cow::Borrowed(object)), total, strip(&common))
        }
        (
            PlannedSet::Growing
            | PlannedSet::Fixed(
                SetOf::Whole
                | SetOf::SoFar
                | SetOf::Incomplete
                | SetOf::ListingStopped
                // Returned above.
                | SetOf::Marked,
            ),
            _,
        ) => {
            if matched.objects == 0 {
                return Err(StartRefusal::OnlyPrefixes {
                    prefixes: matched.prefixes,
                });
            }
            (Objects::All(rows.items()), matched, strip(rows.common()))
        }
    };
    let of = DownloadOf::Glob(rows.pattern().to_owned());
    finish(of, objects, strip, total, 0)
}

/// The sheet's line about files that are there already.
pub const OVERWRITES: &str = "Overwrites files already there.";

/// The name of what What is on.
pub fn what_words(sheet: &Sheet, view: &QueryView) -> String {
    let (_, name) = set_words(PlannedSet::of(sheet, view));
    let name = match sheet.what(sheet.choices(view)) {
        What::Row => row_key(view).map(str::to_owned),
        What::File => match &sheet.about {
            About::File(file) => Some(file.object.key.clone()),
            About::Search | About::Marked => None,
        },
        What::Marked => Some(format!("{} marked", view.marks().total().objects)),
        What::Matched | What::WithLater => name.map(str::to_owned),
    };
    name.unwrap_or_else(|| "the selected row".to_owned())
}

/// The key of the row that What can select.
pub(crate) fn row_key(view: &QueryView) -> Option<&str> {
    match current_rows(view)?.selected()? {
        PrefixResult::Object(object) => Some(&object.key),
        PrefixResult::Prefix(prefix) => Some(prefix),
    }
}

/// Why a download can't start, and what to do about it.
pub fn refusal_words(refusal: &StartRefusal) -> String {
    const PREFIXES: &str =
        "prefixes hold no data: end the glob with `**` to match the objects under them";
    match refusal {
        StartRefusal::NoMatchesYet => {
            "no matches yet: Enter works once the first arrives".to_owned()
        }
        StartRefusal::NoMatches => "no matches: Esc, then try another glob".to_owned(),
        StartRefusal::OnlyPrefixes { prefixes } => {
            let s = if *prefixes == 1 { "" } else { "es" };
            format!("{prefixes} prefix{s}, no objects · {PREFIXES}")
        }
        StartRefusal::RowIsPrefix => PREFIXES.to_owned(),
        StartRefusal::NoMarks => {
            "no marked files: Esc, then Space marks one in the results".to_owned()
        }
        StartRefusal::ShortestNeedsAll => {
            "shortest is known only when the listing ends: wait, or take the matches so far"
                .to_owned()
        }
        StartRefusal::BadGlob { message } => parse_error_words(message),
        StartRefusal::NoDestination => "no directory: type one in To".to_owned(),
    }
}

/// The directory the To box names: a leading `~` is the home directory, as
/// a shell has it. `None` for a blank box, or a `~` with no home directory.
pub(crate) fn destination(text: &str) -> Option<PathBuf> {
    if text.trim().is_empty() {
        return None;
    }
    match Path::new(text).strip_prefix("~") {
        Ok(rest) if rest.as_os_str().is_empty() => std::env::home_dir(),
        Ok(rest) => Some(std::env::home_dir()?.join(rest)),
        Err(_) => Some(PathBuf::from(text)),
    }
}

/// What a key asks for, beside what it changed in the sheet.
#[derive(Debug, PartialEq)]
pub(crate) enum SheetOutcome {
    /// The sheet stays open.
    Stay,
    /// It does, and this went out of To for the clipboard.
    Copy(String),
    /// It does, and To would have become too long.
    TooLong,
    /// Close it.
    Close,
    /// Close it and start this.
    Start(StartRequest),
    /// Close it and type the key into the pattern box.
    Type,
    Quit,
}

/// Apply `key` to the sheet, whose What can be any of `choices` and whose
/// `plan` is as drawn (ARCHITECTURE.md § TUI § Downloading § Keys in the
/// sheet has the table).
pub(crate) fn handle_key(
    sheet: &mut Sheet,
    choices: &[What],
    plan: Result<Plan, StartRefusal>,
    keymap: Keymap,
    key: Key,
) -> SheetOutcome {
    if key.is_ctrl_c() {
        return SheetOutcome::Quit;
    }
    let code = match sheet.field {
        Field::To => match leaves_box(&key, keymap) {
            Some(code) => code,
            None => return sheet.edit_to(&key, keymap),
        },
        Field::What | Field::Paths | Field::Flatten => key.code,
    };
    match (sheet.field, code) {
        (_, KeyCode::Esc) => return SheetOutcome::Close,
        (_, KeyCode::Enter) => {
            // The sheet already shows why it can't.
            if let Ok(plan) = plan {
                return SheetOutcome::Start(plan.take());
            }
        }
        (_, KeyCode::Tab | KeyCode::Down) => sheet.field = sheet.field.next(),
        (_, KeyCode::BackTab | KeyCode::Up) => sheet.field = sheet.field.prev(),
        (Field::To, _) => return sheet.edit_to(&key, keymap),
        (_, KeyCode::Left) => sheet.change(Step::Previous, choices),
        (_, KeyCode::Right) => sheet.change(Step::Next, choices),
        (_, KeyCode::Char(c)) if key.modifiers.at_most_shift() => {
            return if c == 'q' {
                SheetOutcome::Close
            } else {
                SheetOutcome::Type
            };
        }
        (Field::What | Field::Paths | Field::Flatten, _) => {}
    }
    SheetOutcome::Stay
}

/// The key hints while the sheet is open. Enter is named only when it would
/// start a download, and the arrows only when they would change something.
pub(crate) fn hints(field: Field, startable: bool, choices: &[What]) -> &'static [Hint] {
    use KeyClass as K;
    const START: Hint = Hint::acts(&[K::Enter], "Enter: download");
    const FIELD: Hint = Hint::acts(&[K::Up, K::Down], "↑↓: field");
    const CHANGE: Hint = Hint::acts(&[K::Left, K::Right], "← →: change");
    const GLOB: Hint = Hint::acts(&[K::Char], "type: new glob");
    const BACK: Hint = Hint::acts(&[K::Esc], "Esc: back");
    match (field, arrows_change(field, choices), startable) {
        (Field::To, _, true) => const { &[START, FIELD, BACK] },
        (Field::To, _, false) => const { &[FIELD, BACK] },
        (Field::What | Field::Paths | Field::Flatten, true, true) => {
            const { &[START, FIELD, CHANGE, GLOB, BACK] }
        }
        (Field::What | Field::Paths | Field::Flatten, true, false) => {
            const { &[FIELD, CHANGE, GLOB, BACK] }
        }
        (Field::What | Field::Paths | Field::Flatten, false, true) => {
            const { &[START, FIELD, GLOB, BACK] }
        }
        (Field::What | Field::Paths | Field::Flatten, false, false) => {
            const { &[FIELD, GLOB, BACK] }
        }
    }
}
