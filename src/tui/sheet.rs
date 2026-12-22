//! The download sheet: what a download takes and where it goes
//! (ARCHITECTURE.md § TUI § Downloading § The sheet).
//!
//! [`plan`] is the one decider for what a start would do, or why it can't:
//! the sheet draws it, and Enter starts it. [`handle_key`] is the one
//! decider for a key in the sheet. [`refusal_words`] words every refusal,
//! [`set_words`] what the matches are, and [`destination`] reads the To box.

use std::path::{Path, PathBuf};

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tui_input::InputRequest;

use super::downloads::SetOf;
use super::driver::{Matched, Outcome, PhaseView, QueryView, Rows, RowsState};
use super::input::{Hint, KeyClass};
use super::line_edit::{LineBox, request};
use crate::download::{CommonDir, KeyRefusal, local_path, prefix_to_strip};
use crate::glob_matcher::PrefixResult;
use crate::{PathMode, S3Object};

/// What the sheet opens with: the last started download's.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SheetSettings {
    to: String,
    paths: PathMode,
    flatten: bool,
}

impl Default for SheetSettings {
    fn default() -> Self {
        SheetSettings {
            to: ".".to_owned(),
            paths: PathMode::FromFirstGlob,
            flatten: false,
        }
    }
}

#[cfg(test)]
impl SheetSettings {
    pub(super) fn set_to(&mut self, to: &str) {
        to.clone_into(&mut self.to);
    }
}

/// The sheet's fields, top to bottom.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Field {
    What,
    To,
    Paths,
    Flatten,
}

impl Field {
    pub(crate) const ALL: [Field; 4] = [Field::What, Field::To, Field::Paths, Field::Flatten];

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

    pub(crate) fn label(self) -> &'static str {
        match self {
            Field::What => "What",
            Field::To => "To",
            Field::Paths => "Paths",
            Field::Flatten => "Flatten",
        }
    }
}

/// Which matches to take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum What {
    /// The matches there are.
    Matched,
    /// Those, and the ones the listing still finds.
    WithLater,
    /// The results' selected row.
    Row,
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
pub(crate) struct Sheet {
    field: Field,
    /// Read it through [`Sheet::what`].
    what: What,
    to: LineBox,
    /// To holds the text it opened with, which the first character typed
    /// replaces.
    untouched: bool,
    paths: PathMode,
    flatten: bool,
}

impl Sheet {
    pub(super) fn open(settings: &SheetSettings) -> Self {
        let SheetSettings { to, paths, flatten } = settings;
        let mut text = LineBox::default();
        text.replace(to.clone());
        Sheet {
            field: Field::What,
            what: What::Matched,
            to: text,
            untouched: true,
            paths: *paths,
            flatten: *flatten,
        }
    }

    pub(crate) fn field(&self) -> Field {
        self.field
    }

    /// What is chosen: once the listing has ended, what it found is all
    /// that later matches could have added.
    pub(crate) fn what(&self, listing: Listing) -> What {
        match (self.what, listing) {
            (What::WithLater, Listing::No) => What::Matched,
            (what, Listing::Yes | Listing::No) => what,
        }
    }

    pub(crate) fn to(&self) -> &LineBox {
        &self.to
    }

    pub(crate) fn untouched(&self) -> bool {
        self.untouched
    }

    pub(crate) fn paths_words(&self) -> &'static str {
        match self.paths {
            PathMode::FromFirstGlob | PathMode::G => "from first glob",
            PathMode::Absolute | PathMode::Abs => "absolute",
            PathMode::Shortest | PathMode::S => "shortest",
        }
    }

    pub(crate) fn flatten_words(&self) -> &'static str {
        if self.flatten { "yes" } else { "no" }
    }

    /// Change the field's value to the next or the previous.
    fn change(&mut self, step: Step, listing: Listing) {
        match self.field {
            Field::What => {
                let offered: &[What] = match listing {
                    Listing::Yes => &[What::Matched, What::WithLater, What::Row],
                    Listing::No => &[What::Matched, What::Row],
                };
                self.what = step.from(offered, self.what(listing));
            }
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
    fn edit_to(&mut self, key: &KeyEvent) {
        let Some(edit) = request(key) else {
            return;
        };
        if self.untouched && matches!(edit, InputRequest::InsertChar(_)) {
            self.to.replace(String::new());
        }
        self.untouched = false;
        self.to.apply(key);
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

/// What a start would take of the query's matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlannedSet {
    Fixed(SetOf),
    /// The matches there are, and the later ones as they arrive.
    Growing,
}

impl PlannedSet {
    /// What the sheet's choice is of the current query's matches.
    pub(crate) fn of(sheet: &Sheet, view: &QueryView) -> Self {
        let listing = Listing::of(view);
        match sheet.what(listing) {
            What::Row => PlannedSet::Fixed(SetOf::Row),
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
/// choice to take them has. `None` for the row, whose name is its key.
pub(crate) fn set_words(set: PlannedSet) -> (Option<&'static str>, Option<&'static str>) {
    match set {
        PlannedSet::Fixed(SetOf::Whole) => (None, Some("all matches")),
        PlannedSet::Fixed(SetOf::SoFar) => (Some("still listing"), Some("matches so far")),
        PlannedSet::Fixed(SetOf::Incomplete) => (Some("listing incomplete"), Some("matches found")),
        PlannedSet::Fixed(SetOf::ListingStopped) => {
            (Some("listing stopped early"), Some("matches found"))
        }
        PlannedSet::Fixed(SetOf::Row) => (None, None),
        PlannedSet::Growing => (
            Some("later matches join until you run another glob"),
            Some("all, with later matches"),
        ),
    }
}

/// The objects a plan takes.
#[derive(Debug, Clone, Copy)]
enum Objects<'a> {
    /// The objects among these.
    All(&'a [PrefixResult]),
    One(&'a S3Object),
}

/// What Enter would start. Making one costs the same for any number of
/// matches.
#[derive(Debug)]
pub(crate) struct Plan<'a> {
    glob: &'a str,
    objects: Objects<'a>,
    strip: String,
    to: PathBuf,
    flatten: bool,
    total: Matched,
    set: PlannedSet,
    settings: SheetSettings,
}

impl Plan<'_> {
    pub(crate) fn total(&self) -> Matched {
        self.total
    }

    pub(crate) fn set(&self) -> PlannedSet {
        self.set
    }

    /// Where the first `n` objects go, or why one can't be downloaded.
    pub(crate) fn preview(&self, n: usize) -> Vec<Result<PathBuf, KeyRefusal>> {
        let path = |object: &S3Object| local_path(&self.to, &object.key, &self.strip, self.flatten);
        match self.objects {
            Objects::All(items) => objects(items).take(n).map(path).collect(),
            Objects::One(object) => [object].into_iter().take(n).map(path).collect(),
        }
    }

    /// The request to start this. The only way to make one, so what starts
    /// is what the sheet showed.
    pub(super) fn take(self) -> StartRequest {
        let Plan {
            glob,
            objects: from,
            strip,
            to,
            flatten,
            total,
            set,
            settings,
        } = self;
        StartRequest(Request {
            glob: glob.to_owned(),
            objects: match from {
                Objects::All(items) => objects(items).cloned().collect(),
                Objects::One(object) => vec![object.clone()],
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
            glob: String::new(),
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
    pub(super) glob: String,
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
pub(crate) enum StartRefusal {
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
pub(crate) fn plan<'a>(sheet: &Sheet, view: &'a QueryView) -> Result<Plan<'a>, StartRefusal> {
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
    let set = PlannedSet::of(sheet, view);
    let shortest = matches!(sheet.paths, PathMode::Shortest | PathMode::S);
    if set == PlannedSet::Growing && shortest {
        return Err(StartRefusal::ShortestNeedsAll);
    }
    let strip = |common| prefix_to_strip(rows.literal_lead(), sheet.paths, common);
    let (objects, total, strip) = match (set, selected) {
        (PlannedSet::Fixed(SetOf::Row), PrefixResult::Prefix(_)) => {
            return Err(StartRefusal::RowIsPrefix);
        }
        (PlannedSet::Fixed(SetOf::Row), PrefixResult::Object(object)) => {
            let mut total = Matched::default();
            total.add(std::slice::from_ref(selected));
            let mut common = CommonDir::default();
            common.add(&object.key);
            (Objects::One(object), total, strip(&common))
        }
        (
            PlannedSet::Growing
            | PlannedSet::Fixed(
                SetOf::Whole | SetOf::SoFar | SetOf::Incomplete | SetOf::ListingStopped,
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
    let to = destination(sheet.to.value()).ok_or(StartRefusal::NoDestination)?;
    Ok(Plan {
        glob: rows.pattern(),
        objects,
        strip,
        to,
        flatten: sheet.flatten,
        total,
        set,
        settings: SheetSettings {
            to: sheet.to.value().to_owned(),
            paths: sheet.paths,
            flatten: sheet.flatten,
        },
    })
}

/// The key of the row that What can select.
pub(crate) fn row_key(view: &QueryView) -> Option<&str> {
    match current_rows(view)?.selected()? {
        PrefixResult::Object(object) => Some(&object.key),
        PrefixResult::Prefix(prefix) => Some(prefix),
    }
}

/// Why a download can't start, and what to do about it.
pub(crate) fn refusal_words(refusal: &StartRefusal) -> String {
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
        StartRefusal::ShortestNeedsAll => {
            "shortest is known only when the listing ends: wait, or take the matches so far"
                .to_owned()
        }
        StartRefusal::BadGlob { message } => format!(
            "parse error: {}",
            message.lines().next().unwrap_or_default()
        ),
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
    /// Close it.
    Close,
    /// Close it and start this.
    Start(StartRequest),
    /// Close it and type the key into the pattern box.
    Type,
    Quit,
}

/// Apply `key` to the sheet, whose query is `listing` or not and whose
/// `plan` is as drawn (ARCHITECTURE.md § TUI § Downloading § Keys in the
/// sheet has the table).
pub(crate) fn handle_key(
    sheet: &mut Sheet,
    listing: Listing,
    plan: Result<Plan, StartRefusal>,
    key: KeyEvent,
) -> SheetOutcome {
    if key.kind != KeyEventKind::Press {
        return SheetOutcome::Stay;
    }
    if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return SheetOutcome::Quit;
    }
    match (sheet.field, key.code) {
        (_, KeyCode::Esc) => return SheetOutcome::Close,
        (_, KeyCode::Enter) => {
            // The sheet already shows why it can't.
            if let Ok(plan) = plan {
                return SheetOutcome::Start(plan.take());
            }
        }
        (_, KeyCode::Tab | KeyCode::Down) => sheet.field = sheet.field.next(),
        (_, KeyCode::BackTab | KeyCode::Up) => sheet.field = sheet.field.prev(),
        (Field::To, _) => sheet.edit_to(&key),
        (_, KeyCode::Left) => sheet.change(Step::Previous, listing),
        (_, KeyCode::Right) => sheet.change(Step::Next, listing),
        (_, KeyCode::Char(c)) if (key.modifiers - KeyModifiers::SHIFT).is_empty() => {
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
/// start a download.
pub(crate) fn hints(field: Field, startable: bool) -> &'static [Hint] {
    use KeyClass as K;
    const START: Hint = Hint::acts(&[K::Enter], "Enter: download");
    const FIELD: Hint = Hint::acts(&[K::Up, K::Down], "↑↓: field");
    const CHANGE: Hint = Hint::acts(&[K::Left, K::Right], "← →: change");
    const GLOB: Hint = Hint::acts(&[K::Char], "type: new glob");
    const BACK: Hint = Hint::acts(&[K::Esc], "Esc: back");
    match (field, startable) {
        (Field::To, true) => const { &[START, FIELD, BACK] },
        (Field::To, false) => const { &[FIELD, BACK] },
        (Field::What | Field::Paths | Field::Flatten, true) => {
            const { &[START, FIELD, CHANGE, GLOB, BACK] }
        }
        (Field::What | Field::Paths | Field::Flatten, false) => {
            const { &[FIELD, CHANGE, GLOB, BACK] }
        }
    }
}
