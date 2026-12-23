//! That the apps agree (ARCHITECTURE.md § What shows that the apps agree):
//! every key class, wherever the keys can be, in every [`State`]. The core
//! brings a state about and says what the key does, from a [`Key`] given to it
//! directly. The app is given the same state, presses the key as its own
//! toolkit has it, and reads [`Facts`] back from what it drew.
//!
//! The terminal's keys are the measure for each app. What an app does otherwise
//! it lists: [`Differs`] for a key, [`Says`] for words. A key that does
//! otherwise and isn't listed fails, and so does an entry that has come to be
//! the same.

use std::ops::Range;
use std::path::Path;

use tokio_util::sync::CancellationToken;

use super::driver::{Driver, Flow, Held, HistoryItem, Input, ResultsRow, Selected, Viewport};
use super::input::{Hint, KEY_CLASSES, KeyClass, Pane};
use super::key::{Key, KeyCode, Modifiers};
use super::line_edit::{Keymap, LineBox, TextAct};
use super::scroll::Wheel;
use super::sheet::{self, Field, Sheet};
use super::start::{self, Start, StartBox, StartFocus, StartViewport, Target, Turn};
use super::state::{App, BoxId, Focus};
use super::status::{self, Fit, StatusWords};
use super::testing::{
    self, Attempted, Chars, Direct, Drive as _, FIXTURE_NOW, Fixture, LOG, StartProbe, at,
    five_dirs, glob_options, park_late_p, phase, refusals_to_open,
};
use crate::cache::Cache;
use crate::connect::Refusal;
use crate::listing::fake::FakeKeyspace;
use crate::listing::parked::Parked;
use crate::run_control::ErrorPolicy;
use crate::session::ListedAt;
use crate::session::history::{Ended, Past, RanAt};

/// Where the keys can be, on either screen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum At {
    Control(Focus),
    Field(Field),
    Start(StartFocus),
}

/// A text box as it is drawn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Text {
    pub value: String,
    /// The character that the cursor is on, while the box shows one.
    pub cursor: Option<usize>,
    /// The characters shown as selected, or as what typing replaces.
    pub selected: Range<usize>,
}

/// What a screen shows, as far as the apps must agree on it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    /// What is shown to have the keys. More than one is a fault of the app's.
    pub keys: Vec<At>,
    /// The text boxes that are there.
    pub texts: Vec<(At, Text)>,
    /// The rows shown as selected: their key, glob or search.
    pub selected: Vec<(At, String)>,
    /// The keys of the rows with a mark.
    pub marked: Vec<String>,
    /// The words of what has some: a field of the sheet, the button, the
    /// sign-in, the line of the options by [`options_value`] and their fields
    /// with choices. Between `‹ ›` when the arrows change them.
    pub values: Vec<(At, String)>,
    /// The status line's left side, where a question is asked, or the start
    /// screen's message.
    pub said: Vec<String>,
    /// Its right side.
    pub beside: String,
    /// The key hints, or why a row could not be marked.
    pub hints: Vec<String>,
}

/// What a person sees after the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Drawn {
    Screen(Box<Facts>),
    /// The app has ended.
    Ended,
}

/// How an app's tests read hints that it shows as one line.
pub fn hints_in(line: &str) -> Vec<String> {
    let hints = line.split(" · ").filter(|hint| !hint.is_empty());
    hints.map(str::to_owned).collect()
}

/// A value between its arrows, if they change it.
pub fn value(words: &str, arrows: bool) -> String {
    if arrows {
        format!("‹ {words} ›")
    } else {
        words.to_owned()
    }
}

/// The words of the line of the options, after whether it shows the fields.
pub fn options_value(words: &str, shown: bool) -> String {
    let mark = if shown { "▾" } else { "▸" };
    format!("{mark} {words}").trim_end().to_owned()
}

/// An app under test.
pub trait Shows {
    fn keymap(&self) -> Keymap;

    /// What its panes have room for.
    fn viewport(&self) -> Viewport;

    /// What its list has room for, which can turn on what else is said.
    fn start_viewport(&self, start: &Start) -> StartViewport;

    /// Show `driver`'s state at [`BUCKET_NOW`], press `key` by the event that
    /// the toolkit has for it, and read what is drawn then.
    fn press(&mut self, driver: Driver<Parked>, key: Key) -> Drawn;

    /// As [`Self::press`], for the start screen, at `testing::START_NOW`.
    fn press_at_start(&mut self, start: Start, key: Key) -> Drawn;
}

/// The time on an open bucket's screen.
pub const BUCKET_NOW: u64 = FIXTURE_NOW;

/// What an app does in place of what the key does in a terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Does {
    /// What the core does with it by the app's own keymap.
    ByItsKeymap,
    /// Nothing, not even what any key does to a question.
    Nothing,
    /// Deletes the text that is selected where the keys are, and is
    /// [`Does::Nothing`] without any.
    Cuts,
    /// Closes the window, as its button does.
    Closes,
}

/// Keys that do something else in an app than in a terminal.
#[derive(Debug, Clone, Copy)]
pub struct Differs {
    /// The row of ARCHITECTURE.md § What differs in the GUI that says why.
    pub row: &'static str,
    pub at: &'static [At],
    pub classes: &'static [KeyClass],
    pub does: Does,
}

/// A hint that an app words in another way than a terminal.
#[derive(Debug, Clone, Copy)]
pub struct Says {
    /// As [`Differs::row`].
    pub row: &'static str,
    /// Where the keys are as it is shown.
    pub at: &'static [At],
    pub terminal: &'static str,
    /// Whether it isn't so after a refusal that names a control that helps.
    pub unless_helped: bool,
    /// Empty when it leaves the hint out.
    pub app: &'static str,
}

/// Declares `State` and `STATES` from one list, so that a new state is run by
/// itself.
macro_rules! states {
    ($($(#[$meta:meta])* $state:ident),* $(,)?) => {
        /// What the screen is in as the key is pressed.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum State {
            $($(#[$meta])* $state),*
        }

        const STATES: &[State] = &[$(State::$state),*];
    };
}

states!(
    /// Nothing is typed and nothing was searched.
    Fresh,
    /// A few rows, the first selected, and the cursor at the glob's end.
    Listed,
    /// More rows and queries than fit, one in the middle selected, and the
    /// cursor inside the glob.
    Scrolled,
    /// The same with the selected rows scrolled out of view.
    LeftOffScreen,
    /// The limit control, with a number that raises it.
    Limit,
    /// It has one that doesn't, with the cursor at its start.
    LimitRefused,
    /// Two files are marked, and the history's selection is on their entry.
    Marked,
    /// The marked files are what is shown.
    MarkedList,
    /// Esc has asked whether to clear them.
    AskedToClear,
    /// A row that is no file could not be marked.
    MarkRefused,
    /// A download runs, whose entry is selected.
    Downloading,
    /// `q` has asked whether to stop it and quit.
    AskedToQuit,
    /// A search goes on.
    Listing,
    ParseError,
    /// As it opens.
    Sheet,
    /// To has been typed in, with the cursor inside it.
    SheetTyped,
    /// To names no directory, so that nothing can start.
    SheetRefused,
    /// As it opens, with its searches read.
    Start,
    /// The cursor is inside the text, and a row in the middle is selected.
    StartTyped,
    /// The selected row is scrolled out of view.
    StartOffScreen,
    Connecting,
    /// The bucket could not be opened.
    Refused,
    /// The history is kept, and has nothing.
    NoSearches,
    /// None is kept, and there is one way to sign in.
    NoHistory,
    /// The options' fields are shown, as they begin.
    Options,
    /// Each was changed, with the cursors inside the texts.
    OptionsTyped,
    /// So they were, and are hidden.
    OptionsChanged,
    /// A bucket is being opened with the fields shown.
    OptionsConnecting,
    /// What refused the bucket leads to the region's field.
    RefusedByRegion,
    /// A row's store is another one than is used now.
    RefusedByPlace,
);

/// The states of a run. The first four have each state once, so that they run
/// side by side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Which {
    /// What was found, and is marked.
    Results,
    /// What a search says of itself.
    Search,
    Download,
    /// The start screen.
    Start,
    /// Those that a system's own keys turn on, for an app that has more than
    /// one system's. The keys are everywhere that they can be, at each end of a
    /// text and inside it, with a selection, with a question and with a mark
    /// that was refused. What else there is on the screen changes no system's
    /// key.
    OfKeys,
}

impl Which {
    fn has(self, state: State) -> bool {
        match self {
            Which::OfKeys => matches!(
                state,
                State::Limit
                    | State::LimitRefused
                    | State::Sheet
                    | State::SheetTyped
                    | State::AskedToQuit
                    | State::MarkRefused
                    | State::StartTyped
                    | State::OptionsTyped
            ),
            Which::Results | Which::Search | Which::Download | Which::Start => {
                state.which() == self
            }
        }
    }
}

impl State {
    fn which(self) -> Which {
        match self {
            State::Fresh
            | State::Listed
            | State::Scrolled
            | State::LeftOffScreen
            | State::Marked
            | State::MarkedList
            | State::AskedToClear
            | State::MarkRefused => Which::Results,
            State::Limit | State::LimitRefused | State::Listing | State::ParseError => {
                Which::Search
            }
            State::Downloading
            | State::AskedToQuit
            | State::Sheet
            | State::SheetTyped
            | State::SheetRefused => Which::Download,
            State::Start
            | State::StartTyped
            | State::StartOffScreen
            | State::Connecting
            | State::Refused
            | State::NoSearches
            | State::NoHistory
            | State::Options
            | State::OptionsTyped
            | State::OptionsChanged
            | State::OptionsConnecting
            | State::RefusedByRegion
            | State::RefusedByPlace => Which::Start,
        }
    }

    /// Everywhere that the keys can be in it.
    fn places(self) -> Vec<At> {
        let controls = |shown: fn(Focus) -> bool| {
            let shown = Focus::ALL.into_iter().filter(move |focus| shown(*focus));
            shown.map(At::Control).collect()
        };
        let on_start = |there: fn(StartFocus) -> bool| {
            let there = StartFocus::ALL
                .into_iter()
                .filter(move |focus| there(*focus));
            there.map(At::Start).collect()
        };
        use StartFocus as F;
        match self {
            State::Fresh
            | State::Listed
            | State::Scrolled
            | State::LeftOffScreen
            | State::Marked
            | State::MarkedList
            | State::Downloading
            | State::Listing
            | State::ParseError => controls(|focus| focus != Focus::Limit),
            State::Limit | State::LimitRefused => controls(|_| true),
            // The question and the refusal go with the next key.
            State::AskedToClear | State::MarkRefused => controls(|focus| focus == Focus::Results),
            // In the box `q` is text.
            State::AskedToQuit => controls(|focus| !matches!(focus, Focus::Pattern | Focus::Limit)),
            State::Sheet | State::SheetTyped | State::SheetRefused => {
                Field::ALL.into_iter().map(At::Field).collect()
            }
            State::Start | State::StartTyped | State::StartOffScreen | State::Refused => {
                on_start(|focus| !matches!(focus, F::Field(_)))
            }
            State::Connecting => {
                // Enter opens nothing from the line of the options.
                on_start(|focus| !matches!(focus, F::Field(_) | F::Options))
            }
            State::NoSearches | State::NoHistory => {
                on_start(|focus| !matches!(focus, F::Field(_) | F::List))
            }
            State::Options | State::OptionsTyped => on_start(|_| true),
            State::OptionsChanged => on_start(|focus| matches!(focus, F::Box | F::Options)),
            State::OptionsConnecting => on_start(|focus| matches!(focus, F::Box | F::Field(_))),
            State::RefusedByRegion | State::RefusedByPlace => {
                on_start(|focus| focus == StartFocus::Box)
            }
        }
    }
}

/// What an app has that a state turns on.
struct Room<'a, A> {
    app: &'a A,
    keymap: Keymap,
    /// Where downloads go.
    dir: &'a Path,
}

/// The core in a state, with what must live as long.
enum Ready {
    Bucket(Box<Direct<Parked>>, CancellationToken),
    Start(Box<Start>, StartProbe, Box<Option<Attempted>>),
}

fn plain(code: KeyCode) -> Key {
    Key::new(code, Modifiers::NONE)
}

impl<A: Shows> Room<'_, A> {
    /// A bucket with these keys, whose queries stop at so many prefixes.
    fn bucket(&self, keys: &[String], limit: usize) -> (Direct<Parked>, CancellationToken) {
        let fake = FakeKeyspace::new(keys.to_vec(), 100);
        let (source, _reached, release) = Parked::new(&fake, |_, _| false);
        (self.over(source, limit), release)
    }

    fn over(&self, source: Parked, limit: usize) -> Direct<Parked> {
        let fixture = Fixture::over(|clock| Cache::new(source, clock));
        let (cache, s3) = (&fixture.cache, &fixture.s3);
        let options = glob_options(limit);
        let policy = ErrorPolicy::KeepGoing;
        let config = testing::config(cache, s3, "bkt", "", options, policy, None);
        let config = testing::with_keymap(config, self.keymap);
        let mut h = Direct::new(fixture, config, self.app.viewport());
        h.destination(self.dir);
        h
    }

    /// The core in `state`, with the keys `at` one of its places.
    async fn ready(&self, state: State, at: At) -> Ready {
        match at {
            At::Control(focus) => self.with_control(state, focus).await,
            At::Field(field) => self.with_field(state, field).await,
            At::Start(focus) => self.with_start(state, focus).await,
        }
    }

    async fn with_control(&self, state: State, focus: Focus) -> Ready {
        let few = ["d/held-1", "d/held-2", "d/sub/x", "e/x"].map(str::to_owned);
        const MANY: usize = 10_000;
        let (mut h, release) = match state {
            State::Scrolled | State::LeftOffScreen => {
                let keys: Vec<String> = (0..60).map(|i| format!("p/{i:03}")).collect();
                self.bucket(&keys, MANY)
            }
            State::Limit | State::LimitRefused => self.bucket(&five_dirs(), 2),
            State::Listing => {
                let keys = (0..10).map(|i| format!("p/{i}"));
                let fake = FakeKeyspace::new(keys, 1);
                let (source, _reached, release) = Parked::new(&fake, park_late_p);
                (self.over(source, MANY), release)
            }
            _ => self.bucket(&few, MANY),
        };
        match state {
            State::Fresh => {}
            State::Listed => h.search("d/**").await,
            State::Scrolled | State::LeftOffScreen => {
                // From the log, since a search costs the most of a state.
                let past = (0..8).map(|i| Past {
                    glob: format!("p/0{i}*"),
                    matches: 10,
                    ended: Ended::Complete,
                    ran_at: RanAt::from_clock(at(BUCKET_NOW)),
                });
                h.feed(Input::Past(past.collect()));
                h.search("p/**").await;
                for code in [KeyCode::Left, KeyCode::Left] {
                    h.press(code).await;
                }
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Down).await;
                h.press(KeyCode::Down).await;
                h.focus_on(Focus::Results).await;
                for _ in 0..12 {
                    h.press(KeyCode::Down).await;
                }
            }
            State::Limit => {
                h.search("*/x").await;
                assert!(h.app().limit_box().is_some());
            }
            State::LimitRefused => {
                h.search("*/x").await;
                h.focus_on(Focus::Limit).await;
                h.clear_line().await;
                h.press(KeyCode::Char('1')).await;
                h.press(KeyCode::Left).await;
            }
            State::Marked | State::MarkedList | State::AskedToClear => {
                h.search("d/**").await;
                h.focus_on(Focus::Results).await;
                h.press(KeyCode::Char(' ')).await;
                h.press(KeyCode::Char(' ')).await;
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Home).await;
                if state == State::MarkedList {
                    h.show_marked().await;
                }
            }
            State::MarkRefused => {
                h.search("d/*").await;
                h.focus_on(Focus::Results).await;
                h.press(KeyCode::End).await;
                h.press(KeyCode::Char(' ')).await;
                assert!(h.app().view().mark_refused().is_some());
            }
            State::Downloading | State::AskedToQuit => {
                h.search("d/held*").await;
                h.open_sheet().await;
                h.start().await;
            }
            State::Listing => {
                h.issue("p/**").await;
                h.step_until(|h| h.row_keys().len() == testing::PARK_AT)
                    .await;
                assert_eq!(phase(&h), "Running");
            }
            State::ParseError => h.search("d[").await,
            State::Sheet
            | State::SheetTyped
            | State::SheetRefused
            | State::Start
            | State::StartTyped
            | State::StartOffScreen
            | State::Connecting
            | State::Refused
            | State::NoSearches
            | State::NoHistory
            | State::Options
            | State::OptionsTyped
            | State::OptionsChanged
            | State::OptionsConnecting
            | State::RefusedByRegion
            | State::RefusedByPlace => unreachable!("{state:?} has no control"),
        }
        h.focus_on(focus).await;
        match state {
            State::LeftOffScreen => {
                for pane in [Pane::Results, Pane::History] {
                    let wheel = Wheel::Down(100);
                    h.feed(Input::Wheel { pane, wheel });
                    assert!(h.app().view().scroll(pane).off_screen(), "{pane:?}");
                }
            }
            State::AskedToClear => drop(h.press(KeyCode::Esc).await),
            State::AskedToQuit => drop(h.press(KeyCode::Char('q')).await),
            _ => {}
        }
        let asked = h.app().view().asked().is_some();
        let asks = matches!(state, State::AskedToClear | State::AskedToQuit);
        assert_eq!(asked, asks, "{state:?}");
        Ready::Bucket(Box::new(h), release)
    }

    async fn with_field(&self, state: State, field: Field) -> Ready {
        let keys = ["d/held-1", "d/held-2"].map(str::to_owned);
        let (mut h, release) = self.bucket(&keys, 10_000);
        h.search("d/*").await;
        h.open_sheet().await;
        match state {
            State::SheetTyped => {
                h.choose(Field::To, 0).await;
                // More of the same path, or a download would go elsewhere.
                for code in [KeyCode::End, KeyCode::Char('x'), KeyCode::Left] {
                    h.press(code).await;
                }
            }
            State::SheetRefused => {
                h.choose(Field::To, 0).await;
                h.clear_line().await;
            }
            _ => assert_eq!(state, State::Sheet),
        }
        h.choose(field, 0).await;
        let refused = testing::plan_refusal(&h).is_some();
        assert_eq!(refused, state == State::SheetRefused, "{state:?}");
        Ready::Bucket(Box::new(h), release)
    }

    /// As the app does after whatever changes its list's room.
    fn resize(&self, start: &mut Start) {
        let viewport = self.app.start_viewport(start);
        start.apply(start::Input::Viewport(viewport));
    }

    async fn with_start(&self, state: State, focus: StartFocus) -> Ready {
        let (history, log) = match state {
            State::NoSearches => (true, ""),
            State::NoHistory => (false, ""),
            _ => (true, LOG),
        };
        let unsigned_only = state == State::NoHistory;
        let (mut start, mut probe) = testing::start(
            history,
            unsigned_only,
            self.keymap,
            StartViewport::default(),
        );
        probe.read(&mut start, log, &["home", "work"]).await;
        self.resize(&mut start);
        let mut attempt = None;
        match state {
            State::Start | State::NoSearches | State::NoHistory => {}
            State::StartTyped => {
                give(&mut start, "logs");
                for code in [KeyCode::Left, KeyCode::Left, KeyCode::Down, KeyCode::Down] {
                    press_start(&mut start, plain(code));
                }
            }
            State::StartOffScreen => {
                start.apply(start::Input::Wheel(Wheel::Down(100)));
                assert!(start.scroll().off_screen());
            }
            State::Connecting => give(&mut start, "logs"),
            State::Options | State::OptionsConnecting => {
                give(&mut start, "logs");
                start.apply(start::Input::Click(Target::Options));
            }
            State::OptionsTyped | State::OptionsChanged => {
                start.apply(start::Input::Click(Target::Options));
                for (text_box, text) in [
                    (StartBox::Endpoint, "http://minio:9000"),
                    (StartBox::Region, "garage"),
                    (StartBox::Delimiter, "|"),
                ] {
                    let act = TextAct::Replace {
                        range: 0..99,
                        text: text.to_owned(),
                    };
                    start.apply(start::Input::Text(text_box, act));
                    press_start(&mut start, plain(KeyCode::Left));
                    press_start(&mut start, plain(KeyCode::Left));
                }
                for field in [start::Field::BucketIn, start::Field::CrossDelim] {
                    start.apply(start::Input::Click(Target::Turn(field, Turn::Previous)));
                }
                if state == State::OptionsChanged {
                    start.apply(start::Input::Click(Target::Options));
                }
            }
            State::Refused | State::RefusedByRegion | State::RefusedByPlace => {
                give(&mut start, "logs");
                press_start(&mut start, plain(KeyCode::Enter));
                let refused = refusals_to_open().iter().position(|refusal| match state {
                    State::RefusedByRegion => *refusal == Refusal::WrongRegion,
                    State::RefusedByPlace => matches!(refusal, Refusal::OtherEndpoint { .. }),
                    // Another choice of the control helps.
                    _ => matches!(refusal, Refusal::NoCredentials { .. }),
                });
                probe.attempted().unwrap().refuse(refused.unwrap());
                let answered = start.next_input().await;
                start.apply(answered);
                assert!(!status::start_message(&start, &Chars(1), 200).is_empty());
                self.resize(&mut start);
            }
            _ => unreachable!("{state:?} is not of the start screen"),
        }
        while start.focus() != focus {
            press_start(&mut start, plain(KeyCode::BackTab));
        }
        if matches!(state, State::Connecting | State::OptionsConnecting) {
            press_start(&mut start, plain(KeyCode::Enter));
            attempt = Some(probe.attempted().unwrap());
        }
        assert_eq!(start.focus(), focus, "{state:?}");
        Ready::Start(Box::new(start), probe, Box::new(attempt))
    }
}

fn press_start(start: &mut Start, key: Key) -> start::Flow {
    let held = Held::No;
    start.apply(start::Input::Key { key, held })
}

/// Type `text` into the box, which has the keys.
fn give(start: &mut Start, text: &str) {
    for c in text.chars() {
        press_start(start, plain(KeyCode::Char(c)));
    }
}

// ---------------------------------------------------------------------
// What is expected
// ---------------------------------------------------------------------

/// A width that every line has room in.
const WIDE: usize = 100_000;

fn text_of(text: &LineBox, has_keys: bool) -> Text {
    Text {
        value: text.value().to_owned(),
        cursor: has_keys.then(|| text.cursor()),
        selected: shown_range(text.selection()),
    }
}

/// What deletes the selection of `text`, if it has one.
fn cut(text: &LineBox) -> Option<TextAct> {
    let range = text.selection();
    (!range.is_empty()).then(|| TextAct::Replace {
        range,
        text: String::new(),
    })
}

/// Nothing selected is the same wherever the cursor is.
fn shown_range(range: Range<usize>) -> Range<usize> {
    if range.is_empty() { 0..0 } else { range }
}

/// The hints' words where the keys are `at`, as `says` has the app word them.
/// `helped` is whether a refusal names a control that helps.
fn hints_of(hints: &[Hint], at: At, helped: bool, says: &[Says]) -> Vec<String> {
    let mut words = Vec::new();
    for hint in hints {
        let other = says
            .iter()
            .filter(|it| !(helped && it.unless_helped))
            .find(|it| it.terminal == hint.words && it.at.contains(&at));
        words.extend(hints_in(other.map_or(hint.words, |it| it.app)));
    }
    words
}

fn facts_of(app: &App, now: ListedAt, says: &[Says]) -> Facts {
    let view = app.view();
    let keys = match app.sheet() {
        Some(sheet) => At::Field(sheet.field()),
        None => At::Control(app.focus()),
    };
    let boxes = [
        (BoxId::Pattern, At::Control(Focus::Pattern)),
        (BoxId::Limit, At::Control(Focus::Limit)),
        (BoxId::To, At::Field(Field::To)),
    ];
    let texts = boxes.into_iter().filter_map(|(id, at)| {
        let mut text = text_of(app.text_box(id)?, app.box_with_keys() == Some(id));
        if id == BoxId::To && app.sheet().is_some_and(Sheet::untouched) {
            text.selected = shown_range(0..text.value.chars().count());
        }
        Some((at, text))
    });
    let selected = [Pane::Results, Pane::History]
        .into_iter()
        .filter_map(|pane| {
            let focus = match pane {
                Pane::Results => Focus::Results,
                Pane::History => Focus::History,
            };
            let scroll = view.scroll(pane);
            if !app.has_keys(focus) || scroll.off_screen() {
                return None;
            }
            let words = match pane {
                Pane::Results => view.results_row(scroll.selected())?.key().to_owned(),
                Pane::History => match view.history_item(scroll.selected())? {
                    HistoryItem::Marked => status::marked_words(view.marks().total()),
                    HistoryItem::Query(entry) => entry.glob().to_owned(),
                },
            };
            Some((At::Control(focus), words))
        });
    // The states with marks have room for all their rows.
    let rows = (0..view.results_len()).filter(|_| app.sheet().is_none());
    let rows = rows.filter_map(|index| view.results_row(index).map(ResultsRow::key));
    let marked = rows.filter(|key| view.marks().contains(key));
    let values = app.sheet().into_iter().flat_map(|sheet| {
        let words = [
            (Field::What, sheet::what_words(sheet, view)),
            (Field::Paths, sheet.paths_words().to_owned()),
            (Field::Flatten, sheet.flatten_words().to_owned()),
        ];
        words.map(|(field, words)| {
            let arrows = sheet.arrows_change(field, view);
            (At::Field(field), value(&words, arrows))
        })
    });
    let line = status::line(app, now);
    let StatusWords { left, right } = status::words(&line, &Chars(1), WIDE);
    let right: String = right.into_iter().map(|said| said.words).collect();
    let hints = match view.mark_refused() {
        Some(refusal) => hints_in(status::mark_refusal_words(refusal)),
        None => hints_of(status::current_hints(app), keys, false, says),
    };
    Facts {
        keys: vec![keys],
        texts: texts.collect(),
        selected: selected.collect(),
        marked: marked.map(str::to_owned).collect(),
        values: values.collect(),
        said: vec![left.words],
        beside: right.trim().to_owned(),
        hints,
    }
}

fn start_facts(start: &Start, says: &[Says]) -> Facts {
    let keys = StartFocus::ALL.into_iter().filter(|at| start.has_keys(*at));
    let shown = start.shows_fields();
    let fields = start::Field::ALL.into_iter().filter(|_| shown);
    let boxes = fields.clone().filter_map(|field| {
        let text_box = field.text_box()?;
        Some((text_box, StartFocus::Field(field)))
    });
    let boxes = std::iter::once((StartBox::Bucket, StartFocus::Box)).chain(boxes);
    let texts = boxes.map(|(text_box, at)| {
        let has_keys = start.box_with_keys() == Some(text_box);
        (At::Start(at), text_of(start.text_of(text_box), has_keys))
    });
    let (options, _changed) = status::options_words(start, &Chars(1), WIDE);
    let mut values = vec![
        (
            At::Start(StartFocus::Button),
            status::action_words(start.action()).to_owned(),
        ),
        (
            At::Start(StartFocus::SignIn),
            value(
                &status::sign_in_words(start, &Chars(1), WIDE),
                start.sign_in_changes(),
            ),
        ),
        (
            At::Start(StartFocus::Options),
            options_value(&options, shown),
        ),
    ];
    for field in fields.filter(|field| field.text_box().is_none()) {
        let words = value(status::field_words(start, field), true);
        values.push((At::Start(StartFocus::Field(field)), words));
    }
    let scroll = start.scroll();
    // While the row is being opened, too.
    let selected = start.focus() == StartFocus::List && !scroll.off_screen();
    let row = start.row(scroll.selected()).filter(|_| selected);
    let said = status::start_message(start, &Chars(1), WIDE);
    Facts {
        keys: keys.map(At::Start).collect(),
        texts: texts.collect(),
        selected: row
            .map(|row| (At::Start(StartFocus::List), row.text()))
            .into_iter()
            .collect(),
        marked: Vec::new(),
        values,
        said: said.into_iter().map(|said| said.words).collect(),
        beside: String::new(),
        hints: hints_of(
            &status::start_hints(start),
            At::Start(start.focus()),
            start.remedy().is_some(),
            says,
        ),
    }
}

impl<A: Shows> Room<'_, A> {
    /// What `ready` has once `does` is done with `key`.
    fn after(&self, ready: Ready, key: Key, does: Does, says: &[Says]) -> Drawn {
        match ready {
            Ready::Bucket(mut h, _release) => {
                let input = match does {
                    Does::ByItsKeymap => Some(Input::Key {
                        key,
                        held: Held::No,
                        selected: Selected::Nothing,
                    }),
                    Does::Nothing => None,
                    Does::Cuts => {
                        let app = h.app();
                        let in_box = app.box_with_keys();
                        let in_box = in_box.and_then(|id| Some((id, app.text_box(id)?)));
                        in_box.and_then(|(text_box, text)| {
                            let act = cut(text)?;
                            Some(Input::Text { text_box, act })
                        })
                    }
                    Does::Closes => Some(Input::Close),
                };
                match input.map(|input| h.driver.apply(input)) {
                    Some(Flow::Quit) => Drawn::Ended,
                    None | Some(Flow::Continue | Flow::Copy(_)) => {
                        Drawn::Screen(Box::new(facts_of(h.app(), at(BUCKET_NOW), says)))
                    }
                }
            }
            Ready::Start(mut start, _probe, _attempt) => {
                let flow = match does {
                    Does::ByItsKeymap => press_start(&mut start, key),
                    Does::Nothing => start::Flow::Continue,
                    Does::Cuts => {
                        let text_box = start.box_with_keys();
                        let act = text_box.and_then(|it| Some((it, cut(start.text_of(it))?)));
                        match act {
                            Some((it, act)) => start.apply(start::Input::Text(it, act)),
                            None => start::Flow::Continue,
                        }
                    }
                    Does::Closes => start.apply(start::Input::Close),
                };
                match flow {
                    start::Flow::Quit => Drawn::Ended,
                    start::Flow::Continue
                    | start::Flow::Copy(_)
                    | start::Flow::LendTerminal
                    | start::Flow::Open(_)
                    | start::Flow::Fail(_) => {
                        self.resize(&mut start);
                        Drawn::Screen(Box::new(start_facts(&start, says)))
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------
// The run
// ---------------------------------------------------------------------

/// Every class once. Two only say where the cursor is as their key is pressed,
/// and that is the states' to say.
fn classes() -> impl Iterator<Item = KeyClass> {
    let by_place = |class| matches!(class, KeyClass::RightNotAtEnd | KeyClass::LeftNotAtStart);
    let mut keys = Vec::new();
    for class in KEY_CLASSES.iter().filter(|class| !by_place(**class)) {
        assert!(
            !keys.contains(&class.example()),
            "{class:?} is run as another"
        );
        keys.push(class.example());
    }
    KEY_CLASSES
        .iter()
        .copied()
        .filter(move |class| !by_place(*class))
}

/// Each key that `differs` lists.
fn listed(differs: &[Differs]) -> impl Iterator<Item = (&Differs, At, KeyClass)> {
    differs.iter().flat_map(|entry| {
        let at = entry.at.iter();
        at.flat_map(move |at| entry.classes.iter().map(move |class| (entry, *at, *class)))
    })
}

/// Run every case of `which` in `app`, with downloads that go to `dir`. It
/// panics with each case where the app shows something else than the core has.
pub async fn agrees(
    app: &mut impl Shows,
    dir: &Path,
    which: Which,
    differs: &[Differs],
    says: &[Says],
) {
    let mut wrong: Vec<String> = Vec::new();
    let mut probes = Vec::new();
    for &state in STATES.iter().filter(|state| which.has(**state)) {
        for at in state.places() {
            for class in classes() {
                let key = class.example();
                let entry = listed(differs).find(|it| (it.1, it.2.example()) == (at, key));
                let keymap = app.keymap();
                let (keymap_of_it, does) = match entry {
                    Some((entry, _, _)) => (keymap, entry.does),
                    None => (Keymap::Terminal, Does::ByItsKeymap),
                };
                let room = |keymap| Room {
                    app: &*app,
                    keymap,
                    dir,
                };
                let measure = room(keymap_of_it);
                let ready = measure.ready(state, at).await;
                let want = measure.after(ready, key, does, says);
                let ready = room(keymap).ready(state, at).await;
                let drawn = match ready {
                    Ready::Bucket(h, _release) => app.press(h.driver, key),
                    Ready::Start(start, probe, attempt) => {
                        // An attempt whose answer is dropped panics, and an app
                        // may keep the screen until it is shown another.
                        probes.push((probe, attempt));
                        app.press_at_start(*start, key)
                    }
                };
                if drawn != want {
                    wrong.push(format!(
                        "{class:?} at {at:?} in {state:?}:\n  want {want:?}\n  drew {drawn:?}"
                    ));
                }
            }
        }
    }
    // Each has its case on its first line. A few are enough whole.
    let count = wrong.len();
    let shown = wrong.iter().enumerate().map(|(i, it)| match i {
        0..6 => it.as_str(),
        _ => it.lines().next().unwrap_or_default(),
    });
    let shown: Vec<&str> = shown.collect();
    assert!(count == 0, "{count} wrong:\n{}", shown.join("\n"));
}

/// That each key and hint which is listed as another than a terminal's is one,
/// in some state: an entry can't outlive its difference.
pub async fn still_differ(app: &impl Shows, dir: &Path, differs: &[Differs], says: &[Says]) {
    let room = |keymap| Room { app, keymap, dir };
    let (terminal, own) = (room(Keymap::Terminal), room(app.keymap()));
    let mut same = Vec::new();
    let mut seen: Vec<(At, KeyClass)> = Vec::new();
    for (entry, at, class) in listed(differs) {
        if seen.contains(&(at, class)) {
            same.push(format!("{class:?} at {at:?} is listed twice"));
        }
        seen.push((at, class));
        let key = class.example();
        let mut differ = false;
        for &state in STATES.iter().filter(|state| state.places().contains(&at)) {
            let ready = terminal.ready(state, at).await;
            let in_a_terminal = terminal.after(ready, key, Does::ByItsKeymap, &[]);
            let ready = own.ready(state, at).await;
            // The hints' words are the other list's.
            let mut both = [in_a_terminal, own.after(ready, key, entry.does, &[])];
            for drawn in &mut both {
                if let Drawn::Screen(facts) = drawn {
                    facts.hints.clear();
                }
            }
            differ = both[0] != both[1];
            if differ {
                break;
            }
        }
        if !differ {
            same.push(format!("{class:?} at {at:?} under {:?}", entry.row));
        }
    }
    for it in says {
        for &at in it.at {
            let mut is_said = false;
            for &state in STATES.iter().filter(|state| state.places().contains(&at)) {
                let hints = match terminal.ready(state, at).await {
                    Ready::Bucket(h, _release) => status::current_hints(h.app()).to_vec(),
                    Ready::Start(start, _probe, _attempt) => status::start_hints(&start),
                };
                is_said = is_said || hints.iter().any(|hint| hint.words == it.terminal);
            }
            if !is_said || it.app == it.terminal {
                same.push(format!("{:?} at {at:?} under {:?}", it.terminal, it.row));
            }
        }
    }
    assert!(same.is_empty(), "no difference: {same:#?}");
}

/// An app's measure has a mark for a control character and one for a character
/// without a width, so that a cut line shows that they are there.
pub fn shows_every_character(fit: &dyn Fit) {
    let hidden = ["\u{7}", "\u{200B}"];
    let symbols = fit.symbols(&format!("a{}b{}c", hidden[0], hidden[1]));
    assert_eq!(symbols.len(), 5, "{symbols:?}");
    for symbol in &symbols {
        assert!(fit.width(symbol) > 0, "{symbol:?}");
        assert!(!hidden.contains(&symbol.as_str()), "{symbol:?}");
    }
}
