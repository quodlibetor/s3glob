//! The start screen: where a bucket is chosen and opened, in the TUI when it is
//! given none, and in a window always (ARCHITECTURE.md § The start screen).
//!
//! [`Start`] is the whole screen, as a `Driver` is of the one after it: an app
//! polls [`Start::poll_input`], gives [`Start::apply`] what that and the person
//! say, and draws. [`handle_key`] is the one decider for what a key does, and
//! [`Start::apply`] for what everything does to the state. Whether a bucket
//! opens is `connect::checked`'s, which buckets there are `connect::buckets`',
//! and the words are `status`'s.

use std::future::Future as _;
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::time::{Instant, Interval, MissedTickBehavior};

use super::driver::{DOUBLE_CLICK, Held};
use super::help::{self, HelpClick, HelpDoes, HelpTab};
use super::input::{at_end, at_start, leaves_box, selection_move};
use super::key::{Key, KeyCode, Modifiers};
use super::line_edit::{Applied, Edit, Keymap, LineBox, TextAct, request};
use super::scroll::{Height, Move, Scroll, Wheel};
use crate::connect::{
    self, Access, Asked, Buckets, Connected, Profiles, Refusal, Refused, RegionFrom, Tried, Wanted,
    WantedBuckets,
};
use crate::options::{GlobalOpts, pattern_text, split_pattern};
use crate::query_log::{self, Saved};
use crate::retry::Retrier;
use crate::run_control::{ErrorPolicy, Lost, RunControl};
use crate::spawn::spawn_until_cancelled;
use crate::waits::Reason;

mod fields;
mod flow;
mod listed;

pub(crate) use fields::{Addressing, Fields};
pub use fields::{Field, StartBox};
pub use flow::{flow, least_endpoint};
pub(crate) use listed::Listed;

/// How often the seconds and the rows' ages are drawn anew.
const TICK: Duration = Duration::from_secs(1);

/// What a [`Start`] starts from.
pub struct StartConfig {
    pub opts: GlobalOpts,
    /// By the options, `connect::new_retrier`: what the bucket that opens goes
    /// through. The program keeps it too, for its summary.
    pub retrier: Retrier,
    /// The query log, `query_log::path`; `None` keeps no history across runs.
    pub log: Option<PathBuf>,
    /// Whose keys edit the text. `Terminal` also says that the app runs in one,
    /// which a `credential_process` that asks for something then needs.
    pub keymap: Keymap,
    /// A text that is opened at once, as if it had been typed and entered: an
    /// argument.
    pub first: Option<String>,
}

/// What the program was given for its start screens.
#[derive(Clone)]
struct Given {
    /// As the flags and variables have them. A bucket's own have the fields'
    /// settings over them.
    opts: GlobalOpts,
    retrier: Retrier,
    log: Option<PathBuf>,
    keymap: Keymap,
}

/// What a start screen is made again from, once its bucket is left
/// ([`Start::again`]). It is never made of a bucket's own options or settings: an
/// endpoint that a row brought would look like the person's own.
pub struct Kept {
    given: Given,
    access: Access,
    chosen: Access,
    /// Whole, so that a store which was offered is still no more than that, and
    /// one that was agreed to still is.
    fields: Fields,
}

impl Kept {
    /// Of a bucket that was opened with no start screen, as the program was
    /// started.
    pub fn of(config: StartConfig) -> Self {
        let StartConfig {
            opts,
            retrier,
            log,
            keymap,
            // It is open.
            first: _,
        } = config;
        let access = Access::of(&opts);
        Kept {
            fields: Fields::of(&opts),
            chosen: access.clone(),
            access,
            given: Given {
                opts,
                retrier,
                log,
                keymap,
            },
        }
    }
}

/// A bucket that answered, and what the screen after it is made of.
pub struct Opened {
    pub connected: Connected,
    pub kept: Kept,
}

/// How much of the list an app shows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StartViewport {
    /// How many whole rows.
    pub rows: usize,
    /// Whether it says how many rows are below, on a line that takes the last
    /// one's place.
    pub count_line: bool,
}

/// What has the keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartFocus {
    Box,
    /// The button that opens and stops.
    Button,
    SignIn,
    /// The line that shows the options' fields and hides them.
    Options,
    /// Only while they are shown.
    Field(Field),
    /// Only while it has a row.
    List,
}

/// A row of the searches, whose rows are fixed once read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavedRef(usize);

/// A row of the account's buckets, by its name, since typing changes which rows
/// there are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketRef(String);

impl BucketRef {
    /// The server's text, for what only compares it. `status::row_words` is what
    /// is drawn.
    pub fn name(&self) -> &str {
        &self.0
    }
}

/// What the list's pane offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaneAct {
    ListBuckets,
    ShowSearches,
}

/// To the choice before or after the present one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Turn {
    Previous,
    Next,
}

impl Turn {
    /// The one of `all` before or after `present`, both ways round.
    fn of<T: Clone + PartialEq>(self, all: &[T], present: &T) -> T {
        let at = all.iter().position(|it| it == present).unwrap_or(0);
        let to = match self {
            Turn::Previous => at + all.len().saturating_sub(1),
            Turn::Next => at + 1,
        };
        let turned = all.iter().cycle().nth(to);
        turned.unwrap_or(present).clone()
    }
}

/// A choice of a control that has some, for an app that lists them. Its words
/// are `status::choice_words`'.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Choice(pub(crate) Chosen);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Chosen {
    SignIn(Access),
    BucketIn(Addressing),
    CrossDelim(bool),
}

/// The control that the present refusal leads to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Remedy(connect::Remedy);

/// What the button does, and says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Open what the box has.
    Open,
    /// Stop opening it.
    Stop,
}

/// What a click is on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Box,
    /// The button, and what it said it does.
    Button(Action),
    SignIn,
    /// One of the control's arrows.
    Change(Turn),
    /// A row of the list is one of these two.
    Row(SavedRef),
    Bucket(BucketRef),
    /// The pane's label or button, and what it said it does.
    Pane(PaneAct),
    /// The line of the options.
    Options,
    Field(Field),
    /// One of the arrows of a field with choices.
    Turn(Field, Turn),
    /// A choice in the list of the control that is there.
    Choose(StartFocus, Choice),
    /// The words of a refusal, and where they said that Tab leads.
    Remedy(Remedy),
    /// The control that opens the help, or one of the open help's.
    Help(HelpClick),
}

/// What the person did, or the screen waited for.
pub enum Input {
    Key {
        key: Key,
        held: Held,
    },
    Click(Target),
    /// The wheel turned over the list.
    Wheel(Wheel),
    /// The app's own list was scrolled. It shows `whole` rows from `first` on
    /// with nothing cut off.
    ScrolledTo {
        first: usize,
        whole: usize,
    },
    /// What the app's own text box did to its text.
    Text(StartBox, TextAct),
    /// A text was pasted, for the box that has the keys. Without one it does
    /// nothing.
    Paste(String),
    Viewport(StartViewport),
    /// The answer to [`Flow::LendTerminal`]: the terminal is as it was before
    /// the app, and nothing of the app reads it.
    TerminalLent,
    /// The person closes the app's window.
    Close,
    /// An event of the app's that means nothing here.
    Other,
    /// The attempt is about to run the profile's `credential_process`.
    HelperNext,
    Answered(Box<Answer>),
    Saved(SavedRows),
    /// The profiles of `~/.aws`.
    Profiles(Profiles),
    Tick,
}

/// How an attempt ended.
pub struct Answer(Result<Came, Refused>);

/// What an attempt was for.
enum Came {
    Bucket(Box<Connected>),
    Buckets(Box<Buckets>),
}

/// The searches of earlier runs, as they were read.
pub struct SavedRows(Vec<Saved>);

/// What the app does after an input.
pub enum Flow {
    Continue,
    /// Put this on the clipboard.
    Copy(String),
    /// Move the open help's text.
    Scroll(Move),
    /// Only with `Keymap::Terminal`: give the terminal back to the person, who
    /// a program may ask for something, then apply [`Input::TerminalLent`].
    /// Until the next flow that isn't `Continue`, or the screen is no longer
    /// [`Start::is_connecting`], the app neither reads nor draws.
    LendTerminal,
    /// The bucket answered: the screen is done.
    Open(Box<Opened>),
    /// End with this error: a program that was given up still has the terminal.
    Fail(String),
    Quit,
}

/// What a key asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyOutcome {
    /// A move of the focus or the cursor, or a key that is none here.
    Nothing,
    /// The text changed, and this may have gone out of it for the clipboard.
    Edited(Option<String>),
    /// It would have become too long, so it is as it was.
    TooLong,
    /// S1: open what the box has.
    Open,
    /// S2: open the selected row.
    OpenRow,
    /// S4: put the selected row in the box.
    EditRow,
    /// The selected row is off screen: bring it back, and nothing else.
    ShowRow,
    Move(Move),
    Change(Turn),
    /// S20: show the options' fields, or hide them.
    Show(bool),
    Turn(Field, Turn),
    /// S22: to the control that the refusal names.
    Remedy,
    /// S24 and S25: what the list's pane offers, if it offers something.
    Pane,
    Help(HelpTab),
    Quit,
}

/// Where the list's selection is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListAt {
    /// The list has no row, or there is no list.
    NoRows,
    FirstRow,
    Below,
    /// Any row, that the wheel has left off screen.
    OffScreen,
}

impl StartFocus {
    #[cfg(test)]
    pub(crate) const ALL: [StartFocus; 5 + Field::ALL.len()] = [
        StartFocus::Box,
        StartFocus::Button,
        StartFocus::SignIn,
        StartFocus::Options,
        StartFocus::Field(Field::Endpoint),
        StartFocus::Field(Field::Region),
        StartFocus::Field(Field::BucketIn),
        StartFocus::Field(Field::Delimiter),
        StartFocus::Field(Field::CrossDelim),
        StartFocus::List,
    ];

    /// Tab's order, which wraps, without what isn't there. The control comes
    /// before the button, which is drawn before it: a key opens from the box, but
    /// only the control changes the sign-in.
    fn order(shown: bool, list: ListAt) -> Vec<Self> {
        let mut order = vec![StartFocus::Box, StartFocus::SignIn, StartFocus::Options];
        if shown {
            order.extend(Field::ALL.map(StartFocus::Field));
        }
        order.push(StartFocus::Button);
        if list != ListAt::NoRows {
            order.push(StartFocus::List);
        }
        order
    }

    /// The text box that this is, if it is one.
    fn text_box(self) -> Option<StartBox> {
        match self {
            StartFocus::Box => Some(StartBox::Bucket),
            StartFocus::Field(field) => field.text_box(),
            StartFocus::Button | StartFocus::SignIn | StartFocus::Options | StartFocus::List => {
                None
            }
        }
    }
}

impl StartBox {
    fn focus(self) -> StartFocus {
        match self {
            StartBox::Bucket => StartFocus::Box,
            StartBox::Endpoint => StartFocus::Field(Field::Endpoint),
            StartBox::Region => StartFocus::Field(Field::Region),
            StartBox::Delimiter => StartFocus::Field(Field::Delimiter),
        }
    }
}

/// What a key can reach, and what it turns on.
pub(crate) struct Board<'a> {
    pub(crate) text: &'a mut LineBox,
    pub(crate) fields: &'a mut Fields,
    /// Whether the fields are shown.
    pub(crate) shown: bool,
    pub(crate) list: ListAt,
    /// Whether a refusal is shown that leads to a control.
    pub(crate) has_remedy: bool,
}

/// Apply `key` to the focus and the texts while nothing connects
/// (ARCHITECTURE.md § The start screen § The keys and the mouse, and § The
/// options, have the tables).
pub(crate) fn handle_key(
    focus: &mut StartFocus,
    board: Board<'_>,
    keymap: Keymap,
    key: Key,
) -> KeyOutcome {
    use StartFocus as F;
    let Board {
        text,
        fields,
        shown,
        list,
        has_remedy,
    } = board;
    if key.is_ctrl_c() {
        return KeyOutcome::Quit;
    }
    if key.is_ctrl_l() {
        return KeyOutcome::Pane;
    }
    if let Some(tab) = help::opened_by(&key, focus.text_box().is_some()) {
        return KeyOutcome::Help(tab);
    }
    let code = match (*focus, focus.text_box()) {
        (_, None) => key.code,
        (at, Some(_)) => match leaves_box(&key, keymap) {
            Some(code) => code,
            None => return edited(type_in(at, text, fields, &key, keymap)),
        },
    };
    let to = |turn: Turn, at: F| turn.of(&F::order(shown, list), &at);
    match (*focus, code) {
        (F::Box, KeyCode::Tab) if has_remedy => return KeyOutcome::Remedy,
        (at, KeyCode::Tab) => *focus = to(Turn::Next, at),
        (at, KeyCode::BackTab) => *focus = to(Turn::Previous, at),
        (F::Box | F::Button | F::SignIn | F::Options | F::Field(_), KeyCode::Down) => {
            if list != ListAt::NoRows {
                *focus = F::List;
                return KeyOutcome::Move(Move::Home);
            }
        }
        (F::Box | F::Button | F::SignIn | F::Field(_), KeyCode::Enter) => return KeyOutcome::Open,
        (F::Box, KeyCode::Right) if at_end(text) => *focus = F::Button,
        (F::Box, _) => return edited(text.apply(&key, keymap)),
        (F::Button | F::SignIn | F::Options | F::Field(_) | F::List, KeyCode::Esc)
        | (F::Options | F::Field(_), KeyCode::Up) => *focus = F::Box,
        (F::Options, KeyCode::Enter) => return KeyOutcome::Show(!shown),
        (F::Options, KeyCode::Right) if shown => *focus = to(Turn::Next, F::Options),
        (F::Options, KeyCode::Right) => return KeyOutcome::Show(true),
        (F::Options, KeyCode::Left) if shown => return KeyOutcome::Show(false),
        (F::Field(field), code) if field.text_box().is_some() => {
            let at_edge = |edge: fn(&LineBox) -> bool| fields.text(field).is_some_and(edge);
            match code {
                KeyCode::Left if at_edge(at_start) => {
                    *focus = to(Turn::Previous, F::Field(field));
                }
                KeyCode::Right if at_edge(at_end) => *focus = to(Turn::Next, F::Field(field)),
                _ => return edited(fields.apply(field, &key, keymap)),
            }
        }
        (F::Field(field), KeyCode::Left) => return KeyOutcome::Turn(field, Turn::Previous),
        (F::Field(field), KeyCode::Right) => return KeyOutcome::Turn(field, Turn::Next),
        (F::Button | F::SignIn | F::Options | F::Field(_) | F::List, KeyCode::Char('q')) => {
            return KeyOutcome::Quit;
        }
        (F::Button, KeyCode::Left) => *focus = F::Box,
        (F::Button, KeyCode::Right) => *focus = F::SignIn,
        (F::SignIn, KeyCode::Left) => return KeyOutcome::Change(Turn::Previous),
        (F::SignIn, KeyCode::Right) => return KeyOutcome::Change(Turn::Next),
        (F::Button | F::SignIn | F::Options | F::Field(_), _) => {
            return type_into_box(focus, text, key, keymap);
        }
        (F::List, KeyCode::Up | KeyCode::Char('k')) if list == ListAt::FirstRow => {
            *focus = F::Box;
        }
        (F::List, code) => {
            if let Some(step) = selection_move(code) {
                return KeyOutcome::Move(step);
            }
            let row = match code {
                KeyCode::Enter => KeyOutcome::OpenRow,
                KeyCode::Char('e') if key.modifiers == Modifiers::NONE => KeyOutcome::EditRow,
                _ => return type_into_box(focus, text, key, keymap),
            };
            return if list == ListAt::OffScreen {
                KeyOutcome::ShowRow
            } else {
                row
            };
        }
    }
    KeyOutcome::Nothing
}

/// Edit the text that has the keys.
fn type_in(
    at: StartFocus,
    text: &mut LineBox,
    fields: &mut Fields,
    key: &Key,
    keymap: Keymap,
) -> Applied {
    match at {
        StartFocus::Box => text.apply(key, keymap),
        StartFocus::Field(field) => fields.apply(field, key, keymap),
        StartFocus::Button | StartFocus::SignIn | StartFocus::Options | StartFocus::List => {
            Applied::Unbound
        }
    }
}

/// A printable character that is no command goes into the box, at its end.
fn type_into_box(
    focus: &mut StartFocus,
    text: &mut LineBox,
    key: Key,
    keymap: Keymap,
) -> KeyOutcome {
    if !matches!(key.code, KeyCode::Char(_)) || !key.modifiers.at_most_shift() {
        return KeyOutcome::Nothing;
    }
    *focus = StartFocus::Box;
    text.go_to_end();
    edited(text.apply(&key, keymap))
}

fn edited(applied: Applied) -> KeyOutcome {
    match applied {
        Applied::Changed => KeyOutcome::Edited(None),
        Applied::Killed(text) => KeyOutcome::Edited(Some(text)),
        Applied::TooLong => KeyOutcome::TooLong,
        Applied::Unchanged | Applied::Unbound => KeyOutcome::Nothing,
    }
}

/// A run whose tasks are cancelled when this is dropped, so that what is no
/// longer shown is no longer done.
struct Tasks(RunControl);

impl Tasks {
    fn new() -> Self {
        Tasks(RunControl::new(ErrorPolicy::KeepGoing))
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// What an attempt waits at before it runs a `credential_process`.
pub(crate) struct HelperGate {
    pub(super) reached: oneshot::Sender<()>,
    pub(super) open: oneshot::Receiver<()>,
}

impl HelperGate {
    pub(crate) async fn pass(self) {
        let HelperGate { reached, open } = self;
        // An error in either is that the attempt is being cancelled.
        let _ = reached.send(());
        if open.await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

type Attempt<T> = BoxFuture<'static, Result<T, Refused>>;

/// What the screen waits for. A program's are real ones, and a test's say what
/// the test does.
pub(crate) struct Sources {
    /// `None` with no log.
    pub(crate) saved: Option<oneshot::Receiver<Vec<Saved>>>,
    pub(crate) profiles: oneshot::Receiver<Profiles>,
    /// The regions that the environment says.
    pub(crate) variables: connect::Variables,
    /// The profile that the usual credentials are, `AWS_PROFILE`'s.
    pub(crate) usual_profile: Option<String>,
    pub(crate) connect: Box<dyn Fn(Wanted, HelperGate) -> Attempt<Connected> + Send>,
    pub(crate) buckets: Box<dyn Fn(WantedBuckets, HelperGate) -> Attempt<Buckets> + Send>,
}

/// An attempt to connect, or to list the buckets.
struct Connecting {
    tried: Tried,
    since: Instant,
    /// Dropped with this, so that no late answer has a place to go.
    tasks: Tasks,
    /// `None` once it has been taken.
    answer: Option<oneshot::Receiver<Result<Came, Refused>>>,
    helper: HelperStage,
    /// Whether the `credential_process` is over, as of the last input.
    helper_ended: bool,
    /// Why it gets nowhere, as of the last input.
    waits_for: Option<Reason>,
}

/// How far the attempt is with a `credential_process`.
enum HelperStage {
    /// It has come to none.
    None {
        reached: Option<oneshot::Receiver<()>>,
        open: oneshot::Sender<()>,
    },
    /// The app is asked for the terminal.
    Asked { open: oneshot::Sender<()> },
    /// It may run. A terminal that was lent for it stays lent until the attempt is
    /// over.
    Runs,
}

enum State {
    Choosing(Line),
    Connecting(Connecting),
}

/// What the line says while nothing connects.
enum Line {
    Nothing,
    /// Why the last attempt was refused, until the text, the sign-in or a field
    /// changes.
    Refused(Refused),
    /// That an edit was refused, until the next key, click or change.
    TooLong,
}

/// What the message lines say.
pub(crate) enum Message<'a> {
    Nothing,
    Refused(&'a Refused),
    TooLong,
    Connecting {
        tried: &'a Tried,
        elapsed: Duration,
        /// Whether a `credential_process` may be waiting for the person.
        helper: bool,
        waits_for: Option<&'a Reason>,
    },
}

/// What the list's pane has.
pub(crate) enum Pane<'a> {
    /// There is no pane: no history is kept, and nothing is signed.
    None,
    /// The searches, which are being read.
    Reading,
    Searches(&'a [Saved]),
    /// No history is kept, and no buckets were listed.
    NotListed,
    Buckets(&'a Listed),
}

/// Whether what began then has been so for as long as the two clicks of a double
/// click can be apart, so that a click now was meant for it.
fn has_stood(since: Option<Instant>) -> bool {
    since.is_none_or(|since| since.elapsed() >= DOUBLE_CLICK)
}

/// The start screen.
pub struct Start {
    given: Given,
    text: LineBox,
    /// What the control shows.
    access: Access,
    /// What the person last chose on it: what a row that doesn't say gets.
    chosen: Access,
    /// `None` until they are read.
    profiles: Option<Profiles>,
    fields: Fields,
    /// Whether the fields are shown.
    shown: bool,
    focus: StartFocus,
    saved: Option<Vec<Saved>>,
    /// The account's buckets, while the pane has them in place of the searches.
    listed: Option<Listed>,
    /// Of what the pane has.
    scroll: Scroll,
    viewport: StartViewport,
    state: State,
    /// When an input last changed [`Self::action`].
    acts_since: Option<Instant>,
    /// When an input last gave the pane something else to show: S25, S26 and S30.
    pane_since: Option<Instant>,
    /// When Ctrl-L was last pressed, whatever it did, or could last have been
    /// without the app hearing of it.
    pane_key: Option<Instant>,
    /// The tab that the help shows, while it is open. Nothing connects meanwhile.
    help: Option<HelpTab>,
    /// Esc closed the help, and may still be down.
    help_esc: bool,
    sources: Sources,
    keeps_history: bool,
    /// `sources.profiles` has answered.
    profiles_read: bool,
    /// The readings'.
    _readings: Option<Tasks>,
    tick: Interval,
    /// Who waits for the next input, when the last poll found none.
    waker: Option<Waker>,
}

impl Start {
    /// Must be called inside a tokio runtime.
    pub fn new(mut config: StartConfig, viewport: StartViewport) -> Self {
        let first = config.first.take();
        let mut start = Self::reading(Kept::of(config), viewport);
        if let Some(first) = first {
            start.open_first(first);
        }
        start
    }

    /// The screen after an open bucket, with `text` in its box and the sign-in and
    /// the options that the bucket was opened with. The bucket has been closed
    /// (`Driver::close`), so that the list has its last search. Must be called
    /// inside a tokio runtime.
    pub fn again(kept: Kept, text: String, viewport: StartViewport) -> Self {
        Self::reading(kept, viewport).with_text(text)
    }

    /// With `text` in the box, which has the keys, and the cursor at its end.
    pub(crate) fn with_text(mut self, text: String) -> Self {
        self.text = LineBox::new(text);
        self
    }

    /// One that begins to read the query log and the profiles.
    fn reading(kept: Kept, viewport: StartViewport) -> Self {
        let Given {
            opts,
            retrier,
            log,
            keymap: _,
        } = kept.given.clone();
        let tasks = Tasks::new();
        let saved = log.clone().map(|log| query_log::read_saved(log, &tasks.0));
        let (read, profiles) = oneshot::channel();
        let reads = async move {
            // An error is that the screen is gone.
            let _ = read.send(connect::profiles().await);
        };
        let _task = spawn_until_cancelled(tasks.0.root_token(), Lost::Query, reads);
        let lists = retrier.clone();
        let connect = move |wanted, gate: HelperGate| -> Attempt<Connected> {
            let (opts, log, retrier) = (opts.clone(), log.clone(), retrier.clone());
            Box::pin(connect::checked(opts, wanted, log, retrier, gate.pass()))
        };
        let buckets = move |wanted, gate: HelperGate| -> Attempt<Buckets> {
            Box::pin(connect::buckets(wanted, lists.clone(), gate.pass()))
        };
        let sources = Sources {
            saved,
            profiles,
            variables: connect::variables(),
            usual_profile: connect::usual_profile(),
            connect: Box::new(connect),
            buckets: Box::new(buckets),
        };
        Start {
            _readings: Some(tasks),
            ..Self::over(sources, kept, viewport)
        }
    }

    /// Open `text` as if it had been typed and entered. Must be called inside a
    /// tokio runtime.
    pub(crate) fn open_first(&mut self, text: String) {
        self.text.replace(text);
        self.open();
    }

    pub(crate) fn over(sources: Sources, kept: Kept, viewport: StartViewport) -> Self {
        let Kept {
            given,
            access,
            chosen,
            fields,
        } = kept;
        let mut tick = tokio::time::interval_at(Instant::now() + TICK, TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Start {
            given,
            text: LineBox::default(),
            chosen,
            access,
            profiles: None,
            fields,
            shown: false,
            focus: StartFocus::Box,
            saved: None,
            listed: None,
            scroll: Scroll::TOP,
            viewport,
            state: State::Choosing(Line::Nothing),
            acts_since: None,
            pane_since: None,
            pane_key: None,
            help: None,
            help_esc: false,
            keeps_history: sources.saved.is_some(),
            sources,
            profiles_read: false,
            _readings: None,
            tick,
            waker: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn usual_profile_is(&mut self, name: &str) {
        self.sources.usual_profile = Some(name.to_owned());
    }

    /// The bucket, or the bucket and the glob.
    pub fn text(&self) -> &LineBox {
        &self.text
    }

    pub fn text_of(&self, text_box: StartBox) -> &LineBox {
        match text_box {
            StartBox::Bucket => &self.text,
            StartBox::Endpoint => self.fields.endpoint(),
            StartBox::Region => self.fields.region(),
            StartBox::Delimiter => self.fields.delimiter(),
        }
    }

    pub(crate) fn fields(&self) -> &Fields {
        &self.fields
    }

    /// Whether the options' fields are shown.
    pub fn shows_fields(&self) -> bool {
        self.shown
    }

    /// Whether the control has more than one choice.
    pub fn sign_in_changes(&self) -> bool {
        !self.unsigned_only()
    }

    /// Whether the options allow no credentials at all.
    fn unsigned_only(&self) -> bool {
        self.given.opts.no_sign_request
    }

    pub fn focus(&self) -> StartFocus {
        self.focus
    }

    /// The tab that the help shows, while it is open.
    pub fn help(&self) -> Option<HelpTab> {
        self.help
    }

    /// The key that opens the help now.
    pub fn help_key(&self) -> &'static str {
        help::opener(self.box_with_keys().is_some())
    }

    /// The delimiter that a pattern would be read with: `/` while the options say none
    /// that can be used.
    pub fn delimiter(&self) -> char {
        self.fields.said().0.delimiter
    }

    pub fn keymap(&self) -> Keymap {
        self.given.keymap
    }

    /// Whether what has the focus has the keys: not while a bucket is being opened,
    /// nor under the help.
    fn gives_keys(&self) -> bool {
        !self.is_connecting() && self.help.is_none()
    }

    /// Whether `at` has the keys.
    pub fn has_keys(&self, at: StartFocus) -> bool {
        self.gives_keys() && self.focus == at
    }

    /// The text box that has the keys, if one has.
    pub fn box_with_keys(&self) -> Option<StartBox> {
        self.focus.text_box().filter(|_| self.gives_keys())
    }

    /// Whether `key` types its character into the box that has the keys, so that
    /// an app may let its platform compose it: the one decider.
    pub fn types_in_box(&self, key: &Key) -> bool {
        let types = matches!(request(key, self.given.keymap), Some(Edit::Insert(_)));
        types && self.box_with_keys().is_some()
    }

    /// What Copy puts on the clipboard: the one decider.
    pub fn copied(&self) -> Option<String> {
        self.text_of(self.box_with_keys()?).selected_text()
    }

    pub(crate) fn access(&self) -> &Access {
        &self.access
    }

    /// Whether a bucket is being opened, or the account's are being listed. The
    /// box and the control take nothing then.
    pub fn is_connecting(&self) -> bool {
        matches!(self.state, State::Connecting(_))
    }

    /// What the button does now.
    pub fn action(&self) -> Action {
        if self.is_connecting() {
            Action::Stop
        } else {
            Action::Open
        }
    }

    /// Whether the app is in a terminal, which a helper can ask in.
    pub(crate) fn has_terminal(&self) -> bool {
        self.given.keymap == Keymap::Terminal
    }

    /// What Ctrl-L and the pane's label do now, and what the label says: the one
    /// decider. `None` is that there is no label.
    pub fn pane_act(&self) -> Option<PaneAct> {
        if self.listed.is_some() && self.keeps_history {
            Some(PaneAct::ShowSearches)
        } else if self.unsigned_only() {
            None
        } else {
            Some(PaneAct::ListBuckets)
        }
    }

    /// Whether there is a pane for the list.
    pub fn has_list(&self) -> bool {
        self.keeps_history || self.pane_act().is_some()
    }

    /// How many rows the list has.
    pub fn rows(&self) -> usize {
        match self.pane() {
            Pane::Searches(saved) => saved.len(),
            Pane::Buckets(listed) => listed.rows(),
            Pane::None | Pane::Reading | Pane::NotListed => 0,
        }
    }

    pub fn scroll(&self) -> Scroll {
        self.scroll
    }

    /// What a click on the row at `index` is on, if there is one.
    pub fn row_target(&self, index: usize) -> Option<Target> {
        match self.pane() {
            Pane::Searches(saved) => (index < saved.len()).then_some(Target::Row(SavedRef(index))),
            Pane::Buckets(listed) => {
                let name = listed.row(index)?.to_owned();
                Some(Target::Bucket(BucketRef(name)))
            }
            Pane::None | Pane::Reading | Pane::NotListed => None,
        }
    }

    pub(crate) fn pane(&self) -> Pane<'_> {
        match (&self.listed, &self.saved) {
            (Some(listed), _) => Pane::Buckets(listed),
            (None, Some(saved)) => Pane::Searches(saved),
            (None, None) if self.keeps_history => Pane::Reading,
            (None, None) if self.unsigned_only() => Pane::None,
            (None, None) => Pane::NotListed,
        }
    }

    pub(crate) fn message(&self) -> Message<'_> {
        match &self.state {
            State::Choosing(Line::Nothing) => Message::Nothing,
            State::Choosing(Line::Refused(refusal)) => Message::Refused(refusal),
            State::Choosing(Line::TooLong) => Message::TooLong,
            State::Connecting(connecting) => Message::Connecting {
                tried: &connecting.tried,
                elapsed: connecting.since.elapsed(),
                helper: !matches!(connecting.helper, HelperStage::None { .. })
                    && !connecting.helper_ended,
                waits_for: connecting.waits_for.as_ref(),
            },
        }
    }

    /// The control that the refusal which is shown leads to, if one is and does.
    pub fn remedy(&self) -> Option<Remedy> {
        match &self.state {
            State::Choosing(Line::Refused(refusal)) => {
                refusal.why.remedy(self.sign_in_changes()).map(Remedy)
            }
            State::Choosing(Line::Nothing | Line::TooLong) | State::Connecting(_) => None,
        }
    }

    /// [`Self::remedy`], for the words.
    pub(crate) fn remedy_kind(&self) -> Option<connect::Remedy> {
        self.remedy().map(|Remedy(remedy)| remedy)
    }

    pub(crate) fn list_at(&self) -> ListAt {
        if self.rows() == 0 {
            ListAt::NoRows
        } else if self.scroll.off_screen() {
            ListAt::OffScreen
        } else if self.scroll.selected == 0 {
            ListAt::FirstRow
        } else {
            ListAt::Below
        }
    }

    pub(crate) fn usual_profile(&self) -> Option<&str> {
        self.sources.usual_profile.as_deref()
    }

    /// What the control `at` goes through, and the present one of it. `None`
    /// for what has no choices.
    pub fn choices_at(&self, at: StartFocus) -> Option<(Vec<Choice>, Choice)> {
        let (all, present) = match at {
            StartFocus::SignIn => {
                let names = self.profiles.as_ref().map(Profiles::names);
                let all = connect::access_choices(
                    self.usual_profile(),
                    &names.unwrap_or_default(),
                    &self.access,
                    self.unsigned_only(),
                );
                let all = all.into_iter().map(Chosen::SignIn).collect();
                (all, Chosen::SignIn(self.access.clone()))
            }
            StartFocus::Field(Field::BucketIn) => {
                let all = Addressing::ALL.map(Chosen::BucketIn).to_vec();
                (all, Chosen::BucketIn(self.fields.addressing()))
            }
            StartFocus::Field(Field::CrossDelim) => {
                let all = [true, false].map(Chosen::CrossDelim).to_vec();
                (all, Chosen::CrossDelim(self.fields.cross_delim()))
            }
            StartFocus::Field(Field::Endpoint | Field::Region | Field::Delimiter)
            | StartFocus::Box
            | StartFocus::Button
            | StartFocus::Options
            | StartFocus::List => return None,
        };
        Some((all.into_iter().map(Choice).collect(), Choice(present)))
    }

    fn height(&self) -> Height {
        let StartViewport { rows, count_line } = self.viewport;
        Height {
            items: rows,
            count_line,
        }
    }

    /// Change the list's scroll, given its length and height.
    fn scroll_list(&mut self, change: impl FnOnce(Scroll, usize, Height) -> Scroll) {
        self.scroll = change(self.scroll, self.rows(), self.height());
    }

    /// As [`Self::poll_input`]. Cancel-safe: a poll that finds nothing leaves
    /// everything in the screen.
    pub async fn next_input(&mut self) -> Input {
        std::future::poll_fn(|cx| self.poll_input(cx)).await
    }

    /// The next input of the screen's own, for an app that can't stay borrowed
    /// across an await. A pending poll is woken by each and by [`Self::apply`].
    pub fn poll_input(&mut self, cx: &mut Context<'_>) -> Poll<Input> {
        let next = self.poll_sources(cx);
        self.waker = next.is_pending().then(|| cx.waker().clone());
        next
    }

    fn poll_sources(&mut self, cx: &mut Context<'_>) -> Poll<Input> {
        if let State::Connecting(connecting) = &mut self.state {
            if let HelperStage::None { reached, open: _ } = &mut connecting.helper
                && let Some(reading) = reached
                && let Poll::Ready(next) = Pin::new(reading).poll(cx)
            {
                *reached = None;
                // An error is that the attempt has no helper to run.
                if next.is_ok() {
                    return Poll::Ready(Input::HelperNext);
                }
            }
            if let Some(answer) = &mut connecting.answer
                && let Poll::Ready(answered) = Pin::new(answer).poll(cx)
            {
                connecting.answer = None;
                let answered = answered.unwrap_or_else(|_panicked| {
                    let detail = "s3glob failed while it connected".to_owned();
                    let tried = connecting.tried.clone();
                    Err(Refused::before(tried, Refusal::Other { detail }))
                });
                return Poll::Ready(Input::Answered(Box::new(Answer(answered))));
            }
        }
        if let Some(reading) = &mut self.sources.saved
            && let Poll::Ready(read) = Pin::new(reading).poll(cx)
        {
            self.sources.saved = None;
            return Poll::Ready(Input::Saved(SavedRows(read.unwrap_or_default())));
        }
        if !self.profiles_read
            && let Poll::Ready(read) = Pin::new(&mut self.sources.profiles).poll(cx)
        {
            self.profiles_read = true;
            return Poll::Ready(Input::Profiles(read.unwrap_or_default()));
        }
        self.tick.poll_tick(cx).map(|_| Input::Tick)
    }

    /// Apply `input`: S1 to S30 of ARCHITECTURE.md § The start screen §
    /// States. Must be called inside a tokio runtime.
    pub fn apply(&mut self, input: Input) -> Flow {
        let (before, focus) = (self.action(), self.focus);
        let in_text = matches!(input, Input::Click(Target::Field(_)) | Input::Text(_, _));
        let flow = self.apply_input(input);
        if (self.action(), self.focus) != (before, focus) {
            let has_keys = self.has_keys(StartFocus::Field(Field::Delimiter));
            self.fields.select_delimiter(has_keys && !in_text);
        }
        if self.action() != before {
            self.acts_since = Some(Instant::now());
        }
        self.drop_if_not_of_what_is_set();
        if let State::Connecting(connecting) = &mut self.state {
            let waits = connecting.tasks.0.root_token().waits();
            connecting.helper_ended = waits.helper_has_ended();
            connecting.waits_for = waits.reason();
        }
        // There may be an attempt to wait for that the pending poll knew
        // nothing of.
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        flow
    }

    fn apply_input(&mut self, input: Input) -> Flow {
        match input {
            Input::Key { key, held } => return self.on_key(key, held),
            Input::Click(target) => self.on_click(target),
            Input::Text(text_box, act) => return self.on_text(text_box, act),
            Input::Paste(text) => {
                if let Some(text_box) = self.box_with_keys() {
                    return self.on_text(text_box, TextAct::Paste(text));
                }
            }
            Input::Wheel(_) | Input::ScrolledTo { .. } if self.help.is_some() => {}
            Input::Wheel(wheel) => {
                self.scroll_list(|scroll, len, height| scroll.scrolled(wheel, len, height));
            }
            Input::ScrolledTo { first, whole } => {
                self.scroll_list(|scroll, len, height| {
                    scroll.scrolled_to(first, whole, len, height)
                });
            }
            Input::Viewport(viewport) => {
                self.viewport = viewport;
                self.scroll_list(Scroll::follow);
            }
            Input::HelperNext => return self.on_helper_next(),
            Input::TerminalLent => self.open_gate(),
            Input::Answered(answer) => return self.on_answer(answer.0),
            Input::Saved(SavedRows(saved)) => {
                self.saved = Some(saved);
                self.scroll_list(Scroll::follow);
            }
            Input::Profiles(profiles) => self.profiles = Some(profiles),
            Input::Close => return Flow::Quit,
            Input::Other | Input::Tick => {}
        }
        Flow::Continue
    }

    fn on_text(&mut self, text_box: StartBox, act: TextAct) -> Flow {
        if !self.gives_keys() || !self.has(text_box.focus()) {
            return Flow::Continue;
        }
        self.focus = text_box.focus();
        let before = self.text.value().to_owned();
        let applied = match text_box {
            StartBox::Bucket => self.text.act(act),
            StartBox::Endpoint => self.fields.act(Field::Endpoint, act),
            StartBox::Region => self.fields.act(Field::Region, act),
            StartBox::Delimiter => self.fields.act(Field::Delimiter, act),
        };
        self.narrow_after(&before);
        self.on_outcome(edited(applied))
    }

    /// S27: the bucket's box had the text `before` an edit. One that changed it
    /// narrows the account's buckets to what it names now.
    fn narrow_after(&mut self, before: &str) {
        let text = self.text.value();
        if text != before
            && let Some(listed) = &mut self.listed
        {
            let bucket = split_pattern(text).map(|arg| arg.bucket);
            listed.narrow(bucket.unwrap_or_default());
            self.scroll = Scroll::TOP;
        }
    }

    /// S30: the account's buckets go when what is set would ask for others.
    fn drop_if_not_of_what_is_set(&mut self) {
        let Some(listed) = &self.listed else {
            return;
        };
        let is_of = self.fields.store().is_ok_and(|(endpoint, region)| {
            let ran_in = self.fields.ran_in_last().map(|asked| &*asked.name);
            let buckets = listed.buckets();
            buckets.is_of(&self.access, &endpoint, &region, ran_in)
        });
        if !is_of {
            self.show(None);
        }
    }

    /// Give the pane the account's buckets, or the searches, from the top.
    fn show(&mut self, listed: Option<Listed>) {
        self.listed = listed;
        self.scroll = Scroll::TOP;
        self.pane_since = Some(Instant::now());
    }

    /// The person has done something else since an edit was refused.
    fn end_too_long(&mut self) {
        if let State::Choosing(Line::TooLong) = self.state {
            self.state = State::Choosing(Line::Nothing);
        }
    }

    /// What `key` does to the open help.
    fn on_help_key(&mut self, tab: HelpTab, key: Key) -> Flow {
        match help::handle_key(tab, key) {
            HelpDoes::Nothing => {}
            HelpDoes::Close => {
                self.help = None;
                self.help_esc = true;
            }
            HelpDoes::Show(tab) => self.help = Some(tab),
            HelpDoes::Scroll(step) => return Flow::Scroll(step),
            HelpDoes::Quit => return Flow::Quit,
        }
        Flow::Continue
    }

    fn on_key(&mut self, key: Key, held: Held) -> Flow {
        if held != Held::Yes {
            self.help_esc = false;
        } else if self.help_esc && key.code == KeyCode::Esc {
            return Flow::Continue;
        }
        if let Some(tab) = self.help {
            return self.on_help_key(tab, key);
        }
        // A terminal can't tell a held one, which would ask again and again.
        let again = key.is_ctrl_l()
            && self
                .pane_key
                .replace(Instant::now())
                .is_some_and(|last| last.elapsed() < DOUBLE_CLICK);
        if self.is_connecting() {
            match key.code {
                _ if key.is_ctrl_c() => return Flow::Quit,
                KeyCode::Esc => self.stop(),
                // From a terminal that sends a paste as keys, it is text that comes
                // too late, after a line end that opened the bucket.
                KeyCode::Char('q') if self.focus.text_box().is_none() => return Flow::Quit,
                _ => {}
            }
            return Flow::Continue;
        }
        let once = key.code == KeyCode::Enter || key.is_ctrl_l();
        if again || once && held == Held::Yes {
            return Flow::Continue;
        }
        self.end_too_long();
        let before = self.text.value().to_owned();
        let board = Board {
            list: self.list_at(),
            has_remedy: self.remedy().is_some(),
            text: &mut self.text,
            fields: &mut self.fields,
            shown: self.shown,
        };
        let outcome = handle_key(&mut self.focus, board, self.given.keymap, key);
        self.narrow_after(&before);
        self.on_outcome(outcome)
    }

    /// Whether `at` is there: a field is only while the fields are shown.
    fn has(&self, at: StartFocus) -> bool {
        self.shown || !matches!(at, StartFocus::Field(_))
    }

    fn on_outcome(&mut self, outcome: KeyOutcome) -> Flow {
        match outcome {
            KeyOutcome::Nothing => {}
            KeyOutcome::Edited(killed) => {
                self.state = State::Choosing(Line::Nothing);
                if let Some(text) = killed {
                    return Flow::Copy(text);
                }
            }
            KeyOutcome::TooLong => self.state = State::Choosing(Line::TooLong),
            KeyOutcome::Open => self.open(),
            KeyOutcome::OpenRow => {
                if self.take_row() {
                    self.open();
                }
            }
            KeyOutcome::EditRow => {
                if self.take_row() {
                    self.focus = StartFocus::Box;
                }
            }
            KeyOutcome::ShowRow => self.scroll_list(Scroll::show),
            KeyOutcome::Move(step) => {
                self.scroll_list(|scroll, len, height| scroll.moved(step, len, height));
            }
            KeyOutcome::Change(turn) => self.turn(StartFocus::SignIn, turn),
            KeyOutcome::Show(shown) => self.shown = shown,
            KeyOutcome::Turn(field, turn) => self.turn(StartFocus::Field(field), turn),
            KeyOutcome::Remedy => {
                if let Some(remedy) = self.remedy() {
                    self.follow(remedy);
                }
            }
            KeyOutcome::Pane => {
                if let Some(act) = self.pane_act() {
                    self.on_pane(act);
                }
            }
            KeyOutcome::Help(tab) => self.help = Some(tab),
            KeyOutcome::Quit => return Flow::Quit,
        }
        Flow::Continue
    }

    fn on_click(&mut self, target: Target) {
        self.end_too_long();
        match target {
            Target::Help(click) => {
                if !self.is_connecting() {
                    self.help = help::on_click(self.help, click);
                }
            }
            _ if self.help.is_some() => {}
            Target::Button(action) => self.on_button(action),
            _ if self.is_connecting() => {}
            Target::Box => self.focus = StartFocus::Box,
            Target::SignIn => self.focus = StartFocus::SignIn,
            Target::Change(turn) => self.turn(StartFocus::SignIn, turn),
            // It may be the second click of two, the first of which was on what
            // the pane had then.
            Target::Row(_) | Target::Bucket(_) | Target::Pane(_) if !has_stood(self.pane_since) => {
            }
            Target::Row(_) | Target::Bucket(_) => self.on_row(&target),
            Target::Pane(act) if Some(act) != self.pane_act() || !has_stood(self.acts_since) => {}
            Target::Pane(act) => self.on_pane(act),
            Target::Options => {
                self.focus = StartFocus::Options;
                self.shown = !self.shown;
            }
            Target::Field(field) | Target::Turn(field, _)
                if !self.has(StartFocus::Field(field)) => {}
            Target::Field(field) => self.focus = StartFocus::Field(field),
            Target::Turn(field, turn) => {
                self.focus = StartFocus::Field(field);
                self.turn(StartFocus::Field(field), turn);
            }
            Target::Choose(at, choice) => self.choose(at, choice),
            // The words may have changed since they were drawn.
            Target::Remedy(remedy) if Some(&remedy) != self.remedy().as_ref() => {}
            Target::Remedy(remedy) => self.follow(remedy),
        }
    }

    /// S2 and S28, if the row is there.
    fn on_row(&mut self, target: &Target) {
        let mut rows = 0..self.rows();
        let Some(index) = rows.find(|index| self.row_target(*index).as_ref() == Some(target))
        else {
            return;
        };
        self.focus = StartFocus::List;
        self.scroll_list(|scroll, len, height| scroll.select(index, len, height));
        if self.take_row() {
            self.open();
        }
    }

    /// S24 and S25.
    fn on_pane(&mut self, act: PaneAct) {
        match act {
            PaneAct::ShowSearches => {
                self.focus = StartFocus::Box;
                self.show(None);
            }
            PaneAct::ListBuckets => self.list_buckets(),
        }
    }

    /// S22: give the keys to the control that a refusal names. An endpoint is
    /// put in its field, where the person sees whom they agree to ask, and
    /// nothing is opened with it.
    fn follow(&mut self, Remedy(remedy): Remedy) {
        let field = match remedy {
            connect::Remedy::SignIn => {
                self.focus = StartFocus::SignIn;
                return;
            }
            connect::Remedy::Endpoint => Field::Endpoint,
            connect::Remedy::Region => Field::Region,
            connect::Remedy::BucketIn => Field::BucketIn,
            connect::Remedy::Delimiter => Field::Delimiter,
            connect::Remedy::UsePlace(place) => {
                self.fields.offer(&place);
                self.state = State::Choosing(Line::Nothing);
                Field::Endpoint
            }
        };
        self.shown = true;
        self.focus = StartFocus::Field(field);
    }

    /// To the choice before or after the present one of the control `at`.
    fn turn(&mut self, at: StartFocus, turn: Turn) {
        if let Some((choices, present)) = self.choices_at(at) {
            self.choose(at, turn.of(&choices, &present));
        }
    }

    /// The person picks `choice` at `at`, which has the keys from then on. One
    /// that isn't among the choices changes nothing.
    fn choose(&mut self, at: StartFocus, choice: Choice) {
        let choices = self.choices_at(at).filter(|_| self.has(at));
        let Some((choices, present)) = choices else {
            return;
        };
        self.focus = at;
        if choice == present || !choices.contains(&choice) {
            return;
        }
        match choice.0 {
            Chosen::SignIn(access) => {
                self.chosen = access.clone();
                self.access = access;
                self.fields.sign_in_changed();
            }
            Chosen::BucketIn(addressing) => self.fields.set_addressing(addressing),
            Chosen::CrossDelim(cross_delim) => self.fields.set_cross_delim(cross_delim),
        }
        self.state = State::Choosing(Line::Nothing);
    }

    /// Do what Enter in the box or Esc does. But a click that was for the other
    /// action does nothing, nor one that may have been: the second of a double
    /// click, or one that a refusal came before.
    fn on_button(&mut self, action: Action) {
        if action != self.action() || !has_stood(self.acts_since) {
            return;
        }
        match action {
            Action::Open => {
                self.focus = StartFocus::Box;
                self.open();
            }
            Action::Stop => self.stop(),
        }
    }

    /// Stop the attempt.
    fn stop(&mut self) {
        self.state = State::Choosing(Line::Nothing);
    }

    /// Put the selected row in place: of a search its text, sign-in and settings,
    /// and of one of the account's buckets its name. Either expects the store that
    /// it was at.
    /// Whether there is one.
    fn take_row(&mut self) -> bool {
        let index = self.scroll.selected;
        let row = match self.pane() {
            Pane::Searches(saved) => saved.get(index),
            Pane::Buckets(listed) => {
                let Some(name) = listed.row(index).map(str::to_owned) else {
                    return false;
                };
                let buckets = listed.buckets();
                let (was_at, asked) = (buckets.was_at(), buckets.asked().clone());
                self.text.replace(pattern_text(&name, ""));
                self.fields.take_bucket(name, was_at, &asked);
                self.state = State::Choosing(Line::Nothing);
                return true;
            }
            Pane::None | Pane::Reading | Pane::NotListed => None,
        };
        let Some(row) = row else {
            return false;
        };
        let (text, place, settings) = (row.text(), row.place.clone(), row.settings.clone());
        // One that doesn't say must not get what an earlier row put there.
        let access = row.access.clone().unwrap_or_else(|| self.chosen.clone());
        self.text.replace(text);
        self.access = if self.unsigned_only() {
            Access::Unsigned
        } else {
            access
        };
        let found = self.region_found();
        let fields = &mut self.fields;
        fields.take_row(place, settings, &self.access, found.as_ref());
        self.state = State::Choosing(Line::Nothing);
        true
    }

    /// The region that a run asks if nobody says one, as far as `~/.aws` has been
    /// read: `None` while that could still name another.
    fn region_found(&self) -> Option<Asked> {
        let profiles = self.profiles.as_ref();
        let found = connect::found_region(&self.access, &self.sources.variables, profiles);
        let known = profiles.is_some()
            || match found.from {
                RegionFrom::AwsRegion | RegionFrom::AwsDefaultRegion => true,
                RegionFrom::Said
                | RegionFrom::Row
                | RegionFrom::Listed
                | RegionFrom::Profile(_)
                | RegionFrom::Plain => false,
            };
        known.then_some(found)
    }

    /// What the region's field means while it is empty: what is asked then, for
    /// the bucket that the box names. Opening reads `~/.aws` again.
    pub(crate) fn region_when_empty(&self) -> Option<String> {
        let ran_in = split_pattern(self.text.value())
            .ok()
            .and_then(|arg| Some(self.fields.ran_in(&arg.bucket)?.name.clone()));
        ran_in.or_else(|| Some(self.region_found()?.name))
    }

    /// What the text and the fields ask for, or why they ask for nothing.
    fn wanted(&self) -> Result<Wanted, Refusal> {
        let arg = split_pattern(self.text.value()).map_err(|_no_bucket| Refusal::NothingNamed)?;
        Ok(Wanted {
            settings: self.fields.read()?,
            access: self.access.clone(),
            was_at: self.fields.expects(&arg.bucket).cloned(),
            ran_in: self.fields.ran_in(&arg.bucket).cloned(),
            arg,
        })
    }

    /// Open what the box has, with what the control and the fields show.
    fn open(&mut self) {
        let wanted = match self.wanted() {
            Ok(wanted) => wanted,
            Err(refusal) => {
                let named = Tried::Bucket(self.text.value().to_owned());
                return self.refuse(Refused::before(named, refusal));
            }
        };
        self.fields.agree(&self.access);
        let tried = Tried::Bucket(wanted.arg.bucket.clone());
        self.begin(tried, |sources, gate| {
            let attempt = (sources.connect)(wanted, gate);
            Box::pin(async move { Ok(Came::Bucket(Box::new(attempt.await?))) })
        });
    }

    /// S24: ask for the account's buckets, with what the control and the fields
    /// show. What is refused here agrees to no endpoint.
    fn list_buckets(&mut self) {
        let settings = match (self.fields.read(), &self.access) {
            (Ok(_), Access::Unsigned) => Err(Refusal::UnsignedList),
            (read, _) => read,
        };
        let settings = match settings {
            Ok(settings) => settings,
            Err(refusal) => return self.refuse(Refused::before(Tried::Buckets, refusal)),
        };
        self.fields.agree(&self.access);
        let wanted = WantedBuckets {
            access: self.access.clone(),
            settings,
            ran_in: self.fields.ran_in_last().cloned(),
        };
        self.begin(Tried::Buckets, |sources, gate| {
            let attempt = (sources.buckets)(wanted, gate);
            Box::pin(async move { Ok(Came::Buckets(Box::new(attempt.await?))) })
        });
    }

    /// Say why nothing came of it. The box has the keys.
    fn refuse(&mut self, refused: Refused) {
        self.focus = StartFocus::Box;
        self.state = State::Choosing(Line::Refused(refused));
    }

    fn begin(&mut self, tried: Tried, attempt: impl FnOnce(&Sources, HelperGate) -> Attempt<Came>) {
        let (reached, at_helper) = oneshot::channel();
        let (open, may_run) = oneshot::channel();
        let gate = HelperGate {
            reached,
            open: may_run,
        };
        let attempt = attempt(&self.sources, gate);
        let (tell, answer) = oneshot::channel();
        let tasks = Tasks::new();
        let work = async move {
            // An error is that the attempt was stopped.
            let _ = tell.send(attempt.await);
        };
        let _task = spawn_until_cancelled(tasks.0.root_token(), Lost::Query, work);
        self.state = State::Connecting(Connecting {
            tried,
            since: Instant::now(),
            tasks,
            answer: Some(answer),
            helper: HelperStage::None {
                reached: Some(at_helper),
                open,
            },
            helper_ended: false,
            waits_for: None,
        });
    }

    fn on_helper_next(&mut self) -> Flow {
        let State::Connecting(connecting) = &mut self.state else {
            return Flow::Continue;
        };
        match std::mem::replace(&mut connecting.helper, HelperStage::Runs) {
            HelperStage::None { reached: _, open } => {
                connecting.helper = HelperStage::Asked { open };
            }
            stage @ (HelperStage::Asked { .. } | HelperStage::Runs) => connecting.helper = stage,
        }
        if self.has_terminal() {
            return Flow::LendTerminal;
        }
        self.open_gate();
        Flow::Continue
    }

    /// Let the attempt run the `credential_process` that it waits to run.
    fn open_gate(&mut self) {
        if let State::Connecting(connecting) = &mut self.state
            && let HelperStage::Asked { .. } = connecting.helper
            && let HelperStage::Asked { open } =
                std::mem::replace(&mut connecting.helper, HelperStage::Runs)
        {
            // An error is that the attempt is over, which its answer says.
            let _ = open.send(());
        }
    }

    fn on_answer(&mut self, answered: Result<Came, Refused>) -> Flow {
        let State::Connecting(Connecting { helper, .. }) = &self.state else {
            return Flow::Continue;
        };
        let lent = !matches!(helper, HelperStage::None { .. }) && self.has_terminal();
        if lent {
            // The app heard no key meanwhile, and one may still be down.
            self.pane_key = Some(Instant::now());
        }
        match answered {
            Ok(Came::Buckets(buckets)) => {
                self.show(Some(Listed::new(*buckets)));
                self.focus = StartFocus::Box;
                let end = usize::MAX;
                self.text.act(TextAct::Select {
                    anchor: 0,
                    head: end,
                });
                self.state = State::Choosing(Line::Nothing);
                Flow::Continue
            }
            Ok(Came::Bucket(connected)) => {
                let connected = *connected;
                // This screen is done, and has no more use for its own.
                let fields = std::mem::replace(&mut self.fields, Fields::of(&self.given.opts));
                let kept = Kept {
                    given: self.given.clone(),
                    access: self.access.clone(),
                    chosen: self.chosen.clone(),
                    fields,
                };
                Flow::Open(Box::new(Opened { connected, kept }))
            }
            Err(refusal) => {
                if self.has_terminal() && refusal.why.helper_still_runs() {
                    return Flow::Fail(super::status::refusal_line(
                        &refusal,
                        self.sign_in_changes(),
                    ));
                }
                if let Refusal::ListedElsewhere { .. } = refusal.why {
                    // None of them can be opened any more.
                    self.fields.listed_elsewhere();
                    self.show(None);
                }
                self.refuse(refusal);
                Flow::Continue
            }
        }
    }
}
