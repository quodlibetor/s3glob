//! The start screen: where a bucket is chosen and opened, in the TUI when it is
//! given none, and in a window always (ARCHITECTURE.md § The start screen).
//!
//! [`Start`] is the whole screen, as a `Driver` is of the one after it: an app
//! polls [`Start::poll_input`], gives [`Start::apply`] what that and the person
//! say, and draws. [`handle_key`] is the one decider for what a key does, and
//! [`Start::apply`] for what everything does to the state. Whether a bucket
//! opens is `connect::checked`'s, and the words are `status`'s.

use std::future::Future as _;
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::time::{Instant, Interval, MissedTickBehavior};

use super::driver::{DOUBLE_CLICK, Held};
use super::input::{at_end, leaves_box, selection_move};
use super::key::{Key, KeyCode, Modifiers};
use super::line_edit::{Applied, Edit, Keymap, LineBox, TextAct, request};
use super::scroll::{Height, Move, Scroll, Wheel};
use crate::connect::{self, Access, Connected, Refusal, Wanted};
use crate::options::{GlobalOpts, split_pattern};
use crate::query_log::{self, Place, Saved};
use crate::retry::Retrier;
use crate::run_control::{ErrorPolicy, Lost, RunControl};
use crate::spawn::spawn_until_cancelled;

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
    /// Only while it has a row.
    List,
}

/// A row of the list, whose rows are fixed once read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavedRef(usize);

/// To the choice before or after the present one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Turn {
    Previous,
    Next,
}

/// What the button does, and says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Open what the box has.
    Open,
    /// Stop opening it.
    Stop,
}

/// What a click is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Box,
    /// The button, and what it said it does.
    Button(Action),
    SignIn,
    /// One of the control's arrows.
    Change(Turn),
    Row(SavedRef),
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
    /// What the app's own text box did to the text.
    Text(TextAct),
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
    /// The names of the profiles of `~/.aws`.
    Profiles(Vec<String>),
    Tick,
}

/// How an attempt to connect ended.
pub struct Answer(Result<Connected, Refusal>);

/// The searches of earlier runs, as they were read.
pub struct SavedRows(Vec<Saved>);

/// What the app does after an input.
pub enum Flow {
    Continue,
    /// Put this on the clipboard.
    Copy(String),
    /// Only with `Keymap::Terminal`: give the terminal back to the person, who
    /// a program may ask for something, then apply [`Input::TerminalLent`].
    /// Until the next flow that isn't `Continue`, or the screen is no longer
    /// [`Start::is_connecting`], the app neither reads nor draws.
    LendTerminal,
    /// The bucket answered: the screen is done.
    Open(Box<Connected>),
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
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) const ALL: [StartFocus; 4] = [
        StartFocus::Box,
        StartFocus::Button,
        StartFocus::SignIn,
        StartFocus::List,
    ];

    /// In Tab's order, which wraps, and passes over a list with no row. The
    /// control comes before the button, which is drawn before it: a key opens
    /// from the box, but only the control changes the sign-in.
    fn next(self, list: ListAt) -> Self {
        match (self, list) {
            (StartFocus::Box, _) => StartFocus::SignIn,
            (StartFocus::SignIn, _) => StartFocus::Button,
            (StartFocus::Button, ListAt::NoRows) | (StartFocus::List, _) => StartFocus::Box,
            (StartFocus::Button, ListAt::FirstRow | ListAt::Below | ListAt::OffScreen) => {
                StartFocus::List
            }
        }
    }

    fn prev(self, list: ListAt) -> Self {
        match (self, list) {
            (StartFocus::Box, ListAt::NoRows) | (StartFocus::List, _) => StartFocus::Button,
            (StartFocus::Box, ListAt::FirstRow | ListAt::Below | ListAt::OffScreen) => {
                StartFocus::List
            }
            (StartFocus::Button, _) => StartFocus::SignIn,
            (StartFocus::SignIn, _) => StartFocus::Box,
        }
    }
}

/// Apply `key` to the focus and the text while nothing connects
/// (ARCHITECTURE.md § The start screen § The keys and the mouse has the table).
pub(crate) fn handle_key(
    focus: &mut StartFocus,
    text: &mut LineBox,
    list: ListAt,
    keymap: Keymap,
    key: Key,
) -> KeyOutcome {
    use StartFocus as F;
    if key.is_ctrl_c() {
        return KeyOutcome::Quit;
    }
    let code = match *focus {
        F::Box => match leaves_box(&key, keymap) {
            Some(code) => code,
            None => return edited(text.apply(&key, keymap)),
        },
        F::Button | F::SignIn | F::List => key.code,
    };
    match (*focus, code) {
        (at, KeyCode::Tab) => *focus = at.next(list),
        (at, KeyCode::BackTab) => *focus = at.prev(list),
        (F::Box | F::Button | F::SignIn, KeyCode::Down) => {
            if list != ListAt::NoRows {
                *focus = F::List;
                return KeyOutcome::Move(Move::Home);
            }
        }
        (F::Box | F::Button | F::SignIn, KeyCode::Enter) => return KeyOutcome::Open,
        (F::Box, KeyCode::Right) if at_end(text) => *focus = F::Button,
        (F::Box, _) => return edited(text.apply(&key, keymap)),
        (F::Button | F::SignIn | F::List, KeyCode::Esc) => *focus = F::Box,
        (F::Button | F::SignIn | F::List, KeyCode::Char('q')) => return KeyOutcome::Quit,
        (F::Button, KeyCode::Left) => *focus = F::Box,
        (F::Button, KeyCode::Right) => *focus = F::SignIn,
        (F::SignIn, KeyCode::Left) => return KeyOutcome::Change(Turn::Previous),
        (F::SignIn, KeyCode::Right) => return KeyOutcome::Change(Turn::Next),
        (F::Button | F::SignIn, _) => return type_into_box(focus, text, key, keymap),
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

type Attempt = BoxFuture<'static, Result<Connected, Refusal>>;

/// What the screen waits for. A program's are real ones, and a test's say what
/// the test does.
pub(crate) struct Sources {
    /// `None` with no log.
    pub(crate) saved: Option<oneshot::Receiver<Vec<Saved>>>,
    pub(crate) profiles: oneshot::Receiver<Vec<String>>,
    /// The profile that the usual credentials are, `AWS_PROFILE`'s.
    pub(crate) usual_profile: Option<String>,
    pub(crate) connect: Box<dyn Fn(Wanted, HelperGate) -> Attempt + Send>,
}

/// An attempt to connect.
struct Connecting {
    bucket: String,
    since: Instant,
    /// Dropped with this, so that no late answer has a place to go.
    _tasks: Tasks,
    /// `None` once it has been taken.
    answer: Option<oneshot::Receiver<Result<Connected, Refusal>>>,
    helper: HelperStage,
}

/// How far the attempt is with a `credential_process`.
enum HelperStage {
    /// It has come to none.
    None {
        reached: Option<oneshot::Receiver<()>>,
        open: oneshot::Sender<()>,
    },
    /// The app is asked for the terminal.
    Asked {
        open: oneshot::Sender<()>,
    },
    Runs,
}

enum State {
    /// With why the last attempt was refused, until the text or the sign-in
    /// changes.
    Choosing(Option<Refusal>),
    Connecting(Connecting),
}

/// What the message lines say.
pub(crate) enum Message<'a> {
    Nothing,
    Refused(&'a Refusal),
    Connecting {
        bucket: &'a str,
        elapsed: Duration,
        /// Whether a `credential_process` may be waiting for the person.
        helper: bool,
    },
}

/// The list of earlier searches.
pub(crate) enum Searches<'a> {
    /// No history is kept.
    None,
    Reading,
    Read(&'a [Saved]),
}

/// The start screen.
pub struct Start {
    keymap: Keymap,
    /// Whether the options allow no credentials at all.
    unsigned_only: bool,
    text: LineBox,
    /// What the control shows.
    access: Access,
    /// What the person last chose on it: what a row that doesn't say gets.
    chosen: Access,
    profiles: Vec<String>,
    focus: StartFocus,
    saved: Option<Vec<Saved>>,
    scroll: Scroll,
    viewport: StartViewport,
    state: State,
    /// When an input last changed [`Self::action`].
    acts_since: Option<Instant>,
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
    pub fn new(config: StartConfig, viewport: StartViewport) -> Self {
        let StartConfig {
            opts,
            retrier,
            log,
            keymap,
            first,
        } = config;
        let tasks = Tasks::new();
        let saved = log.clone().map(|log| query_log::read_saved(log, &tasks.0));
        let (read, profiles) = oneshot::channel();
        let names = async move {
            // An error is that the screen is gone.
            let _ = read.send(connect::profile_names().await);
        };
        let _task = spawn_until_cancelled(tasks.0.root_token(), Lost::Query, names);
        let (asks, unsigned_only) = (opts.clone(), opts.no_sign_request);
        let connect = move |wanted, gate: HelperGate| -> Attempt {
            let (opts, log, retrier) = (asks.clone(), log.clone(), retrier.clone());
            Box::pin(connect::checked(opts, wanted, log, retrier, gate.pass()))
        };
        let sources = Sources {
            saved,
            profiles,
            usual_profile: connect::usual_profile(),
            connect: Box::new(connect),
        };
        let start = Self::over(sources, unsigned_only, keymap, viewport);
        let mut start = Start {
            _readings: Some(tasks),
            ..start
        };
        if let Some(first) = first {
            start.open_first(first);
        }
        start
    }

    /// Open `text` as if it had been typed and entered. Must be called inside a
    /// tokio runtime.
    pub(crate) fn open_first(&mut self, text: String) {
        self.text.replace(text);
        self.open(None);
    }

    pub(crate) fn over(
        sources: Sources,
        unsigned_only: bool,
        keymap: Keymap,
        viewport: StartViewport,
    ) -> Self {
        let access = if unsigned_only {
            Access::Unsigned
        } else {
            Access::Usual
        };
        let mut tick = tokio::time::interval_at(Instant::now() + TICK, TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Start {
            keymap,
            unsigned_only,
            text: LineBox::default(),
            chosen: access.clone(),
            access,
            profiles: Vec::new(),
            focus: StartFocus::Box,
            saved: None,
            scroll: Scroll::TOP,
            viewport,
            state: State::Choosing(None),
            acts_since: None,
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

    pub fn text(&self) -> &LineBox {
        &self.text
    }

    /// Whether the control has more than one choice.
    pub fn sign_in_changes(&self) -> bool {
        !self.unsigned_only
    }

    pub fn focus(&self) -> StartFocus {
        self.focus
    }

    /// Whether `at` has the keys: nothing has while a bucket is being opened.
    pub fn has_keys(&self, at: StartFocus) -> bool {
        !self.is_connecting() && self.focus == at
    }

    /// Whether `key` types its character into the box, so that an app may let its
    /// platform compose it: the one decider.
    pub fn types_in_box(&self, key: &Key) -> bool {
        let types = matches!(request(key, self.keymap), Some(Edit::Insert(_)));
        types && self.has_keys(StartFocus::Box)
    }

    /// What Copy puts on the clipboard: the one decider.
    pub fn copied(&self) -> Option<String> {
        if !self.has_keys(StartFocus::Box) {
            return None;
        }
        self.text.selected_text()
    }

    pub(crate) fn access(&self) -> &Access {
        &self.access
    }

    /// Whether a bucket is being opened. The box and the control take nothing
    /// then.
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
        self.keymap == Keymap::Terminal
    }

    /// Whether earlier searches are kept, and so whether there is a list.
    pub fn has_list(&self) -> bool {
        self.keeps_history
    }

    /// How many rows the list has.
    pub fn rows(&self) -> usize {
        self.saved.as_ref().map_or(0, Vec::len)
    }

    pub fn scroll(&self) -> Scroll {
        self.scroll
    }

    /// A name for the row at `index`, if there is one.
    pub fn row_ref(&self, index: usize) -> Option<SavedRef> {
        (index < self.rows()).then_some(SavedRef(index))
    }

    pub(crate) fn row(&self, index: usize) -> Option<&Saved> {
        self.saved.as_ref()?.get(index)
    }

    pub(crate) fn searches(&self) -> Searches<'_> {
        match &self.saved {
            Some(rows) => Searches::Read(rows),
            None if self.keeps_history => Searches::Reading,
            None => Searches::None,
        }
    }

    pub(crate) fn message(&self) -> Message<'_> {
        match &self.state {
            State::Choosing(None) => Message::Nothing,
            State::Choosing(Some(refusal)) => Message::Refused(refusal),
            State::Connecting(connecting) => Message::Connecting {
                bucket: &connecting.bucket,
                elapsed: connecting.since.elapsed(),
                helper: !matches!(connecting.helper, HelperStage::None { .. }),
            },
        }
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

    /// What the control goes through. A profile that a row brought and that
    /// isn't in `~/.aws` is there while it is the present one. The profile that
    /// the usual credentials are is one choice, by whichever name it was taken.
    fn choices(&self) -> Vec<Access> {
        if self.unsigned_only {
            return vec![Access::Unsigned];
        }
        let usual = self.usual_profile();
        let first = match &self.access {
            Access::Profile(name) if Some(name.as_str()) == usual => self.access.clone(),
            Access::Profile(_) | Access::Usual | Access::Unsigned => Access::Usual,
        };
        let others = self.profiles.iter();
        let others = others.filter(|name| Some(name.as_str()) != usual);
        let profiles = others.cloned().map(Access::Profile);
        let mut all: Vec<Access> = std::iter::once(first).chain(profiles).collect();
        if self.access != Access::Unsigned && !all.contains(&self.access) {
            all.push(self.access.clone());
        }
        all.push(Access::Unsigned);
        all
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
                    Err(Refusal::Other {
                        bucket: connecting.bucket.clone(),
                        detail: "s3glob failed while it connected".to_owned(),
                    })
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

    /// Apply `input`: S1 to S19 of ARCHITECTURE.md § The start screen §
    /// States. Must be called inside a tokio runtime.
    pub fn apply(&mut self, input: Input) -> Flow {
        let before = self.action();
        let flow = self.apply_input(input);
        if self.action() != before {
            self.acts_since = Some(Instant::now());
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
            Input::Text(act) => {
                if !self.is_connecting() {
                    self.focus = StartFocus::Box;
                    let applied = self.text.act(act);
                    return self.on_outcome(edited(applied));
                }
            }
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
            Input::Profiles(names) => self.profiles = names,
            Input::Close => return Flow::Quit,
            Input::Other | Input::Tick => {}
        }
        Flow::Continue
    }

    fn on_key(&mut self, key: Key, held: Held) -> Flow {
        if self.is_connecting() {
            match key.code {
                _ if key.is_ctrl_c() => return Flow::Quit,
                KeyCode::Esc => self.stop(),
                // Pasted into the box, after a line end that opened it, it is
                // text that comes too late.
                KeyCode::Char('q') if self.focus != StartFocus::Box => return Flow::Quit,
                _ => {}
            }
            return Flow::Continue;
        }
        if key.code == KeyCode::Enter && held == Held::Yes {
            return Flow::Continue;
        }
        let list = self.list_at();
        let outcome = handle_key(&mut self.focus, &mut self.text, list, self.keymap, key);
        self.on_outcome(outcome)
    }

    fn on_outcome(&mut self, outcome: KeyOutcome) -> Flow {
        match outcome {
            KeyOutcome::Nothing => {}
            KeyOutcome::Edited(killed) => {
                self.state = State::Choosing(None);
                if let Some(text) = killed {
                    return Flow::Copy(text);
                }
            }
            KeyOutcome::Open => self.open(None),
            KeyOutcome::OpenRow => {
                if let Some(place) = self.take_row() {
                    self.open(Some(place));
                }
            }
            KeyOutcome::EditRow => {
                if self.take_row().is_some() {
                    self.focus = StartFocus::Box;
                }
            }
            KeyOutcome::ShowRow => self.scroll_list(Scroll::show),
            KeyOutcome::Move(step) => {
                self.scroll_list(|scroll, len, height| scroll.moved(step, len, height));
            }
            KeyOutcome::Change(turn) => self.change(turn),
            KeyOutcome::Quit => return Flow::Quit,
        }
        Flow::Continue
    }

    fn on_click(&mut self, target: Target) {
        match target {
            Target::Button(action) => self.on_button(action),
            _ if self.is_connecting() => {}
            Target::Box => self.focus = StartFocus::Box,
            Target::SignIn => self.focus = StartFocus::SignIn,
            Target::Change(turn) => {
                self.focus = StartFocus::SignIn;
                self.change(turn);
            }
            Target::Row(SavedRef(index)) => {
                self.focus = StartFocus::List;
                self.scroll_list(|scroll, len, height| scroll.select(index, len, height));
                if let Some(place) = self.take_row() {
                    self.open(Some(place));
                }
            }
        }
    }

    /// Do what Enter in the box or Esc does. But a click that was for the other
    /// action does nothing, nor one that may have been: the second of a double
    /// click, or one that a refusal came before.
    fn on_button(&mut self, action: Action) {
        let stands = |since: Instant| since.elapsed() >= DOUBLE_CLICK;
        if action != self.action() || !self.acts_since.is_none_or(stands) {
            return;
        }
        match action {
            Action::Open => {
                self.focus = StartFocus::Box;
                self.open(None);
            }
            Action::Stop => self.stop(),
        }
    }

    /// Stop the attempt.
    fn stop(&mut self) {
        self.state = State::Choosing(None);
    }

    fn change(&mut self, turn: Turn) {
        let choices = self.choices();
        let at = choices.iter().position(|c| *c == self.access).unwrap_or(0);
        let to = match turn {
            Turn::Previous => (at + choices.len() - 1) % choices.len(),
            Turn::Next => (at + 1) % choices.len(),
        };
        if to != at
            && let Some(access) = choices.into_iter().nth(to)
        {
            self.chosen = access.clone();
            self.access = access;
            self.state = State::Choosing(None);
        }
    }

    /// Put the selected row's text and sign-in in place, and say where it was.
    fn take_row(&mut self) -> Option<Place> {
        let row = self.row(self.scroll.selected)?;
        let (text, place) = (row.text(), row.place.clone());
        // One that doesn't say must not get what an earlier row put there.
        let access = row.access.clone().unwrap_or_else(|| self.chosen.clone());
        self.text.replace(text);
        self.access = if self.unsigned_only {
            Access::Unsigned
        } else {
            access
        };
        self.state = State::Choosing(None);
        Some(place)
    }

    /// Open what the box has, with what the control shows. `was_at` is where a
    /// picked row was.
    fn open(&mut self, was_at: Option<Place>) {
        let Ok(arg) = split_pattern(self.text.value()) else {
            self.focus = StartFocus::Box;
            self.state = State::Choosing(Some(Refusal::NothingNamed));
            return;
        };
        let bucket = arg.bucket.clone();
        let (reached, at_helper) = oneshot::channel();
        let (open, may_run) = oneshot::channel();
        let gate = HelperGate {
            reached,
            open: may_run,
        };
        let wanted = Wanted {
            arg,
            access: self.access.clone(),
            was_at,
        };
        let attempt = (self.sources.connect)(wanted, gate);
        let (tell, answer) = oneshot::channel();
        let tasks = Tasks::new();
        let work = async move {
            // An error is that the attempt was stopped.
            let _ = tell.send(attempt.await);
        };
        let _task = spawn_until_cancelled(tasks.0.root_token(), Lost::Query, work);
        self.state = State::Connecting(Connecting {
            bucket,
            since: Instant::now(),
            _tasks: tasks,
            answer: Some(answer),
            helper: HelperStage::None {
                reached: Some(at_helper),
                open,
            },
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

    fn on_answer(&mut self, answered: Result<Connected, Refusal>) -> Flow {
        if !self.is_connecting() {
            return Flow::Continue;
        }
        match answered {
            Ok(connected) => Flow::Open(Box::new(connected)),
            Err(refusal) => {
                if self.has_terminal() && refusal.helper_still_runs() {
                    return Flow::Fail(super::status::refusal_line(
                        &refusal,
                        self.sign_in_changes(),
                    ));
                }
                self.focus = StartFocus::Box;
                self.state = State::Choosing(Some(refusal));
                Flow::Continue
            }
        }
    }
}
