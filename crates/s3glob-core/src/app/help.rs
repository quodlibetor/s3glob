//! The help that both apps show over their lists: what a pattern finds, and which
//! key does what (ARCHITECTURE.md § TUI § The help). Its words, its keys and what
//! opens and closes it are here, for the start screen and for an open bucket.

use super::input::{Hint, KeyClass, selection_move};
use super::key::{Key, KeyCode, Modifiers};
use super::line_edit::Keymap;
use super::scroll::Move;
use crate::glob_matcher::escape_literal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HelpTab {
    Patterns,
    Keys,
}

impl HelpTab {
    pub const ALL: [HelpTab; 2] = [HelpTab::Patterns, HelpTab::Keys];

    pub fn words(self) -> &'static str {
        match self {
            HelpTab::Patterns => "Patterns",
            HelpTab::Keys => "Keys",
        }
    }

    /// The one before and after it, both ways round.
    fn other(self) -> Self {
        match self {
            HelpTab::Patterns => HelpTab::Keys,
            HelpTab::Keys => HelpTab::Patterns,
        }
    }
}

/// Which screen it is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HelpOf {
    Start,
    Bucket,
}

/// What a key does to the open help.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HelpDoes {
    Nothing,
    Close,
    Show(HelpTab),
    Scroll(Move),
    Quit,
}

/// The tab that `key` opens the help on, if it does: the one decider. In a text box
/// `?` is text.
pub(super) fn opened_by(key: &Key, in_text_box: bool) -> Option<HelpTab> {
    if !key.modifiers.at_most_shift() {
        return None;
    }
    match key.code {
        KeyCode::F1 => Some(HelpTab::Patterns),
        KeyCode::Char('?') if !in_text_box => Some(HelpTab::Keys),
        _ => None,
    }
}

/// The key that opens it where the person is, for what an app draws.
pub(super) fn opener(in_text_box: bool) -> &'static str {
    if in_text_box { "F1" } else { "?" }
}

/// What `key` does while the help is open on `tab`: H4 to H9 of ARCHITECTURE.md § TUI §
/// The help. None of them reaches what is behind it, and F1 and `?` do nothing: a
/// terminal can't tell a held one, and after a `?` that a glob begins with, a `d` must
/// not reach the list.
pub(super) fn handle_key(tab: HelpTab, key: Key) -> HelpDoes {
    if key.is_ctrl_c() {
        return HelpDoes::Quit;
    }
    match key.code {
        KeyCode::Esc => HelpDoes::Close,
        KeyCode::Tab | KeyCode::BackTab | KeyCode::Left | KeyCode::Right => {
            HelpDoes::Show(tab.other())
        }
        KeyCode::Char(' ') if key.modifiers.at_most_shift() => HelpDoes::Scroll(Move::PageDown),
        code => selection_move(code).map_or(HelpDoes::Nothing, HelpDoes::Scroll),
    }
}

/// What a click on a control of the help does, or on the one that opens it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HelpClick {
    Open,
    Close,
    Show(HelpTab),
}

/// The tab that is open after a click, where `open` was: the one decider.
pub(super) fn on_click(open: Option<HelpTab>, click: HelpClick) -> Option<HelpTab> {
    match (click, open) {
        (HelpClick::Open, None) => Some(HelpTab::Patterns),
        (HelpClick::Close, _) => None,
        (HelpClick::Show(tab), Some(_)) => Some(tab),
        (HelpClick::Open, Some(_)) | (HelpClick::Show(_), None) => open,
    }
}

/// The key hints while it is open.
pub(super) const HINTS: &[Hint] = &[
    Hint::acts(
        &[KeyClass::Tab, KeyClass::Left, KeyClass::Right],
        "Tab or ←→: the other tab",
    ),
    Hint::acts(&[KeyClass::Esc], "Esc: close"),
];

/// A pattern and what it finds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Example {
    pub pattern: String,
    pub finds: &'static str,
}

/// The Patterns tab's rows, as they are with `/` for the delimiter.
/// `each_example_finds_what_it_says` lists each.
pub(crate) const EXAMPLES: [(&str, &str); 5] = [
    ("logs/*", "everything directly inside logs"),
    ("logs/*.csv", "the .csv files directly inside logs"),
    (
        "logs/**.csv",
        "the .csv files in logs and in every folder under it",
    ),
    (
        "logs/2024-0?.csv",
        "2024-01.csv, 2024-02.csv …: ? is any one character",
    ),
    (
        "photos/*.{png,jpg}",
        "the .png and the .jpg files directly inside photos",
    ),
];

/// The Patterns tab's rows, where `delimiter` is in use.
pub fn examples(delimiter: char) -> [Example; EXAMPLES.len()] {
    EXAMPLES.map(|(pattern, finds)| Example {
        pattern: with(pattern, delimiter),
        finds,
    })
}

/// `pattern` with `delimiter` for each `/`, as a pattern has it.
fn with(pattern: &str, delimiter: char) -> String {
    pattern.replace('/', &escape_literal(&delimiter.to_string()))
}

/// What stands above the examples.
pub fn lead(of: HelpOf, delimiter: char) -> String {
    let begins = match of {
        // What ends the bucket's name is always a /.
        HelpOf::Start => format!(
            "Type the bucket's name, a / and a pattern, as in my-bucket/{}. A *",
            with("logs/*", delimiter)
        ),
        HelpOf::Bucket => "A * in a pattern".to_owned(),
    };
    let next = match delimiter {
        ' ' => "space".to_owned(),
        '\t' => "tab".to_owned(),
        delimiter => delimiter.to_string(),
    };
    let written = with("/", delimiter);
    let as_written = if written.chars().eq([delimiter]) {
        String::new()
    } else {
        format!(", which a pattern has as {written}")
    };
    format!("{begins} stands for any characters, up to the next {next}{as_written}.")
}

/// A key that the Keys tab names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HelpKey {
    F1,
    Question,
    Tab,
    /// It goes back to the start screen.
    Back,
    CtrlC,
    CtrlL,
    CtrlR,
    Q,
    Up,
    Down,
    Left,
    Right,
    Space,
    Enter,
    Esc,
    P,
    D,
    R,
    X,
    E,
}

impl HelpKey {
    /// How `keymap`'s people read it, and its press: `None` where it does nothing.
    pub(crate) fn on(self, keymap: Keymap) -> Option<(&'static str, Key)> {
        let plain = |code| Key::new(code, Modifiers::NONE);
        let letter = |c| plain(KeyCode::Char(c));
        let ctrl = |c| Key::new(KeyCode::Char(c), Modifiers::CTRL);
        Some(match self {
            HelpKey::F1 => ("F1", plain(KeyCode::F1)),
            HelpKey::Question => ("?", letter('?')),
            HelpKey::Tab => ("Tab", plain(KeyCode::Tab)),
            HelpKey::Back => match keymap {
                // The window's menu has it.
                Keymap::Mac => ("Cmd-O", Key::new(KeyCode::Char('o'), Modifiers::SUPER)),
                Keymap::Terminal | Keymap::Linux | Keymap::Windows => ("Ctrl-O", ctrl('o')),
            },
            HelpKey::CtrlC => match keymap {
                Keymap::Terminal => ("Ctrl-C", ctrl('c')),
                // It copies, or is nothing.
                Keymap::Mac | Keymap::Linux | Keymap::Windows => return None,
            },
            HelpKey::CtrlL => ("Ctrl-L", ctrl('l')),
            HelpKey::CtrlR => ("Ctrl-R", ctrl('r')),
            HelpKey::Q => ("q", letter('q')),
            HelpKey::Up => ("↑", plain(KeyCode::Up)),
            HelpKey::Down => ("↓", plain(KeyCode::Down)),
            HelpKey::Left => ("←", plain(KeyCode::Left)),
            HelpKey::Right => ("→", plain(KeyCode::Right)),
            HelpKey::Space => ("Space", letter(' ')),
            HelpKey::Enter => ("Enter", plain(KeyCode::Enter)),
            HelpKey::Esc => ("Esc", plain(KeyCode::Esc)),
            HelpKey::P => ("p", letter('p')),
            HelpKey::D => ("d", letter('d')),
            HelpKey::R => ("r", letter('r')),
            HelpKey::X => ("x", letter('x')),
            HelpKey::E => ("e", letter('e')),
        })
    }
}

/// The chord that goes back from an open bucket, as a person reads it.
pub fn back_chord(keymap: Keymap) -> &'static str {
    HelpKey::Back.on(keymap).map_or("", |(words, _)| words)
}

/// What a key of the Keys tab does. `each_listed_key_does_what_it_says` has how each
/// is seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Act {
    Help,
    NextControl,
    NextOutsideResults,
    AnotherBucket,
    Quit,
    QuitNow,
    MoveInResults,
    Mark,
    EditRow,
    ListRow,
    Preview,
    Download,
    ClearMarks,
    ToHistory,
    ToResults,
    Recall,
    Rerun,
    DownloadAgain,
    StopDownload,
    Scroll,
    DownloadFile,
    ReadOn,
    ClosePreview,
    SwapList,
    OpenBox,
    ToList,
    MoveInList,
    OpenRow,
    EditSaved,
    ToBox,
}

impl Act {
    fn words(self) -> &'static str {
        match self {
            Act::Help => "help; in a text box only F1",
            Act::NextControl => "the next control",
            Act::NextOutsideResults => "next control, outside results",
            Act::AnotherBucket => "open another bucket",
            Act::Quit => "quit, outside a text box",
            Act::QuitNow => "quit",
            Act::MoveInResults | Act::MoveInList => "move",
            Act::Mark => "mark, to download together",
            Act::EditRow => "edit its name as a pattern",
            Act::ListRow => "list what is inside it",
            Act::Preview => "preview the file",
            Act::Download => "download what was found",
            Act::ClearMarks => "clear the marks",
            Act::ToHistory => "come here from the results",
            Act::ToResults => "back to the results",
            Act::Recall => "edit that pattern again",
            Act::Rerun => "run it again",
            Act::DownloadAgain => "download what it finds",
            Act::StopDownload => "stop its download",
            Act::Scroll => "scroll",
            Act::DownloadFile => "download the file",
            Act::ReadOn => "read on, where offered",
            Act::ClosePreview => "close it",
            Act::SwapList => "your buckets, or searches",
            Act::OpenBox => "open what you typed",
            Act::ToList => "go to the list",
            Act::OpenRow => "open it",
            Act::EditSaved => "edit it first",
            Act::ToBox => "back to the box",
        }
    }
}

/// Keys that do the same.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Row {
    pub(crate) keys: &'static [HelpKey],
    pub(crate) act: Act,
}

const fn row(keys: &'static [HelpKey], act: Act) -> Row {
    Row { keys, act }
}

const HELP: Row = row(&[HelpKey::F1, HelpKey::Question], Act::Help);
const QUIT: Row = row(&[HelpKey::Q], Act::Quit);
const QUIT_NOW: Row = row(&[HelpKey::CtrlC], Act::QuitNow);
const UP_DOWN: &[HelpKey] = &[HelpKey::Up, HelpKey::Down];

const OF_BUCKET: &[(&str, &[Row])] = &[
    (
        "Anywhere",
        &[
            HELP,
            row(&[HelpKey::Tab], Act::NextOutsideResults),
            row(&[HelpKey::Back], Act::AnotherBucket),
            QUIT,
            QUIT_NOW,
        ],
    ),
    (
        "In the results",
        &[
            row(UP_DOWN, Act::MoveInResults),
            row(&[HelpKey::Tab], Act::ListRow),
            row(&[HelpKey::Enter], Act::EditRow),
            row(&[HelpKey::P], Act::Preview),
            row(&[HelpKey::D], Act::Download),
            row(&[HelpKey::Space], Act::Mark),
            row(&[HelpKey::Esc], Act::ClearMarks),
        ],
    ),
    (
        "In the history",
        &[
            row(&[HelpKey::Right], Act::ToHistory),
            row(&[HelpKey::Left], Act::ToResults),
            row(&[HelpKey::Enter], Act::Recall),
            row(&[HelpKey::R], Act::Rerun),
            row(&[HelpKey::D], Act::DownloadAgain),
            row(&[HelpKey::X], Act::StopDownload),
        ],
    ),
    (
        "In a preview",
        &[
            row(UP_DOWN, Act::Scroll),
            row(&[HelpKey::D], Act::DownloadFile),
            row(&[HelpKey::CtrlR], Act::ReadOn),
            row(&[HelpKey::Esc], Act::ClosePreview),
        ],
    ),
];

const OF_START: &[(&str, &[Row])] = &[
    (
        "Anywhere",
        &[
            HELP,
            row(&[HelpKey::Tab], Act::NextControl),
            row(&[HelpKey::CtrlL], Act::SwapList),
            QUIT,
            QUIT_NOW,
        ],
    ),
    (
        "In the bucket's box",
        &[
            row(&[HelpKey::Enter], Act::OpenBox),
            row(&[HelpKey::Down], Act::ToList),
        ],
    ),
    (
        "In the list",
        &[
            row(UP_DOWN, Act::MoveInList),
            row(&[HelpKey::Enter], Act::OpenRow),
            row(&[HelpKey::E], Act::EditSaved),
            row(&[HelpKey::Esc], Act::ToBox),
        ],
    ),
];

pub(crate) fn rows(of: HelpOf) -> &'static [(&'static str, &'static [Row])] {
    match of {
        HelpOf::Start => OF_START,
        HelpOf::Bucket => OF_BUCKET,
    }
}

/// Where some keys do what is said of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub title: &'static str,
    /// Keys, and what they do.
    pub rows: Vec<(String, &'static str)>,
}

/// The Keys tab, as `keymap`'s people read it.
pub fn places(of: HelpOf, keymap: Keymap) -> Vec<Place> {
    let row = |Row { keys, act }: &Row| {
        let keys: Vec<_> = keys.iter().filter_map(|key| key.on(keymap)).collect();
        let words: Vec<_> = keys.into_iter().map(|(words, _)| words).collect();
        (!words.is_empty()).then(|| (words.join(" "), act.words()))
    };
    let place = |(title, rows): &(&'static str, &'static [Row])| Place {
        title,
        rows: rows.iter().filter_map(row).collect(),
    };
    rows(of).iter().map(place).collect()
}
