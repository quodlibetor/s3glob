//! The text selected with the mouse, over the `tui-panel-select` crate's
//! `SelectablePanel`. ARCHITECTURE.md § TUI § The mouse.
//!
//! [`runs`] splits a line into the units it is drawn as, and is the only
//! source of a selection's ends. [`Selection::on_mouse`] is the one decider
//! for what a button event does to the selection, and [`Selection::check`]
//! for whether it still stands.

use std::sync::Arc;

use ratatui::layout::{Position, Rect};
use tui_panel_select::{ClipboardMode, SelectablePanel, WrapMode};

use super::clipboard::{self, Env};
use super::line_view::{Drawn, columns, graphemes};
use super::render::Shown;
use s3glob::app::input::Pane;
use s3glob::app::status::HIDDEN;

/// One unit of a line as drawn: a grapheme, or the `…` that ends a cut line
/// with everything it hides. It is selected whole or not at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Run {
    /// Its first and last characters, by their number in the text.
    pub(crate) first: usize,
    pub(crate) last: usize,
    pub(crate) columns: usize,
    /// What is drawn for it.
    pub(crate) symbol: String,
}

/// The runs `text`, from `render::shown`, is drawn as in `width` columns.
/// They cover it once, in order, each in at least one column.
pub(crate) fn runs(text: &str, width: usize) -> Vec<Run> {
    if width == 0 {
        return Vec::new();
    }
    let mut runs = Vec::new();
    let mut first = 0;
    for Drawn { symbol, chars } in graphemes(text) {
        runs.push(Run {
            first,
            last: first + chars - 1,
            columns: columns(&symbol),
            symbol,
        });
        first += chars;
    }
    if runs.iter().map(|run| run.columns).sum::<usize>() <= width {
        return runs;
    }
    let mut used = 0;
    let kept = runs
        .iter()
        .take_while(|run| {
            used += run.columns;
            // The `…` takes a column.
            used < width
        })
        .count();
    runs.truncate(kept);
    runs.push(Run {
        first: runs.last().map_or(0, |run| run.last + 1),
        last: first - 1,
        columns: columns(HIDDEN),
        symbol: HIDDEN.to_owned(),
    });
    runs
}

/// A pane's lines and where they are drawn.
pub(crate) struct PaneText {
    /// The pane inside its border.
    pub(crate) inner: Rect,
    /// Screen rows per line: an item may have more rows than the one its
    /// text is on.
    pub(crate) rows_each: u16,
    pub(crate) lines: Vec<Shown>,
}

impl PaneText {
    /// The line of the item `at` is on, any of its rows and columns.
    fn line_at(&self, at: Position) -> Option<usize> {
        let line = usize::from(at.y.checked_sub(self.inner.y)? / self.rows_each);
        (self.inner.contains(at) && line < self.lines.len()).then_some(line)
    }

    /// The line nearest to `at`, and the run nearest to it on that line;
    /// `None` when there is no line, or no room for its text.
    fn nearest(&self, at: Position) -> Option<(usize, Run)> {
        let below = usize::from(at.y.saturating_sub(self.inner.y) / self.rows_each);
        let line = below.min(self.lines.len().checked_sub(1)?);
        let Shown { lead, text } = &self.lines[line];
        let lead = columns(lead);
        let mut left = usize::from(at.x.saturating_sub(self.inner.x)).saturating_sub(lead);
        let mut runs = runs(text, usize::from(self.inner.width).saturating_sub(lead));
        let under = runs.iter().position(|run| {
            let here = left < run.columns;
            left = left.saturating_sub(run.columns);
            here
        });
        let run = match under {
            Some(i) => runs.swap_remove(i),
            None => runs.pop()?,
        };
        Some((line, run))
    }
}

/// An event of the left button.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Button {
    /// Over this pane, border included, or over none.
    Press(Option<Pane>),
    Drag,
    Release,
}

/// What a button event asks for, beside its change to the selection.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Act {
    Nothing,
    /// A click on this line of the pane's window.
    Click(Pane, usize),
    Copy {
        text: String,
        mode: ClipboardMode,
    },
}

/// What became of a copy, for the person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Notice {
    /// Sent; whether it arrived can't be known.
    Sent { lines: usize },
    /// The environment turns copying off.
    Off,
}

/// What the person is told after a copy, in place of the key hints. Whether
/// the text arrived can't be known: no reply says so.
pub(crate) fn copy_words(notice: Notice) -> String {
    match notice {
        Notice::Sent { lines } => {
            let s = if lines == 1 { "" } else { "s" };
            format!(
                "sent {lines} line{s} to the clipboard · not there? \
                 Shift+drag (iTerm2: Option+drag)"
            )
        }
        Notice::Off => "not copied: TUI_PANEL_SELECT_CLIPBOARD turns copying off".to_owned(),
    }
}

/// The mouse's hold on a pane's text. "Nothing selected" is its absence.
pub(crate) struct Selection {
    pane: Pane,
    state: State,
}

enum State {
    /// The button went down on an item and hasn't left the cell.
    Pressed {
        line: usize,
        text: String,
        /// `None` when the pane is too narrow to show any of the text.
        run: Option<Run>,
        at: Position,
    },
    Dragging {
        from: (usize, Run),
        panel: SelectablePanel,
    },
    Copied {
        panel: SelectablePanel,
        notice: Notice,
    },
}

impl Selection {
    /// Apply an event of the left button at `at`: M1 to M10 and M17 of the
    /// table in ARCHITECTURE.md § TUI § The mouse § The selection's states.
    /// `text` gives a pane's lines as drawn now.
    pub(crate) fn on_mouse(
        this: Option<Selection>,
        button: Button,
        at: Position,
        text: impl Fn(Pane) -> PaneText,
        env: &Env,
    ) -> (Option<Selection>, Act) {
        let (pane, from, mut panel) = match (button, this) {
            (Button::Press(pane), _) => {
                let pressed = pane.and_then(|pane| Selection::press(pane, at, &text(pane)));
                return (pressed, Act::Nothing);
            }
            (Button::Drag | Button::Release, None) => return (None, Act::Nothing),
            (Button::Drag | Button::Release, Some(Selection { pane, state })) => match state {
                State::Copied { .. } => {
                    return (Some(Selection { pane, state }), Act::Nothing);
                }
                State::Pressed { line, at: from, .. } if from == at => {
                    return match button {
                        Button::Release => (None, Act::Click(pane, line)),
                        Button::Press(_) | Button::Drag => {
                            (Some(Selection { pane, state }), Act::Nothing)
                        }
                    };
                }
                State::Pressed { run: None, .. } => return (None, Act::Nothing),
                State::Pressed {
                    line,
                    run: Some(run),
                    ..
                } => (pane, (line, run), panel_of(&text(pane).lines)),
                State::Dragging { from, panel } => (pane, from, panel),
            },
        };
        if let Some(to) = text(pane).nearest(at) {
            extend(&mut panel, &from, &to);
        }
        if button != Button::Release {
            let state = State::Dragging { from, panel };
            return (Some(Selection { pane, state }), Act::Nothing);
        }
        // Only spaces are selected.
        let Some(text) = panel.selected_text() else {
            return (None, Act::Nothing);
        };
        let mode = clipboard::mode(env, &text);
        let (notice, act) = if mode == ClipboardMode::None {
            (Notice::Off, Act::Nothing)
        } else {
            let lines = text.split('\n').count();
            (Notice::Sent { lines }, Act::Copy { text, mode })
        };
        let state = State::Copied { panel, notice };
        (Some(Selection { pane, state }), act)
    }

    fn press(pane: Pane, at: Position, shown: &PaneText) -> Option<Selection> {
        let line = shown.line_at(at)?;
        let state = State::Pressed {
            line,
            text: shown.lines[line].text.clone(),
            run: shown.nearest(at).map(|(_, run)| run),
            at,
        };
        Some(Selection { pane, state })
    }

    pub(crate) fn pane(&self) -> Pane {
        self.pane
    }

    /// The selection over its pane's `lines` as they are now, if each line
    /// it is on is where it was with the same text.
    pub(crate) fn check(mut self, lines: &[Shown]) -> Option<Selection> {
        match &mut self.state {
            State::Pressed { line, text, .. } => {
                if lines.get(*line).map(|shown| &shown.text) != Some(text) {
                    return None;
                }
            }
            State::Dragging { panel, .. } | State::Copied { panel, .. } => {
                let now = joined(lines);
                let old = panel.whole_text().unwrap_or_default();
                if old != now {
                    let old: Vec<&str> = old.split('\n').collect();
                    let stands = highlight(panel).iter().all(|&(line, _, _)| {
                        lines.get(line).map(|shown| shown.text.as_str()) == old.get(line).copied()
                    });
                    if !stands {
                        return None;
                    }
                    panel.set_content(Arc::from(now), WIDTH);
                }
            }
        }
        Some(self)
    }

    /// The selected characters of each selected line: the line, its first
    /// character and the one after its last.
    pub(crate) fn highlight(&self) -> Vec<(usize, usize, usize)> {
        match &self.state {
            State::Pressed { .. } => Vec::new(),
            State::Dragging { panel, .. } | State::Copied { panel, .. } => highlight(panel),
        }
    }

    /// What to tell the person, once the text was copied.
    pub(crate) fn notice(&self) -> Option<Notice> {
        match &self.state {
            State::Pressed { .. } | State::Dragging { .. } => None,
            State::Copied { notice, .. } => Some(*notice),
        }
    }

    /// The selected text; `None` with nothing but spaces.
    #[cfg(test)]
    pub(crate) fn text(&self) -> Option<String> {
        match &self.state {
            State::Pressed { .. } => None,
            State::Dragging { panel, .. } | State::Copied { panel, .. } => panel.selected_text(),
        }
    }

    #[cfg(test)]
    pub(crate) fn state_name(&self) -> &'static str {
        match &self.state {
            State::Pressed { .. } => "Pressed",
            State::Dragging { .. } => "Dragging",
            State::Copied { .. } => "Copied",
        }
    }
}

/// The panel counts one column a character, so it is given character
/// numbers, over an area that holds any line.
const WIDTH: usize = u16::MAX as usize;
const PANEL: Rect = Rect {
    x: 0,
    y: 0,
    width: u16::MAX,
    height: u16::MAX,
};

fn panel_of(lines: &[Shown]) -> SelectablePanel {
    let mut panel = SelectablePanel::new();
    panel.set_wrap_mode(WrapMode::Clip);
    panel.set_content(Arc::from(joined(lines)), WIDTH);
    panel
}

/// The lines as the panel takes them. `Shown::text` holds no line break.
fn joined(lines: &[Shown]) -> String {
    let lines: Vec<&str> = lines.iter().map(|shown| shown.text.as_str()).collect();
    lines.join("\n")
}

/// Select from the first character of the earlier run to the last of the
/// later one.
fn extend(panel: &mut SelectablePanel, from: &(usize, Run), to: &(usize, Run)) {
    let place = |(line, run): &(usize, Run)| (*line, run.first);
    let (start, end) = if place(from) <= place(to) {
        (from, to)
    } else {
        (to, from)
    };
    let point = |character: usize, line: usize| {
        let cell = |n: usize| u16::try_from(n).unwrap_or(u16::MAX);
        (cell(character), cell(line))
    };
    panel.begin_selection(PANEL, 0, point(start.1.first, start.0));
    panel.extend_selection(PANEL, 0, point(end.1.last, end.0));
}

fn highlight(panel: &SelectablePanel) -> Vec<(usize, usize, usize)> {
    panel
        .highlight_cells(PANEL, 0)
        .into_iter()
        .map(|(line, from, to)| (usize::from(line), usize::from(from), usize::from(to)))
        .collect()
}
