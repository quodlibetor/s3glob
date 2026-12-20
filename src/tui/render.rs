//! Draws [`App`]. Reads state only.
//!
//! ```text
//! ┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓┌──────────┐
//! ┃ s3://bucket/glob                             ┃│ Download │
//! ┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────────┘
//! ┌ Results ─────────────────────────┐┌ History ─────────────┐
//! │                                  ││ No queries yet       │
//! └──────────────────────────────────┘└──────────────────────┘
//! ┌ s3://bucket ───────────────────────────────────────────────┐
//! │ idle                               cache 0 B · not listed  │
//! │ key hints                                                  │
//! └────────────────────────────────────────────────────────────┘
//! ```

use humansize::{DECIMAL, SizeFormatter};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize as _};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Paragraph};

use super::state::{App, Focus};

/// The pattern row's height: a border, one line of text, a border. The
/// Download button is the same height so it adds no row.
const PATTERN_HEIGHT: u16 = 3;
const DOWNLOAD_WIDTH: u16 = 12;
const HISTORY_WIDTH: u16 = 40;
/// The status block: a border, the status line, the key hints, a border.
const STATUS_HEIGHT: u16 = 4;

pub(crate) fn draw(frame: &mut Frame, app: &App) {
    let [top, middle, bottom] = Layout::vertical([
        Constraint::Length(PATTERN_HEIGHT),
        Constraint::Fill(1),
        Constraint::Length(STATUS_HEIGHT),
    ])
    .areas(frame.area());
    let [pattern, download] =
        Layout::horizontal([Constraint::Fill(1), Constraint::Length(DOWNLOAD_WIDTH)]).areas(top);
    let [results, history] =
        Layout::horizontal([Constraint::Fill(1), Constraint::Length(HISTORY_WIDTH)]).areas(middle);

    draw_pattern(frame, app, pattern);
    draw_download(frame, app, download);
    frame.render_widget(
        Paragraph::new(format!("Type a glob to list s3://{}/", app.bucket).dark_gray())
            .block(Block::bordered().title(" Results ")),
        results,
    );
    frame.render_widget(
        Paragraph::new("No queries yet".dark_gray()).block(Block::bordered().title(" History ")),
        history,
    );
    draw_status(frame, app, bottom);
}

/// A control's frame: thick and coloured while it has focus, so focus is
/// visible without colour too.
fn control_block(focused: bool) -> Block<'static> {
    if focused {
        Block::bordered()
            .border_type(BorderType::Thick)
            .border_style(Style::new().fg(Color::Cyan))
    } else {
        Block::bordered()
    }
}

fn draw_pattern(frame: &mut Frame, app: &App, area: Rect) {
    let focused = app.focus == Focus::Pattern;
    let block = control_block(focused).title(" Pattern ");
    let inner = block.inner(area);
    let prefix = format!("s3://{}/", app.bucket);
    let prefix_width = u16::try_from(prefix.chars().count()).unwrap_or(u16::MAX);
    let text_width = inner.width.saturating_sub(prefix_width);
    let scroll = app.pattern.visual_scroll(usize::from(text_width));
    let visible: String = app.pattern.value().chars().skip(scroll).collect();
    let line = Line::from(vec![Span::from(prefix).dark_gray(), Span::from(visible)]);
    frame.render_widget(Paragraph::new(line).block(block), area);
    if focused {
        let cursor = app.pattern.visual_cursor().saturating_sub(scroll);
        let cursor = u16::try_from(cursor).unwrap_or(u16::MAX);
        frame.set_cursor_position(Position::new(
            inner.x.saturating_add(prefix_width).saturating_add(cursor),
            inner.y,
        ));
    }
}

/// Always a Download button. Disabled until downloads are wired.
fn draw_download(frame: &mut Frame, app: &App, area: Rect) {
    let focused = app.focus == Focus::Download;
    let mut label = Style::new().fg(Color::DarkGray);
    if focused {
        label = label.add_modifier(Modifier::BOLD);
    }
    frame.render_widget(
        Paragraph::new(Span::styled("Download", label))
            .centered()
            .block(control_block(focused)),
        area,
    );
}

fn draw_status(frame: &mut Frame, app: &App, area: Rect) {
    let block = Block::bordered().title(format!(" s3://{} ", app.bucket));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let [status, hints] =
        Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(inner);
    frame.render_widget(Paragraph::new("idle"), status);
    frame.render_widget(
        Paragraph::new(format!(
            "cache {} · not listed yet",
            SizeFormatter::new(app.cache_bytes, DECIMAL)
        ))
        .right_aligned(),
        status,
    );
    let hint = match app.focus {
        Focus::Pattern => "type a glob · Tab or → at the end: Download · Ctrl-C quit",
        Focus::Download => "Tab or ←: pattern · q quit · Ctrl-C quit",
    };
    frame.render_widget(Paragraph::new(hint.dark_gray()), hints);
}
