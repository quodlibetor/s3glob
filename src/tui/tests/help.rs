//! The help in cells: what is drawn where, and what a click on a cell is. What it does
//! is tested in the core.

use ratatui::layout::Size;

use super::mouse::LEFT_DOWN;
use super::*;
use crate::tui::start::{Input as StartInput, StartScreen};
use s3glob::app::help::{HelpOf, HelpTab, examples, lead, places};
use s3glob::app::line_edit::{Keymap, TextAct};
use s3glob::app::start::{Input as OfStart, StartBox, StartViewport, Target as StartTarget};
use s3glob::app::testing::start as begin;
use s3glob::cache::Cache;

/// Either screen, of a terminal of some size.
trait Shows {
    fn lines(&self) -> Vec<String>;
    fn tab(&self) -> Option<HelpTab>;
    async fn event(&mut self, event: Event);

    async fn key(&mut self, code: KeyCode) {
        self.event(Event::Key(press_key(code))).await;
    }

    async fn mouse_at(&mut self, kind: MouseEventKind, (column, row): (u16, u16)) {
        let modifiers = KeyModifiers::NONE;
        self.event(Event::Mouse(MouseEvent {
            kind,
            column,
            row,
            modifiers,
        }))
        .await;
    }

    /// Where `words` are drawn.
    fn find(&self, words: &str) -> Option<(u16, u16)> {
        let mut lines = self.lines().into_iter().zip(0_u16..);
        lines.find_map(|(line, y)| {
            let byte = line.find(words)?;
            Some((u16::try_from(line[..byte].chars().count()).unwrap(), y))
        })
    }
}

fn lines_of(buffer: &Buffer) -> Vec<String> {
    (0..buffer.area.height).map(|y| row(buffer, y)).collect()
}

impl Shows for Harness<FakeKeyspace> {
    fn lines(&self) -> Vec<String> {
        lines_of(&self.drawn())
    }

    fn tab(&self) -> Option<HelpTab> {
        self.app().help()
    }

    async fn event(&mut self, event: Event) {
        self.send(event);
        assert_eq!(self.step().await.flow, Flow::Continue);
    }
}

struct AtStart(StartScreen, Size);

impl Shows for AtStart {
    fn lines(&self) -> Vec<String> {
        let AtStart(screen, size) = self;
        let mut terminal = Terminal::new(TestBackend::new(size.width, size.height)).unwrap();
        terminal.draw(|frame| screen.draw(frame, at(0))).unwrap();
        lines_of(terminal.backend().buffer())
    }

    fn tab(&self) -> Option<HelpTab> {
        self.0.state().help()
    }

    async fn event(&mut self, event: Event) {
        self.0.apply(StartInput::Terminal(event)).unwrap();
    }
}

async fn open_bucket(width: u16, height: u16) -> Harness<FakeKeyspace> {
    let mut h = Harness::listing(&["d/a", "d/b"], "d/*").await;
    h.resize(width, height).await;
    h
}

async fn start_screen(width: u16, height: u16) -> AtStart {
    let (mut start, mut probe) = begin(true, false, Keymap::Terminal, StartViewport::default());
    probe.read(&mut start, LOG, &["work"]).await;
    let size = Size { width, height };
    AtStart(StartScreen::over(start, size), size)
}

/// Each tab is whole at 80 by 24. In less room the last line comes by scrolling, and the
/// border says that there is more.
#[tokio::test(start_paused = true)]
async fn the_help_is_whole_at_80_by_24_and_scrolls_in_less() {
    async fn check(mut whole: impl Shows, mut low: impl Shows, of: HelpOf) {
        whole.key(KeyCode::F1).await;
        for example in examples('/') {
            assert!(whole.find(&example.pattern).is_some(), "{example:?}");
            assert!(whole.find(example.finds).is_some(), "{example:?}");
        }
        assert_eq!(whole.find("more"), None);
        whole.key(KeyCode::Tab).await;
        let places = places(of, Keymap::Terminal);
        for place in &places {
            assert!(whole.find(place.title).is_some(), "{place:?}");
            for (keys, words) in &place.rows {
                assert!(whole.find(words).is_some(), "{keys} {words}");
            }
        }
        assert_eq!(whole.find("more"), None);

        low.key(KeyCode::F1).await;
        low.key(KeyCode::Tab).await;
        let first = places[0].rows[0].1;
        let last = places.last().unwrap().rows.last().unwrap().1;
        assert!(low.find(first).is_some() && low.find(last).is_none());
        assert!(low.find("↑↓: more").is_some());
        low.key(KeyCode::End).await;
        assert!(low.find(first).is_none() && low.find(last).is_some());
        // Past the end is the end.
        low.key(KeyCode::Down).await;
        low.key(KeyCode::Up).await;
        assert!(low.find(last).is_none());
        low.mouse_at(MouseEventKind::ScrollDown, (5, 6)).await;
        assert!(low.find(last).is_some());
        // The other tab begins at its top.
        low.key(KeyCode::Tab).await;
        assert!(low.find("stands for any").is_some());
    }
    let (whole, low) = (open_bucket(80, 24).await, open_bucket(50, 16).await);
    check(whole, low, HelpOf::Bucket).await;
    let (whole, low) = (start_screen(80, 24).await, start_screen(50, 16).await);
    check(whole, low, HelpOf::Start).await;
}

/// The border of the box opens it, and names the key that does; then what says so closes it
/// and turns it, and nothing else in it does.
#[tokio::test(start_paused = true)]
async fn a_click_opens_turns_and_closes_the_help() {
    async fn check(mut screen: impl Shows) {
        let opener = screen.find("Help: F1").unwrap();
        screen.mouse_at(LEFT_DOWN, opener).await;
        assert_eq!(screen.tab(), Some(HelpTab::Patterns));
        for (words, tab) in [
            ("Keys", HelpTab::Keys),
            ("Patterns", HelpTab::Patterns),
            ("logs/*", HelpTab::Patterns),
        ] {
            let at = screen.find(words).unwrap();
            screen.mouse_at(LEFT_DOWN, at).await;
            assert_eq!(screen.tab(), Some(tab));
        }
        let close = screen.find("Close: Esc").unwrap();
        screen.mouse_at(LEFT_DOWN, close).await;
        assert_eq!(screen.tab(), None);
        // It only opens, so a double click does.
        for _ in 0..2 {
            let opener = screen.find("Help: ").unwrap();
            screen.mouse_at(LEFT_DOWN, opener).await;
            assert_eq!(screen.tab(), Some(HelpTab::Patterns));
        }
        screen.key(KeyCode::Esc).await;
        screen.key(KeyCode::BackTab).await;
        assert!(screen.find("Help: ?").is_some());
    }
    check(open_bucket(80, 24).await).await;
    check(start_screen(80, 24).await).await;

    // Nothing opens it under the sheet.
    let mut h = open_bucket(80, 24).await;
    h.open_sheet().await;
    assert_eq!(h.find("Help:"), None);
}

/// A tab is drawn as a mark.
#[tokio::test(start_paused = true)]
async fn the_patterns_have_the_delimiter_in_use() {
    async fn check(mut screen: impl Shows, of: HelpOf, delimiter: char) {
        screen.key(KeyCode::F1).await;
        let drawn = |text: &str| text.replace('\t', "\u{FFFD}");
        for example in examples(delimiter) {
            assert!(
                screen.find(&drawn(&example.pattern)).is_some(),
                "{example:?}"
            );
        }
        let lead = lead(of, delimiter);
        let first: Vec<&str> = lead.split(' ').take(6).collect();
        assert!(screen.find(&first.join(" ")).is_some());
    }
    for delimiter in ['|', '\t'] {
        let fixture =
            Fixture::over(|clock| Cache::new(FakeKeyspace::new(Vec::<String>::new(), 100), clock));
        let (cache, s3) = (&fixture.cache, &fixture.s3);
        let policy = ErrorPolicy::KeepGoing;
        let config = config(cache, s3, "bkt", "", glob_options(100), policy, None);
        let mut h = Harness::on(fixture, with_delimiter(config, delimiter));
        h.resize(80, 24).await;
        check(h, HelpOf::Bucket, delimiter).await;
    }

    let mut start = start_screen(80, 24).await;
    start
        .0
        .apply(StartInput::Start(OfStart::Click(StartTarget::Options)))
        .unwrap();
    let act = TextAct::Replace {
        range: 0..1,
        text: "|".to_owned(),
    };
    let typed = OfStart::Text(StartBox::Delimiter, act);
    start.0.apply(StartInput::Start(typed)).unwrap();
    check(start, HelpOf::Start, '|').await;
}
