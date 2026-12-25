//! The start screen's lists of choices (ARCHITECTURE.md § The options § The
//! lists in a window): gpui-component's `Select` over what the core offers. The
//! core has the choices and the present one; which row is highlighted, what is
//! searched for and whether the list is open are the widget's own.

use gpui::{
    App as Gpui, AppContext as _, Context, DismissEvent, Entity, FocusHandle, Focusable as _,
    IntoElement, ParentElement as _, SharedString, Styled as _, Subscription, Window, div,
};
use gpui_component::select::{SearchableVec, SelectEvent, SelectItem, SelectState};
use s3glob::app::key::{Key, KeyCode, Modifiers};
use s3glob::app::start::{Choice, Field, Input, Start, StartFocus, Target};
use s3glob::app::status;

use crate::fit::drawn;
use crate::page::Route;
use crate::start::StartScreen;

/// A choice, and its words as they are drawn.
#[derive(Clone, PartialEq)]
pub struct Item {
    words: SharedString,
    choice: Choice,
}

impl SelectItem for Item {
    type Value = Choice;

    fn title(&self) -> SharedString {
        self.words.clone()
    }

    /// On one line, cut where it doesn't fit.
    fn render(&self, _: &mut Window, _: &mut Gpui) -> impl IntoElement {
        div().truncate().child(self.words.clone())
    }

    fn value(&self) -> &Choice {
        &self.choice
    }
}

pub type State = SelectState<SearchableVec<Item>>;

/// The one with a search. The others have a few choices, and always the same.
const SEARCHED: StartFocus = StartFocus::SignIn;

/// The list of the control that is `at`.
pub struct ChoiceList {
    pub at: StartFocus,
    pub state: Entity<State>,
    /// Has the keys while the list is closed, and what has them inside it while
    /// it is open.
    pub control: FocusHandle,
    /// What the list was last given.
    items: Vec<Item>,
    _subscriptions: [Subscription; 3],
}

impl ChoiceList {
    /// Each that the screen has.
    pub fn all(window: &mut Window, cx: &mut Context<StartScreen>) -> [Self; 3] {
        let on_field = |field| (StartFocus::Field(field), Target::Field(field));
        [
            (StartFocus::SignIn, Target::SignIn),
            on_field(Field::BucketIn),
            on_field(Field::CrossDelim),
        ]
        .map(|(at, target)| Self::new(at, target, window, cx))
    }

    fn new(
        at: StartFocus,
        target: Target,
        window: &mut Window,
        cx: &mut Context<StartScreen>,
    ) -> Self {
        let state = cx.new(|cx| {
            SelectState::new(SearchableVec::new([]), None, window, cx).searchable(at == SEARCHED)
        });
        let control = state.read(cx).focus_handle(cx);
        let picked = cx.subscribe_in(
            &state,
            window,
            move |this, _, SelectEvent::Confirm(choice): &SelectEvent<_>, window, cx| {
                if let Some(choice) = choice.clone() {
                    this.send(Input::Click(Target::Choose(at, choice)), window, cx);
                }
            },
        );
        // A press on it gives it the window's keys, and so the core's.
        let focused = cx.on_focus_in(&control, window, move |this, window, cx| {
            this.list_got_keys(at, target.clone(), window, cx);
        });
        let closed = cx.subscribe_in(&state, window, |this, _, _: &DismissEvent, window, cx| {
            this.list_closed(window, cx);
        });
        ChoiceList {
            at,
            state,
            control,
            items: Vec::new(),
            _subscriptions: [picked, focused, closed],
        }
    }

    /// Show what the core has. The widget reports none of it as a pick. An open
    /// list waits until it closes, since new rows clear its search and highlight.
    pub fn follow(&mut self, start: &Start, window: &mut Window, cx: &mut Gpui) {
        if self.is_open(cx) {
            return;
        }
        let Some((choices, present)) = start.choices_at(self.at) else {
            return;
        };
        let items = choices.into_iter().map(|choice| Item {
            words: drawn(status::choice_words(start, &choice)),
            choice,
        });
        let items: Vec<Item> = items.collect();
        let is_new = items != self.items;
        if !is_new && self.state.read(cx).selected_value() == Some(&present) {
            return;
        }
        self.state.update(cx, |state, cx| {
            if is_new {
                state.set_items(SearchableVec::new(items.clone()), window, cx);
            }
            state.set_selected_value(&present, window, cx);
        });
        self.items = items;
    }

    fn is_open(&self, cx: &Gpui) -> bool {
        self.state.read(cx).focus_handle(cx) != self.control
    }

    /// Where `key` goes if the widget gets it, `None` being one that the app has
    /// no name for. An open list gets every key but Tab, which leaves it, and a
    /// closed one those that open it.
    pub fn takes(&self, key: Option<&Key>, cx: &Gpui) -> Option<Route> {
        let plain = key.filter(|key| key.modifiers == Modifiers::NONE);
        let types = self.is_open(cx) && self.at == SEARCHED;
        match plain.map(|key| key.code) {
            Some(KeyCode::Enter) => Some(Route::Confirm),
            Some(KeyCode::Char(' ')) if types => Some(Route::TypeOnce),
            Some(KeyCode::Char(' ')) => Some(Route::Confirm),
            Some(KeyCode::Up | KeyCode::Down) => Some(Route::Menu),
            _ if !self.is_open(cx) => None,
            _ => match key.map(|key| key.code) {
                Some(KeyCode::Tab | KeyCode::BackTab) => None,
                _ => Some(Route::Menu),
            },
        }
    }
}
