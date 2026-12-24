//! What is in an archive, in gpui-component's table (ARCHITECTURE.md § TUI §
//! Previewing a file § In place of the lists). The table draws only the rows on
//! screen and asks for each as it does, so the entries stay the core's and none is
//! copied. It is only read: no row, column or cell can be selected, moved or opened.

use std::rc::Rc;

use gpui::{
    App as Gpui, AppContext as _, Context, Div, Entity, InteractiveElement as _, IntoElement,
    ParentElement as _, Pixels, SharedString, Stateful, StatefulInteractiveElement as _,
    Styled as _, Window, div, point, px,
};
use gpui_component::table::{Column, DataTable, TableDelegate, TableState};
use gpui_component::tooltip::Tooltip;
use gpui_component::{FocusableExt as _, Sizable as _, Size};
use s3glob::app::look::Entries;
use s3glob::app::scroll::Move;
use s3glob::app::status::Fit as _;

use super::{BAR_INSET, KEY_SIZE, LEAST_KEY_WIDTH, Paint, measured, text};

/// The entries again, for the rows that the table makes once it knows its size.
/// `None` once their preview is closed.
pub type ReadEntries = Rc<dyn for<'a> Fn(&'a Gpui) -> Option<&'a Entries>>;

/// Of the rows, and of the space inside a cell.
const SIZE: Size = Size::Small;
/// With a cell's space on both sides.
const DATE: Pixels = px(172.);
const ENTRY_SIZE: Pixels = px(92.);
/// How wide a name may be drawn in a tooltip before it wraps.
const TOOLTIP_WIDTH: Pixels = px(560.);

#[derive(Debug, Clone, Copy)]
enum Shows {
    Date,
    Size,
    Name,
}

impl Shows {
    const ALL: [Shows; 3] = [Shows::Date, Shows::Size, Shows::Name];

    fn name(self) -> &'static str {
        match self {
            Shows::Date => "Date",
            Shows::Size => "Size",
            Shows::Name => "Name",
        }
    }
}

struct Rows {
    read: ReadEntries,
    /// Of the whole table, as last drawn.
    width: Pixels,
}

impl Rows {
    /// The names have what the other columns leave. In less than the least of it the
    /// table scrolls sideways.
    fn name_width(&self) -> Pixels {
        (self.width - DATE - ENTRY_SIZE - BAR_INSET).max(LEAST_KEY_WIDTH)
    }
}

impl TableDelegate for Rows {
    fn columns_count(&self, _: &Gpui) -> usize {
        Shows::ALL.len()
    }

    fn rows_count(&self, cx: &Gpui) -> usize {
        (self.read)(cx).map_or(0, Entries::len)
    }

    fn column(&self, index: usize, _: &Gpui) -> Column {
        let shows = Shows::ALL[index];
        let column = Column::new(shows.name(), shows.name());
        match shows {
            Shows::Date => column.width(DATE),
            Shows::Size => column.width(ENTRY_SIZE).text_right(),
            Shows::Name => column.width(self.name_width()),
        }
    }

    /// Of the app's own color: the table's is hard to read on black.
    fn render_th(
        &mut self,
        column: usize,
        window: &mut Window,
        cx: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let dim = Paint::new(window, cx).colors.dim;
        div()
            .size_full()
            .text_color(dim)
            .child(Shows::ALL[column].name())
    }

    /// The mouse finds nothing in a row but its name's tooltip: the table would light
    /// the row up under it, and outline it on a right click, as if it could be opened.
    fn render_tr(
        &mut self,
        row: usize,
        _: &mut Window,
        _: &mut Context<TableState<Self>>,
    ) -> Stateful<Div> {
        let cover = div().absolute().inset_0().block_mouse_except_scroll();
        div()
            .id(("row", row))
            .debug_selector(|| format!("entry-row-{row}"))
            .child(cover)
    }

    fn render_td(
        &mut self,
        row: usize,
        column: usize,
        window: &mut Window,
        cx: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let paint = Paint::new(window, cx);
        let measure = paint.measure_of(&paint.keys, KEY_SIZE);
        let entry = (self.read)(cx).and_then(|entries| entries.row(row, &measure));
        let name = "entry-".to_owned() + Shows::ALL[column].name();
        let cell = div()
            .id("cell")
            .debug_selector(|| name)
            .size_full()
            .text_size(KEY_SIZE);
        let Some(entry) = entry else {
            return cell;
        };
        let cell = cell.font_family(paint.keys.clone());
        let line = |words: &str| paint.line("words", words);
        match Shows::ALL[column] {
            Shows::Date => cell.child(line(&entry.date).text_color(paint.colors.dim)),
            Shows::Size => cell.child(line(&entry.size).text_color(paint.colors.dim)),
            Shows::Name => {
                let space = SIZE.table_cell_padding();
                let room = self.name_width() - space.left - space.right;
                let cut = measure.width(&entry.name) > super::pixels(room);
                // A name's end says the most, as a key's does.
                let cell = cell.child(line(&entry.name).text_ellipsis_start());
                if !cut {
                    return cell;
                }
                let (name, keys) = (SharedString::from(entry.name), paint.keys);
                cell.tooltip(move |window, cx| {
                    let (name, keys) = (name.clone(), keys.clone());
                    Tooltip::element(move |_, _| {
                        div()
                            .max_w(TOOLTIP_WIDTH)
                            .font_family(keys.clone())
                            .child(text("whole-name", &name))
                    })
                    .build(window, cx)
                })
            }
        }
    }

    /// The scrollbar's place.
    fn render_last_empty_col(
        &mut self,
        _: &mut Window,
        _: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        div().w(BAR_INSET).h_full().flex_shrink_0()
    }
}

/// The list of an open preview, and where it is scrolled to. Its clones are the same
/// one.
///
/// A screen makes one for all its previews. A table that was drawn is never freed: it
/// holds its menu's trigger, and that holds the table.
#[derive(Clone)]
pub struct EntriesTable {
    table: Entity<TableState<Rows>>,
}

impl EntriesTable {
    pub fn new(read: ReadEntries, window: &mut Window, cx: &mut Gpui) -> Self {
        let rows = Rows {
            read,
            width: px(0.),
        };
        let table = cx.new(|cx| {
            TableState::new(rows, window, cx)
                .row_selectable(false)
                .col_selectable(false)
                .col_movable(false)
                .col_resizable(false)
                .sortable(false)
        });
        EntriesTable { table }
    }

    /// Another archive's is shown from its first row.
    pub fn to_start(&self, cx: &Gpui) {
        let table = self.table.read(cx);
        let handle = &table.vertical_scroll_handle.0.borrow().base_handle;
        handle.set_offset(point(px(0.), px(0.)));
        table
            .horizontal_scroll_handle
            .set_offset(point(px(0.), px(0.)));
    }

    /// It, to fill its parent.
    pub(super) fn element(&self, paint: &Paint, window: &Window, cx: &Gpui) -> Div {
        let table = self.table.downgrade();
        let width = self.table.read(cx).delegate().width;
        let last = gpui::size(width, px(0.));
        let drew = move |size: gpui::Size<Pixels>, window: &mut Window, cx: &mut Gpui| {
            let table = table.clone();
            // After the frame: a table can't change while it is drawn.
            window.defer(cx, move |_, cx| {
                // An error is that the preview is closed.
                let _ = table.update(cx, |table, cx| {
                    table.delegate_mut().width = size.width;
                    table.refresh(cx);
                });
            });
        };
        let table = DataTable::new(&self.table)
            .with_size(SIZE)
            .bordered(false)
            .focus_ring(false)
            .scrollbar_mode(paint.scrollbars)
            .accessibility_label("What is in the archive");
        div()
            .relative()
            .size_full()
            .debug_selector(|| "entries".to_owned())
            .child(table)
            // Of no height, so that only another width is one.
            .child(
                div()
                    .absolute()
                    .top_0()
                    .left_0()
                    .w_full()
                    .h_0()
                    .child(measured(last, window.scale_factor(), drew)),
            )
    }

    /// Scroll by a key. A page is the whole rows that are shown.
    pub fn scroll(&self, step: Move, cx: &mut Gpui) {
        self.table.update(cx, |table, cx| {
            // Not by the table's own ways, which count the rows: the entries can't be
            // read while a key is handled.
            let handle = table.vertical_scroll_handle.0.borrow().base_handle.clone();
            let row = SIZE.table_row_height();
            let page = row * (handle.bounds().size.height / row).floor().max(1.);
            let (offset, end) = (handle.offset(), handle.max_offset().y);
            let top = match step {
                Move::Up => -offset.y - row,
                Move::Down => -offset.y + row,
                Move::PageUp => -offset.y - page,
                Move::PageDown => -offset.y + page,
                Move::Home => px(0.),
                Move::End => end,
            };
            handle.set_offset(point(offset.x, -top.min(end).max(px(0.))));
            cx.notify();
        });
    }
}

#[cfg(test)]
impl EntriesTable {
    /// The pixels that are scrolled off above.
    pub fn top(&self, cx: &Gpui) -> Pixels {
        let handle = &self.table.read(cx).vertical_scroll_handle;
        -handle.0.borrow().base_handle.offset().y
    }

    /// The row that the table outlines, and would open a menu for.
    pub fn pointed_at(&self, cx: &Gpui) -> Option<usize> {
        self.table.read(cx).right_clicked_row()
    }
}
