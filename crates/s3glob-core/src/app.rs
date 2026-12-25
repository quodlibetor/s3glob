//! What every s3glob app with a person in front of it shares: the driver of
//! its queries, marks and downloads, what a key or a click means, and the
//! words for all of it (ARCHITECTURE.md § *The shared app core*).
//!
//! An app makes a [`driver::Driver`], turns its toolkit's events into
//! [`driver::Input`]s, applies those and the driver's own, and draws from
//! [`state::App`]. [`key`] is a key press in the core's own type, [`input`]
//! what it and a click do, [`line_edit`] the text boxes, [`limit`] the limit
//! control's number, [`sheet`] what a download will take, [`downloads`] the
//! ones started, [`marks`] the marked files, [`look`] what a file holds, [`help`] what a person can look up, [`scroll`] a list's window, and
//! [`status`] the words. [`start`] is the screen before there is a bucket,
//! which hands over what a driver starts from. Nothing here names a toolkit or counts in pixels or
//! cells: an app says how wide a text is through [`status::Fit`].

pub mod downloads;
pub mod driver;
pub mod help;
pub mod input;
pub mod key;
pub mod limit;
pub mod line_edit;
pub mod look;
pub mod marks;
pub mod scroll;
pub mod sheet;
pub mod start;
pub mod state;
pub mod status;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
#[cfg(test)]
mod tests;
