//! Prototype only: the whole binary's code as a library, plus the one
//! module the GUI prototype reaches it through.
#![allow(warnings, macro_expanded_macro_exports_accessed_by_absolute_paths)]
include!("main.rs");

pub mod gui_facade;
