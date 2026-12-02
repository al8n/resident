#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![deny(missing_docs)]
#![forbid(unsafe_code)]

#[cfg(all(loom, not(feature = "loom")))]
compile_error!("`--cfg loom` builds fairlane on loom, which needs resident's `loom` feature");

/// The lane channel a team is built on, whole: a caller needs no dependency of its own on it, and
/// its derive is pointed here with `#[fairlane(crate = "resident::fairlane")]`.
pub use ::fairlane;

pub mod runtime;

#[cfg(all(test, loom))]
mod models;
