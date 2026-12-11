#![allow(dead_code, reason = "driven from step 2")]
//! The locks and atomics that a member shares with its supervisor: std's, or loom's under
//! `cfg(loom)`. Everything that loom must see goes through here.

#[cfg(not(loom))]
pub(crate) use std::sync::{
  Arc, Mutex, MutexGuard,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(loom)]
pub(crate) use loom::sync::{
  Arc, Mutex, MutexGuard,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

/// Locks `mutex`, reading through a poison: no code of a caller's runs under a lock of the crate's.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex
    .lock()
    .unwrap_or_else(std::sync::PoisonError::into_inner)
}
