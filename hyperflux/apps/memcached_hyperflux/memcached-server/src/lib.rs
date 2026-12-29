//! The memcached server without an operating system: the item store, the protocol
//! handling of a connection, and the loop that serves one. Each program supplies
//! the parts that differ through [`Platform`] and [`Stream`], so that a comparison
//! between systems runs the same server code on each.
#![cfg_attr(not(test), no_std)]

extern crate alloc;

mod platform;
mod serve;
mod session;
mod store;

pub use platform::{Platform, StoreMutex};
pub use serve::{Stream, serve};
pub use session::{Progress, Session};
pub use store::{Store, StoreGet};

#[cfg(test)]
mod testing;
