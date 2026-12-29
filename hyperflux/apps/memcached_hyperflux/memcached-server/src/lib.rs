//! The memcached server without an operating system: the item store. Each program
//! supplies the parts that differ through [`Platform`], so that a comparison
//! between systems runs the same server code on each.
#![cfg_attr(not(test), no_std)]

extern crate alloc;

mod platform;
mod store;

pub use platform::{Platform, StoreMutex};
pub use store::{Store, StoreGet};

#[cfg(test)]
mod testing;
