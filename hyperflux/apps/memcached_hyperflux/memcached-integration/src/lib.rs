//! Host-side integration package for `memcached_hyperflux`.
//!
//! This crate intentionally stays separate from `memcached-hyperflux` so VMM
//! integration tests can compile for the host target without compiling the
//! no_std guest binary for Linux.

pub fn marker() {}
