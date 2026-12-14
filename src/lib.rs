//! # skiff
//!
//! An embeddable [Raft](https://raft.github.io/) consensus library in two
//! layers:
//!
//! - [`raft`]: a sans-IO Raft core. No network, no clock, storage behind a
//!   trait. Embed it in your own runtime and transport, and test it under
//!   deterministic simulation. Always available.
//! - [`Skiff`] / [`Client`] (feature `node`, on by default): a ready-made
//!   replicated key-value node built on the core, with sled storage and a
//!   gRPC transport.
//!
//! See [`Skiff`] for a quick start and [`raft`] for using the core on its
//! own. The README covers both in more depth.

pub mod kv;
pub mod raft;
#[cfg(feature = "sled")]
mod sled_storage;

#[cfg(feature = "node")]
mod builder;
#[cfg(feature = "node")]
mod client;
#[cfg(feature = "node")]
mod error;
#[cfg(feature = "node")]
mod node;
#[cfg(feature = "node")]
mod subscriber;

pub use kv::KvEvent;
#[cfg(feature = "sled")]
pub use sled_storage::SledStorage;

#[cfg(feature = "node")]
pub use builder::Builder;
#[cfg(feature = "node")]
pub use client::Client;
#[cfg(feature = "node")]
pub use error::Error;
#[cfg(feature = "node")]
pub use node::{ElectionState, NodeStatus, Skiff};
#[cfg(feature = "node")]
pub use subscriber::Subscriber;
