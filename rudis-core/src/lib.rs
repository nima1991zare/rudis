//! rudis-core: the building blocks of rudis, a Redis-compatible in-memory
//! key-value store.
//!
//! * [`resp`] — RESP2 protocol frames, incremental parser, encoder
//! * [`command`] — typed commands parsed from RESP frames
//! * [`store`] — thread-safe sharded in-memory storage with TTL support
//! * [`pubsub`] — publish/subscribe over tokio broadcast channels
//! * [`persistence`] — append-only file logging/replay and snapshots
//! * [`error`] — error types

pub mod command;
pub mod error;
pub mod persistence;
pub mod pubsub;
pub mod resp;
pub mod store;

pub use command::Command;
pub use error::{CommandError, RudisError, StoreError};
pub use pubsub::PubSub;
pub use resp::{Frame, FrameError};
pub use store::Store;
