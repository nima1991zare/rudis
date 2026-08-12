//! rudis-core: the building blocks of rudis, a Redis-compatible in-memory
//! key-value store.
//!
//! * [`resp`] — RESP2 protocol frames, incremental parser, encoder
//! * [`command`] — typed commands parsed from RESP frames
//! * [`store`] — thread-safe in-memory storage
//! * [`error`] — error types

pub mod command;
pub mod error;
pub mod resp;
pub mod store;

pub use command::Command;
pub use error::{CommandError, RudisError, StoreError};
pub use resp::{Frame, FrameError};
pub use store::Store;
