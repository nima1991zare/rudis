//! Error types shared across rudis.

use crate::resp::FrameError;

/// Top-level error for connection handling and server plumbing.
#[derive(Debug, thiserror::Error)]
pub enum RudisError {
    /// The client sent bytes that are not valid RESP.
    #[error(transparent)]
    Frame(#[from] FrameError),

    /// Underlying socket / file I/O failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// The connection was closed mid-frame.
    #[error("connection reset by peer")]
    ConnectionReset,
}

/// Errors raised while turning a RESP frame into a [`crate::command::Command`].
///
/// The `Display` output of each variant is a client-facing Redis-style error
/// message, so it can be sent back verbatim as a RESP Error frame.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommandError {
    #[error("ERR unknown command '{0}'")]
    Unknown(String),

    #[error("ERR wrong number of arguments for '{0}' command")]
    WrongArity(String),

    #[error("ERR value is not an integer or out of range")]
    NotAnInteger,

    #[error("ERR syntax error")]
    Syntax,

    #[error("ERR invalid expire time in '{0}' command")]
    InvalidExpire(String),

    #[error("ERR protocol error: expected an array of bulk strings")]
    BadFrame,
}

/// Errors raised by storage operations.
///
/// As with [`CommandError`], `Display` yields the exact message Redis clients
/// expect on the wire.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,

    #[error("ERR value is not an integer or out of range")]
    NotAnInteger,

    #[error("ERR increment or decrement would overflow")]
    Overflow,
}
