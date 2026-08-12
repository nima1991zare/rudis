//! rudis-server: the network layer of rudis.
//!
//! Exposed as a library so integration tests can spawn a real server on an
//! ephemeral port and talk to it over TCP.

pub mod connection;
pub mod handler;
pub mod server;

pub use server::{Config, Server};
