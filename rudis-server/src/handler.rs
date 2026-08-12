//! Command dispatch: executes a parsed [`Command`] against the store and
//! produces the RESP reply frame.

use std::sync::Arc;

use rudis_core::command::Command;
use rudis_core::pubsub::PubSub;
use rudis_core::resp::Frame;
use rudis_core::store::{now_ms, Store, Ttl};

pub struct Handler {
    pub store: Arc<Store>,
    pub pubsub: Arc<PubSub>,
}

impl Handler {
    pub fn new(store: Arc<Store>, pubsub: Arc<PubSub>) -> Self {
        Self { store, pubsub }
    }

    /// Executes `cmd` and returns the reply frame.
    ///
    /// `SUBSCRIBE` is not handled here — it changes the connection's mode and
    /// is intercepted by the connection loop in `server.rs`.
    pub async fn dispatch(&self, cmd: Command) -> Frame {
        match cmd {
            Command::Ping(None) => Frame::simple("PONG"),
            Command::Ping(Some(msg)) => Frame::Bulk(msg),
            Command::Echo(msg) => Frame::Bulk(msg),

            Command::Get(key) => match self.store.get(&key) {
                Ok(Some(value)) => Frame::Bulk(value),
                Ok(None) => Frame::Null,
                Err(err) => Frame::error(err.to_string()),
            },
            Command::Set { key, value, expire } => {
                let deadline = expire.map(|e| e.to_deadline_ms(now_ms()));
                self.store.set(key, value, deadline);
                Frame::simple("OK")
            }
            Command::Del(keys) => Frame::Integer(self.store.del(&keys)),
            Command::Exists(keys) => Frame::Integer(self.store.exists(&keys)),

            Command::Incr(key) => match self.store.incr_by(&key, 1) {
                Ok(n) => Frame::Integer(n),
                Err(err) => Frame::error(err.to_string()),
            },
            Command::Decr(key) => match self.store.incr_by(&key, -1) {
                Ok(n) => Frame::Integer(n),
                Err(err) => Frame::error(err.to_string()),
            },

            Command::Ttl(key) => match self.store.ttl_ms(&key) {
                Ttl::Missing => Frame::Integer(-2),
                Ttl::Persistent => Frame::Integer(-1),
                // Round up so a key with 1 ms left reports 1, not 0.
                Ttl::ExpiresIn(ms) => Frame::Integer(ms.div_ceil(1000) as i64),
            },
            Command::Expire { key, seconds } => {
                let ok = if seconds <= 0 {
                    // Non-positive TTL deletes the key (Redis semantics).
                    self.store.del(&[key]) > 0
                } else {
                    let at = now_ms().saturating_add((seconds as u64).saturating_mul(1000));
                    self.store.expire_at(&key, at)
                };
                Frame::Integer(ok as i64)
            }
            Command::PExpireAt { key, at_ms } => {
                Frame::Integer(self.store.expire_at(&key, at_ms) as i64)
            }

            Command::LPush { key, values } => match self.store.push(&key, values, true) {
                Ok(len) => Frame::Integer(len),
                Err(err) => Frame::error(err.to_string()),
            },
            Command::RPush { key, values } => match self.store.push(&key, values, false) {
                Ok(len) => Frame::Integer(len),
                Err(err) => Frame::error(err.to_string()),
            },
            Command::LRange { key, start, stop } => match self.store.lrange(&key, start, stop) {
                Ok(items) => Frame::Array(items.into_iter().map(Frame::Bulk).collect()),
                Err(err) => Frame::error(err.to_string()),
            },

            Command::Publish { channel, message } => {
                Frame::Integer(self.pubsub.publish(&channel, message) as i64)
            }
            // UNSUBSCRIBE outside subscriber mode is a harmless no-op.
            Command::Unsubscribe(_) => Frame::Array(vec![
                Frame::bulk(&b"unsubscribe"[..]),
                Frame::Null,
                Frame::Integer(0),
            ]),
            Command::Subscribe(_) => {
                Frame::error("ERR SUBSCRIBE must be handled by the connection loop")
            }

            // BGSAVE is wired up in Phase 4.
            Command::BgSave => Frame::error("ERR BGSAVE is not enabled on this server"),

            Command::Command => Frame::Array(vec![]),
        }
    }
}
