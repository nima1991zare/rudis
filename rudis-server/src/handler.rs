//! Command dispatch: executes a parsed [`Command`] against the store,
//! produces the RESP reply frame, and logs successful writes to the AOF.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use rudis_core::command::Command;
use rudis_core::persistence::{save_snapshot, Aof};
use rudis_core::pubsub::PubSub;
use rudis_core::resp::Frame;
use rudis_core::store::{now_ms, Store, Ttl};
use tracing::error;

pub struct Handler {
    pub store: Arc<Store>,
    pub pubsub: Arc<PubSub>,
    /// When present, every successful write command is appended here.
    pub aof: Option<Arc<Aof>>,
    /// Target for BGSAVE snapshots.
    pub snapshot_path: Option<PathBuf>,
}

/// Shorthand for building AOF records.
fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

fn owned(s: String) -> Bytes {
    Bytes::from(s.into_bytes())
}

impl Handler {
    pub fn new(
        store: Arc<Store>,
        pubsub: Arc<PubSub>,
        aof: Option<Arc<Aof>>,
        snapshot_path: Option<PathBuf>,
    ) -> Self {
        Self { store, pubsub, aof, snapshot_path }
    }

    fn log_write(&self, args: Vec<Bytes>) {
        if let Some(aof) = &self.aof {
            aof.append(&args);
        }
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
                // Resolve the TTL to an absolute deadline once, so the store
                // and the AOF record agree exactly.
                let deadline = expire.map(|e| e.to_deadline_ms(now_ms()));
                self.store.set(key.clone(), value.clone(), deadline);

                let mut record = vec![b("SET"), owned(key), value];
                if let Some(at) = deadline {
                    record.push(b("PXAT"));
                    record.push(owned(at.to_string()));
                }
                self.log_write(record);
                Frame::simple("OK")
            }
            Command::Del(keys) => {
                let removed = self.store.del(&keys);
                if removed > 0 {
                    let mut record = vec![b("DEL")];
                    record.extend(keys.into_iter().map(owned));
                    self.log_write(record);
                }
                Frame::Integer(removed)
            }
            Command::Exists(keys) => Frame::Integer(self.store.exists(&keys)),

            Command::Incr(key) => match self.store.incr_by(&key, 1) {
                Ok(n) => {
                    self.log_write(vec![b("INCR"), owned(key)]);
                    Frame::Integer(n)
                }
                Err(err) => Frame::error(err.to_string()),
            },
            Command::Decr(key) => match self.store.incr_by(&key, -1) {
                Ok(n) => {
                    self.log_write(vec![b("DECR"), owned(key)]);
                    Frame::Integer(n)
                }
                Err(err) => Frame::error(err.to_string()),
            },

            Command::Ttl(key) => match self.store.ttl_ms(&key) {
                Ttl::Missing => Frame::Integer(-2),
                Ttl::Persistent => Frame::Integer(-1),
                // Round up so a key with 1 ms left reports 1, not 0.
                Ttl::ExpiresIn(ms) => Frame::Integer(ms.div_ceil(1000) as i64),
            },
            Command::Expire { key, seconds } => {
                let applied = if seconds <= 0 {
                    // Non-positive TTL deletes the key (Redis semantics).
                    self.store.del(std::slice::from_ref(&key)) > 0
                } else {
                    let at = now_ms().saturating_add((seconds as u64).saturating_mul(1000));
                    self.store.expire_at(&key, at)
                };
                if applied {
                    // Log as an absolute deadline: replay-safe under clock drift.
                    let at = now_ms().saturating_add((seconds.max(0) as u64).saturating_mul(1000));
                    self.log_write(vec![b("PEXPIREAT"), owned(key), owned(at.to_string())]);
                }
                Frame::Integer(applied as i64)
            }
            Command::PExpireAt { key, at_ms } => {
                let applied = self.store.expire_at(&key, at_ms);
                if applied {
                    self.log_write(vec![b("PEXPIREAT"), owned(key), owned(at_ms.to_string())]);
                }
                Frame::Integer(applied as i64)
            }

            Command::LPush { key, values } => {
                match self.store.push(&key, values.clone(), true) {
                    Ok(len) => {
                        let mut record = vec![b("LPUSH"), owned(key)];
                        record.extend(values);
                        self.log_write(record);
                        Frame::Integer(len)
                    }
                    Err(err) => Frame::error(err.to_string()),
                }
            }
            Command::RPush { key, values } => {
                match self.store.push(&key, values.clone(), false) {
                    Ok(len) => {
                        let mut record = vec![b("RPUSH"), owned(key)];
                        record.extend(values);
                        self.log_write(record);
                        Frame::Integer(len)
                    }
                    Err(err) => Frame::error(err.to_string()),
                }
            }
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

            Command::BgSave => match &self.snapshot_path {
                None => Frame::error("ERR BGSAVE requires --snapshot <path> to be configured"),
                Some(path) => {
                    // Fire and forget: the dump clones shard-by-shard and the
                    // file write happens entirely off the hot path.
                    let store = Arc::clone(&self.store);
                    let path = path.clone();
                    tokio::spawn(async move {
                        if let Err(err) = save_snapshot(&store, &path).await {
                            error!(path = %path.display(), %err, "BGSAVE failed");
                        }
                    });
                    Frame::simple("Background saving started")
                }
            },

            Command::Command => Frame::Array(vec![]),
        }
    }
}
