//! Command dispatch: executes a parsed [`Command`] against the store and
//! produces the RESP reply frame.

use std::sync::Arc;

use rudis_core::command::Command;
use rudis_core::resp::Frame;
use rudis_core::store::Store;

pub struct Handler {
    pub store: Arc<Store>,
}

impl Handler {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    /// Executes `cmd` and returns the reply frame.
    pub async fn dispatch(&self, cmd: Command) -> Frame {
        match cmd {
            Command::Ping(None) => Frame::simple("PONG"),
            Command::Ping(Some(msg)) => Frame::Bulk(msg),
            Command::Echo(msg) => Frame::Bulk(msg),
            Command::Get(key) => match self.store.get(&key) {
                Some(value) => Frame::Bulk(value),
                None => Frame::Null,
            },
            Command::Set { key, value } => {
                self.store.set(key, value);
                Frame::simple("OK")
            }
            Command::Del(keys) => Frame::Integer(self.store.del(&keys)),
            Command::Exists(keys) => Frame::Integer(self.store.exists(&keys)),
            Command::Command => Frame::Array(vec![]),
        }
    }
}
