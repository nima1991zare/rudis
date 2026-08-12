//! TCP accept loop: one tokio task per client connection.

use std::net::SocketAddr;
use std::sync::Arc;

use rudis_core::command::Command;
use rudis_core::error::RudisError;
use rudis_core::resp::Frame;
use rudis_core::store::Store;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info};

use crate::connection::Connection;
use crate::handler::Handler;

/// Server configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// Address to bind, e.g. `127.0.0.1:6379`. Use port 0 for tests.
    pub addr: String,
}

impl Default for Config {
    fn default() -> Self {
        Self { addr: "127.0.0.1:6379".to_string() }
    }
}

/// A bound-but-not-yet-running rudis server.
pub struct Server {
    listener: TcpListener,
    store: Arc<Store>,
}

impl Server {
    /// Binds the listener and prepares shared state.
    pub async fn bind(config: Config) -> Result<Server, RudisError> {
        let listener = TcpListener::bind(&config.addr).await?;
        let store = Arc::new(Store::new());
        Ok(Server { listener, store })
    }

    /// The actual bound address (useful when binding port 0 in tests).
    pub fn local_addr(&self) -> Result<SocketAddr, RudisError> {
        Ok(self.listener.local_addr()?)
    }

    /// Shared handle to the store (used by tests and tooling).
    pub fn store(&self) -> Arc<Store> {
        Arc::clone(&self.store)
    }

    /// Runs the accept loop forever.
    pub async fn run(self) -> Result<(), RudisError> {
        info!(addr = %self.listener.local_addr()?, "rudis listening");
        loop {
            let (socket, peer) = self.listener.accept().await?;
            let store = Arc::clone(&self.store);
            tokio::spawn(async move {
                debug!(%peer, "client connected");
                if let Err(err) = handle_connection(socket, store).await {
                    // Client errors are logged, never crash the server.
                    error!(%peer, %err, "connection error");
                }
                debug!(%peer, "client disconnected");
            });
        }
    }
}

/// Per-connection loop: read frame -> parse command -> dispatch -> reply.
async fn handle_connection(socket: TcpStream, store: Arc<Store>) -> Result<(), RudisError> {
    socket.set_nodelay(true)?;
    let mut conn = Connection::new(socket);
    let handler = Handler::new(store);

    while let Some(frame) = conn.read_frame().await? {
        let reply = match Command::from_frame(frame) {
            Ok(cmd) => handler.dispatch(cmd).await,
            // Bad commands get an error reply but keep the connection open,
            // matching Redis behaviour.
            Err(err) => Frame::error(err.to_string()),
        };
        conn.write_frame(&reply).await?;
    }
    Ok(())
}
