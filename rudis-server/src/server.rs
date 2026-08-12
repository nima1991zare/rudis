//! TCP accept loop (one tokio task per client) plus the background
//! expiration sweeper and subscriber-mode handling.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rudis_core::command::Command;
use rudis_core::error::RudisError;
use rudis_core::persistence::{self, Aof};
use rudis_core::pubsub::PubSub;
use rudis_core::resp::Frame;
use rudis_core::store::Store;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace};

use crate::connection::Connection;
use crate::handler::Handler;

/// How often the active-expiration sweeper runs.
const SWEEP_INTERVAL: Duration = Duration::from_millis(100);

/// Server configuration.
#[derive(Debug, Clone, Default)]
pub struct Config {
    /// Address to bind, e.g. `127.0.0.1:6379`. Use port 0 for tests.
    pub addr: String,
    /// When set, every write command is appended here and the file is
    /// replayed on startup.
    pub aof_path: Option<PathBuf>,
    /// When set, `BGSAVE` snapshots to this path; it is also loaded on
    /// startup when no AOF exists.
    pub snapshot_path: Option<PathBuf>,
}

impl Config {
    pub fn new(addr: impl Into<String>) -> Self {
        Self { addr: addr.into(), ..Default::default() }
    }
}

/// Shared state handed to every connection task.
pub(crate) struct Shared {
    pub store: Arc<Store>,
    pub pubsub: Arc<PubSub>,
    pub aof: Option<Arc<Aof>>,
    pub snapshot_path: Option<PathBuf>,
}

/// A bound-but-not-yet-running rudis server.
pub struct Server {
    listener: TcpListener,
    shared: Arc<Shared>,
}

impl Server {
    /// Binds the listener, restores persisted state, and prepares shared
    /// state.
    ///
    /// Recovery precedence: if an AOF exists it is the full history and wins;
    /// otherwise the snapshot (if any) is loaded.
    pub async fn bind(config: Config) -> Result<Server, RudisError> {
        let addr = if config.addr.is_empty() { "127.0.0.1:6379" } else { config.addr.as_str() };
        let listener = TcpListener::bind(addr).await?;
        let store = Arc::new(Store::new());

        let aof_exists = config.aof_path.as_deref().is_some_and(|p| p.exists());
        if let Some(snapshot) = config.snapshot_path.as_deref() {
            if snapshot.exists() && !aof_exists {
                info!(path = %snapshot.display(), "loading snapshot");
                persistence::replay_file(snapshot, &store).await?;
            }
        }

        let aof = match &config.aof_path {
            Some(path) => {
                if path.exists() {
                    info!(path = %path.display(), "replaying append-only file");
                    persistence::replay_file(path, &store).await?;
                }
                Some(Arc::new(Aof::open(path.clone()).await?))
            }
            None => None,
        };

        let shared = Arc::new(Shared {
            store,
            pubsub: Arc::new(PubSub::new()),
            aof,
            snapshot_path: config.snapshot_path,
        });
        Ok(Server { listener, shared })
    }

    /// The actual bound address (useful when binding port 0 in tests).
    pub fn local_addr(&self) -> Result<SocketAddr, RudisError> {
        Ok(self.listener.local_addr()?)
    }

    /// Shared handle to the store (used by tests and tooling).
    pub fn store(&self) -> Arc<Store> {
        Arc::clone(&self.shared.store)
    }

    /// Runs the accept loop forever.
    pub async fn run(self) -> Result<(), RudisError> {
        info!(addr = %self.listener.local_addr()?, "rudis listening");

        // Active expiration: sweep all shards every 100 ms.
        let sweeper_store = Arc::clone(&self.shared.store);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(SWEEP_INTERVAL);
            loop {
                interval.tick().await;
                let removed = sweeper_store.sweep_expired();
                if removed > 0 {
                    trace!(removed, "swept expired keys");
                }
            }
        });

        loop {
            let (socket, peer) = self.listener.accept().await?;
            let shared = Arc::clone(&self.shared);
            tokio::spawn(async move {
                debug!(%peer, "client connected");
                if let Err(err) = handle_connection(socket, shared).await {
                    // Client errors are logged, never crash the server.
                    error!(%peer, %err, "connection error");
                }
                debug!(%peer, "client disconnected");
            });
        }
    }
}

/// Per-connection loop: read frame -> parse command -> dispatch -> reply.
pub(crate) async fn handle_connection(
    socket: TcpStream,
    shared: Arc<Shared>,
) -> Result<(), RudisError> {
    socket.set_nodelay(true)?;
    let mut conn = Connection::new(socket);
    let handler = Handler::new(
        Arc::clone(&shared.store),
        Arc::clone(&shared.pubsub),
        shared.aof.clone(),
        shared.snapshot_path.clone(),
    );

    while let Some(frame) = conn.read_frame().await? {
        let reply = match Command::from_frame(frame) {
            // SUBSCRIBE flips the connection into subscriber mode, which
            // owns the socket until the client unsubscribes or disconnects.
            Ok(Command::Subscribe(channels)) => {
                subscriber_mode(&mut conn, &shared.pubsub, channels).await?;
                continue;
            }
            Ok(cmd) => handler.dispatch(cmd).await,
            // Bad commands get an error reply but keep the connection open,
            // matching Redis behaviour.
            Err(err) => Frame::error(err.to_string()),
        };
        conn.write_frame(&reply).await?;
    }
    Ok(())
}

/// A subscription: the forwarder task pumps broadcast messages into the
/// connection's mpsc queue; aborted on unsubscribe/disconnect.
struct Subscription {
    forwarder: JoinHandle<()>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.forwarder.abort();
    }
}

fn spawn_forwarder(
    pubsub: &PubSub,
    channel: &str,
    out: mpsc::UnboundedSender<(String, Bytes)>,
) -> Subscription {
    let mut rx = pubsub.subscribe(channel);
    let name = channel.to_string();
    let forwarder = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(msg) => {
                    if out.send((name.clone(), msg)).is_err() {
                        break; // connection is gone
                    }
                }
                // Slow subscriber: skip missed messages, keep going.
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    trace!(channel = %name, skipped, "subscriber lagged");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    Subscription { forwarder }
}

fn subscribe_reply(kind: &str, channel: &str, count: usize) -> Frame {
    Frame::Array(vec![
        Frame::bulk(Bytes::copy_from_slice(kind.as_bytes())),
        Frame::bulk(Bytes::copy_from_slice(channel.as_bytes())),
        Frame::Integer(count as i64),
    ])
}

fn message_frame(channel: &str, payload: Bytes) -> Frame {
    Frame::Array(vec![
        Frame::bulk(&b"message"[..]),
        Frame::bulk(Bytes::copy_from_slice(channel.as_bytes())),
        Frame::Bulk(payload),
    ])
}

/// Subscriber mode: the connection multiplexes between frames arriving from
/// the client (SUBSCRIBE / UNSUBSCRIBE / PING only) and messages fanned in
/// from the broadcast channels it subscribed to.
async fn subscriber_mode(
    conn: &mut Connection,
    pubsub: &Arc<PubSub>,
    initial: Vec<String>,
) -> Result<(), RudisError> {
    let (tx, mut rx) = mpsc::unbounded_channel::<(String, Bytes)>();
    let mut subs: HashMap<String, Subscription> = HashMap::new();

    for channel in initial {
        if !subs.contains_key(&channel) {
            subs.insert(channel.clone(), spawn_forwarder(pubsub, &channel, tx.clone()));
        }
        conn.write_frame(&subscribe_reply("subscribe", &channel, subs.len()))
            .await?;
    }

    // Split borrow: the reader is polled inside select! while the writer is
    // used in the arm bodies.
    let Connection { reader, writer } = conn;

    loop {
        tokio::select! {
            // A published message to fan out to this client.
            maybe = rx.recv() => {
                if let Some((channel, payload)) = maybe {
                    writer.write_frame(&message_frame(&channel, payload)).await?;
                }
            }

            // A frame from the client.
            maybe = reader.read_frame() => {
                let Some(frame) = maybe? else {
                    return Ok(()); // client disconnected
                };
                match Command::from_frame(frame) {
                    Ok(Command::Subscribe(channels)) => {
                        for channel in channels {
                            if !subs.contains_key(&channel) {
                                subs.insert(
                                    channel.clone(),
                                    spawn_forwarder(pubsub, &channel, tx.clone()),
                                );
                            }
                            writer
                                .write_frame(&subscribe_reply("subscribe", &channel, subs.len()))
                                .await?;
                        }
                    }
                    Ok(Command::Unsubscribe(channels)) => {
                        // Empty argument list means "unsubscribe from all".
                        let targets = if channels.is_empty() {
                            subs.keys().cloned().collect()
                        } else {
                            channels
                        };
                        for channel in targets {
                            subs.remove(&channel); // Drop aborts the forwarder
                            writer
                                .write_frame(&subscribe_reply("unsubscribe", &channel, subs.len()))
                                .await?;
                        }
                        if subs.is_empty() {
                            return Ok(()); // back to normal command mode
                        }
                    }
                    Ok(Command::Ping(_)) => {
                        writer.write_frame(&Frame::simple("PONG")).await?;
                    }
                    Ok(_) => {
                        writer
                            .write_frame(&Frame::error(
                                "ERR only SUBSCRIBE / UNSUBSCRIBE / PING are allowed in subscribe mode",
                            ))
                            .await?;
                    }
                    Err(err) => {
                        writer.write_frame(&Frame::error(err.to_string())).await?;
                    }
                }
            }
        }
    }
}
