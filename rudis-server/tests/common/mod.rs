//! Shared helpers for integration tests: spawn a real server on an ephemeral
//! port and exchange RESP frames over a plain TCP socket.
#![allow(dead_code)] // each test binary uses a different subset of helpers

use std::net::SocketAddr;

use bytes::BytesMut;
use rudis_core::resp::{self, Frame};
use rudis_server::{Config, Server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Spawns a rudis server on 127.0.0.1:0 and returns its address.
pub async fn spawn_server() -> SocketAddr {
    let server = Server::bind(Config { addr: "127.0.0.1:0".into(), ..Default::default() })
        .await
        .expect("bind test server");
    let addr = server.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = server.run().await;
    });
    addr
}

/// A minimal RESP client for tests.
pub struct TestClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl TestClient {
    pub async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect to test server");
        Self { stream, buf: BytesMut::with_capacity(4096) }
    }

    /// Sends a command as an array of bulk strings.
    pub async fn send(&mut self, args: &[&str]) {
        let mut out = BytesMut::new();
        resp::encode_command(args.iter().copied(), &mut out);
        self.stream.write_all(&out).await.expect("write command");
    }

    /// Sends raw bytes (for testing split frames and protocol errors).
    pub async fn send_raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.expect("write raw bytes");
    }

    /// Reads one complete reply frame.
    pub async fn read_reply(&mut self) -> Frame {
        loop {
            if let Some((frame, consumed)) = resp::parse(&self.buf).expect("valid resp from server")
            {
                let _ = self.buf.split_to(consumed);
                return frame;
            }
            let n = self.stream.read_buf(&mut self.buf).await.expect("read from server");
            assert!(n > 0, "server closed connection while awaiting reply");
        }
    }

    /// Round-trip helper.
    pub async fn cmd(&mut self, args: &[&str]) -> Frame {
        self.send(args).await;
        self.read_reply().await
    }
}
