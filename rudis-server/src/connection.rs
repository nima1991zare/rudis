//! Framed RESP connection over a TCP stream.

use bytes::{Buf, BytesMut};
use rudis_core::error::RudisError;
use rudis_core::resp::{self, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

/// Wraps a `TcpStream` with a read buffer so that partial RESP frames split
/// across TCP segments are reassembled transparently.
pub struct Connection {
    stream: BufWriter<TcpStream>,
    read_buf: BytesMut,
    write_buf: BytesMut,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream: BufWriter::new(stream),
            read_buf: BytesMut::with_capacity(4 * 1024),
            write_buf: BytesMut::with_capacity(4 * 1024),
        }
    }

    /// Reads one complete frame. Returns `Ok(None)` on clean disconnect.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>, RudisError> {
        loop {
            if let Some((frame, consumed)) = resp::parse(&self.read_buf)? {
                self.read_buf.advance(consumed);
                return Ok(Some(frame));
            }

            // Not enough buffered bytes for a full frame — read more.
            let n = self.stream.read_buf(&mut self.read_buf).await?;
            if n == 0 {
                return if self.read_buf.is_empty() {
                    Ok(None) // clean EOF between frames
                } else {
                    Err(RudisError::ConnectionReset) // EOF mid-frame
                };
            }
        }
    }

    /// Encodes and writes a frame, flushing to the socket.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<(), RudisError> {
        self.write_buf.clear();
        resp::encode(frame, &mut self.write_buf);
        self.stream.write_all(&self.write_buf).await?;
        self.stream.flush().await?;
        Ok(())
    }
}
