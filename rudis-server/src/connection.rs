//! Framed RESP connection over a TCP stream.
//!
//! The connection is split into an owned read half and write half so that
//! subscriber mode can `select!` between "frame from the client" and
//! "message from a broadcast channel" while still being able to write.

use bytes::{Buf, BytesMut};
use rudis_core::error::RudisError;
use rudis_core::resp::{self, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

/// Reads RESP frames, reassembling partial frames split across TCP segments.
pub struct FrameReader {
    stream: OwnedReadHalf,
    buf: BytesMut,
}

impl FrameReader {
    /// Reads one complete frame. Returns `Ok(None)` on clean disconnect.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>, RudisError> {
        loop {
            if let Some((frame, consumed)) = resp::parse(&self.buf)? {
                self.buf.advance(consumed);
                return Ok(Some(frame));
            }

            // Not enough buffered bytes for a full frame — read more.
            let n = self.stream.read_buf(&mut self.buf).await?;
            if n == 0 {
                return if self.buf.is_empty() {
                    Ok(None) // clean EOF between frames
                } else {
                    Err(RudisError::ConnectionReset) // EOF mid-frame
                };
            }
        }
    }
}

/// Encodes and writes RESP frames.
pub struct FrameWriter {
    stream: BufWriter<OwnedWriteHalf>,
    buf: BytesMut,
}

impl FrameWriter {
    /// Encodes and writes a frame, flushing to the socket.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<(), RudisError> {
        self.buf.clear();
        resp::encode(frame, &mut self.buf);
        self.stream.write_all(&self.buf).await?;
        self.stream.flush().await?;
        Ok(())
    }
}

/// A full-duplex framed connection.
pub struct Connection {
    pub reader: FrameReader,
    pub writer: FrameWriter,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        let (read_half, write_half) = stream.into_split();
        Self {
            reader: FrameReader { stream: read_half, buf: BytesMut::with_capacity(4 * 1024) },
            writer: FrameWriter {
                stream: BufWriter::new(write_half),
                buf: BytesMut::with_capacity(4 * 1024),
            },
        }
    }

    pub async fn read_frame(&mut self) -> Result<Option<Frame>, RudisError> {
        self.reader.read_frame().await
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> Result<(), RudisError> {
        self.writer.write_frame(frame).await
    }
}
