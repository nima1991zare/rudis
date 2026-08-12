//! RESP2 (REdis Serialization Protocol) frame parsing and encoding.
//!
//! The parser is incremental: [`parse`] returns `Ok(None)` when the buffer
//! contains only a partial frame, so callers can keep reading from the socket
//! and retry once more bytes have arrived.

use bytes::{Bytes, BytesMut};

/// Maximum accepted bulk-string payload (512 MB, same as Redis).
const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
/// Maximum accepted array element count.
const MAX_ARRAY_LEN: i64 = 1024 * 1024;

/// A single RESP2 frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// `+OK\r\n`
    Simple(String),
    /// `-ERR message\r\n`
    Error(String),
    /// `:42\r\n`
    Integer(i64),
    /// `$3\r\nfoo\r\n`
    Bulk(Bytes),
    /// `$-1\r\n` (RESP2 null bulk string)
    Null,
    /// `*2\r\n...\r\n`
    Array(Vec<Frame>),
    /// `*-1\r\n` (RESP2 null array)
    NullArray,
}

impl Frame {
    /// Convenience constructor for a bulk string frame.
    pub fn bulk(data: impl Into<Bytes>) -> Frame {
        Frame::Bulk(data.into())
    }

    /// Convenience constructor for a simple string frame.
    pub fn simple(s: impl Into<String>) -> Frame {
        Frame::Simple(s.into())
    }

    /// Convenience constructor for an error frame.
    pub fn error(s: impl Into<String>) -> Frame {
        Frame::Error(s.into())
    }
}

/// Errors produced while decoding a RESP frame.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    /// The peer sent bytes that do not form a valid RESP frame.
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// Internal parse signal: either we ran out of bytes (retry later) or the
/// input is genuinely malformed.
enum ParseErr {
    Incomplete,
    Protocol(String),
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn next_byte(&mut self) -> Result<u8, ParseErr> {
        let b = *self.buf.get(self.pos).ok_or(ParseErr::Incomplete)?;
        self.pos += 1;
        Ok(b)
    }

    /// Reads up to (but not including) the next CRLF, consuming the CRLF.
    fn read_line(&mut self) -> Result<&'a [u8], ParseErr> {
        let start = self.pos;
        let rest = &self.buf[start..];
        match rest.windows(2).position(|w| w == b"\r\n") {
            Some(idx) => {
                self.pos = start + idx + 2;
                Ok(&rest[..idx])
            }
            None => Err(ParseErr::Incomplete),
        }
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8], ParseErr> {
        if self.buf.len() - self.pos < n {
            return Err(ParseErr::Incomplete);
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
}

fn parse_int(line: &[u8]) -> Result<i64, ParseErr> {
    let s = std::str::from_utf8(line)
        .map_err(|_| ParseErr::Protocol("invalid integer bytes".into()))?;
    s.parse::<i64>()
        .map_err(|_| ParseErr::Protocol(format!("invalid integer: {s:?}")))
}

fn parse_utf8(line: &[u8]) -> Result<String, ParseErr> {
    String::from_utf8(line.to_vec())
        .map_err(|_| ParseErr::Protocol("invalid utf-8 in simple string".into()))
}

fn parse_frame(c: &mut Cursor<'_>, depth: usize) -> Result<Frame, ParseErr> {
    if depth > 32 {
        return Err(ParseErr::Protocol("nesting too deep".into()));
    }
    match c.next_byte()? {
        b'+' => {
            let line = c.read_line()?;
            Ok(Frame::Simple(parse_utf8(line)?))
        }
        b'-' => {
            let line = c.read_line()?;
            Ok(Frame::Error(parse_utf8(line)?))
        }
        b':' => {
            let line = c.read_line()?;
            Ok(Frame::Integer(parse_int(line)?))
        }
        b'$' => {
            let len = parse_int(c.read_line()?)?;
            match len {
                -1 => Ok(Frame::Null),
                0..=MAX_BULK_LEN => {
                    let data = c.read_exact(len as usize)?;
                    let frame = Frame::Bulk(Bytes::copy_from_slice(data));
                    if c.read_exact(2)? != b"\r\n" {
                        return Err(ParseErr::Protocol(
                            "bulk string missing trailing CRLF".into(),
                        ));
                    }
                    Ok(frame)
                }
                _ => Err(ParseErr::Protocol(format!("invalid bulk length: {len}"))),
            }
        }
        b'*' => {
            let len = parse_int(c.read_line()?)?;
            match len {
                -1 => Ok(Frame::NullArray),
                0..=MAX_ARRAY_LEN => {
                    let mut items = Vec::with_capacity(len as usize);
                    for _ in 0..len {
                        items.push(parse_frame(c, depth + 1)?);
                    }
                    Ok(Frame::Array(items))
                }
                _ => Err(ParseErr::Protocol(format!("invalid array length: {len}"))),
            }
        }
        other => Err(ParseErr::Protocol(format!(
            "invalid frame type byte: {:?}",
            other as char
        ))),
    }
}

/// Attempts to parse a single frame from the front of `buf`.
///
/// * `Ok(Some((frame, n)))` — a complete frame was parsed; `n` bytes were consumed.
/// * `Ok(None)` — the buffer holds only a partial frame; read more bytes and retry.
/// * `Err(_)` — the stream is corrupt and the connection should be closed.
pub fn parse(buf: &[u8]) -> Result<Option<(Frame, usize)>, FrameError> {
    let mut cursor = Cursor { buf, pos: 0 };
    match parse_frame(&mut cursor, 0) {
        Ok(frame) => Ok(Some((frame, cursor.pos))),
        Err(ParseErr::Incomplete) => Ok(None),
        Err(ParseErr::Protocol(msg)) => Err(FrameError::Protocol(msg)),
    }
}

/// Encodes `frame` as RESP2 bytes, appending to `buf`.
pub fn encode(frame: &Frame, buf: &mut BytesMut) {
    match frame {
        Frame::Simple(s) => {
            buf.extend_from_slice(b"+");
            buf.extend_from_slice(s.as_bytes());
            buf.extend_from_slice(b"\r\n");
        }
        Frame::Error(s) => {
            buf.extend_from_slice(b"-");
            buf.extend_from_slice(s.as_bytes());
            buf.extend_from_slice(b"\r\n");
        }
        Frame::Integer(n) => {
            buf.extend_from_slice(b":");
            buf.extend_from_slice(n.to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
        }
        Frame::Bulk(data) => {
            buf.extend_from_slice(b"$");
            buf.extend_from_slice(data.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            buf.extend_from_slice(data);
            buf.extend_from_slice(b"\r\n");
        }
        Frame::Null => buf.extend_from_slice(b"$-1\r\n"),
        Frame::Array(items) => {
            buf.extend_from_slice(b"*");
            buf.extend_from_slice(items.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            for item in items {
                encode(item, buf);
            }
        }
        Frame::NullArray => buf.extend_from_slice(b"*-1\r\n"),
    }
}

/// Encodes a client-style command (array of bulk strings) — used by the AOF
/// writer and by tests.
pub fn encode_command<I, B>(args: I, buf: &mut BytesMut)
where
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    let items: Vec<Frame> = args
        .into_iter()
        .map(|a| Frame::Bulk(Bytes::copy_from_slice(a.as_ref())))
        .collect();
    encode(&Frame::Array(items), buf);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_all(input: &[u8]) -> (Frame, usize) {
        parse(input).expect("no protocol error").expect("complete frame")
    }

    #[test]
    fn parses_simple_string() {
        let (frame, n) = parse_all(b"+OK\r\n");
        assert_eq!(frame, Frame::Simple("OK".into()));
        assert_eq!(n, 5);
    }

    #[test]
    fn parses_error() {
        let (frame, _) = parse_all(b"-ERR boom\r\n");
        assert_eq!(frame, Frame::Error("ERR boom".into()));
    }

    #[test]
    fn parses_integer() {
        let (frame, _) = parse_all(b":-42\r\n");
        assert_eq!(frame, Frame::Integer(-42));
    }

    #[test]
    fn parses_bulk_string() {
        let (frame, n) = parse_all(b"$5\r\nhello\r\n");
        assert_eq!(frame, Frame::Bulk(Bytes::from_static(b"hello")));
        assert_eq!(n, 11);
    }

    #[test]
    fn parses_empty_bulk_string() {
        let (frame, _) = parse_all(b"$0\r\n\r\n");
        assert_eq!(frame, Frame::Bulk(Bytes::new()));
    }

    #[test]
    fn parses_null_bulk() {
        let (frame, _) = parse_all(b"$-1\r\n");
        assert_eq!(frame, Frame::Null);
    }

    #[test]
    fn parses_bulk_containing_crlf() {
        let (frame, _) = parse_all(b"$7\r\na\r\nb\r\nc\r\n");
        assert_eq!(frame, Frame::Bulk(Bytes::from_static(b"a\r\nb\r\nc")));
    }

    #[test]
    fn parses_array_command() {
        let input = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        let (frame, n) = parse_all(input);
        assert_eq!(
            frame,
            Frame::Array(vec![
                Frame::bulk(&b"SET"[..]),
                Frame::bulk(&b"foo"[..]),
                Frame::bulk(&b"bar"[..]),
            ])
        );
        assert_eq!(n, input.len());
    }

    #[test]
    fn parses_nested_array() {
        let (frame, _) = parse_all(b"*2\r\n*1\r\n:1\r\n+ok\r\n");
        assert_eq!(
            frame,
            Frame::Array(vec![
                Frame::Array(vec![Frame::Integer(1)]),
                Frame::Simple("ok".into()),
            ])
        );
    }

    #[test]
    fn parses_null_array() {
        let (frame, _) = parse_all(b"*-1\r\n");
        assert_eq!(frame, Frame::NullArray);
    }

    #[test]
    fn incomplete_frames_return_none() {
        // Every strict prefix of a valid message must yield Ok(None).
        let full = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        for cut in 0..full.len() {
            let result = parse(&full[..cut]).expect("prefix must not be a protocol error");
            assert!(result.is_none(), "prefix of {cut} bytes parsed unexpectedly");
        }
    }

    #[test]
    fn split_frame_reassembles_across_reads() {
        // Simulate TCP delivering a frame in arbitrary chunks: accumulate
        // bytes one at a time and parse as soon as the frame completes.
        let full = b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n";
        let mut buf: Vec<u8> = Vec::new();
        let mut parsed = None;
        for &b in full.iter() {
            buf.push(b);
            if let Some((frame, n)) = parse(&buf).expect("no protocol error") {
                parsed = Some((frame, n));
                break;
            }
        }
        let (frame, n) = parsed.expect("frame should complete on final byte");
        assert_eq!(n, full.len());
        assert_eq!(
            frame,
            Frame::Array(vec![Frame::bulk(&b"ECHO"[..]), Frame::bulk(&b"hi"[..])])
        );
    }

    #[test]
    fn pipelined_frames_report_consumed_bytes() {
        let input = b"+OK\r\n:7\r\n";
        let (first, n) = parse_all(input);
        assert_eq!(first, Frame::Simple("OK".into()));
        let (second, m) = parse_all(&input[n..]);
        assert_eq!(second, Frame::Integer(7));
        assert_eq!(n + m, input.len());
    }

    #[test]
    fn rejects_unknown_type_byte() {
        assert!(matches!(parse(b"!oops\r\n"), Err(FrameError::Protocol(_))));
    }

    #[test]
    fn rejects_bad_integer() {
        assert!(matches!(parse(b":abc\r\n"), Err(FrameError::Protocol(_))));
    }

    #[test]
    fn rejects_negative_bulk_length_other_than_null() {
        assert!(matches!(parse(b"$-2\r\n"), Err(FrameError::Protocol(_))));
    }

    #[test]
    fn rejects_bulk_without_trailing_crlf() {
        assert!(matches!(
            parse(b"$3\r\nfooXX"),
            Err(FrameError::Protocol(_))
        ));
    }

    #[test]
    fn rejects_oversized_bulk_length() {
        assert!(matches!(
            parse(b"$999999999999\r\n"),
            Err(FrameError::Protocol(_))
        ));
    }

    #[test]
    fn encode_roundtrip() {
        let frames = vec![
            Frame::Simple("PONG".into()),
            Frame::Error("ERR nope".into()),
            Frame::Integer(1234),
            Frame::Bulk(Bytes::from_static(b"payload")),
            Frame::Null,
            Frame::NullArray,
            Frame::Array(vec![
                Frame::bulk(&b"GET"[..]),
                Frame::bulk(&b"key"[..]),
                Frame::Integer(-1),
            ]),
        ];
        for frame in frames {
            let mut buf = BytesMut::new();
            encode(&frame, &mut buf);
            let (decoded, n) = parse(&buf).expect("valid").expect("complete");
            assert_eq!(decoded, frame);
            assert_eq!(n, buf.len());
        }
    }

    #[test]
    fn encode_command_produces_bulk_array() {
        let mut buf = BytesMut::new();
        encode_command(["SET", "foo", "bar"], &mut buf);
        assert_eq!(&buf[..], b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
    }
}
