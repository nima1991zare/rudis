//! Parsing RESP frames into typed commands.

use bytes::Bytes;

use crate::error::CommandError;
use crate::resp::Frame;

/// A SET expiration option, kept relative/absolute as the client sent it and
/// resolved to an absolute deadline at execution time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expiry {
    /// `EX seconds`
    Seconds(u64),
    /// `PX milliseconds`
    Millis(u64),
    /// `EXAT unix-seconds`
    AtSeconds(u64),
    /// `PXAT unix-milliseconds`
    AtMillis(u64),
}

impl Expiry {
    /// Resolves to an absolute deadline in ms since the Unix epoch.
    pub fn to_deadline_ms(self, now_ms: u64) -> u64 {
        match self {
            Expiry::Seconds(s) => now_ms.saturating_add(s.saturating_mul(1000)),
            Expiry::Millis(ms) => now_ms.saturating_add(ms),
            Expiry::AtSeconds(s) => s.saturating_mul(1000),
            Expiry::AtMillis(ms) => ms,
        }
    }
}

/// A fully parsed client command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Get(String),
    Set { key: String, value: Bytes, expire: Option<Expiry> },
    Del(Vec<String>),
    Exists(Vec<String>),
    Incr(String),
    Decr(String),
    Ttl(String),
    Expire { key: String, seconds: i64 },
    /// `PEXPIREAT key unix-ms` — also what the AOF logs for TTLs, so replay
    /// is immune to wall-clock drift between write and restart.
    PExpireAt { key: String, at_ms: u64 },
    LPush { key: String, values: Vec<Bytes> },
    RPush { key: String, values: Vec<Bytes> },
    LRange { key: String, start: i64, stop: i64 },
    Subscribe(Vec<String>),
    Unsubscribe(Vec<String>),
    Publish { channel: String, message: Bytes },
    BgSave,
    /// `COMMAND [DOCS ...]` — sent by redis-cli on connect; we reply with an
    /// empty array so the handshake stays quiet.
    Command,
}

impl Command {
    /// True for commands that mutate the store and must be logged to the AOF.
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Command::Set { .. }
                | Command::Del(_)
                | Command::Incr(_)
                | Command::Decr(_)
                | Command::Expire { .. }
                | Command::PExpireAt { .. }
                | Command::LPush { .. }
                | Command::RPush { .. }
        )
    }
}

/// Raw command arguments: the bulk strings of the client's array frame.
struct Args {
    items: std::vec::IntoIter<Bytes>,
    name: String,
}

impl Args {
    fn next(&mut self) -> Result<Bytes, CommandError> {
        self.items
            .next()
            .ok_or_else(|| CommandError::WrongArity(self.name.clone()))
    }

    fn next_string(&mut self) -> Result<String, CommandError> {
        let raw = self.next()?;
        String::from_utf8(raw.to_vec()).map_err(|_| CommandError::BadFrame)
    }

    fn next_i64(&mut self) -> Result<i64, CommandError> {
        let raw = self.next()?;
        std::str::from_utf8(&raw)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(CommandError::NotAnInteger)
    }

    fn remaining_strings(&mut self) -> Result<Vec<String>, CommandError> {
        let mut out = Vec::new();
        for raw in self.items.by_ref() {
            out.push(String::from_utf8(raw.to_vec()).map_err(|_| CommandError::BadFrame)?);
        }
        Ok(out)
    }

    fn remaining_values(&mut self) -> Vec<Bytes> {
        self.items.by_ref().collect()
    }

    fn finish(mut self) -> Result<(), CommandError> {
        if self.items.next().is_some() {
            return Err(CommandError::WrongArity(self.name));
        }
        Ok(())
    }
}

fn parse_set_options(name: &str, args: &mut Args) -> Result<Option<Expiry>, CommandError> {
    let mut expire = None;
    while let Some(raw) = args.items.next() {
        let opt = String::from_utf8_lossy(&raw).to_ascii_uppercase();
        match opt.as_str() {
            "EX" | "PX" | "EXAT" | "PXAT" => {
                if expire.is_some() {
                    return Err(CommandError::Syntax);
                }
                let n = args.next_i64()?;
                if n <= 0 {
                    return Err(CommandError::InvalidExpire(name.to_string()));
                }
                let n = n as u64;
                expire = Some(match opt.as_str() {
                    "EX" => Expiry::Seconds(n),
                    "PX" => Expiry::Millis(n),
                    "EXAT" => Expiry::AtSeconds(n),
                    _ => Expiry::AtMillis(n),
                });
            }
            _ => return Err(CommandError::Syntax),
        }
    }
    Ok(expire)
}

impl Command {
    /// Parses a client frame (an array of bulk strings) into a `Command`.
    pub fn from_frame(frame: Frame) -> Result<Command, CommandError> {
        let items = match frame {
            Frame::Array(items) if !items.is_empty() => items,
            _ => return Err(CommandError::BadFrame),
        };

        let mut parts = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Frame::Bulk(b) => parts.push(b),
                // Some clients send inline-style simple strings; accept them.
                Frame::Simple(s) => parts.push(Bytes::from(s.into_bytes())),
                _ => return Err(CommandError::BadFrame),
            }
        }

        let mut iter = parts.into_iter();
        let raw_name = iter.next().ok_or(CommandError::BadFrame)?;
        let name = String::from_utf8_lossy(&raw_name).to_ascii_lowercase();
        let mut args = Args { items: iter, name: name.clone() };

        match name.as_str() {
            "ping" => {
                let msg = args.items.next();
                args.finish()?;
                Ok(Command::Ping(msg))
            }
            "echo" => {
                let msg = args.next()?;
                args.finish()?;
                Ok(Command::Echo(msg))
            }
            "get" => {
                let key = args.next_string()?;
                args.finish()?;
                Ok(Command::Get(key))
            }
            "set" => {
                let key = args.next_string()?;
                let value = args.next()?;
                let expire = parse_set_options(&name, &mut args)?;
                Ok(Command::Set { key, value, expire })
            }
            "del" => {
                let keys = args.remaining_strings()?;
                if keys.is_empty() {
                    return Err(CommandError::WrongArity(name));
                }
                Ok(Command::Del(keys))
            }
            "exists" => {
                let keys = args.remaining_strings()?;
                if keys.is_empty() {
                    return Err(CommandError::WrongArity(name));
                }
                Ok(Command::Exists(keys))
            }
            "incr" => {
                let key = args.next_string()?;
                args.finish()?;
                Ok(Command::Incr(key))
            }
            "decr" => {
                let key = args.next_string()?;
                args.finish()?;
                Ok(Command::Decr(key))
            }
            "ttl" => {
                let key = args.next_string()?;
                args.finish()?;
                Ok(Command::Ttl(key))
            }
            "expire" => {
                let key = args.next_string()?;
                let seconds = args.next_i64()?;
                args.finish()?;
                Ok(Command::Expire { key, seconds })
            }
            "pexpireat" => {
                let key = args.next_string()?;
                let at = args.next_i64()?;
                args.finish()?;
                Ok(Command::PExpireAt { key, at_ms: at.max(0) as u64 })
            }
            "lpush" | "rpush" => {
                let key = args.next_string()?;
                let values = args.remaining_values();
                if values.is_empty() {
                    return Err(CommandError::WrongArity(name));
                }
                if name == "lpush" {
                    Ok(Command::LPush { key, values })
                } else {
                    Ok(Command::RPush { key, values })
                }
            }
            "lrange" => {
                let key = args.next_string()?;
                let start = args.next_i64()?;
                let stop = args.next_i64()?;
                args.finish()?;
                Ok(Command::LRange { key, start, stop })
            }
            "subscribe" => {
                let channels = args.remaining_strings()?;
                if channels.is_empty() {
                    return Err(CommandError::WrongArity(name));
                }
                Ok(Command::Subscribe(channels))
            }
            "unsubscribe" => Ok(Command::Unsubscribe(args.remaining_strings()?)),
            "publish" => {
                let channel = args.next_string()?;
                let message = args.next()?;
                args.finish()?;
                Ok(Command::Publish { channel, message })
            }
            "bgsave" => Ok(Command::BgSave),
            "command" => Ok(Command::Command),
            _ => Err(CommandError::Unknown(name)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> Frame {
        Frame::Array(
            parts
                .iter()
                .map(|p| Frame::Bulk(Bytes::copy_from_slice(p.as_bytes())))
                .collect(),
        )
    }

    #[test]
    fn parses_ping() {
        assert_eq!(Command::from_frame(cmd(&["PING"])), Ok(Command::Ping(None)));
        assert_eq!(
            Command::from_frame(cmd(&["ping", "hi"])),
            Ok(Command::Ping(Some(Bytes::from_static(b"hi"))))
        );
    }

    #[test]
    fn parses_set_get() {
        assert_eq!(
            Command::from_frame(cmd(&["SET", "foo", "bar"])),
            Ok(Command::Set {
                key: "foo".into(),
                value: Bytes::from_static(b"bar"),
                expire: None
            })
        );
        assert_eq!(
            Command::from_frame(cmd(&["GET", "foo"])),
            Ok(Command::Get("foo".into()))
        );
    }

    #[test]
    fn parses_set_with_expiry_options() {
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "EX", "10"])),
            Ok(Command::Set {
                key: "k".into(),
                value: Bytes::from_static(b"v"),
                expire: Some(Expiry::Seconds(10))
            })
        );
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "px", "1500"])),
            Ok(Command::Set {
                key: "k".into(),
                value: Bytes::from_static(b"v"),
                expire: Some(Expiry::Millis(1500))
            })
        );
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "PXAT", "99999"])),
            Ok(Command::Set {
                key: "k".into(),
                value: Bytes::from_static(b"v"),
                expire: Some(Expiry::AtMillis(99999))
            })
        );
    }

    #[test]
    fn set_rejects_bad_expiry() {
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "EX", "0"])),
            Err(CommandError::InvalidExpire("set".into()))
        );
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "EX", "-5"])),
            Err(CommandError::InvalidExpire("set".into()))
        );
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "EX", "abc"])),
            Err(CommandError::NotAnInteger)
        );
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "BOGUS"])),
            Err(CommandError::Syntax)
        );
        // Duplicate expiry options.
        assert_eq!(
            Command::from_frame(cmd(&["SET", "k", "v", "EX", "1", "PX", "5"])),
            Err(CommandError::Syntax)
        );
    }

    #[test]
    fn expiry_resolves_to_absolute_deadline() {
        assert_eq!(Expiry::Seconds(10).to_deadline_ms(1000), 11_000);
        assert_eq!(Expiry::Millis(250).to_deadline_ms(1000), 1250);
        assert_eq!(Expiry::AtSeconds(5).to_deadline_ms(999_999), 5000);
        assert_eq!(Expiry::AtMillis(4242).to_deadline_ms(999_999), 4242);
    }

    #[test]
    fn parses_counters_and_ttl_commands() {
        assert_eq!(Command::from_frame(cmd(&["INCR", "n"])), Ok(Command::Incr("n".into())));
        assert_eq!(Command::from_frame(cmd(&["DECR", "n"])), Ok(Command::Decr("n".into())));
        assert_eq!(Command::from_frame(cmd(&["TTL", "k"])), Ok(Command::Ttl("k".into())));
        assert_eq!(
            Command::from_frame(cmd(&["EXPIRE", "k", "60"])),
            Ok(Command::Expire { key: "k".into(), seconds: 60 })
        );
        assert_eq!(
            Command::from_frame(cmd(&["EXPIRE", "k", "abc"])),
            Err(CommandError::NotAnInteger)
        );
    }

    #[test]
    fn parses_list_commands() {
        assert_eq!(
            Command::from_frame(cmd(&["LPUSH", "l", "a", "b"])),
            Ok(Command::LPush {
                key: "l".into(),
                values: vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")]
            })
        );
        assert_eq!(
            Command::from_frame(cmd(&["RPUSH", "l", "x"])),
            Ok(Command::RPush { key: "l".into(), values: vec![Bytes::from_static(b"x")] })
        );
        assert_eq!(
            Command::from_frame(cmd(&["LRANGE", "l", "0", "-1"])),
            Ok(Command::LRange { key: "l".into(), start: 0, stop: -1 })
        );
        assert_eq!(
            Command::from_frame(cmd(&["LPUSH", "l"])),
            Err(CommandError::WrongArity("lpush".into()))
        );
    }

    #[test]
    fn parses_pubsub_commands() {
        assert_eq!(
            Command::from_frame(cmd(&["SUBSCRIBE", "a", "b"])),
            Ok(Command::Subscribe(vec!["a".into(), "b".into()]))
        );
        assert_eq!(
            Command::from_frame(cmd(&["PUBLISH", "a", "msg"])),
            Ok(Command::Publish { channel: "a".into(), message: Bytes::from_static(b"msg") })
        );
        assert_eq!(
            Command::from_frame(cmd(&["SUBSCRIBE"])),
            Err(CommandError::WrongArity("subscribe".into()))
        );
    }

    #[test]
    fn write_commands_are_flagged_for_aof() {
        let writes = [
            cmd(&["SET", "k", "v"]),
            cmd(&["DEL", "k"]),
            cmd(&["INCR", "k"]),
            cmd(&["EXPIRE", "k", "9"]),
            cmd(&["LPUSH", "l", "x"]),
        ];
        for frame in writes {
            assert!(Command::from_frame(frame).expect("parses").is_write());
        }
        let reads = [cmd(&["GET", "k"]), cmd(&["TTL", "k"]), cmd(&["PING"])];
        for frame in reads {
            assert!(!Command::from_frame(frame).expect("parses").is_write());
        }
    }

    #[test]
    fn command_names_are_case_insensitive() {
        assert_eq!(
            Command::from_frame(cmd(&["gEt", "k"])),
            Ok(Command::Get("k".into()))
        );
    }

    #[test]
    fn wrong_arity_is_reported() {
        assert_eq!(
            Command::from_frame(cmd(&["GET"])),
            Err(CommandError::WrongArity("get".into()))
        );
        assert_eq!(
            Command::from_frame(cmd(&["SET", "only-key"])),
            Err(CommandError::WrongArity("set".into()))
        );
        assert_eq!(
            Command::from_frame(cmd(&["DEL"])),
            Err(CommandError::WrongArity("del".into()))
        );
    }

    #[test]
    fn unknown_command_is_reported() {
        assert_eq!(
            Command::from_frame(cmd(&["FLY"])),
            Err(CommandError::Unknown("fly".into()))
        );
    }

    #[test]
    fn non_array_frame_is_rejected() {
        assert_eq!(
            Command::from_frame(Frame::Integer(5)),
            Err(CommandError::BadFrame)
        );
    }
}
