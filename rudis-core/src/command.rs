//! Parsing RESP frames into typed commands.

use bytes::Bytes;

use crate::error::CommandError;
use crate::resp::Frame;

/// A fully parsed client command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Get(String),
    Set { key: String, value: Bytes },
    Del(Vec<String>),
    Exists(Vec<String>),
    /// `COMMAND [DOCS ...]` — sent by redis-cli on connect; we reply with an
    /// empty array so the handshake stays quiet.
    Command,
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

    fn remaining_strings(&mut self) -> Result<Vec<String>, CommandError> {
        let mut out = Vec::new();
        for raw in self.items.by_ref() {
            out.push(String::from_utf8(raw.to_vec()).map_err(|_| CommandError::BadFrame)?);
        }
        Ok(out)
    }

    fn finish(mut self) -> Result<(), CommandError> {
        if self.items.next().is_some() {
            return Err(CommandError::WrongArity(self.name));
        }
        Ok(())
    }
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
                args.finish()?;
                Ok(Command::Set { key, value })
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
            Ok(Command::Set { key: "foo".into(), value: Bytes::from_static(b"bar") })
        );
        assert_eq!(
            Command::from_frame(cmd(&["GET", "foo"])),
            Ok(Command::Get("foo".into()))
        );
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
