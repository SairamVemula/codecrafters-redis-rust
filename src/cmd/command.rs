use std::collections::VecDeque;

use crate::resp::RespValue;

#[derive(Debug, Clone)]
pub enum Command {
    Ping,
    Echo(RespValue),
    Set(Vec<RespValue>),
    Get(Vec<RespValue>),
    Rpush(Vec<RespValue>),
    Lpush(Vec<RespValue>),
    Lrange(Vec<RespValue>),
    Llen(Vec<RespValue>),
    Lpop(Vec<RespValue>),
    Blpop(Vec<RespValue>),
    Type(Vec<RespValue>),
    Xadd(Vec<RespValue>),
    Xrange(Vec<RespValue>),
    Xread(Vec<RespValue>),
    Incr(Vec<RespValue>),
    Multi,
    Exec,
    Discard,
    Watch(Vec<RespValue>),
    Unwatch,
    Info(Vec<RespValue>),
    Replconf(Vec<RespValue>),
    Psync(Vec<RespValue>),
    Wait(Vec<RespValue>),
    Config(Vec<RespValue>),
    Unknown(String, Vec<RespValue>),
}

impl Command {
    pub fn from_raw(cmd: String, args: Vec<RespValue>) -> Self {
        match cmd.to_lowercase().as_str() {
            "ping" => Command::Ping,
            "echo" => Command::Echo(
                args.into_iter()
                    .next()
                    .unwrap_or(RespValue::BulkString(None)),
            ),
            "set" => Command::Set(args),
            "get" => Command::Get(args),
            "rpush" => Command::Rpush(args),
            "lpush" => Command::Lpush(args),
            "lrange" => Command::Lrange(args),
            "llen" => Command::Llen(args),
            "lpop" => Command::Lpop(args),
            "blpop" => Command::Blpop(args),
            "type" => Command::Type(args),
            "xadd" => Command::Xadd(args),
            "xrange" => Command::Xrange(args),
            "xread" => Command::Xread(args),
            "incr" => Command::Incr(args),
            "multi" => Command::Multi,
            "exec" => Command::Exec,
            "discard" => Command::Discard,
            "watch" => Command::Watch(args),
            "unwatch" => Command::Unwatch,
            "info" => Command::Info(args),
            "replconf" => Command::Replconf(args),
            "psync" => Command::Psync(args),
            "wait" => Command::Wait(args),
            "config" => Command::Config(args),
            _ => Command::Unknown(cmd, args),
        }
    }

    pub fn is_transaction_control(&self) -> bool {
        matches!(
            self,
            Command::Multi
                | Command::Exec
                | Command::Discard
                | Command::Watch(_)
                | Command::Unwatch
        )
    }

    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Command::Set(_)
                | Command::Rpush(_)
                | Command::Lpush(_)
                | Command::Lpop(_)
                | Command::Xadd(_)
                | Command::Incr(_)
        )
    }

    pub fn to_resp(&self) -> RespValue {
        match self {
            Command::Ping => RespValue::Array(Some(
                vec![RespValue::BulkString(Some("PING".into()))].into(),
            )),
            Command::Echo(v) => RespValue::Array(Some(
                vec![RespValue::BulkString(Some("ECHO".into())), v.clone()].into(),
            )),
            Command::Set(args) => self.wrap_args("SET", args),
            Command::Get(args) => self.wrap_args("GET", args),
            Command::Rpush(args) => self.wrap_args("RPUSH", args),
            Command::Lpush(args) => self.wrap_args("LPUSH", args),
            Command::Lrange(args) => self.wrap_args("LRANGE", args),
            Command::Llen(args) => self.wrap_args("LLEN", args),
            Command::Lpop(args) => self.wrap_args("LPOP", args),
            Command::Blpop(args) => self.wrap_args("BLPOP", args),
            Command::Type(args) => self.wrap_args("TYPE", args),
            Command::Xadd(args) => self.wrap_args("XADD", args),
            Command::Xrange(args) => self.wrap_args("XRANGE", args),
            Command::Xread(args) => self.wrap_args("XREAD", args),
            Command::Incr(args) => self.wrap_args("INCR", args),
            Command::Multi => RespValue::Array(Some(
                vec![RespValue::BulkString(Some("MULTI".into()))].into(),
            )),
            Command::Exec => RespValue::Array(Some(
                vec![RespValue::BulkString(Some("EXEC".into()))].into(),
            )),
            Command::Discard => RespValue::Array(Some(
                vec![RespValue::BulkString(Some("DISCARD".into()))].into(),
            )),
            Command::Watch(args) => self.wrap_args("WATCH", args),
            Command::Unwatch => RespValue::Array(Some(
                vec![RespValue::BulkString(Some("UNWATCH".into()))].into(),
            )),
            Command::Info(args) => self.wrap_args("INFO", args),
            Command::Replconf(args) => self.wrap_args("REPLCONF", args),
            Command::Psync(args) => self.wrap_args("PSYNC", args),
            Command::Wait(args) => self.wrap_args("WAIT", args),
            Command::Config(args) => self.wrap_args("CONFIG", args),
            Command::Unknown(cmd, args) => self.wrap_args(cmd, args),
        }
    }

    fn wrap_args(&self, cmd: &str, args: &[RespValue]) -> RespValue {
        let mut v: VecDeque<RespValue> = VecDeque::new();
        v.push_back(RespValue::BulkString(Some(cmd.to_string())));
        for arg in args {
            v.push_back(arg.clone());
        }
        RespValue::Array(Some(v))
    }
}
