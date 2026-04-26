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
    Unknown(String, Vec<RespValue>),
}

impl Command {
    pub fn from_raw(cmd: String, args: Vec<RespValue>) -> Self {
        match cmd.to_lowercase().as_str() {
            "ping" => Command::Ping,
            "echo" => Command::Echo(args.into_iter().next().unwrap_or(RespValue::BulkString(None))),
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
            _ => Command::Unknown(cmd, args),
        }
    }

    pub fn is_transaction_control(&self) -> bool {
        matches!(self, Command::Multi | Command::Exec | Command::Discard | Command::Watch(_) | Command::Unwatch)
    }
}
