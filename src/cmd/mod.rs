pub mod command;
pub mod key;
pub mod list;
pub mod server;
pub mod stream;
pub mod string;
pub mod transaction;
use command::Command;

use crate::resp::RespValue;

pub async fn execute_command(command: Command, ctx: &mut crate::context::Context) -> RespValue {
    match command {
        Command::Ping => RespValue::SimpleString("PONG".to_string()),
        Command::Echo(arg) => arg,
        Command::Set(args) => string::handle_set(args, ctx).await,
        Command::Get(args) => string::handle_get(args, ctx).await,
        Command::Rpush(args) => list::handle_rpush(args, ctx).await,
        Command::Lpush(args) => list::handle_lpush(args, ctx).await,
        Command::Lrange(args) => list::handle_lrange(args, ctx).await,
        Command::Llen(args) => list::handle_llen(args, ctx).await,
        Command::Lpop(args) => list::handle_lpop(args, ctx).await,
        Command::Blpop(args) => list::handle_blpop(args, ctx).await,
        Command::Type(args) => key::handle_type(args, ctx).await,
        Command::Xadd(args) => stream::handle_xadd(args, ctx).await,
        Command::Xrange(args) => stream::handle_xrange(args, ctx).await,
        Command::Xread(args) => stream::handle_xread(args, ctx).await,
        Command::Incr(args) => string::handle_incr(args, ctx).await,
        Command::Unknown(cmd, _) => {
            println!("Cannot handle command {}", cmd);
            RespValue::SimpleString(cmd)
        }
        _ => RespValue::Error("ERR command not supported in execute context".into()),
    }
}

pub async fn handle_command(cmd: Command, ctx: &mut crate::context::Context) -> RespValue {
    match cmd {
        Command::Multi => transaction::handle_multi(ctx),
        Command::Exec => transaction::handle_exec(ctx).await,
        Command::Discard => transaction::handle_discard(ctx),
        Command::Watch(args) => transaction::handle_watch(args, ctx).await,
        Command::Unwatch => transaction::handle_unwatch(ctx),
        Command::Info(args) => server::handle_info(args, ctx).await,
        Command::Replconf(args) => server::handle_replconf(args, ctx).await,
        Command::Psync(args) => server::handle_psync(args, ctx).await,
        Command::Wait(args) => server::handle_wait(args, ctx).await,
        Command::Config(args) => server::handle_config(args, ctx).await,
        _ => {
            if ctx.client.is_multi {
                ctx.client.queue.push_back(cmd);
                return RespValue::SimpleString("QUEUED".into());
            }

            execute_command(cmd, ctx).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_helpers::mock_context;

    #[tokio::test]
    async fn test_ping() {
        let mut ctx = mock_context();
        let res = execute_command(Command::Ping, &mut ctx).await;
        assert_eq!(res, RespValue::SimpleString("PONG".to_string()));
    }

    #[tokio::test]
    async fn test_echo() {
        let mut ctx = mock_context();
        let arg = RespValue::BulkString(Some("hello".to_string()));
        let res = execute_command(Command::Echo(arg.clone()), &mut ctx).await;
        assert_eq!(res, arg);
    }
}
