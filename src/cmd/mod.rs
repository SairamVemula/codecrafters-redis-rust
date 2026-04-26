pub mod string;
pub mod list;
pub mod stream;
pub mod server;
pub mod key;
pub mod transaction;

use crate::{
    resp::RespValue,
    state::{ClientState, SharedState},
    server::ServerConfig,
};

pub async fn execute_command(cmd: String, args: Vec<RespValue>, state: SharedState) -> RespValue {
    match cmd.to_lowercase().as_str() {
        "ping" => RespValue::SimpleString("PONG".to_string()),
        "echo" => args.first().unwrap().clone(),
        "set" => string::handle_set(args, state.clone()).await,
        "get" => string::handle_get(args, state.clone()).await,
        "rpush" => list::handle_rpush(args, state.clone()).await,
        "lpush" => list::handle_lpush(args, state.clone()).await,
        "lrange" => list::handle_lrange(args, state.clone()).await,
        "llen" => list::handle_llen(args, state.clone()).await,
        "lpop" => list::handle_lpop(args, state.clone()).await,
        "blpop" => list::handle_blpop(args, state.clone()).await,
        "type" => key::handle_type(args, state.clone()).await,
        "xadd" => stream::handle_xadd(args, state.clone()).await,
        "xrange" => stream::handle_xrange(args, state.clone()).await,
        "xread" => stream::handle_xread(args, state.clone()).await,
        "incr" => string::handle_incr(args, state.clone()).await,
        c => panic!("Cannot handle command {}", c),
    }
}

pub async fn handle_command(
    config: ServerConfig,
    cmd: String,
    args: Vec<RespValue>,
    client: &mut ClientState,
    state: SharedState,
) -> RespValue {
    match cmd.to_lowercase().as_str() {
        "multi" => transaction::handle_multi(client),
        "exec" => transaction::handle_exec(client, state.clone()).await,
        "discard" => transaction::handle_discard(client),
        "watch" => transaction::handle_watch(args, client, state.clone()).await,
        "unwatch" => transaction::handle_unwatch(client),
        "info" => server::handle_info(config, args).await,
        "replconf" => server::handle_replconf(args).await,
        "psync" => server::handle_psync(config, args).await,
        _ => {
            if client.is_multi {
                client.queue.push_back((cmd, args));
                return RespValue::SimpleString("QUEUED".into());
            }

            execute_command(cmd, args, state).await
        }
    }
}
