use crate::context::Context;
use crate::resp::RespValue;
use crate::state::{ClientState, SharedState};
use std::collections::VecDeque;

pub fn handle_multi(ctx: &mut Context) -> RespValue {
    ctx.client.is_multi = true;
    RespValue::SimpleString("OK".into())
}

pub async fn handle_exec(ctx: &mut Context) -> RespValue {
    if !ctx.client.is_multi {
        return RespValue::Error("ERR EXEC without MULTI".into());
    }
    ctx.client.is_multi = false;

    {
        let state_guard = ctx.state.lock().await;
        for (key, version) in &ctx.client.key_watchers {
            let curent_version = state_guard.key_versions.get(key).unwrap_or(&0);
            if curent_version != version {
                ctx.client.queue.clear();
                ctx.client.key_watchers.clear();
                return RespValue::Array(None);
            }
        }
    }
    let mut results = VecDeque::new();

    while let Some(cmd) = ctx.client.queue.pop_front() {
        let resp = crate::cmd::execute_command(cmd, ctx).await;
        results.push_back(resp);
    }

    ctx.client.key_watchers.clear();
    RespValue::Array(Some(results))
}

pub fn handle_discard(ctx: &mut Context) -> RespValue {
    if !ctx.client.is_multi {
        return RespValue::Error("ERR DISCARD without MULTI".into());
    }
    ctx.client.is_multi = false;
    ctx.client.queue.clear();
    ctx.client.key_watchers.clear();
    RespValue::SimpleString("OK".into())
}

pub async fn handle_watch(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    if ctx.client.is_multi {
        return RespValue::Error("ERR WATCH inside MULTI is not allowed".into());
    }
    let state_guard = ctx.state.lock().await;
    for arg in args {
        let key = arg.to_string();
        let version = state_guard.key_versions.get(&key).unwrap_or(&0);
        ctx.client.key_watchers.insert(key, *version);
    }
    RespValue::SimpleString("OK".into())
}

pub fn handle_unwatch(ctx: &mut Context) -> RespValue {
    ctx.client.key_watchers.clear();
    RespValue::SimpleString("OK".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_helpers::mock_context;
    use crate::cmd::command::Command;

    #[tokio::test]
    async fn test_multi_exec_discard() {
        let mut ctx = mock_context();
        
        let res_multi = handle_multi(&mut ctx);
        assert_eq!(res_multi, RespValue::SimpleString("OK".into()));
        assert!(ctx.client.is_multi);

        ctx.client.queue.push_back(Command::Ping);

        let res_exec = handle_exec(&mut ctx).await;
        assert!(!ctx.client.is_multi);
        match res_exec {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 1);
            }
            _ => panic!("Expected array"),
        }

        let res_multi2 = handle_multi(&mut ctx);
        assert_eq!(res_multi2, RespValue::SimpleString("OK".into()));
        
        let res_discard = handle_discard(&mut ctx);
        assert_eq!(res_discard, RespValue::SimpleString("OK".into()));
        assert!(!ctx.client.is_multi);
        assert!(ctx.client.queue.is_empty());
    }

    #[tokio::test]
    async fn test_watch_unwatch() {
        let mut ctx = mock_context();
        let watch_args = vec![RespValue::BulkString(Some("key1".to_string()))];
        
        let res_watch = handle_watch(watch_args, &mut ctx).await;
        assert_eq!(res_watch, RespValue::SimpleString("OK".into()));
        assert!(ctx.client.key_watchers.contains_key("key1"));

        let res_unwatch = handle_unwatch(&mut ctx);
        assert_eq!(res_unwatch, RespValue::SimpleString("OK".into()));
        assert!(ctx.client.key_watchers.is_empty());
    }
}
