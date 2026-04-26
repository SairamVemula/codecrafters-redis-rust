use std::collections::VecDeque;
use crate::resp::RespValue;
use crate::state::{ClientState, SharedState};

pub fn handle_multi(client: &mut ClientState) -> RespValue {
    client.is_multi = true;
    RespValue::SimpleString("OK".into())
}

pub async fn handle_exec(client: &mut ClientState, state: SharedState) -> RespValue {
    if !client.is_multi {
        return RespValue::Error("ERR EXEC without MULTI".into());
    }
    client.is_multi = false;

    {
        let state_guard = state.lock().await;
        for (key, version) in &client.key_watchers {
            let curent_version = state_guard.key_versions.get(key).unwrap_or(&0);
            if curent_version != version {
                client.queue.clear();
                client.key_watchers.clear();
                return RespValue::Array(None);
            }
        }
    }
    let mut results = VecDeque::new();

    while let Some((cmd, args)) = client.queue.pop_front() {
        let resp = crate::cmd::execute_command(cmd, args, state.clone()).await;
        results.push_back(resp);
    }

    client.key_watchers.clear();
    RespValue::Array(Some(results))
}

pub fn handle_discard(client: &mut ClientState) -> RespValue {
    if !client.is_multi {
        return RespValue::Error("ERR DISCARD without MULTI".into());
    }
    client.is_multi = false;
    client.queue.clear();
    client.key_watchers.clear();
    RespValue::SimpleString("OK".into())
}

pub async fn handle_watch(args: Vec<RespValue>, client: &mut ClientState, state: SharedState) -> RespValue {
    if client.is_multi {
        return RespValue::Error("ERR WATCH inside MULTI is not allowed".into());
    }
    let state_guard = state.lock().await;
    for arg in args {
        let key = arg.to_string();
        let version = state_guard.key_versions.get(&key).unwrap_or(&0);
        client.key_watchers.insert(key, *version);
    }
    RespValue::SimpleString("OK".into())
}

pub fn handle_unwatch(client: &mut ClientState) -> RespValue {
    client.key_watchers.clear();
    RespValue::SimpleString("OK".into())
}
