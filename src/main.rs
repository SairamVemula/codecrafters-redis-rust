#![allow(unused_imports)]
use std::{
    collections::{HashMap, VecDeque},
    env::args,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use resp::RespValue;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, MutexGuard, mpsc, oneshot},
};

use crate::{
    server::{Server, ServerConfig},
    value::{Stream, StreamId, Value, ValueWithExpiry},
};

mod resp;
mod server;
mod value;

type Waiter = oneshot::Sender<RespValue>;
type StreamWaiter = mpsc::Sender<(String, RespValue)>;

struct AppState {
    store: HashMap<String, ValueWithExpiry>,
    waiters: HashMap<String, VecDeque<Waiter>>,
    stream_waiters: HashMap<String, Vec<(StreamId, StreamWaiter)>>,
    key_versions: HashMap<String, usize>,
}
type SharedState = Arc<Mutex<AppState>>;

#[tokio::main]
async fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");
    // Uncomment the code below to pass the first stage
    //
    let Server { config, listener } = Server::new().await;

    let store: SharedState = Arc::new(Mutex::new(AppState {
        store: HashMap::new(),
        waiters: HashMap::new(),
        stream_waiters: HashMap::new(),
        key_versions: HashMap::new(),
    }));

    loop {
        let stream = listener.accept().await;
        let store = store.clone();
        let config = config.clone();
        match stream {
            Ok((_stream, _)) => {
                println!("accepted new connection");
                tokio::spawn(async move { handle_connection(config, _stream, store).await });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

struct ClientState {
    is_multi: bool,
    queue: VecDeque<(String, Vec<RespValue>)>,
    key_watchers: HashMap<String, usize>,
}

async fn handle_connection(config: ServerConfig, mut _stream: TcpStream, state: SharedState) {
    let mut handler = resp::RespHandler::new(_stream);

    println!("Starting read loop");

    let mut client = ClientState {
        is_multi: false,
        queue: VecDeque::from(vec![]),
        key_watchers: HashMap::new(),
    };

    loop {
        match handler.unserialize().await {
            Ok(value) => {
                let response = if let Some(v) = value {
                    let (command, args) = extract_command(v).unwrap();

                    handle_command(config.clone(), command, args, &mut client, state.clone()).await
                } else {
                    break;
                };

                println!("Sending value {:?}", response);
                if let Err(e) = handler.write_all(response).await {
                    eprintln!("write error: {e}");
                    break;
                }
            }

            Err(e) => {
                eprintln!("read error: {e}");
                break;
            }
        }
    }
}

async fn execute_command(cmd: String, args: Vec<RespValue>, state: SharedState) -> RespValue {
    match cmd.to_lowercase().as_str() {
        "ping" => RespValue::SimpleString("PONG".to_string()),
        "echo" => args.first().unwrap().clone(),
        "set" => handle_set(args, state.clone()).await,
        "get" => handle_get(args, state.clone()).await,
        "rpush" => handle_rpush(args, state.clone()).await,
        "lpush" => handle_lpush(args, state.clone()).await,
        "lrange" => handle_lrange(args, state.clone()).await,
        "llen" => handle_llen(args, state.clone()).await,
        "lpop" => handle_lpop(args, state.clone()).await,
        "blpop" => handle_blpop(args, state.clone()).await,
        "type" => handle_type(args, state.clone()).await,
        "xadd" => handle_xadd(args, state.clone()).await,
        "xrange" => handle_xrange(args, state.clone()).await,
        "xread" => handle_xread(args, state.clone()).await,
        "incr" => handle_incr(args, state.clone()).await,
        c => panic!("Cannot handle command {}", c),
    }
}

async fn handle_command(
    config: ServerConfig,
    cmd: String,
    args: Vec<RespValue>,
    client: &mut ClientState,
    state: SharedState,
) -> RespValue {
    println!("cmd = {}", cmd);
    match cmd.to_lowercase().as_str() {
        "multi" => {
            client.is_multi = true;
            RespValue::SimpleString("OK".into())
        }
        "exec" => {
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
                let resp = execute_command(cmd, args, state.clone()).await;
                results.push_back(resp);
            }

            client.key_watchers.clear();
            RespValue::Array(Some(results))
        }
        "discard" => {
            if !client.is_multi {
                return RespValue::Error("ERR DISCARD without MULTI".into());
            }
            client.is_multi = false;
            client.queue.clear();
            client.key_watchers.clear();
            RespValue::SimpleString("OK".into())
        }
        "watch" => {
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
        "unwatch" => {
            // if client.is_multi {
            //     return RespValue::Error("ERR UNWATCH inside MULTI is not allowed".into());
            // }
            // let key: String = args[0].to_string();
            client.key_watchers.clear();
            RespValue::SimpleString("OK".into())
        }
        "info" => handle_info(config, args).await,
        "replconf" => handle_replconf(args).await,
        _ => {
            if client.is_multi {
                client.queue.push_back((cmd, args));
                return RespValue::SimpleString("QUEUED".into());
            }

            execute_command(cmd, args, state).await
        }
    }
}

async fn handle_info(config: ServerConfig, args: Vec<RespValue>) -> RespValue {
    config.info()
}

async fn handle_replconf(args: Vec<RespValue>) -> RespValue {
    let key = args[0].to_string();

    match key.to_lowercase().as_str() {
        "listening-port" => RespValue::SimpleString("OK".into()),
        "capa" => RespValue::SimpleString("OK".into()),
        _ => panic!("not implemented"),
    }
}

async fn handle_set(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let mut state_guard = state.lock().await;
    let key = args[0].to_string();
    let value = args[1].to_string();
    let mut expiry = None;
    if args.len() > 2 {
        let expiry_type = args[2].to_string().to_lowercase();
        match expiry_type.as_str() {
            "ex" => {
                let secs = args[3].to_string().parse().unwrap();
                expiry = Some(Instant::now() + Duration::from_secs(secs));
            }
            "px" => {
                let millis = args[3].to_string().parse().unwrap();
                expiry = Some(Instant::now() + Duration::from_millis(millis));
            }
            _ => {
                expiry = None;
            }
        }
    }
    state_guard
        .store
        .insert(key.clone(), (Value::Text(value), expiry));

    //Updating key version
    *state_guard.key_versions.entry(key).or_insert(0) += 1;

    RespValue::SimpleString("OK".to_string())
}
async fn handle_get(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();

    let mut state_guard = state.lock().await;

    match state_guard.store.get(&key) {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    state_guard.store.remove(&key);
                    return RespValue::BulkString(None);
                }
            }
            RespValue::BulkString(Some(value.to_string()))
        }
        None => RespValue::BulkString(None),
    }
}

async fn handle_rpush(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let mut values: VecDeque<String> = args[1..].iter().map(|v| v.to_string()).collect();

    let mut state_guard = state.lock().await;

    //Updating key version
    *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

    let mut served = 0;
    if let Some(waiters) = state_guard.waiters.get_mut(&key) {
        while let Some(waiter) = waiters.pop_front() {
            let value = values.pop_front().unwrap();
            if waiter
                .send(RespValue::Array(Some(VecDeque::from(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(value.clone())),
                ]))))
                .is_ok()
            {
                served += 1;
            } else {
                values.push_front(value);
            }
            if values.len() == 0 {
                break;
            }
        }
    };

    let entry = state_guard.store.get_mut(&key);

    match entry {
        Some((value, _)) => {
            // if let Some(ex) = expiry {
            //     if Instant::now() > *ex {
            //         state_guard.store.remove(&key);
            //         let list = Value::List(values);
            //         let len = list.len();
            //         state_guard.store.insert(key, (list, None));
            //         return RespValue::Integer(len as isize);
            //     }
            // }
            match value {
                Value::List(list) => {
                    for v in values {
                        list.push_back(v);
                    }
                    RespValue::Integer((list.len() + served) as isize)
                }
                _ => RespValue::Error("WRONGTYPE".into()),
            }
        }

        None => {
            let list = Value::List(values);
            let len = list.len();
            state_guard.store.insert(key, (list, None));
            RespValue::Integer((len + served) as isize)
        }
    }
}

async fn handle_lpush(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let mut values: VecDeque<String> = args[1..].iter().map(|v| v.to_string()).collect();

    let mut state_guard = state.lock().await;

    //Updating key version
    *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

    let mut served = 0;
    if let Some(waiters) = state_guard.waiters.get_mut(&key) {
        while let Some(waiter) = waiters.pop_front() {
            let value = values.pop_front().unwrap();
            if waiter
                .send(RespValue::Array(Some(VecDeque::from(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(value.clone())),
                ]))))
                .is_ok()
            {
                served += 1;
            } else {
                values.push_front(value);
            }
            if values.len() == 0 {
                break;
            }
        }
    };

    let entry = state_guard.store.get_mut(&key);

    match entry {
        Some((value, _)) => {
            // if let Some(ex) = expiry {
            //     if Instant::now() > *ex {
            //         state_guard.store.remove(&key);
            //         let list = Value::List(values);
            //         let len = list.len();
            //         state_guard.store.insert(key, (list, None));
            //         return RespValue::Integer(len as isize);
            //     }
            // }
            match value {
                Value::List(list) => {
                    for v in values {
                        list.push_front(v);
                    }
                    RespValue::Integer((list.len() + served) as isize)
                }
                _ => RespValue::Error("WRONGTYPE".into()),
            }
        }

        None => {
            let list = Value::List(values);
            let len = list.len();
            state_guard.store.insert(key, (list, None));
            RespValue::Integer((len + served) as isize)
        }
    }
}

async fn handle_lrange(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let start = args[1].to_string().parse::<isize>().unwrap();
    let end = args[2].to_string().parse::<isize>().unwrap();

    let mut state_guard = state.lock().await;

    let entry = state_guard.store.get_mut(&key);
    match entry {
        Some((value, _)) => match value.lrange(start, end) {
            Ok(resp) => resp,
            Err(_) => RespValue::Array(Some(VecDeque::new())),
        },

        None => RespValue::Array(Some(VecDeque::new())),
    }
}

async fn handle_llen(args: Vec<RespValue>, store: SharedState) -> RespValue {
    let key = args[0].to_string();

    let mut store_guard = store.lock().await;

    let entry = store_guard.store.get_mut(&key);
    match entry {
        Some((value, _)) => RespValue::Integer(value.len() as isize),

        None => RespValue::Integer(0),
    }
}

async fn handle_lpop(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let pop_size = if args.len() > 1 {
        args[1].to_string().parse::<usize>().unwrap()
    } else {
        1 as usize
    };

    let mut state_guard = state.lock().await;

    //Updating key version
    *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

    let entry = state_guard.store.get_mut(&key);
    match entry {
        Some((value, _)) => {
            let mut resps = VecDeque::new();
            for _ in 0..pop_size {
                let poped = match value.lpop() {
                    Ok(resp) => resp,
                    Err(_) => RespValue::BulkString(None),
                };
                resps.push_back(poped);
            }
            if resps.len() > 1 {
                return RespValue::Array(Some(resps));
            }
            resps[0].clone()
        }

        None => RespValue::BulkString(None),
    }
}

async fn handle_blpop(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let timeout = args[1].to_string().parse::<f64>().unwrap_or(0.0);

    let (tx, rx) = oneshot::channel::<RespValue>();

    {
        let mut state_guard = state.lock().await;

        //Updating key version
        *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

        if let Some((value, _)) = state_guard.store.get_mut(&key) {
            return match value.lpop() {
                Ok(resp) => resp,
                Err(_) => RespValue::BulkString(None),
            };
        }

        state_guard.waiters.entry(key).or_default().push_back(tx);
        println!("{:?}", state_guard.waiters);
    }

    let result = if timeout == 0.0 {
        rx.await.ok()
    } else {
        tokio::time::timeout(Duration::from_secs_f64(timeout), rx)
            .await
            .ok()
            .and_then(|r| r.ok())
    };

    match result {
        Some(resp) => resp,
        None => RespValue::Array(None),
    }
}
async fn handle_type(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let state_guard = state.lock().await;

    match state_guard.store.get(&key) {
        Some(value) => value.0.get_resp_type(),
        None => RespValue::SimpleString("none".to_string()),
    }
}

async fn handle_xadd(args: Vec<RespValue>, state: SharedState) -> RespValue {
    if args.len() < 4 || args.len() % 2 != 0 {
        return RespValue::Error("ERR wrong number of arguments for XADD".into());
    }

    let key = args[0].to_string();
    let id = args[1].to_string();

    let mut entries: Vec<(String, String)> = Vec::new();
    let mut i = 2;

    while i < args.len() {
        entries.push((args[i].to_string(), args[i + 1].to_string()));
        i += 2;
    }

    let mut state_guard = state.lock().await;

    // Insert into stream
    let entry_id = match state_guard.store.get_mut(&key) {
        Some((value, _)) => match value {
            Value::Stream(stream) => match stream.xadd(id, entries) {
                Ok(id) => id,
                Err(e) => return RespValue::Error(e.to_string()),
            },
            _ => {
                return RespValue::Error(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                );
            }
        },
        None => {
            let mut stream = Stream::new();
            let entry_id = match stream.xadd(id, entries) {
                Ok(id) => id,
                Err(e) => return RespValue::Error(e.to_string()),
            };
            state_guard
                .store
                .insert(key.clone(), (Value::Stream(stream), None));
            entry_id
        }
    };

    // Collect waiters to wake
    let mut to_wake = Vec::new();

    if let Some(waiters) = state_guard.stream_waiters.get_mut(&key) {
        let mut i = 0;

        while i < waiters.len() {
            if entry_id > waiters[i].0 {
                let (last_id, tx) = waiters.remove(i);
                to_wake.push((last_id, tx));
            } else {
                i += 1;
            }
        }
    }

    // Build responses while still having access to store
    let mut responses = Vec::new();

    if let Some((Value::Stream(stream), _)) = state_guard.store.get(&key) {
        for (last_id, tx) in to_wake {
            let resp = stream.xread(&last_id.to_string()).unwrap();
            responses.push((tx, resp));
        }
    }

    drop(state_guard);

    // Wake clients
    for (tx, resp) in responses {
        let _ = tx.try_send((key.clone(), resp));
    }

    RespValue::BulkString(Some(entry_id.to_string()))
}
async fn handle_xrange(args: Vec<RespValue>, state: SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::Error("ERR wrong number of arguments for XRANGE".into());
    }

    let key = args[0].to_string();
    let start = args[1].to_string();
    let end = args[2].to_string();

    let state_guard = state.lock().await;

    let result = match state_guard.store.get(&key) {
        Some((v, _)) => {
            if let Value::Stream(s) = v {
                s.xrange(&start, &end)
            } else {
                Ok(RespValue::BulkString(None))
            }
        }
        None => Ok(RespValue::BulkString(None)),
    };

    match result {
        Ok(r) => r,
        Err(e) => RespValue::Error(e.to_string()),
    }
}

async fn handle_xread(args: Vec<RespValue>, state: SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::Error("ERR wrong number of arguments for XREAD".into());
    }

    let method = args[0].to_string();

    // let state_guard: MutexGuard<'_, AppState> = state.lock().await;

    match method.to_lowercase().as_str() {
        "streams" => handle_xread_streams(args[1..].to_vec(), state, None).await,
        "block" => {
            let ms = args[1].to_string().parse::<u64>().unwrap();
            handle_xread_streams(args[3..].to_vec(), state, Some(ms)).await
        }
        _ => RespValue::Error("ERR unknown command or unsupported XREAD option".into()),
    }
}

async fn handle_xread_streams(
    keys: Vec<RespValue>,
    state: SharedState,
    ms: Option<u64>,
) -> RespValue {
    let len = keys.len() / 2;

    let mut parsed: Vec<(String, String)> = Vec::new();
    for i in 0..len {
        let key = keys[i].to_string();
        let start = keys[len + i].to_string();
        parsed.push((key, start));
    }

    {
        let guard = state.lock().await;

        for i in 0..parsed.len() {
            let (key, start) = &parsed[i];
            let stream_id = if start == "$" {
                if let Some((v, _)) = guard.store.get(key) {
                    if let Value::Stream(s) = v {
                        if let Some((last_id, _)) = s.entries.last_key_value() {
                            last_id.to_string()
                        } else {
                            "0-0".to_string()
                        }
                    } else {
                        "0-0".to_string()
                    }
                } else {
                    "0-0".to_string()
                }
            } else {
                start.clone()
            };
            parsed[i].1 = stream_id;
        }

        let mut streams = VecDeque::new();

        for (key, start) in &parsed {
            if let Some((v, _)) = guard.store.get(key) {
                if let Value::Stream(s) = v {
                    if let Ok(resp) = s.xread(start) {
                        if !matches!(resp, RespValue::Array(None))
                            && !matches!(resp, RespValue::BulkString(None))
                        {
                            let mut arr = VecDeque::new();
                            arr.push_back(RespValue::BulkString(Some(key.clone())));
                            arr.push_back(resp);
                            streams.push_back(RespValue::Array(Some(arr)));
                        }
                    }
                }
            }
        }

        if !streams.is_empty() {
            return RespValue::Array(Some(streams));
        }
    } // lock dropped

    if ms.is_none() {
        return RespValue::BulkString(None);
    }

    let (tx, mut rx) = mpsc::channel(parsed.len());

    {
        let mut guard = state.lock().await;

        for (key, start) in &parsed {
            let stream_id = StreamId::parse_with_optional_seq(start, 0).unwrap();
            guard
                .stream_waiters
                .entry(key.clone())
                .or_default()
                .push((stream_id, tx.clone()));
        }
    } // lock dropped

    let timeout_ms = ms.unwrap();
    let result = if timeout_ms == 0 {
        rx.recv().await
    } else {
        match tokio::time::timeout(tokio::time::Duration::from_millis(timeout_ms), rx.recv()).await
        {
            Ok(ret) => ret,
            Err(_) => None,
        }
    };

    if let Some((woken_key, resp)) = result {
        let mut arr = VecDeque::new();
        arr.push_back(RespValue::BulkString(Some(woken_key)));
        arr.push_back(resp);

        let mut streams = VecDeque::new();
        streams.push_back(RespValue::Array(Some(arr)));
        RespValue::Array(Some(streams))
    } else {
        RespValue::Array(None)
    }
}
// ERR value is not an integer or out of range
async fn handle_incr(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let mut state_guard = state.lock().await;

    let entry = state_guard.store.get_mut(&key);

    match entry {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    let new_val = Value::Integer(1);
                    *value = new_val.clone();
                    *expiry = None;
                    return new_val.to_resp();
                }
            }

            match value.to_int() {
                Ok(num) => {
                    let new_val = Value::Integer(num + 1);
                    *value = new_val.clone();
                    new_val.to_resp()
                }
                Err(e) => RespValue::Error(e.to_string()),
            }
        }
        None => {
            let new_val = Value::Integer(1);
            state_guard.store.insert(key, (new_val.clone(), None));
            new_val.to_resp()
        }
    }
}

fn extract_command(value: RespValue) -> Result<(String, Vec<RespValue>)> {
    match value {
        RespValue::Array(Some(a)) => Ok((
            unpack_bulk_str(a.front().unwrap().clone())?,
            a.into_iter().skip(1).collect(),
        )),
        _ => Err(anyhow::anyhow!("Unexpected command format")),
    }
}

fn unpack_bulk_str(value: RespValue) -> Result<String> {
    match value {
        RespValue::BulkString(Some(s)) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected command to be a bulk string")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use resp::RespValue;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    // fn create_store() -> SharedState {
    //     Arc::new(Mutex::new(AppState {
    //         store: HashMap::new(),
    //         waiters: HashMap::new(),
    //     }))
    // }

    // fn bulk(val: &str) -> RespValue {
    //     RespValue::BulkString(Some(val.to_string()))
    // }

    // #[tokio::test]
    // async fn test_set_command() {
    //     let store = create_store();

    //     let args = vec![bulk("key1"), bulk("value1")];

    //     let response = handle_set(args, store.clone()).await;

    //     assert_eq!(response, RespValue::SimpleString("OK".to_string()));
    //     let map = store.lock().await;
    //     assert_eq!(map.get("key1").unwrap().0.to_string(), "value1".to_string());
    // }

    // #[tokio::test]
    // async fn test_get_existing_key() {
    //     let store = create_store();

    //     // Pre-insert value
    //     store.lock().await.insert(
    //         "key1".to_string(),
    //         (Value::Text("value1".to_string()), None),
    //     );

    //     let args = vec![bulk("key1")];

    //     let response = handle_get(args, store.clone()).await;

    //     assert_eq!(response, RespValue::BulkString(Some("value1".to_string())));
    // }

    // #[tokio::test]
    // async fn test_get_missing_key() {
    //     let store = create_store();

    //     let args = vec![bulk("missing")];

    //     let response = handle_get(args, store.clone()).await;

    //     assert_eq!(response, RespValue::BulkString(None));
    // }

    // #[tokio::test]
    // async fn test_rpush_creates_new_list() {
    //     let store = create_store();

    //     let args = vec![
    //         RespValue::BulkString(Some("mylist".into())),
    //         RespValue::BulkString(Some("hello".into())),
    //     ];

    //     let result = handle_rpush(args, store.clone()).await;

    //     match result {
    //         RespValue::Integer(n) => {
    //             assert_eq!(n, 1);
    //         }
    //         _ => panic!("Expected Integer reply"),
    //     }

    //     let guard = store.lock().await;
    //     let (value, _) = guard.get("mylist").expect("key should exist");

    //     match value {
    //         Value::List(list) => {
    //             assert_eq!(list.len(), 1);
    //             assert_eq!(list[0], "hello");
    //         }
    //         _ => panic!("Expected List"),
    //     }
    // }

    // #[tokio::test]
    // async fn test_lrange() {
    //     let store = create_store();
    //     let cmd = "RPUSH apple grape pear apple mango raspberry";
    // }

    #[tokio::test]
    async fn test_blpop_multiple_waiters_single_push() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpStream,
            time::{Duration, sleep, timeout},
        };

        // Helper to send RESP command
        async fn send_cmd(stream: &mut TcpStream, cmd: &str) {
            println!("send_cmd\n {}", cmd);
            stream.write_all(cmd.as_bytes()).await.unwrap();
        }

        async fn read_response(stream: &mut TcpStream) -> Option<String> {
            let mut buf = vec![0; 1024];
            match timeout(Duration::from_secs(2), stream.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => Some(String::from_utf8_lossy(&buf[..n]).to_string()),
                _ => None,
            }
        }

        // Connect 3 clients
        let mut c1 = TcpStream::connect("127.0.0.1:6379").await.unwrap();
        let mut c2 = TcpStream::connect("127.0.0.1:6379").await.unwrap();
        let mut c3 = TcpStream::connect("127.0.0.1:6379").await.unwrap();

        // BLPOP apple 0 (client 1)
        let blpop_cmd = "*3\r\n$5\r\nBLPOP\r\n$5\r\napple\r\n$1\r\n1\r\n";
        send_cmd(&mut c1, blpop_cmd).await;

        // Small delay to ensure both are blocked
        sleep(Duration::from_secs_f64(1.0)).await;
        let r1 = read_response(&mut c1).await;

        println!("r1 => {:?}", r1);
        // BLPOP apple 0 (client 2)
        send_cmd(&mut c2, blpop_cmd).await;

        // RPUSH apple banana (client 3)
        let rpush_cmd = "*3\r\n$5\r\nRPUSH\r\n$5\r\napple\r\n$6\r\nbanana\r\n";
        send_cmd(&mut c3, rpush_cmd).await;

        // Read responses
        let r2 = read_response(&mut c2).await;
        println!("r2 => {:?}", r2);
        // assert_eq!(responses, 1, "Only one client should be unblocked");

        let resp = r1.or(r2).unwrap();

        // Expected BLPOP response:
        // *2\r\n$5\r\napple\r\n$6\r\nbanana\r\n
        assert!(false);
        assert!(
            resp.contains("apple") && resp.contains("banana"),
            "Response should contain key and value"
        );
    }
}
