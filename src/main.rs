#![allow(unused_imports)]
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use resp::RespValue;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, oneshot},
};

use crate::value::{Value, ValueWithExpiry};

mod resp;
mod value;

type Waiter = oneshot::Sender<RespValue>;
struct AppState {
    store: HashMap<String, ValueWithExpiry>,
    waiters: HashMap<String, VecDeque<Waiter>>,
}
type SharedState = Arc<Mutex<AppState>>;

#[tokio::main]
async fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    let store: SharedState = Arc::new(Mutex::new(AppState {
        store: HashMap::new(),
        waiters: HashMap::new(),
    }));

    loop {
        let stream = listener.accept().await;
        let store = store.clone();
        match stream {
            Ok((_stream, _)) => {
                println!("accepted new connection");
                tokio::spawn(async move { handle_connection(_stream, store).await });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

async fn handle_connection(mut _stream: TcpStream, state: SharedState) {
    let mut handler = resp::RespHandler::new(_stream);

    println!("Starting read loop");

    loop {
        let value = handler.unserialize().await.unwrap();

        println!("Got value {:?}", value);

        let response = if let Some(v) = value {
            let (command, args) = extract_command(v).unwrap();
            match command.to_lowercase().as_str() {
                "ping" => RespValue::SimpleString("PONG".to_string()),
                "echo" => args.first().unwrap().clone(),
                "set" => handle_set(args, state.clone()).await,
                "get" => handle_get(args, state.clone()).await,
                "rpush" => handle_rpush(args, state.clone()).await,
                "lpush" => handle_lpush(args, state.clone()).await,
                "lrange" => handle_lrange(args, state.clone()).await,
                "llen" => handle_llen(args, state.clone()).await,
                "lpop" => handle_lpop(args, state.clone()).await,
                c => panic!("Cannot handle command {}", c),
            }
        } else {
            break;
        };

        println!("Sending value {:?}", response);

        handler.write_value(response).await.unwrap();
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
    state_guard.store.insert(key, (Value::Text(value), expiry));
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

    let mut served = 0;
    if let Some(waiters) = state_guard.waiters.get_mut(&key) {
        while let Some(waiter) = waiters.pop_front() {
            let value = values.pop_front().unwrap();
            if waiter
                .send(RespValue::Array(VecDeque::from(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(value)),
                ])))
                .is_ok()
            {
                served += 1;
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

    let mut served = 0;
    if let Some(waiters) = state_guard.waiters.get_mut(&key) {
        while let Some(waiter) = waiters.pop_front() {
            let value = values.pop_front().unwrap();
            if waiter
                .send(RespValue::Array(VecDeque::from(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(value)),
                ])))
                .is_ok()
            {
                served += 1;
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
            Err(_) => RespValue::Array(VecDeque::new()),
        },

        None => RespValue::Array(VecDeque::new()),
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
                return RespValue::Array(resps);
            }
            resps[0].clone()
        }

        None => RespValue::BulkString(None),
    }
}

async fn handle_blpop(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let timeout = args[1].to_string().parse().unwrap_or(0);

    let (tx, rx) = oneshot::channel::<RespValue>();

    {
        let mut state_guard = state.lock().await;

        if let Some((value, _)) = state_guard.store.get_mut(&key) {
            return match value.lpop() {
                Ok(resp) => resp,
                Err(_) => RespValue::BulkString(None),
            };
        }

        state_guard.waiters.entry(key).or_default().push_back(tx);
    }

    let result = if timeout == 0 {
        rx.await.ok()
    } else {
        tokio::time::timeout(Duration::from_secs(timeout), rx)
            .await
            .ok()
            .and_then(|r| r.ok())
    };

    match result {
        Some(resp) => resp,
        None => RespValue::BulkString(None),
    }
}

fn extract_command(value: RespValue) -> Result<(String, Vec<RespValue>)> {
    match value {
        RespValue::Array(a) => Ok((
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
