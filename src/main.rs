#![allow(unused_imports)]
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use resp::RespValue;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex,
};

use crate::value::{Value, ValueWithExpiry};

mod resp;
mod value;

type Store = Arc<Mutex<HashMap<String, ValueWithExpiry>>>;

#[tokio::main]
async fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    let store: Store = Arc::new(Mutex::new(HashMap::new()));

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

async fn handle_connection(mut _stream: TcpStream, store: Store) {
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
                "set" => handle_set(args, store.clone()).await,
                "get" => handle_get(args, store.clone()).await,
                "rpush" => handle_rpush(args, store.clone()).await,
                "lpush" => handle_lpush(args, store.clone()).await,
                "lrange" => handle_lrange(args, store.clone()).await,
                "llen" => handle_llen(args, store.clone()).await,
                "lpop" => handle_lpop(args, store.clone()).await,
                c => panic!("Cannot handle command {}", c),
            }
        } else {
            break;
        };

        println!("Sending value {:?}", response);

        handler.write_value(response).await.unwrap();
    }
}

async fn handle_set(args: Vec<RespValue>, store: Store) -> RespValue {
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
    store.lock().await.insert(key, (Value::Text(value), expiry));
    RespValue::SimpleString("OK".to_string())
}
async fn handle_get(args: Vec<RespValue>, store: Store) -> RespValue {
    let key = args[0].to_string();

    let mut store_guard = store.lock().await;

    match store_guard.get(&key) {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    store_guard.remove(&key);
                    return RespValue::BulkString(None);
                }
            }
            RespValue::BulkString(Some(value.to_string()))
        }
        None => RespValue::BulkString(None),
    }
}

async fn handle_rpush(args: Vec<RespValue>, store: Store) -> RespValue {
    let key = args[0].to_string();
    let mut values: Vec<String> = args[1..].iter().map(|v| v.to_string()).collect();

    let mut store_guard = store.lock().await;

    let entry = store_guard.get_mut(&key);

    match entry {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    store_guard.remove(&key);
                    let list = Value::List(values);
                    let len = list.len();
                    store_guard.insert(key, (list, None));
                    return RespValue::Integer(len as isize);
                }
            }
            match value {
                Value::List(list) => {
                    list.append(&mut values);
                    RespValue::Integer(list.len() as isize)
                }
                _ => RespValue::Error("WRONGTYPE".into()),
            }
        }

        None => {
            let list = Value::List(values);
            let len = list.len();
            store_guard.insert(key, (list, None));
            RespValue::Integer(len as isize)
        }
    }
}

async fn handle_lpush(args: Vec<RespValue>, store: Store) -> RespValue {
    let key = args[0].to_string();
    let mut values: Vec<String> = args[1..].iter().map(|v| v.to_string()).collect();

    let mut store_guard = store.lock().await;

    let entry = store_guard.get_mut(&key);

    match entry {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    store_guard.remove(&key);
                    let list = Value::List(values);
                    let len = list.len();
                    store_guard.insert(key, (list, None));
                    return RespValue::Integer(len as isize);
                }
            }
            match value {
                Value::List(list) => {
                    values.reverse();
                    list.splice(0..0, values);
                    RespValue::Integer(list.len() as isize)
                }
                _ => RespValue::Error("WRONGTYPE".into()),
            }
        }

        None => {
            let list = Value::List(values);
            let len = list.len();
            store_guard.insert(key, (list, None));
            RespValue::Integer(len as isize)
        }
    }
}

async fn handle_lrange(args: Vec<RespValue>, store: Store) -> RespValue {
    let key = args[0].to_string();
    let start = args[1].to_string().parse::<isize>().unwrap();
    let end = args[2].to_string().parse::<isize>().unwrap();

    let mut store_guard = store.lock().await;

    let entry = store_guard.get_mut(&key);
    match entry {
        Some((value, _)) => match value.lrange(start, end) {
            Ok(resp) => resp,
            Err(_) => RespValue::Array(vec![]),
        },

        None => RespValue::Array(vec![]),
    }
}

async fn handle_llen(args: Vec<RespValue>, store: Store) -> RespValue {
    let key = args[0].to_string();

    let mut store_guard = store.lock().await;

    let entry = store_guard.get_mut(&key);
    match entry {
        Some((value, _)) => RespValue::Integer(value.len() as isize),

        None => RespValue::Integer(0),
    }
}

async fn handle_lpop(args: Vec<RespValue>, store: Store) -> RespValue {
    let key = args[0].to_string();
    let pop_size = if args.len() > 1 {
        args[1].to_string().parse::<usize>().unwrap()
    } else {
        1 as usize
    };

    let mut store_guard = store.lock().await;

    let entry = store_guard.get_mut(&key);
    match entry {
        Some((value, _)) => {
            let mut resps = vec![];
            for _ in 0..pop_size {
                let poped = match value.lpop() {
                    Ok(resp) => resp,
                    Err(_) => RespValue::BulkString(None),
                };
                resps.push(poped);
            }
            if resps.len() > 1  {
                return RespValue::Array(resps);
            }
            resps[0].clone()
        }

        None => RespValue::BulkString(None),
    }
}

fn extract_command(value: RespValue) -> Result<(String, Vec<RespValue>)> {
    match value {
        RespValue::Array(a) => Ok((
            unpack_bulk_str(a.first().unwrap().clone())?,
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

    fn create_store() -> Store {
        Arc::new(Mutex::new(HashMap::new()))
    }

    fn bulk(val: &str) -> RespValue {
        RespValue::BulkString(Some(val.to_string()))
    }

    #[tokio::test]
    async fn test_set_command() {
        let store = create_store();

        let args = vec![bulk("key1"), bulk("value1")];

        let response = handle_set(args, store.clone()).await;

        assert_eq!(response, RespValue::SimpleString("OK".to_string()));
        let map = store.lock().await;
        assert_eq!(map.get("key1").unwrap().0.to_string(), "value1".to_string());
    }

    #[tokio::test]
    async fn test_get_existing_key() {
        let store = create_store();

        // Pre-insert value
        store.lock().await.insert(
            "key1".to_string(),
            (Value::Text("value1".to_string()), None),
        );

        let args = vec![bulk("key1")];

        let response = handle_get(args, store.clone()).await;

        assert_eq!(response, RespValue::BulkString(Some("value1".to_string())));
    }

    #[tokio::test]
    async fn test_get_missing_key() {
        let store = create_store();

        let args = vec![bulk("missing")];

        let response = handle_get(args, store.clone()).await;

        assert_eq!(response, RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn test_rpush_creates_new_list() {
        let store = create_store();

        let args = vec![
            RespValue::BulkString(Some("mylist".into())),
            RespValue::BulkString(Some("hello".into())),
        ];

        let result = handle_rpush(args, store.clone()).await;

        match result {
            RespValue::Integer(n) => {
                assert_eq!(n, 1);
            }
            _ => panic!("Expected Integer reply"),
        }

        let guard = store.lock().await;
        let (value, _) = guard.get("mylist").expect("key should exist");

        match value {
            Value::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "hello");
            }
            _ => panic!("Expected List"),
        }
    }

    #[tokio::test]
    async fn test_lrange() {
        let store = create_store();
        let cmd = "RPUSH apple grape pear apple mango raspberry";
    }
}
