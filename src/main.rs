#![allow(unused_imports)]
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use resp::Value;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex,
};

mod resp;

type Store = Arc<Mutex<HashMap<String, (String, Option<Instant>)>>>;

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
                "ping" => Value::SimpleString("PONG".to_string()),
                "echo" => args.first().unwrap().clone(),
                "set" => handle_set(args, store.clone()).await,
                "get" => handle_get(args, store.clone()).await,
                c => panic!("Cannot handle command {}", c),
            }
        } else {
            break;
        };

        println!("Sending value {:?}", response);

        handler.write_value(response).await.unwrap();
    }
}

async fn handle_set(args: Vec<Value>, store: Store) -> Value {
    let key = args[0].value().first().unwrap().clone();
    let value = args[1].value().first().unwrap().clone();
    let mut expiry = None;
    if args.len() > 2 {
        let expiry_type = args[2].value().first().unwrap().to_lowercase();
        match expiry_type.as_str() {
            "ex" => {
                let secs = args[3].value().first().unwrap().parse().unwrap();
                expiry = Some(Instant::now() + Duration::from_secs(secs));
            }
            "px" => {
                let millis = args[3].value().first().unwrap().parse().unwrap();
                expiry = Some(Instant::now() + Duration::from_millis(millis));
            }
            _ => {
                expiry = None;
            }
        }
    }
    store.lock().await.insert(key, (value, expiry));
    Value::SimpleString("OK".to_string())
}
async fn handle_get(args: Vec<Value>, store: Store) -> Value {
    let key = args[0]
        .value()
        .first()
        .unwrap()
        .clone();

    let mut store_guard = store.lock().await;

    match store_guard.get(&key) {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    store_guard.remove(&key);
                    return Value::BulkString(None);
                }
            }
            Value::BulkString(Some(value.clone()))
        }
        None => Value::BulkString(None),
    }
}

fn extract_command(value: Value) -> Result<(String, Vec<Value>)> {
    match value {
        Value::Array(a) => Ok((
            unpack_bulk_str(a.first().unwrap().clone())?,
            a.into_iter().skip(1).collect(),
        )),
        _ => Err(anyhow::anyhow!("Unexpected command format")),
    }
}

fn unpack_bulk_str(value: Value) -> Result<String> {
    match value {
        Value::BulkString(Some(s)) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected command to be a bulk string")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use resp::Value;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    fn create_store() -> Store {
        Arc::new(Mutex::new(HashMap::new()))
    }

    fn bulk(val: &str) -> Value {
        Value::BulkString(Some(val.to_string()))
    }

    #[tokio::test]
    async fn test_set_command() {
        let store = create_store();

        let args = vec![bulk("key1"), bulk("value1")];

        let response = handle_set(args, store.clone()).await;

        assert_eq!(response, Value::SimpleString("OK".to_string()));
        let map = store.lock().await;
        assert_eq!(map.get("key1").unwrap().0, "value1".to_string());
    }

    #[tokio::test]
    async fn test_get_existing_key() {
        let store = create_store();

        // Pre-insert value
        store
            .lock()
            .await
            .insert("key1".to_string(), ("value1".to_string(), None));

        let args = vec![bulk("key1")];

        let response = handle_get(args, store.clone()).await;

        assert_eq!(response, Value::BulkString(Some("value1".to_string())));
    }

    #[tokio::test]
    async fn test_get_missing_key() {
        let store = create_store();

        let args = vec![bulk("missing")];

        let response = handle_get(args, store.clone()).await;

        assert_eq!(response, Value::BulkString(None));
    }
}
