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
    context::Context,
    server::{Server, ServerConfig},
    state::{AppState, SharedState, ClientState},
    value::{Stream, StreamId, Value, ValueWithExpiry},
};

mod cmd;
mod resp;
mod server;
mod state;
mod context;
mod value;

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

async fn handle_connection(config: ServerConfig, mut stream: TcpStream, state: SharedState) {
    let mut handler = resp::RespHandler::new(stream);

    println!("Starting read loop");

    let mut ctx = Context {
        config,
        client: ClientState {
            is_multi: false,
            queue: VecDeque::from(vec![]),
            key_watchers: HashMap::new(),
        },
        state,
        
    };

    loop {
        let value = handler.unserialize().await.unwrap();

        println!("Got value {:?}", value);

        let response = if let Some(v) = value {
            let (raw_cmd, args) = extract_command(v).unwrap();
            let command = cmd::command::Command::from_raw(raw_cmd, args);

            cmd::handle_command(command, &mut ctx).await
        } else {
            break;
        };

        println!("Sending value {:?}", response);

        handler.write(response).await.unwrap();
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
        let blpop_cmd = "*3\r\n$5\r\nBLPOP\r\n$5\r\napple\r\n$1\r\n0\r\n";
        send_cmd(&mut c1, blpop_cmd).await;

        // Small delay to ensure both are blocked
        sleep(Duration::from_millis(100)).await;

        // BLPOP apple 0 (client 2)
        send_cmd(&mut c2, blpop_cmd).await;
        sleep(Duration::from_millis(100)).await;

        // RPUSH apple banana (client 3)
        let rpush_cmd = "*3\r\n$5\r\nRPUSH\r\n$5\r\napple\r\n$6\r\nbanana\r\n";
        send_cmd(&mut c3, rpush_cmd).await;

        // Read responses
        let r1 = read_response(&mut c1).await;
        let r2 = read_response(&mut c2).await;
        println!("r1 => {:?}", r1);
        println!("r2 => {:?}", r2);

        let resp = r1.clone().unwrap_or_default();

        // Expected BLPOP response:
        // *2\r\n$5\r\napple\r\n$6\r\nbanana\r\n
        assert!(
            resp.contains("apple") && resp.contains("banana"),
            "Response should contain key and value"
        );
    }
}
