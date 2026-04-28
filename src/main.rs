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
    sync::{
        Mutex, MutexGuard,
        mpsc::{self, error::TrySendError},
        oneshot,
    },
};

use crate::{
    cmd::command::Command,
    context::Context,
    server::{Server, ServerConfig, ServerRole},
    state::{AppState, ClientState, SharedState},
    value::{Stream, StreamId, Value, ValueWithExpiry},
};

mod cmd;
mod context;
mod resp;
mod server;
mod state;
mod value;

#[tokio::main]
async fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");
    // Uncomment the code below to pass the first stage
    //
    let Server {
        config,
        listener,
        state,
    } = Server::new().await;

    loop {
        let stream = listener.accept().await;
        let state = state.clone();
        let config = config.clone();
        match stream {
            Ok((_stream, _)) => {
                println!("accepted new connection");
                let handler = resp::RespHandler::new(_stream);
                tokio::spawn(async move { handle_connection(config, handler, state, false).await });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

pub async fn handle_connection(
    config: ServerConfig,
    mut handler: resp::RespHandler,
    state: SharedState,
    is_repl_conn: bool,
) {
    println!("Starting read loop");

    let mut ctx = Context {
        config: config.clone(),
        client: ClientState {
            is_multi: false,
            queue: VecDeque::from(vec![]),
            key_watchers: HashMap::new(),
        },
        state,
        is_repl_conn,
        connection_id: None,
    };

    let mut is_replica = false;
    let (tx, mut rx) = mpsc::channel(100);

    loop {
        tokio::select! {
            value_res = handler.unserialize() => {
                let (value, len) = match value_res {
                    Ok(Some((v, l))) => (v, l),
                    Ok(None) => break,
                    Err(e) => {
                        println!("Error reading from client: {}", e);
                        break;
                    }
                };

                println!("Got value {:?} (len: {})", value, len);

                let (raw_cmd, args) = extract_command(value).unwrap();
                let command = Command::from_raw(raw_cmd.clone(), args.clone());

                if matches!(command, Command::Unknown(_, _)) {
                    println!("Unkown cmd continue");
                    continue;
                }

                let response = cmd::handle_command(command.clone(), &mut ctx).await;

                // Propagate write commands if we are master
                if command.is_write() && matches!(ctx.config.role, ServerRole::Master) {
                    let mut state_guard = ctx.state.lock().await;
                    state_guard.master_repl_offset += command.to_resp().len();
                    // Filter out closed channels
                    state_guard.replicas.retain(|(_,tx)| {
                        let res = tx.try_send(command.clone());
                        res.is_ok() || !matches!(res, Err(TrySendError::Closed(_)))
                    });
                }

                // Handle PSYNC - register this connection as a replica
                if matches!(command, Command::Psync(_)) {
                    let mut state_guard = ctx.state.lock().await;
                    let id = state_guard.next_connection_id;
                    state_guard.next_connection_id += 1;
                    ctx.connection_id = Some(id);
                    is_replica = true;
                    state_guard.replicas.push((id, tx.clone()));
                }

                // CONTINUE of is_repl_conn
                if is_repl_conn {
                    ctx.config.master_repl_offset += command.to_resp().len();
                    if !matches!(command, Command::Replconf(_)){
                        continue;
                    } else if  !args[0].to_string().to_lowercase().contains("getack") {
                        continue;
                    }
                }

                    println!("Sending value {:?}", response);
                    handler.write(response).await.unwrap();
            }
            Some(prop_cmd) = rx.recv(), if is_replica => {
                println!("Propagating command to replica: {:?}", prop_cmd);
                let result = handler.write(prop_cmd.to_resp()).await;
                println!("Propagating command to replica's response : {:?}", result);
            }
        }
    }
}

fn extract_command(value: RespValue) -> Result<(String, Vec<RespValue>)> {
    match value {
        RespValue::Array(Some(mut a)) => {
            let cmd = a
                .pop_front()
                .ok_or_else(|| anyhow::anyhow!("Empty command array"))?;
            Ok((unpack_bulk_str(cmd)?, a.into_iter().collect()))
        }
        RespValue::SimpleString(cmd) => Ok((cmd, vec![])),
        RespValue::BulkString(Some(cmd)) => Ok((cmd, vec![])),
        _ => Err(anyhow::anyhow!("Unexpected command format {:?}", value)),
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

    #[tokio::test]
    async fn test_replica_offset_and_getack() {
        use crate::resp::{RespHandler, RespValue};
        use crate::server::{ServerConfig, ServerRole};
        use crate::state::AppState;
        use tokio::net::{TcpListener, TcpStream};
        use tokio::time::{Duration, sleep};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let config = ServerConfig {
            host: "127.0.0.1".into(),
            port: addr.port(),
            role: ServerRole::Replica {
                host: "127.0.0.1".into(),
                port: 6379,
            },
            master_replid: "abc".into(),
            master_repl_offset: 0,
            dbfilename: "".to_string(),
            dir: "".to_string()
        };

        let state = AppState::new();
        let state_clone = state.clone();
        let config_clone = config.clone();

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let handler = RespHandler::new(stream);
            handle_connection(config_clone, handler, state_clone, false).await;
        });

        let master_stream = TcpStream::connect(addr).await.unwrap();
        let mut master_handler = RespHandler::new(master_stream);

        // Send a command
        let set_cmd = RespValue::new_array(vec![
            "SET".to_string(),
            "foo".to_string(),
            "bar".to_string(),
        ]);
        let set_len = set_cmd.into_bytes().len();
        master_handler.write(set_cmd).await.unwrap();

        // Replica should not respond to SET
        // Wait a bit
        sleep(Duration::from_millis(100)).await;

        // Send GETACK
        let getack_cmd = RespValue::new_array(vec![
            "REPLCONF".to_string(),
            "GETACK".to_string(),
            "*".to_string(),
        ]);
        master_handler.write(getack_cmd).await.unwrap();

        // Replica SHOULD respond to GETACK with its offset
        // Offset should be set_len
        let (response, _) = master_handler.unserialize().await.unwrap().unwrap();

        match response {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 3);
                assert_eq!(arr[0].to_string(), "REPLCONF");
                assert_eq!(arr[1].to_string(), "ACK");
                assert_eq!(arr[2].to_string(), set_len.to_string());
            }
            _ => panic!("Expected array response, got {:?}", response),
        }
    }
}
