#![allow(unused_imports)]
use std::{collections::HashMap, sync::Arc};

use anyhow::Result;
use resp::Value;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex,
};

mod resp;

type Store = Arc<Mutex<HashMap<String, String>>>;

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
    store
        .lock()
        .await
        .insert(
            args[0].value().first().unwrap().clone(),
            args[0].value().first().unwrap().clone(),
        )
        .unwrap();
    Value::SimpleString("OK".to_string())
}
async fn handle_get(args: Vec<Value>, store: Store) -> Value {
    let value = match store.lock().await.get(args[0].value().first().unwrap()) {
        Some(s) => Value::BulkString(Some(s.clone())),
        None => Value::BulkString(None),
    };
    value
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
