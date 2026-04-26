use std::collections::VecDeque;

use clap::Parser;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
};

use crate::resp::{RespHandler, RespValue};

#[derive(Parser, Debug)]
pub struct Args {
    #[arg(long, default_value_t = 6379)]
    port: u16,

    #[arg(long, default_value = "master")]
    pub role: String,

    #[arg(long)]
    pub replicaof: Option<String>,
}

#[derive(Clone, Debug)]
pub enum ServerRole {
    Master,
    Replica { host: String, port: u16 },
}

impl ServerRole {
    pub fn to_string(&self) -> &str {
        match self {
            Self::Master => "master",
            Self::Replica { .. } => "slave",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub role: ServerRole,
    pub master_replid: String,
    pub master_repl_offset: usize,
}

impl ServerConfig {
    pub fn new() -> Self {
        let args = Args::parse();

        let role = if let Some(replica) = args.replicaof {
            let mut parts = replica.split(' ');
            let host = parts.next().unwrap().to_string();
            let port = parts.next().unwrap().parse().unwrap();

            ServerRole::Replica { host, port }
        } else {
            ServerRole::Master
        };

        Self {
            host: "127.0.0.1".into(),
            port: args.port,
            role,
            master_replid: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".into(),
            master_repl_offset: 0,
        }
    }

    pub fn info(&self) -> RespValue {
        RespValue::BulkString(Some(format!(
            "role:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}",
            self.role.to_string(),
            self.master_replid,
            self.master_repl_offset
        )))
    }
}

pub struct Server {
    pub config: ServerConfig,
    pub listener: TcpListener,
}

impl Server {
    pub async fn new() -> Self {
        let config = ServerConfig::new();
        // println!("config = {:?}", config);
        if let ServerRole::Replica { host, port } = config.clone().role {
            handshake(&host, &port, config.port).await
        }

        let listener = TcpListener::bind(format!("{}:{}", config.host, config.port))
            .await
            .unwrap();

        Self { config, listener }
    }
}
pub async fn handshake(host: &String, port: &u16, listening_port: u16) {
    let stream = TcpStream::connect(format!("{}:{}", host, port))
        .await
        .unwrap();

    let mut handler = RespHandler::new(stream);

    // 1. PING
    handler.write_value(cmd(&["PING"])).await.unwrap();
    handler.unserialize().await.unwrap();

    // 2. REPLCONF listening-port
    handler
        .write_value(cmd(&[
            "REPLCONF",
            "listening-port",
            listening_port.to_string().as_str(),
        ]))
        .await
        .unwrap();

    handler.unserialize().await.unwrap();

    // 3. REPLCONF capa psync2
    handler
        .write_value(cmd(&["REPLCONF", "capa", "psync2"]))
        .await
        .unwrap();

    handler.unserialize().await.unwrap();

    handler
        .write_value(cmd(&["PSYNC", "?", "-1"]))
        .await
        .unwrap();

    handler.unserialize().await.unwrap(); // FULLRESYNC response
}

fn cmd(parts: &[&str]) -> RespValue {
    RespValue::Array(Some(
        parts
            .iter()
            .map(|s| RespValue::BulkString(Some((*s).to_string())))
            .collect(),
    ))
}
