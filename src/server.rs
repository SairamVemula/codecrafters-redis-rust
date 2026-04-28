use std::collections::VecDeque;

use anyhow::Result;
use clap::Parser;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    runtime::Handle,
};

use crate::{
    handle_connection,
    resp::{RespHandler, RespValue},
    state::{AppState, SharedState},
};

#[derive(Parser, Debug)]
pub struct Args {
    #[arg(long, default_value_t = 6379)]
    port: u16,

    #[arg(long, default_value = "master")]
    pub role: String,

    #[arg(long)]
    pub replicaof: Option<String>,

    #[arg(long, default_value = "/tmp/redis-files")]
    pub dir: String,
    
    #[arg(long, default_value = "dump.rdb")]
    pub dbfilename: String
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
    pub dir: String,
    pub dbfilename: String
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
            dir: args.dir,
            dbfilename: args.dbfilename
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
    pub state: SharedState,
}

impl Server {
    pub async fn new() -> Self {
        let config = ServerConfig::new();
        let state = AppState::new();
        // println!("config = {:?}", config);
        if let ServerRole::Replica { host, port } = config.clone().role {
            match handshake(&host, &port, config.port).await {
                Ok(handler) => {
                    let state = state.clone();
                    let config = config.clone();
                    tokio::spawn(async move { handle_connection(config, handler, state, true).await });
                }
                Err(e) => {
                    println!("{:?}", e);
                }
            }
        }

        let listener = TcpListener::bind(format!("{}:{}", config.host, config.port))
            .await
            .unwrap();

        Self {
            config,
            listener,
            state,
        }
    }
}
pub async fn handshake(host: &String, port: &u16, listening_port: u16) -> Result<RespHandler> {
    let stream = TcpStream::connect(format!("{}:{}", host, port)).await?;

    let mut handler = RespHandler::new(stream);

    // 1. PING
    handler
        .write(RespValue::new_array(vec!["PING".to_string()]))
        .await?;
    let _ = handler.unserialize().await?;

    // 2. REPLCONF listening-port
    handler
        .write(RespValue::new_array(vec![
            "REPLCONF".to_string(),
            "listening-port".to_string(),
            listening_port.to_string(),
        ]))
        .await?;
    let _ = handler.unserialize().await?;

    // 3. REPLCONF capa psync2
    handler
        .write(RespValue::new_array(vec![
            "REPLCONF".to_string(),
            "capa".to_string(),
            "psync2".to_string(),
        ]))
        .await?;
    let _ = handler.unserialize().await?;

    // 4. PSYNC
    handler
        .write(RespValue::new_array(vec![
            "PSYNC".to_string(),
            "?".to_string(),
            "-1".to_string(),
        ]))
        .await?;
    let _fullresync = handler.unserialize().await?;
    // println!("_fullresync ={:?}", _fullresync);
    // 5. Read RDB file
    let _rdb = handler.read_rdb().await?;
    // println!("_rdb ={:?}", _rdb);

    Ok(handler)
}
