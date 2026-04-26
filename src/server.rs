use clap::Parser;
use tokio::{io::AsyncWriteExt, net::TcpListener};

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

#[derive(Clone)]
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

#[derive(Clone)]
pub struct ServerConfig {
    host: String,
    port: u16,
    role: ServerRole,
    master_replid: String,
    master_repl_offset: usize,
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

        if let ServerRole::Replica { host, port } = config.clone().role {
            let listener = TcpListener::bind(format!("{}:{}", host, port))
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let mut handler = RespHandler::new(stream);
            let _ = handler.write_value(RespValue::BulkString(Some("PING".into())));
        }

        let listener = TcpListener::bind(format!("{}:{}", config.host, config.port))
            .await
            .unwrap();

        Self { config, listener }
    }
}
