use clap::Parser;
use tokio::net::TcpListener;

use crate::resp::RespValue;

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
        }
    }

    pub fn info(&self) -> RespValue {
        RespValue::BulkString(Some(format!("role:{}", self.role.to_string())))
    }
}

pub struct Server {
    pub config: ServerConfig,
    pub listener: TcpListener,
}

impl Server {
    pub async fn new() -> Self {
        let config = ServerConfig::new();
        let listener = TcpListener::bind(format!("{}:{}", config.host, config.port))
            .await
            .unwrap();

        Self { config, listener }
    }
}
