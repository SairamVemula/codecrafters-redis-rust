use crate::server::ServerConfig;
use crate::state::{ClientState, SharedState};

pub struct Context {
    pub config: ServerConfig,
    pub client: ClientState,
    pub state: SharedState,
    pub is_repl_conn: bool,
    pub connection_id: Option<usize>,
}

#[cfg(test)]
pub mod test_helpers {
    use super::*;
    use crate::server::{ServerConfig, ServerRole};
    use crate::state::{AppState, ClientState};
    use std::collections::{HashMap, VecDeque};
    use std::sync::Arc;
    use tokio::sync::{Mutex, Notify};

    pub fn mock_context() -> Context {
        Context {
            config: ServerConfig {
                host: "127.0.0.1".into(),
                port: 6379,
                role: ServerRole::Master,
                master_replid: "".into(),
                master_repl_offset: 0,
                dbfilename: "".to_string(),
                dir: "".to_string(),
            },
            client: ClientState {
                is_multi: false,
                queue: VecDeque::new(),
                key_watchers: HashMap::new(),
            },
            state: Arc::new(Mutex::new(AppState {
                store: HashMap::new(),
                waiters: HashMap::new(),
                stream_waiters: HashMap::new(),
                key_versions: HashMap::new(),
                replicas: Vec::new(),
                master_repl_offset: 0,
                replica_offsets: HashMap::new(),
                replica_updates: Arc::new(Notify::new()),
                next_connection_id: 0,
            })),
            is_repl_conn: false,
            connection_id: None,
        }
    }
}
