use crate::resp::RespValue;
use crate::value::{StreamId, ValueWithExpiry};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc, oneshot};

pub type Waiter = oneshot::Sender<RespValue>;
pub type StreamWaiter = mpsc::Sender<(String, RespValue)>;

pub struct AppState {
    pub store: HashMap<String, ValueWithExpiry>,
    pub waiters: HashMap<String, VecDeque<Waiter>>,
    pub stream_waiters: HashMap<String, Vec<(StreamId, StreamWaiter)>>,
    pub key_versions: HashMap<String, usize>,
    pub replicas: Vec<mpsc::Sender<crate::cmd::command::Command>>,
}

pub type SharedState = Arc<Mutex<AppState>>;

impl AppState {
    pub fn new() -> SharedState {
        Arc::new(Mutex::new(AppState {
            store: HashMap::new(),
            waiters: HashMap::new(),
            stream_waiters: HashMap::new(),
            key_versions: HashMap::new(),
            replicas: Vec::new(),
        }))
    }
}

pub struct ClientState {
    pub is_multi: bool,
    pub queue: VecDeque<crate::cmd::command::Command>,
    pub key_watchers: HashMap<String, usize>,
}
