use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc, oneshot};
use crate::resp::RespValue;
use crate::value::{StreamId, ValueWithExpiry};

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

pub struct ClientState {
    pub is_multi: bool,
    pub queue: VecDeque<crate::cmd::command::Command>,
    pub key_watchers: HashMap<String, usize>,
}
