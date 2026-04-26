use crate::resp::RespValue;
use crate::state::SharedState;

pub async fn handle_type(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let state_guard = state.lock().await;

    match state_guard.store.get(&key) {
        Some(value) => value.0.get_resp_type(),
        None => RespValue::SimpleString("none".to_string()),
    }
}
