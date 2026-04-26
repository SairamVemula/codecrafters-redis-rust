use std::time::{Duration, Instant};
use crate::resp::RespValue;
use crate::state::SharedState;
use crate::value::Value;

pub async fn handle_set(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let mut state_guard = state.lock().await;
    let key = args[0].to_string();
    let value = args[1].to_string();
    let mut expiry = None;
    if args.len() > 2 {
        let expiry_type = args[2].to_string().to_lowercase();
        match expiry_type.as_str() {
            "ex" => {
                let secs = args[3].to_string().parse().unwrap();
                expiry = Some(Instant::now() + Duration::from_secs(secs));
            }
            "px" => {
                let millis = args[3].to_string().parse().unwrap();
                expiry = Some(Instant::now() + Duration::from_millis(millis));
            }
            _ => {
                expiry = None;
            }
        }
    }
    state_guard
        .store
        .insert(key.clone(), (Value::Text(value), expiry));

    //Updating key version
    *state_guard.key_versions.entry(key).or_insert(0) += 1;

    RespValue::SimpleString("OK".to_string())
}

pub async fn handle_get(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();

    let mut state_guard = state.lock().await;

    match state_guard.store.get(&key) {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    state_guard.store.remove(&key);
                    return RespValue::BulkString(None);
                }
            }
            RespValue::BulkString(Some(value.to_string()))
        }
        None => RespValue::BulkString(None),
    }
}

pub async fn handle_incr(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let mut state_guard = state.lock().await;

    let entry = state_guard.store.get_mut(&key);

    match entry {
        Some((value, expiry)) => {
            if let Some(ex) = expiry {
                if Instant::now() > *ex {
                    let new_val = Value::Integer(1);
                    *value = new_val.clone();
                    *expiry = None;
                    return new_val.to_resp();
                }
            }

            match value.to_int() {
                Ok(num) => {
                    let new_val = Value::Integer(num + 1);
                    *value = new_val.clone();
                    new_val.to_resp()
                }
                Err(e) => RespValue::Error(e.to_string()),
            }
        }
        None => {
            let new_val = Value::Integer(1);
            state_guard.store.insert(key, (new_val.clone(), None));
            new_val.to_resp()
        }
    }
}
