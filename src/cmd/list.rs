use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::oneshot;
use crate::resp::RespValue;
use crate::state::SharedState;
use crate::value::Value;

pub async fn handle_rpush(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let mut values: VecDeque<String> = args[1..].iter().map(|v| v.to_string()).collect();

    let mut state_guard = state.lock().await;

    //Updating key version
    *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

    let mut served = 0;
    if let Some(waiters) = state_guard.waiters.get_mut(&key) {
        while let Some(waiter) = waiters.pop_front() {
            let value = values.pop_front().unwrap();
            if waiter
                .send(RespValue::Array(Some(VecDeque::from(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(value.clone())),
                ]))))
                .is_ok()
            {
                served += 1;
            } else {
                values.push_front(value);
            }
            if values.len() == 0 {
                break;
            }
        }
    };

    let entry = state_guard.store.get_mut(&key);

    match entry {
        Some((value, _)) => {
            match value {
                Value::List(list) => {
                    for v in values {
                        list.push_back(v);
                    }
                    RespValue::Integer((list.len() + served) as isize)
                }
                _ => RespValue::Error("WRONGTYPE".into()),
            }
        }

        None => {
            let list = Value::List(values);
            let len = list.len();
            state_guard.store.insert(key, (list, None));
            RespValue::Integer((len + served) as isize)
        }
    }
}

pub async fn handle_lpush(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let mut values: VecDeque<String> = args[1..].iter().map(|v| v.to_string()).collect();

    let mut state_guard = state.lock().await;

    //Updating key version
    *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

    let mut served = 0;
    if let Some(waiters) = state_guard.waiters.get_mut(&key) {
        while let Some(waiter) = waiters.pop_front() {
            let value = values.pop_front().unwrap();
            if waiter
                .send(RespValue::Array(Some(VecDeque::from(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(value.clone())),
                ]))))
                .is_ok()
            {
                served += 1;
            } else {
                values.push_front(value);
            }
            if values.len() == 0 {
                break;
            }
        }
    };

    let entry = state_guard.store.get_mut(&key);

    match entry {
        Some((value, _)) => {
            match value {
                Value::List(list) => {
                    for v in values {
                        list.push_front(v);
                    }
                    RespValue::Integer((list.len() + served) as isize)
                }
                _ => RespValue::Error("WRONGTYPE".into()),
            }
        }

        None => {
            let list = Value::List(values);
            let len = list.len();
            state_guard.store.insert(key, (list, None));
            RespValue::Integer((len + served) as isize)
        }
    }
}

pub async fn handle_lrange(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let start = args[1].to_string().parse::<isize>().unwrap();
    let end = args[2].to_string().parse::<isize>().unwrap();

    let mut state_guard = state.lock().await;

    let entry = state_guard.store.get_mut(&key);
    match entry {
        Some((value, _)) => match value.lrange(start, end) {
            Ok(resp) => resp,
            Err(_) => RespValue::Array(Some(VecDeque::new())),
        },

        None => RespValue::Array(Some(VecDeque::new())),
    }
}

pub async fn handle_llen(args: Vec<RespValue>, store: SharedState) -> RespValue {
    let key = args[0].to_string();

    let mut store_guard = store.lock().await;

    let entry = store_guard.store.get_mut(&key);
    match entry {
        Some((value, _)) => RespValue::Integer(value.len() as isize),

        None => RespValue::Integer(0),
    }
}

pub async fn handle_lpop(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let pop_size = if args.len() > 1 {
        args[1].to_string().parse::<usize>().unwrap()
    } else {
        1 as usize
    };

    let mut state_guard = state.lock().await;

    //Updating key version
    *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

    let entry = state_guard.store.get_mut(&key);
    match entry {
        Some((value, _)) => {
            let mut resps = VecDeque::new();
            for _ in 0..pop_size {
                let poped = match value.lpop() {
                    Ok(resp) => resp,
                    Err(_) => RespValue::BulkString(None),
                };
                resps.push_back(poped);
            }
            if resps.len() > 1 {
                return RespValue::Array(Some(resps));
            }
            resps[0].clone()
        }

        None => RespValue::BulkString(None),
    }
}

pub async fn handle_blpop(args: Vec<RespValue>, state: SharedState) -> RespValue {
    let key = args[0].to_string();
    let timeout = args[1].to_string().parse::<f64>().unwrap_or(0.0);

    let (tx, rx) = oneshot::channel::<RespValue>();

    {
        let mut state_guard = state.lock().await;

        //Updating key version
        *state_guard.key_versions.entry(key.clone()).or_insert(0) += 1;

        if let Some((value, _)) = state_guard.store.get_mut(&key) {
            return match value.lpop() {
                Ok(resp) => resp,
                Err(_) => RespValue::BulkString(None),
            };
        }

        state_guard.waiters.entry(key).or_default().push_back(tx);
    }

    let result = if timeout == 0.0 {
        rx.await.ok()
    } else {
        tokio::time::timeout(Duration::from_secs_f64(timeout), rx)
            .await
            .ok()
            .and_then(|r| r.ok())
    };

    match result {
        Some(resp) => resp,
        None => RespValue::Array(None),
    }
}
