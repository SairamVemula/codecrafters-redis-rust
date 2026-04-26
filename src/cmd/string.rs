use crate::context::Context;
use crate::resp::RespValue;
use crate::state::SharedState;
use crate::value::Value;
use std::time::{Duration, Instant};

pub async fn handle_set(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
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
    let mut state_guard = ctx.state.lock().await;
    state_guard
        .store
        .insert(key.clone(), (Value::Text(value), expiry));

    //Updating key version
    *ctx.state.lock().await.key_versions.entry(key).or_insert(0) += 1;

    RespValue::SimpleString("OK".to_string())
}

pub async fn handle_get(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let key = args[0].to_string();

        let mut state_guard = ctx.state.lock().await;


    match state_guard.store.get(&key) {
        Some(entry) => {
            let (value, expiry) = entry;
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

pub async fn handle_incr(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let key = args[0].to_string();

    let mut state_guard = ctx.state.lock().await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_helpers::mock_context;

    #[tokio::test]
    async fn test_set_and_get() {
        let mut ctx = mock_context();
        let set_args = vec![
            RespValue::BulkString(Some("key1".to_string())),
            RespValue::BulkString(Some("value1".to_string())),
        ];
        let set_res = handle_set(set_args, &mut ctx).await;
        assert_eq!(set_res, RespValue::SimpleString("OK".to_string()));

        let get_args = vec![RespValue::BulkString(Some("key1".to_string()))];
        let get_res = handle_get(get_args, &mut ctx).await;
        assert_eq!(get_res, RespValue::BulkString(Some("value1".to_string())));
    }

    #[tokio::test]
    async fn test_incr() {
        let mut ctx = mock_context();
        let incr_args = vec![RespValue::BulkString(Some("cnt".to_string()))];
        
        let res1 = handle_incr(incr_args.clone(), &mut ctx).await;
        assert_eq!(res1, RespValue::Integer(1));

        let res2 = handle_incr(incr_args, &mut ctx).await;
        assert_eq!(res2, RespValue::Integer(2));
    }
}
