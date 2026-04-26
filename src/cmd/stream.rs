use std::collections::VecDeque;
use tokio::sync::mpsc;
use crate::resp::RespValue;
use crate::context::Context;
use crate::state::SharedState;
use crate::value::{Stream, StreamId, Value};

pub async fn handle_xadd(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    if args.len() < 4 || args.len() % 2 != 0 {
        return RespValue::Error("ERR wrong number of arguments for XADD".into());
    }

    let key = args[0].to_string();
    let id = args[1].to_string();

    let mut entries: Vec<(String, String)> = Vec::new();
    let mut i = 2;

    while i < args.len() {
        entries.push((args[i].to_string(), args[i + 1].to_string()));
        i += 2;
    }


    // Insert into stream
    let mut state_guard = ctx.state.lock().await;
    let entry_id = match state_guard.store.get_mut(&key) {
        Some((value, _)) => match value {
            Value::Stream(stream) => match stream.xadd(id, entries) {
                Ok(id) => id,
                Err(e) => return RespValue::Error(e.to_string()),
            },
            _ => {
                return RespValue::Error(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                );
            }
        },
        None => {
            let mut stream = Stream::new();
            let entry_id = match stream.xadd(id, entries) {
                Ok(id) => id,
                Err(e) => return RespValue::Error(e.to_string()),
            };
            state_guard
                .store
                .insert(key.clone(), (Value::Stream(stream), None));
            entry_id
        }
    };

    // Collect waiters to wake
    let mut to_wake = Vec::new();

    if let Some(waiters) = state_guard.stream_waiters.get_mut(&key) {
        let mut i = 0;

        while i < waiters.len() {
            if entry_id > waiters[i].0 {
                let (last_id, tx) = waiters.remove(i);
                to_wake.push((last_id, tx));
            } else {
                i += 1;
            }
        }
    }

    // Build responses while still having access to store
    let mut responses = Vec::new();

    if let Some((Value::Stream(stream), _)) = state_guard.store.get(&key) {
            for (last_id, tx) in to_wake {
                let resp = stream.xread(&last_id.to_string()).unwrap();
                responses.push((tx, resp));
            }
        }

    drop(state_guard);

    // Wake clients
    for (tx, resp) in responses {
        let _ = tx.try_send((key.clone(), resp));
    }

    RespValue::BulkString(Some(entry_id.to_string()))
}

pub async fn handle_xrange(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    if args.len() < 3 {
        return RespValue::Error("ERR wrong number of arguments for XRANGE".into());
    }

    let key = args[0].to_string();
    let start = args[1].to_string();
    let end = args[2].to_string();



    let state_guard = ctx.state.lock().await;
    let result = match state_guard.store.get(&key) {
        Some((v, _)) => {
            if let Value::Stream(s) = v {
                s.xrange(&start, &end)
            } else {
                Ok(RespValue::BulkString(None))
            }
        }
        None => Ok(RespValue::BulkString(None)),
    };

    match result {
        Ok(r) => r,
        Err(e) => RespValue::Error(e.to_string()),
    }
}

pub async fn handle_xread(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    if args.len() < 3 {
        return RespValue::Error("ERR wrong number of arguments for XREAD".into());
    }

    let method = args[0].to_string();

    match method.to_lowercase().as_str() {
        "streams" => handle_xread_streams(args[1..].to_vec(), ctx, None).await,
        "block" => {
            let ms = args[1].to_string().parse::<u64>().unwrap();
            handle_xread_streams(args[3..].to_vec(), ctx, Some(ms)).await
        }
        _ => RespValue::Error("ERR unknown command or unsupported XREAD option".into()),
    }
}

async fn handle_xread_streams(
    keys: Vec<RespValue>,
    ctx: &mut Context,
    ms: Option<u64>,
) -> RespValue {
    let len = keys.len() / 2;

    let mut parsed: Vec<(String, String)> = Vec::new();
    for i in 0..len {
        let key = keys[i].to_string();
        let start = keys[len + i].to_string();
        parsed.push((key, start));
    }

    {
        let state_guard = ctx.state.lock().await;

        for i in 0..parsed.len() {
            let (key, start) = &parsed[i];
            let stream_id = if start == "$" {
                if let Some((v, _)) = state_guard.store.get(key) {
                    if let Value::Stream(s) = v {
                        if let Some((last_id, _)) = s.entries.last_key_value() {
                            last_id.to_string()
                        } else {
                            "0-0".to_string()
                        }
                    } else {
                        "0-0".to_string()
                    }
                } else {
                    "0-0".to_string()
                }
            } else {
                start.clone()
            };
            parsed[i].1 = stream_id;
        }

        let mut streams = VecDeque::new();

        for (key, start) in &parsed {
            if let Some((v, _)) = state_guard.store.get(key) {
                if let Value::Stream(s) = v {
                    if let Ok(resp) = s.xread(start) {
                        if !matches!(resp, RespValue::Array(None))
                            && !matches!(resp, RespValue::BulkString(None))
                        {
                            let mut arr = VecDeque::new();
                            arr.push_back(RespValue::BulkString(Some(key.clone())));
                            arr.push_back(resp);
                            streams.push_back(RespValue::Array(Some(arr)));
                        }
                    }
                }
            }
        }

        if !streams.is_empty() {
            return RespValue::Array(Some(streams));
        }
    } // lock dropped

    if ms.is_none() {
        return RespValue::BulkString(None);
    }

    let (tx, mut rx) = mpsc::channel(parsed.len());

    {
        let mut state_guard = ctx.state.lock().await;

        for (key, start) in &parsed {
            let stream_id = StreamId::parse_with_optional_seq(start, 0).unwrap();
            state_guard
                .stream_waiters
                .entry(key.clone())
                .or_default()
                .push((stream_id, tx.clone()));
        }
    } // lock dropped

    let timeout_ms = ms.unwrap();
    let result = if timeout_ms == 0 {
        rx.recv().await
    } else {
        match tokio::time::timeout(tokio::time::Duration::from_millis(timeout_ms), rx.recv()).await
        {
            Ok(ret) => ret,
            Err(_) => None,
        }
    };

    if let Some((woken_key, resp)) = result {
        let mut arr = VecDeque::new();
        arr.push_back(RespValue::BulkString(Some(woken_key)));
        arr.push_back(resp);

        let mut streams = VecDeque::new();
        streams.push_back(RespValue::Array(Some(arr)));
        RespValue::Array(Some(streams))
    } else {
        RespValue::Array(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_helpers::mock_context;

    #[tokio::test]
    async fn test_xadd_xrange() {
        let mut ctx = mock_context();
        let key = RespValue::BulkString(Some("mystream".to_string()));
        
        // XADD
        let args = vec![
            key.clone(),
            RespValue::BulkString(Some("0-1".to_string())),
            RespValue::BulkString(Some("foo".to_string())),
            RespValue::BulkString(Some("bar".to_string())),
        ];
        let res = handle_xadd(args, &mut ctx).await;
        assert_eq!(res, RespValue::BulkString(Some("0-1".to_string())));

        // XRANGE
        let args = vec![
            key.clone(),
            RespValue::BulkString(Some("0-1".to_string())),
            RespValue::BulkString(Some("0-1".to_string())),
        ];
        let res = handle_xrange(args, &mut ctx).await;
        match res {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 1);
            }
            _ => panic!("Expected Array"),
        }
    }

    #[tokio::test]
    async fn test_xread_immediate() {
        let mut ctx = mock_context();
        let key = RespValue::BulkString(Some("mystream".to_string()));
        
        // XADD
        let args = vec![
            key.clone(),
            RespValue::BulkString(Some("0-1".to_string())),
            RespValue::BulkString(Some("foo".to_string())),
            RespValue::BulkString(Some("bar".to_string())),
        ];
        handle_xadd(args, &mut ctx).await;

        // XREAD
        let args = vec![
            RespValue::BulkString(Some("streams".to_string())),
            key.clone(),
            RespValue::BulkString(Some("0-0".to_string())),
        ];
        let res = handle_xread(args, &mut ctx).await;
        match res {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 1);
            }
            _ => panic!("Expected Array"),
        }
    }
}
