use crate::resp::RespValue;
use crate::context::Context;
use crate::state::SharedState;

pub async fn handle_type(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let key = args[0].to_string();
    

    let state_guard = ctx.state.lock().await;
    match state_guard.store.get(&key) {
        Some(value) => value.0.get_resp_type(),
        None => RespValue::SimpleString("none".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_helpers::mock_context;
    use crate::value::Value;
    use crate::cmd::string::handle_set;

    #[tokio::test]
    async fn test_type() {
        let mut ctx = mock_context();
        
        let type_args_missing = vec![RespValue::BulkString(Some("missing".to_string()))];
        let res_missing = handle_type(type_args_missing, &mut ctx).await;
        assert_eq!(res_missing, RespValue::SimpleString("none".to_string()));

        let set_args = vec![
            RespValue::BulkString(Some("key1".to_string())),
            RespValue::BulkString(Some("value1".to_string())),
        ];
        handle_set(set_args, &mut ctx).await;

        let type_args = vec![RespValue::BulkString(Some("key1".to_string()))];
        let res = handle_type(type_args, &mut ctx).await;
        assert_eq!(res, RespValue::SimpleString("string".to_string()));
    }
}
