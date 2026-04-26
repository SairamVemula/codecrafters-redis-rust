use crate::context::Context;
use crate::resp::RespValue;
use crate::server::ServerConfig;

pub async fn handle_info(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    ctx.config.info()
}

pub async fn handle_replconf(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let key = args[0].to_string();

    match key.to_lowercase().as_str() {
        "listening-port" => RespValue::SimpleString("OK".into()),
        "capa" => RespValue::SimpleString("OK".into()),
        _ => panic!("not implemented"),
    }
}

pub async fn handle_psync(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let mut resp = RespValue::SimpleString(format!(
        "FULLRESYNC {} {}",
        ctx.config.master_replid, ctx.config.master_repl_offset
    ))
    .into_bytes();
    let rdb = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2".as_bytes();
    let file_resp = format!("${}\r\n", rdb.len());

    resp.extend_from_slice(file_resp.as_bytes());
    resp.extend_from_slice(rdb);

    println!("{}", String::from_utf8(resp.clone()).unwrap());

    RespValue::Multiple(resp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_helpers::mock_context;

    #[tokio::test]
    async fn test_handle_info() {
        let mut ctx = mock_context();
        let res = handle_info(vec![], &mut ctx).await;
        match res {
            RespValue::BulkString(Some(s)) => {
                assert!(s.contains("role:master"));
            }
            _ => panic!("Expected BulkString"),
        }
    }

    #[tokio::test]
    async fn test_handle_replconf() {
        let mut ctx = mock_context();
        let args = vec![
            RespValue::BulkString(Some("listening-port".to_string())),
            RespValue::BulkString(Some("6379".to_string())),
        ];
        let res = handle_replconf(args, &mut ctx).await;
        assert_eq!(res, RespValue::SimpleString("OK".into()));

        let args = vec![
            RespValue::BulkString(Some("capa".to_string())),
            RespValue::BulkString(Some("psync2".to_string())),
        ];
        let res = handle_replconf(args, &mut ctx).await;
        assert_eq!(res, RespValue::SimpleString("OK".into()));
    }

    #[tokio::test]
    async fn test_handle_psync() {
        let mut ctx = mock_context();
        let res = handle_psync(vec![], &mut ctx).await;
        match res {
            RespValue::SimpleString(s) => {
                assert!(s.starts_with("FULLRESYNC"));
            }
            _ => panic!("Expected SimpleString"),
        }
    }
}
