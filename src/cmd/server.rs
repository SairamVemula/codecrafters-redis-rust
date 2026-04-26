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
    pub const EMPTY_RDB: &[u8] = &[
        0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, // "REDIS0011"
        0xFA, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2D, 0x76, 0x65, 0x72, // redis-ver
        0x05, 0x37, 0x2E, 0x39, // "7.9"
        0xFA, 0x0A, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2D, 0x62, 0x69, 0x74, 0x73, // redis-bits
        0xC0, 0x40, // 64-bit
        0xFE, 0x00, // db selector
        0xFB, 0x00, 0x00, // keyspace stats (0 keys)
        0xFF, // EOF
        0x00, 0x00,
    ];
    let file_resp = format!("${}\r\n", EMPTY_RDB.len());

    resp.extend_from_slice(file_resp.as_bytes());
    resp.extend_from_slice(EMPTY_RDB);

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
