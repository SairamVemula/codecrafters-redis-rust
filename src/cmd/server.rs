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
        "getack" => RespValue::Array(Some(
            vec![
                RespValue::BulkString(Some("REPLCONF".into())),
                RespValue::BulkString(Some("ACK".into())),
                RespValue::BulkString(Some(ctx.config.master_repl_offset.to_string())),
            ]
            .into_iter()
            .collect(),
        )),
        _ => panic!("not implemented"),
    }
}

pub async fn handle_psync(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let mut resp = RespValue::SimpleString(format!(
        "FULLRESYNC {} {}",
        ctx.config.master_replid, ctx.config.master_repl_offset
    ))
    .into_bytes();
    let empty_rdb = hex_decode("524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2").unwrap();
    let file_resp = format!("${}\r\n", empty_rdb.len());

    resp.extend_from_slice(file_resp.as_bytes());
    resp.extend_from_slice(&empty_rdb);

    RespValue::Multiple(resp)
}

pub async fn handle_wait(args: Vec<RespValue>, ctx: &mut Context) -> RespValue {
    let replica_count = args[0].to_string().parse::<isize>().unwrap();
    let timeout = args[1].to_string().parse::<usize>().unwrap();
    let state_guard = ctx.state.lock().await;
    RespValue::new_integer(state_guard.replicas.len() as isize)
}

pub fn hex_decode(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();

    if bytes.len() % 2 != 0 {
        return Err("hex string must have even length".to_string());
    }

    let mut out = Vec::with_capacity(bytes.len() / 2);

    for i in (0..bytes.len()).step_by(2) {
        let hi = hex_val(bytes[i])?;
        let lo = hex_val(bytes[i + 1])?;
        out.push((hi << 4) | lo);
    }

    Ok(out)
}

fn hex_val(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("invalid hex char: {}", b as char)),
    }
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
