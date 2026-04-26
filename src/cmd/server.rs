use crate::resp::RespValue;
use crate::server::ServerConfig;

pub async fn handle_info(config: ServerConfig, _args: Vec<RespValue>) -> RespValue {
    config.info()
}

pub async fn handle_replconf(args: Vec<RespValue>) -> RespValue {
    let key = args[0].to_string();

    match key.to_lowercase().as_str() {
        "listening-port" => RespValue::SimpleString("OK".into()),
        "capa" => RespValue::SimpleString("OK".into()),
        _ => panic!("not implemented"),
    }
}

pub async fn handle_psync(config: ServerConfig, _args: Vec<RespValue>) -> RespValue {
    RespValue::SimpleString(format!("FULLRESYNC {} {}", config.master_replid, config.master_repl_offset))
}
