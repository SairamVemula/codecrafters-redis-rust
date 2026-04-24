use std::{
    cmp::{max, min},
    collections::{BTreeMap, VecDeque},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Ok, Result};

use crate::resp::RespValue;

pub type ValueWithExpiry = (Value, Option<Instant>);

pub enum Value {
    Text(String),
    List(VecDeque<String>),
    Stream(Stream),
}

pub struct Stream {
    entries: BTreeMap<String, Vec<(String, String)>>,
}

fn generate_id(last_id: Option<&String>) -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();

    match last_id {
        Some(last) if last.starts_with(&ms.to_string()) => format!(
            "{}-{}",
            ms,
            last.split("-").nth(1).unwrap().parse::<u128>().unwrap() + 1
        ),
        _ => format!("{}-0", ms),
    }
}

impl Stream {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn xadd(&mut self, id: String, entries: Vec<(String, String)>) -> Result<String> {
        let key = if id == "*" {
            let last = self.entries.keys().last();
            generate_id(last)
        } else {
            id
        };

        self.entries.insert(key.clone(), entries);
        Ok(key)
    }
}

impl Value {
    // string, list, set, zset, hash, stream, vectorset and none
    pub fn get_resp_type(&self) -> RespValue {
        match self {
            Self::Text(_) => RespValue::SimpleString("string".to_string()),
            Self::List(_) => RespValue::SimpleString("list".to_string()),
            Self::Stream(_) => RespValue::SimpleString("stream".to_string()),
            // _ => panic!("no implementation found"),
        }
    }
    pub fn to_string(&self) -> String {
        match self {
            Self::Text(s) => s.clone(),
            _ => "".to_string(),
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Text(s) => s.len(),
            Self::List(v) => v.len(),
            Self::Stream(v) => v.entries.len(),
        }
    }
    pub fn to_resp(&self) -> RespValue {
        match self {
            Self::Text(s) => RespValue::BulkString(Some(s.clone())),
            Self::List(v) => RespValue::Array(Some(
                v.iter()
                    .map(|v| RespValue::BulkString(Some(v.clone())))
                    .collect(),
            )),
            _ => panic!("no implementation found"),
        }
    }
    pub fn lrange(&mut self, start: isize, end: isize) -> Result<RespValue> {
        match self {
            Self::List(v) => {
                let len = v.len() as isize;
                let mut start = if start < 0 { len + start } else { start };
                let mut end = if end < 0 { len + end } else { end };
                start = max(start, 0);
                end = min(end, len - 1);

                if start > end {
                    return Ok(RespValue::Array(Some(VecDeque::new())));
                }

                Ok(RespValue::Array(Some(
                    v.iter()
                        .skip(start as usize)
                        .take((end - start + 1) as usize)
                        .map(|v| RespValue::BulkString(Some(v.clone())))
                        .collect(),
                )))
            }
            _ => Err(anyhow::anyhow!("WRONGTYPE")),
        }
    }

    pub fn lpop(&mut self) -> Result<RespValue> {
        match self {
            Self::List(arr) => Ok(RespValue::BulkString(Some(arr.pop_front().unwrap()))),
            _ => Err(anyhow::anyhow!("WRONGTYPE")),
        }
    }
    // pub fn rpush(&mut self, v: String) -> Result<usize, String> {
    //     match self {
    //         Value::List(list) => {
    //             list.push(v);
    //             Ok(list.len())
    //         }
    //         _ => Err(anyhow::anyhow!("WRONGTYPE {:?}", self)),
    //     }
    // }
}
