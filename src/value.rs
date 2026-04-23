use std::{
    cmp::{max, min},
    collections::VecDeque,
    time::Instant,
};

use crate::resp::RespValue;

pub type ValueWithExpiry = (Value, Option<Instant>);

pub enum Value {
    Text(String),
    List(VecDeque<String>),
}

impl Value {
// string, list, set, zset, hash, stream, vectorset and none
    pub fn get_resp_type(&self) -> RespValue {
        match self {
            Self::Text(_) => RespValue::SimpleString("string".to_string()),
            Self::List(_) => RespValue::SimpleString("string".to_string()),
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
        }
    }
    pub fn lrange(&mut self, start: isize, end: isize) -> Result<RespValue, String> {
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
            _ => Err("WRONGTYPE".into()),
        }
    }

    pub fn lpop(&mut self) -> Result<RespValue, String> {
        match self {
            Self::List(arr) => Ok(RespValue::BulkString(Some(arr.pop_front().unwrap()))),
            _ => Err("WRONGTYPE".into()),
        }
    }
    // pub fn rpush(&mut self, v: String) -> Result<usize, String> {
    //     match self {
    //         Value::List(list) => {
    //             list.push(v);
    //             Ok(list.len())
    //         }
    //         _ => Err("WRONGTYPE".into()),
    //     }
    // }
}
