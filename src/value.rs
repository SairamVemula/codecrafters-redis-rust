use std::{cmp::min, time::Instant};

use crate::resp::RespValue;

pub type ValueWithExpiry = (Value, Option<Instant>);

pub enum Value {
    Text(String),
    List(Vec<String>),
}

impl Value {
    // pub fn new_list() -> Self {
    //     Value::List(Vec::new())
    // }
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
            Self::List(v) => RespValue::Array(
                v.iter()
                    .map(|v| RespValue::BulkString(Some(v.clone())))
                    .collect(),
            ),
        }
    }
    pub fn lrange(&mut self, start: usize, end: usize) -> Result<RespValue, String> {
        if start > end {
            return Ok(RespValue::Array(vec![]));
        }

        match self {
            Self::List(v) => Ok(RespValue::Array(
                v[start..=min(end, v.len() - 1)]
                    .iter()
                    .map(|v| RespValue::BulkString(Some(v.clone())))
                    .collect(),
            )),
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
