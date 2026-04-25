use std::{
    cmp::{max, min},
    collections::{BTreeMap, VecDeque},
    default,
    ops::Bound::{Excluded, Unbounded},
    time::{Instant, SystemTime, UNIX_EPOCH},
    u128,
};

use anyhow::{Ok, Result};

use crate::resp::RespValue;

pub type ValueWithExpiry = (Value, Option<Instant>);

#[derive(Debug, Clone)]
pub enum Value {
    Text(String),
    Integer(isize),
    List(VecDeque<String>),
    Stream(Stream),
}
#[derive(Debug, Clone)]
pub struct Stream {
    pub entries: BTreeMap<StreamId, Vec<(String, String)>>,
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    pub ms: u128,
    pub seq: u64,
}

impl StreamId {
    pub fn parse(id: &str) -> Result<Self> {
        let parts: Vec<&str> = id.split('-').collect();

        if parts.len() != 2 {
            return Err(anyhow::anyhow!("ERR Invalid stream ID format"));
        }

        let ms = parts[0]
            .parse::<u128>()
            .map_err(|_| anyhow::anyhow!("ERR Invalid stream ID"))?;

        let seq = parts[1]
            .parse::<u64>()
            .map_err(|_| anyhow::anyhow!("ERR Invalid stream ID"))?;

        if ms == 0 && seq == 0 {
            return Err(anyhow::anyhow!(
                "ERR The ID specified in XADD must be greater than 0-0"
            ));
        }

        Ok(StreamId { ms, seq })
    }

    pub fn parse_with_optional_seq(id: &str, default_seq: u64) -> Result<Self> {
        let parts: Vec<&str> = id.split('-').collect();
        print!("id = {} parts = {:?}", id, parts);
        let ms = parts[0]
            .parse::<u128>()
            .map_err(|_| anyhow::anyhow!("ERR Invalid stream ID ms"))?;

        let seq = match parts.get(1) {
            Some(s) => s
                .parse::<u64>()
                .map_err(|_| anyhow::anyhow!("ERR Invalid stream ID seq"))?,
            None => {
                if ms == 0 && default_seq == 0 {
                    1
                } else {
                    default_seq
                }
            }
        };

        Ok(StreamId { ms, seq })
    }

    pub fn to_string(&self) -> String {
        format!("{}-{}", self.ms, self.seq)
    }

    pub fn to_resp(&self) -> RespValue {
        RespValue::BulkString(Some(self.to_string()))
    }
}

fn generate_id(last_id: Option<&StreamId>) -> StreamId {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();

    match last_id {
        Some(last) if last.ms == now => StreamId {
            ms: now,
            seq: last.seq + 1,
        },
        Some(last) if last.ms > now => StreamId {
            ms: last.ms,
            seq: last.seq + 1,
        },
        _ => StreamId { ms: now, seq: 0 },
    }
}

fn validate_steam_id(new_id: &StreamId, last_id: Option<&StreamId>) -> Result<()> {
    if let Some(last) = last_id {
        if new_id <= last {
            return Err(anyhow::anyhow!(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            ));
        }
    }
    Ok(())
}
impl Stream {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn xadd(&mut self, id: String, entries: Vec<(String, String)>) -> Result<StreamId> {
        let last = self.entries.keys().last().cloned();

        let key = if id == "*" {
            generate_id(last.as_ref())
        } else if id.ends_with("-*") {
            let parts: Vec<&str> = id.split('-').collect();

            if parts.len() != 2 {
                return Err(anyhow::anyhow!("ERR Invalid stream ID format"));
            }

            let ms = parts[0]
                .parse::<u128>()
                .map_err(|_| anyhow::anyhow!("ERR Invalid stream ID"))?;

            let last = self
                .entries
                .range(StreamId { ms, seq: 0 }..=StreamId { ms, seq: u64::MAX })
                .last()
                .map(|(id, _)| id.seq);

            let seq = match last {
                Some(n) => n + 1,
                None => {
                    if ms == 0 {
                        1
                    } else {
                        0
                    }
                }
            };

            StreamId { ms, seq }
        } else {
            let parsed = StreamId::parse(&id)?;
            validate_steam_id(&parsed, last.as_ref())?;
            parsed
        };

        self.entries.insert(key.clone(), entries);
        Ok(key)
    }

    pub fn xrange(&self, start: &String, end: &String) -> Result<RespValue> {
        let start_id = if start == "-" {
            StreamId { ms: 0, seq: 0 }
        } else {
            StreamId::parse_with_optional_seq(start, 0)?
        };
        let end_id = if end == "+" {
            StreamId {
                ms: u128::MAX,
                seq: u64::MAX,
            }
        } else {
            StreamId::parse_with_optional_seq(end, u64::MAX)?
        };

        let entries: Vec<RespValue> = self
            .entries
            .range(start_id..=end_id)
            .map(|(id, values)| {
                RespValue::Array(Some(VecDeque::from(vec![
                    RespValue::BulkString(Some(id.to_string())),
                    RespValue::Array(Some(VecDeque::from(
                        values
                            .iter()
                            .flat_map(|(a, b)| {
                                vec![
                                    RespValue::BulkString(Some(a.to_string())),
                                    RespValue::BulkString(Some(b.to_string())),
                                ]
                            })
                            .collect::<Vec<RespValue>>(),
                    ))),
                ])))
            })
            .collect();

        Ok(RespValue::Array(Some(VecDeque::from(entries))))
    }

    pub fn xread(&self, start: &String) -> Result<RespValue> {
        let start_id = if start == "-" {
            StreamId { ms: 0, seq: 0 }
        } else {
            StreamId::parse_with_optional_seq(start, 0)?
        };

        let mut result = VecDeque::new();

        for (id, values) in self.entries.range((Excluded(start_id), Unbounded)) {
            let mut flat = VecDeque::new();

            for (field, value) in values {
                flat.push_back(RespValue::BulkString(Some(field.clone())));
                flat.push_back(RespValue::BulkString(Some(value.clone())));
            }

            result.push_back(RespValue::Array(Some(VecDeque::from(vec![
                RespValue::BulkString(Some(id.to_string())),
                RespValue::Array(Some(flat)),
            ]))));
        }

        if result.is_empty() {
            Ok(RespValue::Array(None))
        } else {
            Ok(RespValue::Array(Some(result)))
        }
    }
}

impl Value {
    // string, list, set, zset, hash, stream, vectorset and none
    pub fn get_resp_type(&self) -> RespValue {
        match self {
            Self::Text(_) => RespValue::SimpleString("string".to_string()),
            Self::List(_) => RespValue::SimpleString("list".to_string()),
            Self::Stream(_) => RespValue::SimpleString("stream".to_string()),
            Self::Integer(_) => RespValue::SimpleString("integer".to_string()),
            // _ => panic!("no implementation found"),
        }
    }
    pub fn to_string(&self) -> String {
        match self {
            Self::Text(s) => s.clone(),
            Self::Integer(s) => s.to_string(),
            _ => "".to_string(),
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Text(s) => s.len(),
            Self::List(v) => v.len(),
            Self::Stream(v) => v.entries.len(),
            Self::Integer(v) => v.clone() as usize,
        }
    }

    pub fn to_int(&self) -> Result<isize> {
        match self {
            Self::Integer(n) => Ok(*n),
            Self::Text(s) => s
                .parse::<isize>()
                .map_err(|_| anyhow::anyhow!("ERR value is not an integer or out of range")),
            _ => Err(anyhow::anyhow!(
                "ERR value is not an integer or out of range"
            )),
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
            Self::Integer(n) => RespValue::Integer(n.clone()),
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
