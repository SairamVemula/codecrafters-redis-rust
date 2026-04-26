use std::collections::VecDeque;

use anyhow::Result;
use bytes::Buf;
use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[derive(Clone, Debug, PartialEq)]
pub enum RespValue {
    SimpleString(String),
    BulkString(Option<String>),
    Array(Option<VecDeque<RespValue>>),
    Integer(isize),
    Error(String),
}

impl RespValue {
    pub fn new_simple_string<S: Into<String>>(value: S) -> Self {
        Self::SimpleString(value.into())
    }

    pub fn new_bulk_string<S: Into<String>>(value: S) -> Self {
        Self::BulkString(Some(value.into()))
    }

    pub fn new_null_bulk_string() -> Self {
        Self::BulkString(None)
    }

    pub fn new_array<T>(values: Vec<T>) -> Self
    where
        T: Into<String>,
    {
        Self::Array(Some(
            values.into_iter().map(RespValue::new_bulk_string).collect(),
        ))
    }

    pub fn new_null_array() -> Self {
        Self::Array(None)
    }

    pub fn new_integer(value: isize) -> Self {
        Self::Integer(value)
    }

    pub fn new_error<S: Into<String>>(value: S) -> Self {
        Self::Error(value.into())
    }

    pub fn serialize(&self) -> String {
        match self {
            Self::SimpleString(s) => format!("+{}\r\n", s),
            Self::BulkString(Some(s)) => format!("${}\r\n{}\r\n", s.len(), s),
            Self::BulkString(None) => "$-1\r\n".to_string(),
            Self::Integer(num) => format!(":{}\r\n", num),
            Self::Error(s) => format!("-{}\r\n", s),
            Self::Array(Some(arr)) => {
                let body = arr.iter().map(|v| v.serialize()).collect::<String>();
                format!("*{}\r\n{}", arr.len(), body)
            }
            Self::Array(None) => "*-1\r\n".to_string(),
        }
    }

    pub fn to_string(&self) -> String {
        match self {
            Self::SimpleString(s) => s.clone(),
            Self::BulkString(Some(s)) => s.clone(),
            Self::Integer(num) => num.to_string(),
            Self::Array(Some(arr)) => arr
                .iter()
                .map(|a| a.to_string())
                .collect::<Vec<_>>()
                .join("\n"),
            Self::Error(s) => s.clone(),
            Self::Array(None) => String::new(),
            _ => panic!("to_string not implemented"),
        }
    }
}

pub struct RespHandler {
    stream: TcpStream,
    buffer: BytesMut,
}

impl RespHandler {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buffer: BytesMut::with_capacity(1024),
        }
    }

    pub async fn unserialize(&mut self) -> Result<Option<RespValue>> {
        loop {
            if let Ok((val, consumed)) = parse_message(&self.buffer) {
                self.buffer.advance(consumed);
                return Ok(Some(val));
            }

            let mut tmp = [0u8; 1024];
            let n = self.stream.read(&mut tmp).await?;

            if n == 0 {
                return Ok(None);
            }

            self.buffer.extend_from_slice(&tmp[..n]);
        }
    }

    pub async fn write_all(&mut self, value: RespValue) -> Result<()> {
        let serialized = value.serialize();
        self.stream.write_all(serialized.as_bytes()).await?;
        Ok(())
    }
}
fn parse_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    if buf.is_empty() {
        return Err(anyhow::anyhow!("empty buffer"));
    }

    match buf[0] as char {
        '+' => parse_simple(buf),
        '-' => parse_error(buf),
        ':' => parse_integer(buf),
        '$' => parse_bulk(buf),
        '*' => parse_array(buf),
        _ => Err(anyhow::anyhow!("unknown type")),
    }
}

fn read_until_crlf(buf: &[u8]) -> Option<(&[u8], usize)> {
    for i in 0..buf.len().saturating_sub(1) {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Some((&buf[..i], i + 2));
        }
    }
    None
}

fn parse_simple(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let inner = &buf[1..];
    let (line, len) = read_until_crlf(inner).ok_or_else(|| anyhow::anyhow!("incomplete"))?;
    let s = String::from_utf8(line.to_vec())?;
    Ok((RespValue::SimpleString(s), len + 1))
}

fn parse_error(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let inner = &buf[1..];
    let (line, len) = read_until_crlf(inner).ok_or_else(|| anyhow::anyhow!("incomplete"))?;
    let s = String::from_utf8(line.to_vec())?;
    Ok((RespValue::Error(s), len + 1))
}

fn parse_integer(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let inner = &buf[1..];
    let (line, len) = read_until_crlf(inner).ok_or_else(|| anyhow::anyhow!("incomplete"))?;
    let num = String::from_utf8(line.to_vec())?.parse::<isize>()?;
    Ok((RespValue::Integer(num), len + 1))
}

fn parse_bulk(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let inner = &buf[1..];

    let (line, mut idx) = read_until_crlf(inner).ok_or_else(|| anyhow::anyhow!("incomplete"))?;
    let len = String::from_utf8(line.to_vec())?.parse::<isize>()?;

    idx += 1; // skip '$'

    if len == -1 {
        return Ok((RespValue::BulkString(None), idx));
    }

    let len = len as usize;
    let end = idx + len;

    if buf.len() < end + 2 {
        return Err(anyhow::anyhow!("incomplete"));
    }

    let data = String::from_utf8(buf[idx..end].to_vec())?;
    Ok((RespValue::BulkString(Some(data)), end + 2))
}


fn parse_array(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let inner = &buf[1..];

    let (line, mut idx) = read_until_crlf(inner).ok_or_else(|| anyhow::anyhow!("incomplete"))?;
    let count = String::from_utf8(line.to_vec())?.parse::<isize>()?;

    idx += 1; // skip '*'

    if count == -1 {
        return Ok((RespValue::Array(None), idx));
    }

    let count = count as usize;
    let mut arr = VecDeque::new();

    for _ in 0..count {
        let (val, used) = parse_message(&buf[idx..].into())?;
        arr.push_back(val);
        idx += used;
    }

    Ok((RespValue::Array(Some(arr)), idx))
}
