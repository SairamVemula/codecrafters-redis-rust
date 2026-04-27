use std::collections::VecDeque;

use anyhow::Result;
use bytes::{Buf, BytesMut};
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
    Multiple(Vec<u8>),
}

impl RespValue {
    pub fn new_simple_string<S: Into<String>>(value: S) -> Self {
        RespValue::SimpleString(value.into())
    }

    pub fn new_bulk_string<S: Into<String>>(value: S) -> Self {
        RespValue::BulkString(Some(value.into()))
    }

    pub fn new_null_bulk_string() -> Self {
        RespValue::BulkString(None)
    }

    pub fn new_array<T>(values: Vec<T>) -> Self
    where
        T: Into<String>,
    {
        RespValue::Array(Some(
            values
                .into_iter()
                .map(|v| RespValue::new_bulk_string(v))
                .collect(),
        ))
    }

    pub fn new_null_array() -> Self {
        RespValue::Array(None)
    }

    pub fn new_integer(value: isize) -> Self {
        RespValue::Integer(value)
    }

    pub fn new_error<S: Into<String>>(value: S) -> Self {
        RespValue::Error(value.into())
    }

    pub fn serialize(&self) -> String {
        match self {
            RespValue::SimpleString(s) => format!("+{}\r\n", s),
            RespValue::BulkString(Some(s)) => format!("${}\r\n{}\r\n", s.len(), s),
            RespValue::BulkString(None) => format!("$-1\r\n"),
            RespValue::Integer(num) => format!(":{}\r\n", num),
            RespValue::Error(s) => format!("-{}\r\n", s),
            RespValue::Array(Some(arr)) => format!(
                "*{}\r\n{}",
                arr.len(),
                arr.iter()
                    .map(|a| a.serialize())
                    .collect::<Vec<_>>()
                    .join("")
            ),
            RespValue::Array(None) => format!("*-1\r\n"),
            RespValue::Multiple(values) => values
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(""),
        }
    }

    pub fn into_bytes(&self) -> Vec<u8> {
        match self {
            RespValue::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),

            RespValue::BulkString(Some(s)) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),

            RespValue::BulkString(None) => b"$-1\r\n".to_vec(),

            RespValue::Integer(num) => format!(":{}\r\n", num).into_bytes(),

            RespValue::Error(s) => format!("-{}\r\n", s).into_bytes(),

            RespValue::Array(Some(arr)) => {
                let mut result = format!("*{}\r\n", arr.len()).into_bytes();
                for item in arr {
                    result.extend(item.into_bytes());
                }
                result
            }

            RespValue::Array(None) => b"*-1\r\n".to_vec(),

            RespValue::Multiple(values) => values.iter().map(|v| *v).collect::<Vec<_>>(), // .join("")
                                                                                          // .into_bytes(),
        }
    }

    // pub fn value(&self) -> Vec<String> {
    //     match self {
    //         RespValue::SimpleString(s) => vec![s.clone()],
    //         RespValue::BulkString(Some(s)) => vec![s.clone()],
    //         RespValue::Array(arr) => arr.iter().map(|a| a.value().first().unwrap().clone()).collect(),
    //         _ => vec![],
    //     }
    // }

    pub fn to_string(&self) -> String {
        match self {
            RespValue::SimpleString(s) => s.clone(),
            RespValue::BulkString(Some(s)) => s.clone(),
            RespValue::Integer(num) => num.to_string(),
            RespValue::Array(Some(arr)) => arr
                .iter()
                .map(|a| a.to_string())
                .collect::<Vec<_>>()
                .join("\n"),
            RespValue::Error(s) => s.clone(),
            RespValue::Array(None) => "".to_string(),
            _ => panic!("to_string not implemented"),
        }
    }

    // pub fn to_vec(&self) -> Result<Vec<String>> {
    //     match self {
    //         RespValue::Array(arr) => Ok(arr.iter().map(|a| a.to_string()).collect::<Vec<String>>()),
    //         _ => Err(anyhow::anyhow!("WRONGTYPE")),
    //     }
    // }

    // pub fn value(&self) -> Vec<String> {
    //     match self {
    //         RespValue::SimpleString(s) => vec![s.clone()],
    //         RespValue::BulkString(Some(s)) => vec![s.clone()],
    //         RespValue::Array(arr) => arr.iter().map(|a| a.value().first().unwrap().clone()).collect(),
    //         _ => vec![],
    //     }
    // }
}

pub struct RespHandler {
    stream: TcpStream,
    buffer: BytesMut,
}

impl RespHandler {
    pub fn new(stream: TcpStream) -> Self {
        RespHandler {
            stream,
            buffer: BytesMut::with_capacity(1024),
        }
    }

    pub fn into_inner(self) -> (TcpStream, BytesMut) {
        (self.stream, self.buffer)
    }

    pub async fn unserialize(&mut self) -> Result<Option<(RespValue, usize)>> {
        loop {
            if !self.buffer.is_empty() {
                match parse_message(self.buffer.clone()) {
                    Ok((v, len)) => {
                        self.buffer.advance(len);
                        return Ok(Some((v, len)));
                    }
                    Err(_) => {
                        // Not enough data or invalid format, continue to read
                    }
                }
            }

            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                if self.buffer.is_empty() {
                    return Ok(None);
                } else {
                    return Err(anyhow::anyhow!("Connection closed with partial message"));
                }
            }
        }
    }

    pub async fn write(&mut self, value: RespValue) -> Result<()> {
        self.stream.write(&value.into_bytes()).await?;
        Ok(())
    }
}

fn parse_message(buffer: BytesMut) -> Result<(RespValue, usize)> {
    match buffer[0] as char {
        '+' => parse_simple_message(buffer),
        '*' => parse_array_message(buffer),
        '$' => parse_bulk_message(buffer),
        _ => Err(anyhow::anyhow!("Not a known value type {:?}", buffer)),
    }
}

fn parse_simple_message(buffer: BytesMut) -> Result<(RespValue, usize)> {
    if let Some((word, len)) = read_until_crlf(&buffer[1..]) {
        let string = String::from_utf8(word.to_vec())?;
        return Ok((RespValue::SimpleString(string), len + 1));
    }
    Err(anyhow::anyhow!("Invalid string {:?}", buffer))
}

fn parse_bulk_message(buffer: BytesMut) -> Result<(RespValue, usize)> {
    let (len, next_pointer) = if let Some((word, len)) = read_until_crlf(&buffer[1..]) {
        let word_length = parse_int(word)?;
        (word_length, len + 1)
    } else {
        return Err(anyhow::anyhow!("Invalid string {:?}", buffer));
    };
    let end_of_bulk_string = next_pointer + len as usize;

    Ok((
        RespValue::BulkString(Some(String::from_utf8(
            buffer[next_pointer..end_of_bulk_string].to_vec(),
        )?)),
        end_of_bulk_string + 2,
    ))
}

fn parse_array_message(buffer: BytesMut) -> Result<(RespValue, usize)> {
    let (len, mut next_pointer) = if let Some((word, len)) = read_until_crlf(&buffer[1..]) {
        let word_length = parse_int(word)?;
        (word_length, len + 1)
    } else {
        return Err(anyhow::anyhow!("Invalid string {:?}", buffer));
    };
    let mut arr = VecDeque::new();

    for _ in 0..len {
        let (value, len) = parse_bulk_message(BytesMut::from(&buffer[next_pointer..]))?;
        arr.push_back(value);
        next_pointer += len
    }
    Ok((RespValue::Array(Some(arr)), next_pointer))
}

fn read_until_crlf(buffer: &[u8]) -> Option<(&[u8], usize)> {
    for i in 0..buffer.len() {
        if buffer[i] == b'\r' && buffer[i + 1] == b'\n' {
            return Some((&buffer[0..(i)], i + 2));
        }
    }
    None
}
fn parse_int(buffer: &[u8]) -> Result<u64> {
    Ok(String::from_utf8(buffer.to_vec())
        .unwrap()
        .parse::<u64>()
        .unwrap())
}
