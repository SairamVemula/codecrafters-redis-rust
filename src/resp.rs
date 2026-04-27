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

    pub fn len(&self) -> usize {
        self.into_bytes().len()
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
                match parse_message(&self.buffer) {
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

    pub async fn read_rdb(&mut self) -> Result<Vec<u8>> {
        //  Read "$<len>\r\n"
        let (rdb_len_bytes, next_pointer) = read_until_crlf(&self.buffer)?;
        let rdb_len = String::from_utf8(rdb_len_bytes[1..].to_vec())?.parse::<usize>()?;

        while self.buffer.len() < next_pointer + rdb_len {
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return Err(anyhow::anyhow!("Connection closed during RDB transfer"));
            }
        }
        // Extract RDB payload
        println!("after while loop");
        let rdb_data = self.buffer[next_pointer..next_pointer + rdb_len].to_vec();

        //Advance buffer (IMPORTANT)
        self.buffer.advance(next_pointer + rdb_len);

        Ok(rdb_data)
    }
}

fn parse_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    match buf[0] as char {
        '+' => parse_simple_message(buf),
        '$' => parse_bulk_message(buf),
        '*' => parse_array_message(buf),
        ':' => parse_int_message(buf),
        '-' => parse_error_message(buf),
        _ => Err(anyhow::anyhow!("Not a known value type {:?}", buf)),
    }
}

fn parse_simple_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let (line, len) = read_until_crlf(&buf[1..])?;
    Ok((
        RespValue::SimpleString(String::from_utf8(line.to_vec())?),
        len + 1,
    ))
}

fn parse_error_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let (line, len) = read_until_crlf(&buf[1..])?;
    Ok((RespValue::Error(String::from_utf8(line.to_vec())?), len + 1))
}

fn parse_int_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let (line, len) = read_until_crlf(&buf[1..])?;
    let num = String::from_utf8(line.to_vec())?.parse::<isize>()?;
    Ok((RespValue::Integer(num), len + 1))
}

fn parse_bulk_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let (len_bytes, next_pointer) = read_until_crlf(&buf[1..])?;
    let word_length = String::from_utf8(len_bytes.to_vec())?.parse::<isize>()?;

    if word_length == -1 {
        return Ok((RespValue::BulkString(None), next_pointer + 1));
    }

    let start = 1 + next_pointer;
    let end = start + word_length as usize;

    if buf.len() < end + 2 {
        return Err(anyhow::anyhow!("incomplete"));
    }

    let data = buf[start..end].to_vec();

    Ok((
        RespValue::BulkString(Some(String::from_utf8(data).unwrap())),
        end + 2,
    ))
}

fn parse_array_message(buf: &BytesMut) -> Result<(RespValue, usize)> {
    let (len_bytes, next_pointer) = read_until_crlf(&buf[1..])?;
    let count = String::from_utf8(len_bytes.to_vec())?.parse::<usize>()?;

    let mut items = VecDeque::new();
    let mut offset = 1 + next_pointer;

    for _ in 0..count {
        let (val, used) = parse_message(&buf[offset..].into())?;
        items.push_back(val);
        offset += used;
    }

    Ok((RespValue::Array(Some(items)), offset))
}

fn read_until_crlf(buf: &[u8]) -> Result<(&[u8], usize)> {
    for i in 0..buf.len() - 1 {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Ok((&buf[..i], i + 2));
        }
    }
    Err(anyhow::anyhow!("no CRLF found"))
}
