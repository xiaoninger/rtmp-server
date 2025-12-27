//! AMF0 编解码实现
//! AMF (Action Message Format) 是 RTMP 用于序列化数据的格式

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::HashMap;

use crate::error::{Result, RtmpError};

/// AMF0 数据类型标记
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Amf0Marker {
    Number = 0x00,
    Boolean = 0x01,
    String = 0x02,
    Object = 0x03,
    Null = 0x05,
    Undefined = 0x06,
    EcmaArray = 0x08,
    ObjectEnd = 0x09,
    StrictArray = 0x0a,
    LongString = 0x0c,
}

impl TryFrom<u8> for Amf0Marker {
    type Error = RtmpError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0x00 => Ok(Amf0Marker::Number),
            0x01 => Ok(Amf0Marker::Boolean),
            0x02 => Ok(Amf0Marker::String),
            0x03 => Ok(Amf0Marker::Object),
            0x05 => Ok(Amf0Marker::Null),
            0x06 => Ok(Amf0Marker::Undefined),
            0x08 => Ok(Amf0Marker::EcmaArray),
            0x09 => Ok(Amf0Marker::ObjectEnd),
            0x0a => Ok(Amf0Marker::StrictArray),
            0x0c => Ok(Amf0Marker::LongString),
            _ => Err(RtmpError::AmfError(format!("Unknown AMF0 marker: {:#x}", value))),
        }
    }
}

/// AMF0 值
#[derive(Debug, Clone, PartialEq)]
pub enum Amf0Value {
    Number(f64),
    Boolean(bool),
    String(String),
    Object(HashMap<String, Amf0Value>),
    Null,
    Undefined,
    EcmaArray(HashMap<String, Amf0Value>),
    StrictArray(Vec<Amf0Value>),
}

impl Amf0Value {
    /// 尝试获取字符串值
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Amf0Value::String(s) => Some(s),
            _ => None,
        }
    }

    /// 尝试获取数字值
    pub fn as_number(&self) -> Option<f64> {
        match self {
            Amf0Value::Number(n) => Some(*n),
            _ => None,
        }
    }

    /// 尝试获取对象
    pub fn as_object(&self) -> Option<&HashMap<String, Amf0Value>> {
        match self {
            Amf0Value::Object(obj) | Amf0Value::EcmaArray(obj) => Some(obj),
            _ => None,
        }
    }
}

/// AMF0 解码器
pub struct Amf0Decoder<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Amf0Decoder<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    fn read_u8(&mut self) -> Result<u8> {
        if self.remaining() < 1 {
            return Err(RtmpError::AmfError("Unexpected end of data".into()));
        }
        let val = self.data[self.pos];
        self.pos += 1;
        Ok(val)
    }

    fn read_u16(&mut self) -> Result<u16> {
        if self.remaining() < 2 {
            return Err(RtmpError::AmfError("Unexpected end of data".into()));
        }
        let val = u16::from_be_bytes([self.data[self.pos], self.data[self.pos + 1]]);
        self.pos += 2;
        Ok(val)
    }

    fn read_u32(&mut self) -> Result<u32> {
        if self.remaining() < 4 {
            return Err(RtmpError::AmfError("Unexpected end of data".into()));
        }
        let val = u32::from_be_bytes([
            self.data[self.pos],
            self.data[self.pos + 1],
            self.data[self.pos + 2],
            self.data[self.pos + 3],
        ]);
        self.pos += 4;
        Ok(val)
    }

    fn read_f64(&mut self) -> Result<f64> {
        if self.remaining() < 8 {
            return Err(RtmpError::AmfError("Unexpected end of data".into()));
        }
        let bytes: [u8; 8] = self.data[self.pos..self.pos + 8].try_into().unwrap();
        self.pos += 8;
        Ok(f64::from_be_bytes(bytes))
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
        if self.remaining() < len {
            return Err(RtmpError::AmfError("Unexpected end of data".into()));
        }
        let bytes = &self.data[self.pos..self.pos + len];
        self.pos += len;
        Ok(bytes)
    }

    fn read_string_inner(&mut self, len: usize) -> Result<String> {
        let bytes = self.read_bytes(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|e| RtmpError::AmfError(format!("Invalid UTF-8: {}", e)))
    }

    pub fn decode(&mut self) -> Result<Amf0Value> {
        let marker = Amf0Marker::try_from(self.read_u8()?)?;
        self.decode_value(marker)
    }

    fn decode_value(&mut self, marker: Amf0Marker) -> Result<Amf0Value> {
        match marker {
            Amf0Marker::Number => {
                let val = self.read_f64()?;
                Ok(Amf0Value::Number(val))
            }
            Amf0Marker::Boolean => {
                let val = self.read_u8()? != 0;
                Ok(Amf0Value::Boolean(val))
            }
            Amf0Marker::String => {
                let len = self.read_u16()? as usize;
                let s = self.read_string_inner(len)?;
                Ok(Amf0Value::String(s))
            }
            Amf0Marker::LongString => {
                let len = self.read_u32()? as usize;
                let s = self.read_string_inner(len)?;
                Ok(Amf0Value::String(s))
            }
            Amf0Marker::Object => {
                let obj = self.decode_object()?;
                Ok(Amf0Value::Object(obj))
            }
            Amf0Marker::Null => Ok(Amf0Value::Null),
            Amf0Marker::Undefined => Ok(Amf0Value::Undefined),
            Amf0Marker::EcmaArray => {
                let _count = self.read_u32()?;
                let obj = self.decode_object()?;
                Ok(Amf0Value::EcmaArray(obj))
            }
            Amf0Marker::StrictArray => {
                let count = self.read_u32()? as usize;
                let mut arr = Vec::with_capacity(count);
                for _ in 0..count {
                    arr.push(self.decode()?);
                }
                Ok(Amf0Value::StrictArray(arr))
            }
            Amf0Marker::ObjectEnd => Err(RtmpError::AmfError("Unexpected object end".into())),
        }
    }

    fn decode_object(&mut self) -> Result<HashMap<String, Amf0Value>> {
        let mut obj = HashMap::new();
        loop {
            let key_len = self.read_u16()? as usize;
            if key_len == 0 {
                let end_marker = self.read_u8()?;
                if end_marker == Amf0Marker::ObjectEnd as u8 {
                    break;
                }
                return Err(RtmpError::AmfError("Expected object end marker".into()));
            }
            let key = self.read_string_inner(key_len)?;
            let value = self.decode()?;
            obj.insert(key, value);
        }
        Ok(obj)
    }

    /// 解码所有值
    pub fn decode_all(&mut self) -> Result<Vec<Amf0Value>> {
        let mut values = Vec::new();
        while self.remaining() > 0 {
            values.push(self.decode()?);
        }
        Ok(values)
    }
}

/// AMF0 编码器
pub struct Amf0Encoder {
    buf: BytesMut,
}

impl Amf0Encoder {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(256),
        }
    }

    pub fn encode_number(&mut self, val: f64) {
        self.buf.put_u8(Amf0Marker::Number as u8);
        self.buf.put_f64(val);
    }

    pub fn encode_boolean(&mut self, val: bool) {
        self.buf.put_u8(Amf0Marker::Boolean as u8);
        self.buf.put_u8(if val { 1 } else { 0 });
    }

    pub fn encode_string(&mut self, val: &str) {
        let bytes = val.as_bytes();
        if bytes.len() <= u16::MAX as usize {
            self.buf.put_u8(Amf0Marker::String as u8);
            self.buf.put_u16(bytes.len() as u16);
        } else {
            self.buf.put_u8(Amf0Marker::LongString as u8);
            self.buf.put_u32(bytes.len() as u32);
        }
        self.buf.put_slice(bytes);
    }

    pub fn encode_null(&mut self) {
        self.buf.put_u8(Amf0Marker::Null as u8);
    }

    pub fn encode_object(&mut self, obj: &HashMap<String, Amf0Value>) {
        self.buf.put_u8(Amf0Marker::Object as u8);
        for (key, value) in obj {
            self.buf.put_u16(key.len() as u16);
            self.buf.put_slice(key.as_bytes());
            self.encode_value(value);
        }
        self.buf.put_u16(0);
        self.buf.put_u8(Amf0Marker::ObjectEnd as u8);
    }

    pub fn encode_value(&mut self, value: &Amf0Value) {
        match value {
            Amf0Value::Number(n) => self.encode_number(*n),
            Amf0Value::Boolean(b) => self.encode_boolean(*b),
            Amf0Value::String(s) => self.encode_string(s),
            Amf0Value::Object(obj) => self.encode_object(obj),
            Amf0Value::Null => self.encode_null(),
            Amf0Value::Undefined => self.buf.put_u8(Amf0Marker::Undefined as u8),
            Amf0Value::EcmaArray(arr) => {
                self.buf.put_u8(Amf0Marker::EcmaArray as u8);
                self.buf.put_u32(arr.len() as u32);
                for (key, value) in arr {
                    self.buf.put_u16(key.len() as u16);
                    self.buf.put_slice(key.as_bytes());
                    self.encode_value(value);
                }
                self.buf.put_u16(0);
                self.buf.put_u8(Amf0Marker::ObjectEnd as u8);
            }
            Amf0Value::StrictArray(arr) => {
                self.buf.put_u8(Amf0Marker::StrictArray as u8);
                self.buf.put_u32(arr.len() as u32);
                for value in arr {
                    self.encode_value(value);
                }
            }
        }
    }

    pub fn into_bytes(self) -> Bytes {
        self.buf.freeze()
    }
}

impl Default for Amf0Encoder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_number() {
        let mut encoder = Amf0Encoder::new();
        encoder.encode_number(42.5);
        let bytes = encoder.into_bytes();

        let mut decoder = Amf0Decoder::new(&bytes);
        let value = decoder.decode().unwrap();
        assert_eq!(value, Amf0Value::Number(42.5));
    }

    #[test]
    fn test_encode_decode_string() {
        let mut encoder = Amf0Encoder::new();
        encoder.encode_string("hello");
        let bytes = encoder.into_bytes();

        let mut decoder = Amf0Decoder::new(&bytes);
        let value = decoder.decode().unwrap();
        assert_eq!(value, Amf0Value::String("hello".into()));
    }
}
