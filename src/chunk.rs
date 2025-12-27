//! RTMP Chunk 解析
//!
//! RTMP 消息通过 Chunk 传输，Chunk 格式:
//! +-------------+----------------+-------------------+
//! | Basic Header| Message Header | Extended Timestamp|  Chunk Data
//! +-------------+----------------+-------------------+
//!   (1-3 bytes)   (0,3,7,11 bytes)    (0 or 4 bytes)

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::HashMap;

use crate::error::{Result, RtmpError};

/// 默认 chunk size
pub const DEFAULT_CHUNK_SIZE: u32 = 128;

/// Chunk 类型 (fmt)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkType {
    /// Type 0: 完整的 11 字节 message header
    Type0 = 0,
    /// Type 1: 7 字节，省略 stream id
    Type1 = 1,
    /// Type 2: 3 字节，只有 timestamp delta
    Type2 = 2,
    /// Type 3: 0 字节，复用上一个 chunk 的 header
    Type3 = 3,
}

impl TryFrom<u8> for ChunkType {
    type Error = RtmpError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(ChunkType::Type0),
            1 => Ok(ChunkType::Type1),
            2 => Ok(ChunkType::Type2),
            3 => Ok(ChunkType::Type3),
            _ => Err(RtmpError::InvalidChunk(format!(
                "Invalid chunk type: {}",
                value
            ))),
        }
    }
}

/// RTMP 消息类型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    /// Set Chunk Size (1)
    SetChunkSize = 1,
    /// Abort Message (2)
    Abort = 2,
    /// Acknowledgement (3)
    Acknowledgement = 3,
    /// User Control Message (4)
    UserControl = 4,
    /// Window Acknowledgement Size (5)
    WindowAckSize = 5,
    /// Set Peer Bandwidth (6)
    SetPeerBandwidth = 6,
    /// Audio Message (8)
    Audio = 8,
    /// Video Message (9)
    Video = 9,
    /// AMF3 Command (17)
    Amf3Command = 17,
    /// AMF0 Command (20)
    Amf0Command = 20,
    /// AMF3 Data (15)
    Amf3Data = 15,
    /// AMF0 Data (18)
    Amf0Data = 18,
}

impl TryFrom<u8> for MessageType {
    type Error = RtmpError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            1 => Ok(MessageType::SetChunkSize),
            2 => Ok(MessageType::Abort),
            3 => Ok(MessageType::Acknowledgement),
            4 => Ok(MessageType::UserControl),
            5 => Ok(MessageType::WindowAckSize),
            6 => Ok(MessageType::SetPeerBandwidth),
            8 => Ok(MessageType::Audio),
            9 => Ok(MessageType::Video),
            15 => Ok(MessageType::Amf3Data),
            17 => Ok(MessageType::Amf3Command),
            18 => Ok(MessageType::Amf0Data),
            20 => Ok(MessageType::Amf0Command),
            _ => Err(RtmpError::InvalidMessage(format!(
                "Unknown message type: {}",
                value
            ))),
        }
    }
}

/// Chunk 基本头
#[derive(Debug, Clone, Copy)]
pub struct ChunkBasicHeader {
    pub fmt: ChunkType,
    pub cs_id: u32, // Chunk Stream ID
}

/// Chunk 消息头
#[derive(Debug, Clone, Copy, Default)]
pub struct ChunkMessageHeader {
    pub timestamp: u32,
    pub message_length: u32,
    pub message_type_id: u8,
    pub message_stream_id: u32,
}

/// 完整的 RTMP 消息
#[derive(Debug, Clone)]
pub struct RtmpMessage {
    pub header: ChunkMessageHeader,
    pub cs_id: u32,
    pub payload: Bytes,
}

impl RtmpMessage {
    pub fn message_type(&self) -> Result<MessageType> {
        MessageType::try_from(self.header.message_type_id)
    }
}

/// 用于追踪每个 chunk stream 的状态
#[derive(Debug, Clone, Default)]
struct ChunkStreamState {
    header: ChunkMessageHeader,
    data: BytesMut,
    bytes_remaining: u32,
}

/// Chunk 解析器
pub struct ChunkDecoder {
    chunk_size: u32,
    /// 每个 chunk stream 的状态
    streams: HashMap<u32, ChunkStreamState>,
}

impl ChunkDecoder {
    pub fn new() -> Self {
        Self {
            chunk_size: DEFAULT_CHUNK_SIZE,
            streams: HashMap::new(),
        }
    }

    pub fn set_chunk_size(&mut self, size: u32) {
        self.chunk_size = size;
        tracing::debug!("Chunk size set to {}", size);
    }

    /// 解析 basic header，返回 (header, consumed bytes)
    fn parse_basic_header(&self, data: &[u8]) -> Result<(ChunkBasicHeader, usize)> {
        if data.is_empty() {
            return Err(RtmpError::InvalidChunk("Empty data".into()));
        }

        let first_byte = data[0];
        let fmt = ChunkType::try_from((first_byte >> 6) & 0x03)?;
        let cs_id_byte = first_byte & 0x3f;

        let (cs_id, header_len) = match cs_id_byte {
            0 => {
                // 2 byte form
                if data.len() < 2 {
                    return Err(RtmpError::InvalidChunk("Incomplete basic header".into()));
                }
                (data[1] as u32 + 64, 2)
            }
            1 => {
                // 3 byte form
                if data.len() < 3 {
                    return Err(RtmpError::InvalidChunk("Incomplete basic header".into()));
                }
                (data[2] as u32 * 256 + data[1] as u32 + 64, 3)
            }
            _ => (cs_id_byte as u32, 1),
        };

        Ok((ChunkBasicHeader { fmt, cs_id }, header_len))
    }

    /// 解析一个 chunk，返回完整消息（如果组装完成）
    pub fn decode(&mut self, data: &mut BytesMut) -> Result<Option<RtmpMessage>> {
        if data.len() < 1 {
            return Ok(None);
        }

        // 1. 解析 basic header
        let (basic_header, basic_len) = self.parse_basic_header(data)?;
        
        // 确保有足够的数据解析 message header
        let msg_header_len = match basic_header.fmt {
            ChunkType::Type0 => 11,
            ChunkType::Type1 => 7,
            ChunkType::Type2 => 3,
            ChunkType::Type3 => 0,
        };

        if data.len() < basic_len + msg_header_len {
            return Ok(None);
        }

        // 2. 获取或创建 stream state
        let prev_header = self
            .streams
            .get(&basic_header.cs_id)
            .map(|s| s.header)
            .unwrap_or_default();

        // 3. 解析 message header
        let header_data = &data[basic_len..];
        let (mut msg_header, mut total_header_len) = match basic_header.fmt {
            ChunkType::Type0 => {
                let timestamp = u32::from_be_bytes([0, header_data[0], header_data[1], header_data[2]]);
                let message_length = u32::from_be_bytes([0, header_data[3], header_data[4], header_data[5]]);
                let message_type_id = header_data[6];
                let message_stream_id = u32::from_le_bytes([
                    header_data[7],
                    header_data[8],
                    header_data[9],
                    header_data[10],
                ]);
                (
                    ChunkMessageHeader {
                        timestamp,
                        message_length,
                        message_type_id,
                        message_stream_id,
                    },
                    basic_len + 11,
                )
            }
            ChunkType::Type1 => {
                let timestamp_delta = u32::from_be_bytes([0, header_data[0], header_data[1], header_data[2]]);
                let message_length = u32::from_be_bytes([0, header_data[3], header_data[4], header_data[5]]);
                let message_type_id = header_data[6];
                (
                    ChunkMessageHeader {
                        timestamp: prev_header.timestamp.wrapping_add(timestamp_delta),
                        message_length,
                        message_type_id,
                        message_stream_id: prev_header.message_stream_id,
                    },
                    basic_len + 7,
                )
            }
            ChunkType::Type2 => {
                let timestamp_delta = u32::from_be_bytes([0, header_data[0], header_data[1], header_data[2]]);
                (
                    ChunkMessageHeader {
                        timestamp: prev_header.timestamp.wrapping_add(timestamp_delta),
                        message_length: prev_header.message_length,
                        message_type_id: prev_header.message_type_id,
                        message_stream_id: prev_header.message_stream_id,
                    },
                    basic_len + 3,
                )
            }
            ChunkType::Type3 => (prev_header, basic_len),
        };

        // 4. 处理 extended timestamp
        let has_extended_ts = msg_header.timestamp == 0xFFFFFF;
        if has_extended_ts {
            if data.len() < total_header_len + 4 {
                return Ok(None);
            }
            msg_header.timestamp = u32::from_be_bytes([
                data[total_header_len],
                data[total_header_len + 1],
                data[total_header_len + 2],
                data[total_header_len + 3],
            ]);
            total_header_len += 4;
        }

        // 5. 计算需要读取的 chunk data 大小
        let state = self.streams.entry(basic_header.cs_id).or_default();
        
        // 如果是新消息（Type0/Type1 或之前的消息已完成）
        if basic_header.fmt == ChunkType::Type0 
            || basic_header.fmt == ChunkType::Type1 
            || state.bytes_remaining == 0 
        {
            state.header = msg_header;
            state.bytes_remaining = msg_header.message_length;
            state.data.clear();
        }

        let chunk_data_size = std::cmp::min(state.bytes_remaining, self.chunk_size) as usize;

        // 检查是否有足够的数据
        if data.len() < total_header_len + chunk_data_size {
            return Ok(None);
        }

        // 6. 读取 chunk data
        data.advance(total_header_len);
        state.data.extend_from_slice(&data[..chunk_data_size]);
        data.advance(chunk_data_size);
        state.bytes_remaining -= chunk_data_size as u32;

        // 7. 检查消息是否完整
        if state.bytes_remaining == 0 {
            let payload = state.data.split().freeze();
            let header = state.header;
            return Ok(Some(RtmpMessage {
                header,
                cs_id: basic_header.cs_id,
                payload,
            }));
        }

        Ok(None)
    }
}

impl Default for ChunkDecoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Chunk 编码器
pub struct ChunkEncoder {
    chunk_size: u32,
    /// 记录每个 cs_id 上次发送的 header
    prev_headers: HashMap<u32, ChunkMessageHeader>,
}

impl ChunkEncoder {
    pub fn new() -> Self {
        Self {
            chunk_size: DEFAULT_CHUNK_SIZE,
            prev_headers: HashMap::new(),
        }
    }

    pub fn set_chunk_size(&mut self, size: u32) {
        self.chunk_size = size;
    }

    /// 编码一条 RTMP 消息为 chunks
    pub fn encode(&mut self, cs_id: u32, header: &ChunkMessageHeader, payload: &[u8]) -> BytesMut {
        let mut output = BytesMut::with_capacity(payload.len() + 64);
        
        let prev = self.prev_headers.get(&cs_id);
        let mut first_chunk = true;
        let mut offset = 0;

        while offset < payload.len() {
            let chunk_data_size = std::cmp::min(self.chunk_size as usize, payload.len() - offset);
            
            if first_chunk {
                // 第一个 chunk 使用 Type 0
                self.encode_basic_header(&mut output, ChunkType::Type0, cs_id);
                self.encode_message_header(&mut output, ChunkType::Type0, header, prev);
                first_chunk = false;
            } else {
                // 后续 chunks 使用 Type 3
                self.encode_basic_header(&mut output, ChunkType::Type3, cs_id);
            }
            
            output.extend_from_slice(&payload[offset..offset + chunk_data_size]);
            offset += chunk_data_size;
        }

        // 特殊情况：空 payload
        if payload.is_empty() {
            self.encode_basic_header(&mut output, ChunkType::Type0, cs_id);
            self.encode_message_header(&mut output, ChunkType::Type0, header, prev);
        }

        self.prev_headers.insert(cs_id, *header);
        output
    }

    fn encode_basic_header(&self, output: &mut BytesMut, fmt: ChunkType, cs_id: u32) {
        let fmt_bits = (fmt as u8) << 6;
        
        if cs_id < 64 {
            output.put_u8(fmt_bits | cs_id as u8);
        } else if cs_id < 320 {
            output.put_u8(fmt_bits);
            output.put_u8((cs_id - 64) as u8);
        } else {
            output.put_u8(fmt_bits | 1);
            let adjusted = cs_id - 64;
            output.put_u8((adjusted & 0xFF) as u8);
            output.put_u8((adjusted >> 8) as u8);
        }
    }

    fn encode_message_header(
        &self,
        output: &mut BytesMut,
        fmt: ChunkType,
        header: &ChunkMessageHeader,
        _prev: Option<&ChunkMessageHeader>,
    ) {
        let (timestamp, use_extended) = if header.timestamp >= 0xFFFFFF {
            (0xFFFFFFu32, true)
        } else {
            (header.timestamp, false)
        };

        match fmt {
            ChunkType::Type0 => {
                // timestamp (3 bytes)
                output.put_u8((timestamp >> 16) as u8);
                output.put_u8((timestamp >> 8) as u8);
                output.put_u8(timestamp as u8);
                // message length (3 bytes)
                output.put_u8((header.message_length >> 16) as u8);
                output.put_u8((header.message_length >> 8) as u8);
                output.put_u8(header.message_length as u8);
                // message type id (1 byte)
                output.put_u8(header.message_type_id);
                // message stream id (4 bytes, little endian)
                output.put_u32_le(header.message_stream_id);
            }
            ChunkType::Type1 => {
                output.put_u8((timestamp >> 16) as u8);
                output.put_u8((timestamp >> 8) as u8);
                output.put_u8(timestamp as u8);
                output.put_u8((header.message_length >> 16) as u8);
                output.put_u8((header.message_length >> 8) as u8);
                output.put_u8(header.message_length as u8);
                output.put_u8(header.message_type_id);
            }
            ChunkType::Type2 => {
                output.put_u8((timestamp >> 16) as u8);
                output.put_u8((timestamp >> 8) as u8);
                output.put_u8(timestamp as u8);
            }
            ChunkType::Type3 => {}
        }

        // Extended timestamp
        if use_extended {
            output.put_u32(header.timestamp);
        }
    }
}

impl Default for ChunkEncoder {
    fn default() -> Self {
        Self::new()
    }
}
