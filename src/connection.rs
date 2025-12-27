//! RTMP 连接处理
//!
//! 处理单个 RTMP 连接的生命周期

use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

use crate::amf::{Amf0Decoder, Amf0Encoder, Amf0Value};
use crate::chunk::{ChunkDecoder, ChunkEncoder, ChunkMessageHeader, MessageType, RtmpMessage};
use crate::error::{Result, RtmpError};
use crate::handshake::Handshake;
use crate::stream::{MediaPacket, StreamInfo, StreamManager};

/// 连接状态
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionState {
    /// 等待连接命令
    Connecting,
    /// 已连接，等待 createStream
    Connected,
    /// 推流中
    Publishing,
    /// 拉流中
    Playing,
}

/// 协议控制消息的 chunk stream id
const CSID_PROTOCOL: u32 = 2;
/// 命令消息的 chunk stream id  
const CSID_COMMAND: u32 = 3;
/// 音视频数据的 chunk stream id
const CSID_AUDIO: u32 = 4;
const CSID_VIDEO: u32 = 5;

/// RTMP 连接处理器
pub struct Connection {
    stream: TcpStream,
    stream_manager: StreamManager,
    
    // 编解码器
    decoder: ChunkDecoder,
    encoder: ChunkEncoder,
    read_buf: BytesMut,
    
    // 连接状态
    state: ConnectionState,
    app: String,
    stream_name: String,
    transaction_id: f64,
    
    // 流相关
    current_stream: Option<Arc<StreamInfo>>,
    
    // 配置
    chunk_size: u32,
    window_ack_size: u32,
}

impl Connection {
    pub fn new(stream: TcpStream, stream_manager: StreamManager) -> Self {
        Self {
            stream,
            stream_manager,
            decoder: ChunkDecoder::new(),
            encoder: ChunkEncoder::new(),
            read_buf: BytesMut::with_capacity(4096),
            state: ConnectionState::Connecting,
            app: String::new(),
            stream_name: String::new(),
            transaction_id: 0.0,
            current_stream: None,
            chunk_size: 128,
            window_ack_size: 2500000,
        }
    }

    /// 处理连接
    pub async fn run(&mut self) -> Result<()> {
        // 1. 握手
        let mut handshake = Handshake::new();
        handshake.server_handshake(&mut self.stream).await?;
        tracing::info!("Handshake completed");

        // 2. 消息循环
        loop {
            match self.process_messages().await {
                Ok(()) => {}
                Err(RtmpError::ConnectionClosed) => {
                    tracing::info!("Connection closed");
                    break;
                }
                Err(e) => {
                    tracing::error!("Error processing messages: {}", e);
                    break;
                }
            }
        }

        // 3. 清理
        if !self.stream_name.is_empty() && self.state == ConnectionState::Publishing {
            self.stream_manager.remove(&self.app, &self.stream_name);
        }

        Ok(())
    }

    /// 读取并处理消息
    async fn process_messages(&mut self) -> Result<()> {
        // 如果是播放状态，需要同时处理接收数据和发送数据
        if self.state == ConnectionState::Playing {
            return self.run_player().await;
        }

        // 读取数据
        let n = self.stream.read_buf(&mut self.read_buf).await?;
        if n == 0 {
            return Err(RtmpError::ConnectionClosed);
        }

        // 解析并处理所有完整的消息
        while let Some(msg) = self.decoder.decode(&mut self.read_buf)? {
            self.handle_message(msg).await?;
        }

        Ok(())
    }

    /// 处理单条消息
    async fn handle_message(&mut self, msg: RtmpMessage) -> Result<()> {
        let msg_type = msg.message_type()?;
        
        match msg_type {
            MessageType::SetChunkSize => {
                if msg.payload.len() >= 4 {
                    let size = u32::from_be_bytes([
                        msg.payload[0],
                        msg.payload[1],
                        msg.payload[2],
                        msg.payload[3],
                    ]);
                    self.decoder.set_chunk_size(size);
                    tracing::debug!("Client set chunk size to {}", size);
                }
            }
            MessageType::Amf0Command => {
                self.handle_command(&msg).await?;
            }
            MessageType::Amf0Data => {
                self.handle_data(&msg).await?;
            }
            MessageType::Audio => {
                self.handle_audio(&msg).await?;
            }
            MessageType::Video => {
                self.handle_video(&msg).await?;
            }
            MessageType::WindowAckSize => {
                if msg.payload.len() >= 4 {
                    let size = u32::from_be_bytes([
                        msg.payload[0],
                        msg.payload[1],
                        msg.payload[2],
                        msg.payload[3],
                    ]);
                    tracing::debug!("Client window ack size: {}", size);
                }
            }
            MessageType::Acknowledgement => {
                // 客户端确认收到的字节数
            }
            _ => {
                tracing::debug!("Unhandled message type: {:?}", msg_type);
            }
        }

        Ok(())
    }

    /// 处理 AMF0 命令
    async fn handle_command(&mut self, msg: &RtmpMessage) -> Result<()> {
        let mut decoder = Amf0Decoder::new(&msg.payload);
        let values = decoder.decode_all()?;

        if values.is_empty() {
            return Ok(());
        }

        let command = values[0].as_str().unwrap_or("");
        let transaction_id = values.get(1).and_then(|v| v.as_number()).unwrap_or(0.0);
        
        tracing::debug!("Command: {} (txn: {})", command, transaction_id);

        match command {
            "connect" => {
                self.handle_connect(&values, transaction_id).await?;
            }
            "releaseStream" | "FCPublish" => {
                // 这些命令可以忽略或简单响应
                self.send_result(transaction_id, Amf0Value::Null, Amf0Value::Undefined).await?;
            }
            "createStream" => {
                self.handle_create_stream(transaction_id).await?;
            }
            "publish" => {
                self.handle_publish(&values).await?;
            }
            "play" => {
                self.handle_play(&values).await?;
            }
            "deleteStream" => {
                self.handle_delete_stream().await?;
            }
            "FCUnpublish" => {
                // 停止推流
                tracing::info!("FCUnpublish received");
            }
            _ => {
                tracing::debug!("Unknown command: {}", command);
            }
        }

        Ok(())
    }

    /// 处理 connect 命令
    async fn handle_connect(&mut self, values: &[Amf0Value], transaction_id: f64) -> Result<()> {
        // 解析 app name
        if let Some(obj) = values.get(2).and_then(|v| v.as_object()) {
            if let Some(app) = obj.get("app").and_then(|v| v.as_str()) {
                self.app = app.to_string();
            }
        }

        tracing::info!("Connect to app: {}", self.app);

        // 发送 Window Acknowledgement Size
        self.send_window_ack_size().await?;
        
        // 发送 Set Peer Bandwidth
        self.send_set_peer_bandwidth().await?;
        
        // 发送 Set Chunk Size
        self.send_set_chunk_size(4096).await?;
        
        // 发送 _result
        let mut props = HashMap::new();
        props.insert("fmsVer".to_string(), Amf0Value::String("FMS/3,0,1,123".to_string()));
        props.insert("capabilities".to_string(), Amf0Value::Number(31.0));
        
        let mut info = HashMap::new();
        info.insert("level".to_string(), Amf0Value::String("status".to_string()));
        info.insert("code".to_string(), Amf0Value::String("NetConnection.Connect.Success".to_string()));
        info.insert("description".to_string(), Amf0Value::String("Connection succeeded.".to_string()));
        info.insert("objectEncoding".to_string(), Amf0Value::Number(0.0));

        self.send_result(transaction_id, Amf0Value::Object(props), Amf0Value::Object(info)).await?;
        
        self.state = ConnectionState::Connected;
        Ok(())
    }

    /// 处理 createStream 命令
    async fn handle_create_stream(&mut self, transaction_id: f64) -> Result<()> {
        // 返回 stream id = 1
        self.send_result(transaction_id, Amf0Value::Null, Amf0Value::Number(1.0)).await?;
        Ok(())
    }

    /// 处理 publish 命令
    async fn handle_publish(&mut self, values: &[Amf0Value]) -> Result<()> {
        // values: ["publish", txn_id, null, stream_name, "live"]
        if let Some(name) = values.get(3).and_then(|v| v.as_str()) {
            self.stream_name = name.to_string();
        }

        tracing::info!("Publish stream: {}/{}", self.app, self.stream_name);

        // 创建流
        let stream_info = self.stream_manager.get_or_create(&self.app, &self.stream_name);
        self.current_stream = Some(stream_info);
        self.state = ConnectionState::Publishing;

        // 发送 onStatus
        self.send_on_status(
            "status",
            "NetStream.Publish.Start",
            &format!("{} is now published", self.stream_name),
        ).await?;

        Ok(())
    }

    /// 处理 play 命令
    async fn handle_play(&mut self, values: &[Amf0Value]) -> Result<()> {
        // values: ["play", txn_id, null, stream_name, ...]
        if let Some(name) = values.get(3).and_then(|v| v.as_str()) {
            self.stream_name = name.to_string();
        }

        tracing::info!("Play stream: {}/{}", self.app, self.stream_name);

        // 查找流
        let stream_info = match self.stream_manager.get(&self.app, &self.stream_name) {
            Some(s) => s,
            None => {
                self.send_on_status(
                    "error",
                    "NetStream.Play.StreamNotFound",
                    &format!("Stream {} not found", self.stream_name),
                ).await?;
                return Err(RtmpError::StreamNotFound(self.stream_name.clone()));
            }
        };

        self.current_stream = Some(stream_info);
        self.state = ConnectionState::Playing;

        // 发送 Stream Begin
        self.send_user_control(0, 1).await?;
        
        // 发送 onStatus: NetStream.Play.Reset
        self.send_on_status(
            "status",
            "NetStream.Play.Reset",
            &format!("Playing and resetting {}", self.stream_name),
        ).await?;

        // 发送 onStatus: NetStream.Play.Start  
        self.send_on_status(
            "status",
            "NetStream.Play.Start",
            &format!("Started playing {}", self.stream_name),
        ).await?;

        Ok(())
    }

    /// 处理 deleteStream 命令
    async fn handle_delete_stream(&mut self) -> Result<()> {
        if self.state == ConnectionState::Publishing {
            self.stream_manager.remove(&self.app, &self.stream_name);
        }
        self.state = ConnectionState::Connected;
        self.current_stream = None;
        Ok(())
    }

    /// 处理 AMF0 数据消息 (@setDataFrame/onMetaData)
    async fn handle_data(&mut self, msg: &RtmpMessage) -> Result<()> {
        if self.state != ConnectionState::Publishing {
            return Ok(());
        }

        let mut decoder = Amf0Decoder::new(&msg.payload);
        if let Ok(values) = decoder.decode_all() {
            if let Some(name) = values.first().and_then(|v| v.as_str()) {
                if name == "@setDataFrame" || name == "onMetaData" {
                    tracing::debug!("Received metadata");
                    // 可以存储 metadata 用于后续播放者
                }
            }
        }

        Ok(())
    }

    /// 处理音频数据
    async fn handle_audio(&mut self, msg: &RtmpMessage) -> Result<()> {
        if self.state != ConnectionState::Publishing {
            return Ok(());
        }

        if let Some(stream) = &self.current_stream {
            let packet = MediaPacket {
                header: msg.header,
                payload: msg.payload.clone(),
            };
            
            // 检查是否是 AAC sequence header
            if !msg.payload.is_empty() && (msg.payload[0] >> 4) == 10 && msg.payload.len() > 1 && msg.payload[1] == 0 {
                tracing::debug!("Received AAC sequence header");
                // TODO: 存储 sequence header
            }
            
            stream.publish(packet);
        }

        Ok(())
    }

    /// 处理视频数据
    async fn handle_video(&mut self, msg: &RtmpMessage) -> Result<()> {
        if self.state != ConnectionState::Publishing {
            return Ok(());
        }

        if let Some(stream) = &self.current_stream {
            let packet = MediaPacket {
                header: msg.header,
                payload: msg.payload.clone(),
            };
            
            // 检查是否是 AVC sequence header
            if msg.payload.len() > 1 {
                let frame_type = (msg.payload[0] >> 4) & 0x0F;
                let codec_id = msg.payload[0] & 0x0F;
                if codec_id == 7 && msg.payload[1] == 0 {
                    tracing::debug!("Received AVC sequence header (frame_type: {})", frame_type);
                    // TODO: 存储 sequence header
                }
            }
            
            stream.publish(packet);
        }

        Ok(())
    }

    /// 运行播放器循环
    async fn run_player(&mut self) -> Result<()> {
        let stream = self.current_stream.as_ref()
            .ok_or_else(|| RtmpError::StreamNotFound("No stream".into()))?;
        
        let mut receiver = stream.subscribe();

        loop {
            tokio::select! {
                // 接收媒体数据并发送给客户端
                result = receiver.recv() => {
                    match result {
                        Ok(packet) => {
                            self.send_media_packet(&packet).await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!("Player lagged {} messages", n);
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            tracing::info!("Stream closed");
                            return Err(RtmpError::ConnectionClosed);
                        }
                    }
                }
                // 处理客户端发来的消息
                result = self.stream.read_buf(&mut self.read_buf) => {
                    let n = result?;
                    if n == 0 {
                        return Err(RtmpError::ConnectionClosed);
                    }
                    while let Some(msg) = self.decoder.decode(&mut self.read_buf)? {
                        // 播放时可能收到的消息（如 pause、seek 等）
                        if let Ok(msg_type) = msg.message_type() {
                            match msg_type {
                                MessageType::Amf0Command => {
                                    // 处理 pause/seek 等
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
    }

    /// 发送媒体数据包
    async fn send_media_packet(&mut self, packet: &MediaPacket) -> Result<()> {
        let cs_id = if packet.header.message_type_id == MessageType::Audio as u8 {
            CSID_AUDIO
        } else {
            CSID_VIDEO
        };

        let data = self.encoder.encode(cs_id, &packet.header, &packet.payload);
        self.stream.write_all(&data).await?;
        Ok(())
    }

    // ========== 发送消息的辅助方法 ==========

    /// 发送 Window Acknowledgement Size
    async fn send_window_ack_size(&mut self) -> Result<()> {
        let mut payload = BytesMut::with_capacity(4);
        payload.extend_from_slice(&self.window_ack_size.to_be_bytes());
        
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 4,
            message_type_id: MessageType::WindowAckSize as u8,
            message_stream_id: 0,
        };
        
        let data = self.encoder.encode(CSID_PROTOCOL, &header, &payload);
        self.stream.write_all(&data).await?;
        Ok(())
    }

    /// 发送 Set Peer Bandwidth
    async fn send_set_peer_bandwidth(&mut self) -> Result<()> {
        let mut payload = BytesMut::with_capacity(5);
        payload.extend_from_slice(&self.window_ack_size.to_be_bytes());
        payload.extend_from_slice(&[2u8]); // Dynamic
        
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 5,
            message_type_id: MessageType::SetPeerBandwidth as u8,
            message_stream_id: 0,
        };
        
        let data = self.encoder.encode(CSID_PROTOCOL, &header, &payload);
        self.stream.write_all(&data).await?;
        Ok(())
    }

    /// 发送 Set Chunk Size
    async fn send_set_chunk_size(&mut self, size: u32) -> Result<()> {
        self.chunk_size = size;
        self.encoder.set_chunk_size(size);
        
        let mut payload = BytesMut::with_capacity(4);
        payload.extend_from_slice(&size.to_be_bytes());
        
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 4,
            message_type_id: MessageType::SetChunkSize as u8,
            message_stream_id: 0,
        };
        
        let data = self.encoder.encode(CSID_PROTOCOL, &header, &payload);
        self.stream.write_all(&data).await?;
        Ok(())
    }

    /// 发送 User Control Message
    async fn send_user_control(&mut self, event_type: u16, stream_id: u32) -> Result<()> {
        let mut payload = BytesMut::with_capacity(6);
        payload.extend_from_slice(&event_type.to_be_bytes());
        payload.extend_from_slice(&stream_id.to_be_bytes());
        
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: payload.len() as u32,
            message_type_id: MessageType::UserControl as u8,
            message_stream_id: 0,
        };
        
        let data = self.encoder.encode(CSID_PROTOCOL, &header, &payload);
        self.stream.write_all(&data).await?;
        Ok(())
    }

    /// 发送 _result 响应
    async fn send_result(&mut self, transaction_id: f64, props: Amf0Value, info: Amf0Value) -> Result<()> {
        let mut amf = Amf0Encoder::new();
        amf.encode_string("_result");
        amf.encode_number(transaction_id);
        amf.encode_value(&props);
        amf.encode_value(&info);
        
        let payload = amf.into_bytes();
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: payload.len() as u32,
            message_type_id: MessageType::Amf0Command as u8,
            message_stream_id: 0,
        };
        
        let data = self.encoder.encode(CSID_COMMAND, &header, &payload);
        self.stream.write_all(&data).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// 发送 onStatus
    async fn send_on_status(&mut self, level: &str, code: &str, description: &str) -> Result<()> {
        let mut info = HashMap::new();
        info.insert("level".to_string(), Amf0Value::String(level.to_string()));
        info.insert("code".to_string(), Amf0Value::String(code.to_string()));
        info.insert("description".to_string(), Amf0Value::String(description.to_string()));

        let mut amf = Amf0Encoder::new();
        amf.encode_string("onStatus");
        amf.encode_number(0.0);
        amf.encode_null();
        amf.encode_object(&info);
        
        let payload = amf.into_bytes();
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: payload.len() as u32,
            message_type_id: MessageType::Amf0Command as u8,
            message_stream_id: 1,
        };
        
        let data = self.encoder.encode(CSID_COMMAND, &header, &payload);
        self.stream.write_all(&data).await?;
        self.stream.flush().await?;
        Ok(())
    }
}
