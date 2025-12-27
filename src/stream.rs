//! 流管理模块
//!
//! 负责管理所有活跃的流，支持推流和拉流

use bytes::Bytes;
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

use crate::chunk::ChunkMessageHeader;

/// 媒体数据包
#[derive(Debug, Clone)]
pub struct MediaPacket {
    pub header: ChunkMessageHeader,
    pub payload: Bytes,
}

/// 流信息
pub struct StreamInfo {
    /// 流名称 (stream key)
    pub name: String,
    /// 应用名称
    pub app: String,
    /// 元数据
    pub metadata: Option<Bytes>,
    /// 视频序列头 (AVC sequence header)
    pub video_seq_header: Option<MediaPacket>,
    /// 音频序列头 (AAC sequence header)
    pub audio_seq_header: Option<MediaPacket>,
    /// 广播通道
    pub sender: broadcast::Sender<MediaPacket>,
}

impl StreamInfo {
    pub fn new(app: String, name: String) -> Self {
        let (sender, _) = broadcast::channel(256);
        Self {
            name,
            app,
            metadata: None,
            video_seq_header: None,
            audio_seq_header: None,
            sender,
        }
    }

    /// 获取流的订阅者
    pub fn subscribe(&self) -> broadcast::Receiver<MediaPacket> {
        self.sender.subscribe()
    }

    /// 发布数据包
    pub fn publish(&self, packet: MediaPacket) -> usize {
        self.sender.send(packet).unwrap_or(0)
    }
}

/// 流管理器
#[derive(Clone)]
pub struct StreamManager {
    /// app/stream_name -> StreamInfo
    streams: Arc<DashMap<String, Arc<StreamInfo>>>,
}

impl StreamManager {
    pub fn new() -> Self {
        Self {
            streams: Arc::new(DashMap::new()),
        }
    }

    /// 生成流的唯一 key
    fn stream_key(app: &str, name: &str) -> String {
        format!("{}/{}", app, name)
    }

    /// 创建或获取一个流
    pub fn get_or_create(&self, app: &str, name: &str) -> Arc<StreamInfo> {
        let key = Self::stream_key(app, name);
        self.streams
            .entry(key)
            .or_insert_with(|| Arc::new(StreamInfo::new(app.to_string(), name.to_string())))
            .clone()
    }

    /// 获取已存在的流
    pub fn get(&self, app: &str, name: &str) -> Option<Arc<StreamInfo>> {
        let key = Self::stream_key(app, name);
        self.streams.get(&key).map(|r| r.clone())
    }

    /// 移除一个流
    pub fn remove(&self, app: &str, name: &str) {
        let key = Self::stream_key(app, name);
        self.streams.remove(&key);
        tracing::info!("Stream removed: {}", key);
    }

    /// 获取所有活跃流的列表
    pub fn list(&self) -> Vec<String> {
        self.streams.iter().map(|r| r.key().clone()).collect()
    }

    /// 获取流数量
    pub fn count(&self) -> usize {
        self.streams.len()
    }
}

impl Default for StreamManager {
    fn default() -> Self {
        Self::new()
    }
}
