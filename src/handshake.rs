//! RTMP 握手实现
//!
//! RTMP 握手流程:
//! 1. Client -> Server: C0 (1 byte) + C1 (1536 bytes)
//! 2. Server -> Client: S0 (1 byte) + S1 (1536 bytes) + S2 (1536 bytes)
//! 3. Client -> Server: C2 (1536 bytes)

use bytes::{Bytes, BytesMut};
use rand::Rng;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::{Result, RtmpError};

const RTMP_VERSION: u8 = 3;
const HANDSHAKE_SIZE: usize = 1536;

/// RTMP 握手处理器
pub struct Handshake {
    c1: [u8; HANDSHAKE_SIZE],
    s1: [u8; HANDSHAKE_SIZE],
}

impl Handshake {
    pub fn new() -> Self {
        Self {
            c1: [0u8; HANDSHAKE_SIZE],
            s1: [0u8; HANDSHAKE_SIZE],
        }
    }

    /// 服务端握手
    pub async fn server_handshake(&mut self, stream: &mut TcpStream) -> Result<()> {
        // 1. 读取 C0
        let c0 = stream.read_u8().await?;
        if c0 != RTMP_VERSION {
            return Err(RtmpError::HandshakeFailed(format!(
                "Unsupported RTMP version: {}",
                c0
            )));
        }
        tracing::debug!("Received C0, version: {}", c0);

        // 2. 读取 C1
        stream.read_exact(&mut self.c1).await?;
        tracing::debug!("Received C1");

        // 3. 生成 S1
        self.generate_s1();

        // 4. 发送 S0 + S1 + S2
        // S0
        stream.write_u8(RTMP_VERSION).await?;
        // S1
        stream.write_all(&self.s1).await?;
        // S2 = C1 (简单实现：直接返回 C1)
        stream.write_all(&self.c1).await?;
        stream.flush().await?;
        tracing::debug!("Sent S0 + S1 + S2");

        // 5. 读取 C2
        let mut c2 = [0u8; HANDSHAKE_SIZE];
        stream.read_exact(&mut c2).await?;
        tracing::debug!("Received C2, handshake complete");

        // 简单验证：C2 应该等于 S1
        // 生产环境可以更严格验证
        if c2[..4] != self.s1[..4] {
            tracing::warn!("C2 timestamp mismatch, but continuing");
        }

        Ok(())
    }

    /// 生成 S1
    fn generate_s1(&mut self) {
        let mut rng = rand::thread_rng();

        // Time (4 bytes)
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u32;
        self.s1[0..4].copy_from_slice(&time.to_be_bytes());

        // Zero (4 bytes) - 表示不使用复杂握手
        self.s1[4..8].copy_from_slice(&[0u8; 4]);

        // Random data (1528 bytes)
        rng.fill(&mut self.s1[8..]);
    }
}

impl Default for Handshake {
    fn default() -> Self {
        Self::new()
    }
}
