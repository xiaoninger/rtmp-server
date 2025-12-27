//! RTMP Server
//!
//! 一个简单但功能完整的 RTMP 服务器实现
//!
//! 功能：
//! - RTMP 握手
//! - 推流 (publish)
//! - 拉流 (play)
//! - 多路流转发
//!
//! 使用方法：
//! ```bash
//! # 启动服务器
//! cargo run --release
//!
//! # 推流 (使用 FFmpeg)
//! ffmpeg -re -i input.mp4 -c copy -f flv rtmp://localhost:1935/live/test
//!
//! # 拉流 (使用 FFplay)
//! ffplay rtmp://localhost:1935/live/test
//! ```

mod amf;
mod chunk;
mod connection;
mod error;
mod handshake;
mod stream;

use std::net::SocketAddr;
use tokio::net::TcpListener;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use connection::Connection;
use stream::StreamManager;

const DEFAULT_PORT: u16 = 1935;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 初始化日志
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rtmp_server=debug,info".into()),
        )
        .init();

    let addr: SocketAddr = format!("0.0.0.0:{}", DEFAULT_PORT).parse()?;
    let listener = TcpListener::bind(addr).await?;
    
    tracing::info!("RTMP Server listening on rtmp://{}", addr);
    tracing::info!("Push: ffmpeg -re -i input.mp4 -c copy -f flv rtmp://localhost:{}/live/stream", DEFAULT_PORT);
    tracing::info!("Play: ffplay rtmp://localhost:{}/live/stream", DEFAULT_PORT);

    // 全局流管理器
    let stream_manager = StreamManager::new();

    loop {
        let (socket, peer_addr) = listener.accept().await?;
        tracing::info!("New connection from {}", peer_addr);

        let manager = stream_manager.clone();
        
        tokio::spawn(async move {
            let mut conn = Connection::new(socket, manager);
            if let Err(e) = conn.run().await {
                tracing::error!("Connection error from {}: {}", peer_addr, e);
            }
            tracing::info!("Connection closed: {}", peer_addr);
        });
    }
}
