# RTMP Server (Rust)

一个用 Rust 实现的轻量级 RTMP 服务器，支持推流和拉流。

## 功能特性

- ✅ RTMP 握手 (Simple Handshake)
- ✅ 推流 (Publish)
- ✅ 拉流 (Play)
- ✅ 多路流转发
- ✅ 异步 IO (基于 tokio)
- ✅ 零拷贝数据转发

## 项目结构

```
src/
├── main.rs          # 程序入口
├── lib.rs           # 库导出
├── error.rs         # 错误定义
├── handshake.rs     # RTMP 握手
├── chunk.rs         # Chunk 编解码
├── amf.rs           # AMF0 编解码
├── connection.rs    # 连接处理
└── stream.rs        # 流管理
```

## 快速开始

```bash
# 编译
cargo build --release

# 运行
./target/release/rtmp-server
# 或
cargo run --release
```

## 使用方法

### 推流

```bash
# FFmpeg 推流
ffmpeg -re -i input.mp4 -c copy -f flv rtmp://localhost:1935/live/stream

# OBS 推流
# 服务器: rtmp://localhost:1935/live
# 串流密钥: stream
```

### 拉流

```bash
# FFplay 拉流
ffplay rtmp://localhost:1935/live/stream

# VLC 拉流
vlc rtmp://localhost:1935/live/stream
```

## 核心模块说明

### 1. Chunk 编解码 (`chunk.rs`)

RTMP 消息通过 Chunk 传输，支持 4 种类型：

| Type | Header Size | 说明 |
|------|-------------|------|
| 0 | 11 bytes | 完整头，用于新消息 |
| 1 | 7 bytes | 省略 stream id |
| 2 | 3 bytes | 只有 timestamp delta |
| 3 | 0 bytes | 复用上个 chunk 的头 |

### 2. AMF0 编解码 (`amf.rs`)

支持的 AMF0 类型：
- Number (f64)
- Boolean
- String
- Object
- Null
- ECMA Array
- Strict Array

### 3. 流管理 (`stream.rs`)

使用 `broadcast` channel 实现一对多的数据分发：

```rust
// 推流端
stream.publish(packet);

// 拉流端
let mut receiver = stream.subscribe();
while let Ok(packet) = receiver.recv().await {
    // 处理数据包
}
```

## 协议流程

### 推流流程

```
Client                          Server
   |                               |
   |-------- C0 + C1 ------------->|
   |<------- S0 + S1 + S2 ---------|
   |-------- C2 ------------------>|
   |                               |
   |-------- connect ------------->|
   |<------- _result --------------|
   |                               |
   |-------- createStream -------->|
   |<------- _result --------------|
   |                               |
   |-------- publish ------------->|
   |<------- onStatus -------------|
   |                               |
   |-------- Audio/Video --------->|
   |-------- Audio/Video --------->|
   |           ...                 |
```

### 拉流流程

```
Client                          Server
   |                               |
   |-------- C0 + C1 ------------->|
   |<------- S0 + S1 + S2 ---------|
   |-------- C2 ------------------>|
   |                               |
   |-------- connect ------------->|
   |<------- _result --------------|
   |                               |
   |-------- createStream -------->|
   |<------- _result --------------|
   |                               |
   |-------- play ---------------->|
   |<------- onStatus -------------|
   |                               |
   |<------- Audio/Video ----------|
   |<------- Audio/Video ----------|
   |           ...                 |
```

## 学习要点

### 1. 所有权与借用

```rust
// ChunkDecoder 持有状态，通过可变引用修改
pub fn decode(&mut self, data: &mut BytesMut) -> Result<Option<RtmpMessage>>

// StreamInfo 使用 Arc 共享，允许多个连接引用同一个流
pub fn get_or_create(&self, app: &str, name: &str) -> Arc<StreamInfo>
```

### 2. 异步编程

```rust
// tokio::select! 同时等待多个异步操作
tokio::select! {
    result = receiver.recv() => { /* 收到媒体数据 */ }
    result = self.stream.read_buf(&mut self.read_buf) => { /* 收到客户端消息 */ }
}
```

### 3. 错误处理

```rust
// 使用 thiserror 定义错误类型
#[derive(Error, Debug)]
pub enum RtmpError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    // ...
}

// 使用 ? 操作符传播错误
let msg = self.decoder.decode(&mut self.read_buf)?;
```

### 4. 零拷贝

```rust
// 使用 bytes::Bytes 实现零拷贝
let payload = state.data.split().freeze();  // BytesMut -> Bytes

// Bytes 的 clone 只增加引用计数
stream.publish(packet);  // 广播时不拷贝数据
```

## 扩展方向

1. **支持 RTMPS**: 添加 TLS 支持
2. **支持 HLS 输出**: 将 RTMP 流切片为 HLS
3. **支持 HTTP-FLV**: 通过 HTTP 分发 FLV 流
4. **集群支持**: 多节点流转发
5. **认证鉴权**: 推流/拉流权限控制
6. **监控统计**: 流量、连接数、码率统计

## 参考资料

- [RTMP Specification](https://rtmp.veriskope.com/docs/spec/)
- [Adobe RTMP Specification (PDF)](https://www.adobe.com/devnet/rtmp.html)
- [FFmpeg RTMP](https://ffmpeg.org/ffmpeg-protocols.html#rtmp)
