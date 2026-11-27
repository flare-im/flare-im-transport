# 服务端观察者模式示例

观察者模式提供了基本的功能实现，适合需要自定义消息处理逻辑但不需要完整功能集的场景。

## 特点

- ✓ **必须实现 `ServerEventHandler` trait**（核心接口）
- ✓ **使用 `ServerMessageWrapper` 自动处理消息路由和 ACK**
- ✓ **支持设备管理和多端控制**
- ✓ **支持事件驱动的架构**
- ✓ **支持共享连接状态**（多服务器实例）
- ✓ **支持多协议**（WebSocket + QUIC）
- ✓ **支持序列化协商**（JSON/Protobuf）

## 适用场景

- 需要多协议支持的应用
- 需要共享连接状态的分布式部署
- 需要自定义消息处理逻辑但不需要完整功能集
- 需要设备管理的多端应用

## 完整示例

```rust
use async_trait::async_trait;
use flare_im_transport::common::config_types::TransportProtocol;
use flare_im_transport::common::error::Result;
use flare_im_transport::common::protocol::{
    Frame, PayloadCommand, Reliability, SerializationFormat,
    frame_with_message_command, generate_message_id,
};
use flare_im_transport::server::connection::{ConnectionManager, ConnectionManagerTrait};
use flare_im_transport::server::events::handler::ServerEventHandler;
use flare_im_transport::server::handle::{DefaultServerHandle, ServerHandle};
use flare_im_transport::server::ObserverServerBuilder;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, error, info};

/// 聊天室事件处理器（实现 ServerEventHandler）
struct ChatRoomHandler {
    usernames: Arc<Mutex<HashMap<String, String>>>, // connection_id -> username
    server_handle: Arc<Mutex<Option<Arc<dyn ServerHandle>>>>,
    connection_manager: Arc<Mutex<Option<Arc<dyn ConnectionManagerTrait>>>>,
}

impl ChatRoomHandler {
    fn new() -> Self {
        Self {
            usernames: Arc::new(Mutex::new(HashMap::new())),
            server_handle: Arc::new(tokio::sync::Mutex::new(None)),
            connection_manager: Arc::new(Mutex::new(None)),
        }
    }

    async fn set_server_handle(&self, handle: Arc<dyn ServerHandle>) {
        *self.server_handle.lock().await = Some(handle);
    }

    async fn set_connection_manager(&self, manager: Arc<dyn ConnectionManagerTrait>) {
        *self.connection_manager.lock().await = Some(manager);
    }

    // 广播消息给所有连接的客户端（排除发送者）
    async fn broadcast_message_except(&self, frame: &Frame, exclude_connection_id: &str) {
        let handle_guard = self.server_handle.lock().await;
        if let Some(ref handle) = *handle_guard {
            if let Err(e) = handle.broadcast_except(frame, exclude_connection_id).await {
                error!("广播消息失败: {}", e);
            }
        }
    }
}

#[async_trait]
impl ServerEventHandler for ChatRoomHandler {
    // ============================================================
    // 处理消息命令（发送消息）
    // ============================================================
    async fn handle_message(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> Result<Option<Frame>> {
        // 提取消息内容
        let message_text = String::from_utf8_lossy(&command.payload);

        // 获取或创建用户名
        let username = {
            let mut usernames = self.usernames.lock().await;
            usernames
                .entry(connection_id.to_string())
                .or_insert_with(|| {
                    // 如果消息包含用户名信息，提取用户名
                    if let Some(username_bytes) = command.metadata.get("username") {
                        String::from_utf8_lossy(username_bytes).to_string()
                    } else {
                        format!("用户_{}", &connection_id[..8.min(connection_id.len())])
                    }
                })
                .clone()
        };

        info!("[聊天室] {} 说: {}", username, message_text);

        // 构建广播消息（包含用户名）
        let mut broadcast_metadata = HashMap::new();
        broadcast_metadata.insert("username".to_string(), username.as_bytes().to_vec());
        broadcast_metadata.insert(
            "connection_id".to_string(),
            connection_id.as_bytes().to_vec(),
        );

        let broadcast_msg = flare_im_transport::common::protocol::send_message(
            generate_message_id(),
            format!("[{}] {}", username, message_text).into_bytes(),
            Some(broadcast_metadata),
            None,
        );

        let broadcast_frame =
            frame_with_message_command(broadcast_msg, Reliability::BestEffort);

        // 广播给除发送者外的所有连接
        self.broadcast_message_except(&broadcast_frame, connection_id)
            .await;

        // 返回 None 表示不需要发送响应（框架会自动发送 ACK）
        Ok(None)
    }

    // ============================================================
    // 连接建立完成
    // ============================================================
    async fn on_connect(&self, connection_id: &str) -> Result<()> {
        info!("[聊天室] ✓ 用户 {} 加入聊天室", connection_id);

        // 初始化用户名（使用默认名称）
        {
            let mut usernames = self.usernames.lock().await;
            usernames
                .entry(connection_id.to_string())
                .or_insert_with(|| format!("用户_{}", &connection_id[..8.min(connection_id.len())]));
        }

        Ok(())
    }

    // ============================================================
    // 连接断开
    // ============================================================
    async fn on_disconnect(&self, connection_id: &str, reason: Option<&str>) -> Result<()> {
        let username = {
            let mut usernames = self.usernames.lock().await;
            usernames.remove(connection_id)
        };

        let display_name = username
            .as_deref()
            .unwrap_or(&connection_id[..8.min(connection_id.len())]);
        info!("[聊天室] ✗ {} 离开了聊天室", display_name);

        if let Some(reason) = reason {
            debug!("断开原因: {}", reason);
        }

        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // 初始化日志
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    info!("=== 观察者模式聊天室服务端示例 ===");
    info!("使用 ObserverServerBuilder 构建，支持多协议和共享连接管理");

    // ============================================================
    // 创建一个共享的 ConnectionManager（可选，用于多实例共享状态）
    // ============================================================
    let connection_manager = Arc::new(ConnectionManager::new());

    // ============================================================
    // 创建 handler
    // ============================================================
    let handler = Arc::new(ChatRoomHandler::new());
    let handler_for_setup = Arc::clone(&handler);

    // ============================================================
    // 使用 ObserverServerBuilder 创建服务器
    // ============================================================
    let mut server = ObserverServerBuilder::new("0.0.0.0:8080", handler.clone())
        // 共享连接管理器（可选，用于多实例共享状态）
        .with_connection_manager(connection_manager)
        // 多协议支持：同时监听 WebSocket 和 QUIC
        .with_protocols(vec![TransportProtocol::WebSocket, TransportProtocol::QUIC])
        .with_protocol_address(TransportProtocol::WebSocket, "0.0.0.0:8080".to_string())
        .with_protocol_address(TransportProtocol::QUIC, "0.0.0.0:8081".to_string())
        // 协商配置：设置服务端默认格式和压缩方式
        .with_default_format(SerializationFormat::Json) // 默认 JSON，可选 Protobuf
        .with_default_compression(flare_im_transport::common::compression::CompressionAlgorithm::None) // 默认不压缩
        // 其他配置
        .with_max_connections(2000)
        .build()?;

    // ============================================================
    // 从 ObserverServer 获取连接管理器，创建 DefaultServerHandle
    // ============================================================
    let server_handle: Arc<dyn ServerHandle> =
        if let Some(manager_trait) = server.get_server_handle_components() {
            Arc::new(DefaultServerHandle::new(manager_trait))
        } else {
            return Err(flare_im_transport::common::error::TransportError::protocol_error(
                "无法获取连接管理器".to_string(),
            ));
        };

    // 设置服务器处理器到 handler（用于广播消息等操作）
    handler_for_setup.set_server_handle(server_handle).await;

    // ============================================================
    // 启动服务器
    // ============================================================
    server.start().await?;

    info!("✓ 聊天室服务器已启动");
    info!("   - WebSocket: ws://0.0.0.0:8080");
    info!("   - QUIC: quic://0.0.0.0:8081");

    let protocols = server.protocols();
    info!("支持的协议: {:?}", protocols);

    // 获取连接数
    let conn_count = server.connection_count();
    info!("当前在线用户: {}", conn_count);
    info!("\n服务器运行中，按 Ctrl+C 停止...");

    // 等待停止信号
    tokio::signal::ctrl_c().await?;

    info!("\n正在停止服务器...");
    server.stop().await?;

    info!("服务器已停止");
    Ok(())
}
```

## 关键说明

### 1. ServerEventHandler trait

必须实现 `ServerEventHandler` trait，包含以下方法：

- **`handle_message`**：处理消息命令（发送消息）
  - 参数：`command: &PayloadCommand` - 载荷命令，`connection_id: &str` - 连接ID
  - 返回值：`Result<Option<Frame>>` - 返回 `None` 表示使用自动 ACK，或返回自定义响应 Frame

- **`on_connect`**：连接建立完成时调用
  - 参数：`connection_id: &str` - 连接ID

- **`on_disconnect`**：连接断开时调用
  - 参数：`connection_id: &str` - 连接ID，`reason: Option<&str>` - 断开原因

### 2. ServerHandle 使用

通过 `ServerHandle` 可以进行消息发送和连接管理：

```rust
// 获取 ServerHandle
let server_handle: Arc<dyn ServerHandle> = Arc::new(DefaultServerHandle::new(manager_trait));

// 在 handler 中使用
async fn broadcast_message(&self, frame: &Frame) {
    let handle_guard = self.server_handle.lock().await;
    if let Some(ref handle) = *handle_guard {
        // 广播消息
        handle.broadcast(frame).await?;
        // 或广播给除指定连接外的所有连接
        handle.broadcast_except(frame, exclude_conn_id).await?;
        // 或发送给指定连接
        handle.send(frame, target_conn_id).await?;
    }
}
```

### 3. 多协议支持

支持同时监听多个协议：

```rust
.with_protocols(vec![TransportProtocol::WebSocket, TransportProtocol::QUIC])
.with_protocol_address(TransportProtocol::WebSocket, "0.0.0.0:8080".to_string())
.with_protocol_address(TransportProtocol::QUIC, "0.0.0.0:8081".to_string())
```

### 4. 序列化协商

可以设置服务端默认的序列化格式和压缩方式：

```rust
.with_default_format(SerializationFormat::Json) // 或 SerializationFormat::Protobuf
.with_default_compression(CompressionAlgorithm::None) // 或 CompressionAlgorithm::Gzip
```

客户端可以在连接时指定格式，服务端会根据客户端能力协商使用。

### 5. 运行示例

```bash
# 使用默认日志级别（info）
cargo run --example observer_server

# 使用 debug 级别查看详细信息
RUST_LOG=debug cargo run --example observer_server
```
