//! WebSocket 服务端的入站消息上限取 `ServerConfig::max_message_size`。
//!
//! 本机回环起一个真实的 WebSocket 服务端，用裸 WebSocket 客户端发一条比上限多 1 字节的消息：
//! 服务端不把它读进来，直接断开这条连接；服务端照常接受新连接。以前用 tungstenite 的默认上限
//! （64 MiB 消息、16 MiB 帧），`max_message_size` 没有被读到。

#![cfg(all(feature = "server", feature = "websocket", not(target_arch = "wasm32")))]

use async_trait::async_trait;
use flare_im_transport::config_types::TransportProtocol;
use flare_im_transport::server::{FlareServerBuilder, ServerConfig, ServerEventHandler};
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;

struct NoopHandler;

#[async_trait]
impl ServerEventHandler for NoopHandler {}

fn free_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind a probe TCP socket")
        .local_addr()
        .expect("probe address")
        .port()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_over_the_limit_closes_the_connection() {
    let port = free_tcp_port();
    let address = format!("127.0.0.1:{port}");
    let server = FlareServerBuilder::new(address.clone(), Arc::new(NoopHandler))
        .with_protocols(vec![TransportProtocol::WebSocket])
        .with_protocol_address(TransportProtocol::WebSocket, address)
        .build()
        .expect("build WebSocket server");
    server.start().await.expect("start WebSocket server");
    let url = format!("ws://127.0.0.1:{port}");
    let limit = ServerConfig::default().max_message_size;

    let (mut socket, _) = tokio_tungstenite::connect_async(&url)
        .await
        .expect("raw WebSocket handshake");
    // 对端可能读到一半就断开，发送报错也算被拒
    let _ = socket
        .send(Message::Binary(vec![0u8; limit + 1].into()))
        .await;
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match socket.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "the server must drop a message over the limit"
    );

    let (mut next, _) = tokio_tungstenite::connect_async(&url)
        .await
        .expect("the server still accepts connections");
    next.send(Message::Binary(vec![0u8; 16].into()))
        .await
        .expect("a small message goes through");
    server.stop().await.expect("stop server");
}
