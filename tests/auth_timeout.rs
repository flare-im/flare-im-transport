//! 认证时限：连上后迟迟不认证的连接到期被服务端关闭。
//!
//! 本机回环（只绑 127.0.0.1）起一个开了认证的真实 WebSocket 服务端，用裸 WebSocket 客户端连上。
//! 不发 CONNECT、每隔 auth_timeout/3 发 1 字节的连接，在 auth_timeout 之后被关闭并移出连接表；
//! 未认证阶段收到的字节不续期。认证通过的连接过了时限照常在线。

#![cfg(all(feature = "server", feature = "websocket", not(target_arch = "wasm32")))]

use async_trait::async_trait;
use flare_im_transport::config_types::TransportProtocol;
use flare_im_transport::message::PRE_NEGOTIATION_PARSER;
use flare_im_transport::protocol::{
    Reliability, SerializationFormat, connect, frame_with_system_command,
};
use flare_im_transport::server::{
    DefaultAuthenticator, FlareServer, FlareServerBuilder, ServerEventHandler,
};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

const AUTH_TIMEOUT: Duration = Duration::from_millis(900);
const MARGIN: Duration = Duration::from_secs(2);

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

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

async fn start_auth_server(port: u16) -> FlareServer {
    let address = format!("127.0.0.1:{port}");
    let server = FlareServerBuilder::new(address.clone(), Arc::new(NoopHandler))
        .with_protocols(vec![TransportProtocol::WebSocket])
        .with_protocol_address(TransportProtocol::WebSocket, address)
        .with_authenticator(Arc::new(DefaultAuthenticator))
        .enable_auth()
        .with_auth_timeout(AUTH_TIMEOUT)
        .build()
        .expect("build WebSocket server");
    server.start().await.expect("start WebSocket server");
    server
}

async fn open(port: u16) -> Socket {
    let (socket, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("raw WebSocket handshake");
    socket
}

/// 发 1 字节保活直到服务端关闭连接，返回从连上到关闭的时长；到 `deadline` 还没关返回 `None`。
async fn trickle_until_closed(socket: &mut Socket, deadline: Duration) -> Option<Duration> {
    let started = Instant::now();
    let mut tick = tokio::time::interval(AUTH_TIMEOUT / 3);
    let closed = async {
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if socket.send(Message::Binary(vec![0u8].into())).await.is_err() {
                        return;
                    }
                }
                message = socket.next() => match message {
                    None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                    Some(Ok(_)) => {}
                },
            }
        }
    };
    tokio::time::timeout(deadline, closed)
        .await
        .ok()
        .map(|()| started.elapsed())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unauthenticated_connection_is_closed_after_the_auth_timeout() {
    let port = free_tcp_port();
    let server = start_auth_server(port).await;
    let mut socket = open(port).await;

    let elapsed = trickle_until_closed(&mut socket, AUTH_TIMEOUT + MARGIN)
        .await
        .expect("the server must close a connection that never authenticates");
    assert!(
        elapsed >= AUTH_TIMEOUT / 2,
        "closed too early ({elapsed:?}); the timeout is {AUTH_TIMEOUT:?}"
    );
    let deadline = Instant::now() + Duration::from_secs(1);
    while server.connection_count() != 0 {
        assert!(
            Instant::now() < deadline,
            "the connection must leave the table"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    server.stop().await.expect("stop server");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_authenticated_connection_outlives_the_auth_timeout() {
    let port = free_tcp_port();
    let server = start_auth_server(port).await;
    let mut socket = open(port).await;
    let connect_frame = frame_with_system_command(
        connect(
            SerializationFormat::Json,
            HashMap::from([
                ("token".to_string(), b"t".to_vec()),
                ("user_id".to_string(), b"u1".to_vec()),
                ("device_id".to_string(), b"d1".to_vec()),
                ("platform".to_string(), b"web".to_vec()),
            ]),
        ),
        Reliability::AtLeastOnce,
    );
    socket
        .send(Message::Binary(
            PRE_NEGOTIATION_PARSER
                .serialize(&connect_frame)
                .expect("encode CONNECT")
                .into(),
        ))
        .await
        .expect("send CONNECT");

    tokio::time::sleep(AUTH_TIMEOUT * 2).await;
    assert_eq!(
        server.connection_count(),
        1,
        "authenticated connection stays"
    );
    server.stop().await.expect("stop server");
}
