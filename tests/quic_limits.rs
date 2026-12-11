//! QUIC 服务端的显式传输参数：每条连接只许客户端开一条双向流。
//!
//! 本机回环起一个真实的 flare-im-transport QUIC 服务端，用裸 quinn 客户端连上。第一条双向流照常
//! 打开，第二条被流控卡住（服务端只给 1 条双向流的额度），单向流一条也开不了。

#![cfg(all(
    feature = "client",
    feature = "server",
    feature = "quic",
    not(target_arch = "wasm32")
))]

use async_trait::async_trait;
use flare_im_transport::cert::{SERVER_CERT_ENV, SERVER_KEY_ENV};
use flare_im_transport::client::transports::QUICClient;
use flare_im_transport::config_types::{TlsConfig, TransportProtocol};
use flare_im_transport::server::{FlareServerBuilder, ServerEventHandler};
use std::sync::Arc;
use std::time::Duration;

struct NoopHandler;

#[async_trait]
impl ServerEventHandler for NoopHandler {}

fn free_udp_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .expect("bind a probe UDP socket")
        .local_addr()
        .expect("probe address")
        .port()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_gets_one_bidirectional_stream_and_no_unidirectional_ones() {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("self-signed certificate");
    // SAFETY: 本文件只有这一个用例，服务端线程启动之前写入。
    unsafe {
        std::env::set_var(SERVER_CERT_ENV, certified.cert.pem());
        std::env::set_var(SERVER_KEY_ENV, certified.signing_key.serialize_pem());
    }
    let port = free_udp_port();
    let address = format!("127.0.0.1:{port}");
    let server = FlareServerBuilder::new(address.clone(), Arc::new(NoopHandler))
        .with_protocols(vec![TransportProtocol::QUIC])
        .with_protocol_address(TransportProtocol::QUIC, address.clone())
        .build()
        .expect("build QUIC server");
    server.start().await.expect("start QUIC server");

    let (endpoint, _) = QUICClient::create_quic_endpoint_with_tls(&TlsConfig {
        ca_cert_data: Some(certified.cert.der().to_vec()),
        ..TlsConfig::none()
    })
    .expect("client endpoint");
    let connection = endpoint
        .connect(address.parse().expect("address"), "localhost")
        .expect("dial")
        .await
        .expect("QUIC handshake");

    let (mut first, _first_recv) = connection.open_bi().await.expect("first stream");
    first
        .write_all(b"x")
        .await
        .expect("first stream carries data");

    let wait = Duration::from_millis(500);
    assert!(
        tokio::time::timeout(wait, connection.open_bi())
            .await
            .is_err(),
        "a second bidirectional stream must wait for credit the server never grants"
    );
    assert!(
        tokio::time::timeout(wait, connection.open_uni())
            .await
            .is_err(),
        "unidirectional streams get no credit"
    );

    connection.close(0u32.into(), b"done");
    server.stop().await.expect("stop server");
}
