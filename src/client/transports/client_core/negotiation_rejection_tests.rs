use super::*;
use crate::error::ErrorCode;
use crate::protocol::{Reliability, frame_with_system_command};

fn core() -> ClientCore {
    ClientCore::new(&ClientConfig::default())
}

fn rejection(message: &str, code: Option<&str>) -> crate::protocol::SystemCommand {
    let metadata = code.map(|code| HashMap::from([("code".to_string(), code.as_bytes().to_vec())]));
    crate::protocol::builder::error(message.to_string(), metadata)
}

/// 服务端在 CONNECT_ACK 之前关连接却没给原因：等协商的一方立刻拿到连接失败，
/// 不再干等 10s，也不再被猜成令牌被拒（心跳失败、踢线后的断开都走这里）。
#[test]
fn close_before_connect_ack_without_a_reason_is_a_connection_failure() {
    let core = core();
    core.handle_connection_event(&ConnectionEvent::Connected);
    assert!(core.negotiation_failure_error().is_none());

    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "heartbeat send failed".into(),
    ));

    let err = core
        .negotiation_failure_error()
        .expect("协商阶段被断开必须立刻记为协商失败");
    assert_eq!(err.code(), Some(ErrorCode::ConnectionFailed), "{err}");
    assert!(err.to_string().contains("before CONNECT_ACK"), "{err}");
    assert!(!err.to_string().contains("TOKEN"), "{err}");
}

/// 读出错（如 QUIC 连接被关）同样立即结束协商等待。
#[test]
fn read_error_before_connect_ack_fails_negotiation_at_once() {
    let core = core();
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.handle_connection_event(&ConnectionEvent::Error(TransportError::io(
        "connection lost",
    )));
    let err = core.negotiation_failure_error().expect("must fail at once");
    assert_eq!(err.code(), Some(ErrorCode::ConnectionFailed), "{err}");
}

/// 服务端先下发 ERROR 帧再关连接：关连接事件保留服务端给的类型化原因。
#[test]
fn typed_rejection_survives_the_close_that_follows_it() {
    for (message, expected) in [
        ("TENANT_UNAVAILABLE", ErrorCode::PermissionDenied),
        ("AUTHENTICATION_FAILED", ErrorCode::AuthenticationFailed),
    ] {
        let core = core();
        core.handle_connection_event(&ConnectionEvent::Connected);
        core.record_connect_rejection(&rejection(message, Some("AUTHENTICATION_FAILED")));
        core.handle_connection_event(&ConnectionEvent::Disconnected(
            "Stream closed by peer".into(),
        ));

        let err = core
            .negotiation_failure_error()
            .expect("rejection recorded");
        assert_eq!(err.code(), Some(expected), "{err}");
        assert!(err.to_string().contains(message), "{err}");
    }
}

#[test]
fn connect_rejection_error_maps_typed_reasons() {
    let cases = [
        (
            "TENANT_UNAVAILABLE",
            Some("AUTHENTICATION_FAILED"),
            ErrorCode::PermissionDenied,
        ),
        (
            "AUTHENTICATION_FAILED",
            Some("AUTHENTICATION_FAILED"),
            ErrorCode::AuthenticationFailed,
        ),
        ("TOKEN_EXPIRED", None, ErrorCode::TokenExpired),
        // 暂时性拒绝：认证依赖读不到，客户端应退避重连
        (
            "SERVICE_UNAVAILABLE",
            Some("SERVICE_UNAVAILABLE"),
            ErrorCode::ServiceUnavailable,
        ),
        (
            "TENANT_RUNTIME_UNREADABLE",
            Some("SERVICE_UNAVAILABLE"),
            ErrorCode::ServiceUnavailable,
        ),
        (
            "SOME_NEW_REASON",
            Some("AUTHENTICATION_FAILED"),
            ErrorCode::AuthenticationFailed,
        ),
        ("", None, ErrorCode::ConnectionRefused),
    ];
    for (reason, code, expected) in cases {
        let err = connect_rejection_error(reason, code);
        assert_eq!(err.code(), Some(expected), "{reason}: {err}");
        if !reason.is_empty() {
            assert!(err.to_string().contains(reason), "{err}");
        }
    }
}

/// 等协商的一方被 ERROR 帧唤醒，拿到的是类型化错误而不是协议错误。
#[tokio::test]
async fn wait_for_negotiation_returns_the_typed_rejection() {
    let core = Arc::new(core());
    core.handle_connection_event(&ConnectionEvent::Connected);
    let waiter = {
        let core = Arc::clone(&core);
        tokio::spawn(async move {
            core.wait_for_negotiation(std::time::Duration::from_secs(5))
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    core.record_connect_rejection(&rejection(
        "TENANT_UNAVAILABLE",
        Some("AUTHENTICATION_FAILED"),
    ));

    let err = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("woken at once")
        .expect("join")
        .expect_err("rejected");
    assert_eq!(err.code(), Some(ErrorCode::PermissionDenied), "{err}");
}

/// 我方主动断开（切账号/登出）不是被拒，不能伪造协商失败。
#[test]
fn client_requested_disconnect_is_not_a_rejection() {
    let core = core();
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.set_disconnect_requested(true);
    core.handle_connection_event(&ConnectionEvent::Disconnected("Closed by client".into()));
    assert!(core.negotiation_failure_error().is_none());
}

/// 协商已经完成后的断线是普通掉线，走重连，不是协商失败。
#[test]
fn disconnect_after_negotiation_completed_is_not_a_rejection() {
    let core = core();
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.negotiation_completed.store(true, Ordering::SeqCst);
    core.handle_connection_event(&ConnectionEvent::Disconnected("Connection closed".into()));
    assert!(core.negotiation_failure_error().is_none());
}

/// 客户端发完 CONNECT 后补报的那次 Connected 不能复位协商：CONNECT_ACK 可能已经到了。
#[tokio::test]
async fn repeated_connected_keeps_a_completed_negotiation() {
    let core = core();
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.update_parser(
        crate::protocol::SerializationFormat::Protobuf,
        crate::compression::CompressionAlgorithm::Gzip,
        crate::encryption::EncryptionAlgorithm::None,
    )
    .await;
    core.handle_connection_event(&ConnectionEvent::Connected);
    assert!(core.is_negotiation_completed());

    // 新的一条连接（先断开再连上）才复位。
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "Stream closed by peer".into(),
    ));
    core.handle_connection_event(&ConnectionEvent::Connected);
    assert!(!core.is_negotiation_completed());
}

/// 连接断开时停掉绑在它上面的心跳，下一条连接协商完成后才能起自己的心跳。
#[tokio::test]
async fn disconnect_stops_the_heartbeat_of_that_connection() {
    let mut core = core();
    core.set_client_connection(Arc::new(Mutex::new(
        Box::new(NoopConnection) as Box<dyn Connection>
    )));
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.update_parser(
        crate::protocol::SerializationFormat::Json,
        crate::compression::CompressionAlgorithm::None,
        crate::encryption::EncryptionAlgorithm::None,
    )
    .await;
    assert!(
        core.heartbeat_manager.lock().unwrap().is_some(),
        "heartbeat started"
    );

    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "Stream closed by peer".into(),
    ));
    assert!(
        core.heartbeat_manager.lock().unwrap().is_none(),
        "heartbeat stopped"
    );
}

/// 服务端先发 KICKED 再关流：关流事件先把协商标志复位，KICKED 的处理晚一步。
/// 它仍要按读出时的协商结果解析并交给上层，而不是按协商前 JSON 解析失败后整帧丢掉。
#[tokio::test]
async fn kicked_frame_read_before_the_close_still_reaches_observers() {
    let core = core();
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.update_parser(
        crate::protocol::SerializationFormat::Protobuf,
        crate::compression::CompressionAlgorithm::Gzip,
        crate::encryption::EncryptionAlgorithm::None,
    )
    .await;
    let seen = Arc::new(StdMutex::new(Vec::new()));
    core.add_observer(Arc::new(RecordingObserver(Arc::clone(&seen))));
    let kicked = frame_with_system_command(
        crate::protocol::builder::kicked("TENANT_UNAVAILABLE".to_string(), None),
        Reliability::AtLeastOnce,
    );
    let data = core
        .parser
        .lock()
        .await
        .serialize(&kicked)
        .expect("serialize");

    let negotiated_at_receipt = core.is_negotiation_completed();
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "Stream closed by peer".into(),
    ));
    core.handle_received_message(data, negotiated_at_receipt)
        .await;

    let messages = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|event| matches!(event, ConnectionEvent::Message(_)))
        .count();
    assert_eq!(messages, 1, "KICKED frame must reach observers");
}

struct RecordingObserver(Arc<StdMutex<Vec<ConnectionEvent>>>);

impl crate::transport::events::ConnectionObserver for RecordingObserver {
    fn on_event(&self, event: &ConnectionEvent) {
        self.0.lock().unwrap().push(event.clone());
    }
}

struct NoopConnection;

#[async_trait::async_trait]
impl Connection for NoopConnection {
    fn add_observer(&mut self, _observer: crate::transport::events::ArcObserver) {}
    fn remove_observer(&mut self, _observer: crate::transport::events::ArcObserver) {}
    async fn send(&mut self, _data: &[u8]) -> Result<()> {
        Ok(())
    }
    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
    fn last_active_time(&self) -> crate::platform::MonotonicInstant {
        crate::platform::monotonic_now()
    }
    fn update_active_time(&mut self) {}
}
