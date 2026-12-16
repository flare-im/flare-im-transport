use super::*;
use crate::HeartbeatAppState;
use crate::compression::CompressionAlgorithm;
use crate::encryption::EncryptionAlgorithm;
use crate::protocol::SerializationFormat;
use crate::protocol::flare::core::commands::command::Type;
use std::time::Duration;

#[tokio::test]
async fn update_parser_marks_negotiation_completed() {
    let core = ClientCore::new(&ClientConfig::default());
    assert!(!core.is_negotiation_completed());

    core.update_parser(
        SerializationFormat::Protobuf,
        CompressionAlgorithm::Gzip,
        EncryptionAlgorithm::None,
    )
    .await;

    assert!(core.is_negotiation_completed());
}

#[tokio::test]
async fn wait_for_negotiation_returns_after_flag_set() {
    let core = ClientCore::new(&ClientConfig::default());
    let core = Arc::new(core);

    let waiter = {
        let core = Arc::clone(&core);
        tokio::spawn(async move {
            core.wait_for_negotiation(Duration::from_secs(1))
                .await
                .expect("negotiation wait")
        })
    };

    tokio::time::sleep(Duration::from_millis(20)).await;
    core.update_parser(
        SerializationFormat::Json,
        CompressionAlgorithm::None,
        EncryptionAlgorithm::None,
    )
    .await;

    waiter.await.expect("wait task");
}

#[tokio::test]
async fn start_heartbeat_before_negotiation_does_not_panic() {
    let core = ClientCore::new(&ClientConfig::default());
    // No connection attached; should no-op safely before negotiation.
    core.start_heartbeat(Arc::new(Mutex::new(
        Box::new(MockConnection) as Box<dyn Connection>
    )))
    .await;
    assert!(!core.is_negotiation_completed());
}

#[test]
fn heartbeat_runtime_policy_is_shared_across_core_clones() {
    let core = ClientCore::new(&ClientConfig::default());
    let cloned = core.clone();

    assert_eq!(core.heartbeat_effective_interval(), Duration::from_secs(30));
    cloned.set_heartbeat_app_state(HeartbeatAppState::Background);
    assert_eq!(
        core.heartbeat_effective_interval(),
        Duration::from_secs(120)
    );

    core.set_heartbeat_nat_timeout(Some(Duration::from_secs(40)));
    assert_eq!(
        cloned.heartbeat_effective_interval(),
        Duration::from_secs(28)
    );
}

/// 协商完成后收到计划性 CLOSE：随后的断开以类型化的关闭上报，窗口与优先接入点都在；
/// 新连接建立后清除。没收到 CLOSE、只从传输层看到停机原因时也认得出是停机（没有窗口）。
#[tokio::test]
async fn a_planned_close_is_reported_with_its_window() {
    use crate::link::{CloseKind, ServerClose};
    let mut core = ClientCore::new(&ClientConfig::default());
    core.set_client_connection(Arc::new(Mutex::new(
        Box::new(MockConnection) as Box<dyn Connection>
    )));
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.update_parser(
        SerializationFormat::Json,
        CompressionAlgorithm::None,
        EncryptionAlgorithm::None,
    )
    .await;
    core.stop_heartbeat();

    let drain = ServerClose::new(CloseKind::Drain)
        .with_retry_window(Duration::from_secs(2), Duration::from_secs(9))
        .with_prefer_ap(["ap-2"]);
    let frame = crate::protocol::frame_with_system_command(
        drain.to_command(),
        crate::protocol::Reliability::BestEffort,
    );
    let Some(Type::System(command)) = frame.command.as_ref().and_then(|c| c.r#type.as_ref()) else {
        panic!("system command");
    };
    core.handle_close_command(&frame, command, true).await;
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "DRAIN: server closed the connection".to_string(),
    ));
    assert_eq!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::ServerClose(drain))
    );

    core.handle_connection_event(&ConnectionEvent::Connected);
    assert_eq!(core.last_disconnect_reason(), None);
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "SERVER_SHUTDOWN".to_string(),
    ));
    assert_eq!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::ServerClose(ServerClose::new(
            CloseKind::ServerShutdown
        )))
    );
}

/// 协商完成后的终止类 ERROR（升级门槛）以类型化拒绝上报；非终止类 ERROR 不改变断开原因。
#[tokio::test]
async fn a_terminal_error_after_negotiation_is_reported_as_a_rejection() {
    use crate::error::ErrorCode;
    use crate::link::upgrade_required_command;
    let mut core = ClientCore::new(&ClientConfig::default());
    core.set_client_connection(Arc::new(Mutex::new(
        Box::new(MockConnection) as Box<dyn Connection>
    )));
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.update_parser(
        SerializationFormat::Json,
        CompressionAlgorithm::None,
        EncryptionAlgorithm::None,
    )
    .await;
    core.stop_heartbeat();

    let command = upgrade_required_command(30_201, Some("https://example.com/download"));
    core.handle_session_error_command(&command).await;
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "UPGRADE_REQUIRED: server rejected the session".to_string(),
    ));
    let Some(DisconnectReason::Rejected(rejection)) = core.last_disconnect_reason() else {
        panic!("expected a rejection");
    };
    assert_eq!(rejection.code, ErrorCode::UpgradeRequired);
    assert_eq!(rejection.min_build, Some(30_201));
    assert!(rejection.is_terminal());

    // 新连接清除；非终止类 ERROR（过载）不登记，断开仍按文本归类。
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.handle_session_error_command(&crate::link::overloaded_command(Duration::from_millis(500)))
        .await;
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "Stream closed by peer".to_string(),
    ));
    assert!(matches!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::PeerClosed { .. })
    ));
}

/// 心跳判死、对端关闭、读写出错、主动断开各自归类。
#[test]
fn disconnects_are_typed() {
    let core = ClientCore::new(&ClientConfig::default());
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        crate::client::heartbeat::manager::HEARTBEAT_TIMEOUT_REASON.to_string(),
    ));
    assert_eq!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::HeartbeatTimeout)
    );

    core.handle_connection_event(&ConnectionEvent::Connected);
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "Stream closed by peer".to_string(),
    ));
    assert_eq!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::PeerClosed {
            detail: "Stream closed by peer".to_string()
        })
    );

    core.handle_connection_event(&ConnectionEvent::Connected);
    core.handle_connection_event(&ConnectionEvent::Error(TransportError::connection_failed(
        "read failed",
    )));
    assert!(matches!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::TransportError { .. })
    ));

    core.handle_connection_event(&ConnectionEvent::Connected);
    core.set_disconnect_requested(true);
    core.handle_connection_event(&ConnectionEvent::Disconnected(
        crate::client::link::CLIENT_DISCONNECTED_REASON.to_string(),
    ));
    assert_eq!(
        core.last_disconnect_reason(),
        Some(DisconnectReason::ClientRequested)
    );
}

/// CONNECT_ACK 的接入信息记在连接上；等着的上层绑定在协商完成前挂上，挂上的观察者收到
/// `Connected` 与这帧 CONNECT_ACK，读得到断开原因的槽。收回发生在挂上之后时报告「已挂上」。
#[tokio::test]
async fn the_connect_ack_adopts_the_pending_binding() {
    use crate::link::ConnectAckMetadata;
    #[derive(Default)]
    struct Seen(std::sync::Mutex<Vec<&'static str>>);
    impl crate::transport::events::ConnectionObserver for Seen {
        fn on_event(&self, event: &ConnectionEvent) {
            let label = match event {
                ConnectionEvent::Connected => "connected",
                ConnectionEvent::Message(_) => "message",
                ConnectionEvent::Disconnected(_) => "disconnected",
                ConnectionEvent::Error(_) => "error",
            };
            self.0.lock().unwrap().push(label);
        }
    }

    let core = ClientCore::new(&ClientConfig::default());
    core.handle_connection_event(&ConnectionEvent::Connected);
    let seen = Arc::new(Seen::default());
    let slot = Arc::new(std::sync::OnceLock::new());
    core.set_link_binding(LinkBinding {
        observers: vec![seen.clone()],
        reason_slot: Some(Arc::clone(&slot)),
    });

    let info = ConnectAckMetadata {
        server_time_ms: Some(1_762_000_000_000),
        access_serial: Some(0),
        heartbeat_interval_hint_sec: Some(30),
        max_heartbeat_interval_sec: Some(600),
        gateway_id: Some("gw-1".to_string()),
        ap_id: None,
    };
    let mut metadata = HashMap::new();
    info.write_metadata(&mut metadata);
    let ack = crate::protocol::frame_with_system_command(
        crate::protocol::builder::connect_ack(SerializationFormat::Json, None, None, metadata),
        crate::protocol::Reliability::AtLeastOnce,
    );
    let data = crate::message::parser::PRE_NEGOTIATION_PARSER
        .serialize(&ack)
        .expect("serialize");
    core.handle_received_message(data, false).await;
    core.stop_heartbeat();

    assert!(core.is_negotiation_completed());
    assert_eq!(core.connect_ack_info(), Some(info));
    assert_eq!(*seen.0.lock().unwrap(), vec!["connected", "message"]);
    assert_eq!(core.revoke_link_binding(), BindingRevoke::AlreadyAdopted);

    core.handle_connection_event(&ConnectionEvent::Disconnected(
        "Stream closed by peer".to_string(),
    ));
    let cell = slot.get().expect("the slot is bound on adoption");
    assert!(matches!(
        cell.lock().unwrap().clone(),
        Some(DisconnectReason::PeerClosed { .. })
    ));

    let other = ClientCore::new(&ClientConfig::default());
    other.set_link_binding(LinkBinding::default());
    assert_eq!(other.revoke_link_binding(), BindingRevoke::Revoked);
    assert_eq!(other.revoke_link_binding(), BindingRevoke::Unbound);
}

/// CONNECT 被拒时，带字段的类型化拒绝记在连接上。
#[test]
fn a_rejection_keeps_its_typed_fields() {
    let core = ClientCore::new(&ClientConfig::default());
    core.handle_connection_event(&ConnectionEvent::Connected);
    core.record_connect_rejection(&crate::link::overloaded_command(Duration::from_millis(
        1500,
    )));
    let rejection = core.server_rejection().expect("rejection");
    assert_eq!(rejection.code, crate::error::ErrorCode::Overloaded);
    assert_eq!(rejection.retry_after_ms, Some(1500));
}

#[test]
fn client_connection_take_clears_shared_core_slot() {
    let mut core = ClientCore::new(&ClientConfig::default());
    let cloned = core.clone();
    core.set_client_connection(Arc::new(Mutex::new(
        Box::new(MockConnection) as Box<dyn Connection>
    )));

    assert!(cloned.take_client_connection().is_some());
    assert!(core.take_client_connection().is_none());
}

struct MockConnection;

#[async_trait::async_trait]
impl Connection for MockConnection {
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
