use super::*;
use crate::device::DevicePlatform;
use crate::kick::{DEVICE_CONFLICT_REASON, device_conflict_kicked};
use crate::protocol::{Reliability, frame_with_system_command};

struct RecordingObserver(Arc<StdMutex<Vec<ConnectionEvent>>>);

impl crate::transport::events::ConnectionObserver for RecordingObserver {
    fn on_event(&self, event: &ConnectionEvent) {
        self.0.lock().unwrap().push(event.clone());
    }
}

struct PanickingObserver;

impl crate::transport::events::ConnectionObserver for PanickingObserver {
    fn on_event(&self, _: &ConnectionEvent) {
        panic!("observer bug");
    }
}

/// 像真实传输一样：本端关闭时以给定原因（`close()` 为 `Closed by client`）同步上报一次断开，
/// 已经上报过（对端先关）就不再上报。
struct LoopbackConnection {
    core: ClientCore,
    closed: Arc<AtomicBool>,
    close_reasons: Arc<StdMutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl Connection for LoopbackConnection {
    fn add_observer(&mut self, _observer: crate::transport::events::ArcObserver) {}
    fn remove_observer(&mut self, _observer: crate::transport::events::ArcObserver) {}
    async fn send(&mut self, _data: &[u8]) -> Result<()> {
        Ok(())
    }
    async fn close(&mut self) -> Result<()> {
        self.close_with_reason("Closed by client").await
    }
    async fn close_with_reason(&mut self, reason: &str) -> Result<()> {
        self.close_reasons.lock().unwrap().push(reason.to_string());
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.core
                .handle_connection_event(&ConnectionEvent::Disconnected(reason.to_string()));
        }
        Ok(())
    }
    fn last_active_time(&self) -> crate::platform::MonotonicInstant {
        crate::platform::monotonic_now()
    }
    fn update_active_time(&mut self) {}
}

struct Harness {
    core: ClientCore,
    seen: Arc<StdMutex<Vec<ConnectionEvent>>>,
    transport_closed: Arc<AtomicBool>,
    close_reasons: Arc<StdMutex<Vec<String>>>,
}

impl Harness {
    /// 一条协商完成（Protobuf + Gzip）的连接。
    async fn negotiated() -> Self {
        Self::negotiated_with(crate::encryption::EncryptionAlgorithm::None).await
    }

    /// 一条协商完成（Protobuf + Gzip + 给定加密）的连接。
    async fn negotiated_with(encryption: crate::encryption::EncryptionAlgorithm) -> Self {
        let mut core = ClientCore::new(&ClientConfig::default());
        let transport_closed = Arc::new(AtomicBool::new(false));
        let close_reasons = Arc::new(StdMutex::new(Vec::new()));
        core.set_client_connection(Arc::new(Mutex::new(Box::new(LoopbackConnection {
            core: core.clone(),
            closed: Arc::clone(&transport_closed),
            close_reasons: Arc::clone(&close_reasons),
        }) as Box<dyn Connection>)));
        core.handle_connection_event(&ConnectionEvent::Connected);
        core.update_parser(
            crate::protocol::SerializationFormat::Protobuf,
            crate::compression::CompressionAlgorithm::Gzip,
            encryption,
        )
        .await;
        core.stop_heartbeat();
        let seen = Arc::new(StdMutex::new(Vec::new()));
        core.add_observer(Arc::new(RecordingObserver(Arc::clone(&seen))));
        Self {
            core,
            seen,
            transport_closed,
            close_reasons,
        }
    }

    async fn encode(&self, command: crate::protocol::SystemCommand) -> Vec<u8> {
        let frame = frame_with_system_command(command, Reliability::AtLeastOnce);
        self.core
            .parser
            .lock()
            .await
            .serialize(&frame)
            .expect("serialize")
    }

    /// 对端关了连接：传输上报一次断开（已经关过的不再上报）。
    fn peer_closes(&self) {
        if !self.transport_closed.swap(true, Ordering::SeqCst) {
            self.core
                .handle_connection_event(&ConnectionEvent::Disconnected(
                    "Stream closed by peer".into(),
                ));
        }
    }

    fn disconnects(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                ConnectionEvent::Disconnected(reason) => Some(reason.clone()),
                _ => None,
            })
            .collect()
    }
}

/// KICKED 先被处理：以被踢原因关闭连接，观察者收到的唯一一次断开就是 DEVICE_CONFLICT，
/// 而不是 `Closed by client`；之后对端关闭不再上报。客户端进入终态。
#[tokio::test]
async fn kick_handled_before_the_close_is_reported_once_with_its_reason() {
    let harness = Harness::negotiated().await;
    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;

    harness.core.handle_received_message(data, true).await;
    harness.peer_closes();
    harness
        .core
        .handle_connection_event(&ConnectionEvent::Error(TransportError::io(
            "connection lost",
        )));

    assert_eq!(harness.disconnects(), vec![DEVICE_CONFLICT_REASON]);
    assert!(
        !harness
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|event| matches!(event, ConnectionEvent::Error(_))),
        "a read error after the kick is not reported again"
    );
    assert_eq!(
        *harness.close_reasons.lock().unwrap(),
        vec![DEVICE_CONFLICT_REASON]
    );

    // 应用之后主动断开，照常上报
    harness.core.set_disconnect_requested(true);
    harness
        .core
        .handle_connection_event(&ConnectionEvent::Disconnected("Client disconnected".into()));
    assert_eq!(
        harness.disconnects(),
        vec![DEVICE_CONFLICT_REASON, "Client disconnected"]
    );
    assert_eq!(
        harness.core.session_ended_by_server().as_deref(),
        Some(DEVICE_CONFLICT_REASON)
    );
    assert!(!harness.core.can_send());
}

/// 协商了 AES-256-GCM 后收到明文 KICKED（链路上的人不带密钥伪造的）：客户端拒收这帧，不报被踢、
/// 不进终态，以协议错误关闭连接。同一连接上按协商加密的 KICKED 照常生效。
#[cfg(feature = "encryption-aes-gcm")]
#[tokio::test]
async fn a_plaintext_kick_after_negotiating_encryption_is_rejected_and_closes_the_link() {
    use super::inbound::NEGOTIATED_FRAME_REJECTED_REASON;
    use crate::encryption::{Aes256GcmEncryptor, EncryptionAlgorithm};

    crate::encryption::register_custom(Arc::new(
        Aes256GcmEncryptor::new(&[7u8; 32]).expect("32-byte key"),
    ));
    let forged = crate::MessageParser::new(
        crate::protocol::SerializationFormat::Protobuf,
        crate::compression::CompressionAlgorithm::Gzip,
        EncryptionAlgorithm::None,
    )
    .serialize(&frame_with_system_command(
        device_conflict_kicked(&DevicePlatform::PC, "forged"),
        Reliability::AtLeastOnce,
    ))
    .expect("serialize");

    let harness = Harness::negotiated_with(EncryptionAlgorithm::Aes256Gcm).await;
    harness.core.handle_received_message(forged, true).await;

    assert_eq!(
        harness.disconnects(),
        vec![NEGOTIATED_FRAME_REJECTED_REASON]
    );
    assert_eq!(
        *harness.close_reasons.lock().unwrap(),
        vec![NEGOTIATED_FRAME_REJECTED_REASON]
    );
    assert_eq!(harness.core.session_ended_by_server(), None);

    let genuine = Harness::negotiated_with(EncryptionAlgorithm::Aes256Gcm).await;
    let data = genuine
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;
    genuine.core.handle_received_message(data, true).await;
    assert_eq!(genuine.disconnects(), vec![DEVICE_CONFLICT_REASON]);
}

/// 排在前面的观察者 panic 过，被踢的原因照样送到其余观察者，之后加入的观察者也照常收到通知。
/// 原先持着列表锁回调，panic 毒化锁后 `if let Ok` 把此后的通知全部静默丢掉：宿主既收不到
/// 被踢，也收不到断开。
#[tokio::test]
async fn a_panicking_observer_does_not_silence_the_kick_reason() {
    let harness = Harness::negotiated().await;
    harness
        .core
        .observers
        .lock()
        .unwrap()
        .insert(0, Arc::new(PanickingObserver));

    // 修复前 panic 会穿出通知；在这里接住，只看之后的通知是否还在。
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        harness.core.notify_observers(&ConnectionEvent::Connected)
    }));
    assert!(
        matches!(
            harness.seen.lock().unwrap().last(),
            Some(ConnectionEvent::Connected)
        ),
        "the observer behind the panicking one still gets the same event"
    );

    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;
    harness.core.handle_received_message(data, true).await;
    harness.peer_closes();
    assert_eq!(harness.disconnects(), vec![DEVICE_CONFLICT_REASON]);

    let late = Arc::new(StdMutex::new(Vec::new()));
    harness
        .core
        .add_observer(Arc::new(RecordingObserver(Arc::clone(&late))));
    harness.core.set_disconnect_requested(true);
    harness
        .core
        .handle_connection_event(&ConnectionEvent::Disconnected("Client disconnected".into()));
    assert_eq!(
        late.lock().unwrap().len(),
        1,
        "observer added after the panic"
    );
}

/// 读循环里的对端关闭恰好落在被踢处理的中间：被踢处理已经把状态置为断开（对端关闭因此不等
/// 入站帧处理完），关连接时传输已被对端关掉，不再带出事件。观察者仍只收到一次 DEVICE_CONFLICT，
/// 没有前面那次对端关闭（QUIC 回环上约 1/40 的概率出现过 `["Stream closed by peer",
/// "DEVICE_CONFLICT"]`）；之后的读出错也不再上报。
#[tokio::test]
async fn a_peer_close_racing_the_kick_is_reported_as_the_kick() {
    /// 关连接时对端已经先关：读循环的对端关闭先到，本端关闭不再带出事件。
    struct PeerClosesFirst {
        core: ClientCore,
        closed: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl Connection for PeerClosesFirst {
        fn add_observer(&mut self, _observer: crate::transport::events::ArcObserver) {}
        fn remove_observer(&mut self, _observer: crate::transport::events::ArcObserver) {}
        async fn send(&mut self, _data: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn close(&mut self) -> Result<()> {
            self.close_with_reason("Closed by client").await
        }
        async fn close_with_reason(&mut self, _reason: &str) -> Result<()> {
            if !self.closed.swap(true, Ordering::SeqCst) {
                self.core
                    .handle_connection_event(&ConnectionEvent::Disconnected(
                        "Stream closed by peer".into(),
                    ));
            }
            Ok(())
        }
        fn last_active_time(&self) -> crate::platform::MonotonicInstant {
            crate::platform::monotonic_now()
        }
        fn update_active_time(&mut self) {}
    }

    let mut harness = Harness::negotiated().await;
    let core = harness.core.clone();
    harness
        .core
        .set_client_connection(Arc::new(Mutex::new(Box::new(PeerClosesFirst {
            core,
            closed: Arc::clone(&harness.transport_closed),
        }) as Box<dyn Connection>)));
    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;

    harness.core.handle_received_message(data, true).await;
    harness
        .core
        .handle_connection_event(&ConnectionEvent::Error(TransportError::io(
            "connection lost",
        )));

    assert_eq!(harness.disconnects(), vec![DEVICE_CONFLICT_REASON]);
    assert!(
        !harness
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|event| matches!(event, ConnectionEvent::Error(_))),
        "a read error after the kick is not reported again"
    );
    assert_eq!(
        harness.core.session_ended_by_server().as_deref(),
        Some(DEVICE_CONFLICT_REASON)
    );
}

/// 被踢处理关连接带出的断开与读循环的对端关闭在两个线程上同时到达：不论先后，观察者只收到
/// 一次 DEVICE_CONFLICT。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_closes_after_a_kick_are_reported_once() {
    for round in 0..200 {
        let harness = Harness::negotiated().await;
        // 被踢处理关连接之前的状态：登记了被踢原因，状态已置为断开
        harness.core.set_pending_kick(DEVICE_CONFLICT_REASON);
        harness.core.state_manager.set_disconnected();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let ours = {
            let core = harness.core.clone();
            let barrier = Arc::clone(&barrier);
            tokio::task::spawn_blocking(move || {
                barrier.wait();
                core.handle_connection_event(&ConnectionEvent::Disconnected(
                    DEVICE_CONFLICT_REASON.into(),
                ));
            })
        };
        let peer = {
            let core = harness.core.clone();
            let barrier = Arc::clone(&barrier);
            tokio::task::spawn_blocking(move || {
                barrier.wait();
                core.handle_connection_event(&ConnectionEvent::Disconnected(
                    "Stream closed by peer".into(),
                ));
            })
        };
        ours.await.unwrap();
        peer.await.unwrap();
        // 被踢处理随后的补报：已经报过，不再报
        if let Some(reason) = harness.core.take_unreported_kick() {
            harness
                .core
                .notify_observers(&ConnectionEvent::Disconnected(reason));
        }

        assert_eq!(
            harness.disconnects(),
            vec![DEVICE_CONFLICT_REASON],
            "round {round}"
        );
    }
}

/// 关连接先被处理（服务端发完 KICKED 紧接着关连接，读循环同步处理关闭）：协商标志已被复位，
/// 被踢仍按读出时的协商状态补报出去，客户端进入终态。
#[tokio::test]
async fn kick_handled_after_the_peer_closed_is_still_reported() {
    let harness = Harness::negotiated().await;
    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;

    harness.peer_closes();
    harness.core.handle_received_message(data, true).await;

    assert_eq!(
        harness.disconnects(),
        vec!["Stream closed by peer", DEVICE_CONFLICT_REASON]
    );
    assert_eq!(
        harness.core.session_ended_by_server().as_deref(),
        Some(DEVICE_CONFLICT_REASON)
    );
}

/// 旧服务端（中文说明 + metadata reason=device_conflict）的踢线同样按 DEVICE_CONFLICT 上报。
#[tokio::test]
async fn legacy_device_conflict_kicks_report_the_typed_reason() {
    let harness = Harness::negotiated().await;
    let legacy = crate::protocol::builder::kicked(
        "设备冲突：同一用户 (u1) 的同一平台 (PC) 已有其他设备在线，当前设备将被踢下线",
        Some(HashMap::from([(
            "reason".to_string(),
            b"device_conflict".to_vec(),
        )])),
    );
    let data = harness.encode(legacy).await;

    harness.core.handle_received_message(data, true).await;

    assert_eq!(harness.disconnects(), vec![DEVICE_CONFLICT_REASON]);
    assert!(harness.core.session_ended_by_server().is_some());
}

/// 只有结束会话的原因（设备冲突、应用不可用）进入终态；运维踢线照常上报原因，不进终态。
#[tokio::test]
async fn only_session_ending_kicks_end_the_session() {
    for (reason, ends) in [
        ("APP_UNAVAILABLE", true),
        ("DEVICE_KICKED", false),
        ("SESSION_REPLACED", false),
    ] {
        let harness = Harness::negotiated().await;
        let data = harness
            .encode(crate::protocol::builder::kicked(reason, None))
            .await;
        harness.core.handle_received_message(data, true).await;
        assert_eq!(harness.disconnects(), vec![reason], "{reason}");
        assert_eq!(
            harness.core.session_ended_by_server().is_some(),
            ends,
            "{reason}"
        );
    }
}

/// 协议竞速落选的连接（协商未完成时读出）与我方已请求断开时收到的 KICKED：不通知、不进终态。
#[tokio::test]
async fn kicks_on_unnegotiated_or_abandoned_connections_are_not_reported() {
    let harness = Harness::negotiated().await;
    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;
    harness.core.handle_received_message(data, false).await;
    assert!(
        harness
            .disconnects()
            .iter()
            .all(|reason| reason != DEVICE_CONFLICT_REASON),
        "{:?}",
        harness.disconnects()
    );
    assert!(harness.core.session_ended_by_server().is_none());

    let harness = Harness::negotiated().await;
    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;
    harness.core.set_disconnect_requested(true);
    harness.core.handle_received_message(data, true).await;
    assert_eq!(harness.disconnects(), vec!["Closed by client"]);
    assert!(harness.core.session_ended_by_server().is_none());
}

/// 终态只由应用显式建连解除：新连接建立时清除。
#[tokio::test]
async fn a_new_connection_clears_the_ended_session() {
    let harness = Harness::negotiated().await;
    let data = harness
        .encode(device_conflict_kicked(&DevicePlatform::PC, "new-device"))
        .await;
    harness.core.handle_received_message(data, true).await;
    assert!(harness.core.session_ended_by_server().is_some());

    harness
        .core
        .handle_connection_event(&ConnectionEvent::Connected);
    assert!(harness.core.session_ended_by_server().is_none());
}
