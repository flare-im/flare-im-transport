use super::*;
use crate::common::message::ValidationMiddleware;
use crate::common::platform::{MonotonicInstant, monotonic_now};
use crate::transport::connection::Connection;
use crate::transport::events::ArcObserver;

struct TestConnection {
    last_active: MonotonicInstant,
}

#[async_trait]
impl Connection for TestConnection {
    fn add_observer(&mut self, _observer: ArcObserver) {}

    fn remove_observer(&mut self, _observer: ArcObserver) {}

    async fn send(&mut self, _data: &[u8]) -> Result<()> {
        self.last_active = monotonic_now();
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn last_active_time(&self) -> MonotonicInstant {
        self.last_active
    }

    fn update_active_time(&mut self) {
        self.last_active = monotonic_now();
    }
}

#[test]
fn negotiation_uses_server_default_when_client_format_unspecified() {
    let config = ServerConfig::default().with_format(SerializationFormat::Protobuf);
    let core = ServerCore::new(&config, None);
    let negotiation = negotiation::NegotiationResult::default();

    let (format, compression, encryption) = core.determine_negotiation_result(&negotiation);

    assert_eq!(format, SerializationFormat::Protobuf);
    assert_eq!(compression, config.default_compression);
    assert_eq!(encryption, config.default_encryption);
}

/// 客户端没指定压缩时，服务端默认压缩只在客户端声明能解时才用；客户端指定的压缩照用。
/// 以前没指定就用服务端默认（网关是 gzip），不带 gzip 解压器的客户端解不开此后的帧。
#[test]
fn server_default_compression_needs_the_clients_declared_support() {
    let config = ServerConfig::default().with_compression(CompressionAlgorithm::Gzip);
    let core = ServerCore::new(&config, None);

    let undeclared = negotiation::NegotiationResult::default();
    let (_, compression, _) = core.determine_negotiation_result(&undeclared);
    assert_eq!(compression, CompressionAlgorithm::None);

    let accepts_gzip = negotiation::NegotiationResult {
        accepted_compressions: vec![CompressionAlgorithm::Gzip],
        ..Default::default()
    };
    let (_, compression, _) = core.determine_negotiation_result(&accepts_gzip);
    assert_eq!(compression, CompressionAlgorithm::Gzip);

    let accepts_other = negotiation::NegotiationResult {
        accepted_compressions: vec![CompressionAlgorithm::Zstd],
        ..Default::default()
    };
    let (_, compression, _) = core.determine_negotiation_result(&accepts_other);
    assert_eq!(compression, CompressionAlgorithm::None);

    let no_server_default = ServerCore::new(&ServerConfig::default(), None);
    let (_, compression, _) = no_server_default.determine_negotiation_result(&accepts_gzip);
    assert_eq!(compression, CompressionAlgorithm::None);

    let requests_gzip = negotiation::NegotiationResult {
        compression: CompressionAlgorithm::Gzip,
        ..Default::default()
    };
    let (_, compression, _) = no_server_default.determine_negotiation_result(&requests_gzip);
    assert_eq!(compression, CompressionAlgorithm::Gzip);
}

#[test]
fn negotiation_honors_explicit_client_format_metadata() {
    let config = ServerConfig::default().with_format(SerializationFormat::Protobuf);
    let core = ServerCore::new(&config, None);
    let negotiation = negotiation::NegotiationResult {
        serialization_format: SerializationFormat::Json,
        serialization_format_specified: true,
        ..Default::default()
    };

    let (format, _, _) = core.determine_negotiation_result(&negotiation);

    assert_eq!(format, SerializationFormat::Json);
}

#[tokio::test]
async fn shared_pipeline_is_reused_for_same_negotiation_profile() {
    let config = ServerConfig::default().with_format(SerializationFormat::Protobuf);
    let mut core = ServerCore::new(&config, None);
    core.add_middleware(Arc::new(ValidationMiddleware::new("noop", |_| Ok(()))))
        .await;

    for connection_id in ["conn1", "conn2"] {
        core.connection_manager
            .add_connection(
                connection_id.to_string(),
                Box::new(TestConnection {
                    last_active: monotonic_now(),
                }),
                Some("user1".to_string()),
                false,
            )
            .unwrap();

        core.finalize_negotiation_after_ack(
            connection_id,
            SerializationFormat::Protobuf,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::None,
        )
        .await;
    }

    let first_pipeline = core
        .connection_manager
        .get_connection("conn1")
        .and_then(|(_, info)| info.cached_pipeline)
        .expect("first connection should have cached pipeline");
    let second_pipeline = core
        .connection_manager
        .get_connection("conn2")
        .and_then(|(_, info)| info.cached_pipeline)
        .expect("second connection should have cached pipeline");

    assert!(
        Arc::ptr_eq(&first_pipeline, &second_pipeline),
        "connections with the same negotiated parser profile should share one pipeline"
    );
}

/// 记下写到连接上的每一帧。
struct RecordingConnection {
    sent: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    last_active: MonotonicInstant,
}

#[async_trait]
impl Connection for RecordingConnection {
    fn add_observer(&mut self, _observer: ArcObserver) {}

    fn remove_observer(&mut self, _observer: ArcObserver) {}

    async fn send(&mut self, data: &[u8]) -> Result<()> {
        self.sent.lock().unwrap().push(data.to_vec());
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn last_active_time(&self) -> MonotonicInstant {
        self.last_active
    }

    fn update_active_time(&mut self) {
        self.last_active = monotonic_now();
    }
}

/// 认证器总是给出同一个拒绝结果。
struct Reject(crate::server::auth::AuthResult);

#[async_trait]
impl Authenticator for Reject {
    async fn authenticate(
        &self,
        _token: &str,
        _connection_id: &str,
        _device_info: Option<&crate::common::device::DeviceInfo>,
        _metadata: Option<&HashMap<String, Vec<u8>>>,
    ) -> Result<crate::server::auth::AuthResult> {
        Ok(self.0.clone())
    }
}

/// 被拒的 CONNECT 在关连接前收到一个 ERROR 帧（协商前 JSON）：类型化原因原样下发，
/// 其余文本一律换成拒绝类别的错误码。认证器给了结论的是 AUTHENTICATION_FAILED；
/// 暂时性拒绝（认证依赖读不到）是 SERVICE_UNAVAILABLE，客户端据此退避重连，
/// 而不是换令牌或终止会话。
#[tokio::test]
async fn rejected_connect_tells_the_client_why_before_the_close() {
    use crate::common::error::ErrorCode;
    use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::common::protocol::flare::core::commands::{command, system_command};
    use crate::server::auth::AuthResult;
    for (auth_result, expected_code, expected_message) in [
        (
            AuthResult::failure("TENANT_UNAVAILABLE".to_string()),
            ErrorCode::AuthenticationFailed,
            "TENANT_UNAVAILABLE",
        ),
        (
            AuthResult::failure("Token 无效或已过期".to_string()),
            ErrorCode::AuthenticationFailed,
            "AUTHENTICATION_FAILED",
        ),
        (
            AuthResult::retryable_failure("tenant runtime projection unavailable".to_string()),
            ErrorCode::ServiceUnavailable,
            "SERVICE_UNAVAILABLE",
        ),
        (
            AuthResult::retryable_failure("TENANT_RUNTIME_UNREADABLE".to_string()),
            ErrorCode::ServiceUnavailable,
            "TENANT_RUNTIME_UNREADABLE",
        ),
    ] {
        let config = ServerConfig::default().enable_auth();
        let core =
            ServerCore::new(&config, None).with_authenticator(Some(Arc::new(Reject(auth_result))));
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let connection: Arc<tokio::sync::Mutex<Box<dyn Connection>>> =
            Arc::new(tokio::sync::Mutex::new(Box::new(RecordingConnection {
                sent: sent.clone(),
                last_active: monotonic_now(),
            })));
        let connect = frame_with_system_command(
            crate::common::protocol::builder::connect(
                SerializationFormat::Json,
                HashMap::from([("token".to_string(), b"t".to_vec())]),
            ),
            Reliability::AtLeastOnce,
        );

        let error = core
            .handle_connect_complete(&connect, "c1", connection)
            .await
            .expect_err("CONNECT must be rejected");

        assert_eq!(error.code(), Some(expected_code), "{error}");
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1, "exactly the rejection frame, no CONNECT_ACK");
        let frame = PRE_NEGOTIATION_PARSER.parse(&sent[0]).expect("JSON frame");
        let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
            panic!("system command expected");
        };
        assert_eq!(system.r#type, system_command::Type::Error as i32);
        assert_eq!(system.message, expected_message);
        assert_eq!(
            system.metadata.get("code").map(Vec::as_slice),
            Some(expected_code.as_str().as_bytes())
        );
    }
}

#[test]
fn upgrade_details_are_not_invented_when_the_floor_is_unreadable() {
    use crate::common::constants::metadata_keys;
    let upgrade = crate::server::auth::UpgradeRequired {
        min_build: 20302,
        release_hint: Some("https://example.com/download".to_string()),
    };
    assert_eq!(
        upgrade_required_details(&upgrade_required_error(&upgrade)),
        Some((20302, Some("https://example.com/download".to_string())))
    );
    let with_params =
        |params: Option<HashMap<String, String>>| crate::common::error::TransportError::Localized {
            code: crate::common::error::ErrorCode::UpgradeRequired,
            reason: "UPGRADE_REQUIRED".to_string(),
            details: None,
            params,
            timestamp: chrono::Utc::now(),
        };
    assert_eq!(upgrade_required_details(&with_params(None)), None);
    assert_eq!(
        upgrade_required_details(&with_params(Some(HashMap::new()))),
        None
    );
    assert_eq!(
        upgrade_required_details(&with_params(Some(HashMap::from([(
            metadata_keys::MIN_BUILD.to_string(),
            "20x".to_string()
        )])))),
        None
    );
}

/// 版本门禁拒绝以 UPGRADE_REQUIRED 下发，带最低构建号与升级说明；客户端把它读成终止类拒绝，
/// 而不是鉴权失败或服务不可用。
#[tokio::test]
async fn upgrade_rejection_reaches_the_client_as_upgrade_required() {
    use crate::common::ServerRejection;
    use crate::common::error::ErrorCode;
    use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::common::protocol::flare::core::commands::command;
    use crate::server::auth::AuthResult;

    let config = ServerConfig::default().enable_auth();
    let core = ServerCore::new(&config, None).with_authenticator(Some(Arc::new(Reject(
        AuthResult::upgrade_required(30_201, Some("https://example.com/download".to_string())),
    ))));
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let connection: Arc<tokio::sync::Mutex<Box<dyn Connection>>> =
        Arc::new(tokio::sync::Mutex::new(Box::new(RecordingConnection {
            sent: sent.clone(),
            last_active: monotonic_now(),
        })));
    let connect = frame_with_system_command(
        crate::common::protocol::builder::connect(
            SerializationFormat::Json,
            HashMap::from([("token".to_string(), b"t".to_vec())]),
        ),
        Reliability::AtLeastOnce,
    );

    let error = core
        .handle_connect_complete(&connect, "c1", connection)
        .await
        .expect_err("CONNECT must be rejected");
    assert_eq!(error.code(), Some(ErrorCode::UpgradeRequired), "{error}");

    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 1, "exactly the rejection frame, no CONNECT_ACK");
    let frame = PRE_NEGOTIATION_PARSER.parse(&sent[0]).expect("JSON frame");
    let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
        panic!("system command expected");
    };
    let rejection = ServerRejection::from_command(&system);
    assert_eq!(rejection.code, ErrorCode::UpgradeRequired);
    assert_eq!(rejection.min_build, Some(30_201));
    assert_eq!(
        rejection.release_hint.as_deref(),
        Some("https://example.com/download")
    );
    assert!(rejection.is_terminal());
}

/// 记下被调用的次数，总是放行。
#[derive(Default)]
struct CountingAuthenticator(std::sync::atomic::AtomicUsize);

#[async_trait]
impl Authenticator for CountingAuthenticator {
    async fn authenticate(
        &self,
        _token: &str,
        _connection_id: &str,
        _device_info: Option<&crate::common::device::DeviceInfo>,
        _metadata: Option<&HashMap<String, Vec<u8>>>,
    ) -> Result<crate::server::auth::AuthResult> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(crate::server::auth::AuthResult::failure(
            "Token 无效或已过期".to_string(),
        ))
    }
}

/// 协议版本不被支持：在认证之前就以 PROTOCOL_VERSION_MISMATCH（3001）拒绝，ERROR 帧里的原因与
/// 类别都是它；支持的版本照常走认证。
#[tokio::test]
async fn an_unsupported_protocol_version_is_rejected_before_authentication() {
    use crate::common::constants::metadata_keys;
    use crate::common::error::ErrorCode;
    use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::common::protocol::flare::core::commands::{command, system_command};

    let authenticator = Arc::new(CountingAuthenticator::default());
    let core = ServerCore::new(&ServerConfig::default().enable_auth(), None)
        .with_authenticator(Some(authenticator.clone()));
    let connect = |version: &str| {
        frame_with_system_command(
            crate::common::protocol::builder::connect(
                SerializationFormat::Json,
                HashMap::from([
                    ("token".to_string(), b"t".to_vec()),
                    (
                        metadata_keys::PROTOCOL_VERSION.to_string(),
                        version.as_bytes().to_vec(),
                    ),
                ]),
            ),
            Reliability::AtLeastOnce,
        )
    };
    let recording = || {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let connection: Arc<tokio::sync::Mutex<Box<dyn Connection>>> =
            Arc::new(tokio::sync::Mutex::new(Box::new(RecordingConnection {
                sent: sent.clone(),
                last_active: monotonic_now(),
            })));
        (sent, connection)
    };

    let (sent, connection) = recording();
    let error = core
        .handle_connect_complete(&connect("9.9.9"), "c1", connection)
        .await
        .expect_err("an unsupported version is rejected");
    assert_eq!(error.code(), Some(ErrorCode::ProtocolVersionMismatch));
    assert_eq!(
        authenticator.0.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the version is checked before authentication"
    );
    let frame = {
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        PRE_NEGOTIATION_PARSER.parse(&sent[0]).expect("JSON frame")
    };
    let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
        panic!("system command expected");
    };
    assert_eq!(system.r#type, system_command::Type::Error as i32);
    assert_eq!(system.message, "PROTOCOL_VERSION_MISMATCH");
    assert_eq!(
        system.metadata.get("code").map(Vec::as_slice),
        Some(b"PROTOCOL_VERSION_MISMATCH".as_slice())
    );

    let (_, connection) = recording();
    let error = core
        .handle_connect_complete(
            &connect(crate::common::constants::PROTOCOL_VERSION),
            "c2",
            connection,
        )
        .await
        .expect_err("the token is rejected");
    assert_eq!(error.code(), Some(ErrorCode::AuthenticationFailed));
    assert_eq!(authenticator.0.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// CONNECT_ACK 带上服务端时间、清单 serial（没有认证器时是 0）、心跳建议、网关与接入点 ID；
/// 没配置的不带。
#[tokio::test]
async fn the_connect_ack_carries_the_access_info() {
    use crate::common::link::ConnectAckInfo;
    use crate::common::protocol::flare::core::commands::command;

    let config = ServerConfig::default()
        .with_gateway_id("gw-bj-1")
        .with_ap_id("ap-bj-a");
    let core = ServerCore::new(&config, None);
    let connect = frame_with_system_command(
        crate::common::protocol::builder::connect(SerializationFormat::Json, HashMap::new()),
        Reliability::AtLeastOnce,
    );
    let ack_info = |frame: Frame| {
        let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
            panic!("system command expected");
        };
        ConnectAckInfo::from_metadata(&system.metadata)
    };

    let before = crate::common::platform::wall_clock_ms();
    let (ack, _) = core
        .handle_connect_message(&connect, "c1")
        .await
        .expect("negotiated");
    let info = ack_info(ack);
    assert!(
        info.server_time_ms.is_some_and(|ms| ms >= before),
        "{info:?}"
    );
    assert_eq!(info.access_serial, Some(0));
    assert_eq!(
        info.heartbeat_interval_hint_sec,
        Some(config.default_heartbeat.interval.as_secs() as u32)
    );
    assert_eq!(info.gateway_id.as_deref(), Some("gw-bj-1"));
    assert_eq!(info.ap_id.as_deref(), Some("ap-bj-a"));

    let bare = ServerCore::new(&ServerConfig::default(), None);
    let (ack, _) = bare
        .handle_connect_message(&connect, "c2")
        .await
        .expect("negotiated");
    let info = ack_info(ack);
    assert_eq!(info.gateway_id, None);
    assert_eq!(info.ap_id, None);
}

/// 按租户给 serial 的认证器：两个应用共用一个网关，各自的连接只看到自己应用的 serial。
struct AppSerials;

#[async_trait]
impl Authenticator for AppSerials {
    async fn authenticate(
        &self,
        token: &str,
        _connection_id: &str,
        _device_info: Option<&crate::common::device::DeviceInfo>,
        _metadata: Option<&HashMap<String, Vec<u8>>>,
    ) -> Result<crate::server::auth::AuthResult> {
        let serial = if token == "app-a" { 42 } else { 7 };
        Ok(
            crate::server::auth::AuthResult::success(Some(format!("user-{token}")))
                .with_tenant_id(token)
                .with_access_serial(serial),
        )
    }
}

#[tokio::test]
async fn the_connect_ack_reports_the_serial_of_the_connection_app() {
    use crate::common::link::ConnectAckInfo;
    use crate::common::protocol::flare::core::commands::command;

    let config = ServerConfig {
        auth_enabled: true,
        ..Default::default()
    };
    let core = ServerCore::new(&config, None).with_authenticator(Some(Arc::new(AppSerials)));
    for (token, serial) in [("app-a", 42), ("app-b", 7)] {
        let connect = frame_with_system_command(
            crate::common::protocol::builder::connect(
                SerializationFormat::Json,
                HashMap::from([("token".to_string(), token.as_bytes().to_vec())]),
            ),
            Reliability::AtLeastOnce,
        );
        let (ack, _) = core
            .handle_connect_message(&connect, token)
            .await
            .expect("negotiated");
        let Some(command::Type::System(system)) = ack.command.and_then(|c| c.r#type) else {
            panic!("system command expected");
        };
        assert_eq!(
            ConnectAckInfo::from_metadata(&system.metadata).access_serial,
            Some(serial),
            "{token}"
        );
    }
}

/// 认证器本身出错（按 trait 约定是系统错误）。
struct BrokenAuthenticator;

#[async_trait]
impl Authenticator for BrokenAuthenticator {
    async fn authenticate(
        &self,
        _token: &str,
        _connection_id: &str,
        _device_info: Option<&crate::common::device::DeviceInfo>,
        _metadata: Option<&HashMap<String, Vec<u8>>>,
    ) -> Result<crate::server::auth::AuthResult> {
        Err(crate::common::error::TransportError::System(
            "tenant db pool timed out".to_string(),
        ))
    }
}

/// 认证器出错不是对令牌的结论：按可重试的 SERVICE_UNAVAILABLE 拒绝（与暂时性拒绝一致），
/// 客户端退避重连。报成 AUTHENTICATION_FAILED 会让客户端去换一个本来有效的令牌。错误文本
/// 不下发给客户端。
#[tokio::test]
async fn authenticator_errors_are_retryable_rejections() {
    use crate::common::error::ErrorCode;
    use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::common::protocol::flare::core::commands::{command, system_command};
    let core = ServerCore::new(&ServerConfig::default().enable_auth(), None)
        .with_authenticator(Some(Arc::new(BrokenAuthenticator)));
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let connection: Arc<tokio::sync::Mutex<Box<dyn Connection>>> =
        Arc::new(tokio::sync::Mutex::new(Box::new(RecordingConnection {
            sent: sent.clone(),
            last_active: monotonic_now(),
        })));
    let connect = frame_with_system_command(
        crate::common::protocol::builder::connect(
            SerializationFormat::Json,
            HashMap::from([("token".to_string(), b"t".to_vec())]),
        ),
        Reliability::AtLeastOnce,
    );

    let error = core
        .handle_connect_complete(&connect, "c1", connection)
        .await
        .expect_err("CONNECT must be rejected");

    assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable), "{error}");
    assert!(ErrorCode::ServiceUnavailable.is_retryable());
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 1, "exactly the rejection frame, no CONNECT_ACK");
    let frame = PRE_NEGOTIATION_PARSER.parse(&sent[0]).expect("JSON frame");
    let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
        panic!("system command expected");
    };
    assert_eq!(system.r#type, system_command::Type::Error as i32);
    assert_eq!(system.message, "SERVICE_UNAVAILABLE");
    assert_eq!(
        system.metadata.get("code").map(Vec::as_slice),
        Some(b"SERVICE_UNAVAILABLE".as_slice())
    );
}

/// 认证器说通过却没给出用户（或给了空用户）时拒绝 CONNECT，不拿客户端自报的 user_id 顶上：
/// 否则持任意有效令牌的客户端报上别人的 user_id，连接就绑到了别人名下。
#[tokio::test]
async fn authenticated_result_without_a_user_is_rejected() {
    use crate::common::error::ErrorCode;
    use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::common::protocol::flare::core::commands::{command, system_command};
    use crate::server::auth::AuthResult;
    for auth_result in [
        AuthResult::success(None),
        AuthResult::success(Some("  ".to_string())),
        AuthResult::success_with_metadata(None, HashMap::new()).with_tenant_id("tenant-a"),
    ] {
        let devices = Arc::new(DeviceManager::new(
            crate::common::device::DeviceConflictStrategy::PlatformExclusive,
        ));
        let core = ServerCore::new(&ServerConfig::default().enable_auth(), None)
            .with_device_manager(Some(devices.clone()))
            .with_authenticator(Some(Arc::new(Reject(auth_result))));
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        core.connection_manager
            .add_connection(
                "c1".to_string(),
                Box::new(RecordingConnection {
                    sent: sent.clone(),
                    last_active: monotonic_now(),
                }),
                None,
                true,
            )
            .unwrap();
        let (connection, _) = core.connection_manager.get_connection("c1").unwrap();
        let connect = frame_with_system_command(
            crate::common::protocol::builder::connect(
                SerializationFormat::Json,
                HashMap::from([
                    ("token".to_string(), b"t".to_vec()),
                    ("user_id".to_string(), b"victim".to_vec()),
                    ("device_id".to_string(), b"d1".to_vec()),
                    ("platform".to_string(), b"web".to_vec()),
                ]),
            ),
            Reliability::AtLeastOnce,
        );

        let error = core
            .handle_connect_complete(&connect, "c1", connection)
            .await
            .expect_err("CONNECT without an authenticated user must be rejected");

        assert_eq!(error.code(), Some(ErrorCode::AuthenticationFailed));
        let sent = sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1, "exactly the rejection frame, no CONNECT_ACK");
        let frame = PRE_NEGOTIATION_PARSER.parse(&sent[0]).expect("JSON frame");
        let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
            panic!("system command expected");
        };
        assert_eq!(system.r#type, system_command::Type::Error as i32);
        let (_, info) = core.connection_manager.get_connection("c1").unwrap();
        assert_eq!(info.user_id, None, "the declared user must not be bound");
        assert!(
            core.connection_manager
                .get_user_connections(&DeviceOwner::new(None, "victim"))
                .is_empty()
        );
        assert!(
            devices
                .get_user_connections(&DeviceOwner::new(None, "victim"))
                .await
                .is_empty()
        );
    }
}

#[test]
fn only_typed_reasons_reach_the_client() {
    assert!(is_typed_reason("TENANT_UNAVAILABLE"));
    assert!(is_typed_reason("TOKEN_REVOKED2"));
    for reason in [
        "",
        "tenant",
        "Token 无效或已过期",
        "验证过程出错: db",
        "_X",
        "A B",
    ] {
        assert!(!is_typed_reason(reason), "{reason}");
    }
    assert!(!is_typed_reason(&"A".repeat(65)));
}

/// `on_connect` 总是按给定错误失败，模拟业务层登记会话时被拒（如租户刚停用）。
struct FailingConnect(crate::common::error::TransportError);

#[async_trait]
impl ServerEventHandler for FailingConnect {
    async fn on_connect(&self, _connection_id: &str) -> Result<()> {
        Err(self.0.clone())
    }
}

/// CONNECT_ACK 之后 `on_connect` 才失败（认证时租户缓存还是 active，登记会话时租户已停用）：
/// 客户端先收到 ACK，再收到按协商格式编码、带原因的 KICKED，然后才关连接。原因只在是类型化
/// 错误码时原样下发，否则只给错误码本身，内部错误文本不下发。
#[tokio::test]
async fn connect_failing_after_the_ack_tells_the_client_why_before_the_close() {
    use crate::common::error::{ErrorCode, TransportError};
    use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::common::protocol::flare::core::commands::{command, system_command};
    for (error, reason, code) in [
        (
            TransportError::localized(ErrorCode::PermissionDenied, "TENANT_UNAVAILABLE"),
            "TENANT_UNAVAILABLE",
            "PERMISSION_DENIED",
        ),
        (
            TransportError::localized(
                ErrorCode::ServiceUnavailable,
                "Signaling login failed: online unreachable",
            ),
            "SERVICE_UNAVAILABLE",
            "SERVICE_UNAVAILABLE",
        ),
        (
            TransportError::System("internal state".to_string()),
            "CONNECTION_FAILED",
            "CONNECTION_FAILED",
        ),
    ] {
        let core = ServerCore::new(&ServerConfig::default().enable_auth(), None)
            .with_authenticator(Some(Arc::new(TenantTokens)))
            .with_event_handler(Some(Arc::new(FailingConnect(error.clone()))));
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        core.connection_manager
            .add_connection(
                "c1".to_string(),
                Box::new(RecordingConnection {
                    sent: sent.clone(),
                    last_active: monotonic_now(),
                }),
                None,
                true,
            )
            .unwrap();
        let (connection, _) = core.connection_manager.get_connection("c1").unwrap();
        // 协商成 Protobuf：KICKED 必须按协商格式编码，而不是协商前的 JSON
        let connect = frame_with_system_command(
            crate::common::protocol::builder::connect(
                SerializationFormat::Protobuf,
                HashMap::from([
                    ("token".to_string(), b"u1@tenant-a".to_vec()),
                    ("device_id".to_string(), b"d1".to_vec()),
                    ("platform".to_string(), b"web".to_vec()),
                ]),
            ),
            Reliability::AtLeastOnce,
        );
        let (format, compression, encryption) = core
            .determine_negotiation_result(&negotiation::parse_connect_message(&connect).unwrap());
        assert_eq!(format, SerializationFormat::Protobuf);

        let failed = core
            .handle_connect_complete(&connect, "c1", connection)
            .await
            .expect_err("on_connect failure must fail the CONNECT");

        assert_eq!(failed.code(), error.code());
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 2, "{reason}: CONNECT_ACK, then the rejection");
        let system_of = |frame: Frame| {
            let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
                panic!("system command expected");
            };
            system
        };
        // parser 解析时会自动识别格式，编码只能看字节：ACK 是协商前 JSON，KICKED 是协商出的
        // Protobuf（默认配置不压缩、不加密）
        assert!(
            sent[0].starts_with(b"{"),
            "CONNECT_ACK is pre-negotiation JSON"
        );
        assert!(
            !sent[1].starts_with(b"{"),
            "{reason}: KICKED must use the negotiated encoding, not pre-negotiation JSON"
        );
        let ack = system_of(PRE_NEGOTIATION_PARSER.parse(&sent[0]).expect("JSON ACK"));
        assert_eq!(ack.r#type, system_command::Type::ConnectAck as i32);
        let kicked = system_of(
            MessageParser::new(format, compression, encryption)
                .parse(&sent[1])
                .expect("KICKED in the negotiated format"),
        );
        assert_eq!(kicked.r#type, system_command::Type::Kicked as i32);
        assert_eq!(kicked.message, reason);
        assert_eq!(
            kicked.metadata.get("reason").map(Vec::as_slice),
            Some(reason.as_bytes())
        );
        assert_eq!(
            kicked.metadata.get("code").map(Vec::as_slice),
            Some(code.as_bytes())
        );
    }
}

/// 令牌形如 `user@tenant`，认证结果只看令牌，客户端自报的 user_id / tenant_id 一概不看。
struct TenantTokens;

#[async_trait]
impl Authenticator for TenantTokens {
    async fn authenticate(
        &self,
        token: &str,
        _connection_id: &str,
        _device_info: Option<&crate::common::device::DeviceInfo>,
        _metadata: Option<&HashMap<String, Vec<u8>>>,
    ) -> Result<crate::server::auth::AuthResult> {
        let (user_id, tenant_id) = token.split_once('@').expect("user@tenant token");
        Ok(
            crate::server::auth::AuthResult::success(Some(user_id.to_string()))
                .with_tenant_id(tenant_id),
        )
    }
}

fn device_core(config: &ServerConfig) -> (ServerCore, Arc<DeviceManager>) {
    let devices = Arc::new(DeviceManager::new(
        crate::common::device::DeviceConflictStrategy::PlatformExclusive,
    ));
    let core = ServerCore::new(config, None)
        .with_device_manager(Some(devices.clone()))
        .with_authenticator(Some(Arc::new(TenantTokens)));
    (core, devices)
}

/// 走一遍 CONNECT 协商，返回 CONNECT_ACK 里带回的被踢连接。
async fn connect(core: &ServerCore, connection_id: &str, metadata: &[(&str, &str)]) -> Vec<String> {
    use crate::common::protocol::flare::core::commands::command;
    core.connection_manager
        .add_connection(
            connection_id.to_string(),
            Box::new(TestConnection {
                last_active: monotonic_now(),
            }),
            None,
            true,
        )
        .unwrap();
    let frame = frame_with_system_command(
        crate::common::protocol::builder::connect(
            SerializationFormat::Json,
            metadata
                .iter()
                .map(|(key, value)| (key.to_string(), value.as_bytes().to_vec()))
                .collect(),
        ),
        Reliability::AtLeastOnce,
    );
    let (ack, _) = core
        .handle_connect_message(&frame, connection_id)
        .await
        .expect("CONNECT accepted");
    let Some(command::Type::System(system)) = ack.command.and_then(|c| c.r#type) else {
        panic!("CONNECT_ACK expected");
    };
    system
        .metadata
        .get("conflict_connections")
        .map(|raw| serde_json::from_slice(raw).expect("conflict list"))
        .unwrap_or_default()
}

fn connection_tenant(core: &ServerCore, connection_id: &str) -> Option<String> {
    core.connection_manager
        .get_connection(connection_id)
        .and_then(|(_, info)| info.metadata.get(TENANT_ID_METADATA_KEY).cloned())
}

/// SEC-04/SEC-07（W3-01 §3.3）：两个租户里 user_id 相同、平台相同的设备互不顶掉；
/// 同一租户内仍按平台互斥策略冲突。
#[tokio::test]
async fn connect_scopes_device_conflicts_to_the_authenticated_tenant() {
    let (core, devices) = device_core(&ServerConfig::default().enable_auth());
    let android = |token: &'static str, device: &'static str| {
        [
            ("token", token),
            ("device_id", device),
            ("platform", "android"),
        ]
    };

    assert!(
        connect(&core, "b-1", &android("shared@tenant-b", "b1"))
            .await
            .is_empty()
    );
    assert_eq!(
        connect(&core, "a-1", &android("shared@tenant-a", "a1")).await,
        Vec::<String>::new(),
        "其他租户的同平台设备不能被顶掉"
    );
    assert_eq!(
        connect(&core, "a-2", &android("shared@tenant-a", "a2")).await,
        vec!["a-1".to_string()],
        "同租户同平台仍然冲突"
    );

    assert!(core.connection_manager.get_connection("b-1").is_some());
    assert!(core.connection_manager.get_connection("a-1").is_none());
    assert_eq!(
        devices
            .get_user_connections(&DeviceOwner::new(Some("tenant-b"), "shared"))
            .await,
        vec!["b-1".to_string()]
    );
    assert_eq!(
        devices
            .get_user_connections(&DeviceOwner::new(Some("tenant-a"), "shared"))
            .await,
        vec!["a-2".to_string()]
    );
    assert_eq!(connection_tenant(&core, "a-2").as_deref(), Some("tenant-a"));
    assert_eq!(connection_tenant(&core, "b-1").as_deref(), Some("tenant-b"));
}

/// 启用认证时设备分桶只认令牌里的身份：客户端在 CONNECT 里报别人的 user_id / tenant_id
/// 不能把自己塞进别人的桶，也就踢不掉别人的设备。
#[tokio::test]
async fn connect_ignores_client_declared_identity_when_auth_is_enabled() {
    let (core, devices) = device_core(&ServerConfig::default().enable_auth());
    let attacker = DeviceOwner::new(Some("tenant-a"), "attacker");

    // 受害者在两个租户里各有一台 iOS
    for (connection_id, token) in [
        ("victim-a", "victim@tenant-a"),
        ("victim-b", "victim@tenant-b"),
    ] {
        connect(
            &core,
            connection_id,
            &[("token", token), ("device_id", "v1"), ("platform", "ios")],
        )
        .await;
    }
    // 攻击者持自己的令牌，却在 CONNECT 里自报受害者的 user_id 和租户
    let kicked = connect(
        &core,
        "attacker-1",
        &[
            ("token", "attacker@tenant-a"),
            ("device_id", "x1"),
            ("platform", "ios"),
            ("user_id", "victim"),
            (TENANT_ID_METADATA_KEY, "tenant-b"),
        ],
    )
    .await;

    assert!(kicked.is_empty(), "{kicked:?}");
    for (connection_id, tenant) in [("victim-a", "tenant-a"), ("victim-b", "tenant-b")] {
        assert!(
            core.connection_manager
                .get_connection(connection_id)
                .is_some(),
            "{connection_id} must stay connected"
        );
        assert_eq!(
            devices
                .get_user_connections(&DeviceOwner::new(Some(tenant), "victim"))
                .await,
            vec![connection_id.to_string()]
        );
    }
    assert_eq!(
        devices.get_user_connections(&attacker).await,
        vec!["attacker-1".to_string()]
    );
    assert_eq!(
        connection_tenant(&core, "attacker-1").as_deref(),
        Some("tenant-a")
    );
}

/// 按用户投递只落在认证租户内：两个租户里 user_id 相同的用户各自登录，发给其中一个租户的
/// 帧不会写到另一个租户的连接上。
#[tokio::test]
async fn send_to_user_is_scoped_to_the_authenticated_tenant() {
    let (core, _) = device_core(&ServerConfig::default().enable_auth());
    let mut sent = HashMap::new();
    for (connection_id, token) in [("a-1", "shared@tenant-a"), ("b-1", "shared@tenant-b")] {
        let frames = Arc::new(std::sync::Mutex::new(Vec::new()));
        core.connection_manager
            .add_connection(
                connection_id.to_string(),
                Box::new(RecordingConnection {
                    sent: frames.clone(),
                    last_active: monotonic_now(),
                }),
                None,
                true,
            )
            .unwrap();
        let connect = frame_with_system_command(
            crate::common::protocol::builder::connect(
                SerializationFormat::Json,
                HashMap::from([
                    ("token".to_string(), token.as_bytes().to_vec()),
                    ("device_id".to_string(), connection_id.as_bytes().to_vec()),
                    ("platform".to_string(), b"web".to_vec()),
                ]),
            ),
            Reliability::AtLeastOnce,
        );
        core.handle_connect_message(&connect, connection_id)
            .await
            .expect("CONNECT accepted");
        sent.insert(connection_id, frames);
    }

    let ping = frame_with_system_command(
        crate::common::protocol::builder::ping(),
        Reliability::BestEffort,
    );
    core.send_to_user(&DeviceOwner::new(Some("tenant-a"), "shared"), &ping)
        .await
        .expect("send to the tenant-a user");

    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    while sent["a-1"].lock().unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "tenant-a never got the frame"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // 写队列异步落盘：给另一租户的连接留出同样的机会，确认它确实什么都没收到
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(sent["a-1"].lock().unwrap().len(), 1);
    assert!(
        sent["b-1"].lock().unwrap().is_empty(),
        "tenant-b's same-named user must not receive tenant-a's frame"
    );
}

/// 未启用认证时沿用客户端自报的租户；没报租户的连接落到默认租户，只和默认租户共桶。
#[tokio::test]
async fn connect_without_auth_uses_the_declared_tenant() {
    let (core, devices) = device_core(&ServerConfig::default());
    let web = |tenant: Option<&'static str>, device: &'static str| {
        let mut metadata = vec![("user_id", "u"), ("device_id", device), ("platform", "web")];
        if let Some(tenant) = tenant {
            metadata.push((TENANT_ID_METADATA_KEY, tenant));
        }
        metadata
    };

    assert!(
        connect(&core, "x-1", &web(Some("x"), "x1"))
            .await
            .is_empty()
    );
    assert!(
        connect(&core, "y-1", &web(Some("y"), "y1"))
            .await
            .is_empty()
    );
    assert!(connect(&core, "d-1", &web(None, "d1")).await.is_empty());
    assert_eq!(
        connect(&core, "d-2", &web(None, "d2")).await,
        vec!["d-1".to_string()]
    );

    assert_eq!(connection_tenant(&core, "x-1").as_deref(), Some("x"));
    assert_eq!(connection_tenant(&core, "d-2"), None);
    assert_eq!(
        devices
            .get_user_connections(&DeviceOwner::new(None, "u"))
            .await,
        vec!["d-2".to_string()]
    );
}
