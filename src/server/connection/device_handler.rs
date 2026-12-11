//! 设备冲突处理模块
//!
//! 处理用户多设备在线时的冲突策略

use crate::MessageParser;
use crate::device::{DeviceDescriptor, DevicePlatform};
use crate::error::Result;
use crate::kick::{DEVICE_CONFLICT_REASON, device_conflict_kicked};
use crate::protocol::{Reliability, frame_with_system_command};
use crate::server::connection::ConnectionRegistryPort;
use crate::server::device::{DeviceOwner, DeviceSessions};
use std::sync::Arc;
use tracing::{debug, error, info, warn};

/// 设备冲突处理结果
#[derive(Debug)]
pub struct DeviceConflictResult {
    /// 需要被踢掉的连接 ID 列表
    pub conflict_connections: Vec<String>,
}

/// 处理设备冲突
///
/// 通过设备归属（应用，用户）和 DevicePlatform 来确定冲突规则，不再依赖完整的 DeviceDescriptor。
/// 冲突只在同一归属内判定，其他应用里 user_id 相同的用户不受影响。
///
/// # 参数
/// - `device_manager`: 设备管理器（可选）
/// - `owner`: 设备归属（应用，用户），应取自认证结果
/// - `connection_id`: 新连接的连接 ID
/// - `platform`: 设备平台（用于确定冲突规则）
/// - `device_info`: 设备信息（完整信息，用于记录）
/// - `manager`: 连接管理器（用于断开冲突连接）
///
/// # 返回
/// 设备冲突处理结果，包含需要被踢掉的连接 ID 列表
pub async fn handle_device_conflict(
    device_manager: Option<Arc<DeviceSessions>>,
    owner: &DeviceOwner,
    connection_id: &str,
    platform: &DevicePlatform,
    device_info: &DeviceDescriptor,
    manager: Arc<dyn ConnectionRegistryPort>,
) -> Result<DeviceConflictResult> {
    let mut conflict_connections = Vec::new();
    let user_id = owner.user_id();

    info!(
        "[DeviceHandler] 开始处理设备冲突: app_id={}, user_id={}, connection_id={}, platform={:?}",
        owner.app_id(),
        user_id,
        connection_id,
        platform
    );

    let device_manager_clone = device_manager.clone();
    if let Some(device_mgr) = &device_manager {
        // 使用（应用，用户）和 platform 来确定冲突规则，然后添加设备
        match device_mgr
            .add_device(owner, connection_id.to_string(), device_info.clone())
            .await
        {
            Ok(conflicts) => {
                conflict_connections = conflicts;
                if !conflict_connections.is_empty() {
                    info!(
                        "[DeviceHandler] 设备冲突检测: 应用 {} 用户 {} 的新平台 {:?} 将踢掉 {} 个旧连接: {:?}",
                        owner.app_id(),
                        user_id,
                        platform,
                        conflict_connections.len(),
                        conflict_connections
                    );
                } else {
                    debug!(
                        "[DeviceHandler] 无设备冲突: 应用 {} 用户 {} 的新平台 {:?} 可以正常添加",
                        owner.app_id(),
                        user_id,
                        platform
                    );
                }
            }
            Err(e) => {
                error!("[DeviceHandler] 设备管理器错误: {}", e);
            }
        }
    } else {
        debug!("[DeviceHandler] 未配置设备管理器，跳过设备冲突检测");
    }

    // 断开冲突的连接（在断开前发送被踢消息）
    if !conflict_connections.is_empty() {
        info!(
            "[DeviceHandler] 准备踢掉 {} 个冲突连接: {:?}",
            conflict_connections.len(),
            conflict_connections
        );
    }

    if let Some(device_mgr) = device_manager_clone {
        info!(
            "[DeviceHandler] 开始处理 {} 个冲突连接，新连接ID: {}",
            conflict_connections.len(),
            connection_id
        );

        for conflict_conn_id in &conflict_connections {
            // 确保不处理新连接本身（防御性检查）
            if conflict_conn_id == connection_id {
                error!(
                    "[DeviceHandler] 严重错误：冲突连接列表包含新连接ID！跳过处理: connection_id={}",
                    connection_id
                );
                continue;
            }

            info!(
                "[DeviceHandler] 准备踢掉旧连接: connection_id={} (新连接ID: {})",
                conflict_conn_id, connection_id
            );

            // 1. 获取连接信息（包括协商后的序列化格式）
            if let Some((conn, conn_info)) = manager.get_connection(conflict_conn_id).await {
                info!(
                    "[DeviceHandler] 找到冲突连接: connection_id={}, user_id={:?}, format={:?}",
                    conflict_conn_id, conn_info.user_id, conn_info.serialization_format
                );
                // 2. 创建被踢消息：类型化原因 DEVICE_CONFLICT（使用连接的协商格式）。客户端据此结束
                //    会话、不再自动重连（「已在别处登录」），见 `crate::kick`。
                let reason = format!(
                    "{DEVICE_CONFLICT_REASON}: 同一用户 ({user_id}) 的同一平台 ({platform:?}) 有新设备登录"
                );
                let kick_cmd = device_conflict_kicked(platform, &device_info.device_id);
                let kick_frame = frame_with_system_command(kick_cmd, Reliability::AtLeastOnce);

                // 3. 按连接协商的格式、压缩和加密编码被踢消息：客户端协商后严格解析，明文帧会被拒收
                let parser = MessageParser::new(
                    conn_info.serialization_format,
                    conn_info.compression,
                    conn_info.encryption,
                );

                match parser.serialize(&kick_frame) {
                    Ok(kick_data) => {
                        // 再次验证：确保发送给的是旧连接，不是新连接
                        if conflict_conn_id == connection_id {
                            error!(
                                "[DeviceHandler] 严重错误：尝试发送KICKED消息给新连接！跳过: connection_id={}",
                                connection_id
                            );
                            continue;
                        }

                        let mut c = conn.lock().await;
                        if let Err(e) = c.send(&kick_data).await {
                            error!(
                                "[DeviceHandler] 发送被踢消息失败给旧连接 {}: {}",
                                conflict_conn_id, e
                            );
                        } else {
                            info!(
                                "[DeviceHandler] 已发送被踢消息给旧连接 {} (新连接: {}): {}",
                                conflict_conn_id, connection_id, reason
                            );
                            info!("[DeviceHandler] 客户端收到 KICKED 消息后将主动断开连接");
                        }
                    }
                    Err(e) => {
                        error!(
                            "[DeviceHandler] 序列化被踢消息失败 (旧连接: {}): {}",
                            conflict_conn_id, e
                        );
                    }
                }

                // 从设备管理器中移除旧连接的设备
                // 注意：连接断开事件会在 DefaultServerMessageObserver 中处理连接管理器的清理
                if conflict_conn_id == connection_id {
                    error!(
                        "[DeviceHandler] 严重错误：尝试从设备管理器移除新连接的设备！跳过: connection_id={}",
                        connection_id
                    );
                    continue;
                }

                match device_mgr.remove_device(owner, conflict_conn_id).await {
                    Ok(_) => {
                        info!(
                            "[DeviceHandler] 旧连接的设备已从设备管理器移除: {} (新连接: {})",
                            conflict_conn_id, connection_id
                        );
                    }
                    Err(e) => {
                        debug!(
                            "[DeviceHandler] 旧连接的设备 {} 已不存在于设备管理器: {}",
                            conflict_conn_id, e
                        );
                    }
                }
            } else {
                warn!(
                    "[DeviceHandler] 无法获取旧连接信息: {} (连接可能已断开)",
                    conflict_conn_id
                );
            }

            // 同步从连接管理器移除旧连接，不再仅依赖断开事件的延迟清理。
            // 否则旧连接仍留在 get_user_connections / 下行投递路由集合里，
            // 下行帧（含 SendAck）会被写到已关闭的 socket 而丢失
            // （signaling-gateway "Sending after closing"）。
            match manager.remove_connection(conflict_conn_id).await {
                Ok(_) => {
                    info!(
                        "[DeviceHandler] 旧连接已从连接管理器同步移除: {} (新连接: {})",
                        conflict_conn_id, connection_id
                    );
                }
                Err(e) => {
                    debug!(
                        "[DeviceHandler] 旧连接 {} 已不在连接管理器或移除失败: {}",
                        conflict_conn_id, e
                    );
                }
            }
        }

        info!(
            "[DeviceHandler] 设备冲突处理完成: 新连接 {} 已保留，已向 {} 个旧连接发送 KICKED 消息",
            connection_id,
            conflict_connections.len()
        );
    } else {
        // 如果没有设备管理器，无法发送被踢消息（因为需要设备管理器来管理冲突）
        warn!(
            "[DeviceHandler] 无设备管理器，无法处理设备冲突: {} 个冲突连接",
            conflict_connections.len()
        );
    }

    info!(
        "[DeviceHandler] 设备冲突处理完成: 新连接 {} 保留，已通知 {} 个旧连接断开（客户端将主动断开）",
        connection_id,
        conflict_connections.len()
    );

    Ok(DeviceConflictResult {
        conflict_connections,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::device::{DeviceConflictStrategy, DeviceDescriptor, DevicePlatform};
    use crate::server::connection::ConnectionRegistry;
    use crate::transport::connection::Connection;
    use crate::transport::events::ArcObserver;
    use async_trait::async_trait;
    use std::sync::Mutex;
    use std::time::Instant;

    struct MockConn {
        last_active: Mutex<Instant>,
    }

    impl MockConn {
        fn new() -> Self {
            Self {
                last_active: Mutex::new(Instant::now()),
            }
        }
    }

    #[async_trait]
    impl Connection for MockConn {
        fn add_observer(&mut self, _observer: ArcObserver) {}
        fn remove_observer(&mut self, _observer: ArcObserver) {}
        async fn send(&mut self, _data: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
        fn last_active_time(&self) -> Instant {
            *self.last_active.lock().unwrap()
        }
        fn update_active_time(&mut self) {
            *self.last_active.lock().unwrap() = Instant::now();
        }
    }

    /// 回归：设备冲突（重连）时旧连接必须**同步从连接管理器**移除，
    /// 否则旧连接仍留在 `get_user_connections`/下行投递路由集合里，
    /// 下行帧（含 SendAck）会被写到已关闭的 socket 而丢失
    /// （signaling-gateway 日志 "Sending after closing"）。
    #[tokio::test]
    async fn device_conflict_evicts_old_connection_from_connection_manager() {
        let manager = Arc::new(ConnectionRegistry::new());
        let device_mgr = Arc::new(DeviceSessions::new(
            DeviceConflictStrategy::PlatformExclusive,
        ));

        // 旧连接：同用户、Web 平台，注册进连接管理器 + 设备管理器
        manager
            .add_connection(
                "old-conn".to_string(),
                Box::new(MockConn::new()),
                Some("user1".to_string()),
                true,
            )
            .unwrap();
        let owner = DeviceOwner::new(Some("app-a"), "user1");
        device_mgr
            .add_device(
                &owner,
                "old-conn".to_string(),
                DeviceDescriptor::new("dev-a".to_string(), DevicePlatform::Web),
            )
            .await
            .unwrap();

        // 新连接：同用户、同 Web 平台（重连），注册进连接管理器
        manager
            .add_connection(
                "new-conn".to_string(),
                Box::new(MockConn::new()),
                Some("user1".to_string()),
                true,
            )
            .unwrap();

        let mgr_dyn: Arc<dyn ConnectionRegistryPort> = manager.clone();
        let result = handle_device_conflict(
            Some(device_mgr.clone()),
            &owner,
            "new-conn",
            &DevicePlatform::Web,
            &DeviceDescriptor::new("dev-b".to_string(), DevicePlatform::Web),
            mgr_dyn,
        )
        .await
        .unwrap();

        assert_eq!(result.conflict_connections, vec!["old-conn".to_string()]);

        // 关键断言：旧连接必须已从连接管理器移除
        // 两条连接都没有应用元数据，归在默认应用下
        let user_conns = manager.get_user_connections(&DeviceOwner::new(None, "user1"));
        assert!(
            !user_conns.contains(&"old-conn".to_string()),
            "设备冲突处理后旧连接应已从连接管理器移除，实际仍在: {:?}",
            user_conns
        );
        assert_eq!(user_conns, vec!["new-conn".to_string()]);
        assert!(
            manager.get_connection("old-conn").is_none(),
            "旧连接快照应已从连接管理器移除"
        );
    }

    /// 记下写到连接上的帧，用来确认没有向其他应用的连接下发 KICKED。
    struct RecordingConn {
        sent: Arc<Mutex<Vec<Vec<u8>>>>,
        last_active: Mutex<Instant>,
    }

    #[async_trait]
    impl Connection for RecordingConn {
        fn add_observer(&mut self, _observer: ArcObserver) {}
        fn remove_observer(&mut self, _observer: ArcObserver) {}
        async fn send(&mut self, data: &[u8]) -> Result<()> {
            self.sent.lock().unwrap().push(data.to_vec());
            Ok(())
        }
        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
        fn last_active_time(&self) -> Instant {
            *self.last_active.lock().unwrap()
        }
        fn update_active_time(&mut self) {
            *self.last_active.lock().unwrap() = Instant::now();
        }
    }

    /// SEC-04/SEC-07：另一个应用里 user_id 相同、平台相同的连接，既不能收到 KICKED，
    /// 也不能被从连接管理器里摘掉；同应用的旧连接照常被顶掉。
    #[tokio::test]
    async fn device_conflict_never_kicks_the_same_user_id_in_another_app() {
        let manager = Arc::new(ConnectionRegistry::new());
        let device_mgr = Arc::new(DeviceSessions::new(
            DeviceConflictStrategy::PlatformExclusive,
        ));
        let app_a = DeviceOwner::new(Some("app-a"), "shared-user");
        let app_b = DeviceOwner::new(Some("app-b"), "shared-user");

        let b_sent = Arc::new(Mutex::new(Vec::new()));
        manager
            .add_connection(
                "b-android".to_string(),
                Box::new(RecordingConn {
                    sent: b_sent.clone(),
                    last_active: Mutex::new(Instant::now()),
                }),
                Some("shared-user".to_string()),
                true,
            )
            .unwrap();
        device_mgr
            .add_device(
                &app_b,
                "b-android".to_string(),
                DeviceDescriptor::new("b-d1".to_string(), DevicePlatform::Android),
            )
            .await
            .unwrap();

        for connection_id in ["a-android-1", "a-android-2"] {
            manager
                .add_connection(
                    connection_id.to_string(),
                    Box::new(MockConn::new()),
                    Some("shared-user".to_string()),
                    true,
                )
                .unwrap();
        }

        let mgr_dyn: Arc<dyn ConnectionRegistryPort> = manager.clone();
        let first = handle_device_conflict(
            Some(device_mgr.clone()),
            &app_a,
            "a-android-1",
            &DevicePlatform::Android,
            &DeviceDescriptor::new("a-d1".to_string(), DevicePlatform::Android),
            mgr_dyn.clone(),
        )
        .await
        .unwrap();
        assert!(
            first.conflict_connections.is_empty(),
            "其他应用的同平台设备不应计入冲突: {:?}",
            first.conflict_connections
        );

        let second = handle_device_conflict(
            Some(device_mgr.clone()),
            &app_a,
            "a-android-2",
            &DevicePlatform::Android,
            &DeviceDescriptor::new("a-d2".to_string(), DevicePlatform::Android),
            mgr_dyn,
        )
        .await
        .unwrap();
        assert_eq!(
            second.conflict_connections,
            vec!["a-android-1".to_string()],
            "同应用同平台仍按策略冲突"
        );

        assert!(b_sent.lock().unwrap().is_empty(), "B 的连接不应收到 KICKED");
        assert!(manager.get_connection("b-android").is_some());
        assert!(manager.get_connection("a-android-1").is_none());
        assert_eq!(
            device_mgr.get_user_connections(&app_b).await,
            vec!["b-android".to_string()]
        );
        assert_eq!(
            device_mgr.get_user_connections(&app_a).await,
            vec!["a-android-2".to_string()]
        );
    }

    /// 被顶下的旧连接收到带类型化原因 DEVICE_CONFLICT 的 KICKED（客户端据此结束会话、不再自动重连），
    /// 帧里不带用户 ID。
    #[tokio::test]
    async fn device_conflict_kick_carries_the_typed_reason() {
        use crate::kick::{DEVICE_CONFLICT_REASON, is_device_conflict_kick, kick_reason};
        use crate::protocol::flare::core::commands::command::Type as CommandType;

        let manager = Arc::new(ConnectionRegistry::new());
        let device_mgr = Arc::new(DeviceSessions::new(
            DeviceConflictStrategy::PlatformExclusive,
        ));
        let owner = DeviceOwner::new(Some("app-a"), "user-secret-id");
        let old_sent = Arc::new(Mutex::new(Vec::new()));
        manager
            .add_connection(
                "old-conn".to_string(),
                Box::new(RecordingConn {
                    sent: old_sent.clone(),
                    last_active: Mutex::new(Instant::now()),
                }),
                Some("user-secret-id".to_string()),
                true,
            )
            .unwrap();
        device_mgr
            .add_device(
                &owner,
                "old-conn".to_string(),
                DeviceDescriptor::new("dev-a".to_string(), DevicePlatform::PC),
            )
            .await
            .unwrap();
        manager
            .add_connection(
                "new-conn".to_string(),
                Box::new(MockConn::new()),
                Some("user-secret-id".to_string()),
                true,
            )
            .unwrap();

        let mgr_dyn: Arc<dyn ConnectionRegistryPort> = manager.clone();
        handle_device_conflict(
            Some(device_mgr),
            &owner,
            "new-conn",
            &DevicePlatform::PC,
            &DeviceDescriptor::new("dev-b".to_string(), DevicePlatform::PC),
            mgr_dyn,
        )
        .await
        .unwrap();

        let sent = old_sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1, "exactly one KICKED");
        let frame = MessageParser::new(
            crate::protocol::SerializationFormat::Json,
            crate::compression::CompressionAlgorithm::None,
            crate::encryption::EncryptionAlgorithm::None,
        )
        .parse(&sent[0])
        .expect("KICKED in the connection's format");
        let Some(CommandType::System(command)) =
            frame.command.as_ref().and_then(|c| c.r#type.as_ref())
        else {
            panic!("KICKED must be a system command");
        };
        assert!(is_device_conflict_kick(command));
        assert_eq!(command.message, DEVICE_CONFLICT_REASON);
        assert_eq!(kick_reason(command), DEVICE_CONFLICT_REASON);
        assert_eq!(
            command.metadata.get("new_device_id").map(Vec::as_slice),
            Some("dev-b".as_bytes())
        );
        let text = String::from_utf8_lossy(&sent[0]);
        assert!(!text.contains("user-secret-id"), "{text}");
    }

    /// 旧连接协商了 AES-256-GCM：KICKED 是密文，客户端协商后严格解析，明文 KICKED 会被拒收。
    #[cfg(feature = "encryption-aes-gcm")]
    #[tokio::test]
    async fn device_conflict_kick_uses_the_negotiated_encryption() {
        use crate::compression::CompressionAlgorithm;
        use crate::encryption::{Aes256GcmEncryptor, EncryptionAlgorithm};
        use crate::kick::is_device_conflict_kick;
        use crate::message::parser::PRE_NEGOTIATION_PARSER;
        use crate::protocol::SerializationFormat;
        use crate::protocol::flare::core::commands::command::Type as CommandType;

        crate::encryption::register_custom(Arc::new(
            Aes256GcmEncryptor::new(&[7u8; 32]).expect("32-byte key"),
        ));
        let negotiated = MessageParser::new(
            SerializationFormat::Protobuf,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::Aes256Gcm,
        );
        let manager = Arc::new(ConnectionRegistry::new());
        let device_mgr = Arc::new(DeviceSessions::new(
            DeviceConflictStrategy::PlatformExclusive,
        ));
        let owner = DeviceOwner::new(Some("app-a"), "u1");
        let old_sent = Arc::new(Mutex::new(Vec::new()));
        manager
            .add_connection(
                "old-conn".to_string(),
                Box::new(RecordingConn {
                    sent: old_sent.clone(),
                    last_active: Mutex::new(Instant::now()),
                }),
                Some("u1".to_string()),
                true,
            )
            .unwrap();
        manager
            .update_connection_negotiation_with_pipeline(
                "old-conn",
                None,
                SerializationFormat::Protobuf,
                CompressionAlgorithm::None,
                EncryptionAlgorithm::Aes256Gcm,
                Some("u1".to_string()),
                negotiated.clone(),
                None,
            )
            .unwrap();
        device_mgr
            .add_device(
                &owner,
                "old-conn".to_string(),
                DeviceDescriptor::new("dev-a".to_string(), DevicePlatform::PC),
            )
            .await
            .unwrap();
        manager
            .add_connection(
                "new-conn".to_string(),
                Box::new(MockConn::new()),
                Some("u1".to_string()),
                true,
            )
            .unwrap();

        handle_device_conflict(
            Some(device_mgr),
            &owner,
            "new-conn",
            &DevicePlatform::PC,
            &DeviceDescriptor::new("dev-b".to_string(), DevicePlatform::PC),
            manager.clone(),
        )
        .await
        .unwrap();

        let is_kick = |frame: crate::protocol::Frame| {
            matches!(
                frame.command.as_ref().and_then(|c| c.r#type.as_ref()),
                Some(CommandType::System(command)) if is_device_conflict_kick(command)
            )
        };
        let sent = old_sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1, "exactly one KICKED");
        let plaintext = MessageParser::new(
            SerializationFormat::Protobuf,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::None,
        );
        for reader in [&*PRE_NEGOTIATION_PARSER, &plaintext] {
            assert!(
                !reader.parse(&sent[0]).is_ok_and(is_kick),
                "KICKED must not be readable without the negotiated key"
            );
        }
        assert!(is_kick(
            negotiated.parse(&sent[0]).expect("KICKED decrypts")
        ));
    }
}
