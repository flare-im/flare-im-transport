//! 服务器核心功能
//!
//! 提供统一的连接管理和心跳检测功能，简化服务器实现

use crate::common::MessageParser;
use crate::common::compression::CompressionAlgorithm;
use crate::common::encryption::EncryptionAlgorithm;
use crate::common::error::Result;
use crate::common::message::pipeline::{
    ArcMessageMiddleware, ArcMessageProcessor, MessagePipeline,
};
use crate::common::protocol::{Frame, Reliability, SerializationFormat, frame_with_system_command};
use crate::server::auth::{Authenticator, TENANT_ID_METADATA_KEY};
use crate::server::config::ServerConfig;
use crate::server::connection::{
    ConnectionManager, ConnectionManagerTrait, device_handler, negotiation,
};
use crate::server::device::{DeviceManager, DeviceOwner};
use crate::server::events::factory::ServerMessageObserverFactory;
use crate::server::events::handler::ServerEventHandler;
use crate::server::handle::ServerHandle;
use crate::server::heartbeat::HeartbeatDetector;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

/// 服务器核心功能
///
/// 统一管理连接和心跳检测，简化服务器实现
pub struct ServerCore {
    /// 连接管理器
    pub connection_manager: Arc<ConnectionManager>,
    /// 消息解析器
    pub parser: MessageParser,
    /// 心跳检测器（可选，使用 Mutex 包装以支持内部可变性）
    heartbeat_detector: Arc<tokio::sync::Mutex<Option<HeartbeatDetector>>>,
    /// 设备管理器（可选，用于设备冲突管理）
    device_manager: Option<Arc<DeviceManager>>,
    /// 事件处理器（可选，用于细化的命令处理）
    event_handler: Option<Arc<dyn ServerEventHandler>>,
    /// 认证器（可选，如果提供则启用认证）
    authenticator: Option<Arc<dyn Authenticator>>,
    /// 是否启用认证（从配置读取）
    auth_enabled: bool,
    /// 认证超时时间（从配置读取）
    auth_timeout: Duration,
    /// 停机宽限（从配置读取）
    shutdown_close_grace: Duration,
    /// CONNECT_ACK 里报给客户端的固定接入信息（网关 ID、接入点 ID、心跳建议），从配置读取
    connect_ack_static: ConnectAckStatic,
    /// 默认序列化格式（用于协商）
    default_serialization_format: SerializationFormat,
    /// 默认压缩算法（用于协商）
    default_compression: CompressionAlgorithm,
    /// 默认加密算法（用于协商）
    default_encryption: EncryptionAlgorithm,
    /// 观察者工厂（用于创建连接观察者）
    observer_factory: Arc<dyn ServerMessageObserverFactory>,
    /// 共享的中间件列表（可选，用于消息处理管道）
    /// 如果配置了中间件，每个连接在协商完成时会创建自己的 pipeline
    shared_middlewares: Vec<ArcMessageMiddleware>,
    /// 共享的处理器列表（可选，用于消息处理管道）
    /// 如果配置了处理器，每个连接在协商完成时会创建自己的 pipeline
    shared_processors: Vec<ArcMessageProcessor>,
    /// 按协商 profile 复用共享 pipeline，减少大量长连接的重复分配。
    pipeline_cache: Arc<tokio::sync::Mutex<HashMap<PipelineCacheKey, Arc<MessagePipeline>>>>,
}

/// CONNECT_ACK 里不随连接变化的接入信息
#[derive(Debug, Clone, Default)]
struct ConnectAckStatic {
    gateway_id: Option<String>,
    ap_id: Option<String>,
    heartbeat_interval_hint_sec: Option<u32>,
}

impl ConnectAckStatic {
    fn from_config(config: &ServerConfig) -> Self {
        let heartbeat = &config.default_heartbeat;
        Self {
            gateway_id: config.gateway_id.clone(),
            ap_id: config.ap_id.clone(),
            heartbeat_interval_hint_sec: heartbeat
                .enabled
                .then(|| u32::try_from(heartbeat.interval.as_secs()).unwrap_or(u32::MAX))
                .filter(|secs| *secs > 0),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PipelineCacheKey {
    format: SerializationFormat,
    compression: CompressionAlgorithm,
    encryption: EncryptionAlgorithm,
}

struct NegotiatedConnectionUpdate {
    format: SerializationFormat,
    compression: CompressionAlgorithm,
    encryption: EncryptionAlgorithm,
    user_id: Option<String>,
    metadata: Option<HashMap<String, String>>,
}

/// 认证后的连接身份
///
/// 启用认证时全部来自认证结果；未启用认证（或没有配置认证器）时沿用客户端在 CONNECT 里的自报值。
struct ConnectionIdentity {
    user_id: Option<String>,
    tenant_id: Option<String>,
    /// 写入连接元数据的认证元数据
    metadata: Option<HashMap<String, String>>,
    /// CONNECT_ACK 要报给这条连接的接入清单 serial
    access_serial: u64,
}

impl ConnectionIdentity {
    /// 未经认证器校验时的身份：客户端自报的用户与租户
    fn declared(negotiation: &negotiation::NegotiationResult) -> Self {
        Self {
            user_id: negotiation.user_id.clone(),
            tenant_id: negotiation.tenant_id.clone(),
            metadata: Some(HashMap::new()),
            access_serial: 0,
        }
    }

    /// 连接元数据：认证元数据加上租户，业务层读到的租户与设备分桶用的租户是同一个值
    fn connection_metadata(&self) -> Option<HashMap<String, String>> {
        let Some(tenant_id) = &self.tenant_id else {
            return self.metadata.clone();
        };
        let mut metadata = self.metadata.clone().unwrap_or_default();
        metadata.insert(TENANT_ID_METADATA_KEY.to_string(), tenant_id.clone());
        Some(metadata)
    }
}

impl ServerCore {
    /// 获取默认序列化格式
    pub fn default_serialization_format(&self) -> SerializationFormat {
        self.default_serialization_format
    }

    /// 获取默认压缩算法
    pub fn default_compression(&self) -> CompressionAlgorithm {
        self.default_compression.clone()
    }

    /// 设置默认序列化格式
    #[must_use]
    pub fn with_default_format(mut self, format: SerializationFormat) -> Self {
        self.default_serialization_format = format;
        self
    }

    /// 设置默认压缩算法
    #[must_use]
    pub fn with_default_compression(mut self, compression: CompressionAlgorithm) -> Self {
        self.default_compression = compression;
        self
    }

    /// 创建新的服务器核心
    pub fn new(config: &ServerConfig, connection_manager: Option<Arc<ConnectionManager>>) -> Self {
        Self::with_observer_factory(
            config,
            connection_manager,
            Arc::new(crate::server::events::DefaultServerMessageObserverFactory::new()),
        )
    }

    /// 使用指定的观察者工厂创建服务器核心
    ///
    /// # 参数
    /// - `config`: 服务器配置
    /// - `connection_manager`: 可选的连接管理器
    /// - `observer_factory`: 观察者工厂
    ///
    /// # 示例
    /// ```rust,ignore
    /// use flare_im_transport::server::events::factory::ServerMessageObserverFactory;
    ///
    /// // 使用自定义工厂
    /// let factory = Arc::new(MyCustomObserverFactory::new());
    /// let core = ServerCore::with_observer_factory(&config, None, factory);
    /// ```
    pub fn with_observer_factory(
        config: &ServerConfig,
        connection_manager: Option<Arc<ConnectionManager>>,
        observer_factory: Arc<dyn ServerMessageObserverFactory>,
    ) -> Self {
        let connection_manager = connection_manager.unwrap_or_else(|| {
            Arc::new(ConnectionManager::with_limits(
                config.write_timeout,
                config.fanout_concurrency,
            ))
        });

        // 初始parser用于解析CONNECT消息，应该不使用加密（协商阶段）
        let parser = MessageParser::new(
            config.default_serialization_format,
            config.default_compression.clone(),
            EncryptionAlgorithm::None, // CONNECT消息不使用加密
        );

        Self {
            connection_manager,
            parser,
            heartbeat_detector: Arc::new(tokio::sync::Mutex::new(None)),
            device_manager: None,
            event_handler: None,
            authenticator: None,
            auth_enabled: config.auth_enabled,
            auth_timeout: config.auth_timeout,
            shutdown_close_grace: config.shutdown_close_grace,
            connect_ack_static: ConnectAckStatic::from_config(config),
            default_serialization_format: config.default_serialization_format,
            default_compression: config.default_compression.clone(),
            default_encryption: config.default_encryption.clone(),
            observer_factory,
            shared_middlewares: Vec::new(), // 默认不配置中间件，避免性能开销
            shared_processors: Vec::new(),  // 默认不配置处理器，避免性能开销
            pipeline_cache: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }
    }

    /// 设置设备管理器
    #[must_use]
    pub fn with_device_manager(mut self, device_manager: Option<Arc<DeviceManager>>) -> Self {
        self.device_manager = device_manager;
        self
    }

    /// 获取设备管理器
    pub fn device_manager(&self) -> Option<Arc<DeviceManager>> {
        self.device_manager.clone()
    }

    /// 设置事件处理器
    #[must_use]
    pub fn with_event_handler(
        mut self,
        event_handler: Option<Arc<dyn ServerEventHandler>>,
    ) -> Self {
        self.event_handler = event_handler;
        self
    }

    /// 设置观察者工厂
    ///
    /// # 参数
    /// - `factory`: 观察者工厂
    pub fn set_observer_factory(&mut self, factory: Arc<dyn ServerMessageObserverFactory>) {
        self.observer_factory = factory;
    }

    /// 获取观察者工厂
    pub fn observer_factory(&self) -> &Arc<dyn ServerMessageObserverFactory> {
        &self.observer_factory
    }

    /// 创建连接观察者
    ///
    /// # 参数
    /// - `connection_id`: 连接 ID
    /// - `core_arc`: ServerCore 的 Arc 包装（由调用方提供，避免循环引用）
    ///
    /// # 返回
    /// 创建的观察者实例；若 `event_handler` 未设置则返回配置错误
    ///
    /// # Errors
    /// 如果 `event_handler` 未设置，返回 [`TransportError::configuration_error`]
    pub fn create_observer_with_core(
        &self,
        connection_id: String,
        core_arc: Arc<ServerCore>,
    ) -> Result<Arc<dyn crate::transport::events::ConnectionObserver>> {
        // 创建 ServerCore 的引用（避免循环引用）
        let core_ref = Arc::new(crate::server::events::factory::ServerCoreRef {
            device_manager: self.device_manager.clone(),
            event_handler: self.event_handler.clone(),
        });

        let event_handler = self.event_handler.clone().ok_or_else(|| {
            crate::common::error::TransportError::configuration_error(
                "ServerEventHandler is required for creating observer but was not configured",
            )
        })?;

        Ok(self.observer_factory.create_observer(
            Arc::clone(&self.connection_manager),
            self.parser.clone(),
            event_handler,
            connection_id,
            core_ref,
            core_arc,
        ))
    }

    /// 获取事件处理器
    pub fn event_handler(&self) -> Option<Arc<dyn ServerEventHandler>> {
        self.event_handler.clone()
    }

    /// 设置事件处理器（可变引用版本，用于已经创建的实例）
    pub fn set_event_handler(&mut self, event_handler: Option<Arc<dyn ServerEventHandler>>) {
        self.event_handler = event_handler;
    }

    /// 设置设备管理器（可变引用版本，用于已经创建的实例）
    pub fn set_device_manager(&mut self, device_manager: Option<Arc<DeviceManager>>) {
        self.device_manager = device_manager;
    }

    /// 设置认证器
    #[must_use]
    pub fn with_authenticator(mut self, authenticator: Option<Arc<dyn Authenticator>>) -> Self {
        self.authenticator = authenticator;
        self
    }

    /// 获取认证器
    pub fn authenticator(&self) -> Option<Arc<dyn Authenticator>> {
        self.authenticator.clone()
    }

    /// 设置认证器（可变引用版本，用于已经创建的实例）
    pub fn set_authenticator(&mut self, authenticator: Option<Arc<dyn Authenticator>>) {
        self.authenticator = authenticator;
    }

    /// 检查是否启用认证
    pub fn auth_enabled(&self) -> bool {
        self.auth_enabled && self.authenticator.is_some()
    }

    /// 获取认证超时时间
    pub fn auth_timeout(&self) -> Duration {
        self.auth_timeout
    }

    /// 停机时下发 CLOSE 后等客户端自行断开的宽限（`ServerConfig::shutdown_close_grace`）
    pub fn shutdown_close_grace(&self) -> Duration {
        self.shutdown_close_grace
    }

    /// 本次握手要放进 CONNECT_ACK 的接入信息：服务端当前时间、接入清单 serial（按连接所属应用，
    /// 由认证器给出）、心跳建议、网关与接入点 ID。
    fn connect_ack_info(&self, access_serial: u64) -> crate::common::link::ConnectAckInfo {
        crate::common::link::ConnectAckInfo {
            server_time_ms: Some(crate::common::platform::wall_clock_ms()),
            access_serial: Some(access_serial),
            heartbeat_interval_hint_sec: self.connect_ack_static.heartbeat_interval_hint_sec,
            gateway_id: self.connect_ack_static.gateway_id.clone(),
            ap_id: self.connect_ack_static.ap_id.clone(),
        }
    }

    /// 添加中间件（用于消息处理管道）
    ///
    /// 中间件会在消息处理前后执行，可以用于日志、监控、验证等。
    /// 中间件按添加顺序执行，优先级高的中间件会先执行。
    ///
    /// # 参数
    /// - `middleware`: 中间件实例
    pub async fn add_middleware(&mut self, middleware: ArcMessageMiddleware) {
        self.shared_middlewares.push(middleware);
        self.pipeline_cache.lock().await.clear();
    }

    /// 添加处理器（用于消息处理管道）
    ///
    /// 处理器用于处理具体的业务逻辑。
    /// 如果处理器返回响应，后续处理器不会执行。
    ///
    /// # 参数
    /// - `processor`: 处理器实例
    pub async fn add_processor(&mut self, processor: ArcMessageProcessor) {
        self.shared_processors.push(processor);
        self.pipeline_cache.lock().await.clear();
    }

    /// 启动心跳检测
    pub fn start_heartbeat(&self, config: &ServerConfig) {
        let manager_trait = Arc::clone(&self.connection_manager) as Arc<dyn ConnectionManagerTrait>;
        let timeout = config.connection_timeout;
        let check_interval =
            Duration::from_secs(timeout.as_secs() / 3).max(Duration::from_secs(10));

        let mut detector = HeartbeatDetector::new(manager_trait, timeout, check_interval);
        detector.start();

        // 使用 Mutex 设置 heartbeat_detector
        let detector_arc = Arc::clone(&self.heartbeat_detector);
        tokio::spawn(async move {
            let mut guard = detector_arc.lock().await;
            *guard = Some(detector);
        });
    }

    /// 停止心跳检测
    pub fn stop_heartbeat(&self) {
        let detector_arc = Arc::clone(&self.heartbeat_detector);
        tokio::spawn(async move {
            let mut guard = detector_arc.lock().await;
            if let Some(ref mut detector) = *guard {
                detector.stop();
            }
        });
    }

    /// 获取连接管理器 trait
    pub fn connection_manager_trait(&self) -> Arc<dyn ConnectionManagerTrait> {
        Arc::clone(&self.connection_manager) as Arc<dyn ConnectionManagerTrait>
    }

    /// 向指定连接发送消息
    ///
    /// 使用连接协商后的序列化格式和压缩算法
    pub async fn send_to(&self, connection_id: &str, frame: &Frame) -> Result<()> {
        let manager_trait = self.connection_manager_trait();
        manager_trait
            .send_frame_to(connection_id, frame, None)
            .await
    }

    /// 同帧多连接扇出（群下行主路径）：按协商编码分组、每组序列化一次。
    /// 返回（成功连接数, 失败连接数）。
    pub async fn send_to_connections(
        &self,
        connection_ids: &[String],
        frame: &Frame,
    ) -> (i32, i32) {
        let manager_trait = self.connection_manager_trait();
        manager_trait
            .send_frame_to_connections(connection_ids, frame)
            .await
    }

    /// 向（租户，用户）的所有连接发送消息
    ///
    /// 只投递到该租户下的连接；每个连接使用其协商后的序列化格式和压缩算法
    pub async fn send_to_user(&self, owner: &DeviceOwner, frame: &Frame) -> Result<()> {
        let manager_trait = self.connection_manager_trait();
        manager_trait.send_frame_to_user(owner, frame, None).await
    }

    /// 广播消息到所有连接
    ///
    /// 每个连接使用其协商后的序列化格式和压缩算法
    pub async fn broadcast(&self, frame: &Frame) -> Result<()> {
        let manager_trait = self.connection_manager_trait();
        manager_trait.broadcast_frame(frame, None).await
    }

    /// 广播消息到所有连接，排除指定连接
    ///
    /// 每个连接使用其协商后的序列化格式和压缩算法
    pub async fn broadcast_except(&self, frame: &Frame, exclude_connection_id: &str) -> Result<()> {
        let manager_trait = self.connection_manager_trait();
        manager_trait
            .broadcast_frame_except(frame, exclude_connection_id, None)
            .await
    }

    /// 获取连接数量
    pub fn connection_count(&self) -> usize {
        self.connection_manager.connection_count()
    }

    /// 获取用户数量
    pub fn user_count(&self) -> usize {
        self.connection_manager.stats().total_users
    }

    /// 断开指定连接
    pub async fn disconnect(&self, connection_id: &str) -> Result<()> {
        let manager_trait = self.connection_manager_trait();
        manager_trait.remove_connection(connection_id).await
    }

    /// 获取所有连接 ID（异步）
    pub async fn list_connections(&self) -> Vec<String> {
        let manager_trait = self.connection_manager_trait();
        manager_trait.list_connections().await
    }

    /// 处理 CONNECT 消息（协商）
    ///
    /// # 参数
    /// - `frame`: CONNECT 消息的 Frame
    /// - `connection_id`: 连接 ID
    ///
    /// # 返回
    /// 协商结果，包含：
    /// - `ack_frame`: 需要发送的 CONNECT_ACK Frame
    /// - `parser`: 基于协商结果创建的 MessageParser
    pub async fn handle_connect_message(
        &self,
        frame: &Frame,
        connection_id: &str,
    ) -> Result<(Frame, MessageParser)> {
        // 1. 解析协商信息
        let negotiation = negotiation::parse_connect_message(frame)?;

        // 协议版本不被支持：在认证之前拒绝，客户端据此进入终态（需要升级），不必再走一遍认证。
        // 没带版本的是这个字段出现之前的客户端，按当前版本处理。
        if let Some(version) = negotiation.protocol_version.as_deref()
            && !crate::common::constants::SUPPORTED_PROTOCOL_VERSIONS.contains(&version)
        {
            warn!(
                "[ServerCore] 协议版本不被支持，拒绝 CONNECT: connection_id={}, protocol_version={}, supported={:?}",
                connection_id,
                version,
                crate::common::constants::SUPPORTED_PROTOCOL_VERSIONS
            );
            return Err(crate::common::error::TransportError::localized(
                crate::common::error::ErrorCode::ProtocolVersionMismatch,
                crate::common::error::ErrorCode::ProtocolVersionMismatch.as_str(),
            ));
        }

        // 2. 确定最终使用的序列化格式、压缩算法和加密方式
        let (final_format, final_compression, final_encryption) =
            self.determine_negotiation_result(&negotiation);

        self.log_negotiation_details(
            connection_id,
            &negotiation,
            final_format,
            final_compression.clone(),
            final_encryption.clone(),
        );

        // 3. Token 验证（如果启用认证）- 先完成认证
        let identity = self
            .authenticate_connection(frame, connection_id, &negotiation)
            .await?;

        // 用户只取连接身份：启用认证时来自认证结果（认证通过却没给用户的已在上一步拒绝），
        // 未启用认证时就是客户端在 CONNECT 里的自报值。不再拿自报值补认证结果的缺。
        let user_id = identity.user_id.clone();
        // 设备按（租户，用户）分桶；租户只取认证身份，启用认证时不采信客户端自报的租户
        let device_owner = user_id
            .as_deref()
            .map(|user_id| DeviceOwner::new(identity.tenant_id.as_deref(), user_id));

        // 4. 更新连接信息（在认证后）
        self.update_connection_info(
            connection_id,
            &negotiation,
            NegotiatedConnectionUpdate {
                format: final_format,
                compression: final_compression.clone(),
                encryption: final_encryption.clone(),
                user_id: user_id.clone(),
                metadata: identity.connection_metadata(),
            },
        )
        .await;

        // 5. 标记连接为已验证
        self.mark_connection_authenticated(connection_id, &user_id)
            .await;

        // 6. 延迟处理设备冲突（在认证完成后，避免同时踢掉两个连接）
        // 使用小延迟确保第一个连接先完成认证，再处理第二个连接的冲突
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        let conflict_connections = self
            .handle_device_conflict(connection_id, &negotiation, device_owner.as_ref())
            .await;

        // 7. 创建 CONNECT_ACK
        let ack_frame = self.create_connect_ack(
            final_format,
            final_compression.clone(),
            final_encryption.clone(),
            &conflict_connections,
            identity.access_serial,
        );

        // 8. 创建基于协商结果的 MessageParser
        // 使用配置的默认加密算法（协商时不改变加密算法，保持配置值）
        let parser = MessageParser::new(final_format, final_compression, final_encryption);

        Ok((ack_frame, parser))
    }

    /// 完整处理 CONNECT 消息（协商、发送 ACK、调用 handler）
    ///
    /// 这是一个统一的处理方法，将协商、发送 ACK 和调用 handler 的逻辑集中在一起
    ///
    /// # 参数
    /// - `frame`: CONNECT 消息的 Frame
    /// - `connection_id`: 连接 ID
    /// - `connection`: 连接实例（用于发送 CONNECT_ACK）
    ///
    /// # 返回
    /// 处理成功返回 `Ok(())`，失败返回错误
    ///
    /// # Errors
    /// 如果 `event_handler` 未设置，返回 [`TransportError::configuration_error`]
    pub async fn handle_connect_complete(
        &self,
        frame: &Frame,
        connection_id: &str,
        connection: Arc<tokio::sync::Mutex<Box<dyn crate::transport::connection::Connection>>>,
    ) -> Result<()> {
        // 1. 处理协商（但不立即标记协商完成，等 CONNECT_ACK 发送完成后再标记）
        let (ack_frame, negotiation_parser) = match self
            .handle_connect_message(frame, connection_id)
            .await
        {
            Ok(negotiated) => negotiated,
            Err(e) => {
                if e.code() == Some(crate::common::error::ErrorCode::UpgradeRequired) {
                    match upgrade_required_details(&e) {
                        Some((min_build, release_hint)) => {
                            Self::send_connect_rejection_command(
                                &connection,
                                connection_id,
                                crate::common::link::upgrade_required_command(
                                    min_build,
                                    release_hint.as_deref(),
                                ),
                            )
                            .await;
                        }
                        // 认不出最低构建号就不编一个 0 出来：只发不带构建号的 UPGRADE_REQUIRED，
                        // 客户端照样终止，目标构建号从发布清单拿。
                        None => {
                            warn!(
                                "[ServerCore] UPGRADE_REQUIRED without a readable min_build: connection_id={}",
                                connection_id
                            );
                            Self::send_connect_rejection(
                                &connection,
                                connection_id,
                                crate::common::error::ErrorCode::UpgradeRequired,
                                e.reason(),
                            )
                            .await;
                        }
                    }
                } else if let Some(
                    code @ (crate::common::error::ErrorCode::AuthenticationFailed
                    | crate::common::error::ErrorCode::ServiceUnavailable
                    | crate::common::error::ErrorCode::ProtocolVersionMismatch),
                ) = e.code()
                {
                    Self::send_connect_rejection(&connection, connection_id, code, e.reason())
                        .await;
                }
                return Err(e);
            }
        };

        // 记录最终协商结果
        let final_format = negotiation_parser.default_format();
        let final_compression = negotiation_parser.default_compression();
        let final_encryption = negotiation_parser.default_encryption();
        debug!(
            "[ServerCore] 协商完成: connection_id={}, 最终序列化方式={:?}, 最终压缩方式={:?},最终加密方式={:?}",
            connection_id, final_format, final_compression, final_encryption
        );

        // 2. 序列化 CONNECT_ACK 并发送
        // CONNECT_ACK 使用 PRE_NEGOTIATION_PARSER（JSON、不压缩、不加密）
        // 这样客户端在收到 CONNECT_ACK 时可以使用相同的 parser 解析
        use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
        let ack_data = PRE_NEGOTIATION_PARSER.serialize(&ack_frame)?;
        {
            let mut conn = connection.lock().await;
            conn.send(&ack_data).await?;
        }
        debug!(
            "[ServerCore] CONNECT_ACK 已发送: connection_id={}",
            connection_id
        );

        // 3. CONNECT_ACK 发送完成后，才标记协商完成并更新连接信息
        // 这样可以确保客户端在收到 CONNECT_ACK 之前发送的消息不会被错误地按加密方式解析
        self.finalize_negotiation_after_ack(
            connection_id,
            final_format,
            final_compression,
            final_encryption,
        )
        .await;

        // 4. 通知连接建立（在协商完成后）
        // 使用 ServerEventHandler.on_connect
        let event_handler = self.event_handler.as_ref().ok_or_else(|| {
            crate::common::error::TransportError::configuration_error(
                "ServerEventHandler is required to complete connection but was not configured",
            )
        })?;
        if let Err(e) = event_handler.on_connect(connection_id).await {
            // 租户不可用这类拒绝是客户端侧的常态（停用后缓存翻转前的重连），不算服务端故障。
            if matches!(
                e.code(),
                Some(crate::common::error::ErrorCode::PermissionDenied)
            ) {
                warn!(
                    "[ServerCore] ServerEventHandler.on_connect 拒绝: connection_id={}, error={}",
                    connection_id, e
                );
            } else {
                error!(
                    "[ServerCore] ServerEventHandler.on_connect 失败: connection_id={}, error={}",
                    connection_id, e
                );
            }
            Self::send_post_ack_rejection(&connection, connection_id, &negotiation_parser, &e)
                .await;
            return Err(e);
        }

        Ok(())
    }

    /// CONNECT_ACK 已经发出、`on_connect` 却失败时（典型：认证时租户缓存还是 active，业务层登记
    /// 会话时租户已被停用），关连接前先下发一帧 KICKED 说明原因。没有这一帧，客户端刚看到连接成功
    /// 就被无原因断开，分不清是网络故障还是被拒，只能立即重连。
    ///
    /// 编码用本次协商出的 parser：客户端收到 CONNECT_ACK 后已切换到协商格式，KICKED 紧随其后。
    /// 原因是类型化错误码（如 `TENANT_UNAVAILABLE`）时原样下发，否则只下发错误码本身（如
    /// `SERVICE_UNAVAILABLE`），不把服务端内部错误文本带给客户端。与 CONNECT 前的拒绝一样直接写连接、
    /// 不走写队列，并且有超时。
    async fn send_post_ack_rejection(
        connection: &Arc<tokio::sync::Mutex<Box<dyn crate::transport::connection::Connection>>>,
        connection_id: &str,
        parser: &MessageParser,
        error: &crate::common::error::TransportError,
    ) {
        let code = error
            .code()
            .unwrap_or(crate::common::error::ErrorCode::ConnectionFailed)
            .as_str();
        let reason = if is_typed_reason(error.reason()) {
            error.reason()
        } else {
            code
        };
        let metadata = HashMap::from([
            ("reason".to_string(), reason.as_bytes().to_vec()),
            ("code".to_string(), code.as_bytes().to_vec()),
        ]);
        let frame = frame_with_system_command(
            crate::common::protocol::builder::kicked(reason.to_string(), Some(metadata)),
            Reliability::BestEffort,
        );
        let data = match parser.serialize(&frame) {
            Ok(data) => data,
            Err(e) => {
                warn!(
                    "[ServerCore] CONNECT_ACK 后的拒绝帧序列化失败: connection_id={}, error={}",
                    connection_id, e
                );
                return;
            }
        };
        let sent = tokio::time::timeout(CONNECT_REJECTION_SEND_TIMEOUT, async {
            connection.lock().await.send(&data).await
        })
        .await;
        if !matches!(sent, Ok(Ok(()))) {
            debug!(
                "[ServerCore] CONNECT_ACK 后的拒绝帧未送达: connection_id={}",
                connection_id
            );
        }
    }

    /// 拒绝 CONNECT 前先告诉客户端原因：一个 ERROR 帧，编码与 CONNECT_ACK 相同（协商前 JSON）。
    /// 调用方随后关闭连接。没有这一帧，客户端只能看到连接被关掉，分不清是令牌失效、租户被停用，
    /// 还是服务端暂时放不了行。
    ///
    /// metadata `code` 是拒绝的类别：`AUTHENTICATION_FAILED`（认证器给了结论），或
    /// `SERVICE_UNAVAILABLE`（[`AuthResult::retryable_failure`](crate::server::auth::AuthResult::retryable_failure)，
    /// 客户端应退避重连）。`message` 只在认证器给的是类型化错误码（如 `TENANT_UNAVAILABLE`）时原样
    /// 下发，其余一律用 `code`，免得把服务端内部错误文本带给客户端。直接写连接而不走写队列：
    /// 移除连接会立刻关闭写队列，排在队列里的帧会被丢掉。
    async fn send_connect_rejection(
        connection: &Arc<tokio::sync::Mutex<Box<dyn crate::transport::connection::Connection>>>,
        connection_id: &str,
        code: crate::common::error::ErrorCode,
        reason: &str,
    ) {
        let code = code.as_str();
        let message = if is_typed_reason(reason) {
            reason
        } else {
            code
        };
        let metadata = HashMap::from([("code".to_string(), code.as_bytes().to_vec())]);
        Self::send_connect_rejection_command(
            connection,
            connection_id,
            crate::common::protocol::builder::error(message.to_string(), Some(metadata)),
        )
        .await;
    }

    /// 把一条拒绝 CONNECT 的系统命令编码成协商前 JSON 帧直接写给连接，有超时。
    async fn send_connect_rejection_command(
        connection: &Arc<tokio::sync::Mutex<Box<dyn crate::transport::connection::Connection>>>,
        connection_id: &str,
        command: crate::common::protocol::SystemCommand,
    ) {
        use crate::common::message::parser::PRE_NEGOTIATION_PARSER;
        let frame = frame_with_system_command(command, Reliability::BestEffort);
        let data = match PRE_NEGOTIATION_PARSER.serialize(&frame) {
            Ok(data) => data,
            Err(e) => {
                warn!(
                    "[ServerCore] CONNECT 拒绝帧序列化失败: connection_id={}, error={}",
                    connection_id, e
                );
                return;
            }
        };
        let sent = tokio::time::timeout(CONNECT_REJECTION_SEND_TIMEOUT, async {
            connection.lock().await.send(&data).await
        })
        .await;
        if !matches!(sent, Ok(Ok(()))) {
            debug!(
                "[ServerCore] CONNECT 拒绝帧未送达: connection_id={}",
                connection_id
            );
        }
    }

    /// 在 CONNECT_ACK 发送完成后，最终完成协商（标记协商完成并更新连接信息）
    ///
    /// 这样可以确保客户端在收到 CONNECT_ACK 之前发送的消息不会被错误地按加密方式解析
    async fn finalize_negotiation_after_ack(
        &self,
        connection_id: &str,
        final_format: SerializationFormat,
        final_compression: CompressionAlgorithm,
        final_encryption: EncryptionAlgorithm,
    ) {
        let manager = Arc::clone(&self.connection_manager);

        // 获取连接信息（应该已经存在，因为 handle_connect_message 已经创建了）
        let info = match manager.get_connection(connection_id) {
            Some((_, conn_info)) => conn_info,
            None => {
                error!(
                    "[ServerCore] 连接不存在，无法完成协商: connection_id={}",
                    connection_id
                );
                return;
            }
        };

        // 创建 parser（用于协商和 pipeline）
        let compression_clone = final_compression.clone();
        let encryption_clone = final_encryption.clone();
        let parser = crate::common::MessageParser::new(
            final_format,
            compression_clone.clone(),
            encryption_clone.clone(),
        );

        let pipeline = self
            .pipeline_for_negotiation_profile(
                &parser,
                PipelineCacheKey {
                    format: final_format,
                    compression: final_compression.clone(),
                    encryption: final_encryption.clone(),
                },
            )
            .await;

        // 更新连接信息，标记协商完成并设置 parser/pipeline
        if let Err(e) = manager.update_connection_negotiation_with_pipeline(
            connection_id,
            info.device_info.clone(),
            final_format,
            final_compression,
            final_encryption,
            info.user_id.clone(),
            parser,
            pipeline,
        ) {
            error!("[ServerCore] 最终完成协商失败: {}", e);
            return;
        }

        debug!(
            "[ServerCore] 协商最终完成（CONNECT_ACK 已发送）: connection_id={}",
            connection_id
        );
    }

    // ============================================================================
    // 内部辅助方法
    // ============================================================================

    async fn pipeline_for_negotiation_profile(
        &self,
        parser: &MessageParser,
        key: PipelineCacheKey,
    ) -> Option<Arc<MessagePipeline>> {
        if self.shared_middlewares.is_empty() && self.shared_processors.is_empty() {
            return None;
        }

        {
            let cache = self.pipeline_cache.lock().await;
            if let Some(pipeline) = cache.get(&key) {
                return Some(Arc::clone(pipeline));
            }
        }

        let pipeline = MessagePipeline::new(parser.clone());
        for middleware in &self.shared_middlewares {
            pipeline.add_middleware(Arc::clone(middleware)).await;
        }
        for processor in &self.shared_processors {
            pipeline.add_processor(Arc::clone(processor)).await;
        }
        let pipeline = Arc::new(pipeline);

        let mut cache = self.pipeline_cache.lock().await;
        let cached = cache.entry(key).or_insert_with(|| Arc::clone(&pipeline));
        Some(Arc::clone(cached))
    }

    /// 确定协商结果（内部辅助方法）
    fn determine_negotiation_result(
        &self,
        negotiation: &negotiation::NegotiationResult,
    ) -> (
        SerializationFormat,
        CompressionAlgorithm,
        EncryptionAlgorithm,
    ) {
        // 协商规则：
        // - 如果客户端强制指定（force_format=true），使用客户端格式
        // - 如果客户端指定了格式但未强制，优先使用客户端格式（如果服务端支持）
        // - 如果客户端未指定格式，使用服务端默认格式（JSON）
        let final_format = if negotiation.is_forced || negotiation.serialization_format_specified {
            negotiation.serialization_format
        } else {
            self.default_serialization_format
        };

        // 压缩只用客户端解得开的：客户端指定了（或强制）就用它的；没指定时，服务端默认压缩须在
        // 客户端声明能解的压缩（`accept_compression`）之内，否则不压缩。以前没指定就用服务端默认，
        // 不带对应解压器的客户端（例如编译时没开 gzip）解不开此后的帧，包括停机 CLOSE。
        let final_compression =
            if negotiation.is_forced || negotiation.compression != CompressionAlgorithm::None {
                negotiation.compression.clone()
            } else if self.default_compression != CompressionAlgorithm::None
                && negotiation
                    .accepted_compressions
                    .contains(&self.default_compression)
            {
                self.default_compression.clone()
            } else {
                CompressionAlgorithm::None
            };

        // 加密方式
        let final_encryption = if negotiation.encryption != EncryptionAlgorithm::None {
            negotiation.encryption.clone()
        } else {
            self.default_encryption.clone()
        };

        (final_format, final_compression, final_encryption)
    }

    /// 记录协商详情（内部辅助方法）
    fn log_negotiation_details(
        &self,
        connection_id: &str,
        negotiation: &negotiation::NegotiationResult,
        final_format: SerializationFormat,
        final_compression: CompressionAlgorithm,
        final_encryption: EncryptionAlgorithm,
    ) {
        debug!(
            "[ServerCore] 收到 CONNECT 消息: connection_id={}",
            connection_id
        );
        debug!(
            "[ServerCore] 协商详情: 客户端请求={:?}, 客户端是否指定格式={}, 客户端压缩={:?}, 强制模式={}, 服务端默认={:?}, 服务端默认压缩={:?}, 最终格式={:?}, 最终压缩={:?},最终加密={:?} device={:?}, user_id={:?}",
            negotiation.serialization_format,
            negotiation.serialization_format_specified,
            negotiation.compression,
            negotiation.is_forced,
            self.default_serialization_format,
            self.default_compression,
            final_format,
            final_compression,
            final_encryption,
            negotiation.device_info.as_ref().map(|d| &d.platform),
            negotiation.user_id
        );
    }

    /// 处理设备冲突（内部辅助方法）
    ///
    /// `owner` 取自认证后的连接身份（与连接绑定的用户、写进连接元数据的租户一致），冲突只在同一归属内判定。
    /// 认证给出了用户就不再看客户端在 CONNECT 里自报的 user_id，否则持有效令牌的客户端报上别人的 user_id
    /// 就能踢掉别人的设备。
    async fn handle_device_conflict(
        &self,
        connection_id: &str,
        negotiation: &negotiation::NegotiationResult,
        owner: Option<&DeviceOwner>,
    ) -> Vec<String> {
        let mut conflict_connections = Vec::new();

        debug!(
            "[ServerCore] 设备冲突检测条件: device_manager={}, device_info={}, user_id={}",
            self.device_manager.is_some(),
            negotiation.device_info.is_some(),
            owner.is_some()
        );

        if let (Some(device_mgr), Some(device_info)) =
            (&self.device_manager, &negotiation.device_info)
        {
            if let Some(owner) = owner {
                let user_id = owner.user_id();
                info!(
                    "[ServerCore] 开始设备冲突检测: tenant_id={}, user_id={}, connection_id={}, platform={:?}",
                    owner.tenant_id(),
                    user_id,
                    connection_id,
                    device_info.platform
                );

                let manager_trait = self.connection_manager_trait();
                let platform = device_info.platform.clone();

                match device_handler::handle_device_conflict(
                    Some(Arc::clone(device_mgr)),
                    owner,
                    connection_id,
                    &platform,
                    device_info,
                    manager_trait,
                )
                .await
                {
                    Ok(conflict_result) => {
                        conflict_connections = conflict_result.conflict_connections;

                        // 防御性检查：确保冲突连接列表不包含新连接本身
                        conflict_connections.retain(|conn_id| {
                            if conn_id == connection_id {
                                error!(
                                    "[ServerCore] 错误：冲突连接列表包含新连接ID，已过滤: connection_id={}",
                                    connection_id
                                );
                                false
                            } else {
                                true
                            }
                        });

                        if !conflict_connections.is_empty() {
                            info!(
                                "[ServerCore] 检测到设备冲突: user_id={}, 新连接={}, 将踢掉 {} 个旧连接: {:?}",
                                user_id,
                                connection_id,
                                conflict_connections.len(),
                                conflict_connections
                            );
                        } else {
                            debug!(
                                "[ServerCore] 无设备冲突: user_id={}, platform={:?}, 新连接={}",
                                user_id, platform, connection_id
                            );
                        }
                    }
                    Err(e) => {
                        error!("[ServerCore] 设备冲突处理失败: {}", e);
                    }
                }
            } else {
                debug!("[ServerCore] 跳过设备冲突检测: user_id 为空");
            }
        } else {
            debug!(
                "[ServerCore] 跳过设备冲突检测: device_manager={}, device_info={}",
                self.device_manager.is_some(),
                negotiation.device_info.is_some()
            );
        }

        conflict_connections
    }

    /// 认证连接（内部辅助方法）
    async fn authenticate_connection(
        &self,
        frame: &Frame,
        connection_id: &str,
        negotiation: &negotiation::NegotiationResult,
    ) -> Result<ConnectionIdentity> {
        let auth_enabled = self.auth_enabled();

        if !auth_enabled {
            debug!("[ServerCore] 跳过 token 验证: 认证未启用");
            return Ok(ConnectionIdentity::declared(negotiation));
        }

        let Some(authenticator) = &self.authenticator else {
            return Ok(ConnectionIdentity::declared(negotiation));
        };

        // 从 CONNECT 消息的 metadata 中提取 token
        let token = Self::extract_token_from_frame(frame);

        let Some(token) = token else {
            error!("[ServerCore] 未提供 token: connection_id={}", connection_id);
            return Err(crate::common::error::TransportError::authentication_failed(
                "未提供 token".to_string(),
            ));
        };

        debug!(
            "[ServerCore] 开始验证 token: connection_id={}",
            connection_id
        );

        let metadata = Self::extract_system_command_metadata(frame);

        match authenticator
            .authenticate(
                &token,
                connection_id,
                negotiation.device_info.as_ref(),
                metadata,
            )
            .await
        {
            Ok(auth_result) => {
                if auth_result.authenticated
                    && auth_result
                        .user_id
                        .as_deref()
                        .is_none_or(|user_id| user_id.trim().is_empty())
                {
                    // 认证器说通过却没给出用户：这是认证器的实现问题。不能拿客户端在 CONNECT 里自报的
                    // user_id 顶上——那等于不认证，持任意有效令牌就能冒用别人的身份。
                    error!(
                        "[ServerCore] 认证器返回已通过但没有 user_id，拒绝连接: connection_id={}",
                        connection_id
                    );
                    Err(crate::common::error::TransportError::authentication_failed(
                        "认证结果缺少用户".to_string(),
                    ))
                } else if auth_result.authenticated {
                    debug!(
                        "[ServerCore] Token 验证成功: connection_id={}, user_id={:?}, tenant_id={:?}",
                        connection_id,
                        auth_result.user_id,
                        auth_result.tenant_id()
                    );
                    Ok(ConnectionIdentity {
                        tenant_id: auth_result.tenant_id().map(str::to_owned),
                        access_serial: auth_result.access_serial,
                        user_id: auth_result.user_id,
                        metadata: auth_result.user_metadata,
                    })
                } else if let Some(upgrade) = auth_result.upgrade_required {
                    // 版本门禁：客户端构建过低或被阻断。这是终止类拒绝，客户端进入强制更新，
                    // 不能报成鉴权失败（会去换令牌）或服务不可用（会退避重连）。
                    info!(
                        "[ServerCore] 客户端构建需要升级，拒绝连接: connection_id={}, min_build={}",
                        connection_id, upgrade.min_build
                    );
                    Err(upgrade_required_error(&upgrade))
                } else if auth_result.retryable {
                    // 认证依赖暂时不可用（如租户状态读不到）：不是对令牌或租户的结论。按服务不可用拒绝，
                    // 客户端退避重连；报成鉴权失败会让客户端去换令牌，报成租户不可用会让它终止会话。
                    let error_msg = auth_result
                        .error_message
                        .unwrap_or_else(|| "认证暂不可用".to_string());
                    warn!(
                        "[ServerCore] 认证暂不可用，按可重试拒绝: connection_id={}, error={}",
                        connection_id, error_msg
                    );
                    Err(crate::common::error::TransportError::localized(
                        crate::common::error::ErrorCode::ServiceUnavailable,
                        error_msg,
                    ))
                } else {
                    let error_msg = auth_result
                        .error_message
                        .unwrap_or_else(|| "Token 验证失败".to_string());
                    // warn 而不是 error：客户端 token 过期是**常态**，
                    // 端上会带着旧 token 重连、拿到 401 后再刷新，一次过期
                    // 就是十几条日志。用 ERROR 记它会把真正的服务端故障淹掉
                    // （实测一个开着的客户端 10 分钟刷了 30 条 ERROR）。
                    // 鉴权失败本身仍然照常拒绝，只是不再冒充服务端错误。
                    warn!(
                        "[ServerCore] Token 验证失败: connection_id={}, error={}",
                        connection_id, error_msg
                    );
                    Err(crate::common::error::TransportError::authentication_failed(
                        error_msg,
                    ))
                }
            }
            Err(e) => {
                // 认证器出错（按 trait 约定是系统错误，如依赖读不到），不是对令牌的结论。与
                // 暂时性拒绝一样按服务不可用拒绝，客户端退避重连；报成鉴权失败会让客户端去换一个
                // 本来有效的令牌。错误文本只进服务端日志，下发给客户端的是错误码本身。
                error!(
                    "[ServerCore] 认证过程出错，按可重试拒绝: connection_id={}, error={}",
                    connection_id, e
                );
                Err(crate::common::error::TransportError::localized(
                    crate::common::error::ErrorCode::ServiceUnavailable,
                    format!("认证过程出错: {}", e),
                ))
            }
        }
    }

    /// 从 Frame 中提取 token（内部辅助方法）
    fn extract_token_from_frame(frame: &Frame) -> Option<String> {
        frame.command.as_ref().and_then(|cmd| {
            if let Some(crate::common::protocol::flare::core::commands::command::Type::System(
                sys_cmd,
            )) = &cmd.r#type
            {
                sys_cmd
                    .metadata
                    .get("token")
                    .and_then(|bytes| String::from_utf8(bytes.clone()).ok())
            } else {
                None
            }
        })
    }

    /// 从 Frame 中提取系统命令的 metadata（内部辅助方法）
    fn extract_system_command_metadata(
        frame: &Frame,
    ) -> Option<&std::collections::HashMap<String, Vec<u8>>> {
        frame.command.as_ref().and_then(|cmd| {
            if let Some(crate::common::protocol::flare::core::commands::command::Type::System(
                sys_cmd,
            )) = &cmd.r#type
            {
                Some(&sys_cmd.metadata)
            } else {
                None
            }
        })
    }

    /// 更新连接信息（内部辅助方法）
    ///
    /// 注意：此方法不标记协商完成，只更新基本信息
    /// 协商完成将在 CONNECT_ACK 发送完成后由 finalize_negotiation_after_ack 标记
    async fn update_connection_info(
        &self,
        connection_id: &str,
        negotiation: &negotiation::NegotiationResult,
        update: NegotiatedConnectionUpdate,
    ) {
        let manager = Arc::clone(&self.connection_manager);

        // update.user_id 就是连接身份里的用户（见 handle_connect_message），这里不再回落到自报值
        let auth_user_id = update.user_id.clone();
        let user_id = auth_user_id.clone();

        // 只更新基本信息，不标记协商完成，也不创建 parser/pipeline
        // parser/pipeline 将在 CONNECT_ACK 发送完成后创建
        if let Err(e) = manager.update_connection_negotiation(
            connection_id,
            negotiation.device_info.clone(),
            update.format,
            update.compression,
            update.encryption,
            user_id.clone(),
            update.metadata,
        ) {
            error!("[ServerCore] 更新连接协商信息失败: {}", e);
            return;
        }

        // 验证更新是否成功
        if let Some(user_id) = &user_id {
            debug!(
                "[ServerCore] 已更新连接协商信息: connection_id={}, user_id={}",
                connection_id, user_id
            );

            if let Some((_, conn_info)) = manager.get_connection(connection_id) {
                match conn_info.user_id {
                    Some(ref updated_user_id) => {
                        debug!(
                            "[ServerCore] 验证成功: 连接信息中的 user_id={}",
                            updated_user_id
                        );
                    }
                    None => {
                        error!("[ServerCore] 验证失败: 连接信息中的 user_id 仍为 None");
                    }
                }
            }
        } else {
            warn!(
                "[ServerCore] 连接信息中没有 user_id: connection_id={}, negotiation.user_id={:?}, auth_user_id={:?}",
                connection_id, negotiation.user_id, auth_user_id
            );
        }
    }

    /// 标记连接为已验证（内部辅助方法）
    async fn mark_connection_authenticated(
        &self,
        connection_id: &str,
        auth_user_id: &Option<String>,
    ) {
        let manager = Arc::clone(&self.connection_manager);
        let manager_trait = manager as Arc<dyn ConnectionManagerTrait>;
        let auth_enabled = self.auth_enabled();

        if let Err(e) = manager_trait
            .set_connection_authenticated(connection_id, auth_user_id.clone())
            .await
        {
            error!("[ServerCore] 标记连接为已验证失败: {}", e);
            return;
        }

        if auth_enabled {
            debug!(
                "[ServerCore] 连接已标记为已验证（认证通过）: connection_id={}, user_id={:?}",
                connection_id, auth_user_id
            );
        } else {
            debug!(
                "[ServerCore] 连接已标记为已验证（无需认证）: connection_id={}, user_id={:?}",
                connection_id, auth_user_id
            );
        }
    }

    /// 创建 CONNECT_ACK（内部辅助方法）
    fn create_connect_ack(
        &self,
        final_format: SerializationFormat,
        final_compression: CompressionAlgorithm,
        final_encryption: EncryptionAlgorithm,
        conflict_connections: &[String],
        access_serial: u64,
    ) -> Frame {
        let mut ack_metadata = std::collections::HashMap::new();

        self.connect_ack_info(access_serial)
            .write_metadata(&mut ack_metadata);

        // 如果有冲突连接，通知客户端
        if !conflict_connections.is_empty() {
            let conflicts_json =
                serde_json::to_string(conflict_connections).unwrap_or_else(|_| "[]".to_string());
            ack_metadata.insert(
                "conflict_connections".to_string(),
                conflicts_json.into_bytes(),
            );
        }

        // 创建 CONNECT_ACK，包含完整的协商结果：格式、压缩、加密
        let connect_ack_cmd = negotiation::create_connect_ack(
            final_format,
            final_compression,
            final_encryption, // 使用配置的默认加密算法
            Some(ack_metadata),
        );

        frame_with_system_command(connect_ack_cmd, Reliability::AtLeastOnce)
    }
}

/// 让 ServerCore 实现 ServerHandle trait
/// 这样可以在任何需要发送消息的地方注入 ServerCore，而不需要整个 Server
#[async_trait]
impl ServerHandle for ServerCore {
    async fn send_to(&self, connection_id: &str, frame: &Frame) -> Result<()> {
        self.send_to(connection_id, frame).await
    }

    async fn send_to_user(&self, owner: &DeviceOwner, frame: &Frame) -> Result<()> {
        self.send_to_user(owner, frame).await
    }

    async fn broadcast(&self, frame: &Frame) -> Result<()> {
        self.broadcast(frame).await
    }

    async fn broadcast_except(&self, frame: &Frame, exclude_connection_id: &str) -> Result<()> {
        self.broadcast_except(frame, exclude_connection_id).await
    }

    async fn disconnect(&self, connection_id: &str) -> Result<()> {
        self.disconnect(connection_id).await
    }

    fn connection_count(&self) -> usize {
        self.connection_count()
    }

    fn user_count(&self) -> usize {
        self.user_count()
    }
}

/// 拒绝帧最多等这么久；对端不读也不能拖住关连接。
const CONNECT_REJECTION_SEND_TIMEOUT: Duration = Duration::from_secs(1);

/// 版本门禁拒绝转成错误：`UPGRADE_REQUIRED`，`min_build` 与 `release_hint` 放进 `params`，
/// 发拒绝帧时再从里面取回（见 [`upgrade_required_details`]）。
fn upgrade_required_error(
    upgrade: &crate::server::auth::UpgradeRequired,
) -> crate::common::error::TransportError {
    use crate::common::constants::metadata_keys;
    let mut params = HashMap::from([(
        metadata_keys::MIN_BUILD.to_string(),
        upgrade.min_build.to_string(),
    )]);
    if let Some(hint) = &upgrade.release_hint {
        params.insert(metadata_keys::RELEASE_HINT.to_string(), hint.clone());
    }
    crate::common::error::TransportError::Localized {
        code: crate::common::error::ErrorCode::UpgradeRequired,
        reason: crate::common::error::ErrorCode::UpgradeRequired
            .as_str()
            .to_string(),
        details: None,
        params: Some(params),
        timestamp: chrono::Utc::now(),
    }
}

/// 从 [`upgrade_required_error`] 造出的错误里取回最低构建号与升级说明。没有参数、缺最低构建号或
/// 它不是十进制整数时返回 `None`（不静默当成 0）。
fn upgrade_required_details(
    error: &crate::common::error::TransportError,
) -> Option<(u64, Option<String>)> {
    use crate::common::constants::metadata_keys;
    let crate::common::error::TransportError::Localized {
        params: Some(params),
        ..
    } = error
    else {
        return None;
    };
    let min_build = params.get(metadata_keys::MIN_BUILD)?.parse().ok()?;
    Some((min_build, params.get(metadata_keys::RELEASE_HINT).cloned()))
}

/// 认证器给出的失败原因是否为可下发的类型化错误码：大写字母开头，只含大写字母、数字、下划线。
fn is_typed_reason(reason: &str) -> bool {
    let mut chars = reason.chars();
    chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && reason.len() <= 64
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

#[cfg(test)]
mod tests;
