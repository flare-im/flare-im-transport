//! Temporary path for callers that still import `flare_im_transport::common`; removed in 3.0.0.

#[cfg(not(target_arch = "wasm32"))]
pub use crate::cert;
pub use crate::compression::{CompressionAlgorithm, CompressionUtil, Compressor};
pub use crate::config_types::{HeartbeatAppState, HeartbeatConfig, TlsConfig, TransportProtocol};
pub use crate::constants::*;
pub use crate::conversation::*;
pub use crate::device::{
    DeviceConflictStrategy, DeviceConflictStrategyBuilder, DeviceDescriptor, DevicePlatform,
};
pub use crate::encryption::{EncryptionAlgorithm, EncryptionUtil, Encryptor};
pub use crate::error::{ErrorBuilder, ErrorCode, Result, TransportError};
pub use crate::features::FeatureSet;
pub use crate::kick::{DEVICE_CONFLICT_REASON, TENANT_UNAVAILABLE_REASON};
pub use crate::link::{CloseKind, ConnectAckMetadata, ServerClose, ServerRejection};
pub use crate::message::{
    ArcMessageMiddleware, ArcMessageProcessor, DelegateProcessor, FunctionProcessor, LogLevel,
    LoggingMiddleware, MessageContext, MessageEvent, MessageHandler, MessageMiddleware,
    MessageParser, MessagePipeline, MessageProcessor, MetricsMiddleware, ValidationMiddleware,
};
pub use crate::message_observer::{ArcMessageObserver, MessageObserver};
pub use crate::platform::{
    AES256_KEY_LEN, MonotonicInstant, clear_runtime_encryption_key, default_local_ws_url,
    format_now_rfc3339, generate_id, has_runtime_encryption_key, interval, monotonic_now,
    parse_encryption_key_hex, parse_encryption_key_utf8, register_aes256_encryption,
    resolve_encryption_key_bytes, runtime_instance_id, set_runtime_encryption_key, sleep, timeout,
    wall_clock_ms, web_device_info,
};
pub use crate::protocol::{
    Command, CustomCommand, Frame, NotificationCommand, PayloadCommand, Reliability,
    SerializationFormat, SystemCommand,
};
pub use crate::serializer::{SerializationUtil, Serializer};
pub use crate::shutdown::{
    SERVER_SHUTDOWN_REASON, is_server_shutdown_reason, server_shutdown_reconnect_delay,
};
pub use crate::{
    compression, config_types, constants, conversation, device, encryption, error, features, kick,
    link, message, message_observer, platform, protobuf_decoder, protocol, serializer, shutdown,
};

// shortcut: old names kept while dependents move over; removed in 3.0.0.
pub use crate::device::DeviceInfo;
pub use crate::link::ConnectAckInfo;
