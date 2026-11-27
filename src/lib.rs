//! Production-oriented long-connection primitives for realtime Rust systems.
//!
//! `flare-im-transport` provides the transport foundation used by Flare IM and other
//! realtime applications. It focuses on connection-oriented infrastructure:
//! WebSocket, QUIC, optional TCP, negotiation, heartbeat policy, reconnection,
//! message parsing, compression, encryption, and extensible middleware.
//!
//! The crate intentionally stays transport-centric and business-neutral.
//! Product semantics such as message sequence allocation, inbox sync, push
//! delivery, moderation, and tenant-specific policy should live in higher-level
//! services or extension crates.
//!
//! # Main Modules
//!
//! - [`protocol`], [`message`], [`serializer`], [`compression`], [`encryption`],
//!   [`error`], [`features`] and [`config_types`] contain protocol frames, parsers, codecs, compression,
//!   encryption, errors, feature discovery, and shared configuration types.
//! - [`transport`] contains transport events, framing helpers, and concrete
//!   transport implementations.
//! - [`client`] contains client builders, connection orchestration, heartbeat
//!   handling, reconnect support, and native or wasm WebSocket clients.
//! - `server` contains native server builders, connection management,
//!   negotiation, event handling, and transport listeners.
//!
//! # Feature Flags
//!
//! - `client`: client builders and transport clients.
//! - `server`: native server builders and connection management.
//! - `websocket`: WebSocket transport.
//! - `quic`: native QUIC transport.
//! - `tcp`: optional length-prefixed TCP transport.
//! - `wasm`: wasm32 WebSocket client support.
//! - `compression-gzip`: Gzip compression support.
//! - `encryption-aes-gcm`: AES-256-GCM encryption support.
//! - `full`: default feature set plus TCP.
//!
//! # Runtime Model
//!
//! A typical connection goes through transport establishment, CONNECT
//! negotiation, parser alignment, NEGOTIATION_READY, heartbeat startup, message
//! exchange, and disconnect or reconnect cleanup. The public builders hide most
//! of this lifecycle while keeping failure semantics explicit through typed
//! errors and connection events.
//!
//! # Choosing An Entry Point
//!
//! - Start with `client::FlareClientBuilder` or `server::FlareServerBuilder`
//!   for production integrations that need traits, middleware, and connection
//!   lifecycle hooks.
//! - Use `client::ClientBuilder` or `server::ServerBuilder` for compact
//!   examples and closure-based prototypes.
//! - Use [`transport`] directly only when building a custom runtime adapter or
//!   transport-level integration.
//!
//! # Minimal Server Sketch
//!
//! ```no_run
//! use async_trait::async_trait;
//! use flare_im_transport::error::Result;
//! use flare_im_transport::protocol::{Frame, PayloadCommand};
//! use flare_im_transport::server::events::handler::ServerEventHandler;
//! use flare_im_transport::server::FlareServerBuilder;
//! use std::sync::Arc;
//!
//! struct Handler;
//!
//! #[async_trait]
//! impl ServerEventHandler for Handler {
//!     async fn handle_message(
//!         &self,
//!         _command: &PayloadCommand,
//!         _connection_id: &str,
//!     ) -> Result<Option<Frame>> {
//!         Ok(None)
//!     }
//! }
//!
//! # #[cfg(all(feature = "server", not(target_arch = "wasm32")))]
//! # async fn run() -> Result<()> {
//! let server = FlareServerBuilder::new("0.0.0.0:8080", Arc::new(Handler)).build()?;
//! server.start().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Documentation
//!
//! See the repository README for installation, examples, performance baselines,
//! and release verification guidance:
//! <https://github.com/flare-im/flare-im-transport>.

#[cfg(not(target_arch = "wasm32"))]
pub mod cert;
pub mod common;
pub mod compression;
pub mod config_types;
pub mod constants;
pub mod conversation;
pub mod device;
pub mod encryption;
pub mod error;
pub mod features;
pub mod kick;
pub mod link;
pub mod message;
pub mod message_observer;
pub mod platform;
pub mod protobuf_decoder;
pub mod protocol;
pub mod serializer;
pub mod shutdown;

#[cfg(all(feature = "server", not(target_arch = "wasm32")))]
pub mod server;

#[cfg(feature = "client")]
pub mod client;
pub mod transport;

#[cfg(all(
    feature = "client",
    not(target_arch = "wasm32"),
    any(feature = "websocket", feature = "quic", feature = "tcp")
))]
pub use client::HybridClient;
#[cfg(all(
    feature = "server",
    not(target_arch = "wasm32"),
    any(feature = "websocket", feature = "quic", feature = "tcp")
))]
pub use server::HybridServer;

#[cfg(all(feature = "client", not(target_arch = "wasm32")))]
pub use client::{ClientBuilder, ObserverClient, ObserverClientBuilder, SimpleClient};
#[cfg(all(feature = "server", not(target_arch = "wasm32")))]
pub use server::{
    DefaultServerHandle, MessageContext, ObserverServer, ObserverServerBuilder, ServerBuilder,
    ServerHandle, SimpleServer,
};

#[cfg(all(feature = "client", target_arch = "wasm32"))]
pub use client::{
    ClientBuilder, FlareClient, FlareClientBuilder, MessageListener, SimpleClient, WebSocketClient,
};

// Commonly used types at the crate root.
pub use compression::{CompressionAlgorithm, CompressionUtil, Compressor};
pub use config_types::{HeartbeatAppState, HeartbeatConfig, TlsConfig, TransportProtocol};
pub use constants::*;
pub use conversation::*;
pub use device::{
    DeviceConflictStrategy, DeviceConflictStrategyBuilder, DeviceDescriptor, DevicePlatform,
};
pub use encryption::{EncryptionAlgorithm, EncryptionUtil, Encryptor};
pub use error::{ErrorBuilder, ErrorCode, Result, TransportError};
pub use features::FeatureSet;
pub use kick::{DEVICE_CONFLICT_REASON, TENANT_UNAVAILABLE_REASON};
pub use link::{CloseKind, ConnectAckMetadata, ServerClose, ServerRejection};
pub use message::{
    ArcMessageMiddleware, ArcMessageProcessor, DelegateProcessor, FunctionProcessor, LogLevel,
    LoggingMiddleware, MessageEvent, MessageHandler, MessageMiddleware, MessageParser,
    MessagePipeline, MessageProcessor, MetricsMiddleware, ValidationMiddleware,
};
pub use message_observer::{ArcMessageObserver, MessageObserver};
pub use platform::{
    AES256_KEY_LEN, MonotonicInstant, clear_runtime_encryption_key, default_local_ws_url,
    format_now_rfc3339, generate_id, has_runtime_encryption_key, interval, monotonic_now,
    parse_encryption_key_hex, parse_encryption_key_utf8, register_aes256_encryption,
    resolve_encryption_key_bytes, runtime_instance_id, set_runtime_encryption_key, sleep, timeout,
    wall_clock_ms, web_device_info,
};
pub use protocol::{
    Command, CustomCommand, Frame, NotificationCommand, PayloadCommand, Reliability,
    SerializationFormat, SystemCommand,
};
pub use serializer::{SerializationUtil, Serializer};
pub use shutdown::{
    SERVER_SHUTDOWN_REASON, is_server_shutdown_reason, server_shutdown_reconnect_delay,
};
