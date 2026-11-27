//! 错误类型转换

use super::transport_error::TransportError;

// ============================================================
// 从其他错误类型转换
// ============================================================

impl From<&str> for TransportError {
    fn from(err: &str) -> Self {
        TransportError::general_error(err)
    }
}

impl From<String> for TransportError {
    fn from(err: String) -> Self {
        TransportError::general_error(err)
    }
}

impl From<std::io::Error> for TransportError {
    fn from(err: std::io::Error) -> Self {
        TransportError::io(err.to_string())
    }
}

impl From<serde_json::Error> for TransportError {
    fn from(err: serde_json::Error) -> Self {
        TransportError::deserialization_error(err.to_string())
    }
}

impl From<prost::DecodeError> for TransportError {
    fn from(err: prost::DecodeError) -> Self {
        TransportError::deserialization_error(err.to_string())
    }
}

impl From<prost::EncodeError> for TransportError {
    fn from(err: prost::EncodeError) -> Self {
        TransportError::encoding_error(err.to_string())
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl From<tokio::time::error::Elapsed> for TransportError {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        TransportError::timeout("操作超时")
    }
}

#[cfg(target_arch = "wasm32")]
impl From<wasmtimer::tokio::error::Elapsed> for TransportError {
    fn from(_: wasmtimer::tokio::error::Elapsed) -> Self {
        TransportError::timeout("操作超时")
    }
}
