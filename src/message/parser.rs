//! 消息解析模块
//!
//! 负责将原始字节数据解析为 Frame 消息
//! 使用压缩器、序列化器和加密器模块的标准接口，支持自动检测和扩展

use crate::compression::{self, CompressionAlgorithm};
use crate::encryption::{self, EncryptionAlgorithm};
use crate::error::Result;
use crate::protocol::{Frame, SerializationFormat};
use crate::serializer;
use lazy_static::lazy_static;

/// Historical tuning threshold retained for callers that inspect parser policy.
///
/// Once a connection negotiates compression, every post-negotiation frame must
/// use that compression algorithm. Leaving small frames uncompressed breaks the
/// wire contract because the server parses confirmed connections strictly.
pub const MIN_COMPRESSION_PAYLOAD_BYTES: usize = 512;

// 协商前的消息解析器（全局共享）
// 所有连接在协商完成前都使用相同的配置：JSON、不压缩、不加密
// 使用场景：CONNECT、CONNECT_ACK、NEGOTIATION_READY 消息的解析和序列化
// 使用 lazy_static 实现全局单例，避免每次消息处理都创建新的 parser
lazy_static! {
    pub static ref PRE_NEGOTIATION_PARSER: MessageParser = MessageParser::new(
        SerializationFormat::Json,
        CompressionAlgorithm::None,
        EncryptionAlgorithm::None,
    );
}

/// 消息解析器
#[derive(Debug, Clone)]
pub struct MessageParser {
    default_format: SerializationFormat,
    default_compression: CompressionAlgorithm,
    default_encryption: EncryptionAlgorithm,
    /// 自定义序列化格式名称（可选）
    ///
    /// 当使用自定义序列化格式时，通过此字段指定格式名称
    /// 如果设置了此字段，序列化/反序列化时会优先使用名称查找序列化器
    /// 否则使用 `default_format` 对应的内置序列化器
    custom_format_name: Option<String>,
}

impl MessageParser {
    /// 创建新的消息解析器
    pub fn new(
        format: SerializationFormat,
        compression: CompressionAlgorithm,
        encryption: EncryptionAlgorithm,
    ) -> Self {
        Self {
            default_format: format,
            default_compression: compression,
            default_encryption: encryption,
            custom_format_name: None,
        }
    }

    /// 创建使用自定义序列化格式的解析器
    ///
    /// # 参数
    /// - `format_name`: 自定义序列化格式名称（必须在注册表中注册）
    /// - `compression`: 压缩算法
    /// - `encryption`: 加密算法
    ///
    /// # 示例
    /// ```rust
    /// use flare_im_transport::message::MessageParser;
    /// use flare_im_transport::compression::CompressionAlgorithm;
    /// use flare_im_transport::encryption::EncryptionAlgorithm;
    ///
    /// // 创建使用自定义格式的解析器
    /// let parser = MessageParser::with_custom_format(
    ///     "messagepack",
    ///     CompressionAlgorithm::None,
    ///     EncryptionAlgorithm::None,
    /// );
    /// ```
    pub fn with_custom_format(
        format_name: &str,
        compression: CompressionAlgorithm,
        encryption: EncryptionAlgorithm,
    ) -> Self {
        Self {
            default_format: SerializationFormat::Json, // 占位符，实际使用 custom_format_name
            default_compression: compression,
            default_encryption: encryption,
            custom_format_name: Some(format_name.to_string()),
        }
    }

    /// 创建使用指定格式和压缩的解析器
    pub fn new_with_format_compression(
        format: SerializationFormat,
        compression: CompressionAlgorithm,
    ) -> Self {
        Self::new(format, compression, EncryptionAlgorithm::None)
    }

    /// 创建使用 Protobuf 格式的解析器
    pub fn protobuf() -> Self {
        Self::new(
            SerializationFormat::Protobuf,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::None,
        )
    }

    /// 创建使用 JSON 格式的解析器
    pub fn json() -> Self {
        Self::new(
            SerializationFormat::Json,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::None,
        )
    }

    /// 获取默认序列化格式
    pub fn default_format(&self) -> SerializationFormat {
        self.default_format
    }

    /// 获取默认压缩算法
    pub fn default_compression(&self) -> CompressionAlgorithm {
        self.default_compression.clone()
    }

    /// 获取默认加密算法
    pub fn default_encryption(&self) -> EncryptionAlgorithm {
        self.default_encryption.clone()
    }

    /// 解析消息：解密 -> 解压缩 -> 反序列化，严格按本解析器的加密与压缩配置。
    ///
    /// 解不开的数据不当明文、不当未压缩数据处理，直接报错：协商了加密以后，
    /// 链路上的人不能不带密钥注入帧。协商前的帧（JSON、不压缩、不加密）由调用方用
    /// [`PRE_NEGOTIATION_PARSER`] 解析。
    pub fn parse(&self, data: &[u8]) -> Result<Frame> {
        let decrypted = self.decrypt_data(data)?;
        let decompressed = self.decompress_data(&decrypted)?;
        self.deserialize(&decompressed)
    }

    /// 根据指定格式解析消息
    pub fn parse_with_format(&self, data: &[u8], format: SerializationFormat) -> Result<Frame> {
        // 1. 解密数据
        let decrypted = self.decrypt_data(data)?;

        // 2. 解压缩数据
        let decompressed = self.decompress_data(&decrypted)?;

        // 3. 使用指定的序列化器（优先使用自定义格式名称）
        let serializer = if let Some(custom_name) = &self.custom_format_name {
            // 如果指定了自定义格式名称，优先使用名称查找
            serializer::get_serializer_by_name(custom_name)
        } else {
            // 否则使用格式枚举查找
            serializer::get_serializer(format)
        }
        .ok_or_else(|| {
            let format_info = if let Some(name) = &self.custom_format_name {
                format!("custom format '{}'", name)
            } else {
                format!("{:?}", format)
            };
            crate::error::TransportError::deserialization_error(format!(
                "Serializer not found: {}",
                format_info
            ))
        })?;

        serializer.deserialize(&decompressed)
    }

    /// 序列化消息（使用默认格式、压缩和加密）
    pub fn serialize(&self, frame: &Frame) -> Result<Vec<u8>> {
        self.serialize_with_format(
            frame,
            self.default_format,
            self.default_compression.clone(),
            self.default_encryption.clone(),
        )
    }

    /// 序列化消息（指定格式、压缩和加密）
    ///
    /// 处理流程：序列化 -> 压缩 -> 加密
    pub fn serialize_with_format(
        &self,
        frame: &Frame,
        format: SerializationFormat,
        compression: CompressionAlgorithm,
        encryption: EncryptionAlgorithm,
    ) -> Result<Vec<u8>> {
        // 1. 使用指定的序列化器序列化（优先使用自定义格式名称）
        let serializer = if let Some(custom_name) = &self.custom_format_name {
            // 如果指定了自定义格式名称，优先使用名称查找
            serializer::get_serializer_by_name(custom_name)
        } else {
            // 否则使用格式枚举查找
            serializer::get_serializer(format)
        }
        .ok_or_else(|| {
            let format_info = if let Some(name) = &self.custom_format_name {
                format!("custom format '{}'", name)
            } else {
                format!("{:?}", format)
            };
            crate::error::TransportError::encoding_error(format!(
                "Serializer not found: {}",
                format_info
            ))
        })?;

        let data = serializer.serialize(frame)?;

        // 2. 应用压缩。协商压缩后必须所有帧都压缩，否则严格解析端会按协商算法拒绝未压缩小包。
        let compressed = if Self::should_compress_payload(data.len(), &compression) {
            compression::compress(&data, compression)?
        } else {
            data
        };

        // 3. 应用加密
        self.encrypt_data(&compressed, encryption)
    }

    /// 序列化消息（指定格式和压缩，使用默认加密）
    pub fn serialize_with_format_compression(
        &self,
        frame: &Frame,
        format: SerializationFormat,
        compression: CompressionAlgorithm,
    ) -> Result<Vec<u8>> {
        self.serialize_with_format(frame, format, compression, self.default_encryption.clone())
    }

    /// 从 Frame 的 metadata 中读取压缩算法
    pub fn get_compression_from_frame(frame: &Frame) -> CompressionAlgorithm {
        frame
            .metadata
            .get("compression")
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .and_then(CompressionAlgorithm::from_str)
            .unwrap_or(CompressionAlgorithm::None)
    }

    /// 判断序列化后的 payload 是否必须按协商结果压缩。
    pub fn should_compress_payload(payload_len: usize, compression: &CompressionAlgorithm) -> bool {
        let _ = payload_len;
        *compression != CompressionAlgorithm::None
    }

    /// 从 Frame 的 metadata 中读取序列化格式
    pub fn get_format_from_frame(frame: &Frame) -> Option<SerializationFormat> {
        frame
            .metadata
            .get("format")
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .and_then(|s| {
                if s.eq_ignore_ascii_case("protobuf") {
                    Some(SerializationFormat::Protobuf)
                } else if s.eq_ignore_ascii_case("json") {
                    Some(SerializationFormat::Json)
                } else {
                    None
                }
            })
    }

    /// 从 Frame 的 metadata 中读取加密算法
    pub fn get_encryption_from_frame(frame: &Frame) -> EncryptionAlgorithm {
        frame
            .metadata
            .get("encryption")
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .and_then(EncryptionAlgorithm::from_str)
            .unwrap_or(EncryptionAlgorithm::None)
    }

    // ============================================================================
    // 内部辅助方法
    // ============================================================================

    /// 解密数据（内部辅助方法）：解不开直接报错。
    fn decrypt_data(&self, data: &[u8]) -> Result<Vec<u8>> {
        // 如果加密算法是 None，直接返回数据
        if self.default_encryption == EncryptionAlgorithm::None {
            return Ok(data.to_vec());
        }

        // 从全局注册表中查找加密器
        let encryptor_name = self.default_encryption.as_str();
        let encryptor = encryption::find(&encryptor_name).ok_or_else(|| {
            // 提供更详细的错误信息，包括已注册的加密器列表
            let registered = encryption::list_registered();
            let error_msg = format!(
                "Encryptor '{}' not found. Registered: {:?}",
                encryptor_name, registered
            );
            tracing::error!("{}", error_msg);
            crate::error::TransportError::deserialization_error(error_msg)
        })?;

        encryptor.decrypt(data).map_err(|e| {
            crate::error::TransportError::deserialization_error(format!(
                "解密失败: encryption={:?}, error={}, data_len={}",
                self.default_encryption,
                e,
                data.len()
            ))
        })
    }

    /// 加密数据（内部辅助方法）
    fn encrypt_data(&self, data: &[u8], encryption: EncryptionAlgorithm) -> Result<Vec<u8>> {
        // 如果加密算法是 None，直接返回数据
        if encryption == EncryptionAlgorithm::None {
            return Ok(data.to_vec());
        }

        // 从全局注册表中查找加密器
        let encryptor_name = encryption.as_str();
        let encryptor = encryption::find(&encryptor_name).ok_or_else(|| {
            // 提供更详细的错误信息，包括已注册的加密器列表
            let registered = encryption::list_registered();
            let error_msg = format!(
                "Encryptor '{}' not found. Registered: {:?}",
                encryptor_name, registered
            );
            tracing::error!("{}", error_msg);
            crate::error::TransportError::encoding_error(error_msg)
        })?;

        // 加密数据
        encryptor.encrypt(data)
    }

    /// 解压缩数据（内部辅助方法）：配置了压缩但数据没压缩或解不开，直接报错。
    fn decompress_data(&self, data: &[u8]) -> Result<Vec<u8>> {
        if self.default_compression == CompressionAlgorithm::None {
            return Ok(data.to_vec());
        }

        match compression::auto_decompress(data) {
            Ok((decompressed, detected)) if detected != CompressionAlgorithm::None => {
                Ok(decompressed)
            }
            Ok(_) => Err(crate::error::TransportError::deserialization_error(
                format!(
                    "解压缩失败: 配置了压缩 {:?} 但数据未压缩",
                    self.default_compression
                ),
            )),
            Err(e) => Err(crate::error::TransportError::deserialization_error(
                format!(
                    "解压缩失败: compression={:?}, error={}",
                    self.default_compression, e
                ),
            )),
        }
    }

    /// 反序列化已解压缩的数据（内部辅助方法）：先按内容识别出的格式，再按本解析器的格式。
    fn deserialize(&self, decompressed: &[u8]) -> Result<Frame> {
        for serializer in serializer::auto_detect(decompressed) {
            if let Ok(frame) = serializer.deserialize(decompressed) {
                return Ok(frame);
            }
        }

        let format_info = if let Some(name) = &self.custom_format_name {
            format!("custom format '{}'", name)
        } else {
            format!("format {:?}", self.default_format)
        };
        let serializer = if let Some(custom_name) = &self.custom_format_name {
            serializer::get_serializer_by_name(custom_name)
        } else {
            serializer::get_serializer(self.default_format)
        }
        .ok_or_else(|| {
            crate::error::TransportError::deserialization_error(format!(
                "Serializer not found for {}",
                format_info
            ))
        })?;
        serializer.deserialize(decompressed).map_err(|e| {
            crate::error::TransportError::deserialization_error(format!(
                "反序列化失败: {}, error={}",
                format_info, e
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{FrameBuilder, ping};

    #[test]
    fn test_parse_protobuf() {
        let parser = MessageParser::protobuf();
        let frame = FrameBuilder::new()
            .with_command(crate::protocol::Command {
                r#type: Some(crate::protocol::flare::core::commands::command::Type::System(ping())),
            })
            .build();

        let data = parser.serialize(&frame).unwrap();
        let parsed = parser.parse(&data).unwrap();
        assert_eq!(parsed.message_id, frame.message_id);
    }

    #[test]
    fn test_parse_json() {
        let parser = &PRE_NEGOTIATION_PARSER;
        let frame = FrameBuilder::new()
            .with_command(crate::protocol::Command {
                r#type: Some(crate::protocol::flare::core::commands::command::Type::System(ping())),
            })
            .build();

        let data = parser.serialize(&frame).unwrap();
        let parsed = parser.parse(&data).unwrap();
        assert_eq!(parsed.message_id, frame.message_id);
    }

    #[test]
    #[cfg(feature = "compression-gzip")]
    fn small_payload_uses_negotiated_compression_and_strict_parse_accepts_it() {
        let parser = MessageParser::new(
            SerializationFormat::Protobuf,
            CompressionAlgorithm::Gzip,
            EncryptionAlgorithm::None,
        );
        let frame = FrameBuilder::new()
            .with_command(crate::protocol::Command {
                r#type: Some(crate::protocol::flare::core::commands::command::Type::System(ping())),
            })
            .build();

        let data = parser.serialize(&frame).unwrap();
        let (_, detected) = compression::auto_decompress(&data).unwrap();
        assert_eq!(detected, CompressionAlgorithm::Gzip);

        let parsed = parser.parse(&data).unwrap();
        assert_eq!(parsed.message_id, frame.message_id);
    }

    #[test]
    #[cfg(feature = "compression-gzip")]
    fn large_payload_uses_negotiated_compression() {
        let parser = MessageParser::new(
            SerializationFormat::Protobuf,
            CompressionAlgorithm::Gzip,
            EncryptionAlgorithm::None,
        );
        let frame = FrameBuilder::new()
            .with_metadata(
                "padding".to_string(),
                vec![b'x'; MIN_COMPRESSION_PAYLOAD_BYTES * 2],
            )
            .build();

        let data = parser.serialize(&frame).unwrap();
        let (_, detected) = compression::auto_decompress(&data).unwrap();
        assert_eq!(detected, CompressionAlgorithm::Gzip);

        let parsed = parser.parse(&data).unwrap();
        assert_eq!(parsed.message_id, frame.message_id);
    }

    #[test]
    fn test_get_encryption_from_frame() {
        use crate::protocol::FrameBuilder;
        use std::collections::HashMap;

        // 测试无加密 metadata
        let frame = FrameBuilder::new().build();
        assert_eq!(
            MessageParser::get_encryption_from_frame(&frame),
            EncryptionAlgorithm::None
        );

        // 测试有加密 metadata
        let mut metadata = HashMap::new();
        metadata.insert("encryption".to_string(), b"aes256gcm".to_vec());
        let frame = FrameBuilder::new()
            .with_metadata("encryption".to_string(), b"aes256gcm".to_vec())
            .build();
        assert_eq!(
            MessageParser::get_encryption_from_frame(&frame),
            EncryptionAlgorithm::Aes256Gcm
        );

        // 测试无效加密 metadata（应返回 Custom 算法）
        let frame = FrameBuilder::new()
            .with_metadata("encryption".to_string(), b"invalid".to_vec())
            .build();
        assert_eq!(
            MessageParser::get_encryption_from_frame(&frame),
            EncryptionAlgorithm::Custom("invalid".to_string())
        );
    }
}
