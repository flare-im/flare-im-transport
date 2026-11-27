//! 加密模块
//!
//! 提供可扩展的加密接口，支持用户自定义加密算法实现

pub mod algorithms;
pub mod registry;
pub mod traits;

pub use algorithms::{Aes256GcmEncryptor, EncryptionAlgorithm, NoEncryptor};
pub use registry::{
    EncryptionRegistry, EncryptionUtil, find, is_registered, list_registered, register_custom,
};
pub use traits::Encryptor;
