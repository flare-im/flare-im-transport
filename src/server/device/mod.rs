//! 服务端设备管理模块
//!
//! 提供设备冲突检测、设备在线管理等功能

pub mod manager;
pub mod strategy;

pub use manager::{DEFAULT_TENANT_ID, DeviceOwner, DeviceSessions};
pub use strategy::{DeviceConflictStrategy, DeviceConflictStrategyBuilder};

// shortcut: old names kept while dependents move over; removed in 3.0.0.
pub use manager::DeviceSessions as DeviceManager;
