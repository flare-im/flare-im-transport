//! 跨平台时间工具
//!
//! | API | Native | WASM |
//! |-----|--------|------|
//! | `MonotonicInstant` | `std::time::Instant` | `web_time::Instant` |
//! | `wall_clock_ms` | `SystemTime` | `js_sys::Date::now()` |

use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

#[cfg(not(target_arch = "wasm32"))]
pub use std::time::Instant as MonotonicInstant;
#[cfg(target_arch = "wasm32")]
pub use web_time::Instant as MonotonicInstant;

#[cfg(not(target_arch = "wasm32"))]
use std::time::{SystemTime, UNIX_EPOCH};

/// 单调时钟起点（心跳、超时、RTT 等应使用此 API，而非墙钟）
pub fn monotonic_now() -> MonotonicInstant {
    MonotonicInstant::now()
}

/// 墙钟毫秒时间戳（Unix epoch）
#[cfg(not(target_arch = "wasm32"))]
pub fn wall_clock_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(target_arch = "wasm32")]
pub fn wall_clock_ms() -> u64 {
    js_sys::Date::now() as u64
}

/// 墙钟秒时间戳（Unix epoch）
pub fn wall_clock_secs() -> u64 {
    wall_clock_ms() / 1000
}

pub(crate) fn error_timestamp_ms() -> i64 {
    i64::try_from(wall_clock_ms()).unwrap_or(i64::MAX)
}

/// 自 `start` 起经过的毫秒数
pub fn elapsed_ms(start: MonotonicInstant) -> u64 {
    start.elapsed().as_millis() as u64
}

/// 自 `start` 起是否已超过 `timeout`
pub fn is_elapsed(start: MonotonicInstant, timeout: Duration) -> bool {
    start.elapsed() >= timeout
}

/// 当前 UTC 时间（RFC3339，用于日志/调试）
pub fn format_now_rfc3339() -> String {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(wall_clock_ms()) * 1_000_000)
        .ok()
        .and_then(|time| time.format(&Rfc3339).ok())
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".into())
}

/// 生成唯一 ID（基于时间戳和随机数）
pub fn generate_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let timestamp = wall_clock_ms();
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}-{:016x}", timestamp, counter)
}
