//! Heartbeat lifetime, runtime policy and nonblocking observer bridge.

use std::sync::{Arc, atomic::Ordering};

use super::ClientCore;
use crate::client::heartbeat::HeartbeatMonitor;
use crate::transport::connection::Connection;
use crate::{HeartbeatAppState, HeartbeatConfig};
use tokio::sync::{Mutex, Notify};

impl ClientCore {
    /// 启动心跳（协商完成后调用；协商前调用会被忽略）
    pub async fn start_heartbeat(&self, connection: Arc<Mutex<Box<dyn Connection>>>) {
        if let Ok(mut conn) = self.client_connection.lock() {
            *conn = Some(Arc::clone(&connection));
        }
        self.try_start_heartbeat().await;
    }

    /// 协商完成后启动心跳（幂等）
    pub(super) async fn try_start_heartbeat(&self) {
        if !self.current_heartbeat_config().enabled {
            return;
        }
        if !self.negotiation_completed.load(Ordering::SeqCst) {
            return;
        }
        let Ok(mut slot) = self.heartbeat_manager.lock() else {
            return;
        };
        if slot.is_some() {
            return;
        }
        let Some(connection) = self
            .client_connection
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
        else {
            tracing::debug!("[ClientCore] heartbeat deferred: no active connection");
            return;
        };

        let mut heartbeat =
            HeartbeatMonitor::with_shared_config(Arc::clone(&self.heartbeat_config));
        let parser_ref = Arc::clone(&self.parser);
        heartbeat.start(
            connection,
            parser_ref,
            Arc::clone(&self.heartbeat_probe_wake),
        );
        *slot = Some(Arc::new(tokio::sync::Mutex::new(heartbeat)));
        tracing::debug!("[ClientCore] heartbeat started after negotiation");
    }

    /// 停止心跳
    pub fn stop_heartbeat(&self) {
        let taken = self
            .heartbeat_manager
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        if let Some(heartbeat) = taken {
            Self::stop_heartbeat_async(heartbeat);
        }
    }

    /// 异步停止心跳（内部辅助函数）
    fn stop_heartbeat_async(heartbeat: Arc<tokio::sync::Mutex<HeartbeatMonitor>>) {
        stop_heartbeat_on(heartbeat);
    }

    /// 返回当前心跳策略快照。
    pub fn current_heartbeat_config(&self) -> HeartbeatConfig {
        self.heartbeat_config
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_else(|_| self.config.heartbeat.clone())
    }

    /// 当前实际心跳间隔。
    pub fn heartbeat_effective_interval(&self) -> std::time::Duration {
        self.current_heartbeat_config().effective_interval()
    }

    /// 最近一次心跳往返时长（心跳未启动、还没有应答过的 ping、或心跳锁正被占用时为 `None`）。
    /// 不等锁：只是采样，下一次再取即可。
    pub fn heartbeat_round_trip(&self) -> Option<std::time::Duration> {
        let heartbeat = self
            .heartbeat_manager
            .lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(Arc::clone))?;
        let guard = heartbeat.try_lock().ok()?;
        guard.last_round_trip()
    }

    /// 运行期更新心跳策略。启动前更新会影响后续启动，启动后更新会影响下一轮心跳。
    pub fn update_heartbeat_config(&self, update: impl FnOnce(&mut HeartbeatConfig)) {
        if let Ok(mut config) = self.heartbeat_config.write() {
            update(&mut config);
        }
    }

    /// 更新应用前后台状态。回到前台时额外唤醒心跳做一次即时验活：
    /// 后台期间心跳被浏览器节流甚至冻结，连接可能已被服务端回收成半开死连
    /// （readyState 仍报 OPEN、onclose 从未触发）；不主动戳一下就会一直停在
    /// 「自认为在线、实则发送必失败」的状态，直到用户手动刷新。
    pub fn set_heartbeat_app_state(&self, state: HeartbeatAppState) {
        self.update_heartbeat_config(|config| {
            config.app_state = state;
        });
        if state == HeartbeatAppState::Foreground {
            self.heartbeat_probe_wake.notify_one();
        }
    }

    /// 不改前后台状态，只对当前连接做一次即时验活：立即发一枚 ping，验活窗口内收不到 PONG
    /// 就按心跳超时断开，交给上层的断开 → 重连路径。
    ///
    /// 给「连接看起来还在、但有理由怀疑它已经死了」的时刻用：网络切换（旧 IP 上的连接多半已被
    /// 中间设备丢弃，本端却收不到任何关闭信号）、消息发出后迟迟等不到回执。心跳尚未启动时
    /// 唤醒会留到心跳启动后立即验活一次，无害。
    pub fn probe_heartbeat(&self) {
        self.heartbeat_probe_wake.notify_one();
    }

    /// 验活唤醒句柄，供包装层在不拿客户端锁的情况下请求验活（等价于 [`Self::probe_heartbeat`]）。
    pub(crate) fn heartbeat_probe_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.heartbeat_probe_wake)
    }

    /// 更新 NAT 空闲超时探测结果。
    pub fn set_heartbeat_nat_timeout(&self, timeout: Option<std::time::Duration>) {
        self.update_heartbeat_config(|config| {
            config.nat_timeout = timeout;
        });
    }

    /// 记录收到 PONG（心跳响应）
    ///
    /// 由消息观察者调用，用于更新心跳状态
    ///
    /// 注意：由于观察者是同步的，我们需要异步获取锁
    pub fn record_pong(&self) {
        let heartbeat = match self.heartbeat_manager.lock() {
            Ok(guard) => guard.as_ref().map(Arc::clone),
            Err(_) => None,
        };
        let Some(heartbeat) = heartbeat else {
            return;
        };
        record_pong_on(heartbeat);
    }

    /// 记录收到一帧（任何帧）：验活窗口里收到它也算连接活着。不阻塞，同 [`Self::record_pong`]。
    pub fn record_inbound(&self) {
        let heartbeat = match self.heartbeat_manager.lock() {
            Ok(guard) => guard.as_ref().map(Arc::clone),
            Err(_) => None,
        };
        let Some(heartbeat) = heartbeat else {
            return;
        };
        if let Ok(hb_guard) = heartbeat.try_lock() {
            hb_guard.record_inbound();
            return;
        }
        crate::client::runtime::spawn_client_task(async move {
            heartbeat.lock().await.record_inbound();
        });
    }
}

/// 拿到心跳管理器并记一次 PONG，**不阻塞、不 panic**。
///
/// 这里曾经用 `run_client_async`（`block_in_place` + `block_on`）去取那把 async 锁，
/// 两个代价：
/// ① current-thread runtime 上 `block_in_place` 直接 panic，而 PONG 是每个心跳周期
///    都要走的路径 —— 任务被打死后心跳记账不再更新，连接会被自己判成超时；
/// ② 多线程 runtime 上不 panic，但每收一个 PONG 就要把本 worker 的任务队列交接给
///    另一个线程，只为了写一个时间戳。
///
/// 而 `HeartbeatMonitor::record_pong` 只要 `&self`，内部已经是 `std::sync::Mutex`
/// 自带互斥 —— 那把外层 async 锁只是取引用的手段。所以常态走 `try_lock` 内联完成，
/// 只有真撞上锁时才丢给后台任务（顺序无所谓：记的是"最近一次 PONG 的时刻"）。
fn record_pong_on(heartbeat: Arc<tokio::sync::Mutex<HeartbeatMonitor>>) {
    if let Ok(hb_guard) = heartbeat.try_lock() {
        hb_guard.record_pong();
        return;
    }
    crate::client::runtime::spawn_client_task(async move {
        let hb_guard = heartbeat.lock().await;
        hb_guard.record_pong();
    });
}

/// 停止心跳，同上：常态同步完成，撞锁才异步。
///
/// 停止只是把 stop_tx 发一次信号，重复/延后执行都是幂等的。
fn stop_heartbeat_on(heartbeat: Arc<tokio::sync::Mutex<HeartbeatMonitor>>) {
    if let Ok(mut hb_guard) = heartbeat.try_lock() {
        hb_guard.stop();
        return;
    }
    crate::client::runtime::spawn_client_task(async move {
        let mut hb_guard = heartbeat.lock().await;
        hb_guard.stop();
    });
}

#[cfg(test)]
#[path = "heartbeat_bridge_tests.rs"]
mod heartbeat_bridge_tests;
