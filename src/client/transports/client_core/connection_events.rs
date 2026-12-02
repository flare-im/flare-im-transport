//! Apply transport connection events and report the typed close reason.

use std::sync::{Arc, atomic::Ordering};

use super::{ClientCore, CloseReport, closed_before_connect_ack_error};
use crate::client::link::DisconnectReason;
use crate::error::TransportError;
use crate::transport::events::ConnectionEvent;

impl ClientCore {
    /// CONNECT_ACK 无效或协商失败：立即唤醒 `wait_for_negotiation` 并上报连接错误。
    pub(super) async fn fail_negotiation(&self, reason: String) {
        tracing::warn!("[ClientCore] 协商失败: {}", reason);
        let error = TransportError::protocol_error(reason);
        if let Ok(mut stored) = self.negotiation_failure.lock() {
            *stored = Some(error.clone());
        }
        self.negotiation_notify.notify_waiters();
        self.stop_heartbeat();
        self.cancel_all_pending_responses().await;
        self.handle_connection_event(&ConnectionEvent::Error(error));
    }

    pub(super) fn negotiation_failure_error(&self) -> Option<TransportError> {
        self.negotiation_failure
            .lock()
            .ok()
            .and_then(|failure| failure.clone())
    }

    fn reset_negotiation_state(&self) {
        self.negotiation_completed.store(false, Ordering::SeqCst);
        if let Ok(mut failure) = self.negotiation_failure.lock() {
            *failure = None;
        }
    }

    /// 连接在 CONNECT_ACK 之前没了（关闭或读出错）：立即结束协商等待。
    ///
    /// 服务端登记过拒绝原因（ERROR 帧）就报那个原因；没有原因就是连接失败——
    /// 以前一律报成「令牌被拒」的鉴权失败，心跳失败、踢线后的断开也被误报成令牌问题。
    fn fail_negotiation_on_close(&self, detail: &str) {
        let error = if let Ok(mut failure) = self.negotiation_failure.lock() {
            let error = failure
                .take()
                .unwrap_or_else(|| closed_before_connect_ack_error(detail));
            *failure = Some(error.clone());
            error
        } else {
            return;
        };
        tracing::warn!("[ClientCore] 协商阶段连接断开: {}", error);
        self.negotiation_notify.notify_waiters();
    }

    /// 连接已建立、CONNECT_ACK 还没到、也不是我方主动断开。
    /// 协商失败的原因只在下一条连接建立（[`ConnectionEvent::Connected`]）时清空。
    fn closed_during_negotiation(&self) -> bool {
        matches!(
            self.state_manager.get_state(),
            crate::client::connection::state::ConnectionState::Connected
        ) && !self.is_negotiation_completed()
            && !self.disconnect_requested.load(Ordering::SeqCst)
    }

    /// 处理连接事件
    pub fn handle_connection_event(&self, event: &ConnectionEvent) {
        // 断开、错误报什么（见 `close_report`）：正在被踢时以被踢原因上报；被踢已经报过时，随后同一条
        // 连接的对端关闭、读出错只做状态清理，不再上报；我方之后主动断开（disconnect）照常上报。
        let mut report = CloseReport::AsIs;

        // 通知事件处理器
        if let Some(ref handler) = self.event_handler {
            let handler_clone = Arc::clone(handler);
            let event_clone = event.clone();
            crate::client::runtime::spawn_client_task(async move {
                let _ = handler_clone.handle_connection_event(&event_clone).await;
            });
        }

        // 更新状态
        match event {
            ConnectionEvent::Connected => {
                // 传输层在挂观察者时已经报过一次 Connected；客户端发完 CONNECT 后再报的那次
                // 不能复位协商状态，否则已经到达的 CONNECT_ACK 或拒绝原因会被抹掉。
                let already_connected = matches!(
                    self.state_manager.get_state(),
                    crate::client::connection::state::ConnectionState::Connected
                );
                self.state_manager.set_connected();
                if !already_connected {
                    self.reset_negotiation_state();
                    self.reset_link_state();
                    // 被踢进入终态后，只有应用显式建连才会有新连接
                    if let Ok(mut ended) = self.session_ended_by_server.lock() {
                        *ended = None;
                    }
                    if let Ok(mut pending) = self.pending_kick.lock() {
                        *pending = None;
                        self.kick_reported.store(false, Ordering::SeqCst);
                    }
                }
            }
            ConnectionEvent::Disconnected(reason) => {
                // 服务端在 CONNECT_ACK 之前就关掉了连接：立即唤醒等协商的一方，别让它干等 10s 超时。
                // 原因以服务端下发的 ERROR 帧为准（应用不可用、鉴权失败……）；没有原因就是连接失败。
                let closed_during_negotiation = self.closed_during_negotiation();
                report = self.close_report();
                self.state_manager.set_disconnected();
                self.negotiation_completed.store(false, Ordering::SeqCst);
                // 心跳绑在这条连接上：留着它，它会在死连接上继续发 PING，失败时再关一次连接并误报，
                // 同时占着槽位，让下一条连接协商完成后起不了自己的心跳。
                self.stop_heartbeat();
                if closed_during_negotiation {
                    self.fail_negotiation_on_close(reason);
                }
                let pending = Arc::clone(&self.pending_map);
                crate::client::runtime::spawn_client_task(async move {
                    let mut map = pending.lock().await;
                    if !map.is_empty() {
                        tracing::debug!(
                            count = map.len(),
                            "[ClientCore] connection disconnected: clearing pending response waiters"
                        );
                        map.clear();
                    }
                });
            }
            ConnectionEvent::Error(error) => {
                report = self.close_report();
                let closed_during_negotiation = self.closed_during_negotiation();
                self.state_manager.set_failed();
                self.negotiation_completed.store(false, Ordering::SeqCst);
                self.stop_heartbeat();
                if closed_during_negotiation {
                    self.fail_negotiation_on_close(&error.to_string());
                }
                let pending = Arc::clone(&self.pending_map);
                crate::client::runtime::spawn_client_task(async move {
                    let mut map = pending.lock().await;
                    if !map.is_empty() {
                        tracing::debug!(
                            count = map.len(),
                            "[ClientCore] connection error: clearing pending response waiters"
                        );
                        map.clear();
                    }
                });
            }
            ConnectionEvent::Message(_) => {
                // 消息处理在 handle_message 中完成
            }
        }

        self.record_disconnect_reason(event, &report);

        match report {
            CloseReport::AsIs => self.notify_observers(event),
            CloseReport::Kick(reason) => {
                self.notify_observers(&ConnectionEvent::Disconnected(reason));
            }
            CloseReport::AlreadyKicked => tracing::debug!(
                ?event,
                "[ClientCore] connection already reported as kicked; not reporting the close again"
            ),
        }
    }

    /// 新连接建立：清掉上一条连接留下的接入信息、拒绝、计划性关闭与断开原因。
    fn reset_link_state(&self) {
        if let Ok(mut info) = self.connect_ack.lock() {
            *info = None;
        }
        if let Ok(mut rejection) = self.rejection.lock() {
            *rejection = None;
        }
        if let Ok(mut close) = self.server_close.lock() {
            *close = None;
        }
        if let Ok(mut rejection) = self.session_rejection.lock() {
            *rejection = None;
        }
        if let Ok(mut reason) = self.disconnect_reason.lock() {
            *reason = None;
        }
    }

    /// 要上报给观察者的断开、错误：在通知之前记下类型化原因，观察者在回调里读到的就是这一次的。
    ///
    /// - 正在被踢：[`DisconnectReason::Kicked`]；
    /// - 我方主动断开：[`DisconnectReason::ClientRequested`]；
    /// - 协商完成后收到过计划性 CLOSE：[`DisconnectReason::ServerClose`]（带窗口与优先接入点）；
    /// - 读写出错：[`DisconnectReason::TransportError`]；
    /// - 其余按断开原因的文本归类（心跳判死、传输层带来的停机原因、对端关闭），见
    ///   [`DisconnectReason::from_detail`]。
    fn record_disconnect_reason(&self, event: &ConnectionEvent, report: &CloseReport) {
        let requested = self.disconnect_requested.load(Ordering::SeqCst);
        let reason = match (report, event) {
            (CloseReport::AlreadyKicked, _) => return,
            (CloseReport::Kick(reason), _) => DisconnectReason::Kicked {
                ends_session: crate::kick::ends_session(reason),
                reason: reason.clone(),
            },
            (CloseReport::AsIs, ConnectionEvent::Disconnected(_) | ConnectionEvent::Error(_))
                if requested =>
            {
                DisconnectReason::ClientRequested
            }
            (CloseReport::AsIs, ConnectionEvent::Disconnected(_) | ConnectionEvent::Error(_))
                if self
                    .session_rejection
                    .lock()
                    .ok()
                    .is_some_and(|rejection| rejection.is_some()) =>
            {
                match self
                    .session_rejection
                    .lock()
                    .ok()
                    .and_then(|rejection| rejection.clone())
                {
                    Some(rejection) => DisconnectReason::Rejected(rejection),
                    None => return,
                }
            }
            (CloseReport::AsIs, ConnectionEvent::Disconnected(detail)) => {
                match self
                    .server_close
                    .lock()
                    .ok()
                    .and_then(|close| close.clone())
                {
                    Some(close) => DisconnectReason::ServerClose(close),
                    None => DisconnectReason::from_detail(detail),
                }
            }
            (CloseReport::AsIs, ConnectionEvent::Error(error)) => {
                DisconnectReason::TransportError {
                    detail: error.to_string(),
                }
            }
            (CloseReport::AsIs, _) => return,
        };
        if let Ok(mut slot) = self.disconnect_reason.lock() {
            *slot = Some(reason);
        }
    }

    /// 读循环里到达的断开、错误是否要等已读出的帧处理完再处理：连接协商完成且仍在线、不是我方
    /// 正在断开、还有帧没处理完。典型是服务端发完 KICKED 紧接着关连接——不等的话，观察者先收到
    /// 一次对端关闭，被踢原因晚一步才到。
    ///
    /// 我方自己关连接（被踢、主动断开）时状态已经不是 `Connected` 或已置位主动断开，不等。
    pub(crate) fn should_defer_close_until_inbound_drained(&self) -> bool {
        matches!(
            self.state_manager.get_state(),
            crate::client::connection::state::ConnectionState::Connected
        ) && self.is_negotiation_completed()
            && !self.disconnect_requested.load(Ordering::SeqCst)
            && self.has_inbound_in_flight()
    }
}
