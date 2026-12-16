//! Decode inbound frames and dispatch negotiated commands and payloads.

use std::sync::atomic::Ordering;

use super::ClientCore;
use crate::link::{ConnectAckMetadata, ServerClose, ServerRejection};
use crate::protocol::Frame;
use crate::protocol::flare::core::commands::command::Type;
use crate::protocol::flare::core::commands::notification_command::Type as NotificationCommandType;
use crate::protocol::flare::core::commands::payload_command::Type as PayloadCommandType;
use crate::protocol::flare::core::commands::system_command::Type as SystemCommandType;
use crate::transport::events::ConnectionEvent;

/// 协商后收到解不开的帧时关闭连接的原因。
pub(crate) const NEGOTIATED_FRAME_REJECTED_REASON: &str =
    "PROTOCOL_ERROR: frame does not match the negotiated encoding";

impl ClientCore {
    /// 处理接收到的消息
    ///
    /// 如果启用了路由，使用路由处理；否则直接通知观察者
    pub async fn handle_message(&self, data: Vec<u8>) {
        let negotiated = self.negotiation_completed.load(Ordering::SeqCst);
        self.handle_received_message(data, negotiated).await;
    }

    /// 处理一帧入站数据；`negotiated_at_receipt` 是这帧被读出那一刻的协商状态。
    ///
    /// 入站帧在独立任务里处理，而连接关闭事件在读循环里同步处理：服务端先发 KICKED 再关流时，
    /// EOF 往往先把协商标志复位，KICKED 随后才被解析。若按处理时的标志选解析器，它会被当成
    /// 协商前的 JSON 解析失败而整帧丢掉。解析器按读出时的状态选。
    pub async fn handle_received_message(&self, data: Vec<u8>, negotiated_at_receipt: bool) {
        // 解析消息
        let frame = if !negotiated_at_receipt {
            // 协商未完成：使用 PRE_NEGOTIATION_PARSER（这个阶段只会收到 CONNECT_ACK 或拒绝 CONNECT 的 ERROR）
            use crate::message::parser::PRE_NEGOTIATION_PARSER;
            match PRE_NEGOTIATION_PARSER.parse(&data) {
                Ok(frame) => frame,
                // 紧跟在 CONNECT_ACK 之后读出的帧：读出时协商尚未落地，此刻已经落地，按协商结果再解析一次
                Err(_) if self.is_negotiation_completed() => {
                    match self.parse_negotiated(&data).await {
                        Some(frame) => frame,
                        None => return,
                    }
                }
                Err(e) => {
                    #[cfg(target_arch = "wasm32")]
                    web_sys::console::warn_1(
                        &format!("[flare-core] parse failed pre-negotiation: {e}").into(),
                    );
                    tracing::warn!("Failed to parse message (pre-negotiation): {}", e);
                    return;
                }
            }
        } else {
            // 协商已完成：严格按协商后的 parser 解析
            match self.parse_negotiated(&data).await {
                Some(frame) => frame,
                None => return,
            }
        };
        self.record_inbound();
        let is_pending_response = {
            tracing::trace!(
                "[ClientCore] 尝试匹配等待的响应: message_id={}",
                frame.message_id
            );

            if let Some(cmd) = &frame.command
                && let Some(Type::Payload(msg_cmd)) = &cmd.r#type
                && msg_cmd.message_id != frame.message_id
            {
                tracing::warn!(
                    "[ClientCore] PayloadCommand.message_id 和 Frame.message_id 不一致: cmd_id={}, frame_id={}",
                    msg_cmd.message_id,
                    frame.message_id
                );
            }

            // 列出所有等待的 message_id（用于调试）
            let pending_ids: Vec<String> = {
                let pending = self.pending_map.lock().await;
                pending.keys().cloned().collect()
            };
            if !pending_ids.is_empty() {
                tracing::debug!(
                    "[ClientCore] handle_message: 当前等待的响应 message_id 列表: {:?}",
                    pending_ids
                );
            }

            let mut pending = self.pending_map.lock().await;
            if let Some(sender) = pending.remove(&frame.message_id) {
                tracing::debug!(
                    "[ClientCore] 匹配到等待的响应: message_id={}",
                    frame.message_id
                );
                if sender.send(frame.clone()).is_err() {
                    tracing::warn!(
                        "[ClientCore] 发送响应到等待通道失败: message_id={} (接收者可能已关闭)",
                        frame.message_id
                    );
                    false // 发送失败，继续处理
                } else {
                    tracing::debug!(
                        "[ClientCore] 响应已发送到等待通道: message_id={}",
                        frame.message_id
                    );
                    true // 发送成功，这是等待的响应，不需要继续处理
                }
            } else {
                tracing::debug!(
                    "[ClientCore] 未找到等待的响应: message_id={}",
                    frame.message_id
                );
                false // 不是等待的响应，继续处理
            }
        };

        // 如果是等待的响应且已成功发送，直接返回，避免被 MessageListener 重复处理
        // 注意：系统命令（如 CONNECT_ACK）仍然需要被处理，因为它们可能不在 pending_map 中
        if is_pending_response {
            // 仍然需要通知 observers，以便 MessagePipeline 可以处理响应
            // 但不继续处理业务命令，避免被 MessageListener 重复处理
            self.notify_observers(&ConnectionEvent::Message(data));
            return;
        }

        // 处理系统命令（CONNECT_ACK, PONG, KICKED）
        let is_system_command = self
            .handle_system_commands(&frame, negotiated_at_receipt)
            .await;

        // 关键修复：即使处理了系统命令，也要通知 observers
        // 这样 MessagePipeline 和 MessageListener 也能收到 CONNECT_ACK 等系统命令
        // 通知所有观察者（包括系统命令，让 MessageListener 也能处理）
        self.notify_observers(&ConnectionEvent::Message(data));

        // 如果是系统命令，处理完并通知 observers 后直接返回
        if is_system_command {
            return;
        }

        // 处理业务命令（Message, Notification）
        self.handle_business_commands(&frame).await;

        // 处理消息路由
        self.handle_message_routing(&frame).await;
    }

    /// 按协商结果严格解析一帧。解不开（不是协商的加密、压缩或格式）说明链路上有人注入帧，
    /// 或两端协商不一致：丢掉这帧并关闭连接，由上层按断线重连。
    async fn parse_negotiated(&self, data: &[u8]) -> Option<Frame> {
        let parsed = self.parser.lock().await.parse(data);
        let error = match parsed {
            Ok(frame) => return Some(frame),
            Err(error) => error,
        };
        #[cfg(target_arch = "wasm32")]
        web_sys::console::warn_1(&format!("[flare-core] parse failed negotiated: {error}").into());
        tracing::warn!(
            "Failed to parse message (negotiated), closing the connection: {}",
            error
        );
        if let Some(connection) = self.take_client_connection()
            && let Err(e) = connection
                .lock()
                .await
                .close_with_reason(NEGOTIATED_FRAME_REJECTED_REASON)
                .await
        {
            tracing::debug!("[ClientCore] closing after a rejected frame failed: {}", e);
        }
        None
    }

    /// 处理系统命令（CONNECT_ACK, PONG, KICKED）
    ///
    /// # 返回
    /// `true` 表示已处理，不需要继续处理；`false` 表示不是系统命令或需要继续处理
    async fn handle_system_commands(&self, frame: &Frame, negotiated_at_receipt: bool) -> bool {
        let Some(cmd) = &frame.command else {
            return false;
        };

        let Some(Type::System(sys_cmd)) = &cmd.r#type else {
            return false;
        };

        let cmd_type = match SystemCommandType::try_from(sys_cmd.r#type) {
            Ok(t) => t,
            Err(_) => return false,
        };

        match cmd_type {
            SystemCommandType::ConnectAck => {
                self.handle_connect_ack_command(frame).await;
                true
            }
            SystemCommandType::Pong => {
                self.handle_pong_command(frame).await;
                true
            }
            SystemCommandType::Kicked => {
                self.handle_kicked_command(frame, sys_cmd, negotiated_at_receipt)
                    .await;
                true
            }
            // CONNECT_ACK 之前的 ERROR 是服务端拒绝 CONNECT 的原因（读循环里通常已同步登记过，这里幂等）
            SystemCommandType::Error if !negotiated_at_receipt => {
                self.record_connect_rejection(sys_cmd);
                true
            }
            // 协商完成后的 ERROR：终止类拒绝（升级门槛等）登记并关连接；其余照旧交给后续处理
            SystemCommandType::Error if negotiated_at_receipt => {
                self.handle_session_error_command(sys_cmd).await;
                false
            }
            SystemCommandType::Close => {
                self.handle_close_command(frame, sys_cmd, negotiated_at_receipt)
                    .await;
                true
            }
            SystemCommandType::DeviceStateAck => {
                self.handle_device_state_ack_command(frame).await;
                true
            }
            SystemCommandType::Ping if negotiated_at_receipt => {
                self.handle_ping_command().await;
                true
            }
            _ => false,
        }
    }

    /// 处理服务端发来的 PING：回一枚 PONG。
    ///
    /// 服务端的下行帧迟迟等不到送达确认时，会怀疑这条连接已经没人读，于是主动探活：限时内收不到
    /// PONG 就关连接，把新消息的提示转交推送通道。进程被系统挂起或冻结时这里不会执行，
    /// 而内核仍在应答 TCP，这正是服务端要靠应用层探活才能发现的情况。
    async fn handle_ping_command(&self) {
        use crate::protocol::{Reliability, frame_with_system_command, pong};

        let frame = frame_with_system_command(pong(), Reliability::AtLeastOnce);
        let data = {
            let parser = self.parser.lock().await;
            match parser.serialize(&frame) {
                Ok(data) => data,
                Err(e) => {
                    tracing::debug!("[ClientCore] 序列化 PONG 失败: {}", e);
                    return;
                }
            }
        };
        let connection = match self.client_connection.lock() {
            Ok(guard) => guard.clone(),
            Err(_) => return,
        };
        let Some(connection) = connection else {
            return;
        };
        let mut conn = connection.lock().await;
        if let Err(e) = conn.send(&data).await {
            tracing::debug!("[ClientCore] 回复 PONG 失败: {}", e);
        }
    }

    /// 处理 DEVICE_STATE_ACK 命令：载荷由上层定义，这里只转交事件处理器。
    ///
    /// 观察者在此之前已经收到原始帧（见 `notify_observers`），两条路径任选其一消费即可。
    async fn handle_device_state_ack_command(&self, frame: &Frame) {
        if let Some(ref handler) = self.event_handler {
            let _ = handler
                .handle_system_command(SystemCommandType::DeviceStateAck, frame)
                .await;
        }
    }

    /// 协商完成后收到的 ERROR：只有终止类拒绝（[`ServerRejection::is_terminal`]，如服务端抬高版本门槛后
    /// 对在线连接下发的 `UPGRADE_REQUIRED`）才登记并关连接，随后的断开以 [`DisconnectReason::Rejected`]
    /// 上报，引擎据此与协商前的拒绝一样终止并提示升级。非终止类 ERROR 不处理，行为不变。
    pub(super) async fn handle_session_error_command(
        &self,
        sys_cmd: &crate::protocol::SystemCommand,
    ) {
        let rejection = ServerRejection::from_command(sys_cmd);
        if !rejection.is_terminal() {
            return;
        }
        let detail = format!("{}: server rejected the session", rejection.reason);
        match self.session_rejection.lock() {
            Ok(mut stored) => {
                if stored.is_some() {
                    return;
                }
                tracing::warn!("[ClientCore] session rejected by server: {}", detail);
                *stored = Some(rejection);
            }
            Err(_) => return,
        }
        let Some(connection) = self.take_client_connection() else {
            tracing::debug!("[ClientCore] terminal ERROR received without an active connection");
            return;
        };
        let mut conn = connection.lock().await;
        if let Err(e) = conn.close_with_reason(&detail).await {
            tracing::debug!("[ClientCore] closing after terminal ERROR failed: {}", e);
        }
    }

    /// 登记服务端拒绝 CONNECT 的原因（ERROR 系统帧），并唤醒等待协商的一方。
    ///
    /// 必须早于随后的关连接事件生效：[`ClientMessageObserver`](super::lifecycle::ClientMessageObserver)
    /// 在读循环里同步调用它，关连接事件据此报出类型化原因，而不是泛泛的「连接被关」。
    pub(crate) fn record_connect_rejection(&self, sys_cmd: &crate::protocol::SystemCommand) {
        let rejection = ServerRejection::from_command(sys_cmd);
        let error = rejection.to_error();
        if let Ok(mut failure) = self.negotiation_failure.lock() {
            if failure.is_some() {
                return;
            }
            tracing::warn!("[ClientCore] CONNECT rejected by server: {}", error);
            if let Ok(mut stored) = self.rejection.lock() {
                *stored = Some(rejection);
            }
            *failure = Some(error);
        }
        self.negotiation_notify.notify_waiters();
    }

    /// 处理 CONNECT_ACK 命令
    async fn handle_connect_ack_command(&self, frame: &Frame) {
        // 通知事件处理器
        if let Some(ref handler) = self.event_handler {
            let _ = handler
                .handle_system_command(SystemCommandType::ConnectAck, frame)
                .await;
        }

        // 处理 CONNECT_ACK
        match self.handle_connect_ack(frame) {
            Ok((format, compression, encryption)) => {
                if let Some(Type::System(sys_cmd)) =
                    frame.command.as_ref().and_then(|cmd| cmd.r#type.as_ref())
                    && let Ok(mut info) = self.connect_ack.lock()
                {
                    *info = Some(ConnectAckMetadata::from_metadata(&sys_cmd.metadata));
                }
                // 先挂上上层观察者，再标记协商完成（唤醒竞速）：竞速返回时上层已经在了，
                // 这帧 CONNECT_ACK 与紧随其后的帧都能到上层。
                self.adopt_link_binding();
                tracing::info!(
                    "[ClientCore] 收到 CONNECT_ACK: 服务端确定的序列化方式={:?}, 压缩方式={:?}, 加密方式={:?}",
                    format,
                    compression,
                    encryption
                );

                // 更新 parser 为协商后的格式（如果不是强制模式）
                if !self.config.is_force_format() {
                    self.update_parser(format, compression.clone(), encryption.clone())
                        .await;
                    tracing::info!(
                        "[ClientCore] 解析器已更新为协商后的格式: {:?}, 压缩: {:?}, 加密: {:?}",
                        format,
                        compression,
                        encryption
                    );
                } else {
                    tracing::info!(
                        "[ClientCore] 强制模式：继续使用客户端强制指定的格式: {:?}, 压缩: {:?}",
                        self.config.get_serialization_format(),
                        self.config.get_compression()
                    );
                    self.negotiation_completed.store(true, Ordering::SeqCst);
                    self.negotiation_notify.notify_waiters();
                }

                // 发送 NEGOTIATION_READY 命令，通知服务端客户端已准备好按协商方式通信
                // 注意：这里使用协商后的 parser（如果已更新）或 JSON parser（如果还在协商前）
                // 但 NEGOTIATION_READY 应该在协商完成后发送，所以应该使用协商后的 parser
                if let Err(e) = self.send_negotiation_ready().await {
                    tracing::warn!("[ClientCore] 发送 NEGOTIATION_READY 失败: {}", e);
                }

                self.try_start_heartbeat().await;
            }
            Err(e) => {
                self.fail_negotiation(e.to_string()).await;
            }
        }
    }

    /// 处理 PONG 命令
    async fn handle_pong_command(&self, frame: &Frame) {
        // 通知事件处理器
        if let Some(ref handler) = self.event_handler {
            let _ = handler
                .handle_system_command(SystemCommandType::Pong, frame)
                .await;
        }

        // 记录 PONG，更新心跳
        self.record_pong();
    }

    /// 处理 KICKED 命令。
    ///
    /// 断开原因是 KICKED 的类型化原因（[`crate::kick::kick_reason`]，如 `DEVICE_CONFLICT`），
    /// 观察者恰好收到一次：
    ///
    /// - 连接还开着：以被踢原因关闭连接，关连接带出的断开事件就是那一次上报，不再是泛泛的
    ///   `Closed by client`（上层把那句当成主动断开，既不报被踢也不重连）；
    /// - 连接已被对端关掉（服务端发完 KICKED 紧接着关连接）：关连接事件在读循环里同步到达，读循环
    ///   等已读出的帧处理完再处理它（见 `ClientMessageObserver`），这里补报被踢，随后的对端关闭不再
    ///   上报；等过了 [`INBOUND_DRAIN_BOUND`] 才处理到这里时，观察者先收到对端关闭，再收到被踢。
    ///
    /// 只看这帧读出那一刻的协商状态（`negotiated_at_receipt`）：关连接事件会先把协商标志复位，
    /// 按处理时的标志判断，被踢就永远报不出去。协商未完成（协议竞速落选的连接）或我方已请求断开
    /// （切账号、登出）时收到的 KICKED 不通知。原因结束会话（设备冲突、应用不可用）时进入终态，
    /// 见 [`Self::session_ended_by_server`]。
    async fn handle_kicked_command(
        &self,
        frame: &Frame,
        sys_cmd: &crate::protocol::SystemCommand,
        negotiated_at_receipt: bool,
    ) {
        let kick_reason = crate::kick::kick_reason(sys_cmd);
        tracing::warn!(reason = %kick_reason, "[ClientCore] kicked by the server");

        // 通知事件处理器
        if let Some(ref handler) = self.event_handler
            && let Err(e) = handler
                .handle_system_command(SystemCommandType::Kicked, frame)
                .await
        {
            tracing::warn!("[ClientCore] 事件处理器处理 KICKED 失败: {}", e);
        }

        let should_notify =
            negotiated_at_receipt && !self.disconnect_requested.load(Ordering::SeqCst);
        if should_notify {
            if crate::kick::ends_session(&kick_reason) {
                self.end_session_by_server(&kick_reason);
            }
            self.set_pending_kick(&kick_reason);
        }

        // 更新连接状态为断开（被踢）
        self.state_manager.set_disconnected();

        // 主动断开连接：要通知时以被踢原因关闭
        self.disconnect_on_kicked(should_notify.then_some(kick_reason.as_str()))
            .await;

        // 被踢后立刻取消按 message_id 等待的 RPC，避免 send_frame_and_wait 空等至超时
        self.cancel_all_pending_responses().await;

        if !should_notify {
            tracing::debug!(
                "[ClientCore] 收到 KICKED 但不向观察者通知（协商未完成或我方已请求断开）"
            );
            return;
        }
        // 关连接没有带出断开事件（对端已先关掉了连接）：补报被踢
        if let Some(reason) = self.take_unreported_kick() {
            tracing::debug!(
                reason = %reason,
                "[ClientCore] the peer closed the connection before the KICKED was handled; reporting the kick"
            );
            self.notify_observers(&ConnectionEvent::Disconnected(reason));
        }
        tracing::info!("[ClientCore] 连接已断开（被踢）: {}", kick_reason);
    }

    /// 处理服务端下发的 CLOSE：服务端要关闭这条连接（排空 `DRAIN`、停机 `SERVER_SHUTDOWN`、
    /// 再均衡 `REBALANCE`）。
    ///
    /// 协商完成后收到：记下类型化的关闭（原因、重连窗口、优先接入点），以类型化原因自行断开；观察者
    /// 收到的断开原因形如 `SERVER_SHUTDOWN: server closed the connection`，上层从
    /// [`DisconnectReason::ServerClose`] 读到窗口，在窗口内随机时刻重连；不必等服务端在宽限期满后
    /// 强行关闭。协商完成前收到：按服务端拒绝 CONNECT 登记原因（metadata `code` 为
    /// `SERVICE_UNAVAILABLE`，可重试）。
    pub(super) async fn handle_close_command(
        &self,
        frame: &Frame,
        sys_cmd: &crate::protocol::SystemCommand,
        negotiated_at_receipt: bool,
    ) {
        if let Some(ref handler) = self.event_handler
            && let Err(e) = handler
                .handle_system_command(SystemCommandType::Close, frame)
                .await
        {
            tracing::warn!("[ClientCore] 事件处理器处理 CLOSE 失败: {}", e);
        }

        if !negotiated_at_receipt {
            self.record_connect_rejection(sys_cmd);
            return;
        }
        if let Some(close) = ServerClose::from_command(sys_cmd)
            && let Ok(mut stored) = self.server_close.lock()
        {
            *stored = Some(close);
        }

        let reason = Self::close_reason(sys_cmd);
        tracing::info!(reason = %reason, "[ClientCore] server is closing the connection");
        let Some(connection) = self.take_client_connection() else {
            tracing::debug!("[ClientCore] CLOSE received without an active connection");
            return;
        };
        let detail = format!("{reason}: server closed the connection");
        let mut conn = connection.lock().await;
        if let Err(e) = conn.close_with_reason(&detail).await {
            tracing::debug!("[ClientCore] closing after server CLOSE failed: {}", e);
        }
    }

    /// CLOSE 的原因：`message`，没有就用 metadata `reason`，都没有为 `CLOSE`。
    fn close_reason(sys_cmd: &crate::protocol::SystemCommand) -> String {
        let message = sys_cmd.message.trim();
        if !message.is_empty() {
            return message.to_string();
        }
        sys_cmd
            .metadata
            .get("reason")
            .and_then(|reason| std::str::from_utf8(reason).ok())
            .map(str::trim)
            .filter(|reason| !reason.is_empty())
            .unwrap_or("CLOSE")
            .to_string()
    }

    /// 断开连接（被踢时调用）。`reason` 为 `Some` 时以它关闭，观察者收到的断开原因就是它。
    async fn disconnect_on_kicked(&self, reason: Option<&str>) {
        // 尝试从 client_connection 断开
        let client_conn_opt = self.take_client_connection();

        if let Some(client_conn) = client_conn_opt {
            let mut conn = client_conn.lock().await;
            let closed = match reason {
                Some(reason) => conn.close_with_reason(reason).await,
                None => conn.close().await,
            };
            if let Err(e) = closed {
                tracing::error!("[ClientCore] 断开连接失败: {}", e);
            } else {
                tracing::info!("[ClientCore] 已主动断开连接（被踢）");
            }
        } else {
            // 如果 client_connection 未设置，记录警告但不阻塞
            // 连接会在底层传输层自动关闭
            tracing::warn!("[ClientCore] 客户端连接未设置，等待底层传输层关闭连接");
        }
    }

    /// 处理业务命令（Message, Notification）
    async fn handle_business_commands(&self, frame: &Frame) {
        let Some(ref handler) = self.event_handler else {
            return;
        };

        let Some(cmd) = &frame.command else {
            return;
        };

        match &cmd.r#type {
            Some(Type::Payload(msg_cmd)) => {
                if let Ok(cmd_type) = PayloadCommandType::try_from(msg_cmd.r#type) {
                    let _ = handler.handle_message_command(cmd_type, frame).await;
                }
            }
            Some(Type::Notification(notif_cmd)) => {
                if let Ok(cmd_type) = NotificationCommandType::try_from(notif_cmd.r#type) {
                    let _ = handler.handle_notification_command(cmd_type, frame).await;
                }
            }
            _ => {}
        }
    }

    /// 处理消息路由
    async fn handle_message_routing(&self, frame: &Frame) {
        let Some(ref router) = self.message_router else {
            return;
        };

        match router.route(frame).await {
            Ok(replies) => {
                // 发送回复（如果需要）
                // 注意：这里需要连接实例来发送，但 ClientCore 不持有连接
                // 回复应该通过客户端发送，这里只是路由处理
                tracing::debug!("Router generated {} replies", replies.len());
            }
            Err(e) => {
                tracing::warn!("Router error: {}", e);
            }
        }
    }
}
