//! 客户端核心功能
//!
//! 提供统一的连接状态管理、心跳管理、消息路由等功能，简化客户端实现

use crate::client::config::ClientConfig;
use crate::client::connection::ConnectionStateTracker;
use crate::client::heartbeat::HeartbeatMonitor;
use crate::client::link::{DisconnectReason, DisconnectReasonCell};
use crate::client::router::MessageRouter;
use crate::error::{Result, TransportError};
use crate::link::{ConnectAckMetadata, ServerClose, ServerRejection};
use crate::protocol::Frame;
use crate::transport::connection::Connection;
use crate::transport::events::{
    ArcObserver, ConnectionEvent, deliver_to_observers, observer_snapshot,
};
use crate::{HeartbeatConfig, MessageParser};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex as StdMutex, RwLock as StdRwLock,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Mutex, Notify, oneshot};

#[path = "client_core_connect.rs"]
mod client_core_connect;

mod connection_events;
mod heartbeat;
mod inbound;

const NEGOTIATION_TIMEOUT_HINT: &str =
    "Ensure `flare_chat_server` is running, not `simple_server`.";

/// 协商完成后连接断开、而读出的帧还没处理完时，断开事件最多等它们这么久再上报
/// （见 [`ClientCore::wait_inbound_drained`]）。
pub(crate) const INBOUND_DRAIN_BOUND: std::time::Duration = std::time::Duration::from_secs(1);

/// WASM 入站队列上限：防止浏览器回调洪泛占满内存；丢弃最旧帧并记录日志。
#[cfg(target_arch = "wasm32")]
const MAX_WASM_INBOUND_QUEUE: usize = 512;

pub use crate::kick::TENANT_UNAVAILABLE_REASON;

/// 把服务端拒绝 CONNECT 时下发的 ERROR 帧（`message` 为类型化原因，`metadata.code` 为错误码）
/// 映射成客户端错误，归类规则见 [`ServerRejection::classify`]。
///
/// 错误文本以类型化原因开头，上层可以据此分辨。
pub fn connect_rejection_error(reason: &str, code: Option<&str>) -> TransportError {
    ServerRejection::classify(reason, code).to_error()
}

/// 连接在 CONNECT_ACK 之前被关掉、服务端又没给原因时的错误：这是连接失败，不能猜成令牌被拒。
fn closed_before_connect_ack_error(detail: &str) -> TransportError {
    TransportError::connection_failed(format!(
        "server closed the connection before CONNECT_ACK without a reason ({detail})"
    ))
}

fn negotiation_timeout_error(timeout: std::time::Duration) -> TransportError {
    TransportError::connection_timeout(format!(
        "Negotiation timeout after {:?} (CONNECT_ACK not received). {}",
        timeout, NEGOTIATION_TIMEOUT_HINT
    ))
}

#[cfg(not(target_arch = "wasm32"))]
async fn wait_for_negotiation_notify(
    flag: Arc<AtomicBool>,
    failure: Arc<StdMutex<Option<TransportError>>>,
    notify: Arc<Notify>,
    timeout: std::time::Duration,
) -> Result<()> {
    let wait = async move {
        loop {
            // 先登记唤醒再检查，避免检查与等待之间的通知丢失。
            let notified = notify.notified();
            if flag.load(Ordering::SeqCst) {
                return Ok(());
            }
            if let Ok(failure) = failure.lock()
                && let Some(error) = failure.as_ref()
            {
                return Err(error.clone());
            }
            notified.await;
        }
    };

    match crate::platform::timeout(timeout, wait).await {
        Ok(result) => result,
        Err(_) => Err(negotiation_timeout_error(timeout)),
    }
}

/// 客户端核心功能
///
/// 统一管理连接状态、心跳、消息路由，简化客户端实现
pub struct ClientCore {
    /// 连接状态管理器
    pub state_manager: Arc<ConnectionStateTracker>,
    /// 消息解析器（使用 Arc<Mutex<>> 以支持协商后更新）
    pub parser: Arc<tokio::sync::Mutex<MessageParser>>,
    /// 心跳管理器（共享，clone 与 observer 路径均可启动/停止）
    heartbeat_manager: Arc<StdMutex<Option<Arc<tokio::sync::Mutex<HeartbeatMonitor>>>>>,
    /// 运行期心跳策略，供前后台/NAT 探测动态更新。
    heartbeat_config: Arc<StdRwLock<HeartbeatConfig>>,
    /// 前台/网络恢复时唤醒心跳循环做一次即时验活（不等一个完整周期），
    /// 用于戳穿半开死连（onclose 从未触发的场景）并触发重连自愈。
    heartbeat_probe_wake: Arc<Notify>,
    /// 消息路由器（可选，通过配置开启）
    message_router: Option<MessageRouter>,
    /// 观察者列表
    pub observers: Arc<StdMutex<Vec<ArcObserver>>>,
    /// 客户端配置
    pub config: ClientConfig,
    /// 事件处理器（可选，用于自定义业务逻辑）
    event_handler: Option<Arc<dyn crate::client::events::handler::ClientEventHandler>>,
    /// 客户端连接（用于断开连接）
    /// 使用 Arc 包装，以便在 clone 时共享同一个连接引用
    #[allow(clippy::type_complexity)]
    client_connection: Arc<std::sync::Mutex<Option<Arc<Mutex<Box<dyn Connection>>>>>>,
    /// 等待响应的请求池（按 message_id 匹配）
    pub(crate) pending_map: Arc<tokio::sync::Mutex<HashMap<String, oneshot::Sender<Frame>>>>,
    /// 协商完成标志
    /// 当收到 CONNECT_ACK 并更新 parser 后，设置为 true
    pub(crate) negotiation_completed: Arc<AtomicBool>,
    /// 用于等待 CONNECT_ACK 完成
    pub(crate) negotiation_notify: Arc<Notify>,
    /// CONNECT_ACK 之前的失败（服务端拒绝、连接被关、CONNECT_ACK 无效）；
    /// `wait_for_negotiation` 立即返回它
    negotiation_failure: Arc<StdMutex<Option<TransportError>>>,
    /// 我方已请求断开（disconnect_internal 中置位）：若随后读循环仍收到 KICK，不向观察者通知「被踢」，避免重复登录/协议竞速时误报
    disconnect_requested: Arc<AtomicBool>,
    /// CONNECT_ACK 带回的接入信息；新连接建立时清除。
    connect_ack: Arc<StdMutex<Option<ConnectAckMetadata>>>,
    /// 服务端拒绝 CONNECT 的类型化原因（带过载等待、最低构建号等字段）；新连接建立时清除。
    rejection: Arc<StdMutex<Option<ServerRejection>>>,
    /// 协商完成后收到的计划性 CLOSE（排空、停机、再均衡）：随后的断开以它作为原因上报。
    /// 新连接建立时清除。
    server_close: Arc<StdMutex<Option<ServerClose>>>,
    /// 协商完成后收到的终止类 ERROR（如在线连接被升级门槛拒绝的 `UPGRADE_REQUIRED`）：随后的断开以它
    /// 作为原因上报，与协商前的拒绝同一类型。新连接建立时清除。
    session_rejection: Arc<StdMutex<Option<ServerRejection>>>,
    /// 这条连接最近一次上报给观察者的断开原因（类型化）。
    disconnect_reason: DisconnectReasonCell,
    /// 竞速里等着交给胜出连接的上层绑定（见 [`LinkBinding`]）。
    link_binding: Arc<StdMutex<BindingState>>,
    /// 服务端以结束会话的原因踢线（设备冲突、租户不可用，见 [`crate::kick::ends_session`]）：
    /// 记下原因，此后不再自动重连（包括发送前的重连），由应用重新登录后显式建连；新连接建立时清除。
    session_ended_by_server: Arc<StdMutex<Option<String>>>,
    /// 要报给观察者、还没报出去的被踢原因。处理 KICKED 时登记；此后这条连接上第一个断开或错误事件
    /// （关连接带出的同一原因的断开，或读循环里并发到达的对端关闭）把它取走、以它上报；对端已先关掉
    /// 连接、关连接没有带出事件时，由 KICKED 的处理补报。是否上报、以什么原因上报都在这把锁内决定，
    /// `kick_reported` 也只在锁内改（见 [`Self::close_report`]）。
    pending_kick: Arc<StdMutex<Option<String>>>,
    /// 这条连接的被踢已经报给了观察者：之后同一条连接再报的断开、错误（对端关闭、读出错）不再上报，
    /// 观察者只收到一次被踢原因。新连接建立时清除。
    kick_reported: Arc<AtomicBool>,
    /// 已读出、还没处理完的入站帧数。帧在独立任务里处理，连接关闭事件却在读循环里同步到达：
    /// 协商完成后的断开要等这些帧处理完再上报（服务端发完 KICKED 紧接着关连接时，被踢要先于对端关闭）。
    inbound_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    /// 入站帧处理完、`inbound_in_flight` 归零时唤醒。
    inbound_drained: Arc<Notify>,
    /// WASM: browser WebSocket 回调线程同步入队，由 `wait_for_negotiation`/drain 在 LocalSet 内处理；
    /// 每帧带着入队那一刻的协商状态（见 [`Self::handle_received_message`]）
    #[cfg(target_arch = "wasm32")]
    wasm_inbound: Arc<StdMutex<Vec<WasmInboundFrame>>>,
}

/// WASM 入站队列里的一帧：数据、入队那一刻的协商状态、在途守卫。
#[cfg(target_arch = "wasm32")]
type WasmInboundFrame = (Vec<u8>, bool, InboundFrameDone);

/// 一帧已记为在途的入站数据（见 [`ClientCore::inbound_frame_read`]）：drop 时记这帧处理完。
///
/// 处理它的任务 panic、被取消（包括运行时关闭、任务还没跑起来就被丢掉），或这帧被丢弃时，都随 drop
/// 记完成。否则在途数永远不归零，此后这个 core 上每次协商完成后的对端关闭都要白等满
/// [`INBOUND_DRAIN_BOUND`] 才上报。
#[must_use = "dropping the guard marks the inbound frame as handled"]
pub(crate) struct InboundFrameDone {
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    drained: Arc<Notify>,
}

impl Drop for InboundFrameDone {
    #[allow(
        deprecated,
        reason = "fetch_update is renamed try_update on newer toolchains, and try_update is unstable at the declared MSRV"
    )]
    fn drop(&mut self) {
        let previous = self
            .in_flight
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .unwrap_or(0);
        if previous <= 1 {
            self.drained.notify_waiters();
        }
    }
}

/// 竞速里等着交给胜出连接的上层绑定：上层观察者，以及上层读断开原因用的槽。
///
/// 只有正在发 CONNECT 的那条尝试持有它；收到 CONNECT_ACK 时整体挂上（[`ClientCore`] 在通知等待
/// 协商的一方之前完成，竞速返回时观察者已经在了，紧跟 CONNECT_ACK 的帧不会丢）。尝试失败时由竞速
/// 收回，落败连接的事件不会到上层。
#[derive(Clone, Default)]
pub(crate) struct LinkBinding {
    pub(crate) observers: Vec<ArcObserver>,
    pub(crate) reason_slot: Option<Arc<std::sync::OnceLock<DisconnectReasonCell>>>,
}

/// 上层绑定在一条连接上的状态。
#[derive(Default)]
enum BindingState {
    #[default]
    Unbound,
    Pending(LinkBinding),
    Adopted,
}

/// 收回上层绑定的结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindingRevoke {
    /// 收回了：上层没有挂到这条连接上。
    Revoked,
    /// 收回之前 CONNECT_ACK 已经到了，上层已经挂上：这条连接其实成功了。
    AlreadyAdopted,
    /// 这条连接没有绑定。
    Unbound,
}

/// 连接断开或出错时向观察者报什么（见 [`ClientCore::close_report`]）。
enum CloseReport {
    /// 照常上报这次事件。
    AsIs,
    /// 以被踢原因上报一次断开。
    Kick(String),
    /// 这条连接的被踢已经报过，不再上报。
    AlreadyKicked,
}

impl ClientCore {
    /// 创建新的客户端核心
    pub fn new(config: &ClientConfig) -> Self {
        let (format, compression) = Self::determine_initial_format(config);
        let parser = MessageParser::new(
            format,
            compression,
            crate::encryption::EncryptionAlgorithm::None,
        );

        let message_router = config.enable_router.then(MessageRouter::new);

        Self {
            state_manager: Arc::new(ConnectionStateTracker::new()),
            parser: Arc::new(tokio::sync::Mutex::new(parser)),
            heartbeat_manager: Arc::new(StdMutex::new(None)),
            heartbeat_config: Arc::new(StdRwLock::new(config.heartbeat.clone())),
            heartbeat_probe_wake: Arc::new(Notify::new()),
            message_router,
            observers: Arc::new(StdMutex::new(Vec::new())),
            config: config.clone(),
            event_handler: None,
            client_connection: Arc::new(std::sync::Mutex::new(None)),
            pending_map: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            negotiation_completed: Arc::new(AtomicBool::new(false)),
            negotiation_notify: Arc::new(Notify::new()),
            negotiation_failure: Arc::new(StdMutex::new(None)),
            disconnect_requested: Arc::new(AtomicBool::new(false)),
            connect_ack: Arc::new(StdMutex::new(None)),
            rejection: Arc::new(StdMutex::new(None)),
            server_close: Arc::new(StdMutex::new(None)),
            session_rejection: Arc::new(StdMutex::new(None)),
            disconnect_reason: Arc::new(StdMutex::new(None)),
            link_binding: Arc::new(StdMutex::new(BindingState::Unbound)),
            session_ended_by_server: Arc::new(StdMutex::new(None)),
            pending_kick: Arc::new(StdMutex::new(None)),
            kick_reported: Arc::new(AtomicBool::new(false)),
            inbound_in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            inbound_drained: Arc::new(Notify::new()),
            #[cfg(target_arch = "wasm32")]
            wasm_inbound: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    /// WASM: enqueue bytes from the browser `onmessage` callback (sync context).
    #[cfg(target_arch = "wasm32")]
    pub fn push_wasm_inbound(&self, data: Vec<u8>) {
        let negotiated = self.is_negotiation_completed();
        // 记一帧在途；出队处理完、被丢弃（队满挤掉、排空任务被取消）时随守卫记完成
        let done = self.inbound_frame_read();
        if let Ok(mut queue) = self.wasm_inbound.lock() {
            if queue.len() >= MAX_WASM_INBOUND_QUEUE {
                // 挤掉的帧连同守卫一起 drop，记为处理完
                drop(queue.remove(0));
                tracing::warn!(
                    "[ClientCore] wasm inbound queue full (max {}), dropping oldest frame",
                    MAX_WASM_INBOUND_QUEUE
                );
            }
            queue.push((data, negotiated, done));
        }
        self.negotiation_notify.notify_waiters();
    }

    /// WASM: process all queued inbound frames on the current LocalSet task.
    #[cfg(target_arch = "wasm32")]
    pub async fn drain_wasm_inbound(&self) {
        let batch: Vec<WasmInboundFrame> = match self.wasm_inbound.lock() {
            Ok(mut queue) if !queue.is_empty() => queue.drain(..).collect(),
            _ => return,
        };
        // 每帧的守卫在它处理完时 drop；排空中途被取消时，还没处理的帧随 batch 一起 drop
        for (data, negotiated, _done) in batch {
            self.handle_received_message(data, negotiated).await;
        }
    }

    /// 标记「我方已请求断开」（disconnect_internal 调用前设置，收到 KICK 时不向观察者通知被踢）
    pub fn set_disconnect_requested(&self, value: bool) {
        self.disconnect_requested.store(value, Ordering::SeqCst);
    }

    /// 我方是否已主动断开这个客户端。
    pub fn is_disconnect_requested(&self) -> bool {
        self.disconnect_requested.load(Ordering::SeqCst)
    }

    /// CONNECT_ACK 带回的接入信息（协商完成之前为 `None`）。
    pub fn connect_ack_info(&self) -> Option<ConnectAckMetadata> {
        self.connect_ack.lock().ok().and_then(|info| info.clone())
    }

    /// 服务端拒绝 CONNECT 的类型化原因（这条连接没被拒时为 `None`）。
    pub fn server_rejection(&self) -> Option<ServerRejection> {
        self.rejection
            .lock()
            .ok()
            .and_then(|rejection| rejection.clone())
    }

    /// 这条连接最近一次上报给观察者的断开原因。
    pub fn last_disconnect_reason(&self) -> Option<DisconnectReason> {
        self.disconnect_reason
            .lock()
            .ok()
            .and_then(|reason| reason.clone())
    }

    /// 断开原因的槽：观察者收到断开、错误事件时，从这里读同一次事件的类型化原因。
    pub fn disconnect_reason_cell(&self) -> DisconnectReasonCell {
        Arc::clone(&self.disconnect_reason)
    }

    /// 服务端已以结束会话的原因（设备冲突、租户不可用，见 [`crate::kick::ends_session`]）
    /// 踢掉这个客户端时，返回那个原因。
    ///
    /// 恢复要由应用重新登录后显式建连（设备冲突时连回去会把新设备再顶下线、两台设备来回互踢，
    /// 租户不可用时重连只会被再拒一次）；新连接建立时清除。
    pub fn session_ended_by_server(&self) -> Option<String> {
        self.session_ended_by_server
            .lock()
            .ok()
            .and_then(|reason| reason.clone())
    }

    pub(crate) fn end_session_by_server(&self, reason: &str) {
        if let Ok(mut ended) = self.session_ended_by_server.lock() {
            *ended = Some(reason.to_string());
        }
    }

    fn set_pending_kick(&self, reason: &str) {
        if let Ok(mut pending) = self.pending_kick.lock() {
            *pending = Some(reason.to_string());
        }
    }

    /// 取走还没报出去的被踢原因并记为已上报（调用方随即上报它）。
    fn take_unreported_kick(&self) -> Option<String> {
        let mut pending = self.pending_kick.lock().ok()?;
        let reason = pending.take()?;
        self.kick_reported.store(true, Ordering::SeqCst);
        Some(reason)
    }

    /// 连接断开或出错时向观察者报什么。在被踢登记的锁内一次决定：读循环里的对端关闭与被踢处理里
    /// 关连接带出的断开可能在两个线程上并发到达，只有一方上报。
    ///
    /// - 有还没报出去的被踢：这次断开就是被踢的结果，以被踢原因上报，不管事件本身带的是什么原因。
    ///   被踢处理先把状态置为断开再关连接，这期间到达的对端关闭不等入站帧处理完（见
    ///   [`Self::should_defer_close_until_inbound_drained`]），会先于补报到达；
    /// - 这条连接的被踢已经报过、且不是我方之后主动断开：不再上报；
    /// - 否则照常上报这次事件。
    fn close_report(&self) -> CloseReport {
        let Ok(mut pending) = self.pending_kick.lock() else {
            return CloseReport::AsIs;
        };
        if let Some(reason) = pending.take() {
            self.kick_reported.store(true, Ordering::SeqCst);
            return CloseReport::Kick(reason);
        }
        if self.kick_reported.load(Ordering::SeqCst)
            && !self.disconnect_requested.load(Ordering::SeqCst)
        {
            return CloseReport::AlreadyKicked;
        }
        CloseReport::AsIs
    }

    /// 读循环读出一帧、交给处理任务之前调用：记一帧在途，返回的守卫随这帧处理完（或被丢弃）drop，
    /// drop 时记完成（见 [`InboundFrameDone`]）。
    pub(crate) fn inbound_frame_read(&self) -> InboundFrameDone {
        self.inbound_in_flight.fetch_add(1, Ordering::SeqCst);
        InboundFrameDone {
            in_flight: Arc::clone(&self.inbound_in_flight),
            drained: Arc::clone(&self.inbound_drained),
        }
    }

    /// 还有读出、未处理完的入站帧。
    pub(crate) fn has_inbound_in_flight(&self) -> bool {
        self.inbound_in_flight.load(Ordering::SeqCst) > 0
    }

    /// 等已读出的入站帧处理完，最多等 `bound`；处理完返回 true。
    pub(crate) async fn wait_inbound_drained(&self, bound: std::time::Duration) -> bool {
        let drained = Arc::clone(&self.inbound_drained);
        let in_flight = Arc::clone(&self.inbound_in_flight);
        let wait = async move {
            loop {
                // 先登记唤醒再检查，避免检查与等待之间的通知丢失。
                let notified = drained.notified();
                if in_flight.load(Ordering::SeqCst) == 0 {
                    return;
                }
                notified.await;
            }
        };
        crate::platform::timeout(bound, wait).await.is_ok()
    }

    /// 竞速里一个协议尝试用的 core：除心跳策略、验活唤醒与事件处理器之外，状态都是它自己的。
    ///
    /// 心跳策略与验活唤醒要与 `base` 共享：上层在建连前后设置的前后台状态、NAT 探测结果，以及
    /// 包装层缓存的验活句柄，都要落到最终胜出的那条连接上。观察者不共享：上层观察者只在收到
    /// CONNECT_ACK 时挂到胜出的那条上（见 [`LinkBinding`]），落败连接的事件到不了上层。
    pub(crate) fn for_attempt(config: &ClientConfig, base: &ClientCore) -> Self {
        let mut core = Self::new(config);
        core.heartbeat_config = Arc::clone(&base.heartbeat_config);
        core.heartbeat_probe_wake = Arc::clone(&base.heartbeat_probe_wake);
        core.event_handler = base.event_handler.clone();
        core
    }

    /// 把上层绑定交给这条连接：它发 CONNECT 之前调用。收到 CONNECT_ACK 时整体挂上。
    pub(crate) fn set_link_binding(&self, binding: LinkBinding) {
        if let Ok(mut state) = self.link_binding.lock() {
            *state = BindingState::Pending(binding);
        }
    }

    /// 收回上层绑定：这条连接没能在时限内完成 CONNECT 时调用。CONNECT_ACK 恰好在这之前到达、
    /// 上层已经挂上时返回 [`BindingRevoke::AlreadyAdopted`]，调用方应把这条连接当作成功。
    pub(crate) fn revoke_link_binding(&self) -> BindingRevoke {
        let Ok(mut state) = self.link_binding.lock() else {
            return BindingRevoke::Unbound;
        };
        match std::mem::take(&mut *state) {
            BindingState::Pending(_) => BindingRevoke::Revoked,
            BindingState::Adopted => {
                *state = BindingState::Adopted;
                BindingRevoke::AlreadyAdopted
            }
            BindingState::Unbound => BindingRevoke::Unbound,
        }
    }

    /// 收到 CONNECT_ACK：把等着的上层绑定挂上，并只给新挂上的观察者补一个 `Connected`（对它们来说
    /// 连接这时才可用）。
    fn adopt_link_binding(&self) {
        let binding = {
            let Ok(mut state) = self.link_binding.lock() else {
                return;
            };
            match std::mem::take(&mut *state) {
                BindingState::Pending(binding) => {
                    *state = BindingState::Adopted;
                    binding
                }
                other => {
                    *state = other;
                    return;
                }
            }
        };
        if let Some(slot) = &binding.reason_slot {
            let _ = slot.set(Arc::clone(&self.disconnect_reason));
        }
        for observer in &binding.observers {
            self.add_observer(Arc::clone(observer));
        }
        deliver_to_observers(
            &binding.observers,
            &ConnectionEvent::Connected,
            "client core",
        );
    }

    /// 确定初始序列化格式和压缩算法
    fn determine_initial_format(
        config: &ClientConfig,
    ) -> (
        crate::protocol::SerializationFormat,
        crate::compression::CompressionAlgorithm,
    ) {
        if config.is_force_format() {
            (config.get_serialization_format(), config.get_compression())
        } else {
            // 默认使用 JSON，等待协商后更新
            (
                crate::protocol::SerializationFormat::Json,
                crate::compression::CompressionAlgorithm::None,
            )
        }
    }

    /// 更新消息解析器（协商完成后调用）
    pub async fn update_parser(
        &self,
        format: crate::protocol::SerializationFormat,
        compression: crate::compression::CompressionAlgorithm,
        encryption: crate::encryption::EncryptionAlgorithm,
    ) {
        let compression_clone = compression.clone();
        let encryption_clone = encryption.clone();
        let mut parser = self.parser.lock().await;
        *parser = MessageParser::new(format, compression, encryption);
        // 标记协商已完成
        self.negotiation_completed.store(true, Ordering::SeqCst);
        self.negotiation_notify.notify_waiters();
        tracing::info!(
            "[ClientCore] 协商完成，解析器已更新: 最终序列化方式={:?}, 最终压缩方式={:?}, 最终加密方式={:?}, negotiation_completed={}",
            format,
            compression_clone,
            encryption_clone,
            self.negotiation_completed.load(Ordering::SeqCst)
        );
        self.try_start_heartbeat().await;
    }

    /// 设置客户端连接（用于断开连接）
    pub fn set_client_connection(&mut self, connection: Arc<Mutex<Box<dyn Connection>>>) {
        if let Ok(mut conn) = self.client_connection.lock() {
            *conn = Some(connection);
        }
    }

    /// 清空当前连接槽，用于断开连接时打断 connection -> observer -> core -> connection 的强引用链。
    pub fn clear_client_connection(&self) {
        if let Ok(mut conn) = self.client_connection.lock() {
            *conn = None;
        }
    }

    /// 取出当前连接槽；调用方仍可用返回值完成 close，但共享槽会立即释放旧连接。
    pub fn take_client_connection(&self) -> Option<Arc<Mutex<Box<dyn Connection>>>> {
        self.client_connection
            .lock()
            .ok()
            .and_then(|mut conn| conn.take())
    }

    /// 设置事件处理器
    pub fn set_event_handler(
        &mut self,
        handler: Option<Arc<dyn crate::client::events::handler::ClientEventHandler>>,
    ) {
        self.event_handler = handler;
    }

    /// 添加观察者
    pub fn add_observer(&self, observer: ArcObserver) {
        self.observers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(observer);
    }

    /// 去掉全部观察者（竞速放弃一条连接时用：它关闭时的事件不再到任何上层）
    pub(crate) fn clear_observers(&self) {
        self.observers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    /// 移除观察者
    pub fn remove_observer(&self, observer: ArcObserver) {
        self.observers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|o| !Arc::ptr_eq(o, &observer));
    }

    /// 通知所有观察者。
    ///
    /// 先取列表快照再在锁外回调：观察者在回调里增删观察者不会自锁，一个观察者 panic 也毒化不了
    /// 列表；它的 panic 被隔离，其余观察者照常收到本次与之后的事件（含踢线原因）。
    fn notify_observers(&self, event: &ConnectionEvent) {
        let observers = observer_snapshot(&self.observers);
        deliver_to_observers(&observers, event, "client core");
    }

    /// 获取消息路由器（如果启用）
    pub fn router_mut(&mut self) -> Option<&mut MessageRouter> {
        self.message_router.as_mut()
    }

    /// 获取消息路由器（只读）
    pub fn router(&self) -> Option<&MessageRouter> {
        self.message_router.as_ref()
    }

    /// 获取连接状态
    pub fn state(&self) -> crate::client::connection::ConnectionState {
        self.state_manager.get_state()
    }

    /// 检查是否可以发送消息
    pub fn can_send(&self) -> bool {
        self.state_manager.get_state().can_send()
    }

    /// 检查协商是否已完成
    pub fn is_negotiation_completed(&self) -> bool {
        self.negotiation_completed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// 等待 CONNECT_ACK 协商完成（WASM/JS 侧应在发送业务消息前调用）
    pub async fn wait_for_negotiation(&self, timeout: std::time::Duration) -> Result<()> {
        if self.is_negotiation_completed() {
            return Ok(());
        }
        if let Some(err) = self.negotiation_failure_error() {
            return Err(err);
        }

        #[cfg(target_arch = "wasm32")]
        {
            use crate::platform::monotonic_now;
            let deadline = monotonic_now() + timeout;
            loop {
                self.drain_wasm_inbound().await;
                if self.is_negotiation_completed() {
                    return Ok(());
                }
                if let Some(err) = self.negotiation_failure_error() {
                    return Err(err);
                }
                if monotonic_now() >= deadline {
                    return Err(negotiation_timeout_error(timeout));
                }
                crate::platform::yield_to_event_loop().await;
            }
        }

        #[cfg(not(target_arch = "wasm32"))]
        {
            wait_for_negotiation_notify(
                Arc::clone(&self.negotiation_completed),
                Arc::clone(&self.negotiation_failure),
                Arc::clone(&self.negotiation_notify),
                timeout,
            )
            .await
        }
    }

    /// 检查是否可以连接
    pub fn can_connect(&self) -> bool {
        self.state_manager.get_state().can_connect()
    }
}

impl ClientCore {
    /// 注册一个按 message_id 等待的响应通道
    /// 返回 Receiver，调用方可在外部等待
    pub async fn register_pending_response(&self, message_id: &str) -> oneshot::Receiver<Frame> {
        let (tx, rx) = oneshot::channel();
        let mut pending = self.pending_map.lock().await;
        pending.insert(message_id.to_string(), tx);
        rx
    }

    /// 取消等待（超时或主动取消时调用）
    pub async fn cancel_pending_response(&self, message_id: &str) {
        let mut pending = self.pending_map.lock().await;
        pending.remove(message_id);
    }

    /// 连接丢失或被踢时取消全部等待，使 `send_frame_and_wait` 尽快收到通道关闭错误。
    pub async fn cancel_all_pending_responses(&self) {
        let mut pending = self.pending_map.lock().await;
        if !pending.is_empty() {
            tracing::debug!(
                count = pending.len(),
                "[ClientCore] clearing all pending response waiters"
            );
            pending.clear();
        }
    }
}

// 为 ClientCore 实现 Clone（用于共享状态管理器和观察者）
impl Clone for ClientCore {
    fn clone(&self) -> Self {
        Self {
            state_manager: Arc::clone(&self.state_manager),
            parser: Arc::clone(&self.parser),
            heartbeat_manager: Arc::clone(&self.heartbeat_manager),
            heartbeat_config: Arc::clone(&self.heartbeat_config),
            heartbeat_probe_wake: Arc::clone(&self.heartbeat_probe_wake),
            message_router: self.message_router.as_ref().map(|_| MessageRouter::new()), // 路由不克隆，创建新的
            observers: Arc::clone(&self.observers),
            config: self.config.clone(),
            event_handler: self.event_handler.clone(), // 事件处理器可以共享
            client_connection: Arc::clone(&self.client_connection), // 共享连接引用
            pending_map: Arc::clone(&self.pending_map),
            negotiation_completed: Arc::clone(&self.negotiation_completed), // 共享协商完成标志
            negotiation_notify: Arc::clone(&self.negotiation_notify),
            negotiation_failure: Arc::clone(&self.negotiation_failure),
            disconnect_requested: Arc::clone(&self.disconnect_requested),
            connect_ack: Arc::clone(&self.connect_ack),
            rejection: Arc::clone(&self.rejection),
            session_rejection: Arc::clone(&self.session_rejection),
            server_close: Arc::clone(&self.server_close),
            disconnect_reason: Arc::clone(&self.disconnect_reason),
            link_binding: Arc::clone(&self.link_binding),
            session_ended_by_server: Arc::clone(&self.session_ended_by_server),
            pending_kick: Arc::clone(&self.pending_kick),
            kick_reported: Arc::clone(&self.kick_reported),
            inbound_in_flight: Arc::clone(&self.inbound_in_flight),
            inbound_drained: Arc::clone(&self.inbound_drained),
            #[cfg(target_arch = "wasm32")]
            wasm_inbound: Arc::clone(&self.wasm_inbound),
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "client_core/client_core_tests.rs"]
mod client_core_tests;

#[cfg(test)]
#[path = "client_core/negotiation_rejection_tests.rs"]
mod negotiation_rejection_tests;

/// 被踢：观察者恰好收到一次带类型化原因的断开，结束会话的原因让客户端进入终态（W8-S1 F1）。
#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "client_core/kick_tests.rs"]
mod kick_tests;
