use super::*;
use crate::serializer::{self, Serializer};
use crate::transport::connection::Connection;
use crate::transport::events::ArcObserver;
use async_trait::async_trait;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

struct MockConnection {
    last_active: Mutex<Instant>,
    closed: Arc<AtomicBool>,
    send_delay: Option<Duration>,
    send_count: Arc<AtomicUsize>,
}

impl MockConnection {
    fn new() -> Self {
        Self {
            last_active: Mutex::new(Instant::now()),
            closed: Arc::new(AtomicBool::new(false)),
            send_delay: None,
            send_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn with_closed_flag(closed: Arc<AtomicBool>) -> Self {
        Self {
            last_active: Mutex::new(Instant::now()),
            closed,
            send_delay: None,
            send_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn with_send_probe(send_delay: Duration, send_count: Arc<AtomicUsize>) -> Self {
        Self {
            last_active: Mutex::new(Instant::now()),
            closed: Arc::new(AtomicBool::new(false)),
            send_delay: Some(send_delay),
            send_count,
        }
    }
}

struct CountingSerializer {
    serialize_count: Arc<AtomicUsize>,
}

impl Serializer for CountingSerializer {
    fn serialize(&self, _frame: &crate::protocol::Frame) -> Result<Vec<u8>> {
        self.serialize_count.fetch_add(1, Ordering::SeqCst);
        Ok(b"counting-serializer-frame".to_vec())
    }

    fn deserialize(&self, _data: &[u8]) -> Result<crate::protocol::Frame> {
        Ok(crate::protocol::Frame::default())
    }

    fn format(&self) -> crate::protocol::SerializationFormat {
        crate::protocol::SerializationFormat::Protobuf
    }

    fn name(&self) -> &'static str {
        "connection_manager_broadcast_frame_counting_serializer"
    }
}

#[async_trait]
impl Connection for MockConnection {
    fn add_observer(&mut self, _observer: ArcObserver) {}
    fn remove_observer(&mut self, _observer: ArcObserver) {}
    async fn send(&mut self, _data: &[u8]) -> Result<()> {
        self.send_count.fetch_add(1, Ordering::SeqCst);
        if let Some(delay) = self.send_delay {
            tokio::time::sleep(delay).await;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn last_active_time(&self) -> Instant {
        *self.last_active.lock().unwrap()
    }
    fn update_active_time(&mut self) {
        *self.last_active.lock().unwrap() = Instant::now();
    }
}

async fn wait_for_send_count(send_count: &AtomicUsize, expected: usize) {
    tokio::time::timeout(Duration::from_millis(500), async {
        while send_count.load(Ordering::SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for send_count to reach {expected}; current={}",
            send_count.load(Ordering::SeqCst)
        )
    });
}

#[test]
fn test_add_and_get_connection() {
    let manager = ConnectionRegistry::new();
    let connection = Box::new(MockConnection::new());

    manager
        .add_connection("conn1".to_string(), connection, None, false)
        .unwrap();

    let (_, info) = manager.get_connection("conn1").unwrap();
    assert_eq!(info.connection_id, "conn1");
}

#[test]
fn test_remove_connection() {
    let manager = ConnectionRegistry::new();
    let connection = Box::new(MockConnection::new());

    manager
        .add_connection("conn1".to_string(), connection, None, false)
        .unwrap();
    assert_eq!(manager.connection_count(), 1);

    manager.remove_connection("conn1").unwrap();
    assert_eq!(manager.connection_count(), 0);
}

#[test]
fn test_user_binding() {
    let manager = ConnectionRegistry::new();
    let connection = Box::new(MockConnection::new());

    manager
        .add_connection("conn1".to_string(), connection, None, false)
        .unwrap();
    manager.bind_user("conn1", "user1".to_string()).unwrap();

    let connections = manager.get_user_connections(&DeviceOwner::new(None, "user1"));
    assert_eq!(connections, vec!["conn1"]);
    assert_eq!(manager.user_count(), 1);

    manager.remove_connection("conn1").unwrap();
    assert_eq!(manager.user_count(), 0);
}

#[test]
fn test_same_user_multiple_connections_count_as_one_user() {
    let manager = ConnectionRegistry::new();

    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            Some("user1".to_string()),
            false,
        )
        .unwrap();
    manager
        .add_connection(
            "conn2".to_string(),
            Box::new(MockConnection::new()),
            Some("user1".to_string()),
            false,
        )
        .unwrap();

    assert_eq!(manager.user_count(), 1);

    manager.remove_connection("conn1").unwrap();
    assert_eq!(manager.user_count(), 1);

    manager.remove_connection("conn2").unwrap();
    assert_eq!(manager.user_count(), 0);
}

#[test]
fn test_add_connection_with_limit_rejects_when_capacity_full() {
    let manager = ConnectionRegistry::new();

    manager
        .add_connection_with_limit(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            None,
            false,
            1,
        )
        .unwrap();

    let result = manager.add_connection_with_limit(
        "conn2".to_string(),
        Box::new(MockConnection::new()),
        None,
        false,
        1,
    );

    assert!(result.is_err());
    assert_eq!(manager.connection_count(), 1);
    assert!(manager.get_connection("conn2").is_none());
}

#[test]
fn test_cleanup_timeout() {
    let manager = ConnectionRegistry::new();
    let connection = Box::new(MockConnection::new());

    manager
        .add_connection("conn1".to_string(), connection, None, false)
        .unwrap();

    // 等待一段时间，让连接超时
    std::thread::sleep(Duration::from_millis(10));

    let cleaned = manager.cleanup_timeout_connections(Duration::from_millis(5));
    assert!(cleaned.contains(&"conn1".to_string()));
    assert_eq!(manager.connection_count(), 0);
}

/// 没设空闲期限的连接（不声明心跳间隔的旧客户端）只按默认期限判：默认期限没到就不回收。
#[test]
fn a_connection_without_an_idle_timeout_follows_the_default_deadline() {
    let manager = ConnectionRegistry::new();
    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            None,
            false,
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(10));

    assert!(
        manager
            .cleanup_timeout_connections(Duration::from_secs(60))
            .is_empty()
    );
    assert_eq!(
        manager.cleanup_timeout_connections(Duration::from_millis(5)),
        vec!["conn1".to_string()]
    );
}

/// 设了更长空闲期限的连接过了默认期限仍在；撤回期限后回到默认期限。
#[tokio::test]
async fn a_longer_idle_timeout_keeps_the_connection_past_the_default_deadline() {
    let manager = ConnectionRegistry::new();
    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            None,
            false,
        )
        .unwrap();
    let long = Some(Duration::from_secs(60));
    ConnectionRegistryPort::set_idle_timeout(&manager, "conn1", long)
        .await
        .unwrap();
    assert!(
        ConnectionRegistryPort::set_idle_timeout(&manager, "missing", long)
            .await
            .is_err()
    );
    std::thread::sleep(Duration::from_millis(10));

    let default = Duration::from_millis(5);
    assert!(
        ConnectionRegistryPort::cleanup_timeout_connections(&manager, default)
            .await
            .is_empty()
    );
    let (_, entry) = ConnectionRegistryPort::get_connection(&manager, "conn1")
        .await
        .unwrap();
    assert_eq!(entry.idle_timeout, long);

    ConnectionRegistryPort::set_idle_timeout(&manager, "conn1", None)
        .await
        .unwrap();
    assert_eq!(
        ConnectionRegistryPort::cleanup_timeout_connections(&manager, default).await,
        vec!["conn1".to_string()]
    );
}

#[test]
fn timeout_connection_snapshots_keep_handles_after_connection_shards_are_locked() {
    let manager = ConnectionRegistry::new();

    for idx in 0..2 {
        manager
            .add_connection(
                format!("conn{idx}"),
                Box::new(MockConnection::new()),
                Some(format!("user{idx}")),
                false,
            )
            .unwrap();
    }

    std::thread::sleep(Duration::from_millis(10));

    let snapshots = manager.timeout_connection_snapshots(Duration::from_millis(5));
    assert_eq!(snapshots.len(), 2);

    let _shard_guards: Vec<_> = manager
        .connection_shards
        .iter()
        .map(|shard| shard.write().unwrap())
        .collect();

    let mut snapshot_ids: Vec<_> = snapshots
        .into_iter()
        .map(|(connection_id, connection, user_id)| {
            assert!(connection.try_lock().is_ok());
            assert!(user_id.is_some());
            connection_id
        })
        .collect();
    snapshot_ids.sort();

    assert_eq!(snapshot_ids, vec!["conn0", "conn1"]);
}

#[tokio::test]
async fn trait_cleanup_timeout_connections_closes_underlying_connection() {
    let manager = ConnectionRegistry::new();
    let closed = Arc::new(AtomicBool::new(false));

    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::with_closed_flag(Arc::clone(&closed))),
            None,
            false,
        )
        .unwrap();

    std::thread::sleep(Duration::from_millis(10));

    let cleaned =
        ConnectionRegistryPort::cleanup_timeout_connections(&manager, Duration::from_millis(5))
            .await;

    assert_eq!(cleaned, vec!["conn1".to_string()]);
    assert!(closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn trait_broadcast_sends_to_connections_concurrently() {
    let manager = ConnectionRegistry::new();
    let send_count = Arc::new(AtomicUsize::new(0));

    for idx in 0..3 {
        manager
            .add_connection(
                format!("conn{idx}"),
                Box::new(MockConnection::with_send_probe(
                    Duration::from_millis(100),
                    Arc::clone(&send_count),
                )),
                None,
                false,
            )
            .unwrap();
    }

    let started = Instant::now();
    ConnectionRegistryPort::broadcast(&manager, b"payload")
        .await
        .unwrap();
    let elapsed = started.elapsed();

    wait_for_send_count(&send_count, 3).await;
    assert_eq!(send_count.load(Ordering::SeqCst), 3);
    assert!(
        elapsed < Duration::from_millis(220),
        "broadcast should fan out concurrently; elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn trait_broadcast_frame_sends_to_connections_concurrently() {
    let manager = ConnectionRegistry::new();
    let send_count = Arc::new(AtomicUsize::new(0));

    for idx in 0..3 {
        manager
            .add_connection(
                format!("conn{idx}"),
                Box::new(MockConnection::with_send_probe(
                    Duration::from_millis(100),
                    Arc::clone(&send_count),
                )),
                None,
                false,
            )
            .unwrap();
    }

    let frame = crate::protocol::frame_with_system_command(
        crate::protocol::ping(),
        crate::protocol::Reliability::AtLeastOnce,
    );

    let started = Instant::now();
    ConnectionRegistryPort::broadcast_frame(&manager, &frame, None)
        .await
        .unwrap();
    let elapsed = started.elapsed();

    wait_for_send_count(&send_count, 3).await;
    assert_eq!(send_count.load(Ordering::SeqCst), 3);
    assert!(
        elapsed < Duration::from_millis(220),
        "broadcast_frame should fan out concurrently; elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn broadcast_frame_with_explicit_parser_serializes_once() {
    let manager = ConnectionRegistry::new();
    let send_count = Arc::new(AtomicUsize::new(0));
    let serialize_count = Arc::new(AtomicUsize::new(0));

    serializer::register_custom(Arc::new(CountingSerializer {
        serialize_count: Arc::clone(&serialize_count),
    }));

    for idx in 0..3 {
        manager
            .add_connection(
                format!("conn{idx}"),
                Box::new(MockConnection::with_send_probe(
                    Duration::ZERO,
                    Arc::clone(&send_count),
                )),
                None,
                false,
            )
            .unwrap();
    }

    let parser = crate::MessageParser::with_custom_format(
        "connection_manager_broadcast_frame_counting_serializer",
        crate::compression::CompressionAlgorithm::None,
        crate::encryption::EncryptionAlgorithm::None,
    );
    let frame = crate::protocol::frame_with_system_command(
        crate::protocol::ping(),
        crate::protocol::Reliability::AtLeastOnce,
    );

    ConnectionRegistryPort::broadcast_frame(&manager, &frame, Some(&parser))
        .await
        .unwrap();

    wait_for_send_count(&send_count, 3).await;
    assert_eq!(send_count.load(Ordering::SeqCst), 3);
    assert_eq!(
        serialize_count.load(Ordering::SeqCst),
        1,
        "broadcast_frame should serialize once when every recipient uses the explicit parser"
    );
}

#[tokio::test]
async fn write_worker_times_out_and_removes_slow_connection() {
    let manager = ConnectionRegistry::with_send_timeout(Duration::from_millis(50));
    let send_count = Arc::new(AtomicUsize::new(0));

    manager
        .add_connection(
            "slow".to_string(),
            Box::new(MockConnection::with_send_probe(
                Duration::from_millis(250),
                Arc::clone(&send_count),
            )),
            None,
            false,
        )
        .unwrap();

    let started = Instant::now();
    let result = ConnectionRegistryPort::send_to_connection(&manager, "slow", b"payload").await;
    let elapsed = started.elapsed();

    assert!(result.is_ok());
    assert!(
        elapsed < Duration::from_millis(50),
        "send should enqueue without waiting for the slow socket write; elapsed={elapsed:?}"
    );
    wait_for_send_count(&send_count, 1).await;
    tokio::time::timeout(Duration::from_millis(500), async {
        while manager.get_connection("slow").is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("slow connection should be removed after writer timeout");
    assert!(manager.get_connection("slow").is_none());
    assert_eq!(manager.connection_count(), 0);
}

#[tokio::test]
async fn bounded_write_queue_isolates_slow_consumer_without_waiting_for_socket_write() {
    let manager = Arc::new(ConnectionRegistry::with_write_queue_limits(
        Duration::from_secs(5),
        256,
        1,
    ));
    let send_count = Arc::new(AtomicUsize::new(0));

    manager
        .add_connection(
            "slow".to_string(),
            Box::new(MockConnection::with_send_probe(
                Duration::from_millis(250),
                Arc::clone(&send_count),
            )),
            None,
            false,
        )
        .unwrap();

    let first_manager = Arc::clone(&manager);
    let first_send = tokio::spawn(async move {
        ConnectionRegistryPort::send_to_connection(&*first_manager, "slow", b"first").await
    });

    let wait_started = tokio::time::timeout(Duration::from_millis(100), async {
        while send_count.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        wait_started.is_ok(),
        "first write should reach the underlying connection"
    );

    let second_started = Instant::now();
    let second = ConnectionRegistryPort::send_to_connection(&*manager, "slow", b"second").await;
    let second_elapsed = second_started.elapsed();

    let third_started = Instant::now();
    let third = ConnectionRegistryPort::send_to_connection(&*manager, "slow", b"third").await;
    let third_elapsed = third_started.elapsed();

    assert!(
        second.is_ok(),
        "one queued write should be accepted while the socket write is in flight"
    );
    assert!(
        second_elapsed < Duration::from_millis(50),
        "enqueue should not wait for the slow socket write; elapsed={second_elapsed:?}"
    );
    assert!(
        third.is_err(),
        "full queue should isolate the slow consumer"
    );
    assert!(
        third_elapsed < Duration::from_millis(50),
        "full queue detection should be immediate; elapsed={third_elapsed:?}"
    );
    assert!(manager.get_connection("slow").is_none());
    assert_eq!(manager.connection_count(), 0);

    let _ = first_send.await;
}

#[test]
fn connection_snapshots_can_be_used_after_connection_shards_are_locked() {
    let manager = ConnectionRegistry::new();

    for idx in 0..2 {
        manager
            .add_connection(
                format!("conn{idx}"),
                Box::new(MockConnection::new()),
                None,
                false,
            )
            .unwrap();
    }

    let snapshots = manager.connection_snapshots();
    assert_eq!(snapshots.len(), 2);

    let _shard_guards: Vec<_> = manager
        .connection_shards
        .iter()
        .map(|shard| shard.write().unwrap())
        .collect();

    let mut snapshot_ids: Vec<_> = snapshots
        .into_iter()
        .map(|(connection_id, _writer, info)| {
            assert_eq!(info.connection_id, connection_id);
            connection_id
        })
        .collect();
    snapshot_ids.sort();

    assert_eq!(snapshot_ids, vec!["conn0", "conn1"]);
}

#[test]
fn update_connections_active_batches_successful_connection_ids() {
    let manager = ConnectionRegistry::new();
    let old_active = Instant::now() - Duration::from_secs(60);

    for idx in 0..3 {
        let connection_id = format!("conn{idx}");
        manager
            .add_connection(
                connection_id.clone(),
                Box::new(MockConnection::new()),
                None,
                false,
            )
            .unwrap();

        let mut shard = manager.connection_shard(&connection_id).write().unwrap();
        let (_, _, info) = shard.get_mut(&connection_id).unwrap();
        info.last_active = old_active;
    }

    let updated = manager.update_connections_active([
        "conn0".to_string(),
        "conn1".to_string(),
        "missing".to_string(),
    ]);

    assert_eq!(updated, 2);
    assert!(manager.get_connection("conn0").unwrap().1.last_active > old_active);
    assert!(manager.get_connection("conn1").unwrap().1.last_active > old_active);
    assert_eq!(
        manager.get_connection("conn2").unwrap().1.last_active,
        old_active
    );
}

#[tokio::test]
async fn configured_fanout_concurrency_limits_broadcast_parallelism() {
    let manager = ConnectionRegistry::with_limits(Duration::from_secs(10), 1);
    let send_count = Arc::new(AtomicUsize::new(0));

    for idx in 0..3 {
        manager
            .add_connection(
                format!("conn{idx}"),
                Box::new(MockConnection::with_send_probe(
                    Duration::from_millis(80),
                    Arc::clone(&send_count),
                )),
                None,
                false,
            )
            .unwrap();
    }

    let started = Instant::now();
    ConnectionRegistryPort::broadcast(&manager, b"payload")
        .await
        .unwrap();
    let elapsed = started.elapsed();

    wait_for_send_count(&send_count, 3).await;
    assert_eq!(send_count.load(Ordering::SeqCst), 3);
    assert!(
        elapsed < Duration::from_millis(50),
        "broadcast should enqueue without waiting for slow socket writes; elapsed={elapsed:?}"
    );
}

#[test]
fn connection_count_does_not_depend_on_connections_map_lock() {
    let manager = ConnectionRegistry::new();

    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            None,
            false,
        )
        .unwrap();

    let poison_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let shard = manager.connection_shard_index("conn1");
        let _guard = manager.connection_shards[shard].write().unwrap();
        panic!("poison connection shard lock");
    }));
    assert!(poison_result.is_err());

    assert_eq!(manager.connection_count(), 1);
}

#[test]
fn stats_total_users_does_not_depend_on_user_connections_map_lock() {
    let manager = ConnectionRegistry::new();

    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            Some("user1".to_string()),
            false,
        )
        .unwrap();

    let poison_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = manager
            .user_connection_shard(&DeviceOwner::new(None, "user1"))
            .write()
            .unwrap();
        panic!("poison user_connection shard lock");
    }));
    assert!(poison_result.is_err());

    assert_eq!(manager.stats().total_users, 1);
}

#[test]
fn add_connection_releases_reserved_slot_when_shard_lock_fails() {
    let manager = ConnectionRegistry::new();
    let connection_id = "conn1";

    let poison_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = manager.connection_shard(connection_id).write().unwrap();
        panic!("poison connection shard lock");
    }));
    assert!(poison_result.is_err());

    let result = manager.add_connection(
        connection_id.to_string(),
        Box::new(MockConnection::new()),
        None,
        false,
    );

    assert!(result.is_err());
    assert_eq!(manager.connection_count(), 0);
}

#[test]
fn add_connection_rolls_back_insert_when_user_index_lock_fails() {
    let manager = ConnectionRegistry::new();

    let poison_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = manager
            .user_connection_shard(&DeviceOwner::new(None, "user1"))
            .write()
            .unwrap();
        panic!("poison user_connection shard lock");
    }));
    assert!(poison_result.is_err());

    let result = manager.add_connection(
        "conn1".to_string(),
        Box::new(MockConnection::new()),
        Some("user1".to_string()),
        false,
    );

    assert!(result.is_err());
    assert_eq!(manager.connection_count(), 0);
    assert!(manager.get_connection("conn1").is_none());
    assert_eq!(manager.user_count(), 0);
}

#[test]
fn locked_connection_shard_does_not_block_other_shard_registration() {
    let manager = Arc::new(ConnectionRegistry::new());
    let locked_id = "locked-shard-connection";
    let locked_shard = manager.connection_shard_index(locked_id);
    let other_id = (0..10_000)
        .map(|idx| format!("other-shard-{idx}"))
        .find(|id| manager.connection_shard_index(id) != locked_shard)
        .expect("should find an id in a different shard");

    let _held_read_lock = manager.connection_shards[locked_shard].read().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let manager_clone = Arc::clone(&manager);

    std::thread::spawn(move || {
        let result =
            manager_clone.add_connection(other_id, Box::new(MockConnection::new()), None, false);
        tx.send(result.is_ok()).unwrap();
    });

    assert!(rx.recv_timeout(Duration::from_millis(150)).unwrap());
}

#[test]
fn locked_user_connection_shard_does_not_block_other_user_binding() {
    let manager = Arc::new(ConnectionRegistry::new());
    let locked_user = DeviceOwner::new(None, "locked-user");
    let locked_shard = manager.user_connection_shard_index(&locked_user);
    let other_user_id = (0..10_000)
        .map(|idx| format!("other-user-{idx}"))
        .find(|id| {
            manager.user_connection_shard_index(&DeviceOwner::new(None, id.as_str()))
                != locked_shard
        })
        .expect("should find a user id in a different shard");

    manager
        .add_connection(
            "conn1".to_string(),
            Box::new(MockConnection::new()),
            None,
            false,
        )
        .unwrap();

    let _held_read_lock = manager.user_connection_shards[locked_shard].read().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let manager_clone = Arc::clone(&manager);

    std::thread::spawn(move || {
        let result = manager_clone.bind_user("conn1", other_user_id);
        tx.send(result.is_ok()).unwrap();
    });

    assert!(rx.recv_timeout(Duration::from_millis(150)).unwrap());
}

/// 认证后协商把应用写进连接元数据，与 ServerCore 的 CONNECT 流程一致。
fn negotiate_app(manager: &ConnectionRegistry, connection_id: &str, app: &str, user: &str) {
    manager
        .update_connection_negotiation(
            connection_id,
            None,
            crate::protocol::SerializationFormat::Json,
            crate::compression::CompressionAlgorithm::None,
            crate::encryption::EncryptionAlgorithm::None,
            Some(user.to_string()),
            Some(HashMap::from([(
                APP_ID_METADATA_KEY.to_string(),
                app.to_string(),
            )])),
        )
        .unwrap();
    manager
        .set_connection_authenticated(connection_id, Some(user.to_string()))
        .unwrap();
}

fn add_probed_connection(manager: &ConnectionRegistry, connection_id: &str) -> Arc<AtomicUsize> {
    let send_count = Arc::new(AtomicUsize::new(0));
    manager
        .add_connection(
            connection_id.to_string(),
            Box::new(MockConnection::with_send_probe(
                Duration::ZERO,
                Arc::clone(&send_count),
            )),
            None,
            true,
        )
        .unwrap();
    send_count
}

/// 用户索引按（应用，用户）建立：两个应用里 user_id 相同的用户互不可见，各算一个用户。
#[test]
fn user_index_is_scoped_to_the_app() {
    let manager = ConnectionRegistry::new();
    add_probed_connection(&manager, "a-1");
    add_probed_connection(&manager, "b-1");
    negotiate_app(&manager, "a-1", "app-a", "shared");
    negotiate_app(&manager, "b-1", "app-b", "shared");

    assert_eq!(
        manager.get_user_connections(&DeviceOwner::new(Some("app-a"), "shared")),
        vec!["a-1".to_string()]
    );
    assert_eq!(
        manager.get_user_connections(&DeviceOwner::new(Some("app-b"), "shared")),
        vec!["b-1".to_string()]
    );
    assert!(
        manager
            .get_user_connections(&DeviceOwner::new(None, "shared"))
            .is_empty(),
        "the default app has no such user"
    );
    assert_eq!(manager.user_count(), 2);

    manager.remove_connection("a-1").unwrap();
    assert!(
        manager
            .get_user_connections(&DeviceOwner::new(Some("app-a"), "shared"))
            .is_empty()
    );
    assert_eq!(
        manager.get_user_connections(&DeviceOwner::new(Some("app-b"), "shared")),
        vec!["b-1".to_string()]
    );
    assert_eq!(manager.user_count(), 1);
}

/// 按用户投递只落在目标应用：同名用户在其他应用的连接一帧也收不到。
#[tokio::test]
async fn send_to_user_reaches_only_the_target_app() {
    let manager = Arc::new(ConnectionRegistry::new());
    let app_a = add_probed_connection(&manager, "a-1");
    let app_b = add_probed_connection(&manager, "b-1");
    negotiate_app(&manager, "a-1", "app-a", "shared");
    negotiate_app(&manager, "b-1", "app-b", "shared");
    let manager_trait = Arc::clone(&manager) as Arc<dyn ConnectionRegistryPort>;
    let owner_a = DeviceOwner::new(Some("app-a"), "shared");
    let frame = crate::protocol::frame_with_system_command(
        crate::protocol::ping(),
        crate::protocol::Reliability::BestEffort,
    );

    manager_trait
        .send_frame_to_user(&owner_a, &frame, None)
        .await
        .unwrap();
    wait_for_send_count(&app_a, 1).await;

    let parser = crate::MessageParser::new(
        crate::protocol::SerializationFormat::Json,
        crate::compression::CompressionAlgorithm::None,
        crate::encryption::EncryptionAlgorithm::None,
    );
    manager_trait
        .send_frame_to_user(&owner_a, &frame, Some(&parser))
        .await
        .unwrap();
    wait_for_send_count(&app_a, 2).await;

    manager_trait
        .send_to_user(&owner_a, b"raw-bytes")
        .await
        .unwrap();
    wait_for_send_count(&app_a, 3).await;

    // 写队列异步落盘：给另一应用的连接留出同样的机会，确认它确实什么都没收到
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(app_b.load(Ordering::SeqCst), 0);
}

/// 先按默认应用登记用户、协商时才写入应用：索引跟着搬到新应用下，旧键不留残影，
/// 移除时也能按新键清干净。
#[test]
fn user_index_follows_a_app_written_after_the_user() {
    let manager = ConnectionRegistry::new();
    manager
        .add_connection(
            "c1".to_string(),
            Box::new(MockConnection::new()),
            Some("u".to_string()),
            true,
        )
        .unwrap();
    assert_eq!(
        manager.get_user_connections(&DeviceOwner::new(None, "u")),
        vec!["c1".to_string()]
    );

    negotiate_app(&manager, "c1", "app-a", "u");
    assert!(
        manager
            .get_user_connections(&DeviceOwner::new(None, "u"))
            .is_empty()
    );
    assert_eq!(
        manager.get_user_connections(&DeviceOwner::new(Some("app-a"), "u")),
        vec!["c1".to_string()]
    );
    assert_eq!(manager.user_count(), 1);

    manager.bind_user("c1", "v".to_string()).unwrap();
    assert!(
        manager
            .get_user_connections(&DeviceOwner::new(Some("app-a"), "u"))
            .is_empty()
    );
    assert_eq!(
        manager.get_user_connections(&DeviceOwner::new(Some("app-a"), "v")),
        vec!["c1".to_string()]
    );
    assert_eq!(manager.user_count(), 1);

    manager.remove_connection("c1").unwrap();
    assert_eq!(manager.user_count(), 0);
    assert!(
        manager
            .get_user_connections(&DeviceOwner::new(Some("app-a"), "v"))
            .is_empty()
    );
}

#[cfg(feature = "compression-gzip")]
/// 记下写出的每一帧原始字节。
struct RecordingConnection {
    last_active: Mutex<Instant>,
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[cfg(feature = "compression-gzip")]
#[async_trait]
impl Connection for RecordingConnection {
    fn add_observer(&mut self, _observer: ArcObserver) {}
    fn remove_observer(&mut self, _observer: ArcObserver) {}
    async fn send(&mut self, data: &[u8]) -> Result<()> {
        self.sent.lock().unwrap().push(data.to_vec());
        Ok(())
    }
    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
    fn last_active_time(&self) -> Instant {
        *self.last_active.lock().unwrap()
    }
    fn update_active_time(&mut self) {
        *self.last_active.lock().unwrap() = Instant::now();
    }
}

#[cfg(feature = "compression-gzip")]
async fn wait_for_frames(sent: &Mutex<Vec<Vec<u8>>>, expected: usize) -> Vec<Vec<u8>> {
    tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            if sent.lock().unwrap().len() >= expected {
                return sent.lock().unwrap().clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {expected} frames"))
}

/// 协商还没完成（CONNECT 已解析、CONNECT_ACK 还没发出）的连接，服务端发给它的帧（例如停机
/// CLOSE）按协商前的格式编码：客户端此时只认 JSON、不压缩，按协商出的 gzip 编码它解不开。
/// 协商完成后照常按协商结果编码。
#[cfg(feature = "compression-gzip")]
#[tokio::test]
async fn frames_to_a_connection_still_negotiating_use_the_pre_negotiation_encoding() {
    use crate::compression::CompressionAlgorithm;
    use crate::encryption::EncryptionAlgorithm;
    use crate::message::parser::PRE_NEGOTIATION_PARSER;
    use crate::protocol::SerializationFormat;
    use crate::shutdown::{is_server_shutdown_close, server_shutdown_close_frame};

    fn is_shutdown_close(frame: &crate::protocol::Frame) -> bool {
        use crate::protocol::flare::core::commands::command::Type as CommandType;
        matches!(
            frame.command.as_ref().and_then(|c| c.r#type.as_ref()),
            Some(CommandType::System(command)) if is_server_shutdown_close(command)
        )
    }
    fn is_gzip(data: &[u8]) -> bool {
        data.starts_with(&[0x1f, 0x8b])
    }

    let manager = ConnectionRegistry::new();
    let sent = Arc::new(Mutex::new(Vec::new()));
    manager
        .add_connection(
            "negotiating".to_string(),
            Box::new(RecordingConnection {
                last_active: Mutex::new(Instant::now()),
                sent: Arc::clone(&sent),
            }),
            None,
            false,
        )
        .unwrap();
    // CONNECT 已解析：协商结果写进连接信息，但还没标记协商完成。
    manager
        .update_connection_negotiation(
            "negotiating",
            None,
            SerializationFormat::Protobuf,
            CompressionAlgorithm::Gzip,
            EncryptionAlgorithm::None,
            Some("u1".to_string()),
            None,
        )
        .unwrap();

    let frame = server_shutdown_close_frame();
    ConnectionRegistryPort::broadcast_frame(&manager, &frame, None)
        .await
        .unwrap();
    ConnectionRegistryPort::send_frame_to_connections(
        &manager,
        &["negotiating".to_string()],
        &frame,
    )
    .await;
    let frames = wait_for_frames(&sent, 2).await;
    for data in &frames {
        assert!(
            !is_gzip(data),
            "frame to a negotiating connection was compressed"
        );
        let parsed = PRE_NEGOTIATION_PARSER
            .parse(data)
            .expect("a client still negotiating must be able to parse the frame");
        assert!(is_shutdown_close(&parsed));
    }

    // CONNECT_ACK 发出后协商完成：按协商结果（protobuf + gzip）编码。
    let negotiated = crate::MessageParser::new(
        SerializationFormat::Protobuf,
        CompressionAlgorithm::Gzip,
        EncryptionAlgorithm::None,
    );
    manager
        .update_connection_negotiation_with_pipeline(
            "negotiating",
            None,
            SerializationFormat::Protobuf,
            CompressionAlgorithm::Gzip,
            EncryptionAlgorithm::None,
            Some("u1".to_string()),
            negotiated.clone(),
            None,
        )
        .unwrap();
    ConnectionRegistryPort::broadcast_frame(&manager, &frame, None)
        .await
        .unwrap();
    ConnectionRegistryPort::send_frame_to_connections(
        &manager,
        &["negotiating".to_string()],
        &frame,
    )
    .await;
    let frames = wait_for_frames(&sent, 4).await;
    for data in &frames[2..] {
        assert!(is_gzip(data), "negotiated gzip was not applied");
        assert!(is_shutdown_close(&negotiated.parse(data).unwrap()));
    }
}
