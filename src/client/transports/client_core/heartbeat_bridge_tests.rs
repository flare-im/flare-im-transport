use super::*;
use std::time::Duration;

fn manager() -> Arc<tokio::sync::Mutex<HeartbeatMonitor>> {
    Arc::new(tokio::sync::Mutex::new(HeartbeatMonitor::new(
        Duration::from_secs(30),
        Duration::from_secs(90),
    )))
}

/// `#[tokio::test]` 默认就是 current-thread —— 正是原实现必 panic 的那个形态。
/// PONG 每个心跳周期都要走，一旦打死任务，心跳记账不再更新，连接会被自己判成超时。
#[tokio::test]
async fn record_pong_works_on_current_thread_runtime() {
    let heartbeat = manager();
    {
        let guard = heartbeat.lock().await;
        guard.mark_ping_for_test();
        assert!(
            guard.is_timeout_after_for_test(Duration::from_secs(0)),
            "先制造一个未응答的 ping，否则断言不出 PONG 有没有记上"
        );
    }

    record_pong_on(Arc::clone(&heartbeat));

    let guard = heartbeat.lock().await;
    assert!(
        !guard.is_timeout_after_for_test(Duration::from_secs(0)),
        "PONG 必须被记上：单线程 runtime 下也不能丢"
    );
}

/// 撞锁时不能阻塞、更不能 panic —— 退化成后台补记即可。
#[tokio::test]
async fn record_pong_falls_back_to_background_when_lock_is_held() {
    let heartbeat = manager();
    {
        let guard = heartbeat.lock().await;
        guard.mark_ping_for_test();
    }
    let held = heartbeat.clone().lock_owned().await;

    record_pong_on(Arc::clone(&heartbeat));
    drop(held);

    for _ in 0..50 {
        tokio::task::yield_now().await;
        if !heartbeat
            .lock()
            .await
            .is_timeout_after_for_test(Duration::from_secs(0))
        {
            return;
        }
    }
    panic!("撞锁后的 PONG 必须由后台任务补记上");
}

#[tokio::test]
async fn stop_heartbeat_works_on_current_thread_runtime() {
    let heartbeat = manager();
    stop_heartbeat_on(Arc::clone(&heartbeat));
    assert!(
        !heartbeat.lock().await.has_stop_channel_for_test(),
        "停止后 stop 通道必须已被取走"
    );
}
