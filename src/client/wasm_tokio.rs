//! One wake-driven Tokio LocalSet per browser thread. Browser exports submit
//! separate tasks to it, so an invocation awaiting I/O leaves the driver free
//! to poll other invocations and detached tasks.

use std::future::{Future, pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::sync::OnceLock;

use tokio::runtime::{Builder, Runtime};
use tokio::task::LocalSet;
use wasm_bindgen_futures::spawn_local;

thread_local! {
    static LOCAL_SET: Rc<LocalSet> = {
        let local = Rc::new(LocalSet::new());
        spawn_local(drive(Rc::clone(&local)));
        local
    };
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

async fn drive(local: Rc<LocalSet>) {
    let runtime = RUNTIME.get_or_init(|| {
        Builder::new_current_thread()
            .build()
            .expect("failed to build wasm tokio runtime")
    });
    let mut driver = pin!(local.run_until(pending::<()>()));
    poll_fn(|cx| {
        // Tokio context belongs to this poll. Holding an enter guard across
        // Pending would let unrelated browser tasks interleave enter/exit.
        let _guard = runtime.enter();
        driver.as_mut().poll(cx)
    })
    .await;
}

/// Initialize the WASM Tokio driver (idempotent).
pub fn ensure_initialized() {
    LOCAL_SET.with(|_| {});
}

/// Spawn a long-lived browser-local task.
pub fn spawn_detached<F>(future: F)
where
    F: Future<Output = ()> + 'static,
{
    drop(LOCAL_SET.with(|local| local.spawn_local(future)));
}

/// Await the result of one independently scheduled WASM invocation.
pub async fn run_async<F, T>(future: F) -> T
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    let join = LOCAL_SET.with(|local| local.spawn_local(future));
    join.await.expect("wasm invoke task join failed")
}
