// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use novarocks_coordination_runtime::{CoordinationRuntime, JobExecutor, JobScope};
use tokio::runtime::{Builder, Handle};

#[test]
fn role_supervision_and_transport_progress_while_data_is_not_polled() {
    let data = Builder::new_current_thread().enable_all().build().unwrap();
    let initialized = Arc::new(AtomicUsize::new(0));
    let started = initialized.clone();
    let coordination = CoordinationRuntime::new(NonZeroUsize::MIN, 2 * 1024 * 1024, move || {
        started.fetch_add(1, Ordering::Relaxed);
    })
    .unwrap();
    let executor = coordination.executor();
    let jobs = executor.jobs().clone();
    let transport = executor.transport();
    let on_data = JobExecutor::data(data.handle().clone());
    let (tx, rx) = std::sync::mpsc::channel();
    let mut scope = JobScope::new(|_| panic!("unexpected handoff"));
    assert!(
        scope
            .spawn(&on_data, "data", async { Handle::current().id() })
            .is_ok()
    );
    let supervisor = executor.spawn_supervisor(async move {
        let id = Handle::current().id();
        let (sent, driven) = tokio::sync::oneshot::channel();
        transport.drive(async move { sent.send(Handle::current().id()).unwrap() });
        let owned = transport.spawn_owned(async { Handle::current().id() });
        assert!(
            scope
                .spawn(&jobs, "control", async {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    Handle::current().id()
                })
                .is_ok()
        );
        let (key, result) = scope.next().await.unwrap();
        assert_eq!(key, "control");
        assert_eq!(result.unwrap(), id);
        assert_eq!(driven.await.unwrap(), id);
        assert_eq!(owned.await.unwrap(), id);
        tx.send(id).unwrap();
        scope.next().await.unwrap()
    });
    let id = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_ne!(id, data.handle().id());
    assert_eq!(initialized.load(Ordering::Relaxed), 1);
    let (key, result) = data.block_on(supervisor).unwrap();
    assert_eq!(key, "data");
    assert_eq!(result.unwrap(), data.handle().id());
    coordination.shutdown_timeout(Duration::from_secs(1));
}
