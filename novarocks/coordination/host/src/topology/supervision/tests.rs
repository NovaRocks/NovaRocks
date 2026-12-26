// SPDX-License-Identifier: Apache-2.0

use super::*;
use tokio::runtime::Handle;

#[cfg(unix)]
#[test]
fn membership_corruption_stops_the_process() {
    use novarocks_observation_markers::PROCESS_STOP;
    use std::os::unix::process::ExitStatusExt;
    const CHILD: &str = "NOVA_MEMBERSHIP_CORRUPTION_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let service = CoordinatorNodeManager::new_transient_for_test(1);
            let (sender, _receiver) = mpsc::unbounded_channel();
            service.events.set(sender).unwrap();
            service
                .supervise(
                    JobExecutor::data(Handle::current()),
                    async { panic!("writer failed") },
                    |_, _| Box::pin(std::future::pending()),
                )
                .await;
        });
        unreachable!();
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "topology::supervision::tests::membership_corruption_stops_the_process",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.signal(), Some(6), "{log}");
    assert!(
        log.contains(&format!(
            "{PROCESS_STOP} category=shared_corruption component=coordinator_membership"
        )),
        "{log}"
    );
}

#[tokio::test(start_paused = true)]
async fn read_loop_restart_is_independent_delayed_and_cancelled_at_the_boundary() {
    let mut manager = CoordinatorNodeManager::new_transient_for_test(1);
    manager.heartbeat_interval = Duration::from_secs(1);
    let service = Arc::new(manager);
    let (events, _inbox) = mpsc::unbounded_channel();
    service.events.set(events).unwrap();
    let (tx, mut starts) = mpsc::unbounded_channel();
    let owner = service.clone();
    let root = novarocks_coordination_runtime::CoordinationExecutor::for_test(
        tokio::runtime::Handle::current(),
    )
    .spawn_supervisor(async move {
        owner
            .supervise(
                JobExecutor::data(Handle::current()),
                std::future::pending(),
                move |kind, instance| {
                    let tx = tx.clone();
                    Box::pin(async move {
                        tx.send((kind, instance, Clock::now())).unwrap();
                        if kind == Service::Manifest {
                            std::future::pending::<()>().await;
                        }
                        assert!(instance != 1, "first heartbeat panics");
                        // The next instance returns without a stop request.
                    })
                },
            )
            .await
    });
    let (first, _, at) = starts.recv().await.unwrap();
    let (other, _, _) = starts.recv().await.unwrap();
    assert_ne!(first, other);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(starts.is_empty());
    let (kind, _, restart) = starts.recv().await.unwrap();
    assert_eq!(kind, Service::Heartbeat);
    assert!(restart >= at + Duration::from_secs(1));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    service.request_stop(Clock::now().into_std());
    root.await.unwrap();
    assert!(starts.is_empty());
}
