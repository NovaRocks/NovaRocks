// SPDX-License-Identifier: Apache-2.0

//! Inspect original job retention and the close fence behind weak registration.
use super::*;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

#[tokio::test(start_paused = true)]
async fn idle_results_do_not_keep_resources_and_registration_reaps_previous_exits() {
    let (mut owner, registration) = DialOwner::new();
    let executor = TransportExecutor::data(Handle::current());
    let lane = CoordinatorRpcLane::Submission;
    let resource = Arc::new(());
    let weak = Arc::downgrade(&resource);
    let (done, observed) = oneshot::channel();
    assert!(
        registration
            .register(&executor, lane, async move {
                drop(resource);
                done.send(()).unwrap();
            })
            .is_ok()
    );
    observed.await.unwrap();
    assert!(weak.upgrade().is_none());
    assert_eq!(owner.open.lock().as_ref().unwrap().len(), 1);
    assert!(
        registration
            .register(&executor, lane, async { panic!("dial failed") })
            .is_ok()
    );
    assert_eq!(owner.open.lock().as_ref().unwrap().len(), 1);
    tokio::task::yield_now().await;
    owner
        .drain_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    assert!(owner.draining.get_mut().as_ref().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn timeout_keeps_the_original_job_and_rejects_new_work_without_extending_the_deadline() {
    let (mut owner, registration) = DialOwner::new();
    let executor = TransportExecutor::data(Handle::current());
    let lane = CoordinatorRpcLane::LifecycleControl;
    let (release, blocked) = oneshot::channel();
    assert!(
        registration
            .register(&executor, lane, async move { blocked.await.unwrap() })
            .is_ok()
    );
    let deadline = Instant::now() + Duration::from_secs(1);
    assert!(owner.drain_until(deadline).await.is_err());
    let later = deadline + Duration::from_secs(60);
    assert!(owner.drain_until(later).await.is_err());
    assert_eq!(
        owner.draining.get_mut().as_ref().unwrap().deadline(),
        Some(deadline)
    );
    let (never, witness) = oneshot::channel::<()>();
    let rejected = registration
        .register(&executor, lane, async move { never.send(()).unwrap() })
        .unwrap_err();
    drop(rejected);
    assert!(witness.await.is_err());
    release.send(()).unwrap();
    tokio::task::yield_now().await;
    owner.drain_until(later).await.unwrap();
    assert!(owner.draining.get_mut().as_ref().unwrap().is_empty());
}

#[test]
fn shutdown_before_first_poll_releases_the_registered_capture() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (owner, registration) = DialOwner::new();
    let executor = TransportExecutor::data(runtime.handle().clone());
    let (capture, mut released) = oneshot::channel::<()>();
    assert!(
        registration
            .register(&executor, CoordinatorRpcLane::ResultData, async move {
                capture.send(()).unwrap();
            })
            .is_ok()
    );
    drop(runtime);
    assert_eq!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    );
    let (_, result) = owner.open.lock().as_mut().unwrap().try_next().unwrap();
    assert!(result.unwrap_err().is_cancelled());
}
