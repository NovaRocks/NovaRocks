// SPDX-License-Identifier: Apache-2.0

use std::future::{pending, ready};
use std::time::Duration;

use novarocks_coordination_runtime::{JobExecutor, JobScope, WaitStatus};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn cancelled_wait_preserves_identity_and_closed_registration_returns_the_input() {
    let data = JobExecutor::data(Handle::current());
    let mut scope = JobScope::new(|_| panic!("unexpected handoff"));
    let (release, blocked) = oneshot::channel();
    assert!(scope.spawn(&data, "first", blocked).is_ok());
    tokio::select! {
        biased;
        _ = scope.next() => panic!("job was not released"),
        _ = ready(()) => {}
    }
    let stop = scope.stop_token();
    let until = Instant::now() + Duration::from_secs(2);
    scope.close(until);
    assert!(stop.is_stopped());
    let (key, input) = scope.spawn(&data, "late", ready(Ok(7))).unwrap_err();
    assert_eq!((key, input.await.unwrap()), ("late", 7));
    let (key, input) = scope
        .spawn_blocking(&data, "late blocking", || Ok(9))
        .unwrap_err();
    assert_eq!((key, input().unwrap()), ("late blocking", 9));
    assert_eq!(scope.len(), 1);
    release.send(3).unwrap();
    let (key, result) = scope.next().await.unwrap();
    assert_eq!((key, result.unwrap().unwrap()), ("first", 3));
    assert!(scope.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn completed_jobs_including_panic_remain_collectable_during_close() {
    let data = JobExecutor::data(Handle::current());
    let mut scope = JobScope::new(|_| panic!("unexpected handoff"));
    assert!(
        scope
            .spawn(&data, 1, async { panic!("job failed") })
            .is_ok()
    );
    assert!(
        scope
            .spawn(&data, 2, ready(Err::<(), _>("rejected")))
            .is_ok()
    );
    tokio::task::yield_now().await;
    let mut keys = Vec::new();
    let status = scope
        .wait_until(Instant::now(), |(key, exit)| {
            match key {
                1 => assert!(exit.unwrap_err().is_panic()),
                2 => assert_eq!(exit.unwrap(), Err("rejected")),
                _ => unreachable!(),
            }
            keys.push(key);
        })
        .await;
    keys.sort();
    assert_eq!(keys, [1, 2]);
    assert_eq!(status, WaitStatus::Drained);
}

#[tokio::test(start_paused = true)]
async fn only_the_read_can_be_withdrawn_and_the_original_deadline_survives_handoff() {
    let data = JobExecutor::data(Handle::current());
    let (send, receive) = oneshot::channel();
    let mut scope = JobScope::new(move |jobs| assert!(send.send(jobs).is_ok()));
    let read = scope.spawn_read(&data, "read", pending()).ok().unwrap();
    let (publish, external) = oneshot::channel();
    assert!(
        scope
            .spawn(&data, "publication", async move { external.await.unwrap() })
            .is_ok()
    );
    let (started, running) = oneshot::channel();
    let (release, blocking) = std::sync::mpsc::channel();
    assert!(
        scope
            .spawn_blocking(&data, "blocking", move || {
                started.send(()).unwrap();
                blocking.recv().unwrap()
            })
            .is_ok()
    );
    running.await.unwrap();
    read.abort();
    let until = Instant::now() + Duration::from_secs(3);
    let (observed, cancelled) = oneshot::channel();
    let mut observed = Some(observed);
    scope.close(until);
    let (status, ()) = tokio::join!(
        scope.wait_until(until + Duration::from_secs(20), |(key, exit)| {
            assert_eq!(key, "read");
            assert!(exit.unwrap_err().is_cancelled());
            observed.take().unwrap().send(()).unwrap();
        }),
        async {
            // A running blocking job inhibits Tokio's automatic clock advance.
            cancelled.await.unwrap();
            tokio::time::advance(Duration::from_secs(3)).await;
        }
    );
    assert_eq!(Instant::now(), until);
    assert_eq!(status, WaitStatus::Pending(2));
    drop(scope);
    let mut jobs = receive.await.unwrap();
    assert!(jobs.stop_token().is_stopped());
    assert_eq!(jobs.deadline(), Some(until));
    assert_eq!(
        jobs.wait_until(until + Duration::from_secs(7), |_| panic!())
            .await,
        status
    );
    assert_eq!(Instant::now(), until);
    publish.send(42).unwrap();
    let (key, result) = jobs.next().await.unwrap();
    assert_eq!((key, result.unwrap()), ("publication", 42));
    assert_eq!(jobs.len(), 1);
    release.send(8).unwrap();
    let (key, result) = jobs.next().await.unwrap();
    assert_eq!((key, result.unwrap()), ("blocking", 8));
    assert!(jobs.is_empty());
}

#[tokio::test(start_paused = true)]
async fn explicit_transfer_while_waiting_keeps_the_original_exit() {
    let data = JobExecutor::data(Handle::current());
    let (send, ready) = oneshot::channel();
    let mut scope = JobScope::new(|_| panic!("explicit transfer already claimed the jobs"));
    assert!(scope.spawn(&data, 7, ready).is_ok());
    let deadline = Instant::now() + Duration::from_secs(5);
    tokio::select! {
        biased;
        _ = scope.wait_until(deadline, |_| panic!()) => panic!("early exit"),
        _ = tokio::time::sleep(Duration::from_secs(4)) => {}
    }
    let mut original = scope.into_jobs();
    assert_eq!(original.deadline(), Some(deadline));
    send.send("done").unwrap();
    let (key, result) = original.next().await.unwrap();
    assert_eq!((key, result.unwrap().unwrap()), (7, "done"));
}
