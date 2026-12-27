// SPDX-License-Identifier: Apache-2.0

//! Inspect private ID retirement across a supervisor unwind.
use super::*;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

#[tokio::test]
async fn unwind_transfers_even_a_completed_job_with_its_identity() {
    let data = JobExecutor::data(Handle::current());
    let (tx, mut rx) = oneshot::channel();
    let mut scope = JobScope::new(move |jobs| assert!(tx.send(jobs).is_ok()));
    let (done, completed) = oneshot::channel();
    assert!(
        scope
            .spawn(&data, "original", async move {
                done.send(()).unwrap();
                17
            })
            .is_ok()
    );
    completed.await.unwrap();
    let id = *scope.original.keys.keys().next().unwrap();
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _owner = scope;
        panic!("supervisor failure");
    }));
    assert!(failure.is_err());
    let mut original = rx.try_recv().unwrap();
    assert_eq!(original.keys[&id], "original");
    assert!(!original.stop_token().is_stopped());
    let (key, result) = original.next().await.unwrap();
    assert_eq!((key, result.unwrap()), ("original", 17));
    assert!(original.keys.is_empty());
    assert!(original.jobs.is_empty());
}

#[tokio::test]
async fn nonblocking_collection_removes_only_the_finished_job_and_its_key() {
    let data = JobExecutor::data(Handle::current());
    let mut scope = JobScope::new(|_| panic!("unexpected handoff"));
    let (release, blocked) = oneshot::channel();
    assert!(
        scope
            .spawn(&data, "live", async { blocked.await.unwrap() })
            .is_ok()
    );
    assert!(
        scope
            .spawn(&data, "failed", async { panic!("job failed") })
            .is_ok()
    );
    assert!(scope.try_next().is_none());
    tokio::task::yield_now().await;
    let (key, result) = scope.try_next().unwrap();
    assert_eq!(key, "failed");
    assert!(result.unwrap_err().is_panic());
    assert!(scope.try_next().is_none());
    assert_eq!(
        scope.original.keys.values().copied().collect::<Vec<_>>(),
        ["live"]
    );
    release.send(7).unwrap();
    let (key, result) = scope.next().await.unwrap();
    assert_eq!((key, result.unwrap()), ("live", 7));
    assert!(scope.original.jobs.is_empty());
    assert!(scope.is_empty());
}
