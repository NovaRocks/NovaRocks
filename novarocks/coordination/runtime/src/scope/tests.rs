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
