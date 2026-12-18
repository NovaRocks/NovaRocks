// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Original stable WC Source children; no generation, future or RPC is started.
use super::*;
use crate::query_execution::backend_execution_adapter::child_tests as wc;
use crate::task_execution::host::subscriptions::{SubscriptionSource, SubscriptionSourceError};
use novarocks_workload_control::{WorkClass, WorkError, WorkRequest};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backend_subscription_responsibility_keeps_the_original_workload_class() {
    for class in [
        WorkClass::Query,
        WorkClass::MaterializedView,
        WorkClass::TableMaintenance,
        WorkClass::Management,
    ] {
        let f = Fixture::new(8, 4);
        let (control, capacity) = wc::fixture();
        let root = control.try_begin_root(WorkRequest::new(class)).unwrap();
        let parent = root.owner.scope();
        let source =
            SubscriptionSource::from_parent(f.key.node_execution, &parent, f.input.clone())
                .unwrap();
        let child = source.scope().unwrap();
        let snapshot = control.snapshot();
        let actual = snapshot
            .scopes
            .iter()
            .find(|row| row.id == child.id())
            .unwrap();
        assert_eq!(actual.parent, Some(parent.id()));
        assert_eq!(actual.class, class);
        assert_eq!(
            snapshot
                .scopes
                .iter()
                .filter(|row| row.parent == Some(parent.id()))
                .count(),
            1
        );
        assert!(child.check().is_ok());
        assert!(
            matches!(
                source.take_owner_after_jobs(),
                Err(SubscriptionSourceError::JobsStillLive)
            ),
            "an unstarted generation does not close the stable original Source"
        );
        source.close_new_jobs();
        source.close_after_jobs().unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), child.wait_released())
            .await
            .unwrap();
        assert!(matches!(child.check(), Err(WorkError::Released)));
        drop((source, child, parent, capacity));
        wc::finish(control, root);
        f.finish();
    }
}

#[tokio::test]
async fn subscription_uses_independent_child_while_another_child_is_live() {
    let f = Fixture::new(8, 4);
    let (control, capacity) = wc::fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let parent = root.owner.scope();
    let original = parent.child_inherited().unwrap();
    let source =
        SubscriptionSource::from_parent(f.key.node_execution, &parent, f.input.clone()).unwrap();
    let child = source.scope().unwrap();
    assert_ne!(child.id(), original.scope().id());
    assert_eq!(control.snapshot().scopes.len(), 3);
    original.complete();
    child.check().unwrap();
    source.close_new_jobs();
    source.close_after_jobs().unwrap();
    assert_eq!(control.snapshot().scopes.len(), 1);
    drop((parent, capacity));
    wc::finish(control, root);
    f.finish();
}

async fn original_unused_generation(close_before_future: bool) {
    use crate::task_execution::host::subscriptions::{
        CoveredSubscriptionIo, CoveredSubscriptionStream, SubscriptionIoFuture,
    };
    use novarocks_attempt::observation::SubscriptionRequest;
    use novarocks_rpc_codec::operation::RevisionStatusSubscription;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct NeverOpen(Arc<AtomicUsize>);
    impl CoveredSubscriptionIo for NeverOpen {
        fn open(
            &self,
            _: RevisionStatusSubscription,
        ) -> SubscriptionIoFuture<'_, Result<Box<dyn CoveredSubscriptionStream>, ObservationFailure>>
        {
            self.0.fetch_add(1, Ordering::SeqCst);
            panic!("unused original subscription cannot create an opening RPC future")
        }
    }
    let f = Fixture::new(8, 4);
    let (control, capacity) = wc::fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let parent = root.owner.scope();
    let source =
        SubscriptionSource::from_parent(f.key.node_execution, &parent, f.input.clone()).unwrap();
    let child = source.scope().unwrap();
    let generation = NonZeroU64::new(2).unwrap();
    let phase = f.phase(2);
    let request = Arc::new(SubscriptionRequest {
        node_execution: f.key.node_execution,
        generation,
        resume: 0,
    });
    let job = source.prepare(request.clone(), &phase).unwrap();
    let opens = Arc::new(AtomicUsize::new(0));
    if close_before_future {
        source.close_new_jobs();
        let original = job.run(
            Arc::new(NeverOpen(opens.clone())),
            Arc::new(super::panic_retirement::NoFrames),
        );
        // Dropping this never-polled SAME job destroys the actual local
        // request/stop-view future before its unused generation exits.
        drop(original);
    } else {
        drop(job);
    }
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    f.drain_phase(&phase);
    f.drain_progress();
    assert!(Arc::ptr_eq(
        &source.reap_generation(generation).unwrap(),
        &request
    ));
    assert!(
        child.check().is_ok(),
        "a free generation is not the stable Source's close"
    );
    source.close_new_jobs();
    source.close_after_jobs().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), child.wait_released())
        .await
        .unwrap();
    assert!(matches!(child.check(), Err(WorkError::Released)));
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    drop((request, phase, source, child, parent, capacity));
    wc::finish(control, root);
    f.finish();
}
#[tokio::test]
async fn empty_reservation_drop_releases_only_unstarted_original_child() {
    // The per-RPC child/reaper was retired. Unused generation exit and explicit
    // stable Source/WC-child close retain their separate original boundaries.
    original_unused_generation(false).await;
}
#[tokio::test]
async fn close_after_reservation_retires_unpolled_future_without_spawning_it() {
    original_unused_generation(true).await;
}
