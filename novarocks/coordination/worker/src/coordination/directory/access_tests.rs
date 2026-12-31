// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::{
    MonotonicInstant, WorkerDrainState, WorkerTaskControl,
    coordination::{
        worker_control::Front,
        writer::tests::{Fixture, node, task},
    },
};
use novarocks_execution_types::{StageId, TaskId, TaskState};
use novarocks_worker_decisions::node_execution::{NodeExecutionAbortOrigin, NodeExecutionClose};
use std::time::Duration;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(30);

fn seconds(value: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(value))
}
fn control(fixture: &Fixture) -> WorkerTaskControl {
    let (tx, _) = tokio::sync::mpsc::unbounded_channel();
    let inventory = tokio::sync::watch::channel(Default::default()).1;
    WorkerTaskControl::new(Arc::new(Front {
        backend: node().worker_process_id(),
        clock: fixture.clock.clone(),
        serving: Arc::new(WorkerDrainState::default()),
        routes: Arc::new(fixture.directory.reader()),
        tx,
        queue: fixture.pool.queue.clone(),
        workers: 1,
        requests: Default::default(),
        root_deliveries: Default::default(),
        task_info: fixture.writer.services.task_info.clone(),
        inventory,
        wake: Arc::default(),
    }))
}
fn last_access(fixture: &Fixture) -> MonotonicInstant {
    fixture.writer.route.access.load()
}
async fn succeed(fixture: &mut Fixture) {
    fixture.host.finish();
    fixture.until(|writer| writer.business.is_empty()).await;
    let status = fixture
        .writer
        .route
        .published
        .binding(task(1))
        .unwrap()
        .snapshot()
        .unwrap()
        .status
        .state();
    assert_eq!(status, TaskState::Finished);
}

#[tokio::test(start_paused = true)]
async fn continued_reads_defer_abandonment_until_they_stop() {
    let mut fixture = Fixture::active(true).await;
    fixture.running().await;
    let control = control(&fixture);
    let routes = fixture.directory.data_routes();
    // There is no status subscription in this test.
    for _ in 0..5 {
        fixture
            .clock
            .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
        let (data, status) = routes
            .authorize_root(&control, Some(node()), task(1))
            .unwrap();
        assert!(Arc::ptr_eq(&data, &fixture.host));
        assert!(status.unwrap().installed);
        assert_eq!(fixture.writer.inbox.sender.snapshot().messages, 0);
        fixture.writer.turn().unwrap();
        assert!(fixture.writer.route.published.closed.get().is_none());
    }
    let stopped = last_access(&fixture);
    fixture
        .clock
        .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
    fixture.writer.turn().unwrap();
    assert!(fixture.writer.route.published.closed.get().is_none());
    fixture.clock.advance(Duration::from_secs(1));
    fixture.writer.turn().unwrap();
    assert_eq!(last_access(&fixture), stopped);
    assert!(matches!(
        fixture.writer.route.published.closed.get(),
        Some(NodeExecutionClose::Abort(
            NodeExecutionAbortOrigin::LocalAbandonment
        ))
    ));
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn deferred_reads_keep_a_preparing_task_from_being_abandoned() {
    let mut fixture = Fixture::active(true).await;
    let create = fixture.create(1, 200);
    fixture.writer.turn().unwrap();
    assert!(create.await.is_ok());
    fixture.host.entered.notified().await;
    let control = control(&fixture);
    let routes = fixture.directory.data_routes();
    for _ in 0..3 {
        fixture
            .clock
            .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
        let (_, status) = routes.authorize_root(&control, None, task(1)).unwrap();
        let status = status.unwrap();
        assert!(!status.installed && !status.state.is_terminal());
        assert_eq!(last_access(&fixture), control.now());
        fixture.writer.turn().unwrap();
        assert!(fixture.writer.route.published.closed.get().is_none());
    }
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_held_read_records_its_arrival_and_foreign_identities_record_nothing() {
    let mut fixture = Fixture::active(true).await;
    fixture.running().await;
    let control = control(&fixture);
    let routes = fixture.directory.data_routes();
    fixture.clock.advance(Duration::from_secs(5));
    let read = routes.authorize_root(&control, None, task(1)).unwrap();
    fixture.clock.advance(Duration::from_secs(7));
    drop(read);
    assert_eq!(last_access(&fixture), seconds(5));

    let foreign_process = TaskIdentity::new(
        node().query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let foreign_execution = novarocks_execution_types::NodeExecutionRef::new(
        node().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        node().worker_process_id(),
    );
    for owner in [Some(node()), None] {
        assert!(
            matches!(routes.authorize_root(&control,owner,foreign_process), Err(RootAccessError::ForeignProcess(actual)) if actual==node().worker_process_id())
        );
    }
    assert!(
        matches!(routes.authorize_root(&control,Some(foreign_execution),task(1)),Err(RootAccessError::UnknownNodeExecution(actual)) if actual==node().worker_process_id())
    );
    assert_eq!(last_access(&fixture), seconds(5));
    routes
        .authorize_root(&control.at_arrival(seconds(9)), Some(node()), task(1))
        .unwrap();
    assert_eq!(last_access(&fixture), seconds(9));
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reading_the_public_details_renews_nothing_and_matches_only_the_exact_task() {
    use novarocks_execution_types::TaskInfoUnavailable;
    let mut fixture = Fixture::active(true).await;
    fixture.running().await;
    let control = control(&fixture);
    let accessed = last_access(&fixture);
    let foreign_process = TaskIdentity::new(
        node().query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    for _ in 0..2 {
        fixture.clock.advance(Duration::from_secs(10));
        let info = control.task_info(task(1)).unwrap();
        assert_eq!(info.status.state(), TaskState::Running);
        for unknown in [task(2), foreign_process] {
            assert_eq!(
                control.task_info(unknown),
                Err(TaskInfoUnavailable::NotFound)
            );
        }
        assert_eq!(last_access(&fixture), accessed);
        assert_eq!(fixture.writer.inbox.sender.snapshot().messages, 0);
    }
    // The reads did not postpone the loss of the coordinator.
    fixture.clock.advance(CLIENT_TIMEOUT);
    fixture.writer.turn().unwrap();
    assert!(fixture.writer.route.published.closed.get().is_some());
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn retired_task_uses_the_original_route_until_registration_removal() {
    let mut fixture = Fixture::active(true).await;
    fixture.running().await;
    succeed(&mut fixture).await;
    let control = control(&fixture);
    let routes = fixture.directory.data_routes();
    for _ in 0..6 {
        fixture
            .clock
            .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
        let (data, status) = routes.authorize_root(&control, None, task(1)).unwrap();
        assert!(Arc::ptr_eq(&data, &fixture.host));
        assert_eq!(status.unwrap().state, TaskState::Finished);
        fixture.writer.turn().unwrap();
        assert!(fixture.writer.route.published.closed.get().is_none());
    }
    let held = routes.task(task(1)).unwrap();
    let instance = fixture.writer.instance;
    let release = fixture.release();
    fixture
        .until(|writer| {
            writer.release_published && writer.business.is_empty() && writer.cleanup.is_empty()
        })
        .await;
    assert!(release.await.is_ok());
    assert!(
        fixture
            .writer
            .route
            .published
            .retired
            .load(std::sync::atomic::Ordering::Acquire)
    );
    assert!(fixture.writer.route.published.final_info.borrow().is_some());
    assert!(routes.authorize_root(&control, None, task(1)).is_ok());
    fixture
        .clock
        .advance(novarocks_execution_types::testkit::protocol_retention().get());
    fixture
        .until(|writer| writer.removing && writer.business.is_empty() && writer.cleanup.is_empty())
        .await;
    fixture
        .directory
        .remove(instance.node, instance.id)
        .unwrap();
    assert!(routes.task(task(1)).is_none());
    assert!(Arc::ptr_eq(&held, &fixture.host));
    fixture.shutdown().await;
}
