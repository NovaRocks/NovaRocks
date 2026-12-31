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

//! Observe actual source closure and retained captures across job unwinds.

use super::*;
use crate::fixtures::{
    recipe::HoldGate,
    splits::{ScriptedSource, Splits, owned_source},
};
use crate::query_execution::{
    attempt_initialization::AttemptReady, split_assignment_round::RoundSplitAssignmentPlan,
};
use novarocks_coordination::split::ScanNodeKey;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_query::api::StatementBackendHealthFailure;
use novarocks_query::preparation::credentials::QueryCredentialLeases;
use release::Release;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(41, 42), AttemptId::new(1).unwrap()).unwrap()
}

/// One opened source and no statement resources.
fn plan(source: ScriptedSource, data: &CoordinatorDataRuntime) -> RoundSplitAssignmentPlan {
    let source = owned_source(
        execution(),
        ScanNodeKey::new(1, 7),
        Box::new(source),
        Splits::new(8).encoder(),
    );
    RoundSplitAssignmentPlan::new(
        Default::default(),
        vec![source],
        Duration::ZERO,
        data.connector_blocking_io().clone(),
    )
}

async fn drain(mut data: CoordinatorDataRuntime) {
    let end = Instant::now() + Duration::from_secs(5);
    data.drain_original_apply_until(end).await.unwrap();
    data.drain_original_rpc_until(end).await.unwrap();
    data.shutdown_connector_io_until(end).await.unwrap();
}

#[tokio::test]
async fn dormant_owner_closes_opened_sources_after_activation_panics() {
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let source = ScriptedSource::new([]);
    let log = source.log();
    let plan = plan(source, &data);
    let mut pending = None;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        pending = Some(AttemptReady::with_open_sources(
            execution(),
            plan,
            Arc::new(RuntimeFilterFeedbackState::new(execution(), Default::default()).unwrap()),
        ));
        panic!("activation interrupted before assignment handoff");
    }));
    assert!(result.is_err());
    let mut original = pending.take().unwrap();
    original.close_unstarted().await.unwrap();
    assert_eq!(log.counts(), (0, 1, 1));
    drop(original);
    drain(data).await;
}

#[tokio::test]
async fn release_awaits_dormant_split_before_dropping_captures_and_waits_for_node_settlement() {
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let gate = Arc::<HoldGate>::default();
    let _release = gate.release_guard();
    let mut source = ScriptedSource::new([]);
    source.close_gate = Some(gate.clone());
    let log = source.log();
    let split = crate::coordination::writer::splits::prepare(
        execution(),
        plan(source, &data),
        Default::default(),
        Default::default(),
        &data,
        None,
    );
    let credentials = QueryCredentialLeases::empty().into_storage();
    let observed = Arc::downgrade(&credentials);
    let mut inputs = ReleaseInputs::default();
    inputs.originals.credentials = Some(credentials);
    let inputs = Arc::new(AsyncMutex::new(inputs));
    let exit = ResourceExit::default();
    let mut progress = Release::default();
    assert!(progress.begin());
    let job = tokio::spawn(ReleaseInputs::run(inputs.clone(), Some(split)));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !gate.entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!job.is_finished());
    assert!(observed.upgrade().is_some());
    gate.release();
    let report = job.await.unwrap();
    assert!(report.health.is_ok());
    assert_eq!(log.counts(), (0, 1, 1));
    assert!(observed.upgrade().is_none());
    progress.joined(&exit, report.health);
    assert!(futures::poll!(Box::pin(exit.wait())).is_pending());
    progress.nodes_settled(&exit);
    exit.wait().await.unwrap();
    assert!(!progress.begin());
    drain(data).await;
}

#[tokio::test]
async fn release_panic_leaves_remaining_originals_after_the_exit_error() {
    let credentials = QueryCredentialLeases::empty().into_storage();
    let observed = Arc::downgrade(&credentials);
    let mut inputs = ReleaseInputs::default();
    inputs.originals.credentials = Some(credentials);
    let slot = Arc::new(AsyncMutex::new(inputs));
    let exit = ResourceExit::default();
    let mut progress = Release::default();
    assert!(progress.begin());
    let job = tokio::spawn(ReleaseInputs::release_with(slot.clone(), |originals| {
        drop(originals.inputs.take());
        panic!("original destructor panicked");
    }));
    let Err(failure) = job.await else {
        panic!("release must fail")
    };
    assert!(failure.is_panic());
    progress.joined(
        &exit,
        Err(StatementBackendHealthFailure::actual_exit_unproven(
            "release panicked",
            Arc::new(failure),
        )),
    );
    progress.nodes_settled(&exit);
    assert_eq!(exit.wait().await.unwrap_err().detail(), "release panicked");
    assert!(!progress.begin());
    assert!(observed.upgrade().is_some());
    drop(slot);
    assert!(observed.upgrade().is_none());
}

#[test]
fn declining_detail_retention_preserves_the_original_usage_binding() {
    use crate::query_execution::logical_execution::OriginalComputationStart;
    use crate::task_execution::{
        statement::tests::fixtures::with_statement_owner, tests::unstarted_chain_graph,
    };
    use novarocks_coordination::PlanSeal;
    use novarocks_execution_types::{TaskExecutionCounters, TaskFinalCounters, TaskStopVersion};
    use novarocks_physical_plan::PlanVersionId;
    use novarocks_query::preparation::manifest_projection::{
        ManifestAttemptInputs, StatementExecutionProjection,
    };

    let graph = unstarted_chain_graph();
    let root = graph.root_identity();
    let inputs = ManifestAttemptInputs {
        plan: PlanSeal::Version(PlanVersionId::try_new([192; 16]).unwrap()),
        graph,
        fragment_numbers: crate::task_execution::tests::chain_numbers(),
        transport: novarocks_coordinator_rpc::pricing::transport_limits(
            novarocks_rpc_codec::TransportBudget::DEFAULT,
        ),
        writers: Default::default(),
        summary_sources: Default::default(),
        members: Arc::from([]),
        backends: Arc::from([]),
        statement_detail: None,
        statement_display: None,
        statement_analyzed: false,
        require_all_task_terminals: false,
    };
    let mut prepared = inputs.prepare_publications(Default::default()).unwrap();
    let mut reader = None;
    with_statement_owner(|owner, writer| {
        reader = Some(owner.decision().usage_reader());
        let mut original = OriginalComputationStart::default();
        original.bind_statement_execution(&owner.action_context(None));
        prepared.bind_statement_usage(original.statement_usage().unwrap(), true);
        let details = StatementExecutionProjection {
            writer: writer.clone(),
            output: true,
            retention: None,
        };
        assert!(!prepared.bind_statement_execution(&details, None).unwrap());
        assert!(
            prepared
                .publications
                .protocol
                .statement_execution()
                .is_none()
        );
        assert!(prepared.publications.unobserved_statement.is_some());
    });
    // No optional writer remains in the accounting path. A late receipt
    // belongs to this generation even after its result has been released.
    prepared
        .publications
        .protocol
        .observe_counter(&novarocks_coordination_types::CounterObservation::Stopped(
            TaskFinalCounters::actual_stopped(
                root,
                TaskStopVersion::FIRST,
                TaskExecutionCounters {
                    cpu_time_nanos: Some(2_000_000),
                    physical_input_bytes: Some(17),
                    ..Default::default()
                },
            ),
        ))
        .unwrap();
    let usage = reader.unwrap().read();
    assert_eq!((usage.cpu_time_millis, usage.physical_input_bytes), (2, 17));
}
