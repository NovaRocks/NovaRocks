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

//! Activation can return an error before or after its materials reach the
//! writer. Both are ordinary query failures that the writer settles itself.

use super::*;
use crate::query_execution::lifecycle_diagnostics::{
    QueryLifecycleConvergenceSnapshot, RuntimeFilterTerminalRollupSnapshot,
    RuntimeFilterTerminalRollupUnavailable,
};
use novarocks_coordination_types::QueryExecutionErrorKind;

/// Activation is held where it will be refused: before `Activation::prepare`
/// transfers the materials, or after.
const REFUSALS: [bool; 2] = [true, false];

async fn hold(
    rig: &mut Rig,
    split: &Arc<OriginalSplitObservation>,
    unprepared: bool,
    observed: bool,
) -> Case {
    rig.configured_case(
        Some(split.clone()),
        false,
        ResultWindowClass::Internal,
        None,
        |probe| {
            probe.hold_unprepared.store(unprepared, Ordering::Release);
            if observed {
                probe.lifecycle.observe_every_execution();
            }
        },
    )
    .await
}

/// The writer leaves by itself, and nothing of the query outlives it.
async fn settled(mut rig: Rig, case: Case, split: &OriginalSplitObservation) {
    rig.finish(case, Retired::ByWriter).await;
    assert_eq!(split.closes.load(Ordering::Acquire), 1);
    assert_eq!(split.drops.load(Ordering::Acquire), 1);
    assert!(rig.peer.applied_requests().is_empty());
    assert_eq!(rig.peer.control_requests(), 0);
    rig.drain(false).await;
}

fn assert_refusal(error: &QueryExecutionError) {
    let failure = error.execution_failure().expect("the injected refusal");
    assert_eq!(
        failure.detail().as_str(),
        crate::fixtures::recipe::ACTIVATION_REFUSAL
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_refused_activation_returns_its_error_and_the_writer_retires_the_query() {
    for unprepared in REFUSALS {
        let mut rig = Rig::new().await;
        let split = Arc::new(OriginalSplitObservation::default());
        let mut case = hold(&mut rig, &split, unprepared, false).await;
        let lifecycle = case.logical.probe.lifecycle.clone();
        let error = case.outcome(&[Fault::RefuseActivation]).await.unwrap_err();
        assert_refusal(&error);
        settled(rig, case, &split).await;
        assert!(lifecycle.publications().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_cancellation_during_activation_outlives_the_later_refusal() {
    for unprepared in REFUSALS {
        let mut rig = Rig::new().await;
        let split = Arc::new(OriginalSplitObservation::default());
        let mut case = hold(&mut rig, &split, unprepared, false).await;
        let slot = case.slot().slot.clone();
        slot.probe.arm(&[Fault::RefuseActivation]);
        case.cancel();
        let error = tokio::time::timeout(WAIT, case.response())
            .await
            .expect("cancellation does not wait for activation")
            .unwrap_err();
        assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
        assert!(slot.probe.fired().is_empty());
        case.launch();
        settled(rig, case, &split).await;
        assert_eq!(slot.probe.fired(), [Fault::RefuseActivation]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_observed_refusal_publishes_one_lifecycle_without_a_rollup() {
    for unprepared in REFUSALS {
        let mut rig = Rig::new().await;
        let split = Arc::new(OriginalSplitObservation::default());
        let mut case = hold(&mut rig, &split, unprepared, true).await;
        let execution_id = case.slot().activation.execution();
        let lifecycle = case.logical.probe.lifecycle.clone();
        let error = case.outcome(&[Fault::RefuseActivation]).await.unwrap_err();
        assert_refusal(&error);
        settled(rig, case, &split).await;
        assert_eq!(
            lifecycle.publications(),
            [QueryLifecycleConvergenceSnapshot {
                execution_id,
                primary_error: None,
                failure: error.execution_failure().cloned(),
                worker_node_executions_converged: true,
                runtime_filter: RuntimeFilterTerminalRollupSnapshot::Unavailable(
                    RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
                ),
            }]
        );
    }
}
