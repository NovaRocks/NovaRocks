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

/// A returned activation may still carry sources and credentials. Admission
/// must already know the execution when the writer starts this job.
#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_identity_survives_blocked_activation_and_late_completion() {
    use crate::query_execution::logical_execution::OriginalComputationStart;
    use novarocks_query::{
        cancellation::{QueryCancellationReason, StatementFailure},
        identity::StatementIdentity,
        session_control::{GovernedStatementFinishOutcome, QueryCancelOutcome, SessionIdentity},
    };
    use novarocks_workload_control::CancellationReason;
    for refuse in [false, true] {
        let mut rig = Rig::new().await;
        let lease = rig
            .control
            .register_session(SessionIdentity::client_statement(
                rig.control.mint_client_query_id(),
                StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let b = rig.bootstrap.as_mut().unwrap();
        let mut statement = rig
            .control
            .begin_queued_governed_query_statement_with_result(
                lease.token(),
                &b.workload.root_admission(),
                None,
                None,
                None,
                ResultWindowClass::Internal,
            )
            .await
            .unwrap();
        let scope = statement.scope().clone();
        let window = statement.result_window_alias().unwrap();
        let decision = statement.decision().clone();
        assert!(decision.associated_executions().is_empty());
        let mut start = OriginalComputationStart::default();
        start.bind_statement_execution(&statement.action_context(Some(&window)));
        let registry = b.supervisor.memory_registry();
        let context = OriginalRecipeContext {
            fixture: &mut b.fixture,
            process: &b.process,
            data: &rig.data,
            descriptor: b.descriptor.clone(),
            client: b.client.clone(),
        };
        let split = Arc::new(OriginalSplitObservation::default());
        let (description, plan) = count_description();
        let (consumer, offers, output) = profile_computation_consumer(&description, plan).unwrap();
        let (mut logical, output) = install_writer_recipe(
            Some(start),
            context,
            OriginalRecipeOperands {
                owner: statement.take_execution_owner().unwrap(),
                binding: QueryResultCapacityBinding::try_new(&scope, window).unwrap(),
                description,
                plan,
                root: RecipeRoot::EmptyCountOnly,
                consumer,
                offers,
                output,
            },
            Some(split.clone()),
            false,
        );
        tokio::time::timeout(WAIT, logical.probe.wait_activated())
            .await
            .unwrap();
        let binding = logical.binding.writer_binding().unwrap();
        let id = binding.activation.execution();
        assert!(registry.contains_execution(id));
        assert_eq!(decision.associated_executions(), [id.query_id()].into());
        if refuse {
            binding.slot.probe.arm(&[Fault::RefuseActivation]);
        }
        assert_eq!(
            rig.control.cancel_session_statement(
                lease.token(),
                QueryCancellationReason::ClientCancelRequested
            ),
            QueryCancelOutcome::Requested
        );
        let response = tokio::time::timeout(WAIT, logical.ready.take().unwrap())
            .await
            .expect("cancel before releasing activation");
        let error = response
            .err()
            .expect("cancelled attempt cannot become ready");
        assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
        assert!(registry.contains_execution(id));
        assert!(binding.slot.probe.fired().is_empty());
        assert_eq!(split.closes.load(Ordering::Acquire), 0);
        logical.probe.release_activation();
        let mut exit = logical.exit.take().unwrap();
        let receipt = rig.drive(poll_fn(|cx| exit.poll_exit(cx))).await.unwrap();
        assert_eq!(
            receipt.view().runtime_actor_result(),
            Some(&LogicalExit::Completed)
        );
        assert_eq!(
            binding
                .slot
                .probe
                .fired()
                .contains(&Fault::RefuseActivation),
            refuse
        );
        assert!(matches!(
            decision.first().unwrap().cause,
            StatementFailure::Cancellation(CancellationReason::ClientCancelRequested)
        ));
        assert_eq!(decision.associated_executions(), [id.query_id()].into());
        drop((exit, receipt, logical, output));
        assert_eq!(
            statement.finish(),
            GovernedStatementFinishOutcome::Cancelled(CancellationReason::ClientCancelRequested)
        );
        assert!(decision.associated_executions().is_empty());
        drop((decision, lease));
        rig.drive(scope.wait_released()).await;
        assert_eq!(split.closes.load(Ordering::Acquire), 1);
        assert_eq!(split.drops.load(Ordering::Acquire), 1);
        assert!(rig.peer.applied_requests().is_empty());
        assert_eq!(rig.peer.control_requests(), 0);
        rig.drain(false).await;
    }
}

/// Consume the unique registry source after the real installation. The
/// registration must then be refused without opening the activation gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn refused_commit_closes_the_installed_writer_without_activation() {
    use novarocks_coordination::{
        execution::{
            executor::LogicalExecutors,
            logical_runtime::{
                AcceptedExecution, InstalledRun, LogicalInstallRefusal, LogicalRuntimeInstall,
            },
        },
        logical_source::LogicalSourceKind,
    };
    use novarocks_execution_types::{OperationWaitCaps, QueryExecutionId};
    use novarocks_logical_execution::start::LogicalStart;
    struct RegistryTaken(crate::coordination::install::Installer);
    impl LogicalRuntimeInstall for RegistryTaken {
        fn accept(
            &self,
            id: QueryExecutionId,
            accepted: AcceptedExecution,
        ) -> Result<(), LogicalInstallRefusal> {
            self.0.accept(id, accepted)
        }
        fn install(
            &self,
            start: LogicalStart,
            caps: OperationWaitCaps,
            executors: LogicalExecutors,
        ) -> Result<InstalledRun, LogicalInstallRefusal> {
            let run = self.0.install(start, caps, executors)?;
            drop(run.handle.source(LogicalSourceKind::Registry).unwrap());
            Ok(run)
        }
    }

    let mut rig = Rig::new().await;
    let b = rig.bootstrap.as_mut().unwrap();
    let root = b
        .workload
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let window = b
        .capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let mut case = crate::fixtures::recipe::install_client_with(
        None,
        OriginalRecipeContext {
            fixture: &mut b.fixture,
            process: &b.process,
            data: &rig.data,
            descriptor: b.descriptor.clone(),
            client: b.client.clone(),
        },
        root.owner,
        QueryResultCapacityBinding::try_new(&scope, window.retain_alias()).unwrap(),
        |installer| Arc::new(RegistryTaken(installer)),
    );
    let error = rig
        .drive(case.ready.take().unwrap())
        .await
        .err()
        .expect("registration refused");
    assert_eq!(
        error.execution_failure().unwrap().detail().as_str(),
        "original logical runtime Registry source closed"
    );
    let binding = case.binding.writer_binding().expect("writer installed");
    // A refusal can reach the caller while the original reservation is
    // still being retired. It must never authorize a memory decision.
    let registry = rig.bootstrap.as_ref().unwrap().supervisor.memory_registry();
    assert!(registry.memory_candidates(Default::default()).is_empty());
    let mut exit = case.exit.take().unwrap();
    let receipt = rig.drive(poll_fn(|cx| exit.poll_exit(cx))).await.unwrap();
    assert!(receipt.view().runtime_actor_result().is_none());
    rig.drive(async {
        while rig
            .process
            .running
            .remaining()
            .contains(&binding.activation.execution())
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    #[cfg(novarocks_dev_controls)]
    assert!(!registry.contains_execution(binding.activation.execution()));
    assert!(case.probe.activation.lock().unwrap().is_none());
    assert!(rig.peer.applied_requests().is_empty());
    assert_eq!(rig.peer.control_requests(), 0);
    drop((window, receipt, case));
    root.business.release();
    rig.drive(scope.wait_released()).await;
    rig.drain(false).await;
}
