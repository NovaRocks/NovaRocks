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
use crate::query_execution::backend_execution_adapter::source_cohort::tests::{
    drive, finish, fixture,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::api::ReservedExecutionIdentity;
use novarocks_workload_control::{ResultWindowClass, RootWork, WorkClass, WorkOwner, WorkRequest};
use std::{task::Waker, time::Duration};
struct NoLaunch;
impl LogicalExecutionLauncher for NoLaunch {
    #[cfg(novarocks_dev_controls)]
    fn resolve_statement_observation(
        &self,
        _: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
        panic!("this fixture cannot resolve a Statement execution observation")
    }

    fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
        panic!("Failed Read cannot reserve Work")
    }
    fn start_read_in(
        &self,
        _: &mut Option<crate::query_execution::completion::PreparedLogicalRead>,
        _: &mut Option<novarocks_workload_control::WorkOwner>,
        _: &QueryResultCapacityBinding,
        _: &Arc<crate::query::read_action::io_source::ReadMetadataIoSource>,
        _: &mut OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] _: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<novarocks_query::api::LogicalExecutionStartAttempt, QueryExecutionError> {
        panic!("Failed Read fixture cannot start ordinary Read")
    }
    fn start_computation_in(
        &self,
        _: &mut Option<crate::query_execution::logical_execution::PreparedLogicalComputation>,
        _: &mut Option<WorkOwner>,
        _: &QueryResultCapacityBinding,
        _: &Arc<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>,
        _: &mut OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] _: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<novarocks_query::api::LogicalExecutionStartAttempt, QueryExecutionError> {
        panic!("Failed Read cannot start Work")
    }
}

#[tokio::test(flavor = "current_thread")]
async fn read_error_hands_same_tail_to_residual_after_preparation() {
    let (control, mut driver, capacity) = fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let cancellation = scope.cancellation().unwrap();
    let mut work = Some(root.owner);
    let profile = local_preparation_profile().unwrap();
    let io = ReadMetadataIoSource::new(scope.clone(), profile.clone());
    io.configure_read_source(&profile).unwrap();
    let mut bootstrap_ready = false;
    for _ in 0..100 {
        bootstrap_ready = io
            .poll_progress(
                work.as_ref().unwrap(),
                &mut Context::from_waker(Waker::noop()),
            )
            .unwrap();
        drive(&mut driver);
        if bootstrap_ready {
            break;
        }
    }
    assert!(bootstrap_ready, "the original MIO/Root must actually admit");
    let provider = CoordinatorCompletionCustody::new();
    let cause = SharedFailureCause::from_static_detail(
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
            "read preparation refused",
        ),
        "read preparation refused",
    );
    let selected = cause.clone();
    let (release, wait) = tokio::sync::oneshot::channel();
    let preparation: Preparation = Box::pin(async move {
        wait.await.unwrap();
        Ok(Err(QueryServiceError::from_failure_cause(selected)))
    });
    let grant = capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let alias = grant.retain_alias();
    let stage = StatementStageAdmission::new(scope.clone(), 0)
        .with_client_window(&alias)
        .unwrap();
    drop((grant, alias));
    assert_eq!(
        capacity.snapshot().held_positions,
        [1, 0, 0, 0],
        "only the original Stage now retains the Client position"
    );
    let dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let planning_cpu = CoordinatorPlanningCpuSource::new(dispatcher.executor());
    let mut action = ReadStatementAction {
        planning_cpu: planning_cpu.clone(),
        preparation_health: None,
        provider: provider.clone(),
        provider_close: Some(
            Box::pin(close_provider(provider.clone(), planning_cpu)) as ProviderClose
        ),
        provider_close_result: None,
        tail: Some(Box::new(ReadTail {
            services: ReadServices::new(io),
            read_stage: ReadStageTail::new(stage),
            health: None,
        })),
        preparation: Some(preparation),
        prepared: None,
        read: None,
        capacity: None,
        original: OriginalComputationStart::default(),
        execution: None,
        error: None,
        completed_preparation: false,
        preparation_started: false,
        bootstrap_ready,
        result_transferred: false,
        launcher: Arc::new(NoLaunch),
        #[cfg(novarocks_dev_controls)]
        observation: None,
    };
    let original_tail = std::ptr::from_ref(action.tail.as_deref().unwrap()).cast::<()>();
    let mut owner = GovernedActionContext::new(&scope, &mut work, &cancellation, None, None);
    assert!(
        action
            .poll_action(&mut owner, &mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(!action.completed_preparation);
    assert!(action.provider_close_result.is_none());
    assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
    assert_eq!(control.snapshot().root_responsibilities, 1);
    assert!(!action.result_transferred);
    release.send(()).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            drive(&mut driver);
            action.poll_action(&mut owner, cx)
        }),
    )
    .await
    .expect("preparation must wake business error delivery");
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("the original preparation failure must remain a failure"),
    };
    assert_eq!(error.failure_cause(), Some(&cause));
    assert!(action.local_health_failure().is_none());
    assert!(action.result_transferred);
    assert_eq!(
        capacity.snapshot().held_positions,
        [0; 4],
        "business actual exit releases the Stage-only Client alias"
    );
    assert_eq!(control.snapshot().root_responsibilities, 1);
    assert!(scope.check().is_ok());
    let mut residual_slot = None;
    action.handoff_residual_in(&mut residual_slot).unwrap();
    assert!(action.tail.is_none());
    let residual = residual_slot.as_mut().unwrap();
    assert_eq!(std::ptr::from_ref(&**residual).cast::<()>(), original_tail);
    drop(action);
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| residual.poll_retirement(cx)),
    )
    .await
    .expect("same original close must receive its actual footer")
    .unwrap();
    drop(provider);
    // The test's observer retains the cancellation cell after Work exits.
    // Release it before requiring the original fixed storage to fully drain.
    drop(cancellation);
    // Drop the same residual before retiring the original Root.
    drop(residual_slot);
    finish(
        control,
        RootWork {
            owner: work.take().unwrap(),
            business: root.business,
        },
        driver,
    );
}
