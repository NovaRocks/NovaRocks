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

//! Supervision for blocking Connector calls made by the coordinator.
//!
//! Each source retains its original input, result and exit receipt. Connector
//! split jobs use their own elastic instance. Planning and metadata DELETE
//! submit from their statement to the dispatch instance.

use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use novarocks_coordination_types::ExecutorKind;
use novarocks_failure_types::{FailureFact, FailureProjection};
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::cpu::{ElasticExecutor, ElasticExecutorObservation, ElasticExecutorOwner};
use novarocks_query::statement_error::StatementError;
use novarocks_query_results::ResultWindowAlias;

use tokio::runtime::Handle;

mod admission;
mod io_job;
mod stable_job;
pub(crate) use admission::ConnectorBlockingIoAdmission;
pub(crate) use io_job::ConnectorIoJob;
pub(crate) use stable_job::ConnectorOperationJob;

/// Why a submitted blocking call produced no Connector outcome.
#[derive(Clone, Debug)]
pub(crate) struct ConnectorBlockingIoError {
    detail: String,
    original: Arc<OriginalFailure>,
}

struct OriginalFailure {
    cause: OriginalFailureCause,
    // Raw cause and backing remain under the same source disposition.
    // Their field order does not establish nested-unwind or actual-exit proof.
    _backing: Box<[ConnectorBlockingIoBacking]>,
}

enum OriginalFailureCause {
    Preserving(novarocks_query::cpu::ExecutorJobFailure),
    Admission(StatementError),
    Publication(novarocks_query::cpu::ElasticPublishRefusal),
}

impl fmt::Debug for OriginalFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OriginalConnectorBlockingFailure")
    }
}

impl fmt::Display for OriginalFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("original connector blocking-I/O failure")
    }
}
impl std::error::Error for OriginalFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.cause {
            OriginalFailureCause::Preserving(error) => Some(error),
            OriginalFailureCause::Admission(error) => Some(error),
            OriginalFailureCause::Publication(error) => Some(error),
        }
    }
}
impl ConnectorBlockingIoError {
    pub(crate) fn admission_refusal(&self) -> Option<&StatementError> {
        match &self.original.cause {
            OriginalFailureCause::Admission(error) => Some(error),
            _ => None,
        }
    }

    /// Alias the existing opaque carrier, without moving or formatting its raw
    /// panic payload and without allocating a second payload wrapper.
    pub(crate) fn health_cause(&self) -> Arc<dyn std::error::Error + Send + Sync> {
        Arc::clone(&self.original) as Arc<dyn std::error::Error + Send + Sync>
    }
}

impl fmt::Display for ConnectorBlockingIoError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.detail)?;
        if let OriginalFailureCause::Publication(error) = &self.original.cause {
            write!(formatter, ": {error}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ConnectorBlockingIoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.original.source()
    }
}

impl FailureProjection for ConnectorBlockingIoError {
    fn failure_fact(&self) -> FailureFact {
        match &self.original.cause {
            OriginalFailureCause::Preserving(error) => error.failure_fact(),
            OriginalFailureCause::Admission(error) => error.failure_fact(),
            OriginalFailureCause::Publication(error) => error.failure_fact(),
        }
    }
}

/// A retained I/O input keeps its exact statement and window through the
/// original worker exit, even when its caller has stopped waiting.
pub(crate) struct ConnectorBlockingIoResponsibility(Arc<ResponsibilityCell>);

struct ResponsibilityCell {
    statement: StatementContext,
    window: ResultWindowAlias,
}

impl ConnectorBlockingIoResponsibility {
    pub(crate) fn admit(
        scope: &StatementContext,
        window: &ResultWindowAlias,
    ) -> Result<Self, StatementError> {
        if !window.belongs_to(scope.results()) {
            return Err(StatementError::Conflict);
        }
        scope.check()?;
        Ok(Self(Arc::new(ResponsibilityCell {
            statement: scope.clone(),
            window: window.clone(),
        })))
    }

    pub(crate) fn scope(&self) -> Result<StatementContext, StatementError> {
        Ok(self.0.statement.clone())
    }
    pub(crate) fn window(&self) -> Result<ResultWindowAlias, StatementError> {
        Ok(self.0.window.clone())
    }
    /// Fixed backing alias, retained after all other fields of an enclosing
    /// source/result have been destroyed. It cannot authorize another job.
    pub(crate) fn retain_backing(&self) -> ConnectorBlockingIoBacking {
        ConnectorBlockingIoBacking(Arc::clone(&self.0))
    }

    pub(crate) fn join_pin(&self) -> ConnectorBlockingIoJoinPin {
        ConnectorBlockingIoJoinPin(self.0.clone())
    }
}

#[derive(Clone)]
pub(crate) struct ConnectorBlockingIoBacking(#[allow(dead_code)] Arc<ResponsibilityCell>);

/// Held in the stable job header until the original join or withdrawal.
pub(crate) struct ConnectorBlockingIoJoinPin(Arc<ResponsibilityCell>);
impl ConnectorBlockingIoJoinPin {
    pub(crate) fn joined(self) {
        drop(self.0)
    }
}

/// The Connector owner's own physical threads and join obligation.
struct ConnectorIoExecutor(ElasticExecutorOwner);

impl ConnectorIoExecutor {
    fn new() -> Self {
        Self(ElasticExecutorOwner::new(
            ExecutorKind::ConnectorIo,
            "connector-io",
        ))
    }
}

/// The original supervisor owns shutdown. Clones project only submission.
pub(crate) struct ConnectorBlockingIoSupervisor {
    runtime: Handle,
    executor: ElasticExecutor,
    owner: Option<ConnectorIoExecutor>,
    observation: ElasticExecutorObservation,
    connector_creator:
        Arc<OnceLock<crate::query_execution::internal_result_cpu::InternalResultCpu>>,
}

impl Clone for ConnectorBlockingIoSupervisor {
    fn clone(&self) -> Self {
        Self {
            runtime: self.runtime.clone(),
            executor: self.executor.clone(),
            owner: None,
            observation: self.observation.clone(),
            connector_creator: self.connector_creator.clone(),
        }
    }
}

impl ConnectorBlockingIoSupervisor {
    pub(crate) fn new(runtime: Handle) -> Self {
        let owner = ConnectorIoExecutor::new();
        Self {
            runtime,
            executor: owner.0.executor(),
            observation: owner.0.observation(),
            owner: Some(owner),
            connector_creator: Arc::new(OnceLock::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn executor_for_test(&self) -> &ElasticExecutor {
        &self.executor
    }

    pub(crate) fn observation(&self) -> ElasticExecutorObservation {
        self.observation.clone()
    }

    pub(crate) async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        let owner = self.owner.as_mut().ok_or_else(|| {
            "Connector I/O executor shutdown requires the original supervisor".to_owned()
        })?;
        owner.0.shutdown_until(deadline).await
    }

    pub(crate) fn request_shutdown_for_process_exit(&self) {
        if let Some(owner) = &self.owner {
            owner.0.request_shutdown_for_process_exit();
        }
    }

    /// The composition root binds the original internal-result CPU source.
    pub(crate) fn install_connector_creator_cpu(
        &self,
        cpu: crate::query_execution::internal_result_cpu::InternalResultCpu,
    ) -> Result<(), StatementError> {
        self.connector_creator
            .set(cpu)
            .map_err(|_| StatementError::Conflict)
    }

    pub(crate) fn validate_original_read_runtime(&self) -> Result<(), StatementError> {
        self.connector_creator
            .get()
            .ok_or(StatementError::NotReady)?;
        Ok(())
    }

    pub(crate) fn connector_creator_cpu(
        &self,
    ) -> Result<crate::query_execution::internal_result_cpu::InternalResultCpu, StatementError>
    {
        self.connector_creator
            .get()
            .cloned()
            .ok_or(StatementError::NotReady)
    }

    /// The runtime this lane's work is admitted onto.
    ///
    /// Statement preparation runs on its own threads, not on this runtime, so
    /// it needs the handle to await anything that reaches the lane.
    pub(crate) const fn runtime(&self) -> &Handle {
        &self.runtime
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    #[tokio::test]
    async fn read_runtime_requires_the_original_connector_creator() {
        let mut supervisor = ConnectorBlockingIoSupervisor::new(Handle::current());
        let missing_creator = matches!(
            supervisor.validate_original_read_runtime(),
            Err(StatementError::NotReady)
        );
        let mut control = novarocks_query::cancellation::deadlines::StatementService::new(
            novarocks_query_admission::AdmissionConfig::default(),
            std::task::Waker::wake,
        )
        .unwrap();
        let config = novarocks_query::cpu::CoordinatorCpuExecutorConfig::new(
            std::num::NonZeroUsize::new(1).unwrap(),
            std::num::NonZeroUsize::new(1).unwrap(),
        );
        let mut creator =
            crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new(
                config,
                &mut control,
            )
            .unwrap();
        supervisor
            .install_connector_creator_cpu(creator.runtime())
            .unwrap();
        let installed = supervisor.validate_original_read_runtime().is_ok();
        supervisor
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        creator
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        control.admission.close();

        assert!(missing_creator);
        assert!(installed);
        control.assert_idle();
    }

    pub(crate) struct OriginalExecutorsFixture {
        dispatcher: novarocks_query::cpu::DispatchExecutorOwner,
        connector: ConnectorBlockingIoSupervisor,
    }

    impl OriginalExecutorsFixture {
        pub(crate) fn dispatcher(&self) -> novarocks_query::cpu::DispatchExecutor {
            self.dispatcher.executor()
        }

        pub(crate) async fn shutdown(&mut self) {
            let deadline = Instant::now() + Duration::from_secs(5);
            self.connector.shutdown_until(deadline).await.unwrap();
            self.dispatcher.shutdown_until(deadline).await.unwrap();
        }
    }

    pub(crate) fn original_executors(
        handle: Handle,
    ) -> (OriginalExecutorsFixture, ConnectorBlockingIoSupervisor) {
        let connector = ConnectorBlockingIoSupervisor::new(handle);
        let supervisor = connector.clone();
        (
            OriginalExecutorsFixture {
                dispatcher: novarocks_query::cpu::DispatchExecutorOwner::new(),
                connector,
            },
            supervisor,
        )
    }

    pub(crate) fn admitted() -> (
        novarocks_query::cancellation::deadlines::StatementService,
        novarocks_query::test_support::AdmittedQuery,
        novarocks_query_results::ResultWindowGrant,
    ) {
        admitted_class(novarocks_query_results::ResultWindowClass::Internal)
    }

    pub(crate) fn admitted_class(
        class: novarocks_query_results::ResultWindowClass,
    ) -> (
        novarocks_query::cancellation::deadlines::StatementService,
        novarocks_query::test_support::AdmittedQuery,
        novarocks_query_results::ResultWindowGrant,
    ) {
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query_admission::AdmissionConfig;
        let control = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake)
            .expect("workload");

        control.admission.open();
        let (root, window) = control.test_window(class);
        (control, root, window)
    }

    pub(crate) fn until(mut predicate: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !predicate() {
            assert!(Instant::now() < deadline, "original owner did not converge");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
