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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use novarocks_coordination_types::ExecutorKind;
use novarocks_failure_types::{FailureFact, FailureProjection};
use novarocks_query::cpu::{ElasticExecutor, ElasticExecutorObservation, ElasticExecutorOwner};
use novarocks_workload_control::{ResultWindowAlias, WorkError, WorkOwner, WorkScope};

use tokio::runtime::Handle;

mod child_admission;
mod io_job;
mod stable_job;
pub(crate) use child_admission::ConnectorBlockingIoAdmission;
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
    Admission(WorkError),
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
    pub(crate) fn admission_refusal(&self) -> Option<&WorkError> {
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

/// One source/call responsibility, derived before dispatch from the original
/// admitted scope. The existing scope-record bound limits these cells; this
/// does not acquire a second business, execution or Connector permit.
pub(crate) struct ConnectorBlockingIoResponsibility(Arc<ResponsibilityCell>);

struct ResponsibilityCell {
    owner: Option<WorkOwner>,
    pending_joins: AtomicUsize,
    _window: Option<ResultWindowAlias>,
}

impl Drop for ResponsibilityCell {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        if *self.pending_joins.get_mut() == 0 {
            // This private child owns no receiver or remote cancellation
            // delivery. Its last backing alias and every original join have
            // exited, so its own pending Cancel is now obsolete.
            owner.complete_after_terminal_cancel_settled();
        } else {
            // An original owner lost before observing its actual job exit
            // has no exit proof. WorkOwner::drop records an orphan, keeping
            // Host drain fail-closed instead of inventing a successful join.
            drop(owner);
        }
    }
}

impl ConnectorBlockingIoResponsibility {
    pub(crate) fn admit(scope: &WorkScope, window: &ResultWindowAlias) -> Result<Self, WorkError> {
        if !window.is_for_scope(scope) {
            return Err(WorkError::Conflict);
        }
        let owner = scope.child_inherited()?;
        let delegated = match window.for_child(&owner.scope()) {
            Ok(window) => window,
            Err(error) => {
                // No call, source or receiver was installed for this child.
                owner.complete_after_terminal_cancel_settled();
                return Err(error);
            }
        };
        Ok(Self(Arc::new(ResponsibilityCell {
            owner: Some(owner),
            pending_joins: AtomicUsize::new(0),
            _window: Some(delegated),
        })))
    }

    pub(crate) fn scope(&self) -> Result<WorkScope, WorkError> {
        self.0
            .owner
            .as_ref()
            .map(WorkOwner::scope)
            .ok_or(WorkError::Released)
    }
    pub(crate) fn window(&self) -> Result<ResultWindowAlias, WorkError> {
        self.0._window.clone().ok_or(WorkError::Released)
    }
    /// Fixed backing alias, retained after all other fields of an enclosing
    /// source/result have been destroyed. It cannot authorize another job.
    pub(crate) fn retain_backing(&self) -> ConnectorBlockingIoBacking {
        ConnectorBlockingIoBacking(Arc::clone(&self.0))
    }

    pub(crate) fn join_pin(&self) -> ConnectorBlockingIoJoinPin {
        ConnectorBlockingIoJoinPin::new(&self.0)
    }
}

#[derive(Clone)]
pub(crate) struct ConnectorBlockingIoBacking(#[allow(dead_code)] Arc<ResponsibilityCell>);

/// Remains in the original header outside the panic-able synchronous apply.
/// Marked joined after observing the original actual exit or after withdrawing
/// and destroying the original input before queue publication.
pub(crate) struct ConnectorBlockingIoJoinPin {
    cell: Arc<ResponsibilityCell>,
    joined: AtomicBool,
}

impl ConnectorBlockingIoJoinPin {
    fn new(cell: &Arc<ResponsibilityCell>) -> Self {
        cell.pending_joins
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .expect("finite original Connector joins cannot overflow");
        Self {
            cell: Arc::clone(cell),
            joined: AtomicBool::new(false),
        }
    }
}

impl Drop for ConnectorBlockingIoJoinPin {
    fn drop(&mut self) {
        if self.joined.load(Ordering::Acquire) {
            let previous = self.cell.pending_joins.fetch_sub(1, Ordering::AcqRel);
            assert!(previous != 0, "original Connector join pin underflow");
        }
    }
}

/// Borrowed access to one original job's fixed primary close-result slot.
/// Installing a cause is not completion: only that job's original join does it.
pub(crate) struct ConnectorSourceCloseResult<'a> {
    failure: &'a Mutex<Option<Arc<novarocks_connector_types::ConnectorError>>>,
    worker_failure: Option<&'a Mutex<Option<novarocks_query::cpu::ExecutorJobFailure>>>,
    source_drop_unproven: Option<&'a AtomicBool>,
}
impl<'a> ConnectorSourceCloseResult<'a> {
    pub(crate) fn new(
        failure: &'a Mutex<Option<Arc<novarocks_connector_types::ConnectorError>>>,
        worker_failure: &'a Mutex<Option<novarocks_query::cpu::ExecutorJobFailure>>,
    ) -> Self {
        Self {
            failure,
            worker_failure: Some(worker_failure),
            source_drop_unproven: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_fixture(
        failure: &'a Mutex<Option<Arc<novarocks_connector_types::ConnectorError>>>,
        worker_failure: &'a Mutex<Option<novarocks_query::cpu::ExecutorJobFailure>>,
        source_drop_unproven: &'a AtomicBool,
    ) -> Self {
        Self {
            failure,
            worker_failure: Some(worker_failure),
            source_drop_unproven: Some(source_drop_unproven),
        }
    }

    pub(crate) fn record_source_drop_panic(&self, original: Box<dyn std::any::Any + Send>) {
        if let Some(unproven) = self.source_drop_unproven {
            unproven.store(true, Ordering::Release);
        }
        self.record_panic(original);
    }
    pub(crate) fn record_panic(&self, original: Box<dyn std::any::Any + Send>) {
        let failure = novarocks_query::cpu::ExecutorJobFailure::panicked(original);
        let rejected = if let Some(slot) = self.worker_failure {
            let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
            if slot.is_none() {
                *slot = Some(failure);
                None
            } else {
                Some(failure)
            }
        } else {
            Some(failure)
        };
        // The same first raw cause is stable before any later foreign Drop.
        drop(rejected);
    }
    pub(crate) fn record_error(&self, error: novarocks_connector_types::ConnectorError) {
        let rejected = {
            let mut first = self
                .failure
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if first.is_none() {
                *first = Some(Arc::new(error));
                None
            } else {
                Some(error)
            }
        };
        // A later opaque cause may itself have a destructor. The primary is
        // already stable; no foreign destructor runs under the result lock.
        drop(rejected);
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
    ) -> Result<(), WorkError> {
        self.connector_creator
            .set(cpu)
            .map_err(|_| WorkError::Conflict)
    }

    pub(crate) fn validate_original_read_runtime(&self) -> Result<(), WorkError> {
        self.connector_creator.get().ok_or(WorkError::NotReady)?;
        Ok(())
    }

    pub(crate) fn connector_creator_cpu(
        &self,
    ) -> Result<crate::query_execution::internal_result_cpu::InternalResultCpu, WorkError> {
        self.connector_creator
            .get()
            .cloned()
            .ok_or(WorkError::NotReady)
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
    use novarocks_workload_control::{WorkClass, WorkRequest};
    use std::time::{Duration, Instant};

    use super::*;

    #[tokio::test]
    async fn read_runtime_requires_the_original_connector_creator() {
        let mut supervisor = ConnectorBlockingIoSupervisor::new(Handle::current());
        let missing_creator = matches!(
            supervisor.validate_original_read_runtime(),
            Err(WorkError::NotReady)
        );
        let mut control = novarocks_workload_control::WorkloadControl::try_new_counted(
            novarocks_workload_control::WorkloadConfig::default(),
        )
        .unwrap();
        let config = novarocks_query::cpu::CoordinatorCpuExecutorConfig::new(
            std::num::NonZeroUsize::new(1).unwrap(),
            std::num::NonZeroUsize::new(1).unwrap(),
        );
        let mut creator =
            crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new(
                config,
                &mut control.owner,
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
        control.owner.close_admission();
        let exited = control.owner.shutdown();
        assert!(missing_creator);
        assert!(installed);
        assert!(exited.is_ok());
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
        novarocks_workload_control::WorkloadControl,
        novarocks_workload_control::RootWork,
        novarocks_workload_control::ResultWindowGrant,
    ) {
        admitted_class(novarocks_workload_control::ResultWindowClass::Internal)
    }

    pub(crate) fn admitted_class(
        class: novarocks_workload_control::ResultWindowClass,
    ) -> (
        novarocks_workload_control::WorkloadControl,
        novarocks_workload_control::RootWork,
        novarocks_workload_control::ResultWindowGrant,
    ) {
        use novarocks_workload_control::{WorkloadConfig, WorkloadControl};
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .expect("workload")
            .owner;

        control.mark_ready().expect("ready");
        let (root, window) = control
            .root_admission()
            .try_begin_root_with_result(WorkRequest::new(WorkClass::Management), class)
            .expect("original admitted work");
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
