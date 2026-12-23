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

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::sync::Arc;

use crate::exec::pipeline::operator::input_construction::ReceiverInputConstructionStopOwner;

#[cfg(test)]
use crate::runtime::exchange::ExchangeColumnBinding;
use crate::runtime::task::error::{
    LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
};
use crate::runtime::task::io::ResultAbort;
use crate::runtime::task::io::{
    ExchangeReceiverKey, ExchangeReceiverPort, ExchangeReceiverRegistration,
};
#[cfg(test)]
use novarocks_cluster_types::UniqueId;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ResourceKind {
    Result,
    Exchange,
}

impl ResourceKind {
    fn cleanup_failure_detail(self) -> &'static str {
        match self {
            Self::Result => "injected result registration cleanup failure",
            Self::Exchange => "injected exchange registration cleanup failure",
        }
    }
}

#[derive(Debug)]
struct InjectedCleanupFailure(ResourceKind);
impl std::fmt::Display for InjectedCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.cleanup_failure_detail())
    }
}
impl std::error::Error for InjectedCleanupFailure {}
impl novarocks_failure_types::FailureProjection for InjectedCleanupFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            super::ExecutionReason::InjectedCleanupFailure.reason(),
        )
    }
}

#[derive(Clone, Default)]
pub(crate) struct ResourceCleanupFaults {
    failed: std::collections::BTreeSet<ResourceKind>,
}

#[allow(
    dead_code,
    reason = "Cleanup fault injection is retained for fragment lifecycle regression coverage."
)]
impl ResourceCleanupFaults {
    #[cfg(test)]
    pub(crate) fn with_failure(mut self, resource: ResourceKind) -> Self {
        self.failed.insert(resource);
        self
    }

    fn should_fail(&self, resource: ResourceKind) -> bool {
        self.failed.contains(&resource)
    }
}

struct RootResultRegistration {
    session: Arc<dyn crate::runtime::task::io::RootResultSession>,
    active: bool,
    cleanup_should_fail: bool,
}
impl RootResultRegistration {
    fn abort(&mut self, reason: ResultAbort) {
        if self.active {
            self.active = false;
            self.session.abort(reason);
        }
    }
    fn rollback(&mut self) -> super::ExecutionResult<()> {
        self.abort(ResultAbort::PrepareRollback);
        if std::mem::take(&mut self.cleanup_should_fail) {
            return Err(super::ExecutionFailure::from_domain(
                InjectedCleanupFailure(ResourceKind::Result),
            ));
        }
        Ok(())
    }
}
impl Drop for RootResultRegistration {
    fn drop(&mut self) {
        let _ = self.rollback();
    }
}

pub(crate) struct ExchangeRegistration {
    port: Arc<dyn ExchangeReceiverPort>,
    keys: Vec<ExchangeReceiverKey>,
    close_observers: Vec<(
        ExchangeReceiverKey,
        crate::runtime::exchange::ExchangeReceiverCloseObserver,
    )>,
    _close_observer_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    active: bool,
    cleanup_should_fail: bool,
    construction_stop: Option<ReceiverInputConstructionStopOwner>,
}

impl ExchangeRegistration {
    /// Register the program's receivers, already projected for this instance,
    /// under their rollback and terminal-cleanup owner.
    pub(crate) fn acquire_registrations(
        port: Arc<dyn ExchangeReceiverPort>,
        registrations: Vec<ExchangeReceiverRegistration>,
        cleanup_should_fail: bool,
        construction_stop: Option<ReceiverInputConstructionStopOwner>,
    ) -> Result<Option<Self>, LocalTaskLaunchError> {
        if registrations.is_empty() {
            return Ok(None);
        }
        // One fixed observer slot per original receiver. The same admitted
        // input-construction owner pays its actual metadata, not another Work
        // or a copied stream-facts table. Its lifetime outlasts all these pins.
        let first = registrations
            .first()
            .expect("nonempty original receiver set");
        let storage = first
            .creation_factory
            .begin_typed_construction(&first.expected_chunk_schema)
            .map_err(registration_error)?;
        let layout = std::alloc::Layout::array::<(
            ExchangeReceiverKey,
            crate::runtime::exchange::ExchangeReceiverCloseObserver,
        )>(registrations.len())
        .map_err(|_| {
            registration_error(crate::exec::pipeline::operator::ConstructionFailure::from(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            ))
        })?;
        storage.request(layout).map_err(registration_error)?;
        let mut close_observers = Vec::new();
        close_observers
            .try_reserve_exact(registrations.len())
            .map_err(|source| {
                registration_error(super::ExecutionFailure::from_domain(
                    novarocks_functions::allocation_failure::AllocationRefusal::new(
                        "reserve original exchange close observers",
                        source,
                    ),
                ))
            })?;
        if close_observers.capacity() > registrations.len() {
            return Err(registration_error(
                crate::exec::pipeline::operator::ConstructionFailure::InvalidSource(
                    "exchange observer metadata exceeds its admitted layout".into(),
                ),
            ));
        }
        let mut registration = Self {
            port,
            keys: Vec::with_capacity(registrations.len()),
            close_observers,
            _close_observer_storage: storage.storage_lifetime(),
            active: true,
            cleanup_should_fail,
            construction_stop,
        };
        for entry in registrations {
            let key = entry.key;
            let observer = match registration.port.register_with_close_observer(entry) {
                Ok(observer) => observer,
                Err(error) => {
                    let diagnostics = registration.rollback().err().into_iter().collect();
                    return Err(registration_error(error).with_cleanup_diagnostics(diagnostics));
                }
            };
            registration.keys.push(key);
            registration.close_observers.push((key, observer));
        }
        Ok(Some(registration))
    }

    fn rollback(&mut self) -> super::ExecutionResult<()> {
        self.stop_construction(novarocks_functions::KernelFailure::Cancelled.into());
        if self.active {
            for key in self.keys.drain(..).rev() {
                self.port.cancel(key);
            }
            self.active = false;
        }
        if self.cleanup_should_fail {
            self.cleanup_should_fail = false;
            return Err(super::ExecutionFailure::from_domain(
                InjectedCleanupFailure(ResourceKind::Exchange),
            ));
        }
        Ok(())
    }

    fn finish_success(&mut self) {
        self.stop_construction(novarocks_functions::KernelFailure::Cancelled.into());
        if self.active {
            for key in self.keys.drain(..).rev() {
                self.port.remove(key);
            }
            self.active = false;
        }
        self.cleanup_should_fail = false;
    }

    fn finish_cancelled(&mut self, failed: bool) {
        self.stop_construction(novarocks_functions::KernelFailure::Cancelled.into());
        if self.active {
            for key in self.keys.drain(..).rev() {
                if failed {
                    self.port.cancel_failed(key);
                } else {
                    self.port.cancel(key);
                }
            }
            self.active = false;
        }
        self.cleanup_should_fail = false;
    }

    fn stop_construction(&self, cause: super::ExecutionFailure) {
        if let Some(stop) = &self.construction_stop {
            stop.stop(cause);
        }
    }
}

impl Drop for ExchangeRegistration {
    fn drop(&mut self) {
        let _ = self.rollback();
    }
}

/// The original receiver registration, moved to its application's retirement gate.
///
/// Dropping an uncompleted or rolled-back task cancels its original receivers.
/// A raw successful terminal fact selects the original success removal instead.
/// This capability is deliberately not cloneable.
pub struct ExchangeReceiverRetirement {
    registration: ExchangeRegistration,
    disposition: ExchangeRetirementDisposition,
}

#[derive(Clone, Copy)]
enum ExchangeRetirementDisposition {
    Cancel,
    Fail,
    Remove,
}

impl ExchangeReceiverRetirement {
    /// Read this exact original registration, including after kernel cancel
    /// removed its route. These facts never authorize normal close by themselves.
    pub fn stream_close_facts(
        &self,
        key: ExchangeReceiverKey,
        expected: &[novarocks_execution_types::ExchangeStreamIdentity],
    ) -> Result<
        Vec<novarocks_execution_types::ExchangeStreamClose>,
        crate::runtime::exchange::ExchangeFailure,
    > {
        let observer = self
            .registration
            .close_observers
            .iter()
            .find(|(actual, _)| *actual == key)
            .map(|(_, observer)| observer)
            .ok_or_else(crate::runtime::exchange::ExchangeFailure::receiver_unavailable)?;
        observer.stream_close_facts(expected)
    }
    /// Record the kernel's fact before publishing task convergence. This does
    /// not remove or cancel a receiver; the application's gate still owns that.
    pub fn record_terminal(&mut self, fact: &super::LocalTaskTerminalFact) {
        self.disposition = match fact.outcome() {
            super::LocalTaskOutcome::Succeeded => ExchangeRetirementDisposition::Remove,
            super::LocalTaskOutcome::Failed(error) => {
                if self.registration.construction_stop.is_some() {
                    self.stop_construction(error.cause().clone());
                }
                ExchangeRetirementDisposition::Fail
            }
            super::LocalTaskOutcome::Cancelled { .. } => ExchangeRetirementDisposition::Cancel,
        };
    }

    /// The application fenced the original exact route before taking this
    /// ownership, including when a NodeExecution abort stopped the Task.
    pub fn record_failure_stop(&mut self) {
        self.disposition = ExchangeRetirementDisposition::Fail;
    }

    /// Stop construction on a real failure or abort without retiring ingress.
    pub fn stop_construction(&self, cause: super::ExecutionFailure) {
        self.registration.stop_construction(cause);
    }

    /// Move the unique live source owner after the application has fenced
    /// actual ingress borrowers. This is metadata transfer only: it neither
    /// closes the signal nor destroys a source or registration. The original
    /// supervised host must call close_after_ingress and dispose the returned
    /// source outside that fence and all other dependency locks. Keys and the
    /// original success/cancellation disposition remain with this registration.
    pub fn take_construction_stop(&mut self) -> Option<ReceiverInputConstructionStopOwner> {
        self.registration.construction_stop.take()
    }

    /// Retire synchronously while the caller holds its original inbound gate.
    pub fn retire(self) {
        drop(self);
    }
}

impl Drop for ExchangeReceiverRetirement {
    fn drop(&mut self) {
        match self.disposition {
            ExchangeRetirementDisposition::Remove => self.registration.finish_success(),
            ExchangeRetirementDisposition::Cancel => self.registration.finish_cancelled(false),
            ExchangeRetirementDisposition::Fail => self.registration.finish_cancelled(true),
        }
    }
}

pub(crate) struct LocalTaskResources {
    exchange_receiver_port: Option<Arc<dyn ExchangeReceiverPort>>,
    root_result: Option<RootResultRegistration>,
    exchange: Option<ExchangeRegistration>,
    cleanup_faults: ResourceCleanupFaults,
    query_task: Option<crate::runtime::node_execution_resources::NodeExecutionTaskGuard>,
}

impl LocalTaskResources {
    pub(crate) fn new(
        exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
        cleanup_faults: ResourceCleanupFaults,
    ) -> Self {
        Self {
            exchange_receiver_port: Some(exchange_receiver_port),
            root_result: None,
            exchange: None,
            cleanup_faults,
            query_task: None,
        }
    }

    pub(crate) fn hold_query_task(
        &mut self,
        guard: Option<crate::runtime::node_execution_resources::NodeExecutionTaskGuard>,
    ) {
        assert!(
            self.query_task.is_none(),
            "one original query Task resource guard"
        );
        self.query_task = guard;
    }

    pub(crate) fn acquire_root_result_for_static(
        &mut self,
        sink: Option<&novarocks_local_program::StaticSinkProgram>,
        session: Option<Arc<dyn crate::runtime::task::io::RootResultSession>>,
        identity: Option<novarocks_execution_types::TaskIdentity>,
    ) -> Result<(), LocalTaskLaunchError> {
        let Some(novarocks_local_program::StaticSinkProgram::RootResult(contract)) = sink else {
            if let Some(session) = session {
                session.abort(ResultAbort::PrepareRollback);
                return Err(root_registration_contract(
                    "bounded root session supplied for a different sink",
                ));
            }
            if matches!(
                sink,
                Some(novarocks_local_program::StaticSinkProgram::Result)
            ) {
                return Err(root_registration_contract(
                    "result sink requires a frozen Root output contract",
                ));
            }
            return Ok(());
        };
        let session = session.ok_or_else(|| {
            root_registration_contract("frozen bounded root requires its host-owned session")
        })?;
        if Some(session.spec().task) != identity
            || session.spec().contract.as_ref() != contract.as_ref()
        {
            session.abort(ResultAbort::PrepareRollback);
            return Err(root_registration_contract(
                "bounded root session disagrees with exact task or frozen contract",
            ));
        }
        self.root_result = Some(RootResultRegistration {
            session,
            active: true,
            cleanup_should_fail: self.cleanup_faults.should_fail(ResourceKind::Result),
        });
        Ok(())
    }
    pub(crate) fn root_result_session(
        &self,
    ) -> Option<Arc<dyn crate::runtime::task::io::RootResultSession>> {
        self.root_result
            .as_ref()
            .map(|root| Arc::clone(&root.session))
    }

    pub(crate) fn acquire_compiled_exchange(
        &mut self,
        registrations: Vec<ExchangeReceiverRegistration>,
        construction_stop: Option<ReceiverInputConstructionStopOwner>,
    ) -> Result<(), LocalTaskLaunchError> {
        self.exchange = ExchangeRegistration::acquire_registrations(
            Arc::clone(
                self.exchange_receiver_port
                    .as_ref()
                    .expect("preparing receiver factory"),
            ),
            registrations,
            self.cleanup_faults.should_fail(ResourceKind::Exchange),
            construction_stop,
        )?;
        Ok(())
    }

    pub(crate) fn take_exchange_retirement(&mut self) -> Option<ExchangeReceiverRetirement> {
        self.exchange
            .take()
            .map(|registration| ExchangeReceiverRetirement {
                registration,
                disposition: ExchangeRetirementDisposition::Cancel,
            })
    }

    pub(crate) fn interrupt(&mut self, reason: &str) {
        if let Some(root) = self.root_result.as_mut() {
            root.abort(ResultAbort::Cancelled(reason.to_owned()));
        }
    }

    /// The execution job owns every remaining registration. A receiver
    /// transferred to the inbound gate is absent here until that gate retires.
    pub(crate) fn retire(&mut self, outcome: &super::LocalTaskOutcome) {
        use super::LocalTaskOutcome;
        if let Some(mut root) = self.root_result.take() {
            match outcome {
                LocalTaskOutcome::Succeeded => root.active = false,
                LocalTaskOutcome::Failed(error) => {
                    root.abort(ResultAbort::Failed(error.to_string()))
                }
                LocalTaskOutcome::Cancelled { reason } => {
                    root.abort(ResultAbort::Cancelled(reason.detail().to_owned()))
                }
            }
        }
        if let Some(mut exchange) = self.exchange.take() {
            match outcome {
                LocalTaskOutcome::Succeeded => exchange.finish_success(),
                LocalTaskOutcome::Failed(_) => exchange.finish_cancelled(true),
                LocalTaskOutcome::Cancelled { .. } => exchange.finish_cancelled(false),
            }
        }
        drop(self.exchange_receiver_port.take());
        drop(self.query_task.take());
    }

    pub(crate) fn rollback(&mut self) -> Vec<super::ExecutionFailure> {
        let mut diagnostics = Vec::new();
        if let Some(mut root) = self.root_result.take()
            && let Err(error) = root.rollback()
        {
            diagnostics.push(error);
        }
        if let Some(mut exchange) = self.exchange.take()
            && let Err(error) = exchange.rollback()
        {
            diagnostics.push(error);
        }
        diagnostics
    }
}

impl Drop for LocalTaskResources {
    fn drop(&mut self) {
        let _ = self.rollback();
    }
}

fn root_registration_contract(detail: &'static str) -> LocalTaskLaunchError {
    use crate::exec::fragment::error::{
        FragmentBindingError, FragmentBindingErrorKind, FragmentBindingTarget,
    };
    registration_error(FragmentBindingError::new(
        FragmentBindingTarget::Sink,
        FragmentBindingErrorKind::InvalidAssignment,
        detail,
    ))
}

fn registration_error(
    cause: impl Into<crate::runtime::task::ExecutionFailure>,
) -> LocalTaskLaunchError {
    LocalTaskLaunchError::from_failure(
        LocalTaskLaunchStage::Register,
        LocalTaskLaunchErrorKind::ResourceUnavailable,
        cause.into(),
    )
}

#[cfg(test)]
mod receiver_construction_tests {
    use super::*;
    use crate::exec::chunk::{ChunkSchemaRef, typed_fixture};
    use crate::exec::pipeline::operator::input_construction::{
        try_receiver_input_construction_factory, try_runtime_input_construction_factory,
    };
    use crate::exec::pipeline::operator::{ConstructionFailure, InputConstructionFactory};
    use crate::runtime::execution_runtime::test_execution_runtime;
    use crate::runtime::runtime_state::RuntimeErrorState;
    use crate::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort;
    use crate::runtime::task::{
        ExecutionFailure, LocalTaskExecutionError, LocalTaskExecutionErrorKind, LocalTaskOutcome,
        LocalTaskTerminalFact, TaskCancelDetail,
    };
    use novarocks_execution_types::QueryId;

    fn typed_schema(factory: &dyn InputConstructionFactory) -> ChunkSchemaRef {
        let declaration =
            typed_fixture::layout(Arc::new(arrow::datatypes::Schema::empty()), &[], &[]);
        factory.create_compiled_chunk_schema(&declaration).unwrap()
    }

    fn entry(
        key: ExchangeReceiverKey,
        schema: &ChunkSchemaRef,
        factory: &Arc<dyn InputConstructionFactory>,
    ) -> ExchangeReceiverRegistration {
        ExchangeReceiverRegistration {
            key,
            expected_senders: 1,
            wire_chunk_schema: schema.clone(),
            expected_chunk_schema: schema.clone(),
            column_binding: ExchangeColumnBinding::Positional,
            creation_factory: factory.clone(),
        }
    }

    // A duplicate is the real registry's supported refusal, not a fabricated
    // register failure. Protect prefix rollback and original primary/secondary
    // diagnostics using exact typed creators and independent existing keys.
    // This owner-local fixture needs no service, controller or timing gate.
    #[test]
    fn receiver_construction_registration_duplicate_rolls_back_only_its_successful_prefix() {
        for has_prefix in [false, true] {
            let runtime = test_execution_runtime();
            let port: Arc<dyn ExchangeReceiverPort> =
                Arc::new(ExecutionRuntimeExchangeReceiverPort::new(runtime));
            let existing_tracker = LayoutProbe::new("existing receiver declarations");
            existing_tracker.reject_above(1024 * 1024);
            let existing_factory = try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                existing_tracker.clone(),
                Arc::new(RuntimeErrorState::default()),
            )
            .unwrap();
            let existing_schema = typed_schema(existing_factory.as_ref());
            let task = crate::runtime::exchange::test_task();
            let prefix = ExchangeReceiverKey { task, node_id: 1 };
            let conflict = ExchangeReceiverKey { task, node_id: 2 };
            let sibling = ExchangeReceiverKey { task, node_id: 3 };
            port.register(entry(conflict, &existing_schema, &existing_factory))
                .unwrap();
            port.register(entry(sibling, &existing_schema, &existing_factory))
                .unwrap();
            let before_conflict = port.snapshot(conflict).unwrap();
            let before_sibling = port.snapshot(sibling).unwrap();

            let tracker = LayoutProbe::new("candidate receiver declarations");
            tracker.reject_above(1024 * 1024);
            let (factory, stop) = try_receiver_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                tracker.clone(),
                Arc::new(RuntimeErrorState::default()),
            )
            .unwrap();
            let schema = typed_schema(factory.as_ref());
            let mut registrations = Vec::new();
            if has_prefix {
                registrations.push(entry(prefix, &schema, &factory));
            }
            registrations.push(entry(conflict, &schema, &factory));
            let result = ExchangeRegistration::acquire_registrations(
                port.clone(),
                registrations,
                has_prefix,
                Some(stop),
            );
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("the original registry must refuse its already registered key"),
            };
            assert_eq!(error.stage(), LocalTaskLaunchStage::Register);
            // Launch kind records the acquisition phase; the actual registry
            // author, not this coarse envelope, owns semantic classification.
            assert_eq!(error.kind(), LocalTaskLaunchErrorKind::ResourceUnavailable);
            let fact = novarocks_failure_types::FailureProjection::failure_fact(error.cause());
            assert_eq!(
                fact.class(),
                novarocks_failure_types::FailureClass::Invariant
            );
            assert_eq!(
                fact.reason().domain(),
                novarocks_failure_types::domain::EXCHANGE.get()
            );
            assert_eq!(fact.reason().code(), 100);
            assert_eq!(
                error.detail(),
                format!(
                    "exchange receiver already registered: task={} node_id=2",
                    task,
                )
            );
            if has_prefix {
                assert_eq!(
                    error
                        .cleanup_diagnostics()
                        .iter()
                        .map(|cause| cause.detail())
                        .collect::<Vec<_>>(),
                    &["injected exchange registration cleanup failure"]
                );
                assert!(port.snapshot(prefix).is_none());
                let refused = match port.receiver_pin(prefix, 1) {
                    Err(error) => error,
                    Ok(_) => panic!("the cancelled prefix cannot acquire a receiver handle"),
                };
                let fact = novarocks_failure_types::FailureProjection::failure_fact(&refused);
                assert_eq!(fact.class(), novarocks_failure_types::FailureClass::Control);
                assert_eq!(fact.reason().code(), 102);
            } else {
                assert!(error.cleanup_diagnostics().is_empty());
            }
            for (key, before) in [(conflict, before_conflict), (sibling, before_sibling)] {
                let after = port
                    .snapshot(key)
                    .expect("a preexisting receiver must survive another owner's rollback");
                assert_eq!(after.expected_senders, before.expected_senders);
                assert_eq!(after.finished_senders, before.finished_senders);
                assert_eq!(after.queued_chunks, before.queued_chunks);
                assert_eq!(after.queued_rows, before.queued_rows);
                assert_eq!(after.canceled, before.canceled);
                assert!(!after.canceled);
                assert!(port.receiver_pin(key, 1).is_ok());
            }
            let cancelled: ExecutionFailure = novarocks_functions::KernelFailure::Cancelled.into();
            assert_eq!(
                factory.observe_input_work(0).unwrap_err(),
                ConstructionFailure::Caller(Box::new(cancelled))
            );
            drop(schema);
            drop(factory);
            assert_eq!(
                tracker.current(),
                0,
                "the refused owner's actual creator aliases have exited"
            );
            port.remove(conflict);
            port.remove(sibling);
            drop(existing_schema);
            drop(existing_factory);
            assert_eq!(existing_tracker.current(), 0);
        }
    }

    // Raw cancellation includes normal Quiesce and cannot end DATA creation;
    // an originating failure must carry its exact typed cause immediately.
    // The real registration remains installed until the original guard retires.
    #[test]
    fn receiver_construction_retirement_preserves_raw_cancel_and_original_failed_cause() {
        for failed in [false, true] {
            let runtime = test_execution_runtime();
            let port: Arc<dyn ExchangeReceiverPort> =
                Arc::new(ExecutionRuntimeExchangeReceiverPort::new(runtime));
            let tracker = LayoutProbe::new("receiver terminal control");
            tracker.reject_above(1024 * 1024);
            let (factory, stop) = try_receiver_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                tracker.clone(),
                Arc::new(RuntimeErrorState::default()),
            )
            .unwrap();
            let schema = typed_schema(factory.as_ref());
            let instance = UniqueId::new(85_101, i64::from(failed));
            let task = crate::runtime::exchange::test_task();
            let key = ExchangeReceiverKey { task, node_id: 1 };
            let registration = ExchangeRegistration::acquire_registrations(
                port.clone(),
                vec![entry(key, &schema, &factory)],
                false,
                Some(stop),
            )
            .unwrap()
            .unwrap();
            let mut retirement = ExchangeReceiverRetirement {
                registration,
                disposition: ExchangeRetirementDisposition::Cancel,
            };
            let original: ExecutionFailure =
                novarocks_functions::KernelFailure::DeadlineExceeded.into();
            let outcome = if failed {
                LocalTaskOutcome::Failed(LocalTaskExecutionError::from_failure(
                    LocalTaskExecutionErrorKind::Pipeline,
                    original.clone(),
                ))
            } else {
                LocalTaskOutcome::Cancelled {
                    reason: TaskCancelDetail::new("normal quiesce"),
                }
            };
            retirement.record_terminal(&LocalTaskTerminalFact::new(
                QueryId::new(85_100, 1),
                instance,
                outcome,
                None,
            ));
            if failed {
                assert_eq!(
                    factory.observe_input_work(1).unwrap_err(),
                    ConstructionFailure::Caller(Box::new(original.clone()))
                );
            } else {
                factory.observe_input_work(1).unwrap();
            }
            assert!(
                port.snapshot(key).is_some(),
                "a terminal fact alone cannot delete ingress"
            );
            retirement.retire();
            assert!(port.snapshot(key).is_none());
            let stopped = if failed {
                original
            } else {
                novarocks_functions::KernelFailure::Cancelled.into()
            };
            assert_eq!(
                factory.observe_input_work(1).unwrap_err(),
                ConstructionFailure::Caller(Box::new(stopped))
            );
            drop(schema);
            drop(factory);
            assert_eq!(tracker.current(), 0);
        }
    }

    #[test]
    fn receiver_source_owner_moves_without_retiring_registration_or_its_original_cause() {
        use novarocks_failure_types::FailureProjection;
        use std::sync::{
            Weak,
            atomic::{AtomicUsize, Ordering},
        };
        struct Source {
            factory: Weak<dyn InputConstructionFactory>,
            drops: Arc<AtomicUsize>,
        }
        impl std::fmt::Debug for Source {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("original receiver retirement source")
            }
        }
        impl std::fmt::Display for Source {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                std::fmt::Debug::fmt(self, f)
            }
        }
        impl std::error::Error for Source {}
        impl novarocks_failure_types::FailureProjection for Source {
            fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
                novarocks_functions::KernelFailure::ResourceExhausted.failure_fact()
            }
        }
        impl Drop for Source {
            fn drop(&mut self) {
                let factory = self
                    .factory
                    .upgrade()
                    .expect("the metadata alias remains live");
                let ConstructionFailure::Caller(error) = factory.observe_input_work(1).unwrap_err()
                else {
                    panic!("closed metadata keeps its typed stop observation")
                };
                assert_eq!(
                    error.failure_fact().evidence(),
                    novarocks_failure_types::FailureEvidence::StopObservation
                );
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
        let runtime = test_execution_runtime();
        let port: Arc<dyn ExchangeReceiverPort> =
            Arc::new(ExecutionRuntimeExchangeReceiverPort::new(runtime));
        let tracker = LayoutProbe::new("receiver detached source");
        tracker.reject_above(1024 * 1024);
        let (factory, stop) = try_receiver_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap();
        let schema = typed_schema(factory.as_ref());
        let key = ExchangeReceiverKey {
            task: crate::runtime::exchange::test_task(),
            node_id: 1,
        };
        let registration = ExchangeRegistration::acquire_registrations(
            port.clone(),
            vec![entry(key, &schema, &factory)],
            false,
            Some(stop),
        )
        .unwrap()
        .unwrap();
        let mut retirement = ExchangeReceiverRetirement {
            registration,
            disposition: ExchangeRetirementDisposition::Cancel,
        };
        let drops = Arc::new(AtomicUsize::new(0));
        let original = ExecutionFailure::from_domain(Source {
            factory: Arc::downgrade(&factory),
            drops: drops.clone(),
        });
        let early_alias = original.clone();
        retirement.record_terminal(&LocalTaskTerminalFact::new(
            QueryId::new(85_102, 1),
            UniqueId::new(85_102, 1),
            LocalTaskOutcome::Failed(LocalTaskExecutionError::from_failure(
                LocalTaskExecutionErrorKind::Pipeline,
                original.clone(),
            )),
            None,
        ));
        let owner = retirement.take_construction_stop().unwrap();
        assert!(retirement.take_construction_stop().is_none());
        assert_eq!(retirement.registration.keys, vec![key]);
        assert!(retirement.registration.active);
        assert!(port.snapshot(key).is_some());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        let detached = owner.close_after_ingress().unwrap();
        assert!(detached.same_occurrence(&original));
        assert!(factory.observe_input_work(1).is_err());
        drop(detached);
        drop(original);
        assert_eq!(
            drops.load(Ordering::SeqCst),
            0,
            "the real early source alias remains"
        );
        drop(early_alias);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(
            port.snapshot(key).is_some(),
            "source disposal does not remove ingress"
        );
        retirement.retire();
        assert!(port.snapshot(key).is_none());
        assert!(factory.observe_input_work(1).is_err());
        drop(schema);
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn taking_receiver_source_owner_preserves_original_success_disposition() {
        let runtime = test_execution_runtime();
        let port: Arc<dyn ExchangeReceiverPort> =
            Arc::new(ExecutionRuntimeExchangeReceiverPort::new(runtime));
        let tracker = LayoutProbe::new("successful receiver detached source");
        tracker.reject_above(1024 * 1024);
        let (factory, stop) = try_receiver_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap();
        let schema = typed_schema(factory.as_ref());
        let key = ExchangeReceiverKey {
            task: crate::runtime::exchange::test_task(),
            node_id: 1,
        };
        let registration = ExchangeRegistration::acquire_registrations(
            port.clone(),
            vec![entry(key, &schema, &factory)],
            false,
            Some(stop),
        )
        .unwrap()
        .unwrap();
        let mut retirement = ExchangeReceiverRetirement {
            registration,
            disposition: ExchangeRetirementDisposition::Cancel,
        };
        retirement.record_terminal(&LocalTaskTerminalFact::new(
            QueryId::new(85_102, 2),
            UniqueId::new(85_102, 2),
            LocalTaskOutcome::Succeeded,
            None,
        ));
        let owner = retirement.take_construction_stop().unwrap();
        assert!(matches!(
            retirement.disposition,
            ExchangeRetirementDisposition::Remove
        ));
        assert_eq!(retirement.registration.keys, vec![key]);
        assert!(owner.close_after_ingress().is_none());
        assert!(port.snapshot(key).is_some());
        retirement.retire();
        assert!(port.snapshot(key).is_none());
        assert!(factory.observe_input_work(1).is_err());
        drop(schema);
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }
}
