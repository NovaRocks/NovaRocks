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

use crate::runtime::exchange::{EndpointClose, ExchangeReceiveEndpoint};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ResourceKind {
    Exchange,
}

impl ResourceKind {
    fn cleanup_failure_detail(self) -> &'static str {
        match self {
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

/// The receive endpoints of one Task's inputs, closed by its execution job.
///
/// Dropping them unclosed stops them as a failure: nothing decided that their
/// Task ended normally.
pub struct TaskExchangeEndpoints {
    endpoints: Box<[Arc<ExchangeReceiveEndpoint>]>,
    /// Taken by the close.
    construction: Option<ReceiverInputConstructionStopOwner>,
}

impl TaskExchangeEndpoints {
    pub(crate) fn new(
        endpoints: Vec<Arc<ExchangeReceiveEndpoint>>,
        construction: ReceiverInputConstructionStopOwner,
    ) -> Self {
        Self {
            endpoints: endpoints.into_boxed_slice(),
            construction: Some(construction),
        }
    }

    pub fn endpoints(&self) -> &[Arc<ExchangeReceiveEndpoint>] {
        &self.endpoints
    }

    /// Interrupt decoding on a failure or abort without closing the inputs.
    pub fn stop_construction(&self, cause: super::ExecutionFailure) {
        if let Some(construction) = &self.construction {
            construction.stop(cause);
        }
    }

    /// Close every input. This destroys queued data and decode material, so it
    /// belongs in the job's blocking cleanup, after the source operators left.
    pub fn close(mut self, how: EndpointClose) {
        self.shut(how);
    }

    fn shut(&mut self, how: EndpointClose) {
        for endpoint in std::mem::take(&mut self.endpoints) {
            endpoint.shut(how);
        }
        if let Some(construction) = self.construction.take() {
            drop(construction.close_after_ingress());
        }
    }
}

impl Drop for TaskExchangeEndpoints {
    fn drop(&mut self) {
        self.shut(EndpointClose::FailureStop);
    }
}

pub(crate) struct LocalTaskResources {
    exchange: Option<TaskExchangeEndpoints>,
    cleanup_faults: ResourceCleanupFaults,
    query_task: Option<crate::runtime::node_execution_resources::NodeExecutionTaskGuard>,
}

impl LocalTaskResources {
    pub(crate) fn new(cleanup_faults: ResourceCleanupFaults) -> Self {
        Self {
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

    pub(crate) fn hold_exchange(&mut self, endpoints: TaskExchangeEndpoints) {
        self.exchange = Some(endpoints);
    }

    pub(crate) fn take_exchange_endpoints(&mut self) -> Option<TaskExchangeEndpoints> {
        self.exchange.take()
    }

    /// The execution job owns every remaining resource. Endpoints it took are
    /// absent here; the job closes them itself.
    pub(crate) fn retire(&mut self, outcome: &super::LocalTaskOutcome) {
        use super::LocalTaskOutcome;
        if let Some(exchange) = self.exchange.take() {
            exchange.close(match outcome {
                LocalTaskOutcome::Failed(_) => EndpointClose::FailureStop,
                LocalTaskOutcome::Succeeded | LocalTaskOutcome::Cancelled { .. } => {
                    EndpointClose::Normal
                }
            });
        }
        drop(self.query_task.take());
    }

    pub(crate) fn rollback(&mut self) -> Vec<super::ExecutionFailure> {
        let mut diagnostics = Vec::new();
        if let Some(exchange) = self.exchange.take() {
            exchange.close(EndpointClose::FailureStop);
            if self.cleanup_faults.should_fail(ResourceKind::Exchange) {
                diagnostics.push(super::ExecutionFailure::from_domain(
                    InjectedCleanupFailure(ResourceKind::Exchange),
                ));
            }
        }
        diagnostics
    }
}

impl Drop for LocalTaskResources {
    fn drop(&mut self) {
        let _ = self.rollback();
    }
}

#[cfg(test)]
mod receiver_construction_tests {
    use super::*;
    use crate::exec::pipeline::operator::input_construction::try_receiver_input_construction_factory;
    use crate::exec::pipeline::operator::{ConstructionFailure, InputConstructionFactory};
    use crate::runtime::exchange::{ExchangeEndpointFactory, endpoint::fixture};
    use crate::runtime::runtime_state::RuntimeErrorState;
    use crate::runtime::task::ExecutionFailure;
    use novarocks_failure_types::FailureProjection;

    fn endpoints(
        tracker: &Arc<LayoutProbe>,
    ) -> (TaskExchangeEndpoints, Arc<dyn InputConstructionFactory>) {
        tracker.reject_above(1024 * 1024);
        let (factory, stop) = try_receiver_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap();
        let (mut input, _) = fixture::input(crate::runtime::exchange::test_task(), 1, 1);
        input.creation_factory = factory.clone();
        let endpoint = ExchangeEndpointFactory::default().create(input).unwrap();
        (TaskExchangeEndpoints::new(vec![endpoint], stop), factory)
    }

    // A normal quiesce cannot end the construction of data the Task may still
    // read, while an originating failure must reach the decoder with its cause.
    // The endpoint itself stays open until the job closes it.
    #[test]
    fn inputs_keep_decoding_until_their_close_or_the_original_failure() {
        for failed in [false, true] {
            let tracker = LayoutProbe::new("receiver terminal control");
            let (inputs, factory) = endpoints(&tracker);
            let endpoint = inputs.endpoints()[0].clone();
            let original: ExecutionFailure =
                novarocks_functions::KernelFailure::DeadlineExceeded.into();
            if failed {
                inputs.stop_construction(original.clone());
                assert_eq!(
                    factory.observe_input_work(1).unwrap_err(),
                    ConstructionFailure::Caller(Box::new(original.clone()))
                );
            } else {
                factory.observe_input_work(1).unwrap();
            }
            assert!(endpoint.consumer().is_ok(), "only a close ends the input");
            inputs.close(if failed {
                EndpointClose::FailureStop
            } else {
                EndpointClose::Normal
            });
            assert_eq!(endpoint.is_normally_closed(), !failed);
            assert!(endpoint.consumer().is_err());
            let ConstructionFailure::Caller(stopped) = factory.observe_input_work(1).unwrap_err()
            else {
                panic!("a closed input stops its decoder with a typed cause")
            };
            assert_eq!(
                stopped.failure_fact().evidence(),
                novarocks_failure_types::FailureEvidence::StopObservation
            );
            drop(factory);
            assert_eq!(
                tracker.current(),
                0,
                "a closed endpoint holds no decode material"
            );
        }
    }

    #[test]
    fn the_original_failure_exits_only_after_every_input_closed() {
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
                f.write_str("original receiver stop source")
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
        let tracker = LayoutProbe::new("receiver stop source");
        let (inputs, factory) = endpoints(&tracker);
        let endpoint = inputs.endpoints()[0].clone();
        let drops = Arc::new(AtomicUsize::new(0));
        inputs.stop_construction(ExecutionFailure::from_domain(Source {
            factory: Arc::downgrade(&factory),
            drops: drops.clone(),
        }));
        assert!(endpoint.consumer().is_ok());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        inputs.close(EndpointClose::FailureStop);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(factory.observe_input_work(1).is_err());
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }
}
