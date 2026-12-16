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

//! Isolated, developer-only observation of the original installed BE program.

use super::*;
use crate::established_query_options::query_options_fingerprint;
use crate::worker_task_execution::node_test_support::{factory_from_host, inspect_install};
use novarocks_connector_api::connector::{ResolvedVendedS3Access, StorageAccessRequest};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_execution::runtime::{
    mem_tracker::MemTracker,
    participation_resources::ParticipationResources,
    query_memory::QueryMemoryBinding,
    query_options::QueryOptions,
    task::io::{NoopTaskEventSink, UnavailableExchangeReceiverPort},
};
use novarocks_execution_types::{
    ExchangeTopology, FrozenBytes, ParticipationDomainUpdate, StageId, TaskId,
};
use novarocks_memory::LocalMemoryManager;
use novarocks_proto::novarocks as proto;
use novarocks_worker::{
    ParticipationHost, ReleasedParticipationEvidence, SharedFactsRequest,
    WorkerResultRetainedLimits,
};
use prost::Message;
use std::num::NonZeroUsize;
use std::time::Duration;

struct ClosedPreparationFacts(Arc<ParticipationResources>);

impl TaskParticipationFacts for ClosedPreparationFacts {
    fn query_context(
        &self,
        execution: QueryExecutionId,
    ) -> Result<Arc<ParticipationResources>, HostRejection> {
        assert_eq!(execution, self.0.execution());
        Ok(self.0.clone())
    }

    fn query_options(
        &self,
        execution: QueryExecutionId,
    ) -> Result<EstablishedQueryOptions, HostRejection> {
        assert_eq!(execution, self.0.execution());
        Ok(EstablishedQueryOptions::new(
            Arc::new(QueryOptions {
                pipeline_dop: Some(1),
                ..Default::default()
            }),
            query_options_fingerprint(proto::QueryOptions {
                pipeline_dop: 1,
                ..Default::default()
            }),
            crate::typed_connector_test_support::test_support::operation_identity(),
        ))
    }

    fn runtime_filter_session(
        &self,
        _: QueryExecutionId,
        _: UniqueId,
        expects_bindings: bool,
    ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError> {
        assert!(!expects_bindings);
        Ok(None)
    }

    fn runtime_filter_session_for_bindings(
        &self,
        _: QueryExecutionId,
        _: UniqueId,
        bindings: &BTreeSet<u32>,
    ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError> {
        assert!(bindings.is_empty());
        Ok(None)
    }

    fn runtime_filter_event_sink(
        &self,
        _: QueryExecutionId,
        _: UniqueId,
    ) -> Arc<dyn TaskEventSink> {
        Arc::new(NoopTaskEventSink)
    }

    fn bind_runtime_filter_feedback(
        &self,
        _: QueryExecutionId,
        _: UniqueId,
        _: TaskIdentity,
        _: novarocks_worker::TaskDynamicFilterWriter,
    ) -> bool {
        false
    }

    fn deliver_task_dynamic_filter(
        &self,
        _: QueryExecutionId,
        _: UniqueId,
        _: DomainVersion,
        _: &Arc<dyn CodecOwnedContent>,
    ) -> Result<(), HostRejection> {
        panic!("the closed preparation fixture has no published dynamic filters")
    }

    fn catalog_read_execution(
        &self,
        _: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionReadBinding, novarocks_worker::CatalogExecutionAccessError> {
        Err(
            novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                catalog: handle.clone(),
            },
        )
    }

    fn catalog_write_execution(
        &self,
        _: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionWriteBinding, novarocks_worker::CatalogExecutionAccessError> {
        Err(
            novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                catalog: handle.clone(),
            },
        )
    }

    fn storage_resolver(
        &self,
        _: QueryExecutionId,
    ) -> Result<Arc<dyn ConnectorStorageResolver>, HostRejection> {
        Ok(Arc::new(NoStorage))
    }
}

struct NoStorage;
impl ConnectorStorageResolver for NoStorage {
    fn resolve_vended_s3(
        &self,
        _: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "the closed preparation fixture has no storage",
        ))
    }
}

impl ParticipationHost for ClosedPreparationFacts {
    fn materialize(&self, request: SharedFactsRequest<'_>) -> Result<(), HostRejection> {
        assert_eq!(
            request.participation().query_execution_id(),
            self.0.execution()
        );
        Ok(())
    }

    fn release(&self, _: ParticipationRef) -> ReleasedParticipationEvidence {
        ReleasedParticipationEvidence::none()
    }

    fn advance_shared_domain(
        &self,
        _: ParticipationRef,
        _: &ParticipationDomainUpdate,
    ) -> Result<(), HostRejection> {
        Ok(())
    }
}

pub struct NativePreparationMemoryObservation {
    pub installed: bool,
    pub program: Option<Arc<LocalProgram>>,
    pub refusal: Option<novarocks_execution_types::failure::FailureFact>,
    pub accounted_at_return: i64,
}

/// Runs Worker admission and Native installation for a locally computable
/// package and its exact output topology. The saved Arc is the installed
/// program. The fixture stops the dormant task before submission.
pub fn observe_original_native_preparation(
    binding: &QueryMemoryBinding,
    memory: Arc<LocalMemoryManager>,
    runtime: Arc<ExecutionRuntime>,
    compiler: Arc<dyn CompiledPackageCompiler>,
    package: Vec<u8>,
    topology: ExchangeTopology,
) -> NativePreparationMemoryObservation {
    let queries = crate::rpc_query_context::RpcQueryContextRuntime::new(memory.clone());
    let pool_service = memory.create_service_observation();
    let context = Arc::new(
        ParticipationResources::try_new(
            binding.execution(),
            MemTracker::new_root("native preparation fixture"),
            binding.clone(),
        )
        .unwrap(),
    );
    let facts = Arc::new(ClosedPreparationFacts(context));
    let limits = WorkerResultRetainedLimits::try_new(256 << 20, 4 << 30).unwrap();
    let budget = novarocks_worker::result_buffer::ResultRetainedBudget::new(limits.per_process());
    let health = runtime.execution_health();
    let producer_limits = crate::root_producer_pool::RootProducerLimits::try_new(1, 1, 1024 * 1024)
        .expect("fixture producer limits");
    let data = crate::worker_test_support::test_worker_data_runtime();
    let pool = RootProducerPool::start(
        novarocks_worker::WorkerLocalActivity::with_clock(
            novarocks_execution::runtime::termination::Termination::worker(
                novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
            ),
            Arc::new(novarocks_worker::ProcessMonotonicClock::new()),
        ),
        data.handle().clone(),
        producer_limits,
        &pool_service,
        health.clone(),
        #[cfg(test)]
        budget.clone(),
    )
    .unwrap();
    let completion = TaskCompletionSupervisor::start(data.handle().clone());
    let capabilities = TaskInboundCapabilities::new();
    let mut host = RpcTaskExecutionHost::new(
        compiler,
        queries,
        facts.clone(),
        capabilities.clone(),
        crate::exchange_transmitter::grpc_exchange_transmitter(
            data,
            Duration::from_secs(10),
            capabilities,
            None,
        ),
        crate::task_result_writer::rpc_result_writer(budget.clone(), limits.per_root()),
        budget,
        limits,
        pool,
        Arc::new(UnavailableExchangeReceiverPort),
        Arc::clone(&runtime),
        novarocks_worker::ScanStreamHost::new(
            novarocks_worker::ScanPreparationConfig::default(),
            crate::worker_test_support::test_scan_stream_runtime(),
            memory.create_service_observation(),
        ),
        completion,
    );
    let observed_program = Arc::new(std::sync::OnceLock::new());
    host.test_prepared_program = Some(observed_program.clone());
    let host = Arc::new(host);
    let identity = TaskIdentity::new(
        binding.execution(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let sink_edge_ids = topology.edge_ids().map(|edge| edge.get()).collect();
    let descriptor = TaskDescriptor::try_new(
        identity,
        UniqueId::new(1, 2),
        NonZeroUsize::MIN,
        Vec::new(),
        topology,
    )
    .unwrap();
    let assignment = novarocks_rpc_codec::creation::decode_task_assignment(
        proto::TaskAssignment {
            instance_ordinal: 0,
            initial_scan_ranges: Vec::new(),
            sink_edge_ids,
        },
        &descriptor,
        FieldPath::root("assignment"),
    )
    .unwrap();
    let carrier = FrozenBytes::freeze(
        proto::FrozenFragment {
            package: package.into(),
        }
        .encode_to_vec()
        .into(),
    );
    let observed_outcome = Arc::new(Mutex::new(None));
    let write = observed_outcome.clone();
    let inspecting = host.clone();
    let query = binding.memory_scope().unwrap().query().clone();
    inspect_install(
        host,
        factory_from_host(facts),
        health,
        descriptor,
        TaskCreationInput::new(carrier, Box::new(assignment)),
        None,
        move |original| {
            use novarocks_execution_types::failure::FailureProjection;
            let refusal = original.as_ref().err().map(FailureProjection::failure_fact);
            *write.lock().unwrap() = Some((
                inspecting.task_runtime(identity).is_some(),
                refusal,
                query.accounted_bytes(),
            ));
        },
    );
    let (installed, refusal, accounted_at_return) =
        observed_outcome.lock().unwrap().take().unwrap();
    let program = observed_program.get().cloned();
    NativePreparationMemoryObservation {
        installed,
        program,
        refusal,
        accounted_at_return,
    }
}
