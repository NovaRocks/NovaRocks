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

use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use std::sync::Arc;

struct PlanControl;

impl novarocks_scalar_types::PureCompileControl for PlanControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        Ok(())
    }
}

pub(super) fn encode_singleton_stream(
    candidate: &novarocks_physical_plan::FragmentPackage,
    execution: novarocks_execution_types::QueryExecutionId,
) -> (Vec<u8>, novarocks_execution_types::ExchangeTopology) {
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::task_execution::descriptor::{
        DataStreamPartitionType, ExchangeDestination, ExchangeEdge, ExchangeTopology,
        RuntimeEndpoint,
    };
    use novarocks_execution_types::{ExchangeEdgeId, FragmentNodeId, TaskIdentity};
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_physical_plan::Distribution;
    use novarocks_plan_codec::physical_package_v2::encode_fragment_package;
    use prost::Message;

    let [cut] = candidate.cuts().outbound.as_ref() else {
        panic!("the original SQL fragment must have one output cut");
    };
    assert_eq!(cut.partitioning.source, Distribution::Singleton);
    let destination_node = FragmentNodeId::new(i32::try_from(cut.destination_node.get()).unwrap());
    let destination = ExchangeDestination::new(
        TaskIdentity::new(
            execution,
            StageId::new(2).unwrap(),
            TaskId::new(2).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        UniqueId::new(1, 3),
        RuntimeEndpoint::new("127.0.0.1", 1).unwrap(),
        destination_node,
    );
    let edge = ExchangeEdge::try_new(
        ExchangeEdgeId::new(1).unwrap(),
        destination_node,
        DataStreamPartitionType::Unpartitioned,
        vec![destination],
        0,
        std::num::NonZeroU32::MIN,
    )
    .unwrap();
    let topology = ExchangeTopology::try_new(vec![edge], vec![]).unwrap();
    let bytes = encode_fragment_package(candidate, &PlanControl)
        .unwrap()
        .encode_to_vec();
    (bytes, topology)
}

pub(super) fn observe_preparation(
    binding: &QueryMemoryBinding,
    memory: Arc<novarocks_memory::LocalMemoryManager>,
    package: Vec<u8>,
    topology: novarocks_execution_types::ExchangeTopology,
    runtime: Arc<novarocks_execution::runtime::execution_runtime::ExecutionRuntime>,
) -> novarocks_worker_execution::worker_task_execution::WorkerPreparationMemoryObservation {
    use novarocks_plan_codec::{
        physical_package_v2::test_support::decode_limits,
        resource_preflight_v2::FragmentDecodeResourceModel,
    };
    use novarocks_worker_execution::worker_task_execution::{
        CompiledPackageInterpreter, observe_original_worker_preparation,
    };
    let control = PlanControl;
    let connectors =
        novarocks_connector_api::PureConnectorProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            &control,
        )
        .unwrap();
    let compiler = Arc::new(CompiledPackageInterpreter::new(
        FragmentDecodeResourceModel::try_new(&control).unwrap(),
        decode_limits(),
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        Arc::new(connectors),
    ));
    observe_original_worker_preparation(binding, memory, runtime, compiler, package, topology)
}
