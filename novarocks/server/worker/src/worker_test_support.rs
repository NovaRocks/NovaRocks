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

use std::sync::Arc;
/// The process memory observation a test backend reports: it has no probed
/// cgroup or allocator of its own, so every physical source stays unknown and
/// nothing is exported as zero.
#[cfg(any(test, novarocks_dev_controls))]
pub fn test_process_memory() -> crate::worker_metrics::ProcessMemoryObservation {
    crate::worker_metrics::ProcessMemoryObservation {
        pressure: None,
        memory_pool: None,
        file_cache: Arc::new(|| crate::worker_metrics::FileCacheSnapshot::Disabled),
        allocator: "test",
        allocator_settings: Vec::new(),
        visible_memory: None,
        sample: Arc::new(|| {
            (
                novarocks_memory::attribution::readout::AttributionSnapshot::default(),
                novarocks_memory::observe::PhysicalMemoryReading::default(),
            )
        }),
    }
}

use novarocks_execution_types::NodeExecutionRef;
use novarocks_worker::{
    ManualClock, NodeExecutionConfig, PreparationFailure, PreparationWork, PreparedTask,
    TaskPreparationLimits, TaskPreparer,
    node_coordination::{StopToken, WorkerNodeConfig, WorkerNodeRuntime, WorkerTaskControl},
};
use std::time::Duration;

struct Unrouted;
impl novarocks_worker::SharedHostFactory for Unrouted {
    fn create(
        self: Arc<Self>,
        _: NodeExecutionRef,
        _: novarocks_worker::FilterSenders,
    ) -> Result<Arc<dyn novarocks_worker::NodeExecutionHostInstance>, novarocks_worker::HostRejection>
    {
        unreachable!("empty Worker fixture must not materialize")
    }
}
impl TaskPreparer for Unrouted {
    fn close_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn abort_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn forget_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn retains_normal_close(&self, _: NodeExecutionRef) -> bool {
        false
    }
    fn prepare(
        self: Arc<Self>,
        _: PreparationWork,
        _: &StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        unreachable!("empty Worker fixture must not prepare")
    }
}

pub struct EmptyWorker {
    pub worker: Option<WorkerNodeRuntime>,
    pub clock: Arc<ManualClock>,
    pub control: WorkerTaskControl,
}
impl Drop for EmptyWorker {
    fn drop(&mut self) {
        let worker = self.worker.take().unwrap();
        worker.begin_drain().unwrap();
        worker.confirm_ingress_closed().unwrap();
        assert!(worker.drain_and_join().is_ok());
    }
}
pub fn preparation_owner() -> EmptyWorker {
    let clock = Arc::new(ManualClock::new());
    let data = novarocks_worker_rpc::worker_test_support::test_worker_data_runtime()
        .handle()
        .clone();
    let worker = WorkerNodeRuntime::start(WorkerNodeConfig {
        observation: novarocks_worker_rpc::worker_node_projection::observation_projection(),
        backend: novarocks_cluster_types::testkit::worker_process_id(),
        clock: clock.clone(),
        execution: Arc::new(Unrouted),
        node_execution_factory: Arc::new(Unrouted),
        execution_ports:
            novarocks_worker_execution::task_execution_observation::worker_task_execution_ports(
                novarocks_execution::runtime::termination::Termination::worker(
                    Duration::from_secs(5),
                ),
                Arc::new(
                    novarocks_execution::runtime::execution_health::ExecutionHealth::for_worker(),
                ),
                None,
                None,
            ),
        node_execution: NodeExecutionConfig {
            client_timeout: Duration::from_secs(30),
            info_max_age: Duration::from_secs(60),
            metric_publish_interval: novarocks_worker::METRIC_PUBLISH_MIN_INTERVAL,
        },
        preparation: TaskPreparationLimits::try_new(1).unwrap(),
        coordination: novarocks_coordination_runtime::CoordinationExecutor::for_test(data.clone()),
        data,
    })
    .unwrap();
    EmptyWorker {
        control: worker.task_control(),
        worker: Some(worker),
        clock,
    }
}
