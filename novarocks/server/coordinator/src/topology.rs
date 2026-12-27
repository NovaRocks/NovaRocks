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

//! Register coordinator metrics and connect membership to worker control.

use novarocks_coordination::topology::{
    ClusterWorkerOpenConfig, CoordinatorNodeManager, MembershipMetrics,
};
use std::sync::Arc;
pub(crate) async fn open(
    config: ClusterWorkerOpenConfig,
    coordination: &novarocks_coordination_runtime::CoordinationExecutor,
    calls: novarocks_coordinator_rpc::data_runtime::WorkerCalls,
) -> Result<Arc<CoordinatorNodeManager>, String> {
    CoordinatorNodeManager::open(
        config,
        coordination,
        Arc::new(calls),
        MembershipMetrics {
            announce: crate::metrics::record_worker_announce,
            heartbeat: crate::metrics::record_worker_heartbeat,
            publish: crate::metrics::publish_worker_topology_metrics,
            heartbeat_time: crate::metrics::observe_worker_heartbeat_rtt,
        },
    )
    .await
}
