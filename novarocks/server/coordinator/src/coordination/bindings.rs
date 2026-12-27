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

//! Assemble the coordination host with the original role-local resources.
use crate::{
    query_reaper::QueryReaper,
    task_execution::{
        activation::release::BackendOriginals, blocking_io::ConnectorBlockingIoSupervisor,
    },
};

use novarocks_coordination::{runtime::ports::*, subscription::reader::Reader};

use novarocks_coordinator_rpc::send::SendEnv;

use novarocks_query::{query_control::StatementExecutionWriter, reclaim::QueryWorkKind};
use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct Coordinator;
// Design: ADR-0417 (docs/adr/ADR-0417-separate-coordination-from-statements-and-worker-execution.md)
impl Bindings for Coordinator {
    type Backend = SendEnv;
    type Sources = ConnectorBlockingIoSupervisor;
    type Feedback = novarocks_query::filter::reader::Feedback<
        novarocks_coordinator_rpc::task_result_transport::RpcTaskResultTransport,
    >;
    type Originals = BackendOriginals;
    type Statement = StatementExecutionWriter;
    type Publication = novarocks_query::coordination::publish::Publications;
    type Reaper = QueryReaper;
    type Lifecycle = CoordinatorLifecycleDiagnostics;
    #[cfg(novarocks_dev_controls)]
    type Memory = novarocks_query::preparation_diagnostics::StatementObservationOwner;
    #[cfg(novarocks_dev_controls)]
    type Control = novarocks_coordinator_rpc::control_rpc::ControlRpc;
    fn read(backend: &SendEnv, reader: Reader) -> impl Future<Output = ()> + Send + 'static {
        novarocks_coordinator_rpc::subscription::reader::run(reader, backend.client.clone())
    }
}
impl Cleanup for QueryReaper {
    fn data(&self) -> novarocks_coordination_runtime::JobExecutor {
        self.data.clone()
    }
    fn monitor_cleanup(&self, query: Arc<str>, work: impl Future<Output = ()> + Send + 'static) {
        self.monitor(query, QueryWorkKind::LogicalCleanup, work);
    }
}
use novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics;
