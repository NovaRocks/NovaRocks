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

use crate::{
    cancellation::{QueryCancellationView, deadlines::StatementContext},
    internal_result_cpu::InternalResultCpu,
    statement_error::StatementError,
    wake::StatusIntakeWake,
};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorMetadataCpuPort};
use novarocks_query_results::ResultWindowAlias;
use std::sync::Arc;
pub struct CurrentBindingMetadataCpu {
    cpu: InternalResultCpu,
    root: StatementContext,
    window: ResultWindowAlias,
    cancel: QueryCancellationView,
    runtime: tokio::runtime::Handle,
    wake: Arc<dyn StatusIntakeWake>,
}
impl CurrentBindingMetadataCpu {
    pub fn business(
        cpu: InternalResultCpu,
        root: StatementContext,
        window: ResultWindowAlias,
        cancel: QueryCancellationView,
        runtime: tokio::runtime::Handle,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> Self {
        Self {
            cpu,
            root,
            window,
            cancel,
            runtime,
            wake,
        }
    }
    pub fn port_for(
        &self,
        lease: &ConnectorControlPlanningPin,
    ) -> Result<Arc<dyn ConnectorMetadataCpuPort>, StatementError> {
        let window = self.window.clone();
        self.cpu.planning_metadata_cpu_port(
            &self.root,
            window,
            lease,
            self.cancel.clone(),
            self.runtime.clone(),
            Arc::clone(&self.wake),
        )
    }
}
