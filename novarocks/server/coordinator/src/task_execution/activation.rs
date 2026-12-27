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

//! Install the role's RPC implementation for each attempt.
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use novarocks_coordination_types::MonotonicClock;
use novarocks_coordinator_rpc::{send::SendEnv, transport::Client};
use novarocks_execution_types::WorkerProcessDescriptor;
use novarocks_query::blocking_io::ConnectorBlockingIoSupervisor;
use std::sync::Arc;

pub(crate) mod release;
#[cfg(test)]
use novarocks_query::filter::feedback::RuntimeFilterFeedbackState;
#[cfg(test)]
use release::{ReleaseInputs, ResourceExit};
#[cfg(test)]
pub(crate) type ActivationSlot =
    novarocks_coordination::runtime::activation::ActivationSlot<crate::coordination::Coordinator>;
#[cfg(test)]
pub(crate) type Activation<'a> = novarocks_query::coordination::activation::Activation<
    'a,
    CoordinatorDataRuntime,
    novarocks_coordinator_rpc::task_result_transport::RpcTaskResultTransport,
>;

impl novarocks_query::coordination::activation::AttemptTransport for CoordinatorDataRuntime {
    type Backend = SendEnv;
    fn backend(
        &self,
        workers: Arc<[WorkerProcessDescriptor]>,
        index: usize,
        clock: Arc<dyn MonotonicClock>,
    ) -> SendEnv {
        SendEnv {
            client: Client::for_backend_in(workers, index, self.calls.clone()),
            apply: self.apply_send_port().clone(),
            transport: self.transport_budget(),
            clock,
        }
    }
    fn pricing(&self) -> novarocks_attempt::dispatch::TaskPricing {
        novarocks_coordinator_rpc::pricing::price_task
    }
    fn split_codec(&self) -> &'static dyn novarocks_coordination::split::SplitCodec {
        &novarocks_coordinator_rpc::split::SplitEncoding
    }
    fn source_jobs(&self) -> ConnectorBlockingIoSupervisor {
        self.connector_blocking_io().clone()
    }
    #[cfg(novarocks_dev_controls)]
    fn control_observer(
        &self,
    ) -> Option<Arc<dyn novarocks_coordination::runtime::ports::ControlObserver>> {
        self.calls
            .control_rpc
            .clone()
            .map(|rpc| rpc as Arc<dyn novarocks_coordination::runtime::ports::ControlObserver>)
    }
    #[cfg(novarocks_dev_controls)]
    fn window_observer(&self) -> Option<Box<dyn novarocks_coordination::split::WindowObserver>> {
        novarocks_coordinator_rpc::split::window::WindowProbe::granted(&self.calls)
    }
}
#[cfg(test)]
mod tests;
