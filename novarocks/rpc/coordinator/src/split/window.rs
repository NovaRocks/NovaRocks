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

use crate::control_rpc::ControlRpc;
use crate::data_runtime::WorkerCalls;
use novarocks_attempt::split_delivery::TaskSplitSnapshot;
use novarocks_coordination::split::{WindowDecision, WindowObserver};
use novarocks_execution_types::SplitProgress;
use std::sync::Arc;
pub struct WindowProbe {
    control: Arc<ControlRpc>,
    /// The response limit field, which every operation carries.
    response_bytes: usize,
}

impl WindowProbe {
    pub fn granted(runtime: &WorkerCalls) -> Option<Box<dyn WindowObserver>> {
        let control = runtime.control_rpc.clone()?;
        let limit = crate::transport::apply_response_limit(
            runtime.task_message_limits(),
            crate::wire::apply_method(false),
        );
        Some(Box::new(Self {
            control,
            response_bytes: novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
                limit,
            ),
        }))
    }
}
impl WindowObserver for WindowProbe {
    fn placement(&self, placement: novarocks_coordination::split::SplitPlacement<'_>) {
        self.control.split_placement(placement);
    }

    fn observe(
        &self,
        marker: &'static str,
        progress: &TaskSplitSnapshot,
        queue: SplitProgress,
        decision: Option<&WindowDecision>,
    ) {
        self.control
            .split_window(marker, progress, queue, decision, self.response_bytes);
    }
}
