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

use super::*;
use novarocks_workload_control::{
    ResultWindowClass, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
};

pub(super) struct GovernedWireRole {
    control: WorkloadControl,
    root: novarocks_workload_control::RootWork,
    window: novarocks_workload_control::ResultWindowGrant,
}
impl GovernedWireRole {
    pub(super) fn new() -> Self {
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        let capacity = control.result_handles();
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let window = capacity
            .try_acquire(&root.owner.scope(), ResultWindowClass::Client)
            .unwrap();
        Self {
            control,
            root,
            window,
        }
    }
    pub(super) fn root_window_alias(&self) -> novarocks_workload_control::ResultWindowAlias {
        self.window.retain_alias()
    }
    pub(super) fn finish(
        self,
    ) -> Result<
        novarocks_workload_control::WorkloadShutdown,
        novarocks_workload_control::WorkloadShutdownFailure,
    > {
        drop(self.window);
        self.root.owner.complete_after_terminal_cancel_settled();
        self.root.business.release();
        self.control.close_admission();
        self.control.shutdown()
    }
    pub(super) fn reserve(
        &self,
        sink: &RpcTaskOperationSink,
        intent: &OperationIntent,
    ) -> Box<dyn crate::task_execution::intent::TaskOperationQueuePermit> {
        match sink.try_reserve_queue(intent.queue_request()) {
            TaskOperationQueueAdmission::Admitted(permit) => permit,
            other => panic!("wire fixture queue unavailable: {other:?}"),
        }
    }
}
