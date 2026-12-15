// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Exact operation and generation recorded by the original actor.
use novarocks_attempt::input::SendGeneration;
use novarocks_execution_types::TaskOperationId;
use novarocks_workload_control::WorkError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SendKey {
    pub(crate) operation: TaskOperationId,
    pub(crate) generation: SendGeneration,
}

/// Move-only proof of successful preflight. The frozen operation owns the payload.
pub(crate) struct OriginalQueuedInput(pub(super) SendKey);
impl OriginalQueuedInput {
    pub(crate) fn key(&self) -> SendKey {
        self.0
    }
}
/// Only the original workload admission boundary can identify a normal
/// refusal. A missing transport row or inconsistent claim remains a fault.
pub(super) fn is_local_rpc_refusal(error: &WorkError) -> bool {
    matches!(
        error,
        WorkError::RpcAdmissionConflict
            | WorkError::Cancelled(_)
            | WorkError::Closed
            | WorkError::Released
            | WorkError::Capacity(_)
            | WorkError::CapacityWaitTimeout
    )
}
