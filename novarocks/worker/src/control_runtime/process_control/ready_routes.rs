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

//! Coalesced runnable NodeExecution addresses in actual readiness order. The
//! existing pure fair queue stores a unit marker, never Work or an RPC owner.

use novarocks_control_runtime_core::fair_queue::{FairQueueError, FairWorkQueue};
use novarocks_execution_types::NodeExecutionRef;

pub(super) struct ReadyRoutes {
    queue: FairWorkQueue<NodeExecutionRef, ()>,
}
impl ReadyRoutes {
    pub(super) fn new() -> Self {
        Self {
            queue: FairWorkQueue::with_per_group_limit(1),
        }
    }
    pub(super) fn mark(&mut self, node_execution: NodeExecutionRef) {
        match self.queue.enqueue(node_execution, ()) {
            Ok(()) | Err(FairQueueError::DuplicateWork) => {}
            Err(error) => {
                panic!("invalid Root route marker: {error:?}")
            }
        }
    }
    pub(super) fn forget(&mut self, node_execution: NodeExecutionRef) {
        match self.queue.remove_queued(node_execution, ()) {
            Ok(()) | Err(FairQueueError::UnknownWork) => {}
            Err(error) => panic!("Root route readiness lost its original marker: {error:?}"),
        }
    }
    pub(super) fn pop(&mut self) -> Option<NodeExecutionRef> {
        let (node_execution, ()) = self.queue.pop()?;
        // Finish only the selected metadata marker before the owner attempts
        // its route. A still-runnable owner is re-enqueued at the tail. This
        // neither starts nor exits the original R, source, callback or Work.
        self.queue
            .finish(node_execution, ())
            .expect("the selected readiness marker exists");
        Some(node_execution)
    }
    pub(super) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

#[cfg(test)]
#[path = "ready_routes_tests.rs"]
mod tests;
