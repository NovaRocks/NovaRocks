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

//! Stable Worker-owned reasons. Classification stays with each producer.
use novarocks_execution_types::failure::{FailureReason, domain};
use std::num::NonZeroU16;
#[derive(Clone, Copy)]
#[repr(u16)]
pub(crate) enum WorkerFailureReason {
    // 2 was the retired tracker installation race.
    // 9 is retired and must not be reused (SinkCommitAlreadyRegistered).
    // 11 retired with the Root encoder pool and must not be reused.
    // 20..=23 retired with the private result queue.
    // 39 retired with the Root metadata grant.
    // 41 retired with the Root encoder pool and must not be reused.
    // 44 and 45 are retired and must not be reused.
    // 74-76 and 78 retired with the inbound capability table.
    CatalogConfiguration = 80,
    CatalogPropertiesConflict = 81,
    CatalogNotReadyAfterInstall = 82,
    // 83–85 retired with the process-global QueryContext manager.
    // 86..=88 reserved.
    // 100 is retired with the unused runtime-filter retry table.
    // 110..=112 are retired with the unused runtime-filter retry table.
    // 120-124 are retired.
    // 146 is retired and must not be reused (PreparationWorkerStart).
    // 147 and 149-162 are retired.
    // 163 and 164 are retired.
    // 166 and 167 are retired.
    ProtocolOwnerFailed = 168,
    // 169 is retired.
    // 172 is retired.
    NodeExecutionWorkUnresolved = 174,
}

impl WorkerFailureReason {
    pub(crate) const fn reason(self) -> FailureReason {
        FailureReason::new(domain::WORKER, NonZeroU16::new(self as u16).unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::{WorkerFailureReason, domain};

    #[test]
    fn unresolved_work_keeps_its_stable_code() {
        let resource = WorkerFailureReason::NodeExecutionWorkUnresolved.reason();
        assert_eq!(resource.domain(), domain::WORKER.get());
        assert_eq!(resource.code(), 174);
    }
}
