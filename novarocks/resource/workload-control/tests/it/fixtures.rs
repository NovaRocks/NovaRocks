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

use novarocks_workload_control::*;
use std::time::Duration;

pub(crate) fn config() -> WorkloadConfig {
    WorkloadConfig {
        root_limit: 8,
        business_limit: 8,
        query_concurrency_limit: 2,
        preparation_limit: 2,
        execution_limit: 2,
        executions_per_root: 4,
        waiting_limit: 4,
        waiting_bytes: 256,
        capacity_wait_timeout: Duration::from_secs(30),
        unknown_creates_limit: 2,
        scope_records_limit: 32,
        obligation_records_limit: 16,
        control_inflight_limit: 2,
        control_ready_limit: 2,
    }
}

pub(crate) fn resources() -> ResourceConfig {
    ResourceConfig {
        total_bytes: 128,
        control_bytes: 16,
        per_scope_bytes: 112,
    }
}

pub(crate) fn root(control: &WorkloadControl, class: WorkClass) -> RootWork {
    control.mark_ready().unwrap();
    control.try_begin_root(WorkRequest::new(class)).unwrap()
}

pub(crate) fn key(id: u8) -> ObligationKey {
    ObligationKey([id; 32])
}
