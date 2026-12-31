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

//! Fresh test identities with the same validation as their production counterparts.

use uuid::Uuid;

use std::time::Duration;

use crate::{NodeExecutionTiming, OperationWaitCaps, ProtocolRetention, TaskOperationId};

/// Generate a fresh UUIDv7 identity for a test fixture.
pub fn task_operation_id() -> TaskOperationId {
    TaskOperationId::try_from_uuid(Uuid::now_v7()).expect("fresh UUIDv7 is a valid TaskOperationId")
}

/// The retention a coordinator with default settings freezes.
pub fn protocol_retention() -> ProtocolRetention {
    OperationWaitCaps::DEFAULT.protocol_retention(Duration::from_secs(60))
}

/// The timing a coordinator with default settings freezes.
pub fn node_execution_timing() -> NodeExecutionTiming {
    NodeExecutionTiming {
        protocol_retention: protocol_retention(),
        task_info_update_interval: Duration::from_secs(3),
    }
}
