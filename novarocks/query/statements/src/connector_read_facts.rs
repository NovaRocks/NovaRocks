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

//! Negotiate read facts under the original planning and capacity bindings.
mod control_binding;
mod error;
mod negotiation;
pub use error::{ConnectorReadCpuFailure, ConnectorReadError};
pub(crate) use negotiation::ConnectorReadCreatorInput;
pub use negotiation::{
    CoordinatorConnectorReadFacts, PlanningReads, ReadBindings, partition_filter_required,
    probe_delete_filter, request_control_for,
};
#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    pub use super::negotiation::*;
}
