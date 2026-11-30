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

//! Size-banded allocation attribution, separate from funding and SQL policy.
pub mod band;
pub mod binding;
pub mod counters;
mod delivery;
pub mod explicit;
pub mod future;
pub mod hook;
pub mod readout;
pub mod roles;
pub mod scope;
pub(crate) mod tls;
pub use band::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
pub use counters::BandSnapshot;
pub(crate) use delivery::{with_delivery, without_delivery};
pub use hook::AttributingAllocator;
pub use roles::{
    RoleLabels, ThreadRole, ThreadRoleError, freeze_thread_roles, register_thread_role,
    set_current_thread_role, thread_role_labels,
};
