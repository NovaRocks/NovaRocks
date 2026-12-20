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

//! Wire preflight and the structural plan contract shared by compiled packages.

use crate::physical_package_v2::PackageDecodeLimits;
use crate::resource_preflight_v2::{DecodeProjectionLimits, PROST_RECURSION_LIMIT};
use novarocks_physical_plan as p;

impl PackageDecodeLimits {
    pub const FROZEN: Self = Self {
        // carrier and Tasks own capacity. This pass measures the actual
        // generated-layout requests and retains the decoder's recursion limit.
        wire: DecodeProjectionLimits {
            max_input_bytes: usize::MAX,
            max_requested_heap_bytes: usize::MAX,
            max_message_occurrences: usize::MAX,
            max_scalar_elements: usize::MAX,
            max_field_occurrences: usize::MAX,
            max_copied_bytes: usize::MAX,
            max_initialization_bytes: usize::MAX,
            max_wire_depth: PROST_RECURSION_LIMIT,
        },
        plan_limits: p::PlanLimits::FROZEN,
    };
}

#[cfg(test)]
mod tests;
