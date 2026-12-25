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

//! Semantic bounds for runtime-filter coverage trees.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlanLimits {
    /// Arena nodes in one runtime-filter coverage set.
    pub runtime_filter_coverage_nodes: usize,
    /// Nesting depth of one runtime-filter coverage set.
    pub runtime_filter_coverage_depth: usize,
}

impl PlanLimits {
    /// The bounds frozen by the design. Named so that a caller reading
    /// `PlanLimits::FROZEN` sees that the numbers are a decision, not a
    /// property of the code.
    pub const FROZEN: Self = Self {
        runtime_filter_coverage_nodes: 16_384,
        runtime_filter_coverage_depth: 256,
    };
}

impl Default for PlanLimits {
    fn default() -> Self {
        Self::FROZEN
    }
}
