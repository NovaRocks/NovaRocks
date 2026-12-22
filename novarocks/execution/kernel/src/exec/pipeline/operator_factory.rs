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
//! Operator factory trait definitions.
//!
//! Responsibilities:
//! - Defines factory contracts used by pipeline builder to instantiate operators per driver.
//! - Separates plan-time operator configuration from runtime operator instances.
//!
//! Key exported interfaces:
//! - Types: `OperatorFactory`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use super::operator::Operator;

/// Factory contract for constructing runtime operators from plan-time configuration.
pub trait OperatorFactory: Send + Sync {
    fn name(&self) -> &str;

    /// Stable across instances even when profiling is disabled.
    fn memory_role(&self) -> &'static str {
        "Operator"
    }

    fn compiled_operator_profile(
        &self,
    ) -> Option<&std::sync::Arc<crate::runtime::profile::CompiledOperatorProfile>> {
        None
    }

    fn measurement_operator_name(&self) -> Option<&str> {
        None
    }

    /// Freeze the actual built pipeline geometry before any driver is
    /// instantiated. Host-owned bounded sinks use this to count completion
    /// after sort/gather collapse without guessing the configured DOP.
    fn bind_pipeline_dop(&self, _dop: i32) -> crate::runtime::task::ExecutionResult<()> {
        Ok(())
    }

    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator>;

    fn is_source(&self) -> bool {
        false
    }

    /// Whether this source introduces input positions to the Task. Local
    /// fan-out, replay and operator state exports do not introduce input.
    fn counts_task_input(&self) -> bool {
        false
    }

    /// Whether this factory's sinks are bound by an exchange edge gate set.
    ///
    /// Only push exchange sinks can be, and only when a caller supplied the
    /// gates. It exists so materialization can be shown to have supplied them:
    /// the builder that accepts them once had no caller at all, and nothing
    /// about a sink's behaviour made that visible until a frame was sent.
    #[cfg(test)]
    fn is_edge_gated(&self) -> bool {
        false
    }

    fn is_sink(&self) -> bool {
        false
    }
}
