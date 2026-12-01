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

pub(crate) mod id_binding;
pub(crate) mod logical;
mod physical;
pub(crate) mod property;
pub(crate) mod scalar;

use crate::optimizer::OptimizedOperatorNode;
use crate::planner::physical::PhysicalPlanNode;

#[cfg(test)]
pub(crate) fn to_physical_plan(
    optimized: &OptimizedOperatorNode,
) -> Result<PhysicalPlanNode, String> {
    to_physical_plan_observed(optimized, crate::optimizer::test_optimizer_control())
        .map_err(|error| error.to_string())
}

pub(crate) fn to_physical_plan_observed(
    optimized: &OptimizedOperatorNode,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<PhysicalPlanNode, crate::compiler::SqlCompileError> {
    id_binding::verify_optimized_tree_id_binding_observed(optimized, control)?;
    physical::materialize_physical_plan_observed(optimized, control)
}
