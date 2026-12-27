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

//! Planner-owned physical stage IR and vocabulary.

mod local_window;
pub(crate) mod node;
pub(crate) mod required_repair_scope;
pub(crate) mod runtime_filter;
pub(crate) mod runtime_filter_placement;
mod stats;
pub(super) mod topn_runtime_filter_placement;
pub(crate) mod vocab;

pub(crate) use local_window::*;
pub(crate) use node::*;
pub(crate) use runtime_filter::JoinExecutionMode;
pub(crate) use stats::{
    PhysicalPlanStats, PlannerColumnStatistic, PlannerConfidence, PlannerCostEstimate,
};
pub(crate) use vocab::{AggMode, AggregateOutputLayout, HashSource, JoinDistribution, TopNPhase};
