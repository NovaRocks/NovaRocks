#![allow(dead_code)]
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

use std::collections::HashMap;

use crate::column_id::ColumnId;
use crate::optimizer::statistics::KnownCosts;

/// Cost display weights (sunk from optimizer; EXPLAIN formats a scalar total
/// from the planner-owned PlannerCostEstimate using these).
pub(crate) const DEFAULT_CPU_COST_WEIGHT: f64 = 0.5;
pub(crate) const DEFAULT_MEMORY_COST_WEIGHT: f64 = 2.0;
pub(crate) const DEFAULT_NETWORK_COST_WEIGHT: f64 = 1.5;

/// Row-count sentinel ceiling for EXPLAIN stats trailer.
pub(crate) const MAX_ROW_COUNT: f64 = 1e15;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(crate) enum PlannerConfidence {
    #[default]
    Fallback,
    Estimated,
    Exact,
    Measured,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PlannerColumnStatistic {
    pub min_value: f64,
    pub max_value: f64,
    pub nulls_fraction: f64,
    pub average_row_size: f64,
    pub reported_width_source: Option<crate::optimizer::stats_input::StatsSource>,
    pub ndv: Option<f64>,
    pub confidence: PlannerConfidence,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct PlannerCostEstimate {
    pub cpu_cost: f64,
    pub memory_cost: f64,
    pub network_cost: f64,
    pub known: KnownCosts,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PlannerBroadcastDecision {
    pub verdict: &'static str,
    pub policy: &'static str,
    pub build_side: &'static str,
    pub build_bytes: f64,
    pub grounded_bytes: Option<f64>,
    pub limit_bytes: u64,
    pub costing_workers: u32,
}

#[derive(Clone, Debug)]
pub(crate) struct PhysicalPlanStats {
    pub row_layout: Vec<ColumnId>,
    pub output_row_count: f64,
    /// Rows times the estimated width of this node's output columns.
    pub output_size_bytes: f64,
    /// False when no base table reported the count behind these rows, or the
    /// optimizer never estimated this node.
    pub rows_known: bool,
    pub row_count_confidence: PlannerConfidence,
    pub column_statistics: HashMap<ColumnId, PlannerColumnStatistic>,
    pub cost_estimate: Option<PlannerCostEstimate>,
    /// Cost of a reordered inner join with everything below it.
    pub reorder_cost: Option<PlannerCostEstimate>,
    pub broadcast_decision: Option<PlannerBroadcastDecision>,
}
