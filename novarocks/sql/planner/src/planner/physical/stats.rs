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

#[derive(Clone, Debug)]
pub(crate) struct PhysicalPlanStats {
    pub row_layout: Vec<ColumnId>,
    pub output_row_count: f64,
    /// Rows times the estimated width of this node's output columns.
    pub output_size_bytes: Option<f64>,
    /// False when no base table reported the count behind these rows, or the
    /// optimizer never estimated this node.
    pub rows_known: bool,
    pub row_count_confidence: PlannerConfidence,
    pub column_statistics: HashMap<ColumnId, PlannerColumnStatistic>,
    /// The actual operator's local cost, including CSE and enforcement.
    pub cost_estimate: Option<PlannerCostEstimate>,
    /// Separate from local and reorder costs. Only the selected root and
    /// original scan occurrences carry cumulative IO facts.
    pub estimate_facts: crate::optimizer::statistics::SelectedEstimates,
    /// Cost of a reordered inner join with everything below it.
    pub reorder_cost: Option<PlannerCostEstimate>,
}
