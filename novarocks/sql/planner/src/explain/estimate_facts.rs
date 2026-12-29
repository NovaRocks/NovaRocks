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

//! IO estimates are frozen at plan selection, before local expression rewrites.
//! The distributed display reads each physical operator's own cost separately.

use crate::optimizer::statistics::SelectedEstimate;
use crate::planner::physical::PhysicalPlanNode;
use serde::{Serialize, Serializer};

/// Missing dimensions compare equal when deduplicating complete input entries.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct IoEstimate {
    #[serde(serialize_with = "dimension")]
    output_row_count: Option<f64>,
    #[serde(serialize_with = "dimension")]
    output_size_in_bytes: Option<f64>,
    #[serde(serialize_with = "dimension")]
    cpu_cost: Option<f64>,
    #[serde(serialize_with = "dimension")]
    max_memory: Option<f64>,
    #[serde(serialize_with = "dimension")]
    network_cost: Option<f64>,
}

fn dimension<S: Serializer>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(n) if n.is_finite() => serializer.serialize_f64(*n),
        Some(_) => Err(serde::ser::Error::custom("non-finite known IO estimate")),
        None => serializer.serialize_str("NaN"),
    }
}

impl From<&SelectedEstimate> for IoEstimate {
    fn from(selected: &SelectedEstimate) -> Self {
        let cost = &selected.cost;
        Self {
            output_row_count: selected.rows,
            output_size_in_bytes: selected.bytes,
            cpu_cost: cost.known.cpu.then_some(cost.cpu_cost),
            max_memory: selected.max_memory,
            network_cost: cost.known.network.then_some(cost.network_cost),
        }
    }
}

pub(crate) fn root_estimate(root: &PhysicalPlanNode) -> IoEstimate {
    root.stats
        .estimate_facts
        .root
        .as_deref()
        .map(IoEstimate::from)
        .unwrap_or_default()
}

pub(crate) fn scan_estimate(scan: &PhysicalPlanNode) -> IoEstimate {
    scan.stats
        .estimate_facts
        .scan
        .as_deref()
        .map(IoEstimate::from)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests;
