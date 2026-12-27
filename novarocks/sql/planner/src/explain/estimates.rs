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

//! The `Estimates` text of a completed plan node, in Trino's format.
//!
//! `node_estimates` writes it when the plan freezes, so EXPLAIN prints the text
//! without interpreting numbers again.

use std::fmt;

use super::ExplainLevel;
use super::completed::ExplainRenderOutput;
use crate::compiler::SqlCompileError;
use crate::planner::physical::{PhysicalPlanStats, PlannerCostEstimate};

/// Annotation of a node's own rows, output size and cost.
pub(crate) const ESTIMATES_KEY: &str = "optimizer.estimates";

/// Annotation of a reordered inner join: its rows and output size with the cost
/// of the join and everything below it.
pub(crate) const REORDER_COST_KEY: &str = "optimizer.reorder_cost";

/// `None` when nothing about the node is known, which prints no line at all.
pub(crate) fn node_estimates(
    stats: &PhysicalPlanStats,
    cost: Option<&PlannerCostEstimate>,
) -> Option<String> {
    let rows = stats
        .rows_known
        .then_some((stats.output_row_count, stats.output_size_bytes));
    let cpu = cost.filter(|cost| cost.known.cpu).map(|cost| cost.cpu_cost);
    let memory = cost
        .filter(|cost| cost.known.memory)
        .map(|cost| cost.memory_cost);
    let network = cost
        .filter(|cost| cost.known.network)
        .map(|cost| cost.network_cost);
    if rows.is_none() && cpu.is_none() && memory.is_none() && network.is_none() {
        return None;
    }
    Some(format!(
        "{{rows: {} ({}), cpu: {}, memory: {}, network: {}}}",
        OrUnknown(rows.map(|(rows, _)| whole(rows))),
        OrUnknown(
            rows.and_then(|(_, bytes)| bytes)
                .map(|bytes| DataSize(whole(bytes)))
        ),
        OrUnknown(cpu.map(|cpu| CpuCost(whole(cpu)))),
        OrUnknown(memory.map(|bytes| DataSize(whole(bytes)))),
        OrUnknown(network.map(|bytes| DataSize(whole(bytes)))),
    ))
}

/// The lines below a node's own line. A node the optimizer never estimated has
/// none.
pub(super) fn render_estimates<'a>(
    level: ExplainLevel,
    annotation: impl Fn(&str) -> Option<&'a str>,
    pad: impl fmt::Display,
    out: &mut ExplainRenderOutput<'_>,
) -> Result<(), SqlCompileError> {
    if matches!(level, ExplainLevel::Analyze { verbose: true })
        && let Some(cost) = annotation(REORDER_COST_KEY)
    {
        out.push(format_args!("{pad}    Reorder joins cost : {cost}"))?;
    }
    if let Some(estimates) = annotation(ESTIMATES_KEY) {
        out.push(format_args!("{pad}    Estimates: {estimates}"))?;
    }
    Ok(())
}

struct OrUnknown<T>(Option<T>);

impl<T: fmt::Display> fmt::Display for OrUnknown<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(value) => value.fmt(f),
            None => f.write_str("?"),
        }
    }
}

/// Estimates are finite and non-negative. The cast saturates like Java's
/// `Math.round`, whose range is a signed 64-bit integer.
fn whole(value: f64) -> i64 {
    value.round() as i64
}

const UNITS: [&str; 7] = ["", "k", "M", "G", "T", "P", "E"];

/// The largest unit that keeps the value at one or more, with two decimals
/// unless the value is whole in that unit.
fn succinct(value: i64) -> (String, &'static str) {
    let mut unit = 0;
    while unit + 1 < UNITS.len() && value >> (10 * (unit + 1)) != 0 {
        unit += 1;
    }
    let size = 1_i128 << (10 * unit);
    // Java divides doubles, so the largest long prints as a whole 8EB.
    let value = (value as f64) as i128;
    let text = if value % size == 0 {
        (value / size).to_string()
    } else {
        // Integer arithmetic rounds ties up, as Java's formatter does.
        let hundredths = (value * 100 + size / 2) / size;
        format!("{}.{:02}", hundredths / 100, hundredths % 100)
    };
    (text, UNITS[unit])
}

struct DataSize(i64);

impl fmt::Display for DataSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (value, unit) = succinct(self.0);
        write!(f, "{value}{unit}B")
    }
}

/// CPU cost has no unit. Trino prints it as a data size without the `B`.
struct CpuCost(i64);

impl fmt::Display for CpuCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (value, unit) = succinct(self.0);
        write!(f, "{value}{unit}")
    }
}

#[cfg(test)]
mod tests;
