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

//! Aggregate pushdown cost gate — NDV bucketing + row-count threshold.

use crate::compiler::SqlCompileError;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::statistics::Confidence;
use crate::optimizer::stats::derive_opt_expr_statistics;
use crate::optimizer::stats_input::OptimizerStatsInput;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use super::context::PushPlan;

#[allow(dead_code)]
const HIGH_REDUCTION_RATIO: f64 = 100.0;
const MIN_PARTIAL_BENEFIT_RATIO: f64 = 0.5;
const UNKNOWN_NDV_ROW_THRESHOLD: f64 = 10_000.0;

/// True iff pushing the partial aggregate is expected to reduce rows.
pub(crate) fn should_push(
    plan: &PushPlan,
    arena: &ScalarArena,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let stats = derive_opt_expr_statistics(&plan.target_subtree, arena, stats_input, control)?;
    let row_count = stats.output_row_count;
    if row_count <= 1.0 {
        // Trivially small subtree; partial buys nothing.
        work.finish()?;
        return Ok(false);
    }

    let mut ndvs = Vec::new();
    for gb_id in plan
        .partial_groupby
        .iter()
        .chain(&plan.partial_extra_groupby)
    {
        work.step()?;
        ndvs.push(ndv_for_group_expr(arena, *gb_id, &stats, row_count));
    }

    let mut unknown = false;
    for ndv in &ndvs {
        work.step()?;
        if ndv.is_none() {
            unknown = true;
            break;
        }
    }
    if unknown {
        // Fallback: push only if the target is "big enough".
        work.finish()?;
        return Ok(row_count >= UNKNOWN_NDV_ROW_THRESHOLD);
    }

    let mut joint_ndv: f64 = 1.0;
    for ndv in ndvs.into_iter().flatten() {
        work.step()?;
        joint_ndv *= ndv;
    }
    let joint_ndv = joint_ndv.min(row_count);
    work.finish()?;
    Ok(joint_ndv < row_count * MIN_PARTIAL_BENEFIT_RATIO)
}

fn ndv_for_group_expr(
    arena: &ScalarArena,
    expr: ScalarId,
    stats: &crate::optimizer::statistics::Statistics,
    row_count: f64,
) -> Option<f64> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => stats.column_statistics.get(column_id).and_then(|cs| {
            let (ndv, confidence) = cs.trusted_ndv()?;
            if !ndv.is_finite() || ndv <= 0.0 {
                return None;
            }
            match confidence {
                Confidence::Exact | Confidence::Measured => Some(ndv),
                Confidence::Estimated if ndv < row_count * MIN_PARTIAL_BENEFIT_RATIO => Some(ndv),
                Confidence::Estimated | Confidence::Fallback => None,
            }
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
