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

//! EXPLAIN plan formatter for logical plans and shared expression formatting.

pub(crate) mod completed;
pub(crate) mod completed_tree;
pub(crate) mod distributed_json;
pub(crate) mod estimate_facts;
pub(crate) mod estimates;
pub(crate) mod io;
mod logical;
pub(crate) mod row_pattern;
pub(crate) mod sql_type;
pub(crate) mod visibility;

use crate::planner::logical::LogicalPlanNode;

/// Detail level for EXPLAIN output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExplainLevel {
    Normal,
    Verbose,
    /// Node-level Verbose output with an application-owned runtime header.
    /// `verbose` adds the cost that ordered each reordered inner join.
    Analyze {
        verbose: bool,
    },
    /// The frozen plan contract rather than its operators.
    Contract,
}

fn runtime_filter_purpose(filter: &novarocks_physical_plan::RuntimeFilter) -> &'static str {
    use novarocks_physical_plan::RuntimeFilterProducerTarget;

    match filter.producer.target {
        RuntimeFilterProducerTarget::JoinBuildKey { .. } => "dynamic filter",
        RuntimeFilterProducerTarget::AggregateTopNKey { .. } => "top-N ordered bound",
        RuntimeFilterProducerTarget::JoinBuildPresence => "join build presence filter",
        RuntimeFilterProducerTarget::ContentDemand { .. } => "content demand filter",
    }
}

/// Render a logical tree without materializing an unbounded intermediate line.
#[allow(dead_code)]
pub(crate) fn explain_plan_checked(
    plan: &LogicalPlanNode,
    level: ExplainLevel,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<String>, crate::compiler::SqlCompileError> {
    logical::render_observed(
        plan,
        level,
        completed::ExplainRenderBudget::default(),
        control,
    )
}

#[allow(dead_code)]
pub(crate) fn explain_plan(plan: &LogicalPlanNode, level: ExplainLevel) -> Vec<String> {
    explain_plan_checked(
        plan,
        level,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("invalid logical plan stage")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlanNodeExplainStage {
    Logical,
    #[cfg(test)]
    Distributed,
}

// These old convenience APIs have no production callers. Keep only thin test
// wrappers around the same borrowed renderer, rather than a second formatter.
#[cfg(test)]
fn format_shared_plan_node_header(
    kind: &crate::planner::logical::LogicalPlanKind,
    stage: PlanNodeExplainStage,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<String>, crate::compiler::SqlCompileError> {
    use crate::planner::logical::LogicalPlanKind;
    match kind {
        LogicalPlanKind::Scan(_)
        | LogicalPlanKind::Filter(_)
        | LogicalPlanKind::Project(_)
        | LogicalPlanKind::Sort(_)
        | LogicalPlanKind::Window(_)
        | LogicalPlanKind::RowPattern(_)
        | LogicalPlanKind::Values(_)
        | LogicalPlanKind::Repeat(_)
        | LogicalPlanKind::GenerateSeries(_)
        | LogicalPlanKind::TableFunction(_)
        | LogicalPlanKind::AssertOneRow(_) => {
            let diagnostic = completed::RenderDiagnostic::new(control);
            let mut output = completed::ExplainRenderOutput::new_observed(
                completed::ExplainRenderBudget::default(),
                control,
            )?;
            let result = output.push(format_args!(
                "{}",
                logical::Header(kind, stage, Some(&diagnostic))
            ));
            if let Some(error) = diagnostic.take_error() {
                return Err(error);
            }
            result?;
            Ok(output.finish_observed()?.pop())
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
fn format_expr(
    expr: &crate::analysis::TypedExpr,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<String, crate::compiler::SqlCompileError> {
    let diagnostic = completed::RenderDiagnostic::new(control);
    let mut output = completed::ExplainRenderOutput::new_observed(
        completed::ExplainRenderBudget::default(),
        control,
    )?;
    let result = output.push(format_args!(
        "{}",
        logical::Expression(expr, Some(&diagnostic))
    ));
    if let Some(error) = diagnostic.take_error() {
        return Err(error);
    }
    result?;
    Ok(output.finish_observed()?.pop().expect("one test line"))
}

#[cfg(test)]
fn format_project_item(
    item: &crate::analysis::ProjectItem,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<String, crate::compiler::SqlCompileError> {
    let diagnostic = completed::RenderDiagnostic::new(control);
    let mut output = completed::ExplainRenderOutput::new_observed(
        completed::ExplainRenderBudget::default(),
        control,
    )?;
    let result = output.push(format_args!(
        "{}",
        logical::Project(item, Some(&diagnostic))
    ));
    if let Some(error) = diagnostic.take_error() {
        return Err(error);
    }
    result?;
    Ok(output.finish_observed()?.pop().expect("one test line"))
}

#[cfg(test)]
mod tests;
