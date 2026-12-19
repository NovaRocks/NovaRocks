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

//! Freeze existing join-delta branches against the exact ordered source windows.

use super::*;
use crate::{
    analysis::ProjectItem,
    column_id::ColumnId,
    common::ImvVersionRole,
    compiler::SqlMvRelationOccurrenceId,
    mv_refresh::AggregateFunctionKind,
    planner::{
        imv_rewrite::join_delta::{expand_join_delta, join_delta_kind_supported},
        payload::PlanScanNode,
    },
};
use novarocks_scalar_types::CompilePhase;

/// One admitted query occurrence. The original connector binding owns both
/// endpoint identities and any proved equivalent context read at To.
#[derive(Clone, Debug)]
pub struct SqlMvPrivateAggregateSourceWindow {
    pub occurrence: SqlMvRelationOccurrenceId,
    pub table: TableIdentity,
    pub qualifier: String,
    pub from_snapshot: i64,
    pub to_snapshot: i64,
    pub has_delta: bool,
    pub equivalent_context_from: Option<i64>,
}

impl SqlMvPrivateAggregateSourceWindow {
    pub(super) fn validate(&self) -> Result<(), SqlCompileError> {
        if self.from_snapshot < 0
            || self.to_snapshot < 0
            || self.qualifier.is_empty()
            || (self.has_delta && self.from_snapshot == self.to_snapshot)
            || (!self.has_delta
                && self.from_snapshot != self.to_snapshot
                && self.equivalent_context_from != Some(self.from_snapshot))
            || self
                .equivalent_context_from
                .is_some_and(|from| from != self.from_snapshot)
        {
            return Err(invalid(
                "private aggregate state has incomplete source window facts",
            ));
        }
        Ok(())
    }
}

/// Reports the two-occurrence signed producer shape. The application
/// independently proves that both frozen context reads are available.
pub fn private_aggregate_join_incremental_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    use crate::planning::mv::{
        IncrementalMvShape, classify_aggregate_select_outputs, classify_incremental_mv_query,
        table_factor_name_and_alias,
    };

    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete() {
        return false;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let Some(ast::Relation::Join(join)) = &select.from else {
        return false;
    };
    let calls = if join.kind == ast::JoinType::Cross {
        let (Ok((_, left)), Ok((_, right))) = (
            table_factor_name_and_alias(&join.left),
            table_factor_name_and_alias(&join.right),
        ) else {
            return false;
        };
        if join.criteria.is_some() || left.eq_ignore_ascii_case(&right) {
            return false;
        }
        let Ok((_, calls, _)) = classify_aggregate_select_outputs(functions, select) else {
            return false;
        };
        calls
    } else {
        let Ok(IncrementalMvShape::JoinAggregate(shape)) =
            classify_incremental_mv_query(functions, query)
        else {
            return false;
        };
        shape.aggregates
    };
    let Ok(relation) = relation(layout) else {
        return false;
    };
    relation.calls.iter().all(incremental::admits_call)
        && has_exact_incremental_operands(&calls, &relation.calls)
}

/// Return the exact direct operand's leaf ordinal and SQL field name. The
/// application must still qualify the original table field before using it.
pub fn private_aggregate_distinct_join_repair_operand(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> Option<(usize, ast::Ident)> {
    use crate::planning::mv::{
        AggregateInput, IncrementalMvShape, classify_aggregate_select_outputs,
        classify_incremental_mv_query, plain_table, table_factor_name_and_alias,
    };

    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete()
        || !incremental::admits_scoped_distinct_layout(layout)
    {
        return None;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let ast::Relation::Join(join) = select.from.as_ref()? else {
        return None;
    };
    if select.selection.is_some() {
        return None;
    }
    match join.kind {
        ast::JoinType::Inner => {
            let IncrementalMvShape::JoinAggregate(_) =
                classify_incremental_mv_query(functions, query).ok()?
            else {
                return None;
            };
        }
        ast::JoinType::Cross if join.criteria.is_none() => {}
        _ => return None,
    }
    let mut qualifiers = Vec::with_capacity(2);
    for relation in [join.left.as_ref(), join.right.as_ref()] {
        let (table, alias) = plain_table(relation)?;
        if alias.is_some_and(|alias| alias.alias.quoted || alias.column_names.is_some())
            || (alias.is_none() && table.name.parts.last()?.quoted)
        {
            return None;
        }
        qualifiers.push(table_factor_name_and_alias(relation).ok()?.1);
    }
    if qualifiers[0].eq_ignore_ascii_case(&qualifiers[1]) {
        return None;
    }
    let direct = |expr| {
        let chain = ast::identifier_chain_observed(expr, |_| Ok::<_, ()>(())).ok()??;
        let qualifier = chain.first();
        if chain.len() != 2 || qualifier.quoted {
            return None;
        }
        let index = qualifiers
            .iter()
            .position(|name| name.eq_ignore_ascii_case(&qualifier.value))?;
        Some((index, chain.last().clone()))
    };
    let (groups, calls, _) = classify_aggregate_select_outputs(functions, select).ok()?;
    let [call] = calls.as_slice() else {
        return None;
    };
    if call.function != AggregateFunctionKind::CountDistinct
        || groups.iter().any(|group| direct(&group.expr).is_none())
    {
        return None;
    }
    let AggregateInput::Expr(operand) = &call.input else {
        return None;
    };
    direct(operand)
}

/// Rebind the complete original JOIN, before any signed expansion, to the
/// ordered fixed To reads. Both leaves are owned by the repair probe.
#[recursive::recursive]
pub(super) fn freeze_repair_to(
    plan: &mut LogicalPlanNode,
    windows: &[SqlMvPrivateAggregateSourceWindow],
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    match &mut plan.kind {
        LogicalPlanKind::Project(_) | LogicalPlanKind::Filter(_) => {
            let [input] = plan.children.as_mut_slice() else {
                return Err(invalid("scoped JOIN To changed its original ancestry"));
            };
            freeze_repair_to(input, windows, control)
        }
        LogicalPlanKind::Join(join) if join_delta_kind_supported(join.join_type) => {
            let [left, right] = plan.children.as_mut_slice() else {
                return Err(invalid("scoped JOIN To changed its original arity"));
            };
            let [left_window, right_window] = windows else {
                return Err(invalid("scoped JOIN To lacks both original occurrences"));
            };
            for (leaf, window) in [(left, left_window), (right, right_window)] {
                let source = mark_original_occurrence(leaf, window, control)?;
                source.kind = SqlScanKind::FrozenInputSet {
                    version: SqlTableVersionSelector::Snapshot(window.to_snapshot),
                };
            }
            Ok(())
        }
        _ => Err(invalid(
            "scoped JOIN To requires its original INNER or CROSS JOIN",
        )),
    }
}

pub(super) fn rewrite(
    original: LogicalPlanNode,
    windows: &[SqlMvPrivateAggregateSourceWindow],
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<(LogicalPlanNode, OutputColumn), SqlCompileError> {
    let [left, right] = windows else {
        return Err(invalid(
            "private JOIN state requires its two ordered source occurrences",
        ));
    };
    for window in windows {
        control.checkpoint(CompilePhase::Validate, 0)?;
        window.validate()?;
    }
    if left.occurrence == right.occurrence || windows.iter().all(|window| !window.has_delta) {
        return Err(invalid(
            "private JOIN state requires distinct occurrences and some source change",
        ));
    }
    let id = factory.create(
        None,
        ImvActionColumn::NAME.to_owned(),
        FunctionValueType::new(DataType::Int8, false),
    );
    let action = ImvActionColumn::output_column(id);
    let plan = rewrite_prefix(original, [left, right], &action, control)?;
    let output = crate::planner::plan_output_columns(&plan)?;
    let bound = ImvActionColumn::declared(&output)
        .map_err(|cause| {
            invalid(format!(
                "private JOIN action declaration is invalid: {cause:?}"
            ))
        })?
        .ok_or_else(|| invalid("private JOIN state lost its signed output"))?;
    if bound.column_id != action.column_id {
        return Err(invalid(
            "private JOIN state changed the signed output occurrence",
        ));
    }
    Ok((plan, action))
}

#[recursive::recursive]
fn rewrite_prefix(
    mut plan: LogicalPlanNode,
    windows: [&SqlMvPrivateAggregateSourceWindow; 2],
    action: &OutputColumn,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    match &mut plan.kind {
        LogicalPlanKind::Filter(_) | LogicalPlanKind::Project(_) => {
            let [input] = plan.children.as_mut_slice() else {
                return Err(invalid(
                    "private JOIN input projection has a different arity",
                ));
            };
            *input = rewrite_prefix(input.clone(), windows, action, control)?;
            if let LogicalPlanKind::Project(project) = &mut plan.kind {
                project.items.push(ProjectItem {
                    expr: column(action),
                    output_name: action.name.clone(),
                    output_column_id: action.column_id,
                });
            }
            Ok(plan)
        }
        LogicalPlanKind::Join(join) if join_delta_kind_supported(join.join_type) => {
            let [left, right] = plan.children.as_mut_slice() else {
                return Err(invalid("private JOIN input has a different arity"));
            };
            mark_original_occurrence(left, windows[0], control)?;
            mark_original_occurrence(right, windows[1], control)?;
            let expanded = expand_join_delta(
                join.clone(),
                left.clone(),
                right.clone(),
                plan.required_output_columns,
                action.column_id,
            )?;
            let LogicalPlanNode {
                kind,
                children,
                required_output_columns,
            } = expanded;
            let [left_delta, right_delta]: [LogicalPlanNode; 2] = children
                .try_into()
                .map_err(|_| invalid("private JOIN delta author changed its branch count"))?;
            // The original author assigns one Delta side to each branch in
            // occurrence order. A receipt-proved zero delta omits the branch
            // and its context scan, even if the endpoints differ.
            let mut bound = Vec::new();
            for (branch, window) in [left_delta, right_delta].into_iter().zip(windows) {
                if window.has_delta {
                    bound.push(bind_branch(branch, windows, action.column_id, control)?);
                }
            }
            if bound.len() == 1 {
                Ok(bound.remove(0))
            } else {
                Ok(LogicalPlanNode::new(kind, bound, required_output_columns))
            }
        }
        _ => Err(invalid(
            "private JOIN state requires a two-source original INNER or CROSS JOIN",
        )),
    }
}

#[recursive::recursive]
pub(super) fn mark_original_occurrence<'p>(
    plan: &'p mut LogicalPlanNode,
    window: &SqlMvPrivateAggregateSourceWindow,
    control: &dyn PureCompileControl,
) -> Result<&'p mut SqlScanSource, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    match &mut plan.kind {
        LogicalPlanKind::Scan(scan) => {
            let ScanSource::Sql(source) = &mut scan.table.source;
            let qualifier = scan.alias.as_deref().unwrap_or(&source.table.table);
            let version = match source.kind {
                SqlScanKind::Data { version } | SqlScanKind::FrozenInputSet { version } => version,
                _ => {
                    return Err(invalid(
                        "private JOIN source does not have an original data binding",
                    ));
                }
            };
            if source.table.catalog != window.table.catalog
                || source.table.namespace != window.table.namespace
                || source.table.table != window.table.table
                || qualifier != window.qualifier
                || source
                    .mv_occurrence
                    .is_some_and(|occurrence| occurrence != window.occurrence)
                || !matches!(version, SqlTableVersionSelector::Current)
                    && version != SqlTableVersionSelector::Snapshot(window.to_snapshot)
            {
                return Err(invalid(
                    "private JOIN source differs from its exact ordered window",
                ));
            }
            source.mv_occurrence = Some(window.occurrence);
            Ok(source)
        }
        LogicalPlanKind::Project(_) | LogicalPlanKind::Filter(_) => {
            let [input] = plan.children.as_mut_slice() else {
                return Err(invalid(
                    "private JOIN source projection has a different arity",
                ));
            };
            mark_original_occurrence(input, window, control)
        }
        _ => Err(invalid(
            "private JOIN source is not an original single-scan occurrence",
        )),
    }
}

#[recursive::recursive]
fn bind_branch(
    mut plan: LogicalPlanNode,
    windows: [&SqlMvPrivateAggregateSourceWindow; 2],
    action: ColumnId,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    let role = match &plan.kind {
        LogicalPlanKind::ImvDelta(delta) if delta.action_column == Some(action) => None,
        LogicalPlanKind::ImvVersion(version) => Some(version.version_ref.role),
        LogicalPlanKind::Join(_) | LogicalPlanKind::Project(_) | LogicalPlanKind::Filter(_) => {
            for child in &mut plan.children {
                *child = bind_branch(child.clone(), windows, action, control)?;
            }
            return Ok(plan);
        }
        _ => {
            return Err(invalid(
                "private JOIN delta has an unexpected original scan or author",
            ));
        }
    };
    let [scan]: [LogicalPlanNode; 1] = plan
        .children
        .try_into()
        .map_err(|_| invalid("private JOIN scan marker has a different arity"))?;
    let LogicalPlanKind::Scan(mut source) = scan.kind else {
        return Err(invalid(
            "private JOIN scan marker did not resolve to its original scan",
        ));
    };
    bind_scan(&mut source, windows, role, action)?;
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Scan(source),
        Vec::new(),
        scan.required_output_columns,
    ))
}

fn bind_scan(
    scan: &mut PlanScanNode,
    windows: [&SqlMvPrivateAggregateSourceWindow; 2],
    role: Option<ImvVersionRole>,
    action: ColumnId,
) -> Result<(), SqlCompileError> {
    let ScanSource::Sql(source) = &mut scan.table.source;
    let window = windows
        .into_iter()
        .find(|window| Some(window.occurrence) == source.mv_occurrence)
        .ok_or_else(|| invalid("private JOIN scan has no exact original occurrence"))?;
    let from_context = if window.equivalent_context_from == Some(window.from_snapshot) {
        window.to_snapshot
    } else {
        window.from_snapshot
    };
    source.kind = match role {
        None => SqlScanKind::Delta {
            from_snapshot_id: window.from_snapshot,
            to_snapshot_id: window.to_snapshot,
        },
        Some(role) => SqlScanKind::FrozenInputSet {
            version: SqlTableVersionSelector::Snapshot(match role {
                ImvVersionRole::From => from_context,
                ImvVersionRole::To => window.to_snapshot,
            }),
        },
    };
    if role.is_none() {
        scan.columns.push(ImvActionColumn::output_column(action));
        ImvActionColumn::ensure_metadata_column(
            &mut scan.table.iceberg_row_lineage_metadata_columns,
        );
    }
    Ok(())
}
