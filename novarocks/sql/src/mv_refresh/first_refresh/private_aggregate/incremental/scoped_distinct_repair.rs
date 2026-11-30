// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Narrow COUNT DISTINCT repair candidate. The presence claim is not an open permit.

use super::*;
use crate::{
    analysis::cte::CteId,
    binding::SqlTableBindingId,
    compiler::SqlMvRelationOccurrenceId,
    mv_refresh::first_refresh::{
        SqlMvPartitionSourceBinding, partition_sources::bind_private_aggregate_partition_sources,
    },
    planner::{
        logical::LogicalUnionNode,
        payload::{PlanCTEAnchorNode, PlanCTEConsumeNode, PlanCTEProduceNode},
        physical::required_repair_scope::{
            RepairStateCheck, RequiredRepairRead, RequiredRepairScope,
        },
    },
};
use novarocks_type_contract::CompilePhase;

pub(in super::super) struct ScopedRepairPlan {
    pub plan: LogicalPlanNode,
    pub required_scope: RequiredRepairScope,
}

pub(super) struct RepairSourceRequest<'a> {
    pub(super) window: &'a StateWindow,
    pub(super) occurrence: SqlMvRelationOccurrenceId,
    pub(super) sliced_to: Option<&'a SqlMvPartitionSourceBinding>,
}

pub(super) struct PreparedRepairSources {
    pub(super) delta: LogicalPlanNode,
    pub(super) action: OutputColumn,
    pub(super) scope: RepairReadScope,
}

pub(super) struct RepairReadScope {
    original_to: LogicalPlanNode,
    probe_reads: Box<[RequiredRepairRead]>,
    checked_reads: Box<[RequiredRepairRead]>,
}

pub(super) struct CheckedScopeInput {
    pub(super) reads: RepairReadScope,
    pub(super) cte: CteId,
    pub(super) touched: LogicalPlanNode,
    pub(super) identity_count: usize,
    pub(super) repair_flag: usize,
    pub(super) checked_rows: ColumnId,
    pub(super) checked_states: Box<[RepairStateCheck]>,
}

pub(in super::super) fn admits_layout(layout: &SqlMvAggregateStateTableLayout) -> bool {
    let [relation] = layout.relations.as_slice() else {
        return false;
    };
    let [call] = relation.calls.as_slice() else {
        return false;
    };
    call.ordinary.function.as_str() == "builtin.aggregate/multi_distinct_count/v1"
        && call.ordinary.overload.as_str() == "builtin.aggregate/multi_distinct_count/derived-v1"
        && call.contract.kind() == AggregateMaintenanceKind::Recompute
        && call.contract.admission() == AggregateMaintenanceAdmission::Supported
        && stores_original_result(call)
        && call.columns.len() == 1
        && call
            .contract
            .input()
            .is_some_and(|ty| ty.data_type() == &DataType::Int64)
        && relation.group_keys.iter().all(|key| {
            layout.state_columns.get(key.column).is_some_and(|column| {
                matches!(
                    column.value_type.data_type(),
                    DataType::Int32 | DataType::Int64 | DataType::Utf8 | DataType::Boolean
                )
            })
        })
}

/// Internal authoring only. Do not advertise this candidate before the
/// exact physical presence attachment, FE gate, and checked scalar exist.
#[allow(dead_code)]
#[expect(
    clippy::too_many_arguments,
    reason = "The original source and optional slice have independent binding identities"
)]
pub(in super::super) fn author_candidate(
    author: &mut Author<'_>,
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: DistinctRepairSource<'_>,
    cte: CteId,
    target: &SqlMvContentApplyTarget,
) -> Result<ScopedRepairPlan, SqlCompileError> {
    let relation = relation(layout)?;
    let [declared] = relation.calls.as_slice() else {
        return Err(invalid(
            "scoped repair requires one original COUNT DISTINCT",
        ));
    };
    let [state_slot] = declared.columns.as_slice() else {
        return Err(invalid(
            "scoped COUNT DISTINCT requires one stored previous result",
        ));
    };
    if !admits_layout(layout) {
        return Err(invalid(
            "scoped repair has no exact supported COUNT DISTINCT shape",
        ));
    }
    let (calls, grouped, raw) = original_grouped_input(input)?;
    let name = format!("{OPERAND}0");
    let result = calls
        .items
        .iter()
        .find(|item| item.output_name == name)
        .and_then(|item| identity_column(&item.expr))
        .ok_or_else(|| invalid("scoped repair lost its original bound result"))?;
    let original = grouped
        .aggregates
        .iter()
        .find(|call| call.output_column_id == result)
        .ok_or_else(|| invalid("scoped repair lost its original aggregate"))?;
    let (args, orders, binding) = original
        .source
        .logical_parts()
        .ok_or_else(|| invalid("scoped repair lacks original COUNT DISTINCT arguments"))?;
    let [argument] = args else {
        return Err(invalid("scoped repair requires one original operand"));
    };
    let observed = novarocks_functions::AggregateMaintenanceContract::for_binding(
        binding.resolved(),
        original.distinct,
        author.overflow,
        None,
    )
    .map_err(|cause| invalid(cause.to_string()))?;
    if !original.distinct
        || !orders.is_empty()
        || original.source.filter().is_some()
        || observed != declared.contract
    {
        return Err(invalid(
            "scoped repair changed the selected original aggregate",
        ));
    }
    let operand = original
        .source
        .projected_argument(0)
        .or_else(|| identity_column(argument))
        .ok_or_else(|| invalid("scoped repair operand is not materialized"))?;
    let group_keys = grouped
        .group_by
        .iter()
        .zip(&relation.group_keys)
        .map(|(expr, key)| {
            (
                layout.state_columns[key.column].ddl.name.clone(),
                expr.clone(),
            )
        })
        .collect::<Vec<_>>();
    if group_keys.len() != grouped.group_by.len() || group_keys.len() != relation.group_keys.len() {
        return Err(invalid("scoped repair changed the complete group tuple"));
    }

    let sources = match source {
        DistinctRepairSource::Single {
            window,
            occurrence,
            sliced_to,
        } => prepare_repair_sources(
            author,
            input,
            grouped,
            raw,
            RepairSourceRequest {
                window,
                occurrence,
                sliced_to,
            },
        )?,
        DistinctRepairSource::Join(windows) => {
            prepare_joined_repair_sources(author, input, raw, windows)?
        }
    };
    let mut operands = OperandBindings::new(1);
    operands.insert(0, operand, argument, declared)?;
    let normalized = operands.normalized(author, sources.delta, group_keys, &sources.action)?;
    let (add, retract) = normalized.row_weights(author)?;
    let plus = author.sum("sum", add)?;
    let minus = author.sum("sum", retract)?;
    let non_null = is_null(column(normalized.value(0)), true);
    let changed = bound_aggregate(author, "bool_or", &[non_null])?;
    let plus_col = plus.1.clone();
    let minus_col = minus.1.clone();
    let changed_col = changed.1.clone();
    let keys = normalized.keys;
    let delta = author.group(normalized.plan, &keys, vec![plus, minus, changed]);
    let old = author.match_old_group(delta, &keys, layout, target)?;

    // This scalar author already checks h's previous count and exact old-row
    // domain. The original row-update owner still checks over-retractions.
    let old_rows = column(&old.old[relation.row_count_column]);
    let old_value = column(&old.old[*state_slot]);
    let new_rows = author.apply_group_rows(old_rows.clone(), &plus_col, &minus_col)?;
    let previous_args = vec![
        old_value.clone(),
        old_rows.clone(),
        int(0),
        int(0),
        author.coalesce(old_rows.clone())?,
    ];
    let previous = scalar(
        author.typed_kernel(MvNumericKernel::CountApply, &previous_args)?,
        "__mv_count_apply",
        previous_args,
        author.overflow,
    )?;
    let changed = author.operator(
        OperatorFunction::Identical,
        vec![column(&changed_col), boolean(true)],
    )?;
    let mut fields = vec![
        ("relation".into(), old.relation),
        ("hash".into(), column(&old.hash)),
    ];
    fields.extend(keys.iter().map(|key| (key.name.clone(), column(key))));
    let identity_count = fields.len();
    fields.extend([
        ("old_rows".into(), old_rows),
        ("old_previous".into(), old_value),
        ("new_rows".into(), new_rows),
        ("checked_previous".into(), previous),
        ("needs_repair".into(), changed),
    ]);
    let touched = project(old.plan, fields, author.factory);
    let touched_columns = crate::planner::plan_output_columns(&touched)?;
    assemble_repair_scope(
        author,
        layout,
        CheckedScopeInput {
            reads: sources.scope,
            cte,
            touched,
            identity_count,
            repair_flag: identity_count + 4,
            checked_rows: touched_columns[identity_count + 2].column_id,
            checked_states: Box::new([RepairStateCheck::Count(
                touched_columns[identity_count + 3].column_id,
            )]),
        },
        |author, checked, repaired| stitch(author, checked, repaired, layout, *state_slot),
    )
}

pub(super) fn prepare_repair_sources(
    author: &mut Author<'_>,
    input: &LogicalPlanNode,
    grouped: &LogicalAggregateNode,
    raw: &LogicalPlanNode,
    request: RepairSourceRequest<'_>,
) -> Result<PreparedRepairSources, SqlCompileError> {
    let RepairSourceRequest {
        window,
        occurrence,
        sliced_to,
    } = request;
    let mut fixed_raw = raw.clone();
    let delta_binding = bind_to(&mut fixed_raw, window, occurrence, author.control)?;
    let mut delta = fixed_raw.clone();
    let action = bind_window(&mut delta, window, author.factory, false)?;
    let mut original_to = replace_grouped_raw(input.clone(), fixed_raw)?;
    let to_binding = if let Some(slice) = sliced_to {
        if slice.occurrence() != occurrence
            || slice.snapshot_id() != window.to
            || slice.binding() == delta_binding
            || !has_direct_integral_key(grouped, raw, author.control)?
        {
            return Err(invalid(
                "scoped repair To slice lost its exact source or integer key",
            ));
        }
        bind_private_aggregate_partition_sources(
            &mut original_to,
            std::slice::from_ref(slice),
            author.control,
        )?;
        slice.binding()
    } else {
        delta_binding
    };
    Ok(PreparedRepairSources {
        delta,
        action,
        scope: RepairReadScope {
            original_to,
            probe_reads: Box::new([RequiredRepairRead::new(
                occurrence,
                window.table.clone(),
                to_binding,
                SqlScanKind::FrozenInputSet {
                    version: SqlTableVersionSelector::Snapshot(window.to),
                },
            )]),
            checked_reads: Box::new([RequiredRepairRead::new(
                occurrence,
                window.table.clone(),
                delta_binding,
                SqlScanKind::Delta {
                    from_snapshot_id: window.from,
                    to_snapshot_id: window.to,
                },
            )]),
        },
    })
}

fn prepare_joined_repair_sources(
    author: &mut Author<'_>,
    input: &LogicalPlanNode,
    raw: &LogicalPlanNode,
    windows: &[join_delta_source::SqlMvPrivateAggregateSourceWindow],
) -> Result<PreparedRepairSources, SqlCompileError> {
    let (delta, action) =
        join_delta_source::rewrite(raw.clone(), windows, author.factory, author.control)?;
    let mut fixed_raw = raw.clone();
    join_delta_source::freeze_repair_to(&mut fixed_raw, windows, author.control)?;
    let probe_reads = capture_joined_reads(&fixed_raw, author.control)?;
    if probe_reads.len() != windows.len()
        || probe_reads
            .iter()
            .zip(windows)
            .any(|(read, window)| read.occurrence() != window.occurrence)
    {
        return Err(invalid(
            "scoped JOIN To changed the ordered occurrence roster",
        ));
    }
    let checked_reads = capture_joined_reads(&delta, author.control)?;
    Ok(PreparedRepairSources {
        delta,
        action,
        scope: RepairReadScope {
            original_to: replace_grouped_raw(input.clone(), fixed_raw)?,
            probe_reads,
            checked_reads,
        },
    })
}

fn capture_joined_reads(
    root: &LogicalPlanNode,
    control: &dyn PureCompileControl,
) -> Result<Box<[RequiredRepairRead]>, SqlCompileError> {
    let mut stack = vec![root];
    let mut result = Vec::new();
    while let Some(node) = stack.pop() {
        control.checkpoint(CompilePhase::Validate, 0)?;
        if let LogicalPlanKind::Scan(scan) = &node.kind {
            let ScanSource::Sql(source) = &scan.table.source;
            result.push(RequiredRepairRead::from_sql(source)?);
        }
        stack.extend(node.children.iter().rev());
    }
    Ok(result.into_boxed_slice())
}

pub(super) fn assemble_repair_scope(
    author: &mut Author<'_>,
    layout: &SqlMvAggregateStateTableLayout,
    input: CheckedScopeInput,
    stitch: impl FnOnce(
        &mut Author<'_>,
        LogicalPlanNode,
        LogicalPlanNode,
    ) -> Result<LogicalPlanNode, SqlCompileError>,
) -> Result<ScopedRepairPlan, SqlCompileError> {
    let CheckedScopeInput {
        reads:
            RepairReadScope {
                original_to,
                probe_reads,
                checked_reads,
            },
        cte,
        touched,
        identity_count,
        repair_flag,
        checked_rows,
        checked_states,
    } = input;
    let touched_columns = crate::planner::plan_output_columns(&touched)?;
    let r = cte_consumer(author, cte, "scoped_repair_keys", &touched_columns);
    let r_cols = crate::planner::plan_output_columns(&r)?;
    let r = filter(r, column(&r_cols[repair_flag]));
    let r_keys = &r_cols[2..identity_count];
    let (exact_to, probe_hash, probe_keys) =
        restrict_with_scope(author, original_to, r, &r_cols[1], r_keys, layout)?;
    let required_scope = RequiredRepairScope {
        cte,
        probe_reads,
        checked_reads,
        hash_algorithm: layout.hash,
        probe_hash,
        build_hash: r_cols[1].column_id,
        probe_keys,
        build_keys: r_keys.iter().map(|key| key.column_id).collect(),
        build_flag: r_cols[repair_flag].column_id,
        producer_hash: touched_columns[1].column_id,
        producer_keys: touched_columns[2..identity_count]
            .iter()
            .map(|key| key.column_id)
            .collect(),
        producer_flag: touched_columns[repair_flag].column_id,
        producer_checked_rows: checked_rows,
        producer_checked_states: checked_states,
    };
    let repaired = build_state(
        &exact_to,
        layout,
        author.factory,
        author.installed,
        author.overflow,
        author.constants,
        author.control,
    )?;
    let checked = cte_consumer(
        author,
        cte,
        "scoped_repair_checked_groups",
        &touched_columns,
    );
    let stitched = stitch(author, checked, repaired)?;
    let produce = LogicalPlanNode::new(
        LogicalPlanKind::CTEProduce(PlanCTEProduceNode {
            cte_id: cte,
            output_columns: touched_columns,
        }),
        vec![touched],
        None,
    );
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::CTEAnchor(PlanCTEAnchorNode { cte_id: cte }),
        vec![produce, stitched],
        None,
    );
    Ok(ScopedRepairPlan {
        plan,
        required_scope,
    })
}

fn bigint(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, nullable)
}

fn null_bigint() -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: bigint(true),
    }
}

pub(super) fn identity_column(expr: &TypedExpr) -> Option<ColumnId> {
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
        _ => None,
    }
}

fn has_direct_integral_key(
    grouped: &LogicalAggregateNode,
    mut raw: &LogicalPlanNode,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    let [key] = grouped.group_by.as_slice() else {
        return Ok(false);
    };
    if !matches!(
        key.value_type.value_type().kind(),
        ValueKind::Scalar(DataType::Int32 | DataType::Int64)
    ) {
        return Ok(false);
    }
    let Some(mut id) = identity_column(key) else {
        return Ok(false);
    };
    let mut work =
        novarocks_type_contract::CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    loop {
        work.step()?;
        match &raw.kind {
            LogicalPlanKind::Scan(scan) => {
                work.finish()?;
                return Ok(scan.columns.iter().any(|column| column.column_id == id));
            }
            LogicalPlanKind::Project(project) => {
                let source = project
                    .items
                    .iter()
                    .find(|item| item.output_column_id == id)
                    .and_then(|item| identity_column(&item.expr));
                let Some(source) = source else {
                    return Ok(false);
                };
                id = source;
            }
            LogicalPlanKind::Filter(_) => {}
            _ => return Ok(false),
        }
        let [input] = raw.children.as_slice() else {
            return Ok(false);
        };
        raw = input;
    }
}

pub(super) fn original_grouped_input(
    input: &LogicalPlanNode,
) -> Result<(&PlanProjectNode, &LogicalAggregateNode, &LogicalPlanNode), SqlCompileError> {
    let (LogicalPlanKind::Project(output), [group]) = (&input.kind, input.children.as_slice())
    else {
        return Err(invalid(
            "scoped repair lost the original aggregate projection",
        ));
    };
    let (LogicalPlanKind::Aggregate(grouped), [raw]) = (&group.kind, group.children.as_slice())
    else {
        return Err(invalid("scoped repair lost the original grouped input"));
    };
    Ok((output, grouped, raw))
}

fn replace_grouped_raw(
    mut input: LogicalPlanNode,
    raw: LogicalPlanNode,
) -> Result<LogicalPlanNode, SqlCompileError> {
    original_grouped_input(&input)?;
    input.children[0].children[0] = raw;
    Ok(input)
}

#[recursive::recursive]
fn bind_to(
    input: &mut LogicalPlanNode,
    window: &StateWindow,
    occurrence: SqlMvRelationOccurrenceId,
    control: &dyn PureCompileControl,
) -> Result<SqlTableBindingId, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    match &mut input.kind {
        LogicalPlanKind::Filter(_) | LogicalPlanKind::Project(_) => {
            let [child] = input.children.as_mut_slice() else {
                return Err(invalid("scoped repair changed the To scan ancestry"));
            };
            bind_to(child, window, occurrence, control)
        }
        LogicalPlanKind::Scan(scan) => {
            let ScanSource::Sql(source) = &mut scan.table.source;
            let version = match source.kind {
                SqlScanKind::Data { version } | SqlScanKind::FrozenInputSet { version } => version,
                _ => return Err(invalid("scoped repair To is not an original data scan")),
            };
            if source.table.catalog != window.table.catalog
                || source.table.namespace != window.table.namespace
                || source.table.table != window.table.table
                || source
                    .mv_occurrence
                    .is_some_and(|actual| actual != occurrence)
                || !matches!(version, SqlTableVersionSelector::Current)
                    && version != SqlTableVersionSelector::Snapshot(window.to)
            {
                return Err(invalid(
                    "scoped repair To lost the exact original occurrence",
                ));
            }
            source.mv_occurrence = Some(occurrence);
            source.kind = SqlScanKind::FrozenInputSet {
                version: SqlTableVersionSelector::Snapshot(window.to),
            };
            Ok(source.binding)
        }
        _ => Err(invalid("scoped repair requires one original To scan")),
    }
}

fn cte_consumer(
    author: &mut Author<'_>,
    cte: CteId,
    alias: &str,
    sources: &[OutputColumn],
) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::CTEConsume(PlanCTEConsumeNode {
            cte_id: cte,
            alias: alias.into(),
            output_columns: sources
                .iter()
                .map(|source| author.output(&source.name, source.value_type.clone()))
                .collect(),
            producer_column_ids: sources.iter().map(|source| source.column_id).collect(),
        }),
        Vec::new(),
        None,
    )
}

fn restrict_with_scope(
    author: &mut Author<'_>,
    original: LogicalPlanNode,
    scope: LogicalPlanNode,
    scope_hash: &OutputColumn,
    scope_keys: &[OutputColumn],
    layout: &SqlMvAggregateStateTableLayout,
) -> Result<(LogicalPlanNode, ColumnId, Vec<ColumnId>), SqlCompileError> {
    let (_, grouped, input) = original_grouped_input(&original)?;
    let raw = input.clone();
    let mut columns = crate::planner::plan_output_columns(&raw)?;
    let mut ids = Vec::new();
    for (key, target) in grouped.group_by.iter().zip(scope_keys) {
        let id = identity_column(key)
            .ok_or_else(|| invalid("scoped repair requires materialized To group keys"))?;
        if lookup(&columns, id)?.value_type != target.value_type {
            return Err(invalid("scoped repair changed its exact nullable key type"));
        }
        ids.push(id);
    }
    if ids.len() != grouped.group_by.len() || ids.len() != scope_keys.len() {
        return Err(invalid("scoped repair lost part of its complete group key"));
    }
    let hash = author.output("repair_to_hash", scope_hash.value_type.clone());
    columns.push(hash.clone());
    let projected = LogicalPlanNode::new(
        LogicalPlanKind::PersistentGroupingHash(
            crate::optimizer::operator::PersistentGroupingHashOp {
                key_columns: ids.clone().into_boxed_slice(),
                output_columns: columns,
                algorithm: layout.hash,
            },
        ),
        vec![raw],
        None,
    );
    let mut condition = author.operator(
        OperatorFunction::Identical,
        vec![column(&hash), column(scope_hash)],
    )?;
    for (key, target) in grouped.group_by.iter().zip(scope_keys) {
        let matches = author.operator(
            OperatorFunction::Identical,
            vec![key.clone(), column(target)],
        )?;
        condition = and(condition, matches);
    }
    let semi = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::LeftSemi,
            condition: Some(condition),
        }),
        vec![projected, scope],
        None,
    );
    Ok((replace_grouped_raw(original, semi)?, hash.column_id, ids))
}

pub(super) fn bound_aggregate(
    author: &mut Author<'_>,
    name: &str,
    args: &[TypedExpr],
) -> Result<(AggregateCall, OutputColumn), SqlCompileError> {
    let binding = author.installed(
        &format!("builtin.aggregate/{name}/v1"),
        FunctionKind::Aggregate,
        args,
    )?;
    author.aggregate(name, args.to_vec(), binding)
}

fn stitch(
    author: &mut Author<'_>,
    touched: LogicalPlanNode,
    repaired: LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    state_slot: usize,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let identity = [layout.relation_id_column, layout.group_hash_column]
        .into_iter()
        .chain(relation.group_keys.iter().map(|key| key.column))
        .collect::<Vec<_>>();
    let identity_count = identity.len();
    let touch = crate::planner::plan_output_columns(&touched)?;
    let repair = crate::planner::plan_output_columns(&repaired)?;
    if touch.len() != identity_count + 5 || repair.len() != layout.state_columns.len() {
        return Err(invalid("scoped repair stitch changed an input shape"));
    }

    let mut left_fields = touch[..identity_count]
        .iter()
        .map(|column| (column.name.clone(), super::column(column)))
        .collect::<Vec<_>>();
    let mut right_fields = identity
        .iter()
        .zip(&touch)
        .map(|(ordinal, label)| (label.name.clone(), column(&repair[*ordinal])))
        .collect::<Vec<_>>();
    let payload = [
        ("touched", int(1), null_bigint()),
        ("repaired", null_bigint(), int(1)),
        ("old_rows", column(&touch[identity_count]), null_bigint()),
        (
            "old_previous",
            column(&touch[identity_count + 1]),
            null_bigint(),
        ),
        (
            "expected_rows",
            column(&touch[identity_count + 2]),
            null_bigint(),
        ),
        (
            "checked_previous",
            column(&touch[identity_count + 3]),
            null_bigint(),
        ),
        (
            "needs_repair",
            case(
                column(&touch[identity_count + 4]),
                int(1),
                int(0),
                bigint(false),
            ),
            null_bigint(),
        ),
        (
            "repair_rows",
            null_bigint(),
            column(&repair[relation.row_count_column]),
        ),
        ("repair_value", null_bigint(), column(&repair[state_slot])),
    ];
    let mut columns = touch[..identity_count]
        .iter()
        .map(|column| author.output(&column.name, column.value_type.clone()))
        .collect::<Vec<_>>();
    for (name, left, right) in payload {
        left_fields.push((name.into(), left));
        right_fields.push((name.into(), right));
        columns.push(author.output(name, bigint(true)));
    }
    let left = project(touched, left_fields, author.factory);
    let right = project(repaired, right_fields, author.factory);
    let union = LogicalPlanNode::new(
        LogicalPlanKind::Union(LogicalUnionNode {
            all: true,
            output_columns: columns.clone(),
        }),
        vec![left, right],
        None,
    );
    let (keys, values) = columns.split_at(identity_count);
    let mut reductions = Vec::new();
    for (ordinal, column) in values.iter().enumerate() {
        let name = if ordinal < 2 { "count" } else { "min" };
        reductions.push(bound_aggregate(author, name, &[super::column(column)])?);
    }
    let reduced = reductions
        .iter()
        .map(|(_, output)| output.clone())
        .collect::<Vec<_>>();
    let grouped = author.group(union, keys, reductions);
    let globals = relation.group_keys.is_empty();
    let mut inputs = vec![boolean(globals), column(&reduced[0]), column(&reduced[1])];
    // Includes expected rows and the original checked previous value.
    inputs.extend(reduced[4..].iter().map(column));
    let kernel = MvNumericKernel::DistinctRepairReceipt;
    let binding = author.typed_kernel(kernel, &inputs)?;
    if function_result(&binding)? != bigint(true) {
        return Err(invalid(
            "scoped repair receipt has a different required result type",
        ));
    }
    let selected = scalar(
        binding,
        "__mv_distinct_repair_receipt",
        inputs,
        author.overflow,
    )?;
    let chosen = author.output("_mv_checked_distinct", bigint(true));
    let mut items = crate::planner::plan_output_columns(&grouped)?
        .into_iter()
        .map(|output| ProjectItem {
            output_column_id: output.column_id,
            output_name: output.name.clone(),
            expr: column(&output),
        })
        .collect::<Vec<_>>();
    items.push(ProjectItem {
        output_column_id: chosen.column_id,
        output_name: chosen.name.clone(),
        expr: selected,
    });
    let projected = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![grouped],
        None,
    );
    // The only successful NULL is a global initial row outside the scope.
    let candidate = filter(projected, is_null(column(&chosen), true));
    let mut old = vec![None; layout.state_columns.len()];
    let mut new = vec![None; layout.state_columns.len()];
    for (state, key) in identity.into_iter().zip(keys) {
        old[state] = Some(key.clone());
        new[state] = Some(column(key));
    }
    old[relation.row_count_column] = Some(reduced[2].clone());
    old[state_slot] = Some(reduced[3].clone());
    let new_rows = author.coalesce(column(&reduced[4]))?;
    new[relation.row_count_column] = Some(new_rows.clone());
    new[state_slot] = Some(author.coalesce(column(&chosen))?);
    let old = old
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid("scoped repair lost a physical T value"))?;
    let old_rows = column(&old[relation.row_count_column]);
    author.events(candidate, layout, &old, new, old_rows, new_rows)
}
