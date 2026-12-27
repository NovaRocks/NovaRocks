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

//! Exact SQL artifacts for the private aggregate T and the visible S.

pub(super) mod branch_union;
pub(super) mod fan_in;
pub(super) mod incremental;
pub(super) mod join_delta_source;
pub(super) mod partition_replace;
mod reproducibility;

use super::{
    MvFirstRefreshPhysicalQuery, SqlMvFirstRefreshArtifact, SqlMvSnapshotPin,
    aggregate_projection_item, pin_state_sql,
};
use crate::column_value_type::ColumnValueType;
use crate::{
    analysis::{ExprKind, LiteralValue, TypedExpr},
    binding::{AggregateArgumentSource, PlanBindingAuthority, SqlFunctionBinding},
    column_id::ColumnRefFactory,
    common::{OutputColumn, group_representative::ambiguous_group_representative},
    compiler::{SqlCompileError, SqlFunctionCatalog, SqlMvContentApplyTarget},
    mv_refresh::VisibleAggregateOutput,
    planner::{
        imv_rewrite::action_column::ImvActionColumn,
        logical::{LogicalPlanKind, LogicalPlanNode},
        payload::{PlanProjectNode, PlanScanNode},
        table::{
            ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector,
            TableDef,
        },
    },
    planning::mv_aggregate_layout::{SqlMvAggregateStateCall, SqlMvAggregateStateTableLayout},
};
use arrow::datatypes::DataType;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_functions::{
    AggregateMaintenanceAdmission, AggregateMaintenanceKind, AggregateMaintenanceRole,
    FunctionArgument, FunctionBindingRequest, FunctionId, FunctionKind, FunctionResultType,
    MvExtremumKernel, MvNumericKernel, PureEngineFunctionCatalog,
};
use novarocks_functions::{AggregateSemantics, MvReduction};
use novarocks_scalar_types::{
    DecimalOverflowPolicy, FunctionValueType, PureCompileControl, ValueKind,
};
use novarocks_sql_parser::{ast, build};
use std::collections::{HashMap, HashSet};

#[path = "private_aggregate/sketch.rs"]
mod sketch;

pub(super) fn supports_append_sketch_layout(layout: &SqlMvAggregateStateTableLayout) -> bool {
    sketch::supports_append_layout(layout)
}

const OPERAND: &str = "_mv_operand_";
const GROUP_ROWS: &str = "_mv_group_rows";

pub(crate) enum PrivateAggregateComputation {
    Build {
        layout: SqlMvAggregateStateTableLayout,
    },
    BuildUnion {
        layout: SqlMvAggregateStateTableLayout,
        branches: usize,
    },
    Incremental {
        layout: SqlMvAggregateStateTableLayout,
        source: StateWindow,
        target: crate::compiler::SqlMvContentApplyTarget,
    },
    AppendOnlyExtrema {
        layout: SqlMvAggregateStateTableLayout,
        source: StateWindow,
        occurrence: crate::compiler::SqlMvRelationOccurrenceId,
        target: SqlMvContentApplyTarget,
    },
    AppendOnlySketch {
        layout: SqlMvAggregateStateTableLayout,
        source: StateWindow,
        occurrence: crate::compiler::SqlMvRelationOccurrenceId,
        target: SqlMvContentApplyTarget,
    },
    JoinIncremental {
        layout: SqlMvAggregateStateTableLayout,
        windows: Vec<join_delta_source::SqlMvPrivateAggregateSourceWindow>,
        target: SqlMvContentApplyTarget,
    },
    UnionIncremental {
        layout: SqlMvAggregateStateTableLayout,
        windows: Vec<branch_union::SqlMvPrivateAggregateBranchWindow>,
        target: SqlMvContentApplyTarget,
    },
    FanInIncremental {
        layout: SqlMvAggregateStateTableLayout,
        windows: Vec<join_delta_source::SqlMvPrivateAggregateSourceWindow>,
        target: SqlMvContentApplyTarget,
    },
    PartitionReplace {
        layout: SqlMvAggregateStateTableLayout,
        scope: partition_replace::PartitionReplacement,
    },
    Project {
        layout: SqlMvAggregateStateTableLayout,
        visible_outputs: Vec<VisibleAggregateOutput>,
        window: Option<StateWindow>,
    },
}

impl PrivateAggregateComputation {
    pub(super) fn analysis_purpose(&self) -> crate::analyzer::QueryAnalysisPurpose {
        use crate::analyzer::QueryAnalysisPurpose;
        let layout = match self {
            Self::Build { layout }
            | Self::BuildUnion { layout, .. }
            | Self::PartitionReplace { layout, .. }
            | Self::AppendOnlySketch { layout, .. } => layout,
            _ => return QueryAnalysisPurpose::Ordinary,
        };
        analysis_purpose_for_layout(layout)
    }
}

pub(super) fn analysis_purpose_for_layout(
    layout: &SqlMvAggregateStateTableLayout,
) -> crate::analyzer::QueryAnalysisPurpose {
    use crate::analyzer::QueryAnalysisPurpose;
    if layout
        .relations
        .iter()
        .flat_map(|relation| &relation.calls)
        .any(|call| call.sketch_accuracy.is_some())
    {
        QueryAnalysisPurpose::PrivateAggregateMaintenance
    } else {
        QueryAnalysisPurpose::Ordinary
    }
}

pub(crate) struct StateWindow {
    pub(super) table: TableIdentity,
    pub(super) from: i64,
    pub(super) to: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlMvPrivateAggregatePlanAvailability {
    Unsupported,
    Complete,
    CompleteAndIncremental,
}

impl SqlMvPrivateAggregatePlanAvailability {
    pub const fn can_build_complete(self) -> bool {
        matches!(self, Self::Complete | Self::CompleteAndIncremental)
    }

    pub const fn can_apply_incremental(self) -> bool {
        matches!(self, Self::CompleteAndIncremental)
    }
}

/// Check the shape supported by the private producers against the
/// actual admitted calls. Connector window and preservation facts are checked
/// separately against the corresponding captured bindings.
pub fn private_aggregate_plan_availability(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> SqlMvPrivateAggregatePlanAvailability {
    use SqlMvPrivateAggregatePlanAvailability::{Complete, CompleteAndIncremental, Unsupported};

    if matches!(query.body.as_ref(), ast::SetExpr::SetOperation(_)) {
        return if branch_union::complete_shape(functions, query, layout).is_ok() {
            Complete
        } else {
            Unsupported
        };
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Unsupported;
    };
    let [relation] = layout.relations.as_slice() else {
        return Unsupported;
    };
    if query.with.is_some()
        || !query.modifiers.is_empty()
        || !query.session_properties.is_empty()
        || !query.functions.is_empty()
    {
        return Unsupported;
    }
    let Some((calls, _)) = complete_select_shape(functions, select, layout, relation, 0) else {
        return Unsupported;
    };
    let table = select
        .from
        .as_ref()
        .and_then(crate::planning::mv::plain_table)
        .map(|(table, _)| table);
    if table.is_none_or(|table| table.query_period.is_some() || table.branch.is_some())
        || relation
            .calls
            .iter()
            .any(|call| !incremental::admits_call(call))
    {
        return Complete;
    }
    if has_exact_incremental_operands(&calls, &relation.calls) {
        CompleteAndIncremental
    } else {
        Complete
    }
}

fn complete_select_shape(
    functions: &dyn SqlFunctionCatalog,
    select: &ast::Select,
    layout: &SqlMvAggregateStateTableLayout,
    relation: &crate::planning::mv_aggregate_layout::SqlMvAggregateStateRelation,
    key_offset: usize,
) -> Option<(
    Vec<crate::planning::mv::AggregateCallShape>,
    Vec<VisibleAggregateOutput>,
)> {
    use crate::mv_refresh::AggregateFunctionKind;

    if select.distinct
        || select.having.is_some()
        || !select.windows.is_empty()
        || !select.modifiers.is_empty()
    {
        return None;
    }
    let Ok((keys, calls, visible)) =
        crate::planning::mv::classify_private_aggregate_select_outputs(functions, select)
    else {
        return None;
    };
    if keys.len() + key_offset != relation.group_keys.len()
        || calls.len() != relation.calls.len()
        || calls.iter().zip(&relation.calls).any(|(raw, bound)| {
            !can_build_call(bound)
                || !(matches!(
                    (raw.function, bound.contract.semantics()),
                    (AggregateFunctionKind::Count, AggregateSemantics::Count)
                        | (AggregateFunctionKind::Sum, AggregateSemantics::Sum)
                        | (AggregateFunctionKind::Avg, AggregateSemantics::Average)
                        | (AggregateFunctionKind::BoolAnd, AggregateSemantics::And)
                        | (AggregateFunctionKind::BoolOr, AggregateSemantics::Or)
                        | (AggregateFunctionKind::Min, AggregateSemantics::Min)
                        | (AggregateFunctionKind::Max, AggregateSemantics::Max)
                ) || (raw.function == AggregateFunctionKind::CountDistinct
                    && stores_original_result(bound))
                    || (raw.function == AggregateFunctionKind::ApproxCountDistinct
                        && sketch::supports(bound)))
        })
    {
        return None;
    }
    if visible.iter().any(|output| match output {
        VisibleAggregateOutput::GroupKey(ordinal) => relation
            .group_keys
            .get(*ordinal + key_offset)
            .and_then(|key| layout.state_columns.get(key.column))
            .is_none_or(|column| ambiguous_group_representative(column.value_type.value_type())),
        VisibleAggregateOutput::Aggregate(_) => false,
    }) {
        return None;
    }
    Some((calls, visible))
}

/// Check the narrow executable COUNT(DISTINCT BIGINT) repair shape. The
/// application separately proves and binds the exact source and T endpoints.
pub fn private_aggregate_distinct_repair_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    private_aggregate_distinct_repair_operand_column(functions, query, layout).is_some()
}

/// Return the direct operand of the exact repair shape. A name at this
/// boundary still needs the original resolved source field identity.
pub fn private_aggregate_distinct_repair_operand_column(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> Option<ast::Ident> {
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete()
        || !incremental::admits_scoped_distinct_layout(layout)
    {
        return None;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let (source, _) = crate::planning::mv::plain_table(select.from.as_ref()?)?;
    if source.query_period.is_some() || source.branch.is_some() || select.selection.is_some() {
        return None;
    }
    let (groups, calls, _) =
        crate::planning::mv::classify_aggregate_select_outputs(functions, select).ok()?;
    let [call] = calls.as_slice() else {
        return None;
    };
    if call.function != crate::mv_refresh::AggregateFunctionKind::CountDistinct
        || groups
            .iter()
            .any(|group| !matches!(group.expr, ast::Expr::Identifier(_)))
    {
        return None;
    }
    let crate::planning::mv::AggregateInput::Expr(operand) = &call.input else {
        return None;
    };
    match operand.as_ref() {
        ast::Expr::Identifier(identifier) => Some(identifier.clone()),
        _ => None,
    }
}

/// Return the direct input field of one reproducible ordinary BIGINT AVG.
/// The refresh application establishes the exact connector field separately.
pub fn private_aggregate_scoped_bigint_average_operand_column(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> Option<ast::Ident> {
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete()
        || !incremental::admits_scoped_bigint_average_layout(layout)
    {
        return None;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let (source, _) = crate::planning::mv::plain_table(select.from.as_ref()?)?;
    if source.query_period.is_some() || source.branch.is_some() || select.selection.is_some() {
        return None;
    }
    let (groups, calls, _) =
        crate::planning::mv::classify_aggregate_select_outputs(functions, select).ok()?;
    let [call] = calls.as_slice() else {
        return None;
    };
    if call.function != crate::mv_refresh::AggregateFunctionKind::Avg
        || groups
            .iter()
            .any(|group| !matches!(group.expr, ast::Expr::Identifier(_)))
    {
        return None;
    }
    let crate::planning::mv::AggregateInput::Expr(operand) = &call.input else {
        return None;
    };
    match operand.as_ref() {
        ast::Expr::Identifier(identifier) => Some(identifier.clone()),
        _ => None,
    }
}

fn has_exact_incremental_operands(
    calls: &[crate::planning::mv::AggregateCallShape],
    bound: &[SqlMvAggregateStateCall],
) -> bool {
    use crate::planning::mv::AggregateInput;
    calls.len() == bound.len()
        && calls
            .iter()
            .zip(bound)
            .all(|(raw, bound)| match &raw.input {
                AggregateInput::Star => bound.contract.input().is_none(),
                AggregateInput::Expr(_) => bound.contract.input().is_some(),
            })
}

/// Check the executable signed extrema repair shape for a single source.
/// The application separately establishes the exact source window and cost.
pub fn private_aggregate_scoped_extrema_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete()
        || !incremental::admits_scoped_extrema_layout(layout)
    {
        return false;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let plain = select
        .from
        .as_ref()
        .and_then(crate::planning::mv::plain_table);
    let Ok((groups, calls, _)) =
        crate::planning::mv::classify_aggregate_select_outputs(functions, select)
    else {
        return false;
    };
    plain.is_some_and(|(table, _)| table.query_period.is_none() && table.branch.is_none())
        && select.selection.is_none()
        && groups
            .iter()
            .all(|group| matches!(group.expr, ast::Expr::Identifier(_)))
        && calls.iter().all(|call| {
            matches!(
                call.function,
                crate::mv_refresh::AggregateFunctionKind::Min
                    | crate::mv_refresh::AggregateFunctionKind::Max
            ) && matches!(&call.input, crate::planning::mv::AggregateInput::Expr(operand)
                    if matches!(operand.as_ref(), ast::Expr::Identifier(_)))
        })
}

/// Private integral extrema can share the signed producer after the
/// application proves an insert-only window bound to the original source.
pub fn private_aggregate_append_only_extrema_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete() {
        return false;
    }
    let (ast::SetExpr::Select(select), [relation]) =
        (query.body.as_ref(), layout.relations.as_slice())
    else {
        return false;
    };
    let plain = select
        .from
        .as_ref()
        .and_then(crate::planning::mv::plain_table);
    let Ok((_, calls, _)) =
        crate::planning::mv::classify_aggregate_select_outputs(functions, select)
    else {
        return false;
    };
    plain.is_some_and(|(table, _)| table.query_period.is_none() && table.branch.is_none())
        && has_exact_incremental_operands(&calls, &relation.calls)
        && relation
            .calls
            .iter()
            .any(incremental::admits_append_extremum)
        && relation
            .calls
            .iter()
            .all(|call| incremental::admits_call(call) || incremental::admits_append_extremum(call))
}

/// One BIGINT Trino sketch with a direct INTEGER or BIGINT group key,
/// eligible only for a separately certified insert-only window.
pub fn private_aggregate_append_only_sketch_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    use crate::planning::mv::AggregateInput;
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete()
        || !sketch::supports_append_layout(layout)
    {
        return false;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let plain = select
        .from
        .as_ref()
        .and_then(crate::planning::mv::plain_table);
    let Ok((groups, calls, _)) =
        crate::planning::mv::classify_private_aggregate_select_outputs(functions, select)
    else {
        return false;
    };
    select.selection.is_none()
        && plain.is_some_and(|(table, _)| table.query_period.is_none() && table.branch.is_none())
        && matches!(groups.as_slice(), [group] if matches!(group.expr, ast::Expr::Identifier(_)))
        && matches!(calls.as_slice(), [call]
            if call.function == crate::mv_refresh::AggregateFunctionKind::ApproxCountDistinct
                && matches!(&call.input, AggregateInput::Expr(operand)
                    if matches!(operand.as_ref(), ast::Expr::Identifier(_))))
}

/// The exact signed HLL path shares the append author's shape but
/// consumes a connector-qualified Difference where negative rows are possible.
pub fn private_aggregate_scoped_sketch_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    private_aggregate_append_only_sketch_available(functions, query, layout)
}

fn stores_original_result(call: &SqlMvAggregateStateCall) -> bool {
    matches!(
        call.contract.components(),
        [component] if component.role == AggregateMaintenanceRole::PreviousResult
    )
}

fn can_build_call(call: &SqlMvAggregateStateCall) -> bool {
    call.contract.admission() == AggregateMaintenanceAdmission::Supported
        || call
            .contract
            .supports_complete_decimal_average_count_proof()
        || reproducibility::is_proof_bound_bigint_average(call)
}

pub fn prepare_private_aggregate_state_build(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    pin: &SqlMvSnapshotPin,
    layout: &SqlMvAggregateStateTableLayout,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete() {
        return Err("private aggregate state build has no exact admitted producer".into());
    }
    if matches!(query.body.as_ref(), ast::SetExpr::SetOperation(_)) {
        return branch_union::prepare_build(
            functions,
            query,
            pin,
            layout,
            current_catalog,
            current_database,
        );
    }
    let has_exact_aggregate_fan_in =
        fan_in::private_aggregate_fan_in_incremental_available(functions, query, layout);
    let mut query = query.clone();
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        return Err("aggregate state build requires a supported bound SELECT shape".into());
    };
    prepare_state_select(functions, select, layout, 0)?;
    let query = pin_state_sql(&query, pin, current_catalog, current_database)?;
    let mut artifact = SqlMvFirstRefreshArtifact::from_physical(MvFirstRefreshPhysicalQuery {
        query: Box::new(query),
        root_hash_column: layout.state_columns[layout.group_hash_column]
            .ddl
            .name
            .clone(),
    });
    artifact.captured_sources = pin.uses_captured_sources();
    artifact.has_exact_aggregate_fan_in = has_exact_aggregate_fan_in;
    artifact.private_aggregate = Some(PrivateAggregateComputation::Build {
        layout: layout.clone(),
    });
    Ok(artifact)
}

fn prepare_state_select(
    functions: &dyn SqlFunctionCatalog,
    select: &mut ast::Select,
    layout: &SqlMvAggregateStateTableLayout,
    key_offset: usize,
) -> Result<(), String> {
    let (keys, aggregates, visible) =
        crate::planning::mv::classify_private_aggregate_select_outputs(functions, select)?;
    let relation = relation(layout).map_err(|error| error.to_string())?;
    if keys.len() + key_offset != relation.group_keys.len()
        || aggregates.len() != relation.calls.len()
    {
        return Err("aggregate state build differs from its bound private layout".into());
    }
    let mut projection = keys
        .into_iter()
        .zip(&relation.group_keys[key_offset..])
        .map(|(group, key)| {
            aggregate_projection_item(group.expr, &layout.state_columns[key.column].ddl.name)
        })
        .collect::<Vec<_>>();
    for (item, visibility) in select.projection.iter().zip(visible) {
        let VisibleAggregateOutput::Aggregate(ordinal) = visibility else {
            continue;
        };
        let ast::SelectItem::SingleColumn(item) = item else {
            return Err("aggregate state build has no exact original aggregate expression".into());
        };
        projection.push(aggregate_projection_item(
            item.expression.clone(),
            &format!("{OPERAND}{ordinal}"),
        ));
    }
    projection.push(aggregate_projection_item(build::count_star(), GROUP_ROWS));
    select.projection = projection.into();
    Ok(())
}

pub fn prepare_private_aggregate_result_projection(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    state_table: &TableIdentity,
    state_snapshot: i64,
    layout: &SqlMvAggregateStateTableLayout,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_private_aggregate_result(functions, query, state_table, state_snapshot, layout, None)
}

pub fn prepare_private_aggregate_result_window(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    state_table: &TableIdentity,
    from: i64,
    to: i64,
    layout: &SqlMvAggregateStateTableLayout,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    if from < 0 || to < 0 || from == to {
        return Err("private state change window requires two distinct exact snapshots".into());
    }
    prepare_private_aggregate_result(
        functions,
        query,
        state_table,
        to,
        layout,
        Some(StateWindow {
            table: state_table.clone(),
            from,
            to,
        }),
    )
}

fn prepare_private_aggregate_result(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    state_table: &TableIdentity,
    state_snapshot: i64,
    layout: &SqlMvAggregateStateTableLayout,
    window: Option<StateWindow>,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let visible_outputs = match query.body.as_ref() {
        ast::SetExpr::Select(select) => {
            crate::planning::mv::classify_private_aggregate_select_outputs(functions, select)?.2
        }
        ast::SetExpr::SetOperation(_) => {
            branch_union::complete_shape(functions, query, layout)?.visible_outputs
        }
        _ => return Err("aggregate result projection requires an admitted complete shape".into()),
    };
    let exact_name = build::object_name(
        [
            &state_table.catalog,
            &state_table.namespace,
            &state_table.table,
        ]
        .into_iter()
        .map(|name| build::ident(name.to_owned(), true))
        .collect(),
    )
    .map_err(|error| error.to_string())?;
    let projection = layout
        .state_columns
        .iter()
        .map(|column| {
            let ident = build::identifier(build::ident(column.ddl.name.clone(), true));
            novarocks_sql_parser::printer::print_expression(&ident)
                .map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let sql = format!(
        "SELECT {projection} FROM {} FOR VERSION AS OF {state_snapshot}",
        novarocks_sql_parser::printer::print_object_name(&exact_name),
    );
    let projected =
        novarocks_sql_parser::parser::parse_query(&sql).map_err(|error| error.to_string())?;
    let mut artifact = SqlMvFirstRefreshArtifact::from_physical(MvFirstRefreshPhysicalQuery {
        query: Box::new(projected),
        root_hash_column: String::new(),
    });
    artifact.private_aggregate = Some(PrivateAggregateComputation::Project {
        layout: layout.clone(),
        visible_outputs,
        window,
    });
    Ok(artifact)
}

pub(crate) fn rewrite(
    private: PrivateAggregateComputation,
    input: &LogicalPlanNode,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    match private {
        PrivateAggregateComputation::Build { layout } => build_state(
            input, &layout, factory, installed, overflow, constants, control,
        ),
        PrivateAggregateComputation::BuildUnion { layout, branches } => branch_union::rewrite(
            input, &layout, branches, factory, installed, overflow, constants, control,
        ),
        PrivateAggregateComputation::Incremental {
            layout,
            source,
            target,
        } => incremental::rewrite(
            input,
            &layout,
            incremental::SignedSource::Single(&source),
            &target,
            factory,
            installed,
            overflow,
            constants,
            control,
        ),
        PrivateAggregateComputation::AppendOnlyExtrema {
            layout,
            source,
            occurrence,
            target,
        } => incremental::rewrite(
            input,
            &layout,
            incremental::SignedSource::AppendOnlyExtrema {
                window: &source,
                occurrence,
            },
            &target,
            factory,
            installed,
            overflow,
            constants,
            control,
        ),
        PrivateAggregateComputation::AppendOnlySketch {
            layout,
            source,
            occurrence,
            target,
        } => incremental::rewrite(
            input,
            &layout,
            incremental::SignedSource::AppendOnlySketch {
                window: &source,
                occurrence,
            },
            &target,
            factory,
            installed,
            overflow,
            constants,
            control,
        ),
        PrivateAggregateComputation::JoinIncremental {
            layout,
            windows,
            target,
        } => incremental::rewrite(
            input,
            &layout,
            incremental::SignedSource::Join(&windows),
            &target,
            factory,
            installed,
            overflow,
            constants,
            control,
        ),
        PrivateAggregateComputation::UnionIncremental {
            layout,
            windows,
            target,
        } => incremental::rewrite_union(
            input, &layout, &windows, &target, factory, installed, overflow, constants, control,
        ),
        PrivateAggregateComputation::FanInIncremental {
            layout,
            windows,
            target,
        } => incremental::rewrite(
            input,
            &layout,
            incremental::SignedSource::FanIn(&windows),
            &target,
            factory,
            installed,
            overflow,
            constants,
            control,
        ),
        PrivateAggregateComputation::PartitionReplace { layout, scope } => {
            partition_replace::rewrite(
                input, &layout, &scope, factory, installed, overflow, constants, control,
            )
        }
        PrivateAggregateComputation::Project {
            layout,
            visible_outputs,
            window,
        } => {
            let mut result = project_result(
                input,
                &layout,
                &visible_outputs,
                factory,
                installed,
                overflow,
                control,
            )?;
            if let Some(window) = window {
                bind_result_window(&mut result, &window, factory)?;
            }
            Ok(result)
        }
    }
}

pub(crate) enum DistinctRepairSource<'a> {
    Single {
        window: &'a StateWindow,
        occurrence: crate::compiler::SqlMvRelationOccurrenceId,
        sliced_to: Option<&'a super::SqlMvPartitionSourceBinding>,
    },
    Join(&'a [join_delta_source::SqlMvPrivateAggregateSourceWindow]),
}

pub(crate) fn rewrite_distinct_repair_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: DistinctRepairSource<'_>,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<
    (
        LogicalPlanNode,
        crate::planner::physical::required_repair_scope::RequiredRepairScope,
    ),
    SqlCompileError,
> {
    // The direct original source leaves do not own a CTE identity.
    let candidate = incremental::rewrite_scoped_distinct_candidate(
        input, layout, source, 0, target, factory, installed, overflow, constants, control,
    )?;
    Ok((candidate.plan, candidate.required_scope))
}

#[expect(
    clippy::too_many_arguments,
    reason = "SQL authoring retains its exact definition, scope and function facts"
)]
pub(crate) fn rewrite_extrema_repair_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: &StateWindow,
    occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    sliced_to: Option<&super::SqlMvPartitionSourceBinding>,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<
    (
        LogicalPlanNode,
        crate::planner::physical::required_repair_scope::RequiredRepairScope,
    ),
    SqlCompileError,
> {
    // The single original scan and its projections have no prior CTE.
    let candidate = incremental::rewrite_scoped_extrema_candidate(
        input, layout, source, occurrence, sliced_to, 0, target, factory, installed, overflow,
        constants, control,
    )?;
    Ok((candidate.plan, candidate.required_scope))
}

#[expect(
    clippy::too_many_arguments,
    reason = "SQL authoring retains its exact definition, scope and function facts"
)]
pub(crate) fn rewrite_bigint_average_repair_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: &StateWindow,
    occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    sliced_to: Option<&super::SqlMvPartitionSourceBinding>,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<
    (
        LogicalPlanNode,
        crate::planner::physical::required_repair_scope::RequiredRepairScope,
    ),
    SqlCompileError,
> {
    // The single original scan and its projections have no prior CTE.
    let candidate = incremental::rewrite_scoped_bigint_average_candidate(
        input, layout, source, occurrence, sliced_to, 0, target, factory, installed, overflow,
        constants, control,
    )?;
    Ok((candidate.plan, candidate.required_scope))
}

#[expect(
    clippy::too_many_arguments,
    reason = "SQL authoring retains its exact definition, scope and function facts"
)]
pub(crate) fn rewrite_sketch_repair_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: &StateWindow,
    occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    sliced_to: Option<&super::SqlMvPartitionSourceBinding>,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<
    (
        LogicalPlanNode,
        crate::planner::physical::required_repair_scope::RequiredRepairScope,
    ),
    SqlCompileError,
> {
    // The single original scan and its projections have no prior CTE.
    let candidate = incremental::rewrite_scoped_sketch_candidate(
        input, layout, source, occurrence, sliced_to, 0, target, factory, installed, overflow,
        constants, control,
    )?;
    Ok((candidate.plan, candidate.required_scope))
}

fn bind_result_window(
    plan: &mut LogicalPlanNode,
    window: &StateWindow,
    factory: &mut ColumnRefFactory,
) -> Result<OutputColumn, SqlCompileError> {
    bind_window(plan, window, factory, true)
}

fn bind_window(
    plan: &mut LogicalPlanNode,
    window: &StateWindow,
    factory: &mut ColumnRefFactory,
    require_explicit_version: bool,
) -> Result<OutputColumn, SqlCompileError> {
    match &mut plan.kind {
        LogicalPlanKind::Scan(scan) => {
            let ScanSource::Sql(source) = &mut scan.table.source;
            if source.table.catalog != window.table.catalog
                || source.table.namespace != window.table.namespace
                || source.table.table != window.table.table
                || !match source.kind {
                    SqlScanKind::Data {
                        version: SqlTableVersionSelector::Snapshot(id),
                    }
                    | SqlScanKind::FrozenInputSet {
                        version: SqlTableVersionSelector::Snapshot(id),
                    } => id == window.to,
                    SqlScanKind::Data {
                        version: SqlTableVersionSelector::Current,
                    } => !require_explicit_version,
                    _ => false,
                }
            {
                return Err(invalid(
                    "private state change window lost its exact versioned relation",
                ));
            }
            source.kind = SqlScanKind::Delta {
                from_snapshot_id: window.from,
                to_snapshot_id: window.to,
            };
            let id = factory.create(
                None,
                ImvActionColumn::NAME.to_owned(),
                FunctionValueType::new(DataType::Int8, false),
            );
            let action = ImvActionColumn::output_column(id);
            scan.columns.push(action.clone());
            ImvActionColumn::ensure_metadata_column(
                &mut scan.table.iceberg_row_lineage_metadata_columns,
            );
            Ok(action)
        }
        LogicalPlanKind::Project(projection) => {
            let [input] = plan.children.as_mut_slice() else {
                return Err(invalid("private state projection changed its input arity"));
            };
            let action = bind_window(input, window, factory, require_explicit_version)?;
            let output_column_id =
                factory.create(None, action.name.clone(), action.value_type.clone());
            projection.items.push(crate::analysis::ProjectItem {
                expr: column(&action),
                output_name: action.name.clone(),
                output_column_id,
            });
            Ok(ImvActionColumn::output_column(output_column_id))
        }
        LogicalPlanKind::Filter(_) if !require_explicit_version => {
            let [input] = plan.children.as_mut_slice() else {
                return Err(invalid(
                    "private aggregate source filter changed its input arity",
                ));
            };
            bind_window(input, window, factory, require_explicit_version)
        }
        _ => Err(invalid(
            "private state window requires projection of its single exact relation",
        )),
    }
}

fn relation(
    layout: &SqlMvAggregateStateTableLayout,
) -> Result<&crate::planning::mv_aggregate_layout::SqlMvAggregateStateRelation, SqlCompileError> {
    let [relation] = layout.relations.as_slice() else {
        return Err(invalid(
            "private aggregate layout has no single exact state relation",
        ));
    };
    let mut columns = HashSet::new();
    for index in [
        layout.relation_id_column,
        layout.group_hash_column,
        relation.row_count_column,
    ]
    .into_iter()
    .chain(relation.group_keys.iter().map(|key| key.column))
    .chain(
        relation
            .calls
            .iter()
            .flat_map(|call| call.columns.iter().copied()),
    ) {
        if index >= layout.state_columns.len() || !columns.insert(index) {
            return Err(invalid(
                "private aggregate layout has an invalid durable field ordinal",
            ));
        }
    }
    if columns.len() != layout.state_columns.len() {
        return Err(invalid(
            "private aggregate layout has an unassigned durable field",
        ));
    }
    for call in &relation.calls {
        let components = call.contract.components();
        if call.columns.len() != components.len()
            || call
                .columns
                .iter()
                .zip(components)
                .any(|(index, component)| {
                    layout.state_columns[*index].value_type != component.value_type
                })
        {
            return Err(invalid(
                "private aggregate durable declarations differ from their exact call components",
            ));
        }
    }
    Ok(relation)
}

fn invalid(message: impl Into<String>) -> SqlCompileError {
    SqlCompileError::InvalidRequest(message.into())
}

fn project(
    input: LogicalPlanNode,
    outputs: Vec<(String, TypedExpr)>,
    factory: &mut ColumnRefFactory,
) -> LogicalPlanNode {
    let items = outputs
        .into_iter()
        .map(|(name, expr)| {
            let output_column_id = factory.create(None, name.clone(), expr.value_type.clone());
            crate::analysis::ProjectItem {
                expr,
                output_name: name,
                output_column_id,
            }
        })
        .collect();
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    )
}

fn column(column: &OutputColumn) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: column.column_id,
            qualifier: None,
            column: column.name.clone(),
        },
        value_type: column.value_type.clone(),
    }
}

// The private table admits NULL from a future mask even when this refresh
// groups by a required input. Widen only the stored key, after grouping.
fn stored_key(
    key: TypedExpr,
    overflow: DecimalOverflowPolicy,
) -> Result<TypedExpr, SqlCompileError> {
    if key.value_type.nullable() {
        return Ok(key);
    }
    let value_type = key
        .value_type
        .with_nullable(true)
        .map_err(|error| invalid(error.to_string()))?;
    Ok(TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: None,
            target: key.value_type.data_type().clone(),
            expr: ast::AstBox::new(key),
            decimal_overflow_policy: overflow,
        },
        value_type,
    })
}

fn kernel_args(arguments: &[TypedExpr]) -> Vec<FunctionArgument> {
    arguments
        .iter()
        .map(|argument| FunctionArgument::Value {
            value_type: argument.value_type.clone(),
            constant: match &argument.kind {
                ExprKind::Constant(value) => Some(value.clone()),
                _ => None,
            },
        })
        .collect()
}

fn function_result(
    binding: &novarocks_functions::ResolvedFunctionBinding,
) -> Result<FunctionValueType, SqlCompileError> {
    match &binding.selected.result_type {
        FunctionResultType::Scalar(value) => Ok(value.clone()),
        _ => Err(invalid(
            "private aggregate kernel has no scalar result declaration",
        )),
    }
}

fn scalar(
    binding: novarocks_functions::ResolvedFunctionBinding,
    label: &'static str,
    args: Vec<TypedExpr>,
    overflow: DecimalOverflowPolicy,
) -> Result<TypedExpr, SqlCompileError> {
    let value_type = function_result(&binding)?;
    let binding = SqlFunctionBinding::from_plan(
        PlanBindingAuthority::MvRefresh(super::BindingAuthority(())),
        binding,
        overflow,
    );
    Ok(TypedExpr {
        value_type,
        kind: ExprKind::FunctionCall {
            name: label.into(),
            args: args.into(),
            distinct: false,
            volatility: binding.semantics.volatility,
            binding,
        },
    })
}

fn numeric_finish(
    call: &SqlMvAggregateStateCall,
    storage: &[OutputColumn],
    group_rows: usize,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<TypedExpr, SqlCompileError> {
    let [first, second] = call.columns.as_slice() else {
        return Err(invalid(
            "private numeric result has a different durable component count",
        ));
    };
    let get = |index: usize| {
        storage
            .get(index)
            .map(column)
            .ok_or_else(|| invalid("private numeric component is absent"))
    };
    let args = vec![
        get(*first)?,
        get(*second)?,
        get(group_rows)?,
        numeric_input_witness(call)?,
    ];
    let arguments = kernel_args(&args);
    let (name, kernel) = match call.contract.semantics() {
        AggregateSemantics::Sum => ("__mv_sum_finish", MvNumericKernel::SumFinalize),
        AggregateSemantics::Average => (
            "__mv_avg_decimal_finish",
            MvNumericKernel::AvgDecimalFinalize,
        ),
        AggregateSemantics::And => ("__mv_bool_and_finish", MvNumericKernel::BoolAndFinalize),
        AggregateSemantics::Or => ("__mv_bool_or_finish", MvNumericKernel::BoolOrFinalize),
        _ => return Err(invalid("private numeric result has no exact finalizer")),
    };
    let binding = kernel
        .bind(
            installed.metadata(),
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
        .map_err(SqlCompileError::from)?;
    if function_result(&binding)? != *call.contract.result() {
        return Err(invalid(
            "private numeric state finalizes a different original result declaration",
        ));
    }
    scalar(binding, name, args, overflow)
}

fn numeric_input_witness(call: &SqlMvAggregateStateCall) -> Result<TypedExpr, SqlCompileError> {
    let input = call
        .contract
        .input()
        .ok_or_else(|| invalid("private numeric state lacks an original argument type"))?;
    let witness = if input.nullable() {
        LiteralValue::Null
    } else {
        match input.data_type() {
            DataType::Boolean => LiteralValue::Bool(false),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                LiteralValue::Int(0)
            }
            DataType::Decimal128(_, _) => LiteralValue::Decimal("0".to_owned()),
            DataType::FixedSizeBinary(16) => LiteralValue::LargeInt(0),
            _ => {
                return Err(invalid(
                    "private numeric witness has an unsupported value domain",
                ));
            }
        }
    };
    Ok(TypedExpr {
        kind: ExprKind::Literal(witness),
        value_type: input.clone(),
    })
}

fn project_result(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    visible: &[VisibleAggregateOutput],
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let storage = crate::planner::plan_output_columns(input)?;
    if storage.len() != layout.state_columns.len()
        || !storage
            .iter()
            .zip(&layout.state_columns)
            .all(|(read, state)| read.name == state.ddl.name && read.value_type == state.value_type)
        || visible.len() != layout.visible_columns.len()
    {
        return Err(invalid(
            "private state read projection differs from its bound layout",
        ));
    }
    let outputs = visible
        .iter()
        .zip(&layout.visible_columns)
        .map(|(visible, decl)| {
            let value = match *visible {
                VisibleAggregateOutput::GroupKey(ordinal) => {
                    let key = relation
                        .group_keys
                        .get(ordinal)
                        .ok_or_else(|| invalid("private group state key is absent"))?;
                    column(&storage[key.column])
                }
                VisibleAggregateOutput::Aggregate(ordinal) => {
                    let call = relation
                        .calls
                        .get(ordinal)
                        .ok_or_else(|| invalid("private group state call is absent"))?;
                    match call.contract.semantics() {
                        name if name == AggregateSemantics::Count
                            || stores_original_result(call) =>
                        {
                            let [slot] = call.columns.as_slice() else {
                                return Err(invalid("private stored result has the wrong width"));
                            };
                            column(&storage[*slot])
                        }
                        AggregateSemantics::Sum
                        | AggregateSemantics::Average
                        | AggregateSemantics::And
                        | AggregateSemantics::Or => numeric_finish(
                            call,
                            &storage,
                            relation.row_count_column,
                            installed,
                            overflow,
                            control,
                        )?,
                        AggregateSemantics::ApproximateDistinct { .. } => {
                            let [slot] = call.columns.as_slice() else {
                                return Err(invalid("private sketch has a different state width"));
                            };
                            sketch::finish(
                                call,
                                column(&storage[*slot]),
                                installed,
                                overflow,
                                control,
                            )?
                        }
                        AggregateSemantics::Min | AggregateSemantics::Max => {
                            let [slot, ..] = call.columns.as_slice() else {
                                return Err(invalid("private extremum has no value component"));
                            };
                            let value = column(&storage[*slot]);
                            if &value.value_type != call.contract.result() {
                                return Err(invalid(
                                    "private extremum value differs from its original result",
                                ));
                            }
                            value
                        }
                        _ => {
                            return Err(invalid(
                                "private aggregate has no admitted state projection binding",
                            ));
                        }
                    }
                }
            };
            Ok((decl.name.clone(), value))
        })
        .collect::<Result<Vec<_>, SqlCompileError>>()?;
    Ok(project(input.clone(), outputs, factory))
}

fn complete_component(
    row: &OutputColumn,
    ordinal: usize,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<TypedExpr, SqlCompileError> {
    let value_type = FunctionValueType::new(DataType::Int32, false);
    let ordinal = i32::try_from(ordinal)
        .map_err(|_| invalid("private state component ordinal exceeds INTEGER"))?;
    let value = novarocks_expression::typing::admit_syntax_constant(
        &LiteralValue::Int(i64::from(ordinal)),
        &value_type,
        constants,
        control,
    )
    .map_err(SqlCompileError::from)?;
    let args = vec![
        column(row),
        TypedExpr {
            kind: ExprKind::Constant(value),
            value_type,
        },
    ];
    let arguments = kernel_args(&args);
    let binding = installed
        .metadata()
        .resolve_bound_trusted_by_id(
            &FunctionId::try_new("builtin.scalar/__row_field/v1")
                .expect("static ROW field identity"),
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
        .map_err(SqlCompileError::from)?;
    scalar(binding, "__row_field", args, overflow)
}

fn build_state(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    build_state_branch(
        input, layout, None, factory, installed, overflow, constants, control,
    )
}

fn build_state_branch(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    branch: Option<i32>,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let LogicalPlanKind::Project(original) = &input.kind else {
        return Err(invalid(
            "private state build lost its original aggregate output projection",
        ));
    };
    let [aggregate] = input.children.as_slice() else {
        return Err(invalid("private state build has a different input arity"));
    };
    let mut aggregate = aggregate.clone();
    let [aggregate_input] = aggregate.children.as_slice() else {
        return Err(invalid(
            "private state build aggregate has a different input arity",
        ));
    };
    let aggregate_inputs = crate::planner::plan_output_columns(aggregate_input)?;
    let LogicalPlanKind::Aggregate(grouped) = &mut aggregate.kind else {
        return Err(invalid(
            "private state build lost its original aggregate input",
        ));
    };
    let original_slot = |name: &str| -> Result<_, SqlCompileError> {
        let item = original
            .items
            .iter()
            .find(|item| item.output_name == name)
            .ok_or_else(|| invalid("private state build lost an original output occurrence"))?;
        let ExprKind::ColumnRef { column_id, .. } = &item.expr.kind else {
            return Err(invalid(
                "private state build output is not its exact aggregate occurrence",
            ));
        };
        Ok(*column_id)
    };
    let mut output = vec![None; layout.state_columns.len()];
    let relation_id = layout.state_columns[layout.relation_id_column]
        .value_type
        .clone();
    output[layout.relation_id_column] = Some(TypedExpr {
        value_type: relation_id,
        kind: ExprKind::Literal(LiteralValue::Int(i64::from(relation.relation_id))),
    });
    let row_slot = original_slot(GROUP_ROWS)?;
    let group_rows = grouped
        .output_columns
        .iter()
        .find(|column| column.column_id == row_slot)
        .ok_or_else(|| invalid("private state build lost its original group cardinality"))?;
    output[relation.row_count_column] = Some(column(group_rows));
    let mut keys = Vec::with_capacity(relation.group_keys.len());
    for key in &relation.group_keys[usize::from(branch.is_some())..] {
        let id = original_slot(&layout.state_columns[key.column].ddl.name)?;
        let declared = grouped
            .output_columns
            .iter()
            .find(|col| col.column_id == id)
            .ok_or_else(|| invalid("private state build key lacks an actual grouped output"))?;
        keys.push(id);
        output[key.column] = Some(stored_key(column(declared), overflow)?);
    }
    let mut component_rows = HashMap::new();
    let mut additional = Vec::new();
    for (ordinal, call) in relation.calls.iter().enumerate() {
        let id = original_slot(&format!("{OPERAND}{ordinal}"))?;
        if let Some((decl, shared_call)) = component_rows.get(&id) {
            if shared_call != &call.contract {
                return Err(invalid(
                    "shared private aggregate result has different maintenance contracts",
                ));
            }
            emit_components(
                call,
                decl,
                &mut output,
                installed,
                overflow,
                constants,
                control,
            )?;
            continue;
        }
        let original = grouped
            .aggregates
            .iter_mut()
            .find(|call| call.output_column_id == id)
            .ok_or_else(|| invalid("private state build call lacks an actual grouped output"))?;
        let decl = grouped
            .output_columns
            .iter_mut()
            .find(|col| col.column_id == id)
            .ok_or_else(|| invalid("private state build lost its bound call result declaration"))?;
        let (arguments, order, binding) = original
            .source
            .logical_parts()
            .ok_or_else(|| invalid("private state build lacks original arguments"))?;
        if (original.distinct && !stores_original_result(call))
            || !order.is_empty()
            || original.source.filter().is_some()
        {
            return Err(invalid(
                "private state build requires an admitted direct aggregation",
            ));
        }
        let accuracy = if sketch::supports(call) {
            sketch::verify_original_accuracy(call, arguments)?
        } else {
            None
        };
        let observed = novarocks_functions::AggregateMaintenanceContract::for_binding(
            binding.resolved(),
            original.distinct,
            overflow,
            accuracy.as_ref(),
        )
        .map_err(|error| invalid(error.to_string()))?;
        if observed != call.contract || !can_build_call(call) {
            return Err(invalid(
                "private state build selected a different original maintenance binding",
            ));
        }
        if reproducibility::is_proof_bound_bigint_average(call) {
            let ([argument], [slot]) = (arguments, call.columns.as_slice()) else {
                return Err(invalid(
                    "private AVG proof has a different argument or result arity",
                ));
            };
            let argument = original
                .source
                .projected_argument(0)
                .and_then(|input| {
                    aggregate_inputs
                        .iter()
                        .find(|column| column.column_id == input)
                        .map(column)
                })
                .unwrap_or_else(|| argument.clone());
            let proof = reproducibility::prove_bigint_average(
                decl, argument, factory, installed, overflow, control,
            )?;
            output[*slot] = Some(proof.result);
            additional.extend(proof.reductions);
            continue;
        }
        match call.contract.semantics() {
            name if name == AggregateSemantics::Count || stores_original_result(call) => {
                let [slot] = call.columns.as_slice() else {
                    return Err(invalid("private stored result has the wrong width"));
                };
                // Complete COUNT computes the only durable component exactly.
                // It can also be the original source of group cardinality.
                output[*slot] = Some(column(decl));
            }
            name @ (AggregateSemantics::Sum
            | AggregateSemantics::Average
            | AggregateSemantics::And
            | AggregateSemantics::Or
            | AggregateSemantics::Min
            | AggregateSemantics::Max
            | AggregateSemantics::ApproximateDistinct { .. }) => {
                let mut arguments = arguments.to_vec();
                if let Some(accuracy) = &call.sketch_accuracy {
                    arguments[1] = sketch::accuracy_expression(accuracy);
                }
                let projected_arguments = (0..arguments.len())
                    .map(|ordinal| original.source.projected_argument(ordinal))
                    .collect();
                let request = kernel_args(&arguments);
                let request = FunctionBindingRequest {
                    arguments: &request,
                    logical_argument_count: request.len(),
                    expected_result_type: None,
                };
                let catalogue = installed.metadata();
                let (name, binding) = match name {
                    AggregateSemantics::Sum => (
                        "__mv_sum_state",
                        MvNumericKernel::SumState.bind(catalogue, request, control),
                    ),
                    AggregateSemantics::Average => (
                        "__mv_avg_decimal_state",
                        MvNumericKernel::AvgDecimalState.bind(catalogue, request, control),
                    ),
                    AggregateSemantics::And => (
                        "__mv_bool_and_state",
                        MvNumericKernel::BoolAndState.bind(catalogue, request, control),
                    ),
                    AggregateSemantics::Or => (
                        "__mv_bool_or_state",
                        MvNumericKernel::BoolOrState.bind(catalogue, request, control),
                    ),
                    AggregateSemantics::Min => (
                        "__mv_min_state",
                        MvExtremumKernel::MinState.bind(catalogue, request, control),
                    ),
                    AggregateSemantics::Max => (
                        "__mv_max_state",
                        MvExtremumKernel::MaxState.bind(catalogue, request, control),
                    ),
                    AggregateSemantics::ApproximateDistinct { .. } => (
                        novarocks_functions::MvSketchKernel::TrinoBuild.name(),
                        sketch::bind(
                            novarocks_functions::MvSketchKernel::TrinoBuild,
                            call,
                            catalogue,
                            request,
                            overflow,
                            control,
                        ),
                    ),
                    _ => unreachable!("matched exact state builder"),
                };
                let binding = binding.map_err(SqlCompileError::from)?;
                let value_type = function_result(&binding)?;
                let cell = factory.create(None, decl.name.clone(), value_type.clone());
                original.name = name.into();
                original.result_type = value_type.clone();
                original.output_column_id = cell;
                let binding = SqlFunctionBinding::from_plan(
                    PlanBindingAuthority::MvRefresh(super::BindingAuthority(())),
                    binding,
                    overflow,
                );
                original.source =
                    AggregateArgumentSource::logical_update(arguments, Vec::new(), binding);
                original
                    .source
                    .set_projected_inputs(projected_arguments, Vec::new(), None);
                decl.column_id = cell;
                decl.value_type = value_type;
                emit_components(
                    call,
                    decl,
                    &mut output,
                    installed,
                    overflow,
                    constants,
                    control,
                )?;
                component_rows.insert(id, (decl.clone(), call.contract.clone()));
            }
            _ => {
                return Err(invalid("private aggregate has no admitted state builder"));
            }
        }
    }
    for (call, output) in additional {
        grouped.aggregates.push(call);
        grouped.output_columns.push(output);
    }
    let hash_column = &layout.state_columns[layout.group_hash_column];
    let hash = OutputColumn {
        column_id: factory.create(
            None,
            hash_column.ddl.name.clone(),
            hash_column.value_type.clone(),
        ),
        name: hash_column.ddl.name.clone(),
        value_type: hash_column.value_type.clone(),
        is_internal: false,
    };
    output[layout.group_hash_column] = Some(column(&hash));
    let aggregate = if let Some(ordinal) = branch {
        let branch_key = relation.group_keys[0].column;
        let (plan, declaration) = branch_union::project_branch_key(
            aggregate,
            &layout.state_columns[branch_key],
            ordinal,
            factory,
        )?;
        keys.insert(0, declaration.column_id);
        output[branch_key] = Some(column(&declaration));
        plan
    } else {
        aggregate
    };
    let mut hash_input = crate::planner::plan_output_columns(&aggregate)?;
    hash_input.push(hash);
    let input = LogicalPlanNode::new(
        LogicalPlanKind::PersistentGroupingHash(
            crate::optimizer::operator::PersistentGroupingHashOp {
                key_columns: keys.into_boxed_slice(),
                output_columns: hash_input,
                algorithm: layout.hash,
            },
        ),
        vec![aggregate],
        None,
    );
    let outputs = layout
        .state_columns
        .iter()
        .zip(output)
        .map(|(declaration, expression)| {
            let expression = expression
                .ok_or_else(|| invalid("private state build has no output for a declared field"))?;
            if expression.value_type != declaration.value_type {
                return Err(invalid(
                    "private state build produced a different durable field declaration",
                ));
            }
            Ok((declaration.ddl.name.clone(), expression))
        })
        .collect::<Result<Vec<_>, SqlCompileError>>()?;
    Ok(project(input, outputs, factory))
}

fn emit_components(
    call: &SqlMvAggregateStateCall,
    row: &OutputColumn,
    outputs: &mut [Option<TypedExpr>],
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    if sketch::supports(call) {
        let [slot] = call.columns.as_slice() else {
            return Err(invalid("private sketch has a different state width"));
        };
        outputs[*slot] = Some(column(row));
        return Ok(());
    }
    for (index, slot) in call.columns.iter().copied().enumerate() {
        outputs[slot] = Some(complete_component(
            row, index, installed, overflow, constants, control,
        )?);
    }
    Ok(())
}

fn read_fixed_state(
    factory: &mut ColumnRefFactory,
    layout: &SqlMvAggregateStateTableLayout,
    target: &SqlMvContentApplyTarget,
) -> Result<LogicalPlanNode, SqlCompileError> {
    if layout.state_columns.len() != target.read_columns.len() {
        return Err(invalid(
            "private old state projection width differs from its exact target",
        ));
    }
    let mut outputs = Vec::new();
    for (state, field) in layout.state_columns.iter().zip(&target.read_columns) {
        let observed = field
            .declared_value_type()
            .map_err(|cause| invalid(cause.to_string()))?;
        if field.name != state.ddl.name || observed != state.value_type {
            return Err(invalid(
                "private old state projection differs from its exact target declaration",
            ));
        }
        outputs.push(OutputColumn {
            column_id: factory.create(None, field.name.clone(), observed.clone()),
            name: field.name.clone(),
            value_type: observed,
            is_internal: false,
        });
    }
    let table = &target.table;
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: table.namespace.clone(),
            table: TableDef {
                name: table.table.clone(),
                columns: target.read_columns.clone(),
                iceberg_row_lineage_metadata_columns: vec![],
                source: ScanSource::Sql(SqlScanSource::new(
                    target.binding,
                    SqlTableIdentity {
                        catalog: table.catalog.clone(),
                        namespace: table.namespace.clone(),
                        table: table.table.clone(),
                    },
                    SqlScanKind::Data {
                        version: SqlTableVersionSelector::Snapshot(target.snapshot),
                    },
                )),
            },
            alias: None,
            columns: outputs,
            predicates: Vec::new(),
            required_columns: None,
            mv_rewritten_from: None,
        }),
        Vec::new(),
        None,
    ))
}

#[cfg(test)]
mod tests;
