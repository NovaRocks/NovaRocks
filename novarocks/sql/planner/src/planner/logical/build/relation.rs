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

use crate::analysis::*;
use crate::column_id::ColumnRefFactory;
use crate::column_value_type::ColumnValueType;
use crate::compiler::SqlCompileError;
use crate::planner::logical::*;
use crate::planner::payload::*;
use novarocks_scalar_types::PureCompileControl;

use super::decorrelation::Decorrelator;
use super::output::{
    adapt_plan_output, adapt_plan_output_with_qualifier, pass_through, plan_output_columns,
};
use super::query::{LogicalQueryContext, plan_scoped_query};

// ---------------------------------------------------------------------------
// FROM clause planning
// ---------------------------------------------------------------------------

pub(super) fn plan_relation_scoped(
    relation: Relation,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    match relation {
        Relation::SystemTable {
            declaration,
            output_columns,
            required_columns,
            statement_relation,
            ..
        } => {
            let columns = output_columns
                .iter()
                .map(|column| column.planner_column())
                .collect::<Vec<_>>();
            Ok(LogicalPlanNode::new(
                LogicalPlanKind::SystemTable(
                    crate::planner::system_relation::PlanSystemTableNode {
                        declaration,
                        columns,
                        required_columns,
                        statement_relation,
                    },
                ),
                vec![],
                None,
            ))
        }
        Relation::Scan(scan) => {
            // G1: reuse the ColumnIds the analyzer already minted for this
            // table's columns (carried on `scan.column_ids`). Minting fresh
            // ids here would desync the analyzer-produced `ColumnRef`s in
            // the rest of the plan (Window PARTITION BY, GROUP BY, ORDER BY,
            // join eq keys, etc.) from the scan output, and distribution
            // matching would fail.
            let base_len = scan.table.columns.len();
            let mut columns: Vec<OutputColumn> = scan
                .table
                .columns
                .iter()
                .enumerate()
                .map(|(idx, c)| {
                    let value_type = c.declared_value_type().map_err(|error| error.to_string())?;
                    Ok(OutputColumn {
                        column_id: scan.column_ids.get(idx).copied().unwrap_or_else(|| {
                            factory.create(
                                scan.alias.as_ref().or(Some(&scan.table.name)).cloned(),
                                c.name.clone(),
                                value_type.clone(),
                            )
                        }),
                        name: c.name.clone(),
                        value_type,

                        is_internal: false,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            for (meta_idx, c) in scan
                .table
                .iceberg_row_lineage_metadata_columns
                .iter()
                .enumerate()
            {
                let col_id_idx = base_len + meta_idx;
                columns.push({
                    let value_type = c.declared_value_type().map_err(|error| error.to_string())?;
                    OutputColumn {
                        column_id: scan.column_ids.get(col_id_idx).copied().unwrap_or_else(|| {
                            factory.create(
                                scan.alias.as_ref().or(Some(&scan.table.name)).cloned(),
                                c.name.clone(),
                                value_type.clone(),
                            )
                        }),
                        name: c.name.clone(),
                        value_type,

                        is_internal: false,
                    }
                });
            }
            Ok(LogicalPlanNode::new(
                LogicalPlanKind::scan(PlanScanNode {
                    database: scan.database,
                    table: scan.table,
                    alias: scan.alias,
                    columns,
                    predicates: vec![],
                    required_columns: None,
                    mv_rewritten_from: None,
                }),
                vec![],
                None,
            ))
        }
        Relation::Subquery {
            query,
            alias,
            output_columns,
        } => {
            let inner_plan = plan_scoped_query(query.into_inner(), context, factory, control)?;
            adapt_plan_output_with_qualifier(
                inner_plan,
                &crate::analysis::schema::planner_columns(&output_columns),
                Some(&alias),
            )
            .map_err(SqlCompileError::Compilation)
        }
        Relation::Sampled(sampled) => {
            let SampledRelation { input, filter } = sampled.into_inner();
            Ok(LogicalPlanNode::new(
                LogicalPlanKind::Filter(PlanFilterNode { predicate: filter }),
                vec![plan_relation_scoped(input, context, factory, control)?],
                None,
            ))
        }
        Relation::RowPattern(pattern) => {
            let RowPatternRelation {
                input,
                spec,
                measure_columns,
            } = pattern.into_inner();
            let input = plan_relation_scoped(input, context, factory, control)?;
            let mut output_columns = plan_output_columns(&input)?;
            output_columns.extend(measure_columns);
            Ok(LogicalPlanNode::new(
                LogicalPlanKind::RowPattern(PlanRowPatternNode {
                    spec,
                    effective_keys: Vec::new(),
                    local: None,
                    output_columns,
                }),
                vec![input],
                None,
            ))
        }
        Relation::Join(join_rel) => {
            let JoinRelation {
                subqueries,
                naa_author,
                left,
                right,
                join_type,
                condition,
                using,
                lateral,
                nearest,
            } = join_rel.into_inner();
            if let Some(nearest) = nearest {
                return Err(SqlCompileError::Analyze(
                    crate::analyze_error::AnalyzeError::unsupported_query_shape(
                        "NEAREST is not yet supported by the logical planner",
                        nearest.bindings.span,
                    ),
                ));
            }
            match right {
                Relation::Unnest(unnest) => {
                    let is_left_join = match join_type {
                        JoinKind::Cross | JoinKind::Inner => false,
                        JoinKind::LeftOuter => true,
                        other => {
                            return Err(format!(
                                "LATERAL UNNEST supports CROSS/INNER/LEFT joins, got {other:?}"
                            )
                            .into());
                        }
                    };
                    if !is_lateral_unnest_condition_supported(&condition) {
                        return Err(
                            "LATERAL UNNEST currently requires no condition or ON TRUE".into()
                        );
                    }
                    let left = plan_relation_scoped(left, context, factory, control)?;
                    plan_unnest(unnest, left, is_left_join, context, factory, control)
                }
                right => {
                    let left = plan_relation_scoped(left, context, factory, control)?;
                    let right = plan_relation_scoped(right, context, factory, control)?;
                    let join = LogicalJoinNode {
                        naa_author: naa_author.map(Box::new),
                        join_type,
                        condition,
                    };
                    let join = match lateral {
                        Some(lateral) => Decorrelator::new(lateral, factory, control)
                            .plan_join(left, right, join)?,
                        None => super::subquery::plan_join(
                            left,
                            right,
                            join,
                            subqueries.into_inner(),
                            context,
                            factory,
                            control,
                        )?,
                    };
                    let mut items: Vec<_> = using
                        .into_iter()
                        .filter(UsingColumn::is_computed)
                        .map(|column| ProjectItem {
                            expr: column.value,
                            output_name: column.name,
                            output_column_id: column.column_id,
                        })
                        .collect();
                    if items.is_empty() {
                        return Ok(join);
                    }
                    items.extend(pass_through(&plan_output_columns(&join)?));
                    Ok(LogicalPlanNode::new(
                        LogicalPlanKind::Project(PlanProjectNode {
                            items,
                            output_qualifier: None,
                        }),
                        vec![join],
                        None,
                    ))
                }
            }
        }
        Relation::GenerateSeries(gs) => Ok(LogicalPlanNode::new(
            LogicalPlanKind::GenerateSeries(PlanGenerateSeriesNode {
                start: gs.start,
                end: gs.end,
                step: gs.step,
                column_name: gs.column_name,
                alias: gs.alias,
                output_column_id: gs.output_column_id,
            }),
            vec![],
            None,
        )),
        Relation::Unnest(unnest) => {
            plan_unnest(unnest, unit_relation(), false, context, factory, control)
        }
        Relation::CTEConsume {
            cte_id,
            alias,
            output_columns,
            producer_column_ids,
        } => {
            let output_columns = crate::analysis::schema::planner_columns(&output_columns);
            if let Some(input) = context
                .ctes
                .get(cte_id)
                .filter(|entry| entry.kind.is_inlined())
            {
                // Emit the original recipe exactly at its use. An ordinary CTE
                // producer would own a separately demanded stream.
                control.checkpoint(novarocks_scalar_types::CompilePhase::LowerProgram, 1)?;
                let input =
                    plan_scoped_query(input.resolved_query.clone(), context, factory, control)?;
                return adapt_plan_output_with_qualifier(input, &output_columns, Some(&alias))
                    .map_err(SqlCompileError::Compilation);
            }
            Ok(LogicalPlanNode::new(
                LogicalPlanKind::CTEConsume(PlanCTEConsumeNode {
                    cte_id,
                    alias,
                    output_columns,
                    producer_column_ids,
                }),
                vec![],
                None,
            ))
        }
        Relation::IcebergMetadataScan(rel) => {
            plan_iceberg_metadata_scan(rel, factory).map_err(SqlCompileError::Compilation)
        }
        Relation::IcebergDeltaScan(rel) => {
            plan_iceberg_delta_scan(rel, factory).map_err(SqlCompileError::Compilation)
        }
    }
}

/// A FROM-less SELECT and a standalone UNNEST each evaluate once.
pub(super) fn unit_relation() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![vec![]],
            columns: vec![],
        }),
        vec![],
        None,
    )
}

fn plan_unnest(
    unnest: UnnestRelation,
    input: LogicalPlanNode,
    is_left_join: bool,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let left = match &unnest.computed {
        Some(_) => pass_through(&plan_output_columns(&input)?),
        None => Vec::new(),
    };
    // Nested levels expand the arrays of this expansion later.
    let expanded = crate::analysis::schema::planner_columns(match &unnest.computed {
        Some(computed) => &computed.root.expanded,
        None => &unnest.output_columns,
    });
    let input = super::subquery::place(
        input,
        &mut unnest.input_subqueries.into_inner(),
        super::subquery::inputs(unnest.args.iter()),
        context,
        factory,
        control,
    )?;
    let expansion = LogicalPlanNode::new(
        LogicalPlanKind::TableFunction(PlanTableFunctionNode {
            function_name: "unnest".to_string(),
            args: unnest.args,
            binding: unnest.binding,
            output_columns: expanded,
            alias: unnest.alias.clone(),
            ordinality: unnest.ordinality,
            is_left_join,
        }),
        vec![input],
        None,
    );
    let Some(computed) = unnest.computed else {
        return Ok(expansion);
    };
    // Computed columns read the expanded row, so an unmatched outer row
    // computes them from a NULL item and cannot reach their defaults.
    let mut arrays: std::collections::HashSet<_> = computed
        .nested
        .iter()
        .filter_map(|nested| expanded_array(&nested.array))
        .collect();
    let mut plan = compute_level(expansion, left, computed.root, &arrays);
    for nested in computed.nested {
        if let Some(array) = expanded_array(&nested.array) {
            arrays.remove(&array);
        }
        let kept = plan_output_columns(&plan)?
            .into_iter()
            .filter(|column| expanded_array(&nested.array) != Some(column.column_id))
            .collect::<Vec<_>>();
        let expansion = LogicalPlanNode::new(
            LogicalPlanKind::TableFunction(PlanTableFunctionNode {
                function_name: "unnest".to_string(),
                args: vec![nested.array],
                binding: nested.binding,
                output_columns: crate::analysis::schema::planner_columns(&nested.level.expanded),
                alias: unnest.alias.clone(),
                ordinality: None,
                is_left_join: true,
            }),
            vec![plan],
            None,
        );
        plan = compute_level(expansion, pass_through(&kept), nested.level, &arrays);
    }
    Ok(plan)
}

fn expanded_array(array: &TypedExpr) -> Option<crate::column_id::ColumnId> {
    match &array.kind {
        ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
        _ => None,
    }
}

/// Compute one level's columns over its expansion. The parent items end here;
/// only the arrays a later level expands continue.
fn compute_level(
    expansion: LogicalPlanNode,
    mut items: Vec<ProjectItem>,
    level: crate::analysis::UnnestLevel,
    arrays: &std::collections::HashSet<crate::column_id::ColumnId>,
) -> LogicalPlanNode {
    let nested: Vec<_> = level
        .expanded
        .iter()
        .filter(|field| arrays.contains(&field.column_id))
        .map(|field| field.planner_column())
        .collect();
    items.extend(level.items);
    items.extend(pass_through(&nested));
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![expansion],
        None,
    )
}

fn is_lateral_unnest_condition_supported(condition: &Option<TypedExpr>) -> bool {
    matches!(
        condition,
        None | Some(TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Bool(true)),
            ..
        })
    )
}

/// Lower an analyzer-built `IcebergMetadataScanRelation` into a regular
/// `LogicalPlanKind::Scan` whose `TableDef` carries a token-bound
/// `SqlScanSource::Metadata` source. The optimizer treats it
/// like any other Scan; codegen branches on the source variant to emit
/// an `HDFS_SCAN_NODE` whose lowering wires up the Rust
/// Iceberg metadata SPI reader (no JVM / JNI bridge — the embedded-Java
/// path was removed in favor of iceberg-rust).
fn plan_iceberg_metadata_scan(
    rel: IcebergMetadataScanRelation,
    factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, String> {
    use crate::planner::table::{ScanSource, TableDef};

    if rel.table.columns.is_empty() {
        return Err(format!(
            "iceberg metadata table type {:?} is not supported",
            rel.metadata_table_type
        ));
    }
    // Reuse the ColumnIds that the analyzer already minted for this metadata
    // table's columns (carried on `rel.column_ids`). Creating fresh ids here
    // would desync the `ColumnRef` ids in the rest of the plan (SELECT list,
    // WHERE, etc.) from the scan's output_columns, causing Phase-2 column
    // pruning to incorrectly prune needed columns (same pattern as Relation::Scan).
    let output_columns: Vec<OutputColumn> =
        rel.table
            .columns
            .iter()
            .enumerate()
            .map(|(idx, c)| {
                let value_type = c.declared_value_type().map_err(|error| error.to_string())?;
                Ok(OutputColumn {
                    column_id: rel.column_ids.get(idx).copied().unwrap_or_else(|| {
                        factory.create(None, c.name.clone(), value_type.clone())
                    }),
                    name: c.name.clone(),
                    value_type,

                    is_internal: false,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
    let ScanSource::Sql(source) = rel.table.source;
    if !matches!(
        source.kind,
        crate::planner::table::SqlScanKind::Metadata { .. }
    ) {
        return Err(format!(
            "iceberg metadata table {} has a non-metadata SQL scan source",
            rel.table.name
        ));
    }
    let synthetic_table = TableDef {
        // Metadata identity is already structured in `SqlScanKind::Metadata`;
        // no normalizer-injected display-name marker is needed.
        name: rel.table.name,
        columns: rel.table.columns,
        iceberg_row_lineage_metadata_columns: vec![],
        source: ScanSource::Sql(source),
    };
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: rel.database,
            table: synthetic_table,
            alias: rel.alias,
            columns: output_columns,
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    ))
}

/// Lower an analyzer-built `IcebergDeltaScanRelation` into a regular
/// `LogicalPlanKind::Scan` whose `TableDef` carries a token-bound
/// `SqlScanSource::Delta` fact. Preparation resolves the exact connector
/// materialization through that same request-local token; the logical plan
/// neither receives nor reconstructs Iceberg metadata.
fn plan_iceberg_delta_scan(
    rel: IcebergDeltaScanRelation,
    factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, String> {
    use crate::planner::table::{ScanSource, TableDef};

    // Output schema: base columns + iceberg v3 row-lineage metadata columns.
    // The delta scan emits both: scanner-side projection re-uses the same
    // column ordering as the base scan, plus the row-lineage virtual columns
    // for downstream row-identity matching.
    //
    // Reuse the ColumnIds that the analyzer already minted for this delta scan's
    // columns (carried on `rel.column_ids`). Creating fresh ids here would desync
    // the `ColumnRef` ids in the rest of the plan from the scan's output columns,
    // causing Phase-2 column pruning to incorrectly prune needed scan columns.
    let base_col_count = rel.table.columns.len();
    let mut output_columns: Vec<OutputColumn> =
        rel.table
            .columns
            .iter()
            .enumerate()
            .map(|(idx, c)| {
                let value_type = c.declared_value_type().map_err(|error| error.to_string())?;
                Ok(OutputColumn {
                    column_id: rel.column_ids.get(idx).copied().unwrap_or_else(|| {
                        factory.create(None, c.name.clone(), value_type.clone())
                    }),
                    name: c.name.clone(),
                    value_type,

                    is_internal: false,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
    for (meta_idx, col) in rel
        .table
        .iceberg_row_lineage_metadata_columns
        .iter()
        .enumerate()
    {
        let col_id_idx = base_col_count + meta_idx;
        output_columns.push({
            let value_type = col
                .declared_value_type()
                .map_err(|error| error.to_string())?;
            OutputColumn {
                column_id: rel
                    .column_ids
                    .get(col_id_idx)
                    .copied()
                    .unwrap_or_else(|| factory.create(None, col.name.clone(), value_type.clone())),
                name: col.name.clone(),
                value_type,

                is_internal: false,
            }
        });
    }
    let ScanSource::Sql(source) = rel.table.source;
    if !matches!(
        &source.kind,
        crate::planner::table::SqlScanKind::Data { .. }
            | crate::planner::table::SqlScanKind::FrozenInputSet { .. }
    ) {
        return Err(format!(
            "iceberg delta scan {}.{}.{} requires a data or frozen-input SQL scan source",
            rel.catalog, rel.namespace, rel.table_name
        ));
    }
    if source.table.catalog != rel.catalog
        || source.table.namespace != rel.namespace
        || source.table.table != rel.table_name
    {
        return Err(format!(
            "iceberg delta scan {}.{}.{} binding identity does not match the resolved table",
            rel.catalog, rel.namespace, rel.table_name
        ));
    }
    let delta_source = crate::planner::table::SqlScanSource::new(
        source.binding,
        source.table,
        crate::planner::table::SqlScanKind::Delta {
            from_snapshot_id: rel.from_snapshot_id,
            to_snapshot_id: rel.to_snapshot_id,
        },
    );
    let synthetic_table = TableDef {
        name: rel.table.name.clone(),
        columns: rel.table.columns.clone(),
        iceberg_row_lineage_metadata_columns: rel
            .table
            .iceberg_row_lineage_metadata_columns
            .clone(),
        source: ScanSource::Sql(delta_source),
    };
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: rel.namespace,
            table: synthetic_table,
            alias: rel.alias,
            columns: output_columns,
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    ))
}

// ---------------------------------------------------------------------------
// Set operation planning
// ---------------------------------------------------------------------------

pub(super) fn plan_set_operation_scoped(
    set_op: ResolvedSetOp,
    output_columns: &[OutputColumn],
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    // The parser associates a long set-operation chain to the left. Walk
    // that spine explicitly so an ordinary wide UNION ALL consumes bounded
    // planning stack while retaining every pairwise type-widening step.
    let mut operations = Vec::new();
    let mut current = set_op;
    let mut declared_output = output_columns.to_vec();
    let base_left = loop {
        let ResolvedSetOp {
            kind,
            all,
            right_recursion_probe_depth,
            left,
            right,
        } = current;
        // The analyzer already authored each pairwise common value type,
        // including nominal children and NULL neutrality. Flattening the set
        // spine must carry that declaration instead of deriving a new type
        // from Arrow carriers and erasing the original domains.
        operations.push((
            kind,
            all,
            right_recursion_probe_depth,
            right,
            declared_output,
        ));
        let ResolvedQuery {
            body,
            order_by,
            redundant_order_by,
            limit,
            with_ties,
            offset,
            output_columns,
            local_cte_ids,
        } = left.into_inner();
        let body = match body {
            QueryBody::SetOperation(inner)
                if order_by.is_empty()
                    && limit.is_none()
                    && offset.is_none()
                    && local_cte_ids.is_empty() =>
            {
                declared_output = crate::analysis::schema::planner_columns(&output_columns);
                current = inner;
                continue;
            }
            other => other,
        };
        break ResolvedQuery {
            body,
            order_by,
            redundant_order_by,
            limit,
            with_ties,
            offset,
            output_columns,
            local_cte_ids,
        };
    };
    let mut left = plan_scoped_query(base_left, context, factory, control)?;
    while let Some((kind, all, probe_depth, right, output_columns)) = operations.pop() {
        let mut right = plan_scoped_query(right.into_inner(), context, factory, control)?;
        if let Some(depth) = probe_depth {
            right = project_recursion_probe(right, depth, factory, control)?;
        }
        let payload = match kind {
            SetOpKind::Union => LogicalPlanKind::Union(LogicalUnionNode {
                all,
                output_columns,
            }),
            SetOpKind::Intersect => LogicalPlanKind::Intersect(LogicalIntersectNode {
                all,
                output_columns,
            }),
            SetOpKind::Except => LogicalPlanKind::Except(LogicalExceptNode {
                all,
                output_columns,
            }),
        };
        left = LogicalPlanNode::new(payload, vec![left, right], None);
    }
    Ok(left)
}

fn project_recursion_probe(
    input: LogicalPlanNode,
    depth: std::num::NonZeroU32,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    // The probe keeps the complete recursive round underneath it. Give the
    // enclosing UNION its own projection so it can prune delivered columns
    // without pruning the input the probe has to evaluate.
    let mut delivered = plan_output_columns(&input)?;
    factory.try_reserve_columns(delivered.len())?;
    for column in &mut delivered {
        control.checkpoint(novarocks_scalar_types::CompilePhase::LowerProgram, 1)?;
        let original = column.column_id;
        column.column_id = factory.create(None, column.name.clone(), column.value_type.clone());
        factory
            .transfer_value_provenance(original, column.column_id)
            .map_err(|error| SqlCompileError::Compilation(error.to_owned()))?;
    }
    let probe = LogicalPlanNode::new(
        LogicalPlanKind::AssertOneRow(PlanAssertOneRowNode::recursion_probe(depth)),
        vec![input],
        None,
    );
    adapt_plan_output(probe, &delivered).map_err(SqlCompileError::Compilation)
}

// ---------------------------------------------------------------------------
// VALUES planning
// ---------------------------------------------------------------------------

pub(super) fn plan_values(
    values: ResolvedValues,
    _factory: &mut ColumnRefFactory,
) -> Result<LogicalPlanNode, String> {
    let columns = crate::analysis::schema::planner_columns(&values.output_columns);
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: values.rows,
            columns,
        }),
        vec![],
        None,
    ))
}
