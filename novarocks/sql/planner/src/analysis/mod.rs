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

//! Semantic analysis output types.
//!
//! All names are resolved, all expressions carry their Arrow DataType.
//! This layer does NOT contain physical concepts (tuple_id, slot_id).

pub(crate) mod cte;
pub(crate) mod expr_display;
pub(crate) mod expr_identity;
pub(crate) mod scalar_effects;
pub(crate) mod schema;
pub(crate) mod walk;
pub(crate) use schema::{AnalyzedOutputField, AnalyzedProjectItem};
pub(crate) use walk::any_expression;

use arrow::datatypes::DataType;
use novarocks_sql_parser::ast::{AstBox, AstVec, Expr as SqlExpr, Query as SqlQuery};

use crate::column_id::ColumnId;
pub use crate::common::LiteralValue;

pub(crate) use crate::common::{
    BinOp, JoinKind, LambdaParam, OutputColumn, WindowBound, WindowFrame, WindowFrameType,
};
use crate::planner::table::TableDef;

// ---------------------------------------------------------------------------
// Top-level query
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct ResolvedQuery {
    pub body: QueryBody,
    pub order_by: Vec<QuerySortItem>,
    /// No reader can observe `order_by`: this layer does not return the
    /// statement result, and its own syntax has no LIMIT, FETCH or OFFSET.
    /// The keys stay bound, so analysis does not depend on this fact.
    pub redundant_order_by: bool,
    pub limit: Option<i64>,
    /// The limit also keeps every row equal to its last row under `order_by`.
    pub with_ties: bool,
    pub offset: Option<i64>,
    pub output_columns: Vec<AnalyzedOutputField>,
    /// CTE ids declared by this query block's WITH clause, in declaration order.
    pub local_cte_ids: Vec<cte::CteId>,
}

/// One key of a query-level ORDER BY.
#[derive(Clone, Debug)]
pub(crate) struct QuerySortItem {
    pub key: QuerySortKey,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug)]
pub(crate) enum QuerySortKey {
    /// The query output at this zero-based position.
    Output(usize),
    /// A value computed after the SELECT list. A column reference reads either
    /// a query output by its id or a column that the SELECT list could read.
    Computed(TypedExpr),
}

impl ResolvedQuery {
    /// The key as an expression over the query outputs and their input.
    pub(crate) fn sort_key_expr<'a>(
        &'a self,
        item: &'a QuerySortItem,
    ) -> std::borrow::Cow<'a, TypedExpr> {
        match &item.key {
            QuerySortKey::Output(ordinal) => {
                std::borrow::Cow::Owned(self.output_columns[*ordinal].column_ref())
            }
            QuerySortKey::Computed(expr) => std::borrow::Cow::Borrowed(expr),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SortItem {
    pub expr: TypedExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

// ---------------------------------------------------------------------------
// Query body
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "The inline SQL plan payload avoids an allocation at the compiler handoff boundary."
)]
pub(crate) enum QueryBody {
    Select(ResolvedSelect),
    SetOperation(ResolvedSetOp),
    Values(ResolvedValues),
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedSelect {
    /// FROM clause. `None` means `SELECT expr` without FROM (dual table).
    pub from: Option<Relation>,
    /// WHERE clause.
    pub filter: Option<TypedExpr>,
    /// GROUP BY expressions.
    pub group_by: Vec<TypedExpr>,
    /// HAVING clause.
    pub having: Option<TypedExpr>,
    /// SELECT list items.
    pub projection: Vec<AnalyzedProjectItem>,
    /// Whether the SELECT contains aggregate functions.
    pub has_aggregation: bool,
    /// Whether SELECT DISTINCT is used.
    pub distinct: bool,
    /// Repeat metadata for ROLLUP/CUBE/GROUPING SETS expansion.
    pub repeat: Option<RepeatInfo>,
    /// Scalar subqueries routed to the Apply framework. Consumed by the
    /// planner to emit `LogicalPlanKind::Apply`.
    pub apply_specs: AstVec<ApplyScalarSpec>,
    /// EXISTS/IN subqueries routed to the Apply framework. Consumed by the
    /// planner alongside `apply_specs` to emit `LogicalPlanKind::Apply`.
    #[allow(dead_code)]
    pub predicate_apply_specs: AstVec<ApplyPredicateSpec>,
}

/// Metadata for ROLLUP/CUBE/GROUPING SETS repeat execution.
#[derive(Clone, Debug)]
pub(crate) struct RepeatInfo {
    /// For each repeat level, the column names that are NON-null.
    pub repeat_column_ref_list: Vec<Vec<String>>,
    /// For each repeat level, the ColumnIds that are NON-null.
    pub repeat_column_ref_ids: Vec<Vec<ColumnId>>,
    /// All rollup column names.
    pub all_rollup_columns: Vec<String>,
    /// All rollup ColumnIds.
    pub all_rollup_column_ids: Vec<ColumnId>,
    /// GROUPING() function calls: (output_name, arg_column_names).
    pub grouping_fn_args: Vec<(String, Vec<String>)>,
    /// GROUPING() function argument ColumnIds, aligned with `grouping_fn_args`.
    pub grouping_fn_arg_ids: Vec<Vec<ColumnId>>,
    /// GROUPING() virtual output ids: (output_name, analyzer-minted ColumnId).
    pub grouping_fn_ids: Vec<(String, ColumnId)>,
}

#[derive(Clone, Debug)]
pub(crate) struct ProjectItem {
    pub expr: TypedExpr,
    pub output_name: String,
    /// The [`ColumnId`] that the analyzer minted for this output column.
    /// Always equals the corresponding entry in the parallel `output_columns`
    /// vec so that parent plans can address this output by `ColumnId`.
    /// Set to [`ColumnId::UNSET`] only at optimizer/planner construction sites
    /// that are never reached by the column-pruning pass.
    pub output_column_id: ColumnId,
}

// ---------------------------------------------------------------------------
// FROM clause (relational tree, supports subqueries)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) enum Relation {
    /// A declaration-only system relation, with analyzer-owned output identities.
    SystemTable {
        declaration: std::sync::Arc<crate::system_table::SystemTableDeclaration>,
        alias: String,
        output_columns: Vec<AnalyzedOutputField>,
        required_columns: Vec<usize>,
        statement_relation: Option<crate::system_table::StatementSystemRelation>,
    },
    /// A base table scan.
    Scan(ScanRelation),
    /// An Iceberg metadata table scan: `t$snapshots`, `t$history`, etc.
    /// Produced by `resolve_from` after typed metadata suffix detection.
    IcebergMetadataScan(IcebergMetadataScanRelation),
    /// IVM-A1 plan-time delta scan: `__nr_ivm_delta('cat.ns.tbl', from, to)`.
    /// Produced by the analyzer when it recognizes the `__nr_ivm_delta`
    /// table function. Lowered by the planner into a regular `Scan` over a
    /// synthetic `TableDef` whose source is a token-bound
    /// `SqlScanSource::Delta` fact, and emitted by codegen as
    /// `TPlanNodeType::ICEBERG_DELTA_SCAN_NODE`.
    IcebergDeltaScan(IcebergDeltaScanRelation),
    /// A subquery in FROM: `(SELECT ...) AS alias`.
    Subquery {
        query: AstBox<ResolvedQuery>,
        alias: String,
        output_columns: Vec<AnalyzedOutputField>,
    },
    /// A join between two relations.
    Join(AstBox<JoinRelation>),
    /// The rows of a relation that TABLESAMPLE keeps, under the same names.
    Sampled(AstBox<SampledRelation>),
    /// The matches of a row pattern, below the projection that MATCH_RECOGNIZE
    /// exposes.
    RowPattern(AstBox<RowPatternRelation>),
    /// A normalized `TABLE(sequence(...))` range.
    GenerateSeries(GenerateSeriesRelation),
    /// `LATERAL UNNEST(collection[, ...])`.
    Unnest(UnnestRelation),
    /// Reference to an analyzed non-recursive CTE definition.
    /// Inline vs reuse is decided later by Cascades.
    CTEConsume {
        cte_id: cte::CteId,
        alias: String,
        output_columns: Vec<AnalyzedOutputField>,
        producer_column_ids: Vec<ColumnId>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct GenerateSeriesRelation {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub column_name: String,
    pub alias: Option<String>,
    pub output_column_id: crate::column_id::ColumnId,
}

#[derive(Clone, Debug)]
pub(crate) struct UnnestRelation {
    /// Evaluate scalar arguments on this occurrence's input, before expansion.
    pub input_applies: AstVec<ApplyScalarSpec>,
    pub ordinality: Option<crate::column_id::ColumnId>,
    pub args: Vec<TypedExpr>,
    pub binding: crate::binding::SqlFunctionBinding,
    /// The columns this relation exposes: the expansion itself, or `computed`.
    pub output_columns: Vec<AnalyzedOutputField>,
    pub alias: Option<String>,
    pub computed: Option<ComputedUnnest>,
}

impl UnnestRelation {
    /// The columns produced by this relation's expansions, before any computed
    /// column.
    pub fn expanded_columns(&self) -> impl Iterator<Item = &AnalyzedOutputField> {
        let own = self.computed.is_none().then_some(&self.output_columns);
        let hidden = self.levels().map(|level| &level.expanded);
        own.into_iter().chain(hidden).flatten()
    }

    pub fn computed_items(&self) -> impl Iterator<Item = &ProjectItem> {
        self.levels().flat_map(|level| &level.items)
    }

    fn levels(&self) -> impl Iterator<Item = &UnnestLevel> {
        self.computed.iter().flat_map(|computed| {
            std::iter::once(&computed.root).chain(computed.nested.iter().map(|n| &n.level))
        })
    }
}

/// Output columns computed over the expansion and over the arrays it nests.
/// All levels together compute each of the relation's `output_columns` once.
#[derive(Clone, Debug)]
pub(crate) struct ComputedUnnest {
    pub root: UnnestLevel,
    /// Expansions in execution order, each after the level holding its array.
    pub nested: Vec<NestedUnnest>,
}

/// Output columns computed from one expanded row and its input row.
#[derive(Clone, Debug)]
pub(crate) struct UnnestLevel {
    /// Hidden columns of the expansion.
    pub expanded: Vec<AnalyzedOutputField>,
    pub items: Vec<ProjectItem>,
}

/// An outer expansion of a hidden array column of an earlier level.
#[derive(Clone, Debug)]
pub(crate) struct NestedUnnest {
    pub array: TypedExpr,
    pub binding: crate::binding::SqlFunctionBinding,
    pub level: UnnestLevel,
}

#[derive(Clone, Debug)]
pub(crate) struct ScanRelation {
    pub column_aliases: Vec<novarocks_sql_parser::ast::Ident>,
    pub alias_span: novarocks_sql_parser::Span,
    pub database: String,
    pub table: TableDef,
    pub alias: Option<String>,
    /// G1: ColumnId assigned by the analyzer when this table was added to a
    /// scope. For Iceberg v3 row-lineage scans, ids are base columns first,
    /// then hidden metadata columns. The planner reuses these instead of
    /// minting fresh ones so the scan output's ColumnIds match the
    /// analyzer-produced `ColumnRef`s in the rest of the plan (filters,
    /// GROUP BY, ORDER BY, Window PARTITION BY, etc.).
    pub column_ids: Vec<ColumnId>,
}

#[derive(Clone, Debug)]
pub(crate) struct IcebergMetadataScanRelation {
    /// The underlying iceberg table being inspected.
    pub database: String,
    pub table: TableDef,
    pub metadata_table_type: crate::planner::table::SqlMetadataTableKind,
    /// FROM-clause alias (e.g., `t$snapshots AS s` → `Some("s")`).
    pub alias: Option<String>,
    /// Analyzer-allocated ColumnIds for each metadata column, in schema order.
    /// The planner reuses these to keep ColumnRef ids in the rest of the plan
    /// consistent with the scan's output column ids (same pattern as `Relation::Scan`).
    pub column_ids: Vec<crate::column_id::ColumnId>,
}

/// IVM-A1 plan-time delta-scan reference: the analyzer's output for a
/// `__nr_ivm_delta('cat.ns.tbl', from_snap, to_snap)` table function call.
/// Carries the base table's `TableDef` (with v3 row-lineage metadata
/// columns already populated by the catalog) so the planner can emit a
/// synthetic `LogicalPlanKind::Scan` whose token-bound source dispatches
/// codegen to `ICEBERG_DELTA_SCAN_NODE`.
#[derive(Clone, Debug)]
pub(crate) struct IcebergDeltaScanRelation {
    /// Three-part identifier of the base Iceberg table.
    pub catalog: String,
    pub namespace: String,
    pub table_name: String,
    /// The base table definition resolved through the catalog. Includes the
    /// `iceberg_row_lineage_metadata_columns` that delta-scan exposes as
    /// resolvable virtual columns (`_row_id`, etc).
    pub table: TableDef,
    pub from_snapshot_id: i64,
    pub to_snapshot_id: i64,
    /// Optional FROM-clause alias (`__nr_ivm_delta(...) AS t` → `Some("t")`).
    pub alias: Option<String>,
    /// Analyzer-allocated ColumnIds for base table columns + row-lineage metadata
    /// columns, in schema order (base columns first, then metadata columns). The
    /// planner reuses these instead of minting fresh ids so ColumnRef ids in the
    /// rest of the plan (SELECT list, WHERE, GROUP BY, etc.) match the scan's
    /// output column ids (same pattern as `Relation::Scan`).
    pub column_ids: Vec<crate::column_id::ColumnId>,
}

#[derive(Clone, Debug)]
pub(crate) struct SampledRelation {
    pub input: Relation,
    /// Decides each input row once.
    pub filter: TypedExpr,
}

#[derive(Clone, Debug)]
pub(crate) struct RowPatternRelation {
    pub input: Relation,
    pub spec: crate::common::RowPatternSpec<TypedExpr, SortItem>,
    /// The columns that `spec.measures` creates.
    pub measure_columns: Vec<crate::common::OutputColumn>,
}

#[derive(Clone, Debug)]
pub(crate) struct JoinRelation {
    pub naa_author: Option<crate::common::naa::NaaAuthorFacts<TypedExpr>>,
    pub left: Relation,
    pub right: Relation,
    pub join_type: JoinKind,
    /// `None` for CROSS JOIN.
    pub condition: Option<TypedExpr>,
    /// The merged columns of a USING clause.
    pub using: Vec<UsingColumn>,
    /// The query of a LATERAL right side, which may read columns of `left`.
    pub lateral: Option<Lateral>,
}

#[derive(Clone, Debug)]
pub(crate) struct Lateral {
    pub span: novarocks_sql_parser::Span,
    /// A call whose value differs between any two rows it is evaluated for.
    pub row_key: TypedExpr,
    pub row_number: crate::binding::SqlFunctionBinding,
    pub rank: crate::binding::SqlFunctionBinding,
    /// `<=` over positions.
    pub at_most: crate::binding::SqlFunctionBinding,
}

/// A column that both join inputs share through USING.
#[derive(Clone, Debug)]
pub(crate) struct UsingColumn {
    pub name: String,
    pub left: ColumnId,
    pub right: ColumnId,
    /// The column that the unqualified name reads above the join.
    pub column_id: ColumnId,
    pub value: TypedExpr,
}

impl UsingColumn {
    /// Whether the join has to compute this column above its inputs.
    pub(crate) fn is_computed(&self) -> bool {
        !matches!(&self.value.kind, ExprKind::ColumnRef { column_id, .. } if *column_id == self.column_id)
    }
}

// ---------------------------------------------------------------------------
// Set operations (UNION / INTERSECT / EXCEPT)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct ResolvedSetOp {
    pub kind: SetOpKind,
    pub all: bool,
    /// The right side checks the first round beyond the allowed output.
    pub right_recursion_probe_depth: Option<std::num::NonZeroU32>,
    pub left: AstBox<ResolvedQuery>,
    pub right: AstBox<ResolvedQuery>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetOpKind {
    Union,
    Intersect,
    Except,
}

// ---------------------------------------------------------------------------
// VALUES clause
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct ResolvedValues {
    pub rows: Vec<Vec<TypedExpr>>,
    pub output_columns: Vec<AnalyzedOutputField>,
}

// ---------------------------------------------------------------------------
// Typed expressions (all nodes carry resolved DataType)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct AggregateOccurrence(std::sync::Arc<()>);

impl AggregateOccurrence {
    pub(crate) fn new() -> Self {
        Self(std::sync::Arc::new(()))
    }

    pub(crate) fn identity(&self) -> usize {
        std::sync::Arc::as_ptr(&self.0).addr()
    }

    pub(crate) fn same(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Each named key list belongs to the definition that introduced it.
/// Inheritance can share PARTITION BY while introducing a new ORDER BY.
#[derive(Clone, Debug, Default)]
pub struct WindowKeySources {
    pub(crate) partition: Option<std::sync::Arc<()>>,
    pub(crate) order: Option<std::sync::Arc<()>>,
}

#[derive(Debug)]
pub struct TypedExpr {
    pub kind: ExprKind,
    pub value_type: novarocks_scalar_types::FunctionValueType,
}

impl Clone for TypedExpr {
    #[recursive::recursive]
    fn clone(&self) -> Self {
        Self {
            kind: self.kind.clone(),
            value_type: self.value_type.clone(),
        }
    }
}

pub(crate) fn function_argument(
    expr: &TypedExpr,
    policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_functions::FunctionArgument, novarocks_functions::FunctionBindingError> {
    use novarocks_functions::FunctionArgument;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result = (|| {
        work.step()?;
        Ok(match &expr.kind {
            ExprKind::LambdaFunction { params, body } => {
                let mut parameter_types = Vec::with_capacity(params.len());
                for param in params {
                    work.step()?;
                    parameter_types.push(param.value_type.clone());
                }
                FunctionArgument::Lambda {
                    parameter_types:
                        novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                            parameter_types.into_boxed_slice(),
                        ),
                    result_type: body.value_type.clone(),
                }
            }
            ExprKind::Literal(value) => {
                work.flush()?;
                let constant = crate::constant::admit_syntax_constant(
                    value,
                    &expr.value_type,
                    policy,
                    work.control(),
                )?;
                work.flush()?;
                FunctionArgument::Value {
                    value_type: expr.value_type.clone(),
                    constant: Some(constant),
                }
            }
            ExprKind::Constant(value) => {
                if !expr
                    .value_type
                    .exactly_equals_observed(value.value_type(), || {
                        work.step()
                            .map_err(novarocks_functions::FunctionBindingError::from)
                    })?
                {
                    return Err(novarocks_functions::FunctionBindingError::InvalidBinding(
                        "materialized constant source type differs from its expression".into(),
                    ));
                }
                FunctionArgument::Value {
                    value_type: expr.value_type.clone(),
                    constant: Some(value.clone()),
                }
            }
            _ => FunctionArgument::Value {
                value_type: expr.value_type.clone(),
                constant: None,
            },
        })
    })();
    work.finish_result(result, novarocks_functions::FunctionBindingError::from)
}

/// Inputs read from the current grouping scope, including a call's original
/// ordering until it is pruned. Frame projections read the same post-grouping scope.
pub(crate) fn window_group_inputs<'a>(
    args: &'a [TypedExpr],
    function_order_by: &'a [SortItem],
    partition_by: &'a [TypedExpr],
    order_by: &'a [SortItem],
    frame: Option<&'a WindowFrame>,
) -> impl Iterator<Item = &'a TypedExpr> {
    args.iter()
        .chain(partition_by)
        .chain(
            function_order_by
                .iter()
                .chain(order_by)
                .map(|sort| &sort.expr),
        )
        .chain(
            frame
                .into_iter()
                .flat_map(WindowFrame::inputs)
                .map(|e| &**e),
        )
}

pub(crate) fn select_scalar_function(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    args: &[TypedExpr],
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_functions::ResolvedFunctionBinding, novarocks_functions::FunctionBindingError>
{
    let arguments = args
        .iter()
        .map(|arg| function_argument(arg, constant_policy, control))
        .collect::<Result<Vec<_>, _>>()?;
    catalog.resolve_scalar_binding(name, &arguments, control)
}

/// Builds an explicit, fully typed function contract for structural IR tests
/// that do not run the analyzer. Production code must always resolve through
/// the injected catalog before constructing a function call.
#[cfg(test)]
pub(crate) fn test_function_binding(
    name: &str,
    args: &[TypedExpr],
    result_type: DataType,
    result_nullable: bool,
    volatility: novarocks_functions::FunctionVolatility,
) -> crate::binding::SqlFunctionBinding {
    use novarocks_functions::{
        FunctionArgumentEvaluation, FunctionFailureBehavior, FunctionId, FunctionKind,
        FunctionOverloadId, FunctionResultType, FunctionSemantics, FunctionValueType,
        ResolvedFunctionBinding,
    };

    crate::binding::SqlFunctionBinding::from_test(
        ResolvedFunctionBinding {
            aggregate_meaning: None,
            declared_scalar_invocation_data: false,
            admitted_execution_abi: None,
            function_id: FunctionId::try_new(format!("test.scalar/{name}/v1"))
                .expect("test function identity"),
            kind: FunctionKind::Scalar,
            semantics: FunctionSemantics {
                volatility,
                argument_evaluation: FunctionArgumentEvaluation::Eager,
                failure_behavior: FunctionFailureBehavior::Propagate,
                intrinsic_row_error: novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError,
            },
            logical_argument_count: args.len(),
            selected: novarocks_functions::FunctionBindingSelection {
                overload: FunctionOverloadId::try_new(format!("test.scalar/{name}/overload-v1"))
                    .expect("test function overload identity"),
                argument_types:
                    novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
                        args.iter()
                            .map(|argument| match &argument.kind {
                                ExprKind::LambdaFunction { params, body } => {
                                    novarocks_functions::FunctionArgumentType::Lambda {
                                        parameter_types:
                                            novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                                                params
                                                    .iter()
                                                    .map(|param| param.value_type.clone())
                                                    .collect(),
                                            ),
                                        result_type: body.value_type.clone(),
                                    }
                                }
                                _ => novarocks_functions::FunctionArgumentType::Value(
                                    argument.value_type.clone(),
                                ),
                            })
                            .collect(),
                    ),
                result_type: FunctionResultType::Scalar(FunctionValueType::new(
                    result_type,
                    result_nullable,
                )),
                aggregate: None,
            },
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

#[cfg(test)]
pub(crate) fn test_window_binding(
    name: &str,
    args: &[TypedExpr],
    result_type: DataType,
    result_nullable: bool,
) -> crate::binding::SqlFunctionBinding {
    use novarocks_functions::{FunctionId, FunctionKind, FunctionOverloadId};

    let mut binding = test_function_binding(
        name,
        args,
        result_type,
        result_nullable,
        novarocks_functions::FunctionVolatility::Immutable,
    )
    .as_ref()
    .clone();
    binding.function_id = FunctionId::try_new(format!("test.window/{name}/v1"))
        .expect("test window function identity");
    binding.kind = FunctionKind::Window;
    binding.semantics.intrinsic_row_error =
        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated;
    binding.selected.overload =
        FunctionOverloadId::try_new(format!("test.window/{name}/overload-v1"))
            .expect("test window function overload identity");
    crate::binding::SqlFunctionBinding::from_test(
        binding,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

/// Statement-local lexical address. It never names a relational input or port.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalBindingId(pub(crate) u32);

#[derive(Clone, Debug)]
pub enum ExprKind {
    /// Resolved column reference.
    ColumnRef {
        column_id: ColumnId,
        qualifier: Option<String>,
        column: String,
    },
    /// A value computed once before the scoped body.
    Let {
        binding: LocalBindingId,
        initializer: AstBox<TypedExpr>,
        body: AstBox<TypedExpr>,
    },
    LocalValue(LocalBindingId),
    /// Resolved lambda parameter reference.
    LambdaParamRef {
        name: String,
        slot_id: i32,
    },
    /// Literal value.
    Literal(LiteralValue),
    /// Materialized values keep their original Field, pool and selected ordinal.
    Constant(novarocks_functions::ConstantValue),
    /// Ordered Boolean connective.
    BooleanConnective {
        left: AstBox<TypedExpr>,
        op: crate::common::BooleanOp,
        right: AstBox<TypedExpr>,
    },
    /// Scalar function call (non-aggregate).
    FunctionCall {
        name: String,
        args: AstVec<TypedExpr>,
        distinct: bool,
        /// Exact argument and result types selected during analysis.
        /// Downstream stages must preserve this binding and must not resolve
        /// the call again from its display name.
        binding: crate::binding::SqlFunctionBinding,
        /// Semantics resolved by the request's immutable function catalog.
        /// The optimizer bridge preserves this value instead of reclassifying
        /// by name from ambient process state.
        volatility: crate::functions::FunctionVolatility,
    },
    /// Higher-order function lambda expression.
    LambdaFunction {
        #[expect(
            private_interfaces,
            reason = "The stable SQL shape intentionally carries a crate-private implementation detail."
        )]
        params: Vec<LambdaParam>,
        body: AstBox<TypedExpr>,
    },
    /// Aggregate function call.
    AggregateCall {
        occurrence: AggregateOccurrence,
        filter: Option<AstBox<TypedExpr>>,
        name: String,
        args: AstVec<TypedExpr>,
        distinct: bool,
        order_by: AstVec<SortItem>,
        resolved: crate::binding::SqlFunctionBinding,
    },
    /// CAST expression.
    Cast {
        cast_mode: Option<novarocks_scalar_types::TrinoCastMode>,
        expr: AstBox<TypedExpr>,
        target: DataType,
        decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    },
    /// IS [NOT] NULL.
    IsNull {
        expr: AstBox<TypedExpr>,
        negated: bool,
    },
    /// CASE [operand] WHEN ... THEN ... [ELSE ...] END.
    Case {
        ieee_float_equality: bool,
        operand: Option<AstBox<TypedExpr>>,
        when_then: AstVec<(TypedExpr, TypedExpr)>,
        else_expr: Option<AstBox<TypedExpr>>,
    },
    /// Parenthesized expression (preserved for display fidelity).
    Nested(AstBox<TypedExpr>),
    /// Window function call: `func(...) OVER (PARTITION BY ... ORDER BY ... frame)`.
    WindowCall {
        key_sources: WindowKeySources,
        name: String,
        args: AstVec<TypedExpr>,
        distinct: bool,
        binding: crate::binding::SqlFunctionBinding,
        /// ORDER BY owned by the aggregate call itself, for example
        /// `array_agg(value ORDER BY key)`. This is distinct from the ORDER BY
        /// in the OVER specification below.
        function_order_by: AstVec<SortItem>,
        /// Exact ordinary aggregate overload selected during analysis. Window-only
        /// functions carry `None`; aggregate functions used with OVER carry `Some`.
        aggregate_binding: Option<crate::binding::SqlFunctionBinding>,
        partition_by: AstVec<TypedExpr>,
        order_by: AstVec<SortItem>,
        window_frame: Option<AstBox<WindowFrame>>,
        /// `IGNORE NULLS` modifier for value window functions.
        /// `false` means default (RESPECT NULLS).
        ignore_nulls: bool,
    },
    /// A nonconstant Boolean definition under a call that reads no arguments.
    /// It has no relational column or SQL value.
    StaticMark,
    /// Placeholder for a subquery that will be rewritten into a JOIN.
    /// This is an intermediate representation created during expression analysis
    /// and consumed by the subquery rewriting pass before planning.
    #[allow(dead_code)]
    SubqueryPlaceholder {
        id: usize,
        #[expect(
            private_interfaces,
            reason = "The stable SQL shape intentionally carries a crate-private implementation detail."
        )]
        kind: SubqueryKind,
        data_type: DataType,
    },
    /// Lambda expression used by higher-order functions (e.g. array_map,
    /// array_filter). Produced only inside a higher-order function call's
    /// arguments; not a free-standing expression elsewhere.
    Lambda {
        /// Parameter names in declaration order (lower-cased).
        params: Vec<String>,
        /// Lambda body, analyzed under a scope that binds each `params[i]` to
        /// the corresponding higher-order function's element type.
        body: AstBox<TypedExpr>,
    },
}

/// The kind of subquery encountered in an expression.
#[derive(Clone, Debug)]
pub(crate) enum SubqueryKind {
    /// Scalar subquery: `col op (SELECT agg(...) FROM ...)`
    /// Stores the subquery AST, comparison operator, and the LHS expression.
    Scalar,
    /// EXISTS (SELECT ...) or NOT EXISTS (SELECT ...)
    Exists { negated: bool },
    /// col [NOT] IN (SELECT ...)
    InSubquery { negated: bool },
}

/// Which clause of the enclosing SELECT a scalar subquery was found in.
/// Determines where the planner inserts the Apply node relative to the
/// WHERE filter, the aggregate, and the projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ApplyClause {
    UnnestInput,
    Where,
    /// A scalar subquery nested in an aggregate argument. Its output must be
    /// produced before the Aggregate consumes that argument.
    AggregateInput,
    Having,
    Projection,
}

#[derive(Clone, Debug)]
pub(crate) struct RelationMarkSpec {
    pub probe_column: AnalyzedOutputField,
    pub predicate: TypedExpr,
    pub naa_author: Option<crate::common::naa::NaaAuthorFacts<TypedExpr>>,
}

/// The original bindings for both materialized keys and their equality.
#[derive(Clone, Debug)]
pub(crate) struct JsonMarkKeyBindings {
    pub keys: [crate::binding::SqlFunctionBinding; 2],
    pub equality: crate::binding::SqlFunctionBinding,
    pub build_probe: TypedExpr,
}

/// A clause-owned scalar subquery or value-form mark probe.
/// The planner emits `LogicalPlanKind::Apply` for scalar results and a
/// null-aware mark join for `mark_probe`. The inner query is
/// left INTACT — correlation predicates remain in its WHERE; M1b's
/// PushDownApplyFilter rule extracts them into the Apply's correlation_conjuncts.
// All fields are consumed by the M1a planner (Task 4) and M1b runtime (Task 5+).
// The dead_code allows on individual fields drop when each is first read in
// production code (the test build reads them but cfg(test) code is excluded
// from the non-test dead-code analysis).
#[derive(Clone, Debug)]
pub(crate) struct ApplyScalarSpec {
    /// The one value or the ROW of null-extended visible fields, in SELECT order.
    pub scalar_result: Option<TypedExpr>,
    /// JSON value-form IN uses the same clause insertion points, with a mark join.
    pub mark_probe: Option<TypedExpr>,
    /// Exact hidden-call selection for the materialized probe and RHS values.
    pub mark_key_bindings: Option<JsonMarkKeyBindings>,
    /// A materialized probe and an ordinary typed predicate over actual pairs.
    pub relation_mark: Option<RelationMarkSpec>,
    /// Placeholder id this spec replaced (matches the original SubqueryInfo.id).
    /// Read by M1b (AssertOneRow error message); unused in M1a production code.
    #[allow(dead_code)]
    pub subquery_id: usize,
    /// Which clause of the enclosing SELECT the subquery was found in.
    /// Read by the planner to select the insertion point.
    pub clause: ApplyClause,
    /// Fresh column representing the subquery's scalar value in outer exprs.
    /// Read by the planner to build the Apply node.
    pub output_column: AnalyzedOutputField,
    /// Fully-analyzed inner subquery, with outer references carrying the outer
    /// column ids (via merged-scope analysis). Becomes the Apply's right child.
    /// Read by the planner to plan Apply.right.
    pub inner: ResolvedQuery,
    /// Outer columns referenced inside the subquery (their ids are the outer
    /// factory's ids, since the outer scope was merged into the inner analysis).
    /// Read by the planner to populate Apply.correlation_column_ids.
    pub correlation_column_ids: Vec<ColumnId>,
    /// Scalar subqueries must yield <= 1 row; M1b discharges this when the inner
    /// is a scalar aggregate grouped by the correlation key.
    /// Read by the planner to set Apply.need_check_max_rows.
    pub need_check_max_rows: bool,
    /// Original subquery SQL text, for the M1b AssertOneRow runtime message.
    /// Read by M1b; unused in M1a production code.
    #[allow(dead_code)]
    pub subquery_text: String,
}

/// An EXISTS / NOT EXISTS / IN / NOT IN subquery routed to the Apply framework
/// Parallel to `ApplyScalarSpec`; the planner consumes these to
/// emit `LogicalPlanKind::Apply` with `ApplyKind::Exists` / `ApplyKind::In`. The
/// inner query is left INTACT — its WHERE (correlation + residual) is read by
/// the M3 to-join rules (`ExistentialApplyToJoin` / `QuantifiedApplyToJoin`).
// Constructed and read by analyzer collection and planner in Task 2/3.
#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct ApplyPredicateSpec {
    /// Placeholder id this spec replaced (matches the original SubqueryInfo.id).
    pub subquery_id: usize,
    /// EXISTS{negated} or InSubquery{negated}. Maps to the planner ApplyKind.
    pub kind: SubqueryKind,
    /// Which clause the placeholder lived in. M3 only records `Where`.
    pub clause: ApplyClause,
    /// Fresh Boolean indicator column for the subquery in the Apply schema.
    /// Removed from the outer filter (semantics carried by the semi/anti join),
    /// so it is never referenced; it disappears when the join replaces the Apply.
    pub output_column: AnalyzedOutputField,
    /// Fully-analyzed inner subquery (outer refs carry outer column ids).
    pub inner: ResolvedQuery,
    /// Outer columns referenced inside the subquery (the correlation keys).
    pub correlation_column_ids: Vec<ColumnId>,
    /// For IN/NOT IN: the analyzed single-column LHS. None for EXISTS.
    pub in_lhs: Option<TypedExpr>,
    /// True iff the subquery is a top-level AND conjunct of WHERE (always true
    /// for an M3-recorded spec; carried for the planner and EXPLAIN parity).
    pub use_semi_anti: bool,
    /// Original subquery SQL text (diagnostics).
    pub subquery_text: String,
}

/// A collected subquery from expression analysis, ready for rewriting.
#[derive(Clone, Debug)]
pub(crate) struct SubqueryInfo {
    pub id: usize,
    pub kind: SubqueryKind,
    pub subquery: novarocks_sql_parser::ast::AstBox<SqlQuery>,
    /// The resolved data type of the subquery result (scalar).
    #[allow(dead_code)]
    pub data_type: DataType,
    /// For IN subquery: the left-hand expression from the outer query.
    pub in_expr: Option<Box<SqlExpr>>,
}

#[cfg(test)]
mod tests;

impl TypedExpr {
    /// Only a value already computed without reading the input is proof.
    pub(crate) fn is_constant_value(&self) -> bool {
        matches!(self.kind, ExprKind::Literal(_) | ExprKind::Constant(_))
    }
}
