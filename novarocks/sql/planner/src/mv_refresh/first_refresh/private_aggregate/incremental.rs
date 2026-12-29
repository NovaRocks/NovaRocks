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

use super::*;
use crate::{
    analysis::{JoinKind, ProjectItem},
    column_id::ColumnId,
    compiler::SqlMvContentApplyTarget,
    planner::{
        logical::{LogicalAggregateNode, LogicalJoinNode},
        payload::{AggregateCall, PlanFilterNode, PlanValuesNode},
    },
};
use novarocks_functions::MvSketchKernel;
use novarocks_scalar_types::OperatorFunction;
use std::collections::hash_map::Entry;

mod append_extrema;
mod independent_operands;
mod scoped_average_repair;
mod scoped_distinct_repair;
mod scoped_extrema_repair;
mod scoped_sketch_repair;
pub(super) use scoped_average_repair::admits_layout as admits_scoped_bigint_average_layout;
pub(super) use scoped_distinct_repair::admits_layout as admits_scoped_distinct_layout;
pub(super) use scoped_extrema_repair::admits_layout as admits_scoped_extrema_layout;

use append_extrema::AppendExtremum;
use independent_operands::{OperandBindings, ReducedOperands};

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
enum SignedNumericCall {
    Sum,
    DecimalAvg,
}

impl SignedNumericCall {
    fn for_call(call: &SqlMvAggregateStateCall) -> Option<Self> {
        match call.contract.semantics() {
            AggregateSemantics::Sum => Some(Self::Sum),
            AggregateSemantics::Average => Some(Self::DecimalAvg),
            _ => None,
        }
    }

    fn delta(self) -> (&'static str, MvNumericKernel) {
        match self {
            Self::Sum => ("__mv_sum_delta", MvNumericKernel::SumDelta),
            Self::DecimalAvg => ("__mv_avg_decimal_delta", MvNumericKernel::AvgDecimalDelta),
        }
    }

    fn apply(self) -> (&'static str, MvNumericKernel) {
        match self {
            Self::Sum => ("__mv_sum_apply", MvNumericKernel::SumApply),
            Self::DecimalAvg => ("__mv_avg_decimal_apply", MvNumericKernel::AvgDecimalApply),
        }
    }
}

pub(super) fn admits_call(call: &SqlMvAggregateStateCall) -> bool {
    call.contract.kind() == AggregateMaintenanceKind::Reversible
        && call.contract.admission() == AggregateMaintenanceAdmission::Supported
        && (call.contract.semantics() == AggregateSemantics::Count
            || is_boolean_call(call)
            || SignedNumericCall::for_call(call).is_some())
}

pub(super) fn admits_append_extremum(call: &SqlMvAggregateStateCall) -> bool {
    AppendExtremum::for_call(call).is_some()
}

fn is_boolean_call(call: &SqlMvAggregateStateCall) -> bool {
    matches!(
        call.contract.semantics(),
        AggregateSemantics::And | AggregateSemantics::Or
    )
}

struct Author<'a> {
    factory: &'a mut ColumnRefFactory,
    installed: &'a PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &'a dyn PureCompileControl,
}

struct MatchedGroup {
    plan: LogicalPlanNode,
    old: Vec<OutputColumn>,
    columns: Vec<OutputColumn>,
    hash: OutputColumn,
    relation: TypedExpr,
}

pub(super) enum SignedSource<'a> {
    Single(&'a StateWindow),
    BranchSingle(&'a join_delta_source::SqlMvPrivateAggregateSourceWindow),
    AppendOnlyExtrema {
        window: &'a StateWindow,
        occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    },
    AppendOnlySketch {
        window: &'a StateWindow,
        occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    },
    Join(&'a [join_delta_source::SqlMvPrivateAggregateSourceWindow]),
    FanIn(&'a [join_delta_source::SqlMvPrivateAggregateSourceWindow]),
}

pub(super) fn rewrite(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: SignedSource<'_>,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    Author {
        factory,
        installed,
        overflow,
        constants,
        control,
    }
    .build(input, layout, source, target, None)
}

pub(super) fn rewrite_union(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    windows: &[branch_union::SqlMvPrivateAggregateBranchWindow],
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    use branch_union::SqlMvPrivateAggregateBranchWindow;
    if relation(layout)?.group_keys.len() <= 1 {
        return Err(invalid(
            "private signed UNION must retain an original non-global group key",
        ));
    }
    let leaves = branch_union::bound_leaves(input, windows.len())?;
    branch_union::validate_windows(windows)?;
    let mut author = Author {
        factory,
        installed,
        overflow,
        constants,
        control,
    };
    let mut children = Vec::new();
    for (ordinal, (leaf, window)) in leaves.into_iter().zip(windows).enumerate() {
        if !window.has_delta() {
            let [aggregate] = leaf.children.as_slice() else {
                return Err(invalid("private signed UNION lost its original aggregate"));
            };
            let [raw] = aggregate.children.as_slice() else {
                return Err(invalid("private signed UNION lost its original source"));
            };
            let mut raw = raw.clone();
            // Validate the omitted arm against the original bound source too.
            // No signed source or fixed T read is opened for a zero arm.
            match window {
                SqlMvPrivateAggregateBranchWindow::Single(window) => {
                    join_delta_source::mark_original_occurrence(&mut raw, window, control)?;
                }
                SqlMvPrivateAggregateBranchWindow::Join(windows) => {
                    join_delta_source::freeze_repair_to(&mut raw, windows, control)?;
                }
            }
            continue;
        }
        let ordinal = i32::try_from(ordinal)
            .map_err(|_| invalid("private signed UNION branch ordinal exceeds INTEGER"))?;
        let source = match window {
            SqlMvPrivateAggregateBranchWindow::Single(window) => SignedSource::BranchSingle(window),
            SqlMvPrivateAggregateBranchWindow::Join(windows) => SignedSource::Join(windows),
        };
        children.push(author.build(leaf, layout, source, target, Some(ordinal))?);
    }
    branch_union::combine_bag(children, author.factory)
}

/// Candidate entry for a future exact scoped-write owner. This function
/// returns a logical claim only and is not a refresh strategy admission.
#[allow(dead_code)]
pub(super) fn rewrite_scoped_distinct_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: DistinctRepairSource<'_>,
    cte: crate::analysis::cte::CteId,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<scoped_distinct_repair::ScopedRepairPlan, SqlCompileError> {
    let mut author = Author {
        factory,
        installed,
        overflow,
        constants,
        control,
    };
    scoped_distinct_repair::author_candidate(&mut author, input, layout, source, cte, target)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Separate original definition, connector scope, and function owners"
)]
pub(super) fn rewrite_scoped_extrema_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: &StateWindow,
    occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    sliced_to: Option<&super::super::SqlMvPartitionSourceBinding>,
    cte: crate::analysis::cte::CteId,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<scoped_distinct_repair::ScopedRepairPlan, SqlCompileError> {
    let mut author = Author {
        factory,
        installed,
        overflow,
        constants,
        control,
    };
    let request = scoped_distinct_repair::RepairSourceRequest {
        window: source,
        occurrence,
        sliced_to,
    };
    scoped_extrema_repair::author_candidate(&mut author, input, layout, request, cte, target)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Separate original definition, connector scope, and function owners"
)]
pub(super) fn rewrite_scoped_bigint_average_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: &StateWindow,
    occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    sliced_to: Option<&super::super::SqlMvPartitionSourceBinding>,
    cte: crate::analysis::cte::CteId,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<scoped_distinct_repair::ScopedRepairPlan, SqlCompileError> {
    let mut author = Author {
        factory,
        installed,
        overflow,
        constants,
        control,
    };
    let request = scoped_distinct_repair::RepairSourceRequest {
        window: source,
        occurrence,
        sliced_to,
    };
    scoped_average_repair::author_candidate(&mut author, input, layout, request, cte, target)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The original request retains its independent planning owners"
)]
pub(super) fn rewrite_scoped_sketch_candidate(
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: &StateWindow,
    occurrence: crate::compiler::SqlMvRelationOccurrenceId,
    sliced_to: Option<&super::super::SqlMvPartitionSourceBinding>,
    cte: crate::analysis::cte::CteId,
    target: &SqlMvContentApplyTarget,
    factory: &mut ColumnRefFactory,
    installed: &PureEngineFunctionCatalog,
    overflow: DecimalOverflowPolicy,
    constants: novarocks_functions::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<scoped_distinct_repair::ScopedRepairPlan, SqlCompileError> {
    let mut author = Author {
        factory,
        installed,
        overflow,
        constants,
        control,
    };
    let request = scoped_distinct_repair::RepairSourceRequest {
        window: source,
        occurrence,
        sliced_to,
    };
    scoped_sketch_repair::author_candidate(&mut author, input, layout, request, cte, target)
}

fn int(value: i64) -> TypedExpr {
    TypedExpr {
        value_type: FunctionValueType::new(DataType::Int64, false),
        kind: ExprKind::Literal(LiteralValue::Int(value)),
    }
}

fn boolean(value: bool) -> TypedExpr {
    TypedExpr {
        value_type: FunctionValueType::new(DataType::Boolean, false),
        kind: ExprKind::Literal(LiteralValue::Bool(value)),
    }
}

fn case(
    when: TypedExpr,
    then: TypedExpr,
    otherwise: TypedExpr,
    result: FunctionValueType,
) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: vec![(when, then)].into(),
            else_expr: Some(ast::AstBox::new(otherwise)),
        },
        value_type: result,
    }
}

fn is_null(value: TypedExpr, negated: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::IsNull {
            expr: ast::AstBox::new(value),
            negated,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn and(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: ast::AstBox::new(right),
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn or(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: ast::AstBox::new(left),
            op: crate::common::BooleanOp::Or,
            right: ast::AstBox::new(right),
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn filter(input: LogicalPlanNode, predicate: TypedExpr) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate }),
        vec![input],
        None,
    )
}

fn lookup(columns: &[OutputColumn], id: ColumnId) -> Result<&OutputColumn, SqlCompileError> {
    columns
        .iter()
        .find(|col| col.column_id == id)
        .ok_or_else(|| invalid("private state change lost an exact input occurrence"))
}

impl Author<'_> {
    fn output(&mut self, name: &str, value_type: FunctionValueType) -> OutputColumn {
        OutputColumn {
            column_id: self
                .factory
                .create(None, name.to_owned(), value_type.clone()),
            name: name.to_owned(),
            value_type,
            is_internal: false,
        }
    }

    fn arguments(&self, values: &[TypedExpr]) -> Result<Vec<FunctionArgument>, SqlCompileError> {
        values
            .iter()
            .map(|value| {
                crate::analysis::function_argument(value, self.constants, self.control)
                    .map_err(SqlCompileError::from)
            })
            .collect()
    }

    fn installed(
        &self,
        id: &str,
        kind: FunctionKind,
        args: &[TypedExpr],
    ) -> Result<novarocks_functions::ResolvedFunctionBinding, SqlCompileError> {
        let types = self.arguments(args)?;
        self.installed
            .metadata()
            .resolve_bound_trusted_by_id(
                &FunctionId::try_new(id).map_err(|cause| invalid(cause.to_string()))?,
                kind,
                FunctionBindingRequest {
                    arguments: &types,
                    logical_argument_count: types.len(),
                    expected_result_type: None,
                },
                self.control,
            )
            .map_err(SqlCompileError::from)
    }

    fn sketch_kernel(
        &self,
        kernel: MvSketchKernel,
        declared: &SqlMvAggregateStateCall,
        args: &[TypedExpr],
    ) -> Result<novarocks_functions::ResolvedFunctionBinding, SqlCompileError> {
        let arguments = self.arguments(args)?;
        sketch::bind(
            kernel,
            declared,
            self.installed.metadata(),
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            self.overflow,
            self.control,
        )
        .map_err(SqlCompileError::from)
    }

    fn typed_kernel(
        &self,
        kernel: MvNumericKernel,
        args: &[TypedExpr],
    ) -> Result<novarocks_functions::ResolvedFunctionBinding, SqlCompileError> {
        let types = self.arguments(args)?;
        kernel
            .bind(
                self.installed.metadata(),
                FunctionBindingRequest {
                    arguments: &types,
                    logical_argument_count: types.len(),
                    expected_result_type: None,
                },
                self.control,
            )
            .map_err(SqlCompileError::from)
    }

    fn operator(
        &self,
        operator: OperatorFunction,
        args: Vec<TypedExpr>,
    ) -> Result<TypedExpr, SqlCompileError> {
        scalar(
            self.installed(operator.function_id_text(), FunctionKind::Scalar, &args)?,
            operator.catalog_name(),
            args,
            self.overflow,
        )
    }

    fn coalesce(&self, count: TypedExpr) -> Result<TypedExpr, SqlCompileError> {
        let args = vec![count, int(0)];
        scalar(
            self.installed("builtin.scalar/coalesce/v1", FunctionKind::Scalar, &args)?,
            "coalesce",
            args,
            self.overflow,
        )
    }

    fn sum(
        &mut self,
        name: &str,
        arg: TypedExpr,
    ) -> Result<(AggregateCall, OutputColumn), SqlCompileError> {
        let args = vec![arg];
        let binding = MvReduction::Sum.bind(
            self.installed.metadata(),
            &self.arguments(&args)?,
            self.control,
        )?;
        self.aggregate(name, args, binding)
    }

    fn aggregate(
        &mut self,
        name: &str,
        args: Vec<TypedExpr>,
        binding: novarocks_functions::ResolvedFunctionBinding,
    ) -> Result<(AggregateCall, OutputColumn), SqlCompileError> {
        let decl = self.output(name, function_result(&binding)?);
        let binding = SqlFunctionBinding::from_plan(
            PlanBindingAuthority::MvRefresh(super::super::BindingAuthority(())),
            binding,
            self.overflow,
        );
        let call = AggregateCall {
            name: name.to_owned(),
            distinct: false,
            result_type: decl.value_type.clone(),
            output_column_id: decl.column_id,
            source: AggregateArgumentSource::logical_update(args, Vec::new(), binding),
        };
        Ok((call, decl))
    }

    fn group(
        &self,
        input: LogicalPlanNode,
        keys: &[OutputColumn],
        calls: Vec<(AggregateCall, OutputColumn)>,
    ) -> LogicalPlanNode {
        let (aggregates, mut outputs): (Vec<_>, Vec<_>) = calls.into_iter().unzip();
        outputs.splice(0..0, keys.iter().cloned());
        LogicalPlanNode::new(
            LogicalPlanKind::Aggregate(LogicalAggregateNode {
                group_by: keys.iter().map(column).collect(),
                aggregates,
                output_columns: outputs,
                already_pushed: false,
                empty_groups: vec![],
                determined_keys: vec![],
            }),
            vec![input],
            None,
        )
    }

    fn weights(
        &self,
        weight: &OutputColumn,
        value_gate: Option<TypedExpr>,
    ) -> Result<(TypedExpr, TypedExpr), SqlCompileError> {
        let positive =
            self.operator(OperatorFunction::GreaterThan, vec![column(weight), int(0)])?;
        let negative = self.operator(OperatorFunction::LessThan, vec![column(weight), int(0)])?;
        let negated = self.operator(OperatorFunction::Negation, vec![column(weight)])?;
        let condition = |condition| match &value_gate {
            Some(gate) => and(gate.clone(), condition),
            None => condition,
        };
        let ty = weight.value_type.clone();
        Ok((
            case(condition(positive), column(weight), int(0), ty.clone()),
            case(condition(negative), negated, int(0), ty),
        ))
    }
}

impl Author<'_> {
    fn build(
        &mut self,
        input: &LogicalPlanNode,
        layout: &SqlMvAggregateStateTableLayout,
        source: SignedSource<'_>,
        target: &SqlMvContentApplyTarget,
        branch: Option<i32>,
    ) -> Result<LogicalPlanNode, SqlCompileError> {
        let relation = relation(layout)?;
        let branch_key_count = usize::from(branch.is_some());
        let append_only_extrema = matches!(&source, SignedSource::AppendOnlyExtrema { .. });
        if append_only_extrema && !relation.calls.iter().any(admits_append_extremum) {
            return Err(invalid(
                "append-only state maintenance has no admitted extremum",
            ));
        }
        let append_only_sketch = matches!(&source, SignedSource::AppendOnlySketch { .. });
        if append_only_sketch && !sketch::supports_append_layout(layout) {
            return Err(invalid("append-only sketch lost its exact bound layout"));
        }
        let LogicalPlanKind::Project(outputs) = &input.kind else {
            return Err(invalid(
                "private incremental state requires its original analyzed projection",
            ));
        };
        let [aggregate] = input.children.as_slice() else {
            return Err(invalid(
                "private incremental state projection has a different input arity",
            ));
        };
        let LogicalPlanKind::Aggregate(original) = &aggregate.kind else {
            return Err(invalid(
                "private incremental state requires its original bound aggregate",
            ));
        };
        let [raw] = aggregate.children.as_slice() else {
            return Err(invalid(
                "private incremental state aggregate has a different input arity",
            ));
        };
        let original_call = |ordinal| {
            let name = format!("{OPERAND}{ordinal}");
            let Some(projected) = outputs.items.iter().find(|item| item.output_name == name) else {
                return Err(invalid(
                    "private incremental state lacks an original call occurrence",
                ));
            };
            let ExprKind::ColumnRef { column_id, .. } = &projected.expr.kind else {
                return Err(invalid(
                    "private incremental state lost an original call result",
                ));
            };
            original
                .aggregates
                .iter()
                .find(|call| call.output_column_id == *column_id)
                .ok_or_else(|| invalid("private incremental state lacks its exact original call"))
        };
        let mut operands = OperandBindings::new(relation.calls.len());
        for (ordinal, declared) in relation.calls.iter().enumerate() {
            let original = original_call(ordinal)?;
            let (arguments, orders, binding) =
                original.source.logical_parts().ok_or_else(|| {
                    invalid("private incremental state lacks original bound call inputs")
                })?;
            if original.distinct || !orders.is_empty() || original.source.filter().is_some() {
                return Err(invalid(
                    "private signed state requires a direct admitted numeric call",
                ));
            }
            let accuracy = if append_only_sketch {
                sketch::verify_original_accuracy(declared, arguments)?
            } else {
                None
            };
            let observed = novarocks_functions::AggregateMaintenanceContract::for_binding(
                binding.resolved(),
                original.distinct,
                self.overflow,
                accuracy.as_ref(),
            )
            .map_err(|cause| invalid(cause.to_string()))?;
            let admitted = admits_call(declared)
                || (append_only_extrema && admits_append_extremum(declared))
                || (append_only_sketch && sketch::supports(declared));
            if observed != declared.contract || !admitted {
                return Err(invalid(
                    "private signed state has no identical admitted maintenance call",
                ));
            }
            if let Some(argument) = arguments.first() {
                let id = original
                    .source
                    .projected_argument(0)
                    .or({
                        if let ExprKind::ColumnRef { column_id, .. } = &argument.kind {
                            Some(*column_id)
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| {
                        invalid("private signed state argument lacks its exact projected value")
                    })?;
                operands.insert(ordinal, id, argument, declared)?;
            }
        }
        if original.group_by.len() + branch_key_count != relation.group_keys.len() {
            return Err(invalid(
                "private signed state differs from its declared group key count",
            ));
        }
        let (raw, action) = match source {
            SignedSource::Single(window) => {
                let mut raw = raw.clone();
                let action = bind_window(&mut raw, window, self.factory, false)?;
                (raw, action)
            }
            SignedSource::BranchSingle(window) => {
                let mut raw = raw.clone();
                join_delta_source::mark_original_occurrence(&mut raw, window, self.control)?;
                let window = StateWindow {
                    table: window.table.clone(),
                    from: window.from_snapshot,
                    to: window.to_snapshot,
                };
                let action = bind_window(&mut raw, &window, self.factory, false)?;
                (raw, action)
            }
            SignedSource::AppendOnlyExtrema { window, occurrence }
            | SignedSource::AppendOnlySketch { window, occurrence } => {
                let mut raw = raw.clone();
                append_extrema::bind_exact_source(&mut raw, occurrence, self.control)?;
                let action = bind_window(&mut raw, window, self.factory, false)?;
                (raw, action)
            }
            SignedSource::Join(windows) => {
                join_delta_source::rewrite(raw.clone(), windows, self.factory, self.control)?
            }
            SignedSource::FanIn(windows) => {
                fan_in::rewrite(raw.clone(), windows, self.factory, self.control)?
            }
        };
        let mut raw_fields = original
            .group_by
            .iter()
            .zip(&relation.group_keys[branch_key_count..])
            .map(|(expr, key)| {
                (
                    layout.state_columns[key.column].ddl.name.clone(),
                    expr.clone(),
                )
            })
            .collect::<Vec<_>>();
        if let Some(branch) = branch {
            let key = &layout.state_columns[relation.group_keys[0].column];
            raw_fields.insert(
                0,
                (
                    key.ddl.name.clone(),
                    branch_union::branch_literal(key, branch),
                ),
            );
        }
        let normalized = if append_only_sketch {
            operands.normalized_append_only(self, raw, raw_fields, &action)?
        } else {
            operands.normalized(self, raw, raw_fields, &action)?
        };
        let ReducedOperands {
            plan: delta,
            keys,
            plus,
            minus,
            count_bounds,
            boolean_bounds,
            numeric_deltas,
            extrema_deltas,
            sketch_delta,
        } = normalized.reduce(self, &relation.calls, &operands.call_operands)?;
        let MatchedGroup {
            plan: joined,
            old,
            columns: joined_columns,
            hash,
            relation: current_relation,
        } = self.match_old_group(delta, &keys, layout, target)?;
        let old_rows = column(&old[relation.row_count_column]);
        let new_rows = self.apply_group_rows(old_rows.clone(), &plus, &minus)?;
        let mut new: Vec<Option<TypedExpr>> = vec![None; layout.state_columns.len()];
        new[layout.relation_id_column] = Some(current_relation);
        new[layout.group_hash_column] = Some(column(&hash));
        new[relation.row_count_column] = Some(new_rows.clone());
        for (key, group) in keys.iter().zip(&relation.group_keys) {
            new[group.column] = Some(column(key));
        }
        let mut updated_states = HashMap::new();
        let mut updated_extrema = HashMap::new();
        let mut arguments = joined_columns
            .iter()
            .map(|col| ProjectItem {
                expr: column(col),
                output_name: col.name.clone(),
                output_column_id: col.column_id,
            })
            .collect::<Vec<_>>();
        for (declared, operand) in relation.calls.iter().zip(operands.call_operands) {
            match declared.contract.semantics() {
                AggregateSemantics::Count => {
                    let [slot] = declared.columns.as_slice() else {
                        return Err(invalid("private COUNT state layout is invalid"));
                    };
                    new[*slot] = Some(if declared.contract.input().is_some() {
                        let (plus, minus) = operand
                            .and_then(|id| count_bounds.get(&id))
                            .ok_or_else(|| invalid("private COUNT lost its exact signed counts"))?;
                        let args = vec![
                            column(&old[*slot]),
                            old_rows.clone(),
                            self.coalesce(column(plus))?,
                            self.coalesce(column(minus))?,
                            new_rows.clone(),
                        ];
                        scalar(
                            self.typed_kernel(MvNumericKernel::CountApply, &args)?,
                            "__mv_count_apply",
                            args,
                            self.overflow,
                        )?
                    } else {
                        new_rows.clone()
                    });
                }
                AggregateSemantics::And | AggregateSemantics::Or => {
                    let [truth, falsehood] = declared.columns.as_slice() else {
                        return Err(invalid("private Boolean state layout is invalid"));
                    };
                    let [add_true, retract_true, add_false, retract_false] = operand
                        .and_then(|id| boolean_bounds.get(&id))
                        .ok_or_else(|| {
                            invalid("private Boolean state lost its exact signed counts")
                        })?;
                    let args = vec![
                        column(&old[*truth]),
                        column(&old[*falsehood]),
                        old_rows.clone(),
                        self.coalesce(column(add_true))?,
                        self.coalesce(column(retract_true))?,
                        self.coalesce(column(add_false))?,
                        self.coalesce(column(retract_false))?,
                        new_rows.clone(),
                    ];
                    let expr = scalar(
                        self.typed_kernel(MvNumericKernel::BoolApply, &args)?,
                        "__mv_bool_apply",
                        args,
                        self.overflow,
                    )?;
                    let row = self.output("__mv_bool_apply", expr.value_type.clone());
                    arguments.push(ProjectItem {
                        output_name: row.name.clone(),
                        output_column_id: row.column_id,
                        expr,
                    });
                    for (index, slot) in declared.columns.iter().copied().enumerate() {
                        new[slot] = Some(complete_component(
                            &row,
                            index,
                            self.installed,
                            self.overflow,
                            self.constants,
                            self.control,
                        )?);
                    }
                }
                AggregateSemantics::ApproximateDistinct { .. } if append_only_sketch => {
                    let [slot] = declared.columns.as_slice() else {
                        return Err(invalid("append-only sketch state has invalid lanes"));
                    };
                    let delta = sketch_delta.as_ref().ok_or_else(|| {
                        invalid("append-only sketch lacks its exact signed delta")
                    })?;
                    let mut args = vec![
                        column(&old[*slot]),
                        column(delta),
                        old_rows.clone(),
                        self.coalesce(column(&minus))?,
                        sketch::input_witness(declared)?,
                    ];
                    sketch::append_accuracy(declared, &mut args);
                    let kernel = MvSketchKernel::TrinoAppendApply;
                    let expr = scalar(
                        self.sketch_kernel(kernel, declared, &args)?,
                        kernel.name(),
                        args,
                        self.overflow,
                    )?;
                    let merged = self.output(kernel.name(), expr.value_type.clone());
                    arguments.push(ProjectItem {
                        output_name: merged.name.clone(),
                        output_column_id: merged.column_id,
                        expr,
                    });
                    new[*slot] = Some(column(&merged));
                }
                AggregateSemantics::Min | AggregateSemantics::Max => {
                    let family = AppendExtremum::for_call(declared)
                        .ok_or_else(|| invalid("append-only state lost its exact extremum"))?;
                    let [value, multiplicity, count] = declared.columns.as_slice() else {
                        return Err(invalid("append-only extremum state has invalid lanes"));
                    };
                    let operand = operand
                        .ok_or_else(|| invalid("append-only extremum lost its exact operand"))?;
                    let key = (operand, family);
                    let row = match updated_extrema.entry(key) {
                        Entry::Occupied(entry) => entry.into_mut(),
                        Entry::Vacant(entry) => {
                            let delta = extrema_deltas.get(&key).ok_or_else(|| {
                                invalid("append-only extremum lacks its signed delta")
                            })?;
                            let args = vec![
                                column(&old[*value]),
                                column(&old[*multiplicity]),
                                column(&old[*count]),
                                old_rows.clone(),
                                column(delta),
                                new_rows.clone(),
                                self.coalesce(column(&minus))?,
                            ];
                            let kernel = family.apply();
                            let expr = scalar(
                                self.typed_extremum(kernel, &args)?,
                                kernel.name(),
                                args,
                                self.overflow,
                            )?;
                            let row = self.output(kernel.name(), expr.value_type.clone());
                            arguments.push(ProjectItem {
                                output_name: row.name.clone(),
                                output_column_id: row.column_id,
                                expr,
                            });
                            entry.insert(row)
                        }
                    };
                    for (index, slot) in declared.columns.iter().copied().enumerate() {
                        new[slot] = Some(complete_component(
                            row,
                            index,
                            self.installed,
                            self.overflow,
                            self.constants,
                            self.control,
                        )?);
                    }
                }
                AggregateSemantics::Sum | AggregateSemantics::Average => {
                    let family = SignedNumericCall::for_call(declared).ok_or_else(|| {
                        invalid("private signed state lost its original update class")
                    })?;
                    let [sum, count] = declared.columns.as_slice() else {
                        return Err(invalid("private numeric state layout is invalid"));
                    };
                    let operand = operand.ok_or_else(|| {
                        invalid("private numeric state lost its exact signed argument")
                    })?;
                    let call = (operand, family);
                    let row = match updated_states.entry(call) {
                        Entry::Occupied(entry) => entry.into_mut(),
                        Entry::Vacant(entry) => {
                            let delta = numeric_deltas.get(&call).ok_or_else(|| {
                                invalid("private numeric state lost its signed delta")
                            })?;
                            let mut args =
                                vec![column(&old[*sum]), column(&old[*count]), old_rows.clone()];
                            for index in 0..3 {
                                args.push(complete_component(
                                    delta,
                                    index,
                                    self.installed,
                                    self.overflow,
                                    self.constants,
                                    self.control,
                                )?);
                            }
                            args.push(new_rows.clone());
                            args.push(numeric_input_witness(declared)?);
                            let (name, kernel) = family.apply();
                            let expr = scalar(
                                self.typed_kernel(kernel, &args)?,
                                name,
                                args,
                                self.overflow,
                            )?;
                            let row = self.output(name, expr.value_type.clone());
                            arguments.push(ProjectItem {
                                output_name: row.name.clone(),
                                output_column_id: row.column_id,
                                expr,
                            });
                            entry.insert(row)
                        }
                    };
                    for (index, slot) in declared.columns.iter().copied().enumerate() {
                        new[slot] = Some(complete_component(
                            row,
                            index,
                            self.installed,
                            self.overflow,
                            self.constants,
                            self.control,
                        )?);
                    }
                }
                _ => {
                    return Err(invalid(
                        "private signed state requires a supported numeric maintenance class",
                    ));
                }
            }
        }
        let joined = LogicalPlanNode::new(
            LogicalPlanKind::Project(PlanProjectNode {
                items: arguments,
                output_qualifier: None,
            }),
            vec![joined],
            None,
        );
        self.events(joined, layout, &old, new, old_rows, new_rows)
    }

    fn match_old_group(
        &mut self,
        delta: LogicalPlanNode,
        keys: &[OutputColumn],
        layout: &SqlMvAggregateStateTableLayout,
        target: &SqlMvContentApplyTarget,
    ) -> Result<MatchedGroup, SqlCompileError> {
        let relation = relation(layout)?;
        let hash_decl = &layout.state_columns[layout.group_hash_column];
        let hash = self.output(&hash_decl.ddl.name, hash_decl.value_type.clone());
        let mut delta_columns = crate::planner::plan_output_columns(&delta)?;
        delta_columns.push(hash.clone());
        let delta = LogicalPlanNode::new(
            LogicalPlanKind::PersistentGroupingHash(
                crate::optimizer::operator::PersistentGroupingHashOp {
                    key_columns: keys.iter().map(|key| key.column_id).collect(),
                    output_columns: delta_columns,
                    algorithm: layout.hash,
                },
            ),
            vec![delta],
            None,
        );
        let old = read_fixed_state(self.factory, layout, target)?;
        let old_columns = crate::planner::plan_output_columns(&old)?;
        let current_relation = TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(i64::from(relation.relation_id))),
            value_type: layout.state_columns[layout.relation_id_column]
                .value_type
                .clone(),
        };
        let mut matches = self.operator(
            OperatorFunction::Equal,
            vec![
                column(&old_columns[layout.group_hash_column]),
                column(&hash),
            ],
        )?;
        matches = and(
            matches,
            self.operator(
                OperatorFunction::Equal,
                vec![
                    column(&old_columns[layout.relation_id_column]),
                    current_relation.clone(),
                ],
            )?,
        );
        for (delta_key, key) in keys.iter().zip(&relation.group_keys) {
            matches = and(
                matches,
                self.operator(
                    OperatorFunction::Identical,
                    vec![column(delta_key), column(&old_columns[key.column])],
                )?,
            );
        }
        let joined = LogicalPlanNode::new(
            LogicalPlanKind::Join(LogicalJoinNode {
                naa_author: None,
                join_type: JoinKind::LeftOuter,
                condition: Some(matches),
            }),
            vec![delta, old],
            None,
        );
        let joined_columns = crate::planner::plan_output_columns(&joined)?;
        let old = old_columns
            .iter()
            .map(|col| lookup(&joined_columns, col.column_id).cloned())
            .collect::<Result<Vec<_>, _>>()?;
        Ok(MatchedGroup {
            plan: joined,
            old,
            columns: joined_columns,
            hash,
            relation: current_relation,
        })
    }

    fn apply_group_rows(
        &self,
        old_rows: TypedExpr,
        plus: &OutputColumn,
        minus: &OutputColumn,
    ) -> Result<TypedExpr, SqlCompileError> {
        let args = vec![
            old_rows,
            self.coalesce(column(plus))?,
            self.coalesce(column(minus))?,
        ];
        scalar(
            self.typed_kernel(MvNumericKernel::GroupCountApply, &args)?,
            "__mv_group_count_apply",
            args,
            self.overflow,
        )
    }

    fn events(
        &mut self,
        input: LogicalPlanNode,
        layout: &SqlMvAggregateStateTableLayout,
        old: &[OutputColumn],
        mut new: Vec<Option<TypedExpr>>,
        old_rows: TypedExpr,
        new_rows: TypedExpr,
    ) -> Result<LogicalPlanNode, SqlCompileError> {
        let action = ImvActionColumn::output_column(self.factory.create(
            None,
            ImvActionColumn::NAME.to_owned(),
            FunctionValueType::new(DataType::Int8, false),
        ));
        let flag_type = FunctionValueType::new(DataType::Boolean, false);
        let retract_old = self.output("_mv_retract_old", flag_type.clone());
        let validate_empty = self.output("_mv_verify_empty", flag_type.clone());
        let flag = |value| TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Bool(value)),
            value_type: flag_type.clone(),
        };
        let literal = |value: i8| TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(i64::from(value))),
            value_type: action.value_type.clone(),
        };
        // When a group disappears, send a cancelling pair of its checked empty
        // state. Both rows must be evaluated and drained before ContentApply
        // retires the old row, including components unused by the delete row.
        let mut rows = vec![
            vec![
                literal(ImvActionColumn::DELETE_VALUE),
                flag(true),
                flag(false),
            ],
            vec![
                literal(ImvActionColumn::INSERT_VALUE),
                flag(false),
                flag(false),
            ],
        ];
        let keys = &relation(layout)?.group_keys;
        for key in keys {
            if layout.state_columns[key.column].value_type.nullable() {
                new[key.column] = new[key.column]
                    .take()
                    .map(|expr| stored_key(expr, self.overflow))
                    .transpose()?;
            }
        }
        let global = keys.is_empty();
        if !global {
            rows.extend([
                vec![
                    literal(ImvActionColumn::DELETE_VALUE),
                    flag(false),
                    flag(true),
                ],
                vec![
                    literal(ImvActionColumn::INSERT_VALUE),
                    flag(false),
                    flag(true),
                ],
            ]);
        }
        let signs = LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows,
                columns: vec![action.clone(), retract_old.clone(), validate_empty.clone()],
            }),
            Vec::new(),
            None,
        );
        let events = LogicalPlanNode::new(
            LogicalPlanKind::Join(LogicalJoinNode {
                naa_author: None,
                join_type: JoinKind::Cross,
                condition: None,
            }),
            vec![input, signs],
            None,
        );
        let retract = column(&retract_old);
        let keep_new = self.operator(OperatorFunction::BooleanNot, vec![retract.clone()])?;
        let has_old = is_null(old_rows, true);
        let kept = if global {
            or(and(retract.clone(), has_old), keep_new)
        } else {
            let empty = self.operator(OperatorFunction::Equal, vec![new_rows, int(0)])?;
            let requires_empty = self.operator(
                OperatorFunction::Identical,
                vec![column(&validate_empty), empty],
            )?;
            or(and(retract.clone(), has_old), and(keep_new, requires_empty))
        };
        let events = filter(events, kept);
        let mut fields = layout
            .state_columns
            .iter()
            .zip(old)
            .zip(new)
            .map(|((state, old), new)| {
                let new = new.ok_or_else(|| {
                    invalid("private changed state did not produce a declared field")
                })?;
                if new.value_type != state.value_type {
                    return Err(invalid(
                        "private changed state produced a different durable field declaration",
                    ));
                }
                Ok((
                    state.ddl.name.clone(),
                    case(retract.clone(), column(old), new, state.value_type.clone()),
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        fields.push((action.name.clone(), column(&action)));
        Ok(project(events, fields, self.factory))
    }
}
