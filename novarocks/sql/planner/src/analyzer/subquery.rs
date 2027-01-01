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

//! Bind a subquery once, while the names, access identity and original
//! expression are available. Placement belongs to the consumer of its result.

use super::{AnalyzerContext, scope::AnalyzerScope};
use crate::analysis::walk::{Visit, any_expression, rewrite_expression, walk_expression};
use crate::analysis::*;
use crate::analyze_error::AnalyzeError;
use crate::binding::SqlFunctionBinding;
use crate::column_id::ColumnId;
use crate::common::BooleanOp;
use arrow::datatypes::DataType;
use ast::{ComparisonOperator as Op, ComparisonQuantifier as Quantifier};
use novarocks_expression::typing::{NodeShape, syntax_comparison};
use novarocks_scalar_types::{FunctionValueType, OperatorFunction, ValueLogicalType};
use novarocks_sql_parser::{Span, ast};

impl AnalyzerContext<'_> {
    pub(super) fn hidden_field(
        &self,
        name: &str,
        value_type: FunctionValueType,
    ) -> AnalyzedOutputField {
        let column_id = self.alloc_column_id(None, name.to_owned(), value_type.clone());
        AnalyzedOutputField {
            column_id,
            name: name.to_owned(),
            field_name: None,
            value_type,
            aliased: false,
            is_internal: true,
        }
    }

    /// Expose equality keys shared by all alternatives. Fallible or volatile
    /// expressions must see their original short-circuit domains.
    fn factor_correlation(
        &self,
        predicate: &mut TypedExpr,
        outer: &[ColumnId],
    ) -> Result<(), AnalyzeError> {
        use crate::analysis::scalar_effects::as_analyze_error;
        use crate::common::{BinOp, binary_operator::typed_comparison};

        fn split(root: &TypedExpr, connective: BooleanOp) -> Vec<&TypedExpr> {
            let mut terms = Vec::new();
            walk_expression(root, &mut |node| match &node.kind {
                ExprKind::Nested(_) => Visit::Continue,
                ExprKind::BooleanConnective { op, .. } if *op == connective => Visit::Continue,
                _ => {
                    terms.push(node);
                    Visit::SkipChildren
                }
            });
            terms
        }

        let alternatives = split(predicate, BooleanOp::Or);
        if alternatives.len() < 2
            || !self
                .scalar_effects()
                .typed(predicate)
                .map_err(as_analyze_error)?
                .can_share()
        {
            return Ok(());
        }
        let mut branches: Vec<_> = alternatives
            .into_iter()
            .map(|expr| split(expr, BooleanOp::And))
            .collect();
        let reads_outer = |expr| {
            any_expression(
                expr,
                &|node| matches!(&node.kind, ExprKind::ColumnRef { column_id, .. } if outer.contains(column_id)),
            )
        };
        let mut common = Vec::new();
        'candidate: for term in branches[0].clone() {
            let Some((BinOp::Eq, [left, right])) = typed_comparison(term) else {
                continue;
            };
            if reads_outer(left) == reads_outer(right) {
                continue;
            }
            let mut indices = Vec::new();
            for branch in &branches {
                let mut index = None;
                for (i, other) in branch.iter().enumerate() {
                    if expr_identity::typed_expr_semantically_eq(term, other, self.control)
                        .map_err(as_analyze_error)?
                    {
                        index = Some(i);
                        break;
                    }
                }
                let Some(index) = index else {
                    continue 'candidate;
                };
                indices.push(index);
            }
            common.push(term.clone());
            for (branch, i) in branches.iter_mut().zip(indices) {
                branch.remove(i);
            }
        }
        let and = |left, right| connective(BooleanOp::And, left, right);
        let Some(keys) = common.into_iter().reduce(and) else {
            return Ok(());
        };
        let residual = branches
            .into_iter()
            .map(|branch| branch.into_iter().cloned().reduce(and))
            .collect::<Option<Vec<_>>>()
            .and_then(|terms| {
                terms
                    .into_iter()
                    .reduce(|left, right| connective(BooleanOp::Or, left, right))
            });
        *predicate = match residual {
            Some(other) => and(keys, other),
            None => keys,
        };
        Ok(())
    }

    pub(super) fn bind_subquery(
        &self,
        query: &ast::Query,
        scope: &AnalyzerScope,
        kind: SubqueryKind,
        operand: Option<(&ast::Expr, TypedExpr)>,
        subquery_span: Span,
        origin: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let child = self.nested_context(Some(std::rc::Rc::new(scope.clone())));
        let reads_before = child.cte_registry.borrow().correlated_reads.len();
        let mut inner = child.analyze_query(query)?;
        let definition_reads = child
            .cte_registry
            .borrow()
            .new_definition_reads(&self.cte_registry.borrow())
            .filter(|id| scope.contains_column_id(*id))
            .collect();
        let mut outer_columns = child.enclosing_reads(&inner);
        {
            // A WITH query is planned where this subquery reads it, so its
            // outer columns are reads of the subquery as well. Queries further
            // out only need the ones that they cannot provide themselves.
            let mut registry = child.cte_registry.borrow_mut();
            let reads = registry.correlated_reads.split_off(reads_before);
            outer_columns.extend_from_slice(&reads);
            registry.correlated_reads.extend(
                reads
                    .into_iter()
                    .filter(|column| self.is_enclosing_column(*column)),
            );
        }
        outer_columns.sort_unstable();
        outer_columns.dedup();
        self.absorb_semantic_scope(&child);
        let scalar = matches!(kind, SubqueryKind::Scalar);
        let correlated = !outer_columns.is_empty();
        if correlated && scope.is_pattern_input() {
            return Err(AnalyzeError::unsupported_expression(
                "Reference to a column from outer scope not allowed in this context",
                query.span,
            ));
        }
        if correlated
            && let QueryBody::Select(select) = &mut inner.body
            && let Some(filter) = &mut select.filter
        {
            self.factor_correlation(filter, &outer_columns)?;
        }
        let bindings = correlated
            .then(|| {
                self.bind_decorrelation(
                    origin,
                    scope,
                    if scalar { &inner.output_columns } else { &[] },
                )
                .map(Box::new)
            })
            .transpose()?;
        let id = self.alloc_subquery_id();
        let boolean = |nullable| FunctionValueType::new(DataType::Boolean, nullable);
        let in_expr = operand
            .as_ref()
            .map(|(syntax, _)| Box::new((*syntax).clone()));
        let (operation, value_type, negate) = match kind {
            SubqueryKind::Scalar => {
                let result = self.scalar_subquery_result(&inner, origin)?;
                let ty = result.value_type.clone();
                (
                    SubqueryOperation::Scalar {
                        result: Box::new(result),
                        text: crate::parser::query_for_diagnostic(query),
                    },
                    ty,
                    false,
                )
            }
            SubqueryKind::Exists { negated } => (
                SubqueryOperation::Exists {
                    count: correlated
                        .then(|| self.subquery_count(origin).map(Box::new))
                        .transpose()?,
                },
                boolean(false),
                negated,
            ),
            SubqueryKind::InSubquery { .. } | SubqueryKind::Quantified { .. } => {
                let (_, probe) =
                    operand.ok_or_else(|| AnalyzeError::internal("missing subquery operand"))?;
                let (operator, all, negated) = match kind {
                    SubqueryKind::InSubquery { negated } => (Op::Equal, false, negated),
                    SubqueryKind::Quantified {
                        operator: Op::NotEqual,
                        quantifier,
                    } => (Op::Equal, quantifier != Quantifier::All, true),
                    SubqueryKind::Quantified {
                        operator,
                        quantifier,
                    } => (operator, quantifier == Quantifier::All, false),
                    _ => unreachable!(),
                };
                let comparison =
                    self.bind_set_comparison(probe, &inner, operator, all, correlated, origin)?;
                (
                    SubqueryOperation::Compare(Box::new(comparison)),
                    boolean(true),
                    negated,
                )
            }
        };
        let output_column = self.hidden_field(&format!("__subquery_{id}"), value_type.clone());
        let placeholder = TypedExpr {
            kind: ExprKind::SubqueryPlaceholder {
                id,
                kind,
                data_type: value_type.data_type().clone(),
            },
            value_type,
        };
        self.collected_subqueries.borrow_mut().push(SubqueryInfo {
            id,
            subquery_span,
            definition_reads,
            subquery: ast::AstBox::new(query.clone()),
            in_expr,
            bound: Box::new(BoundSubquery {
                update_target: false,
                origin,
                output_column,
                inner,
                aliases: Vec::new(),
                outer_columns,
                bindings,
                operation,
            }),
        });
        if negate {
            self.analyze_boolean_not(placeholder, origin)
        } else {
            Ok(placeholder)
        }
    }

    fn subquery_aggregate(
        &self,
        name: &str,
        argument: &TypedExpr,
        span: Span,
    ) -> Result<SqlFunctionBinding, AnalyzeError> {
        super::resolve_expr::resolve_aggregate_function_call_with_order(
            &self.binding_finalizer(),
            name,
            false,
            std::slice::from_ref(argument),
            |_| Ok(Vec::new()),
            self.constant_policy,
            self.purpose,
            super::resolve_expr::AggregateCallSite::Group(span),
        )
        .map(|(binding, _)| binding)
    }

    fn subquery_count(&self, span: Span) -> Result<MatchCount, AnalyzeError> {
        let flag = self.hidden_field(
            "__candidate",
            FunctionValueType::new(DataType::Boolean, true),
        );
        let count_if = self.subquery_aggregate("count_if", &flag.column_ref(), span)?;
        let n = self
            .hidden_field(
                "__matches",
                crate::functions::aggregate_result_type(&count_if).clone(),
            )
            .column_ref();
        let positive = self
            .type_scalar_call(
                NodeShape::Operator(OperatorFunction::GreaterThan),
                vec![n.clone(), n],
                span,
            )?
            .binding;
        Ok(MatchCount { count_if, positive })
    }

    fn comparison_values(
        &self,
        mut probe: TypedExpr,
        query: &ResolvedQuery,
        span: Span,
    ) -> Result<(TypedExpr, TypedExpr), AnalyzeError> {
        let visible: Vec<_> = query
            .output_columns
            .iter()
            .filter(|f| !f.is_internal)
            .collect();
        let mut reference = match visible.as_slice() {
            [] => {
                return Err(AnalyzeError::type_mismatch(
                    "Subquery must return at least one field",
                    span,
                ));
            }
            [one] if !matches!(probe.value_type.data_type(), DataType::Struct(_)) => {
                one.column_ref()
            }
            fields => {
                if !matches!(
                    probe.value_type.data_type(),
                    DataType::Null | DataType::Struct(_)
                ) {
                    return Err(AnalyzeError::type_mismatch(
                        "Value and subquery have different numbers of fields",
                        span,
                    ));
                }
                let names: Vec<_> = fields.iter().map(|f| f.field_name.as_deref()).collect();
                self.bind_syntax_scalar(
                    "row",
                    NodeShape::SubqueryRow(&names),
                    fields.iter().map(|f| f.column_ref()).collect(),
                    span,
                )?
            }
        };
        let common =
            self.require_common_trino_type(&probe.value_type, &reference.value_type, span)?;
        let convert = |expr: TypedExpr| {
            if common.logical_type() == ValueLogicalType::Json
                && *expr.value_type.data_type() == DataType::Null
            {
                self.cast_to_value_type(expr, common.clone(), span)
            } else {
                self.coerce_common_value(expr, &common, span)
            }
        };
        probe = convert(probe)?;
        reference = convert(reference)?;
        while matches!(probe.value_type.data_type(), DataType::Struct(fields) if fields.len() == 1)
        {
            self.check_control()?;
            probe = self.bind_row_field(probe, 0, span)?;
            reference = self.bind_row_field(reference, 0, span)?;
        }
        Ok((probe, reference))
    }

    fn bind_set_comparison(
        &self,
        probe: TypedExpr,
        inner: &ResolvedQuery,
        operator: Op,
        all: bool,
        correlated: bool,
        span: Span,
    ) -> Result<SetComparison, AnalyzeError> {
        let visible: Vec<_> = inner
            .output_columns
            .iter()
            .filter(|field| !field.is_internal)
            .collect();
        let has_json = |ty: &FunctionValueType| ty.value_type().contains_json_leaf();
        let json_operand = |ty: &FunctionValueType| {
            ty.logical_type() == ValueLogicalType::Json || *ty.data_type() == DataType::Null
        };
        let has_json_input =
            has_json(&probe.value_type) || visible.iter().any(|field| has_json(&field.value_type));
        let scalar_json = json_operand(&probe.value_type)
            && matches!(visible.as_slice(), [field] if json_operand(&field.value_type));
        if has_json_input && (correlated || operator != Op::Equal || all || !scalar_json) {
            // A ROW still has to agree with the degree and types of the
            // subquery before the nested JSON restriction can apply.
            if matches!(probe.value_type.data_type(), DataType::Struct(_)) {
                self.comparison_values(probe, inner, span)?;
            }
            return Err(AnalyzeError::unsupported_query_shape(
                "JSON IN requires uncorrelated scalar JSON operands",
                span,
            ));
        }
        let (probe, reference) = self.comparison_values(probe, inner, span)?;
        let probe_column = self.hidden_field("__probe", probe.value_type.clone());
        let reference_column = self.hidden_field("__member", reference.value_type.clone());
        let left = probe_column.column_ref();
        let right = reference_column.column_ref();
        let reduction = if operator == Op::Equal && !all {
            let canonical = if left.value_type.logical_type() == ValueLogicalType::Json {
                let key = |value: &TypedExpr| {
                    let argument = novarocks_functions::FunctionArgument::Value {
                        value_type: value.value_type.clone(),
                        constant: None,
                    };
                    let binding = self
                        .function_catalog
                        .resolve_json_canonical_key_binding(&argument, self.control)
                        .map_err(AnalyzeError::function_binding)?;
                    self.binding_finalizer()
                        .finish(binding, "JSON IN key", span)
                };
                Some(Box::new([key(&left)?, key(&right)?]))
            } else {
                None
            };
            let operand = |value: TypedExpr, i: usize| {
                if let Some(keys) = &canonical {
                    let binding = &keys[i];
                    let novarocks_functions::FunctionResultType::Scalar(ty) =
                        &binding.selected.result_type
                    else {
                        unreachable!("JSON key is scalar")
                    };
                    self.hidden_field("__canonical", ty.clone()).column_ref()
                } else {
                    value
                }
            };
            let pair = vec![operand(left, 0), operand(right, 1)];
            let bind = |op| {
                self.type_scalar_call(NodeShape::Operator(op), pair.clone(), span)
                    .map(|c| c.binding)
            };
            Reduction::Membership {
                equality: bind(OperatorFunction::Equal)?,
                identical: bind(OperatorFunction::Identical)?,
                count: correlated
                    .then(|| self.subquery_count(span).map(Box::new))
                    .transpose()?,
                canonical,
            }
        } else {
            self.bind_bounds(left, right, operator, all, span)?
        };
        Ok(SetComparison {
            shared: None,
            probe,
            reference,
            probe_column,
            reference_column,
            reduction,
        })
    }

    /// A quantified comparison observes one aggregate over the completed
    /// relation. Null count and extrema must see exactly the same rows.
    fn bind_bounds(
        &self,
        left: TypedExpr,
        right: TypedExpr,
        op: Op,
        all: bool,
        span: Span,
    ) -> Result<Reduction, AnalyzeError> {
        if !novarocks_scalar_types::is_orderable_observed(right.value_type.value_type(), |_| {
            self.check_control()
        })? {
            return Err(if op == Op::Equal {
                AnalyzeError::unsupported_query_shape(
                    "Quantified comparison requires an orderable bound",
                    span,
                )
            } else {
                AnalyzeError::type_mismatch("Comparison operands are not orderable", span)
            });
        }
        let mut aggregates = Vec::new();
        let mut aggregate = |name: &str, arg: TypedExpr| -> Result<TypedExpr, AnalyzeError> {
            let resolved = self.subquery_aggregate(name, &arg, span)?;
            let value_type = crate::functions::aggregate_result_type(&resolved).clone();
            let field = self.hidden_field(name, value_type.clone());
            aggregates.push(AnalyzedProjectItem {
                expr: TypedExpr {
                    kind: ExprKind::AggregateCall {
                        occurrence: AggregateOccurrence::new(),
                        filter: None,
                        name: name.to_owned(),
                        args: vec![arg].into(),
                        distinct: false,
                        order_by: Default::default(),
                        resolved,
                    },
                    value_type,
                },
                output_column_id: field.column_id,
                output_name: name.to_owned(),
            });
            Ok(field.column_ref())
        };
        let number = |n| TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(n)),
            value_type: FunctionValueType::new(DataType::Int64, false),
        };
        let total = aggregate("count", number(1))?;
        let known = aggregate("count", right.clone())?;
        let maximum = all == matches!(op, Op::GreaterThan | Op::GreaterThanOrEqual);
        let bound = aggregate(
            if maximum || op == Op::Equal {
                "max"
            } else {
                "min"
            },
            right.clone(),
        )?;
        let mut comparison =
            self.analyze_binary_operator(syntax_comparison(op), left, bound.clone(), span)?;
        if op == Op::Equal {
            let lower = aggregate("min", right)?;
            let same = self.analyze_binary_operator(OperatorFunction::Equal, lower, bound, span)?;
            comparison = connective(BooleanOp::And, same, comparison);
        }
        let empty =
            self.analyze_binary_operator(OperatorFunction::Equal, total.clone(), number(0), span)?;
        let missing =
            self.analyze_binary_operator(OperatorFunction::NotEqual, total, known, span)?;
        let identity = TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Bool(all)),
            value_type: FunctionValueType::new(DataType::Boolean, false),
        };
        let unknown = TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Null),
            value_type: FunctionValueType::new(DataType::Boolean, true),
        };
        let nulls = conditional(missing, unknown, identity.clone());
        let combine = connective(
            if all { BooleanOp::And } else { BooleanOp::Or },
            comparison,
            nulls,
        );
        Ok(Reduction::Bounds {
            aggregates,
            result: conditional(empty, identity, combine),
        })
    }
}

fn conditional(condition: TypedExpr, value: TypedExpr, otherwise: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: vec![(condition, value)].into(),
            else_expr: Some(ast::AstBox::new(otherwise)),
        },
        value_type: FunctionValueType::new(DataType::Boolean, true),
    }
}

pub(super) fn connective(op: BooleanOp, left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: FunctionValueType::new(
            DataType::Boolean,
            left.value_type.nullable() || right.value_type.nullable(),
        ),
        kind: ExprKind::BooleanConnective {
            left: ast::AstBox::new(left),
            op,
            right: ast::AstBox::new(right),
        },
    }
}

impl AnalyzerContext<'_> {
    /// Probes are registered before their consumers. Bind those edges first,
    /// then keep exactly the transitive inputs of the surviving roots.
    pub(super) fn bind_occurrences<'a>(
        &self,
        first: usize,
        roots: impl IntoIterator<Item = &'a mut TypedExpr>,
    ) -> Result<Vec<BoundSubquery>, AnalyzeError> {
        let mut infos = self.collected_subqueries.borrow_mut().split_off(first);
        let fields: std::collections::HashMap<_, _> = infos
            .iter()
            .map(|i| (i.id, i.bound.output_column.clone()))
            .collect();
        let mut needed = std::collections::HashSet::new();
        let mut failure = None;
        let mut bind = |root: &mut TypedExpr, needed: &mut std::collections::HashSet<usize>| {
            rewrite_expression(root, &mut |expr| {
                if let ExprKind::FunctionCall { binding, args, .. } = &mut expr.kind {
                    use crate::analysis::scalar_effects::{as_analyze_error, call_demands_values};
                    match self.scalar_effects().scalar_call(binding) {
                        Ok(Some(call)) if !call_demands_values(call.argument_control) => {
                            for arg in args.iter_mut() {
                                rewrite_expression(arg, &mut |child| {
                                    if matches!(child.kind, ExprKind::SubqueryPlaceholder { .. }) {
                                        child.kind = ExprKind::StaticMark;
                                    }
                                    true
                                });
                            }
                            return false;
                        }
                        Err(error) => {
                            failure = Some(as_analyze_error(error));
                            return false;
                        }
                        _ => {}
                    }
                }
                if let ExprKind::SubqueryPlaceholder { id, .. } = &expr.kind
                    && let Some(field) = fields.get(id)
                {
                    needed.insert(*id);
                    *expr = field.column_ref();
                    return false;
                }
                true
            });
        };
        for root in roots {
            self.check_control()?;
            bind(root, &mut needed);
        }
        for info in infos.iter_mut().rev() {
            if needed.contains(&info.id)
                && let Some(probe) = info.bound.probe_mut()
            {
                bind(probe, &mut needed);
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(infos
            .into_iter()
            .filter(|i| needed.contains(&i.id))
            .map(|i| *i.bound)
            .collect())
    }

    pub(super) fn bind_unnest_argument(
        &self,
        syntax: &ast::Expr,
        scope: &AnalyzerScope,
        inputs: &mut Vec<BoundSubquery>,
    ) -> Result<TypedExpr, AnalyzeError> {
        let first = self.collected_subqueries.borrow().len();
        let mut expr = self.analyze_expr(syntax, scope)?;
        inputs.extend(self.bind_occurrences(first, std::iter::once(&mut expr))?);
        Ok(expr)
    }

    pub(super) fn rewrite_subqueries(
        &self,
        select: &mut ResolvedSelect,
        scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        self.reuse_group_keys(select)?;
        self.reuse_filter_membership(select)?;
        let roots = select
            .filter
            .iter_mut()
            .chain(select.group_by.iter_mut())
            .chain(select.having.iter_mut())
            .chain(select.projection.iter_mut().map(|p| &mut p.expr));
        let occurrences = self.bind_occurrences(0, roots)?;
        for request in occurrences.iter().filter(|o| is_json_member(o)) {
            let reads = |expr: &TypedExpr| matches!(expr.kind,ExprKind::ColumnRef {column_id,..} if column_id==request.output_column.column_id);
            let projected = select.projection.iter().any(|p| {
                !walk_expression(&p.expr, &mut |node| match node.kind {
                    ExprKind::AggregateCall { .. } | ExprKind::WindowCall { .. } => {
                        Visit::SkipChildren
                    }
                    _ if reads(node) => Visit::Stop,
                    _ => Visit::Continue,
                })
            });
            let predicate = select.filter.iter().chain(&select.having).any(|expr| {
                !walk_expression(expr, &mut |node| match &node.kind {
                    _ if reads(node) => Visit::Stop,
                    ExprKind::BooleanConnective {
                        op: BooleanOp::Or, ..
                    } if any_expression(node, &reads) => Visit::Stop,
                    ExprKind::Nested(_) | ExprKind::BooleanConnective { .. } => Visit::Continue,
                    _ if crate::common::negation::typed_boolean_operand(node).is_some() => {
                        Visit::Continue
                    }
                    _ => Visit::SkipChildren,
                }) || any_expression(expr, &|node| {
                    matches!(
                        node.kind,
                        ExprKind::BooleanConnective {
                            op: BooleanOp::Or,
                            ..
                        }
                    ) && any_expression(node, &reads)
                })
            });
            if !projected && !predicate {
                return Err(AnalyzeError::unsupported_query_shape(
                    "JSON IN requires SELECT or a supported WHERE/HAVING predicate",
                    request.origin,
                ));
            }
        }
        if select.has_aggregation || !select.group_by.is_empty() {
            self.check_grouped_subqueries(select, scope, &occurrences)?;
        }
        select.subqueries.extend(occurrences);
        Ok(())
    }

    // A repeated grouping expression reads the already computed key. Do
    // not coalesce independent SELECT occurrences or volatile expressions.
    fn reuse_group_keys(&self, select: &mut ResolvedSelect) -> Result<(), AnalyzeError> {
        if select.group_by.is_empty() {
            return Ok(());
        }
        let infos = self.collected_subqueries.borrow();
        let mut syntax = super::order_by::SubqueryKeys::default();
        let mut keys = Vec::new();
        for info in infos.iter() {
            let mut kind = None;
            for key in &select.group_by {
                walk_expression(key, &mut |node| {
                    if let ExprKind::SubqueryPlaceholder { id, kind: k, .. } = node.kind
                        && id == info.id
                    {
                        kind = Some(k);
                        return Visit::Stop;
                    }
                    Visit::Continue
                });
            }
            let Some(kind) = kind else { continue };
            let mut deterministic = |expr: &TypedExpr| {
                self.scalar_effects()
                    .typed(expr)
                    .map(|effects| effects.is_deterministic())
                    .map_err(crate::analysis::scalar_effects::as_analyze_error)
            };
            if crate::analysis::walk::try_for_each_query_expression(
                &info.bound.inner,
                &mut deterministic,
            )? && info
                .bound
                .probe()
                .map(deterministic)
                .transpose()?
                .unwrap_or(true)
            {
                keys.push((syntax.intern(info), kind, info));
            }
        }
        if keys.is_empty() {
            return Ok(());
        }
        for root in select
            .projection
            .iter_mut()
            .map(|p| &mut p.expr)
            .chain(select.having.iter_mut())
        {
            self.check_control()?;
            rewrite_expression(root, &mut |node| {
                if let ExprKind::SubqueryPlaceholder { id, kind, .. } = &mut node.kind
                    && let Some(info) = infos.iter().find(|i| i.id == *id)
                    && let Some((_, _, key)) = keys.iter().find(|(s, k, other)| {
                        *s == syntax.intern(info)
                            && k == kind
                            && other.bound.outer_columns == info.bound.outer_columns
                    })
                {
                    *id = key.id;
                }
                !matches!(node.kind, ExprKind::AggregateCall { .. })
            });
        }
        Ok(())
    }

    /// Two aggregates using the same deterministic membership mask observe
    /// one boolean on the same input row. Keep unrelated masks separate.
    fn reuse_filter_membership(&self, select: &mut ResolvedSelect) -> Result<(), AnalyzeError> {
        if !select.has_aggregation || self.collected_subqueries.borrow().len() < 2 {
            return Ok(());
        }
        let mut masks = std::collections::HashSet::new();
        for root in select
            .projection
            .iter()
            .map(|item| &item.expr)
            .chain(&select.having)
        {
            walk_expression(root, &mut |node| {
                if let ExprKind::AggregateCall {
                    filter: Some(filter),
                    ..
                } = &node.kind
                    && let ExprKind::SubqueryPlaceholder {
                        id,
                        kind: SubqueryKind::InSubquery { .. },
                        ..
                    } = filter.kind
                {
                    masks.insert(id);
                }
                Visit::Continue
            });
        }
        if masks.len() < 2 {
            return Ok(());
        }

        let infos = self.collected_subqueries.borrow();
        let mut syntax = super::order_by::SubqueryKeys::default();
        let mut representatives = std::collections::HashMap::new();
        let mut shared = std::collections::HashMap::new();
        for info in infos.iter().filter(|info| masks.contains(&info.id)) {
            let Some(probe) = info.bound.probe() else {
                continue;
            };
            let mut deterministic = |expr: &TypedExpr| {
                self.scalar_effects()
                    .typed(expr)
                    .map(|effects| effects.is_deterministic())
                    .map_err(crate::analysis::scalar_effects::as_analyze_error)
            };
            if !deterministic(probe)?
                || !walk::try_for_each_query_expression(&info.bound.inner, &mut deterministic)?
            {
                continue;
            }
            let key = (syntax.intern(info), &info.bound.outer_columns);
            let first = representatives.entry(key).or_insert(info);
            if first.id != info.id
                && expr_identity::typed_expr_semantically_eq(
                    probe,
                    first.bound.probe().expect("membership probe"),
                    self.control,
                )
                .map_err(crate::analysis::scalar_effects::as_analyze_error)?
            {
                shared.insert(info.id, first.id);
            }
        }
        if !shared.is_empty() {
            for root in select
                .projection
                .iter_mut()
                .map(|item| &mut item.expr)
                .chain(&mut select.having)
            {
                rewrite_expression(root, &mut |node| {
                    if let ExprKind::SubqueryPlaceholder { id, .. } = &mut node.kind
                        && let Some(first) = shared.get(id)
                    {
                        *id = *first;
                    }
                    true
                });
            }
        }
        Ok(())
    }

    fn check_grouped_subqueries(
        &self,
        select: &ResolvedSelect,
        scope: &AnalyzerScope,
        inputs: &[BoundSubquery],
    ) -> Result<(), AnalyzeError> {
        use crate::analysis::walk::{Visit, try_walk_expression};
        let mut needed = std::collections::HashSet::new();
        let collect = |root: &TypedExpr, needed: &mut std::collections::HashSet<_>| {
            try_walk_expression(root, &mut |expr| {
                if matches!(expr.kind, ExprKind::AggregateCall { .. }) {
                    return Ok(Visit::SkipChildren);
                }
                for key in &select.group_by {
                    if crate::analysis::expr_identity::typed_expr_semantically_eq(
                        expr,
                        key,
                        self.control,
                    )
                    .map_err(crate::analysis::scalar_effects::as_analyze_error)?
                    {
                        return Ok(Visit::SkipChildren);
                    }
                }
                if let ExprKind::ColumnRef { column_id, .. } = &expr.kind {
                    needed.insert(*column_id);
                }
                Ok::<_, AnalyzeError>(Visit::Continue)
            })
        };
        for root in select
            .having
            .iter()
            .chain(select.projection.iter().map(|p| &p.expr))
        {
            collect(root, &mut needed)?;
        }
        let mut keys = select.group_by.clone();
        keys.extend(inputs.iter().map(|i| i.output_column.column_ref()));
        keys.extend(select.projection.iter().map(|item| TypedExpr {
            kind: ExprKind::ColumnRef { column_id:item.output_column_id, qualifier:None, column:item.output_name.clone() },
            value_type: item.expr.value_type.clone(),
        }).filter(|expr| matches!(expr.kind,ExprKind::ColumnRef {column_id,..} if !scope.contains_column_id(column_id))));
        for input in inputs.iter().rev() {
            if !needed.contains(&input.output_column.column_id) {
                continue;
            }
            if let Some(probe) = input.probe() {
                collect(probe, &mut needed)?;
                self.check_grouped_window_inputs(probe, &keys, input.origin, true)?;
            }
            for id in &input.outer_columns {
                if scope.contains_column_id(*id) && !self.is_enclosing_column(*id)
                    && !keys.iter().any(|key| matches!(key.kind, ExprKind::ColumnRef { column_id, .. } if column_id == *id)) {
                    return Err(AnalyzeError::at(crate::analyze_error::AnalyzeErrorKind::ExpressionNotAggregate,
                        "Subquery uses an ungrouped outer column",input.origin));
                }
            }
        }
        Ok(())
    }
}

pub(super) fn is_json_member(request: &BoundSubquery) -> bool {
    matches!(&request.operation,SubqueryOperation::Compare(c) if matches!(c.reduction,Reduction::Membership{canonical:Some(_),..}))
}
