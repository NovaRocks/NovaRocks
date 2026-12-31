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
use novarocks_sql_parser::ast::AstBox;

fn aggregate() -> LogicalAggregateNode {
    LogicalAggregateNode {
        group_by: vec![],
        aggregates: vec![],
        output_columns: vec![],
        already_pushed: false,
        empty_groups: vec![],
        determined_keys: vec![],
    }
}

fn add(
    aggs: &mut LogicalAggregateNode,
    field: OutputColumn,
    name: String,
    args: Vec<TypedExpr>,
    binding: crate::binding::SqlFunctionBinding,
) {
    aggs.aggregates.push(AggregateCall {
        name,
        distinct: false,
        result_type: field.value_type.clone(),
        source: AggregateArgumentSource::logical_update(args, vec![], binding),
        output_column_id: field.column_id,
    });
    aggs.output_columns.push(field);
}

pub(super) fn summarize(input: LogicalPlanNode, items: Vec<AnalyzedProjectItem>) -> ResultPlan {
    let mut aggs = aggregate();
    for item in items {
        let ExprKind::AggregateCall {
            name,
            args,
            resolved,
            ..
        } = item.expr.kind
        else {
            return Err("expected an aggregate for quantified comparison".into());
        };
        let field = OutputColumn {
            column_id: item.output_column_id,
            name: item.output_name,
            value_type: item.expr.value_type,
            is_internal: false,
        };
        add(&mut aggs, field, name, args.into_inner(), resolved);
    }
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(aggs),
        vec![input],
        None,
    ))
}

fn boolean(kind: ExprKind, nullable: bool) -> TypedExpr {
    TypedExpr {
        kind,
        value_type: FunctionValueType::new(DataType::Boolean, nullable),
    }
}

fn connective(op: BooleanOp, left: TypedExpr, right: TypedExpr) -> TypedExpr {
    let nullable = left.value_type.nullable() || right.value_type.nullable();
    boolean(
        ExprKind::BooleanConnective {
            op,
            left: AstBox::new(left),
            right: AstBox::new(right),
        },
        nullable,
    )
}

pub(super) fn and(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    connective(BooleanOp::And, left, right)
}

pub(super) fn top_level_null(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    let null = |expr| {
        boolean(
            ExprKind::IsNull {
                expr: AstBox::new(expr),
                negated: false,
            },
            false,
        )
    };
    connective(BooleanOp::Or, null(left), null(right))
}

/// Only a TRUE comparison is a hit. UNKNOWN inside a composite is not
/// evidence of a top-level null. A hit overrides earlier null candidates.
#[allow(clippy::too_many_arguments)]
pub(super) fn combine(
    d: &mut Decorrelator<'_>,
    mut input: LogicalPlanNode,
    identity: Option<OutputColumn>,
    outer: &[OutputColumn],
    output: &AnalyzedOutputField,
    count: MatchCount,
    mut hit: TypedExpr,
    mut unknown: Option<TypedExpr>,
) -> ResultPlan {
    if let Some(key) = identity {
        let mut aggs = aggregate();
        hit = any_match(d, &mut aggs, &count, hit);
        unknown = unknown.map(|expr| any_match(d, &mut aggs, &count, expr));
        input = d.regroup(input, key, outer, aggs)?;
    }
    let result = if let Some(unknown) = unknown {
        let literal = |b| boolean(ExprKind::Literal(LiteralValue::Bool(b)), false);
        boolean(
            ExprKind::Case {
                ieee_float_equality: false,
                operand: None,
                when_then: vec![
                    (hit, literal(true)),
                    (
                        unknown,
                        boolean(ExprKind::Literal(LiteralValue::Null), true),
                    ),
                ]
                .into(),
                else_expr: Some(AstBox::new(literal(false))),
            },
            true,
        )
    } else {
        hit
    };
    Ok(project(input, pass_through(outer), output, result))
}

fn any_match(
    d: &mut Decorrelator<'_>,
    aggs: &mut LogicalAggregateNode,
    count: &MatchCount,
    expr: TypedExpr,
) -> TypedExpr {
    let ty = crate::functions::aggregate_result_type(&count.count_if).clone();
    let name = "__matches".to_string();
    let column_id = d.factory().create(None, name.clone(), ty.clone());
    let field = OutputColumn {
        column_id,
        name,
        value_type: ty.clone(),
        is_internal: false,
    };
    let number = column_ref(&field);
    add(
        aggs,
        field,
        "count_if".into(),
        vec![expr],
        count.count_if.clone(),
    );
    let zero = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(0)),
        value_type: ty,
    };
    typed_call(count.positive.clone(), vec![number, zero])
}
