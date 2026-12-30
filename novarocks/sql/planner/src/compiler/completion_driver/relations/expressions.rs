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
use crate::common::{BooleanOp, LiteralValue as L};
use RelationScalar as S;
use RelationValue as V;

fn widens_varchar(from: &FunctionValueType, to: &FunctionValueType) -> bool {
    use novarocks_scalar_types::{CharacterKind, ValueKind as K};
    let width = |t: &FunctionValueType| match t.value_type().kind() {
        K::BoundedCharacter(c) if c.kind() == CharacterKind::Varchar => Some(c.length()),
        K::String => Some(u32::MAX),
        _ => None,
    };
    width(from).zip(width(to)).is_some_and(|(a, b)| a <= b)
}

fn decimal(value: String, scale: i8) -> V {
    let sign = if value.starts_with('-') { "-" } else { "" };
    let digits = value.trim_start_matches('-');
    if scale <= 0 {
        return V::Decimal(format!(
            "{value}{}",
            "0".repeat(scale.unsigned_abs() as usize)
        ));
    }
    let scale = scale as usize;
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (left, right) = padded.split_at(padded.len() - scale);
    V::Decimal(format!("{sign}{left}.{right}"))
}

pub(super) struct Scope<'a> {
    pub arena: &'a ScalarArena,
    pub inputs: &'a [&'a Candidate],
}

impl Scope<'_> {
    pub fn field(&self, output: &OutputColumn) -> Option<RelationExpression> {
        let mut field = self.column(output.column_id)?;
        // Outer joins can widen the nullable flag on the produced side.
        if !field.value_type.fits_value_type(&output.value_type) {
            return None;
        }
        field.value_type = output.value_type.clone();
        Some(field)
    }

    fn column(&self, id: crate::column_id::ColumnId) -> Option<RelationExpression> {
        for (side, input) in self.inputs.iter().enumerate() {
            if let Some((position, column)) = input
                .outputs
                .iter()
                .enumerate()
                .find(|(_, v)| v.column_id == id)
            {
                return Some(RelationExpression {
                    expression: S::Input { side, position },
                    value_type: column.value_type.clone(),
                });
            }
        }
        None
    }

    pub fn scalar(&self, id: ScalarId) -> Option<RelationExpression> {
        if scalar_expr::is_internal_assertion(self.arena, id) {
            return None;
        }
        let value_type = self.arena.value_type(id).clone();
        let expression = match self.arena.node(id) {
            ScalarNode::ColumnRef(column) => return self.column(*column),
            ScalarNode::Nested(child) => return self.scalar(*child),
            ScalarNode::Literal(v) => S::Literal(match &v.0 {
                L::Null => V::Null,
                L::Bool(v) => V::Boolean(*v),
                L::Int(v) if value_type.data_type() == &arrow::datatypes::DataType::Date32 => {
                    V::Date(i32::try_from(*v).ok()?)
                }
                L::Int(v) => V::Integer(i128::from(*v)),
                L::LargeInt(v) => V::Integer(*v),
                L::Float(v) => V::FloatBits(v.to_bits()),
                L::Decimal(v) => V::Decimal(v.clone()),
                L::String(v) => V::Text(v.clone()),
                L::Binary(v) => V::Binary(v.clone()),
            }),
            ScalarNode::Constant(v) => {
                use arrow::datatypes::DataType;
                S::Literal(
                    match value_type.data_type() {
                        DataType::Boolean => v.try_boolean().ok()?.map(V::Boolean),
                        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                            v.try_i64().ok()?.map(|v| V::Integer(i128::from(v)))
                        }
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                            v.try_utf8().ok()?.map(|v| V::Text(v.to_owned()))
                        }
                        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                            v.try_binary().ok()?.map(|v| V::Binary(v.to_vec()))
                        }
                        DataType::Date32 => v.try_date32().ok()?.map(V::Date),
                        DataType::Decimal128(_, s) => {
                            v.try_decimal128().ok()?.map(|n| decimal(n.to_string(), *s))
                        }
                        DataType::Decimal256(_, s) => {
                            v.try_decimal256().ok()?.map(|n| decimal(n.to_string(), *s))
                        }
                        DataType::Float64 => v.try_f64_bits().ok()?.map(V::FloatBits),
                        _ => return None,
                    }
                    .unwrap_or(V::Null),
                )
            }
            ScalarNode::Cast { child, .. }
                if widens_varchar(self.arena.value_type(*child), &value_type) =>
            {
                let source = self.scalar(*child)?;
                match source.expression {
                    S::Input { .. } | S::Literal(V::Text(_)) => source.expression,
                    _ => return None,
                }
            }
            ScalarNode::Cast { .. } => S::Literal(V::Integer(i128::from(
                scalar_expr::signed_integer_literal(self.arena, id)?,
            ))),
            ScalarNode::BooleanConnective { op, left, right } => {
                let l = Box::new(self.scalar(*left)?);
                let r = Box::new(self.scalar(*right)?);
                match op {
                    BooleanOp::Or => S::Or(l, r),
                    BooleanOp::And | BooleanOp::ExpandedConjunction => S::And(l, r),
                }
            }
            ScalarNode::IsNull { child, negated } => S::IsNull {
                value: Box::new(self.scalar(*child)?),
                negated: *negated,
            },
            ScalarNode::FunctionCall {
                name,
                args,
                binding,
                distinct: false,
                volatility: novarocks_functions::FunctionVolatility::Immutable,
                ..
            } => S::Call {
                name: name.clone(),
                overflow: binding.decimal_overflow_policy(),
                arguments: self.many(args)?,
            },
            _ => return None,
        };
        Some(RelationExpression {
            value_type,
            expression,
        })
    }
    pub fn many(&self, ids: &[ScalarId]) -> Option<Vec<RelationExpression>> {
        ids.iter().map(|id| self.scalar(*id)).collect()
    }

    pub fn aggregate(
        &self,
        keys: &[ScalarId],
        calls: &[ScalarAggregateSpec],
        layout: &AggregateOutputLayout,
        outputs: &[OutputColumn],
    ) -> Option<RelationOperation> {
        if calls
            .iter()
            .any(|c| !outputs.iter().any(|v| v.column_id == c.output_column_id))
            || !layout.empty_groups.is_empty()
            || calls.iter().any(|c| {
                c.distinct
                    || !c.source.order_by().is_empty()
                    || c.source.filter().is_some()
                    || c.source.filter_input().is_some()
            })
        {
            return None;
        }
        let keys = self.many(keys)?;
        let outputs = outputs
            .iter()
            .map(|out| {
                if let Some(i) = layout
                    .group_key_columns
                    .iter()
                    .position(|k| k.column_id == out.column_id)
                {
                    return Some(RelationAggregateOutput::Group(i));
                }
                let call = calls.iter().find(|c| c.output_column_id == out.column_id)?;
                Some(RelationAggregateOutput::Function {
                    name: call.name.clone(),
                    overflow: call.source.binding().decimal_overflow_policy(),
                    arguments: self.many(call.source.arguments())?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(RelationOperation::Aggregate { keys, outputs })
    }
    pub fn top(&self, items: &[SortKey], limit: u64) -> Option<RelationOperation> {
        let ordering = items
            .iter()
            .map(|item| {
                Some(RelationOrdering {
                    key: self.scalar(item.expr)?,
                    ascending: item.asc,
                    nulls_first: item.nulls_first,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(RelationOperation::TopN { limit, ordering })
    }
}

pub(super) fn limit(limit: Option<i64>, offset: Option<i64>, ties: bool) -> Option<u64> {
    if ties || offset.unwrap_or(0) != 0 {
        return None;
    }
    limit?.try_into().ok()
}
