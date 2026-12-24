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

//! Borrow the installed call, its arguments and its full declaration without
//! materializing an expression tree or expanding a local reference.

use super::*;
use crate::binding::SqlFunctionBinding;
use crate::common::LiteralValue;
use novarocks_functions::ConstantValue;

pub(super) enum Node<'a, Id, Arg> {
    Call(&'a SqlFunctionBinding, &'a [Arg]),
    IsNull(Id, bool),
    Literal(&'a LiteralValue),
    Constant(&'a ConstantValue),
    Cast(Id, &'a DataType),
    Other,
}

pub(super) trait View<'a>: Copy {
    type Id: Copy;
    type Arg: 'a;
    fn arg(self, raw: &'a Self::Arg) -> Self::Id;
    fn ty(self, id: Self::Id) -> &'a FunctionValueType;
    fn inspect(self, id: Self::Id) -> Node<'a, Self::Id, Self::Arg>;
}

#[derive(Clone, Copy)]
pub(super) struct Typed;

impl<'a> View<'a> for Typed {
    type Id = &'a TypedExpr;
    type Arg = TypedExpr;
    fn arg(self, raw: &'a TypedExpr) -> Self::Id {
        raw
    }
    fn ty(self, id: Self::Id) -> &'a FunctionValueType {
        &id.value_type
    }
    fn inspect(self, id: Self::Id) -> Node<'a, Self::Id, Self::Arg> {
        use crate::analysis::ExprKind;
        match &id.kind {
            ExprKind::FunctionCall {
                binding,
                args,
                distinct: false,
                ..
            } => Node::Call(binding, args),
            ExprKind::IsNull { expr, negated } => Node::IsNull(expr, *negated),
            ExprKind::Literal(value) => Node::Literal(value),
            ExprKind::Constant(value) => Node::Constant(value),
            ExprKind::Cast { expr, target, .. } => Node::Cast(expr, target),
            _ => Node::Other,
        }
    }
}

impl<'a> View<'a> for &'a ScalarArena {
    type Id = ScalarId;
    type Arg = ScalarId;
    fn arg(self, raw: &'a ScalarId) -> Self::Id {
        *raw
    }
    fn ty(self, id: ScalarId) -> &'a FunctionValueType {
        self.value_type(id)
    }
    fn inspect(self, id: ScalarId) -> Node<'a, ScalarId, ScalarId> {
        match ScalarArena::node(self, id) {
            ScalarNode::FunctionCall {
                binding,
                args,
                distinct: false,
                ..
            } => Node::Call(binding, args),
            ScalarNode::IsNull { child, negated } => Node::IsNull(*child, *negated),
            ScalarNode::Literal(value) => Node::Literal(&value.0),
            ScalarNode::Constant(value) => Node::Constant(value),
            ScalarNode::Cast { child, target, .. } => Node::Cast(*child, target),
            _ => Node::Other,
        }
    }
}

/// Preserve the existing endpoint policy for signed and VARCHAR widenings.
/// Other casts require a folded constant or their own bound preimage.
pub(super) fn constant<'a, V: View<'a>, E: Copy>(
    view: V,
    mut id: V::Id,
    mut env: E,
    resolve: &impl Fn(V::Id, E) -> Option<(V::Id, E)>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Literal<'a>>> {
    use crate::optimizer::scalar_expr::{
        lossless_signed_widening, nonnull_signed_literal_widening, signed_integer_fits,
    };
    use novarocks_scalar_types::{CharacterKind, ValueKind, trino_can_coerce_scalar};
    let varchar = |kind: &ValueKind| match kind {
        ValueKind::String => true,
        ValueKind::BoundedCharacter(character) => character.kind() == CharacterKind::Varchar,
        _ => false,
    };
    loop {
        work.step()?;
        let Some(resolved) = resolve(id, env) else {
            return Ok(None);
        };
        (id, env) = resolved;
        let ty = view.ty(id);
        let kind = ty.value_type().kind();
        let materialized = match view.inspect(id) {
            Node::Cast(child, target) => {
                let from = view.ty(child);
                let source = from.value_type().kind();
                if target != ty.data_type()
                    || !(lossless_signed_widening(from, ty)
                        || nonnull_signed_literal_widening(from, ty)
                        || (varchar(source)
                            && varchar(kind)
                            && trino_can_coerce_scalar(source, kind)))
                {
                    return Ok(None);
                }
                id = child;
                continue;
            }
            Node::Literal(LiteralValue::Int(n)) => {
                return Ok(match kind {
                    ValueKind::Scalar(DataType::Date32) => i32::try_from(*n)
                        .ok()
                        .map(Value::Date)
                        .map(Literal::Ordered),
                    ValueKind::Scalar(data_type) if signed_integer_fits(*n, data_type) => {
                        Some(Literal::Ordered(Value::BigInt(*n)))
                    }
                    _ => None,
                });
            }
            Node::Literal(LiteralValue::String(text)) if varchar(kind) => {
                return Ok(Some(Literal::Text(text)));
            }
            Node::Constant(value) if value.value_type() == ty => value,
            _ => return Ok(None),
        };
        return Ok(match kind {
            ValueKind::Scalar(DataType::Date32) => materialized
                .try_date32()?
                .map(Value::Date)
                .map(Literal::Ordered),
            ValueKind::Scalar(
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) => materialized
                .try_i64()?
                .map(Value::BigInt)
                .map(Literal::Ordered),
            ValueKind::Temporal(_) => {
                work.flush()?;
                materialized
                    .temporal_observed(CompilePhase::Validate, work.control())?
                    .map(Value::Temporal)
                    .map(Literal::Ordered)
            }
            _ if varchar(kind) => materialized.try_utf8()?.map(Literal::Text),
            _ => None,
        });
    }
}

pub(super) enum Literal<'a> {
    Text(&'a str),
    Ordered(Value),
}
