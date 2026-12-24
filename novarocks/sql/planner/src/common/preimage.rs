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

//! Invert a selected scalar call chain before either rendering a SQL
//! expression or constructing a connector constraint. A direct column
//! remains the responsibility of the ordinary domain translator.

// Design: ADR-0379 (docs/adr/ADR-0379-bind-function-preimages-and-decide-scan-residuals-in-fe.md)
#[cfg(test)]
mod tests;
mod view;

use std::ops::Bound::{Excluded, Included, Unbounded};

use arrow::datatypes::DataType;
use novarocks_functions::FunctionResultType;
use novarocks_functions::preimage::{BoundPreimage, Constant, Exactness, Range, Ranges, Value};
use novarocks_scalar_types::{
    ComparisonOperator, CompileCheckpoints, CompilePhase, FunctionArgumentType,
    FunctionInstanceState, FunctionKind, FunctionValueType, FunctionVolatility, OperatorFunction,
    ValueLogicalType,
};

use crate::analysis::{TypedExpr, scalar_effects::ScalarEffectQuery};
use crate::common::binary_operator::{matches_comparison, permits_equality_substitution};
use crate::compiler::{SqlCompileError, SqlFunctionCatalog};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use view::{Literal, Node, Typed, View, constant};

type Result<T> = std::result::Result<T, SqlCompileError>;

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Predicate {
    Null {
        negated: bool,
    },
    Values(Ranges),
    /// Project each IN candidate independently. Normalizing adjacent points
    /// before this check would lose the distinction between a point list and
    /// a list requiring expansion to a range disjunction.
    Points(Vec<Value>),
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Analysis<C> {
    pub(crate) leaf: C,
    pub(crate) predicate: Predicate,
    pub(crate) exact: bool,
    pub(crate) total: bool,
}

/// Resolve every local reference in the environment of its initializer.
/// The caller establishes the relation and column identity before projection.
pub(crate) fn typed<'a, E: Copy, C>(
    predicate: &'a TypedExpr,
    env: E,
    resolve: impl Fn(&'a TypedExpr, E) -> Option<(&'a TypedExpr, E)>,
    column: impl Fn(&'a TypedExpr) -> Option<C>,
    functions: &dyn SqlFunctionCatalog,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Analysis<C>>> {
    analyze(Typed, predicate, env, resolve, column, functions, work)
}

/// LocalValue is itself the operand here. Looking through it could duplicate
/// or erase its initializer. The rule retains the original Let and decides
/// whether the chain is total enough for this occurrence's TRY scope.
pub(crate) fn scalar(
    arena: &ScalarArena,
    predicate: ScalarId,
    functions: &dyn SqlFunctionCatalog,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Analysis<ScalarId>>> {
    let ScalarNode::FunctionCall { binding, .. } = ScalarArena::node(arena, predicate) else {
        return Ok(None);
    };
    let list =
        OperatorFunction::from_function_id(&binding.function_id) == Some(OperatorFunction::InList);
    let analysis = analyze(
        arena,
        predicate,
        (),
        |mut id, ()| {
            while let ScalarNode::Nested(inner) = ScalarArena::node(arena, id) {
                id = *inner;
            }
            Some((id, ()))
        },
        |leaf| match arena.node(leaf) {
            ScalarNode::Cast { .. }
            | ScalarNode::FunctionCall { .. }
            | ScalarNode::Constant(_)
            | ScalarNode::Literal(_) => None,
            _ => arena.effects(leaf).can_share().then_some(leaf),
        },
        functions,
        work,
    )?;
    Ok(analysis.filter(|result| {
        result.exact && (!list || matches!(result.predicate, Predicate::Points(_)))
    }))
}

enum Request<'a, Id, Arg> {
    Null(bool),
    Compare(ComparisonOperator, Id),
    In(&'a [Arg], &'a FunctionValueType),
}

type Root<'a, V> = (
    <V as View<'a>>::Id,
    Request<'a, <V as View<'a>>::Id, <V as View<'a>>::Arg>,
);

fn request<'a, V: View<'a>, E: Copy>(
    view: V,
    predicate: V::Id,
    env: E,
    resolve: &impl Fn(V::Id, E) -> Option<(V::Id, E)>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Root<'a, V>>> {
    let result = view.ty(predicate);
    let (probe, request) = match view.inspect(predicate) {
        Node::IsNull(id, negated) => (id, Request::Null(negated)),
        Node::Call(binding, args) => {
            let Some(op) = OperatorFunction::from_function_id(&binding.function_id) else {
                return Ok(None);
            };
            if let Some(comparison) = op.comparison() {
                let [left, right] = args else { return Ok(None) };
                let (left, right) = (view.arg(left), view.arg(right));
                let (a, b) = (view.ty(left), view.ty(right));
                if !matches_comparison(binding, op, [a, b], result)
                    || !permits_equality_substitution(a)
                    || !a.same_physical_binding_ignoring_root_nullability_observed(b, || {
                        work.step()
                    })?
                {
                    return Ok(None);
                }
                let call = |id| {
                    resolve(id, env)
                        .is_some_and(|(id, _)| matches!(view.inspect(id), Node::Call(..)))
                };
                if call(left) {
                    (left, Request::Compare(comparison, right))
                } else if call(right) {
                    (right, Request::Compare(reverse(comparison), left))
                } else {
                    return Ok(None);
                }
            } else if op == OperatorFunction::InList {
                let [probe, candidates @ ..] = args else {
                    return Ok(None);
                };
                let probe = view.arg(probe);
                let [
                    FunctionArgumentType::Value(probe_type),
                    FunctionArgumentType::CandidateGroup { element_type },
                ] = binding.selected.argument_types.as_slice()
                else {
                    return Ok(None);
                };
                if candidates.is_empty()
                    || binding.kind != FunctionKind::Scalar
                    || binding.logical_argument_count != 2
                    || binding.selected.aggregate.is_some()
                    || !matches!(&binding.selected.result_type, FunctionResultType::Scalar(selected) if selected == result)
                    || result.logical_type() != ValueLogicalType::Physical
                    || result.data_type() != &DataType::Boolean
                    || result.nullable() != (probe_type.nullable() || element_type.nullable())
                    || probe_type != view.ty(probe)
                    || !permits_equality_substitution(probe_type)
                    || !probe_type.same_physical_binding_ignoring_root_nullability_observed(
                        element_type,
                        || work.step(),
                    )?
                {
                    return Ok(None);
                }
                (probe, Request::In(candidates, element_type))
            } else {
                return Ok(None);
            }
        }
        _ => return Ok(None),
    };

    Ok(Some((probe, request)))
}

/// Verify all calls before computing the first interval. Even a known empty
/// outer range cannot justify skipping an unsupported conversion or unit.
fn analyze<'a, V: View<'a>, E: Copy, C>(
    view: V,
    predicate: V::Id,
    env: E,
    resolve: impl Fn(V::Id, E) -> Option<(V::Id, E)>,
    leaf: impl Fn(V::Id) -> Option<C>,
    functions: &dyn SqlFunctionCatalog,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Analysis<C>>> {
    let Some((probe, request)) = request(view, predicate, env, &resolve, work)? else {
        return Ok(None);
    };
    let mut chain = Vec::new();
    let mut source = probe;
    let mut scope = env;
    loop {
        work.step()?;
        let Some(resolved) = resolve(source, scope) else {
            return Ok(None);
        };
        (source, scope) = resolved;
        let Node::Call(binding, args) = view.inspect(source) else {
            break;
        };
        if binding.kind != FunctionKind::Scalar || binding.json_path().is_some() {
            return Ok(None);
        }
        let mut constants = Vec::new();
        let mut input = None;
        for (i, arg) in args.iter().enumerate() {
            let arg = view.arg(arg);
            work.step()?;
            if matches!(
                view.ty(arg).data_type(),
                DataType::Utf8 | DataType::Utf8View
            ) && let Some(Literal::Text(text)) = constant(view, arg, scope, &resolve, work)?
            {
                constants.push(Constant::Varchar(text));
            } else if input.replace((i, arg)).is_some() {
                return Ok(None);
            }
        }
        let Some((index, arg)) = input else {
            return Ok(None);
        };
        work.flush()?;
        let query = ScalarEffectQuery {
            functions: Some(functions),
            control: work.control(),
        };
        let Some(declaration) = query.selected_declaration(binding)? else {
            return Ok(None);
        };
        let effects = declaration.effects();
        if effects.value_stability != FunctionVolatility::Immutable
            || effects.instance_state != FunctionInstanceState::None
            || !effects.observable_effects.is_empty()
            || !effects.environment_dependencies.is_empty()
        {
            return Ok(None);
        }
        let selected = &binding.selected;
        let Some(bound) = declaration.bind_preimage(selected, index, &constants, work)? else {
            return Ok(None);
        };
        let inputs_match = args.iter().zip(selected.argument_types.iter()).all(|(actual, expected)| {
            matches!(expected, FunctionArgumentType::Value(ty) if ty == view.ty(view.arg(actual)))
        });
        if binding.logical_argument_count != args.len()
            || !inputs_match
            || !matches!(&selected.result_type, FunctionResultType::Scalar(ty) if ty == view.ty(source))
        {
            return Err(SqlCompileError::Compilation(
                "preimage call differs from the selected signature".into(),
            ));
        }
        chain.push(bound);
        source = arg;
    }
    if chain.is_empty() {
        return Ok(None);
    }
    let Some(leaf) = leaf(source) else {
        return Ok(None);
    };
    let total = chain.iter().all(BoundPreimage::total);
    let mut exact = true;
    let mut project =
        |ranges: Vec<Range>, work: &mut CompileCheckpoints<'_>| -> Result<Option<Ranges>> {
            let mut ranges = Ranges::new(view.ty(probe).clone(), ranges, work)?;
            for bound in &chain {
                if ranges.is_empty() {
                    return Ok(Some(Ranges::new(
                        view.ty(source).clone(),
                        Vec::new(),
                        work,
                    )?));
                }
                let Some(projection) = bound.project(&ranges, work)? else {
                    return Ok(None);
                };
                exact &= projection.exactness == Exactness::Exact;
                ranges = projection.ranges;
            }
            Ok(Some(ranges))
        };
    let predicate = match request {
        Request::Null(negated) => Predicate::Null { negated },
        Request::Compare(op, id) => {
            let Some(Literal::Ordered(value)) = constant(view, id, env, &resolve, work)? else {
                return Ok(None);
            };
            let Some(ranges) = project(comparison_ranges(op, value), work)? else {
                return Ok(None);
            };
            Predicate::Values(ranges)
        }
        Request::In(candidates, element_type) => {
            let mut nullable = false;
            let mut points = Vec::new();
            let mut ranges = Vec::new();
            for candidate in candidates {
                let id = view.arg(candidate);
                let ty = view.ty(id);
                nullable |= ty.nullable();
                if !ty.same_physical_binding_ignoring_root_nullability_observed(
                    element_type,
                    || work.step(),
                )? {
                    return Ok(None);
                }
                let Some(Literal::Ordered(value)) = constant(view, id, env, &resolve, work)? else {
                    return Ok(None);
                };
                let Some(projected) = project(vec![Range::point(value)], work)? else {
                    return Ok(None);
                };
                if let [point] = projected.ranges()
                    && let Some(value) = point.single_value()
                {
                    points.push(value);
                } else {
                    ranges.extend_from_slice(projected.ranges());
                }
            }
            if nullable != element_type.nullable() {
                return Ok(None);
            }
            if ranges.is_empty() {
                Predicate::Points(points)
            } else {
                ranges.extend(points.into_iter().map(Range::point));
                Predicate::Values(Ranges::new(view.ty(source).clone(), ranges, work)?)
            }
        }
    };
    Ok(Some(Analysis {
        leaf,
        predicate,
        exact,
        total,
    }))
}

fn reverse(op: ComparisonOperator) -> ComparisonOperator {
    use ComparisonOperator::*;
    match op {
        Eq | Ne => op,
        Lt => Gt,
        Le => Ge,
        Gt => Lt,
        Ge => Le,
    }
}

fn comparison_ranges(op: ComparisonOperator, value: Value) -> Vec<Range> {
    use ComparisonOperator::*;
    let interval = |low, high| Range { low, high };
    let closed = Included(value);
    let open = Excluded(value);
    match op {
        Eq => vec![Range::point(value)],
        Ne => vec![interval(Unbounded, open), interval(open, Unbounded)],
        Lt => vec![interval(Unbounded, open)],
        Le => vec![interval(Unbounded, closed)],
        Gt => vec![interval(open, Unbounded)],
        Ge => vec![interval(closed, Unbounded)],
    }
}
