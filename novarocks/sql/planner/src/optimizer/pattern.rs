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

//! Shared optimizer structural-match vocabulary for memo and tree binders.
//!
//! `Pattern` matches on operator kind plus structural shape only; field
//! predicates stay in the caller's rule predicate or bound-apply code.
//! `Pattern::MultiLeaf` is variadic only when it is the whole root pattern or
//! the tail child of `Pattern::Op`. Non-tail `MultiLeaf` is outside the grammar
//! and binders reject it instead of treating it as a single leaf.

use crate::optimizer::operator::Operator;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub(crate) enum OpKind {
    Join,
    Limit,
    Sort,
    TopN,
    Project,
    Scan,
    Union,
    Filter,
    Aggregate,
    Window,
    Intersect,
    Except,
    Values,
    SystemTable,
    GenerateSeries,
    TableFunction,
    Repeat,
    CTEAnchor,
    CTEProduce,
    CTEConsume,
    AssertOneRow,
    Apply,
}

/// Structural match pattern. `Op` matches operator KIND only (not fields).
/// `Leaf` = opaque single child group/subtree (captured, not descended).
/// `MultiLeaf` = variable-arity trailing tail of opaque children.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Pattern {
    Op {
        kind: OpKind,
        children: Vec<Pattern>,
    },
    Leaf,
    MultiLeaf,
}

/// Logical operator -> its `OpKind`, or `None` for physical and marker
/// operators that are intentionally outside the pattern vocabulary.
pub(crate) fn op_kind(op: &Operator) -> Option<OpKind> {
    match op {
        Operator::LogicalFilter(_) => Some(OpKind::Filter),
        Operator::LogicalAggregate(_) => Some(OpKind::Aggregate),
        Operator::LogicalWindow(_) => Some(OpKind::Window),
        Operator::LogicalIntersect(_) => Some(OpKind::Intersect),
        Operator::LogicalExcept(_) => Some(OpKind::Except),
        Operator::LogicalValues(_) => Some(OpKind::Values),
        Operator::LogicalSystemTable(_) => Some(OpKind::SystemTable),
        Operator::LogicalGenerateSeries(_) => Some(OpKind::GenerateSeries),
        Operator::LogicalTableFunction(_) => Some(OpKind::TableFunction),
        Operator::LogicalRepeat(_) => Some(OpKind::Repeat),
        Operator::LogicalCTEAnchor(_) => Some(OpKind::CTEAnchor),
        Operator::LogicalCTEProduce(_) => Some(OpKind::CTEProduce),
        Operator::LogicalCTEConsume(_) => Some(OpKind::CTEConsume),
        Operator::LogicalAssertOneRow(_) => Some(OpKind::AssertOneRow),
        Operator::LogicalApply(_) => Some(OpKind::Apply),
        Operator::LogicalJoin(_) => Some(OpKind::Join),
        Operator::LogicalLimit(_) => Some(OpKind::Limit),
        Operator::LogicalSort(_) => Some(OpKind::Sort),
        Operator::LogicalTopN(_) => Some(OpKind::TopN),
        Operator::LogicalProject(_) => Some(OpKind::Project),
        Operator::LogicalScan(_) => Some(OpKind::Scan),
        Operator::LogicalUnion(_) => Some(OpKind::Union),
        _ => None,
    }
}

/// Cheap root gate used by explore/implement before constructing a Binder:
/// equivalent to today's `rule.matches(&op)` on the root variant.
///
/// Used by tests and retained as a utility for future callers.
#[allow(dead_code)]
pub(crate) fn pattern_root_matches(p: &Pattern, op: &Operator) -> bool {
    match p {
        Pattern::Leaf | Pattern::MultiLeaf => true,
        Pattern::Op { kind, .. } => op_kind(op) == Some(*kind),
    }
}

#[cfg(test)]
mod tests;
