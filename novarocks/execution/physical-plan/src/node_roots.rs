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

//! The node owner supplies root purpose and input scope; units supply actual
//! expression occurrences. No fragment-wide expression identity is introduced.
use crate::{AggregateCall, NodeKind, PhysicalNode, RootOrdinal, RootScope};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, EvaluationDemand};

#[derive(Clone, Copy, Debug)]
pub(crate) struct NodeRootRequirement {
    pub root: RootOrdinal,
    pub demand: EvaluationDemand,
    pub scope: RootScope,
}
pub(crate) fn visit_node_roots(
    node: &PhysicalNode,
    work: &mut CompileCheckpoints<'_>,
    mut visit: impl FnMut(
        NodeRootRequirement,
        &mut CompileCheckpoints<'_>,
    ) -> Result<(), CompileControlError>,
) -> Result<(), CompileControlError> {
    use EvaluationDemand::{TruthOnly, Value};
    use RootScope::{AllPorts, Port};
    let mut add = |root, demand, scope, work: &mut CompileCheckpoints<'_>| {
        work.step()?;
        visit(
            NodeRootRequirement {
                root,
                demand,
                scope,
            },
            work,
        )
    };
    fn calls(
        calls: &[AggregateCall],
        add: &mut impl FnMut(
            RootOrdinal,
            EvaluationDemand,
            RootScope,
            &mut CompileCheckpoints<'_>,
        ) -> Result<(), CompileControlError>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), CompileControlError> {
        for call in calls {
            work.step()?;
            for (index, root) in call.arguments.iter().enumerate() {
                add(*root, Value, call.binding.argument_scope(index), work)?;
            }
            for key in &call.order_by {
                add(key.expr, Value, Port(0), work)?;
            }
            if let Some(root) = call.filter_root {
                add(root, TruthOnly, Port(0), work)?;
            }
        }
        Ok(())
    }
    match &node.kind {
        NodeKind::Scan { residuals, .. } => {
            for root in residuals {
                add(*root, TruthOnly, Port(0), work)?;
            }
        }
        NodeKind::Filter { predicates } => {
            for root in predicates {
                add(*root, TruthOnly, Port(0), work)?;
            }
        }
        NodeKind::Project { expressions } => {
            for (root, _) in expressions {
                add(*root, Value, Port(0), work)?;
            }
        }
        NodeKind::Aggregate {
            group_by,
            calls: items,
            ..
        } => {
            for (root, _) in group_by {
                add(*root, Value, Port(0), work)?;
            }
            calls(items, &mut add, work)?;
        }
        NodeKind::HashJoin { condition, .. } => {
            for key in condition
                .keys()
                .iter()
                .chain(condition.scope_keys().into_iter().flatten())
            {
                add(key.left, Value, Port(0), work)?;
                add(key.right, Value, Port(1), work)?;
            }
            if let Some(root) = condition.residual() {
                add(
                    *root,
                    if condition.is_null_aware() {
                        Value
                    } else {
                        TruthOnly
                    },
                    AllPorts,
                    work,
                )?;
            }
        }
        NodeKind::NestLoopJoin {
            kind, predicate, ..
        } => {
            if let Some(root) = predicate {
                add(
                    *root,
                    if matches!(
                        kind,
                        crate::JoinKind::NullAwareLeftAnti | crate::JoinKind::LeftMark
                    ) {
                        Value
                    } else {
                        TruthOnly
                    },
                    AllPorts,
                    work,
                )?;
            }
        }
        NodeKind::Sort { order_by, mode } => {
            for key in order_by {
                add(key.expr, Value, Port(0), work)?;
            }
            match mode {
                crate::SortMode::Global | crate::SortMode::Lanes => {}
                crate::SortMode::Analytic { partition_by, .. }
                | crate::SortMode::PartitionTopN { partition_by, .. } => {
                    for key in partition_by {
                        add(key.expr, Value, Port(0), work)?;
                    }
                }
            }
        }
        NodeKind::TopN {
            order_by,
            reduction,
            ..
        } => {
            for key in order_by {
                add(key.expr, Value, Port(0), work)?;
            }
            if let crate::TopNReduction::GroupedStates {
                group_by,
                calls: items,
                ..
            } = reduction
            {
                for (root, _) in group_by {
                    add(*root, Value, Port(0), work)?;
                }
                calls(items, &mut add, work)?;
            }
        }
        NodeKind::Window(spec) | NodeKind::RowNumber(crate::RowNumberSpec { window: spec, .. }) => {
            for key in spec.partition_by.iter().chain(spec.order_by.iter()) {
                add(key.expr, Value, Port(0), work)?;
            }
            for call in &spec.calls {
                work.step()?;
                for (index, root) in call.arguments.iter().enumerate() {
                    let scope = call
                        .aggregate_binding
                        .as_ref()
                        .map_or(Port(0), |binding| binding.argument_scope(index));
                    add(*root, Value, scope, work)?;
                }
                for key in &call.order_by {
                    add(key.expr, Value, Port(0), work)?;
                }
                if let Some(frame) = &call.frame {
                    for root in crate::window_frame_roots(frame) {
                        add(root, Value, Port(0), work)?;
                    }
                }
            }
        }
        NodeKind::RowPattern(spec) => {
            calls(&spec.calls, &mut add, work)?;
            for (_, root) in &spec.definitions {
                add(*root, TruthOnly, Port(1), work)?;
            }
        }
        NodeKind::Values { rows } => {
            for row in rows {
                work.step()?;
                for root in row {
                    add(*root, Value, AllPorts, work)?;
                }
            }
        }
        NodeKind::GenerateSeries { start, stop, step } => {
            add(*start, Value, AllPorts, work)?;
            add(*stop, Value, AllPorts, work)?;
            if let Some(root) = step {
                add(*root, Value, AllPorts, work)?;
            }
        }
        NodeKind::TableFunction { arguments, .. } => {
            for root in arguments {
                add(
                    *root,
                    Value,
                    if node.inputs.is_empty() {
                        AllPorts
                    } else {
                        Port(0)
                    },
                    work,
                )?;
            }
        }

        NodeKind::ChangeEventExpand { events, .. } => {
            for event in events {
                work.step()?;
                if let Some(root) = event.predicate {
                    add(root, TruthOnly, Port(0), work)?;
                }
                for assignment in &event.assignments {
                    work.step()?;
                    if let Some(root) = assignment.expression {
                        add(root, Value, Port(0), work)?;
                    }
                }
            }
        }
        NodeKind::TableFinish(_)
        | NodeKind::SystemRelation { .. }
        | NodeKind::LocalExchange(_)
        | NodeKind::Limit { .. }
        | NodeKind::SetOp { .. }
        | NodeKind::Repeat { .. }
        | NodeKind::AssertOneRow(_)
        | NodeKind::ExchangeSource { .. }
        | NodeKind::PositionShard(_)
        | NodeKind::ContentApply(_)
        | NodeKind::WriteLayoutKey { .. }
        | NodeKind::PersistentGroupingHash { .. }
        | NodeKind::TableWriter { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests;
