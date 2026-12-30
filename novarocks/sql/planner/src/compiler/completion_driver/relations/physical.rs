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
use crate::common::JoinKind;
use expressions::{Scope, limit};
use optimizer::optimized_tree::PlanExecutionProps;
use optimizer::{DistributionSpec, OrderingSpec, PhysicalPropertySet};

pub(super) struct Selected {
    input: Candidate,
    joined: bool,
    partial: bool,
}

fn estimate(node: &OptimizedOperatorNode) -> RelationEstimate {
    derived(&node.stats, &node.output_columns)
}

pub(super) fn derived(
    stats: &optimizer::statistics::Statistics,
    outputs: &[OutputColumn],
) -> RelationEstimate {
    // Cost-only unbounded estimates and unreported variable widths are
    // insufficient to authorize a cost-based connector join.
    let Some(rows) = stats.grounded_rows.value() else {
        return RelationEstimate::default();
    };
    let mut columns = Vec::with_capacity(outputs.len());
    let mut column_bytes = Vec::with_capacity(outputs.len());
    for out in outputs {
        let c = stats.column_statistics.get(&out.column_id);
        columns.push(
            c.map(|c| {
                novarocks_connector_types::StatementColumnEstimate::new(
                    c.grounded.ndv.map(|n| n.ceil() as u64),
                    c.grounded.nulls,
                )
            })
            .unwrap_or_default(),
        );
        column_bytes.push(c.and_then(|c| {
            if matches!(c.width, optimizer::statistics::ColumnWidth::Variable { .. })
                && c.reported_width_source.is_none()
            {
                return None;
            }
            Some((rows * c.row_size()).ceil() as u64)
        }));
    }
    RelationEstimate {
        columns,
        origin: EstimateOrigin::Derived,
        rows: Some(rows.ceil() as u64),
        bytes: column_bytes
            .iter()
            .try_fold(0u64, |total, n| total.checked_add((*n)?)),
        column_bytes,
    }
}

fn join(node: &OptimizedOperatorNode, scope: &Scope<'_>) -> Option<RelationOperation> {
    let mut on = Vec::new();
    let (kind, rest) = match &node.op {
        Op::PhysicalHashJoin(j) => {
            for key in j.condition.keys() {
                if key.null_safe
                    || key.match_relation != novarocks_scalar_types::JoinKeyMatch::Grouping
                {
                    return None;
                }
                let left = scope.scalar(key.left)?;
                let right = scope.scalar(key.right)?;
                let nullable = left.value_type.nullable() || right.value_type.nullable();
                on.push(RelationExpression {
                    value_type: FunctionValueType::new(
                        arrow::datatypes::DataType::Boolean,
                        nullable,
                    ),
                    expression: RelationScalar::Equal(Box::new(left), Box::new(right)),
                });
            }
            (j.join_type, *j.condition.residual())
        }
        Op::PhysicalNestLoopJoin(j) => (j.join_type, j.condition),
        _ => return None,
    };
    let kind = match kind {
        JoinKind::Inner => RelationJoin::Inner,
        JoinKind::LeftOuter => RelationJoin::Left,
        JoinKind::RightOuter => RelationJoin::Right,
        _ => return None,
    };
    if let Some(id) = rest {
        on.push(scope.scalar(id)?);
    }
    if on.is_empty() {
        return None;
    }
    let outputs = node
        .output_columns
        .iter()
        .map(|c| scope.field(c))
        .collect::<Option<Vec<_>>>()?;
    Some(RelationOperation::Join { kind, on, outputs })
}

impl Batch {
    pub(super) fn physical(
        &mut self,
        node: &OptimizedOperatorNode,
        stats: &optimizer::stats_input::QueryStatsSnapshot,
        path: &mut Vec<usize>,
        control: &SqlCompileControl,
    ) -> ResultOf<Option<Selected>> {
        control.check()?;
        if let Op::PhysicalScan(scan) = &node.op {
            if !scan.predicates.is_empty() {
                return Ok(None);
            }
            return Ok(self.base(scan, stats, control)?.map(|input| Selected {
                input,
                joined: false,
                partial: false,
            }));
        }
        let mut children = Vec::new();
        for (i, child) in node.children.iter().enumerate() {
            path.push(i);
            children.push(self.physical(child, stats, path, control)?);
            path.pop();
        }
        if node.execution_props.enforcer {
            return Ok(children.pop().flatten());
        }
        let arena = node
            .execution_props
            .scalar_arena
            .as_deref()
            .ok_or_else(|| {
                SqlCompileError::Compilation("selected tree has no scalar arena".into())
            })?;
        let inputs = match children.as_slice() {
            [Some(left), Some(right)] if !left.partial && !right.partial => {
                let l = left.input.source();
                let r = right.input.source();
                if l.table.catalog != r.table.catalog
                    || l.pushdown != r.pushdown
                    || !matches!(
                        l.pushdown,
                        RelationPushdown::Eager | RelationPushdown::Automatic
                    )
                {
                    return Ok(None);
                }
                vec![&left.input, &right.input]
            }
            [Some(child)] if child.joined => {
                if child.partial != node.execution_props.split_origin.is_some() {
                    return Ok(None);
                }
                if matches!(&node.op,Op::PhysicalHashAggregate(a) if a.mode==AggMode::Local)
                    || matches!(&node.op,Op::PhysicalTopN(t) if t.phase==TopNPhase::Partial)
                {
                    return Ok(Some(Selected {
                        input: child.input.clone(),
                        joined: true,
                        partial: true,
                    }));
                }
                vec![&child.input]
            }
            _ => return Ok(None),
        };
        let scope = Scope {
            arena,
            inputs: &inputs,
        };
        let op = node
            .execution_props
            .split_origin
            .as_deref()
            .unwrap_or(&node.op);
        let operation = match op {
            Op::PhysicalHashJoin(_) | Op::PhysicalNestLoopJoin(_) => join(node, &scope),
            Op::PhysicalHashAggregate(a) if a.mode == AggMode::Single => scope.aggregate(
                &a.group_by,
                &a.aggregates,
                &a.output_layout,
                &node.output_columns,
            ),
            Op::LogicalAggregate(a) => scope.aggregate(
                &a.group_by,
                &a.aggregates,
                &a.output_layout,
                &node.output_columns,
            ),
            Op::PhysicalFilter(f) => {
                return Ok(self
                    .filter(path, inputs[0], &[f.predicate], arena, estimate(node))?
                    .map(|input| Selected {
                        input,
                        joined: true,
                        partial: false,
                    }));
            }
            Op::PhysicalProject(p) => p
                .items
                .iter()
                .map(|v| scope.scalar(v.expr))
                .collect::<Option<Vec<_>>>()
                .map(RelationOperation::Project),
            Op::PhysicalTopN(t) | Op::LogicalTopN(t) if !t.is_split => {
                limit(t.limit, t.offset, t.with_ties).and_then(|n| scope.top(&t.items, n))
            }
            Op::PhysicalLimit(l) if !l.requires_order => {
                limit(l.limit, l.offset, l.with_ties).map(RelationOperation::Limit)
            }
            _ => None,
        };
        let Some(operation) = operation else {
            return Ok(None);
        };
        Ok(self
            .propose(
                path,
                &inputs,
                operation,
                node.output_columns.clone(),
                Vec::new(),
                estimate(node),
            )?
            .map(|input| Selected {
                input,
                joined: true,
                partial: false,
            }))
    }
}

pub(super) fn replace(
    root: &mut OptimizedOperatorNode,
    path: &[usize],
    scan: ScanOp,
    keep: bool,
    control: &SqlCompileControl,
) -> ResultOf<()> {
    let mut node = root;
    for &index in path {
        node = &mut node.children[index];
    }
    if keep {
        node = &mut node.children[0];
        while node.execution_props.enforcer
            || matches!(&node.op,Op::PhysicalTopN(t) if t.phase==TopNPhase::Partial)
        {
            node = &mut node.children[0];
        }
    }
    // The selected subtree's own exchanges vanish. Reproduce only the
    // property advertised to its immediate consumer, without another search.
    let required = node.execution_props.output_property.clone();
    let topn_policy = node.execution_props.topn_policy;
    let mut arena = node
        .execution_props
        .scalar_arena
        .clone()
        .expect("extracted arena");
    let mut current = OptimizedOperatorNode {
        op: Op::PhysicalScan(scan),
        children: Vec::new(),
        stats: node.stats.clone(),
        explain_stats: Default::default(),
        output_columns: node.output_columns.clone(),
        execution_props: PlanExecutionProps {
            topn_policy,
            scalar_arena: Some(arena.clone()),
            ..Default::default()
        },
    };
    let enforce = |child: OptimizedOperatorNode,
                   op: Op,
                   output_property: PhysicalPropertySet,
                   arena: Arc<ScalarArena>| {
        OptimizedOperatorNode {
            op,
            stats: child.stats.clone(),
            explain_stats: Default::default(),
            output_columns: child.output_columns.clone(),
            execution_props: PlanExecutionProps {
                topn_policy,
                enforcer: true,
                child_output_properties: vec![child.execution_props.output_property.clone()],
                output_property,
                scalar_arena: Some(arena),
                ..Default::default()
            },
            children: vec![child],
        }
    };
    if required.distribution != DistributionSpec::Any {
        current = enforce(
            current,
            Op::PhysicalDistribution(PhysicalDistributionOp {
                spec: required.distribution.clone(),
            }),
            PhysicalPropertySet {
                ordering: OrderingSpec::Any,
                distribution: required.distribution.clone(),
            },
            arena.clone(),
        );
    }
    if required.ordering != OrderingSpec::Any {
        let items = optimizer::extract::ordering_spec_to_sort_keys(
            Arc::make_mut(&mut arena),
            &required.ordering,
            &current.output_columns,
            control,
        )?;
        current = enforce(
            current,
            Op::PhysicalSort(SortOp {
                items,
                analytic_partition_exprs: Vec::new(),
                partition_limit: None,
                topn_type: None,
            }),
            required,
            arena,
        );
    }
    *node = current;
    Ok(())
}
