// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Exact local proof before authoring a required scope in the distributed plan.

use crate::{
    analysis::{ExprKind, TypedExpr, cte::CteId},
    binding::SqlTableBindingId,
    column_id::ColumnId,
    common::JoinKind,
    compiler::{SqlCompileError, SqlMvRelationOccurrenceId},
    planner::table::{ScanSource, SqlScanKind, SqlTableVersionSelector},
};
use novarocks_physical_plan::{HashJoinCondition, ProviderReadOccurrenceId};
use novarocks_type_contract::{
    CompileCheckpoints, CompilePhase, JoinKeyMatch, PartitionHashAlgorithm, PureCompileControl,
};
use novarocks_types::naming::TableIdentity;

use super::node::{
    PhysicalHashJoinBuildSide, PhysicalHashJoinNode, PhysicalPlanKind, PhysicalPlanNode,
    PhysicalScanNode, PlanSetOpKind, RedistributeMode, RedistributeNode,
};
use super::{JoinDistribution, JoinExecutionMode};

/// SQL-owned claim. It can survive optimisation as a detached sidecar,
/// but only an exact replay can author a scope on the distributed plan.
#[derive(Clone, Debug)]
pub(crate) struct RequiredRepairScope {
    pub(crate) cte: CteId,
    pub(crate) occurrence: SqlMvRelationOccurrenceId,
    pub(crate) table: TableIdentity,
    pub(crate) to_binding: SqlTableBindingId,
    pub(crate) delta_binding: SqlTableBindingId,
    pub(crate) from: i64,
    pub(crate) to: i64,
    pub(crate) hash_algorithm: PartitionHashAlgorithm,
    pub(crate) probe_hash: ColumnId,
    pub(crate) build_hash: ColumnId,
    pub(crate) probe_keys: Vec<ColumnId>,
    pub(crate) build_keys: Vec<ColumnId>,
    pub(crate) build_flag: ColumnId,
    pub(crate) producer_hash: ColumnId,
    pub(crate) producer_keys: Vec<ColumnId>,
    pub(crate) producer_flag: ColumnId,
    pub(crate) producer_checked_rows: ColumnId,
    pub(crate) producer_checked_states: Box<[RepairStateCheck]>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum RepairStateCheck {
    Count(ColumnId),
    BigintAverage(ColumnId),
    Sketch(ColumnId),
    Min(ColumnId),
    Max(ColumnId),
}

impl RepairStateCheck {
    fn binding(self) -> (ColumnId, &'static str) {
        use novarocks_functions::{MvExtremumKernel, MvNumericKernel, MvSketchKernel};
        match self {
            Self::Count(column) => (column, MvNumericKernel::CountApply.function_id()),
            Self::BigintAverage(column) => {
                (column, MvNumericKernel::AvgBigintPrevious.function_id())
            }
            Self::Sketch(column) => (column, MvSketchKernel::TrinoSignedApply.function_id()),
            Self::Min(column) => (column, MvExtremumKernel::MinApply.function_id()),
            Self::Max(column) => (column, MvExtremumKernel::MaxApply.function_id()),
        }
    }
}

#[allow(dead_code)]
pub(crate) struct ValidatedRepairScope<'a> {
    pub(crate) cte: CteId,
    pub(crate) join: &'a PhysicalPlanNode,
    pub(crate) scan: &'a PhysicalPlanNode,
    pub(crate) scan_occurrence: ProviderReadOccurrenceId,
}

fn invalid(reason: &'static str) -> SqlCompileError {
    SqlCompileError::Compilation(format!(
        "Scoped aggregate repair lost its exact plan: {reason}"
    ))
}

fn column(expr: &TypedExpr) -> Option<ColumnId> {
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
        _ => None,
    }
}

fn same_table(scan: &PhysicalScanNode, claim: &RequiredRepairScope) -> bool {
    let ScanSource::Sql(source) = &scan.table.source;
    source.table.catalog == claim.table.catalog
        && source.table.namespace == claim.table.namespace
        && source.table.table == claim.table.table
}

fn unique<'p>(
    result: &mut Option<&'p PhysicalPlanNode>,
    node: &'p PhysicalPlanNode,
    duplicate: &'static str,
) -> Result<(), SqlCompileError> {
    if result.replace(node).is_some() {
        return Err(invalid(duplicate));
    }
    Ok(())
}

fn walk<'p>(
    root: &'p PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
    mut visit: impl FnMut(&'p PhysicalPlanNode) -> Result<(), SqlCompileError>,
) -> Result<(), SqlCompileError> {
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        work.step()?;
        visit(node)?;
        stack.extend(&node.children);
    }
    Ok(())
}

fn gather_for_scope(node: &mut PhysicalPlanNode) -> Result<(), SqlCompileError> {
    if !node.probe_runtime_filters.is_empty() {
        return Err(invalid("a scope input already owns runtime probes"));
    }
    if let PhysicalPlanKind::Redistribute(distribute) = &mut node.kind {
        if node.children.len() != 1 {
            return Err(invalid("a scope redistribution gained extra inputs"));
        }
        distribute.mode = RedistributeMode::Gather;
        distribute.partition_exprs.clear();
        return Ok(());
    }
    let output = node.output_columns.clone();
    let gather = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(RedistributeNode {
            mode: RedistributeMode::Gather,
            partition_exprs: Vec::new(),
            output_columns: output.clone(),
        }),
        children: Vec::new(),
        output_columns: output,
        stats: node.stats.clone(),
        probe_runtime_filters: Vec::new(),
    };
    let input = std::mem::replace(node, gather);
    node.children.push(input);
    Ok(())
}

impl RequiredRepairScope {
    pub(crate) fn prepare_singleton(
        &self,
        plan: &mut PhysicalPlanNode,
        control: &dyn PureCompileControl,
    ) -> Result<(), SqlCompileError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let mut original_join = None;
        walk(plan, &mut work, |node| {
            if self.is_original_join(node) {
                unique(
                    &mut original_join,
                    node,
                    "the exact semijoin was duplicated",
                )?;
            }
            Ok(())
        })?;
        let original_join =
            original_join.ok_or_else(|| invalid("the LeftSemi hash scope was removed"))?;
        let expected_address = std::ptr::from_ref(original_join);
        let mut stack = vec![plan];
        while let Some(node) = stack.pop() {
            work.step()?;
            if std::ptr::eq(node, expected_address) {
                let PhysicalPlanKind::HashJoin(join) = &mut node.kind else {
                    unreachable!("collected only hash joins");
                };
                self.validate_join_keys(join)?;
                let [probe, build] = node.children.as_mut_slice() else {
                    return Err(invalid("the scope join changed arity"));
                };
                if !join.build_runtime_filters.is_empty() {
                    return Err(invalid("the scope join already owns runtime producers"));
                }
                gather_for_scope(probe)?;
                gather_for_scope(build)?;
                join.distribution = JoinDistribution::Singleton;
                join.execution_mode = Some(JoinExecutionMode::Singleton);
                work.finish()?;
                return Ok(());
            }
            stack.extend(&mut node.children);
        }
        Err(invalid("the exact semijoin escaped scope placement"))
    }

    fn is_original_join(&self, node: &PhysicalPlanNode) -> bool {
        matches!(&node.kind, PhysicalPlanKind::HashJoin(join)
            if join.condition.keys().iter().any(|key|
                (column(&key.left), column(&key.right))
                    == (Some(self.probe_hash), Some(self.build_hash))))
    }

    #[allow(dead_code)]
    pub(crate) fn validate<'p>(
        &self,
        plan: &'p PhysicalPlanNode,
        control: &dyn PureCompileControl,
    ) -> Result<ValidatedRepairScope<'p>, SqlCompileError> {
        if self.probe_keys.len() != self.build_keys.len()
            || self.probe_keys.len() != self.producer_keys.len()
        {
            return Err(invalid("the claim does not identify a complete key pair"));
        }

        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let mut join = None;
        let mut scan = None;
        let mut delta = None;
        let mut produce = None;
        let mut anchor = None;
        let mut consumes = Vec::new();
        let mut unions = Vec::new();
        walk(plan, &mut work, |node| {
            match &node.kind {
                PhysicalPlanKind::Scan(candidate) if same_table(candidate, self) => {
                    let ScanSource::Sql(source) = &candidate.table.source;
                    if source.mv_occurrence != Some(self.occurrence) {
                        return Err(invalid("the source read changed its definition occurrence"));
                    }
                    match source.kind {
                        SqlScanKind::FrozenInputSet {
                            version: SqlTableVersionSelector::Snapshot(to),
                        } if to == self.to && source.binding == self.to_binding => {
                            unique(&mut scan, node, "the exact To scan has another consumer")?;
                        }
                        SqlScanKind::Delta {
                            from_snapshot_id,
                            to_snapshot_id,
                        } if (from_snapshot_id, to_snapshot_id) == (self.from, self.to)
                            && source.binding == self.delta_binding =>
                        {
                            unique(&mut delta, node, "the signed source delta was duplicated")?;
                        }
                        _ => return Err(invalid("the original source acquired an unproved read")),
                    }
                }
                PhysicalPlanKind::HashJoin(_) if self.is_original_join(node) => {
                    unique(&mut join, node, "the exact semijoin was duplicated")?;
                }
                PhysicalPlanKind::CTEProduce(candidate) if candidate.cte_id == self.cte => {
                    unique(
                        &mut produce,
                        node,
                        "the checked CTE producer was duplicated",
                    )?;
                }
                PhysicalPlanKind::CTEAnchor(candidate) if candidate.cte_id == self.cte => {
                    unique(&mut anchor, node, "the checked CTE anchor was duplicated")?;
                }
                PhysicalPlanKind::CTEConsume(candidate) if candidate.cte_id == self.cte => {
                    consumes.push(node);
                }
                PhysicalPlanKind::SetOp(set) if set.kind == PlanSetOpKind::UnionAll => {
                    unions.push(node);
                }
                _ => {}
            }
            Ok(())
        })?;
        let join = join.ok_or_else(|| invalid("the LeftSemi hash scope was removed"))?;
        let probe_scan = scan.ok_or_else(|| invalid("the exact To read was changed or removed"))?;
        let delta = delta.ok_or_else(|| invalid("the exact signed source delta was removed"))?;
        let produce = produce.ok_or_else(|| invalid("the checked CTE producer was removed"))?;
        let anchor = anchor.ok_or_else(|| invalid("the checked CTE anchor was removed"))?;
        let PhysicalPlanKind::HashJoin(hash_join) = &join.kind else {
            unreachable!("collected only hash joins");
        };
        let [probe, build] = join.children.as_slice() else {
            return Err(invalid("the scope join changed arity"));
        };
        self.validate_join(hash_join)?;
        self.validate_probe(probe, probe_scan)?;

        let build_consumer = self.validate_build(build)?;
        let [first, second] = consumes.as_slice() else {
            return Err(invalid("the checked CTE must have two actual consumers"));
        };
        let checked_consumer = if std::ptr::eq(*first, build_consumer) {
            *second
        } else if std::ptr::eq(*second, build_consumer) {
            *first
        } else {
            return Err(invalid("R is not imported from the original checked CTE"));
        };
        let [anchor_produce, anchor_body] = anchor.children.as_slice() else {
            return Err(invalid("the CTE anchor changed its original branch shape"));
        };
        if !std::ptr::eq(anchor_produce, produce) || !contains(anchor_body, join, &mut work)? {
            return Err(invalid("the scope escaped the checked CTE anchor"));
        }
        self.validate_producer(produce, delta, probe_scan, &mut work)?;
        let mut stitch = None;
        for union in unions {
            let [left, right] = union.children.as_slice() else {
                continue;
            };
            if (drains_checked(left, checked_consumer) && contains(right, join, &mut work)?)
                || (drains_checked(right, checked_consumer) && contains(left, join, &mut work)?)
            {
                unique(&mut stitch, union, "the scope has multiple stitch owners")?;
            }
        }
        if stitch.is_none() {
            return Err(invalid(
                "the checked CTE no longer drains independently through UNION ALL",
            ));
        }
        let PhysicalPlanKind::Scan(scan) = &probe_scan.kind else {
            unreachable!("collected only scan nodes");
        };
        let scan_occurrence = scan
            .provider_read_occurrence()
            .ok_or_else(|| invalid("To has no finalized provider read occurrence"))?;
        work.finish()?;
        Ok(ValidatedRepairScope {
            cte: self.cte,
            join,
            scan: probe_scan,
            scan_occurrence,
        })
    }

    fn validate_join(&self, join: &PhysicalHashJoinNode) -> Result<(), SqlCompileError> {
        if join.distribution != JoinDistribution::Singleton
            || join.execution_mode != Some(JoinExecutionMode::Singleton)
        {
            return Err(invalid("the scope join did not retain singleton ownership"));
        }
        self.validate_join_keys(join)
    }

    fn validate_join_keys(&self, join: &PhysicalHashJoinNode) -> Result<(), SqlCompileError> {
        if join.join_type != JoinKind::LeftSemi
            || join.build_side != PhysicalHashJoinBuildSide::Right
        {
            return Err(invalid("R is not the exact LeftSemi right build"));
        }
        let HashJoinCondition::Ordinary {
            keys,
            residual: None,
        } = &join.condition
        else {
            return Err(invalid(
                "the exact scope gained a residual or changed comparison form",
            ));
        };
        let mut remaining = [self.probe_hash]
            .into_iter()
            .chain(self.probe_keys.iter().copied())
            .zip(
                [self.build_hash]
                    .into_iter()
                    .chain(self.build_keys.iter().copied()),
            )
            .collect::<std::collections::BTreeSet<_>>();
        for key in keys {
            if !key.null_safe
                || key.match_relation != JoinKeyMatch::Grouping
                || key.left.value_type != key.right.value_type
                || !matches!((column(&key.left), column(&key.right)),
                    (Some(left), Some(right)) if remaining.remove(&(left, right)))
            {
                return Err(invalid(
                    "the scope changes or coerces a complete nullable key",
                ));
            }
        }
        if !remaining.is_empty() {
            return Err(invalid("the scope lost a complete key component"));
        }
        Ok(())
    }

    fn validate_probe(
        &self,
        mut node: &PhysicalPlanNode,
        scan: &PhysicalPlanNode,
    ) -> Result<(), SqlCompileError> {
        let mut hash = false;
        let mut exchange = false;
        loop {
            if std::ptr::eq(node, scan) {
                return hash
                    .then_some(())
                    .ok_or_else(|| invalid("To lost its persistent grouping hash"));
            }
            match &node.kind {
                PhysicalPlanKind::Project(_)
                | PhysicalPlanKind::Filter(_)
                | PhysicalPlanKind::Sort(_) => {}
                PhysicalPlanKind::Redistribute(redistribute)
                    if !exchange && redistribute.mode == RedistributeMode::Gather =>
                {
                    exchange = true;
                }
                PhysicalPlanKind::PersistentGroupingHash(spec)
                    if !hash
                        && spec.algorithm == self.hash_algorithm
                        && spec.key_columns.as_ref() == self.probe_keys.as_slice()
                        && spec
                            .output_columns
                            .last()
                            .is_some_and(|col| col.column_id == self.probe_hash) =>
                {
                    hash = true;
                }
                _ => return Err(invalid("To is no longer an exclusive direct scope probe")),
            }
            let [child] = node.children.as_slice() else {
                return Err(invalid("the To scope probe has an additional source"));
            };
            node = child;
        }
    }

    fn validate_build<'p>(
        &self,
        mut node: &'p PhysicalPlanNode,
    ) -> Result<&'p PhysicalPlanNode, SqlCompileError> {
        let mut filtered = false;
        loop {
            match &node.kind {
                PhysicalPlanKind::CTEConsume(import) if import.cte_id == self.cte && filtered => {
                    let imports = import
                        .output_columns
                        .iter()
                        .zip(&import.producer_column_ids)
                        .map(|(output, producer)| (output.column_id, *producer))
                        .collect::<std::collections::BTreeMap<_, _>>();
                    let key_map_matches = self
                        .build_keys
                        .iter()
                        .zip(&self.producer_keys)
                        .all(|(build, producer)| imports.get(build) == Some(producer));
                    if imports.get(&self.build_hash) != Some(&self.producer_hash)
                        || imports.get(&self.build_flag) != Some(&self.producer_flag)
                        || !key_map_matches
                    {
                        return Err(invalid("the scope changed its checked CTE imports"));
                    }
                    return Ok(node);
                }
                PhysicalPlanKind::Filter(filter)
                    if !filtered && column(&filter.predicate) == Some(self.build_flag) =>
                {
                    filtered = true;
                }
                PhysicalPlanKind::Project(_) => {}
                PhysicalPlanKind::Redistribute(redistribute)
                    if redistribute.mode == RedistributeMode::Gather => {}
                _ => {
                    return Err(invalid(
                        "the whole R filter no longer feeds the actual build",
                    ));
                }
            }
            let [child] = node.children.as_slice() else {
                return Err(invalid("R has a different build input"));
            };
            node = child;
        }
    }

    fn validate_producer(
        &self,
        produce: &PhysicalPlanNode,
        delta: &PhysicalPlanNode,
        scan: &PhysicalPlanNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
        if !contains(produce, delta, work)? || contains(produce, scan, work)? {
            return Err(invalid(
                "the checked CTE lost delta ownership or depends on To",
            ));
        }
        let [input] = produce.children.as_slice() else {
            return Err(invalid("the checked producer lost its owned input"));
        };
        let mut saw_rows = false;
        let mut unchecked = self
            .producer_checked_states
            .iter()
            .copied()
            .map(RepairStateCheck::binding)
            .collect::<std::collections::BTreeMap<_, _>>();
        if unchecked.is_empty() || unchecked.len() != self.producer_checked_states.len() {
            return Err(invalid(
                "the checked producer has an invalid transition list",
            ));
        }
        walk(input, work, |node| {
            if let PhysicalPlanKind::Project(project) = &node.kind {
                for item in &project.items {
                    let ExprKind::FunctionCall { binding, .. } = &item.expr.kind else {
                        continue;
                    };
                    if item.output_column_id == self.producer_checked_rows
                        && binding.function_id.as_str()
                            == "builtin.scalar/__mv_group_count_apply/v1"
                    {
                        saw_rows = true;
                    }
                    if unchecked.get(&item.output_column_id) == Some(&binding.function_id.as_str())
                    {
                        unchecked.remove(&item.output_column_id);
                    }
                }
            }
            Ok(())
        })?;
        if !saw_rows || !unchecked.is_empty() {
            return Err(invalid(
                "the CTE no longer materializes checked old and new state",
            ));
        }
        Ok(())
    }
}

fn contains(
    root: &PhysicalPlanNode,
    target: &PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    let mut found = false;
    walk(root, work, |node| {
        found |= std::ptr::eq(node, target);
        Ok(())
    })?;
    Ok(found)
}

fn drains_checked(mut node: &PhysicalPlanNode, target: &PhysicalPlanNode) -> bool {
    while !std::ptr::eq(node, target) {
        if !matches!(
            node.kind,
            PhysicalPlanKind::Project(_) | PhysicalPlanKind::Redistribute(_)
        ) {
            return false;
        }
        let [child] = node.children.as_slice() else {
            return false;
        };
        node = child;
    }
    true
}
