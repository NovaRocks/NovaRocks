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
    planner::table::{ScanSource, SqlScanKind, SqlScanSource, SqlTableVersionSelector},
};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_physical_plan::{ConnectorReadOccurrenceId, HashJoinCondition};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, JoinKeyMatch, PartitionHashAlgorithm, PureCompileControl,
};

use super::node::{
    PhysicalHashJoinBuildSide, PhysicalHashJoinNode, PhysicalPlanKind, PhysicalPlanNode,
    PlanSetOpKind, RedistributeMode, RedistributeNode,
};
use super::{JoinDistribution, JoinExecutionMode};

/// SQL-owned claim. It can survive optimisation as a detached sidecar,
/// but must match the final immutable tree before connector completion.
#[derive(Clone, Debug)]
pub(crate) struct RequiredRepairScope {
    pub(crate) cte: CteId,
    pub(crate) probe_reads: Box<[RequiredRepairRead]>,
    pub(crate) checked_reads: Box<[RequiredRepairRead]>,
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RequiredRepairRead {
    occurrence: SqlMvRelationOccurrenceId,
    table: TableIdentity,
    pub(crate) binding: SqlTableBindingId,
    pub(crate) kind: SqlScanKind,
}

impl RequiredRepairRead {
    pub(crate) const fn new(
        occurrence: SqlMvRelationOccurrenceId,
        table: TableIdentity,
        binding: SqlTableBindingId,
        kind: SqlScanKind,
    ) -> Self {
        Self {
            occurrence,
            table,
            binding,
            kind,
        }
    }

    pub(crate) fn from_sql(source: &SqlScanSource) -> Result<Self, SqlCompileError> {
        let occurrence = source
            .mv_occurrence
            .ok_or_else(|| invalid("a source read lost its original occurrence"))?;
        if !matches!(
            source.kind,
            SqlScanKind::FrozenInputSet {
                version: SqlTableVersionSelector::Snapshot(_)
            } | SqlScanKind::Delta { .. }
        ) {
            return Err(invalid("a source read lacks its exact pinned role"));
        }
        Ok(Self::new(
            occurrence,
            TableIdentity::new(
                &source.table.catalog,
                &source.table.namespace,
                &source.table.table,
            ),
            source.binding,
            source.kind.clone(),
        ))
    }

    pub(crate) const fn occurrence(&self) -> SqlMvRelationOccurrenceId {
        self.occurrence
    }

    fn same_table(&self, source: &SqlScanSource) -> bool {
        source.table.catalog == self.table.catalog
            && source.table.namespace == self.table.namespace
            && source.table.table == self.table.table
    }

    fn matches(&self, source: &SqlScanSource) -> bool {
        self.same_table(source)
            && source.mv_occurrence == Some(self.occurrence)
            && source.binding == self.binding
            && source.kind == self.kind
    }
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

pub(crate) struct ValidatedRepairScope<'a> {
    pub(crate) cte: CteId,
    pub(crate) join: &'a PhysicalPlanNode,
    pub(crate) scans: Box<[ValidatedRepairScan<'a>]>,
}

pub(crate) struct ValidatedRepairScan<'a> {
    pub(crate) scan: &'a PhysicalPlanNode,
    pub(crate) scan_occurrence: ConnectorReadOccurrenceId,
}

/// Only the immutable tree in DmlChangeStreamCompletion may use these identities.
/// The checked join is below the CTE anchor, and every checked scan is below that
/// join. Moving the root preserves their child Vec allocations. We compare addresses
/// only during lowering, never dereference them or publish them in the package.
pub(crate) struct RetainedRepairScope {
    pub(crate) cte: CteId,
    join: usize,
    scans: Box<[(usize, ConnectorReadOccurrenceId)]>,
}

impl ValidatedRepairScope<'_> {
    pub(crate) fn retain(self) -> RetainedRepairScope {
        RetainedRepairScope {
            cte: self.cte,
            join: std::ptr::from_ref(self.join).addr(),
            scans: self
                .scans
                .iter()
                .map(|leaf| (std::ptr::from_ref(leaf.scan).addr(), leaf.scan_occurrence))
                .collect(),
        }
    }
}

impl RetainedRepairScope {
    pub(crate) fn owns_join(&self, node: &PhysicalPlanNode) -> bool {
        self.join == std::ptr::from_ref(node).addr()
    }

    pub(crate) fn scan_count(&self) -> usize {
        self.scans.len()
    }

    /// The checked probe is one leaf or a pair of distinct joined leaves.
    /// Both identities must select the same ordinal, or neither may match.
    pub(crate) fn scan_ordinal(
        &self,
        node: &PhysicalPlanNode,
        occurrence: ConnectorReadOccurrenceId,
    ) -> Result<Option<usize>, &'static str> {
        let address = std::ptr::from_ref(node).addr();
        let selected = self.scans.iter().position(|(scan, _)| *scan == address);
        if selected != self.scans.iter().position(|(_, id)| *id == occurrence) {
            return Err("Required scope To read identity changed during lowering");
        }
        Ok(selected)
    }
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
    mut visit: impl FnMut(
        &'p PhysicalPlanNode,
        &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError>,
) -> Result<(), SqlCompileError> {
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        work.step()?;
        visit(node, work)?;
        for child in &node.children {
            work.step()?;
            stack.push(child);
        }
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

impl PhysicalHashJoinNode {
    fn place_singleton(&mut self) {
        self.distribution = JoinDistribution::Singleton;
        self.execution_mode = Some(JoinExecutionMode::Singleton);
        // Both inputs now gather. The optimizer's partition keys no longer apply.
        self.output_hash_keys = None;
    }
}

/// Keep the original definition JOIN local to the singleton R consumer. Gather
/// each original operand instead of gathering the result of their JOIN.
#[recursive::recursive]
fn place_joined_probe(
    node: &mut PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    work.step()?;
    if !node.probe_runtime_filters.is_empty() {
        return Err(invalid(
            "the original To probe already owns a runtime probe",
        ));
    }
    match &mut node.kind {
        PhysicalPlanKind::Project(_)
        | PhysicalPlanKind::Filter(_)
        | PhysicalPlanKind::Sort(_)
        | PhysicalPlanKind::PersistentGroupingHash(_) => {
            let [input] = node.children.as_mut_slice() else {
                return Err(invalid("the original To JOIN ancestry changed arity"));
            };
            place_joined_probe(input, work)
        }
        PhysicalPlanKind::Redistribute(_) => {
            let [input]: [PhysicalPlanNode; 1] = std::mem::take(&mut node.children)
                .try_into()
                .map_err(|_| invalid("the original To exchange changed arity"))?;
            if input.output_columns.len() != node.output_columns.len()
                || !input
                    .output_columns
                    .iter()
                    .zip(&node.output_columns)
                    .all(|(input, output)| {
                        input.column_id == output.column_id
                            && input.name == output.name
                            && input.value_type == output.value_type
                            && input.is_internal == output.is_internal
                    })
            {
                return Err(invalid("the original To exchange changed its exact layout"));
            }
            *node = input;
            place_joined_probe(node, work)
        }
        PhysicalPlanKind::HashJoin(join) if join.join_type == JoinKind::Inner => {
            let [left, right] = node.children.as_mut_slice() else {
                return Err(invalid("the original To hash JOIN changed arity"));
            };
            if !join.build_runtime_filters.is_empty() {
                return Err(invalid(
                    "the original To JOIN already owns a runtime producer",
                ));
            }
            gather_for_scope(left)?;
            gather_for_scope(right)?;
            join.place_singleton();
            Ok(())
        }
        PhysicalPlanKind::NestLoopJoin(join)
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
        {
            let [left, right] = node.children.as_mut_slice() else {
                return Err(invalid("the original To loop JOIN changed arity"));
            };
            gather_for_scope(left)?;
            gather_for_scope(right)
        }
        _ => Err(invalid(
            "the scope lost its original INNER or CROSS To JOIN",
        )),
    }
}

fn joined_probe(node: &PhysicalPlanNode) -> bool {
    match &node.kind {
        PhysicalPlanKind::HashJoin(join) => {
            join.join_type == JoinKind::Inner
                && join.distribution == JoinDistribution::Singleton
                && join.execution_mode == Some(JoinExecutionMode::Singleton)
        }
        PhysicalPlanKind::NestLoopJoin(join) => {
            matches!(join.join_type, JoinKind::Inner | JoinKind::Cross)
        }
        _ => false,
    }
}

fn validate_probe_leaf<'p>(
    mut node: &'p PhysicalPlanNode,
    expected: &RequiredRepairRead,
    mut exchange: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ValidatedRepairScan<'p>, SqlCompileError> {
    if !matches!(
        expected.kind,
        SqlScanKind::FrozenInputSet {
            version: SqlTableVersionSelector::Snapshot(_)
        }
    ) {
        return Err(invalid("a gated read is not its exact original To"));
    }
    loop {
        work.step()?;
        match &node.kind {
            PhysicalPlanKind::Scan(scan) => {
                let ScanSource::Sql(source) = &scan.table.source;
                if !expected.matches(source) || !node.children.is_empty() {
                    return Err(invalid(
                        "the To leaf changed its occurrence, binding or version",
                    ));
                }
                let scan_occurrence = scan
                    .connector_read_occurrence()
                    .ok_or_else(|| invalid("To has no finalized connector read occurrence"))?;
                return Ok(ValidatedRepairScan {
                    scan: node,
                    scan_occurrence,
                });
            }
            PhysicalPlanKind::Project(_)
            | PhysicalPlanKind::Filter(_)
            | PhysicalPlanKind::Sort(_) => {}
            PhysicalPlanKind::Redistribute(redistribute)
                if !exchange && redistribute.mode == RedistributeMode::Gather =>
            {
                exchange = true;
            }
            _ => {
                return Err(invalid(
                    "a To operand lacks an exclusive adjacent source path",
                ));
            }
        }
        let [input] = node.children.as_slice() else {
            return Err(invalid("the gated To operand changed arity"));
        };
        node = input;
    }
}

impl RequiredRepairScope {
    pub(crate) fn prepare_singleton(
        &self,
        plan: &mut PhysicalPlanNode,
        control: &dyn PureCompileControl,
    ) -> Result<(), SqlCompileError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let mut original_join = None;
        walk(plan, &mut work, |node, work| {
            if self.is_original_join(node, work)? {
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
                // The scope reads R as the right build whichever side was
                // cheaper. Runtime filters are placed only after this.
                join.build_side = PhysicalHashJoinBuildSide::Right;
                self.validate_join_keys(join, &mut work)?;
                let [probe, build] = node.children.as_mut_slice() else {
                    return Err(invalid("the scope join changed arity"));
                };
                if !join.build_runtime_filters.is_empty() {
                    return Err(invalid("the scope join already owns runtime producers"));
                }
                match self.probe_reads.len() {
                    1 => gather_for_scope(probe)?,
                    2 => place_joined_probe(probe, &mut work)?,
                    _ => return Err(invalid("the repair must own one or two original To reads")),
                }
                gather_for_scope(build)?;
                join.place_singleton();
                work.finish()?;
                return Ok(());
            }
            stack.extend(&mut node.children);
        }
        Err(invalid("the exact semijoin escaped scope placement"))
    }

    fn is_original_join(
        &self,
        node: &PhysicalPlanNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, SqlCompileError> {
        if let PhysicalPlanKind::HashJoin(join) = &node.kind {
            for key in join.condition.keys() {
                work.step()?;
                if (column(&key.left), column(&key.right))
                    == (Some(self.probe_hash), Some(self.build_hash))
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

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
        let mut source_scans = Vec::new();
        let mut produce = None;
        let mut anchor = None;
        let mut consumes = Vec::new();
        let mut unions = Vec::new();
        walk(plan, &mut work, |node, work| {
            match &node.kind {
                PhysicalPlanKind::Scan(candidate) => {
                    let ScanSource::Sql(source) = &candidate.table.source;
                    if self
                        .probe_reads
                        .iter()
                        .any(|expected| expected.same_table(source))
                    {
                        source_scans.push((node, source));
                    }
                }
                PhysicalPlanKind::HashJoin(_) if self.is_original_join(node, work)? => {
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
        let produce = produce.ok_or_else(|| invalid("the checked CTE producer was removed"))?;
        let anchor = anchor.ok_or_else(|| invalid("the checked CTE anchor was removed"))?;
        let PhysicalPlanKind::HashJoin(hash_join) = &join.kind else {
            unreachable!("collected only hash joins");
        };
        let [probe, build] = join.children.as_slice() else {
            return Err(invalid("the scope join changed arity"));
        };
        self.validate_join(hash_join, &mut work)?;
        let scans = self.validate_probe(probe, &mut work)?;
        self.validate_source_custody(produce, &scans, source_scans, &mut work)?;

        let build_consumer = self.validate_build(build, &mut work)?;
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
        self.validate_producer(produce, &mut work)?;
        let mut stitch = None;
        for union in unions {
            let [left, right] = union.children.as_slice() else {
                continue;
            };
            if (drains_checked(left, checked_consumer, &mut work)?
                && contains(right, join, &mut work)?)
                || (drains_checked(right, checked_consumer, &mut work)?
                    && contains(left, join, &mut work)?)
            {
                unique(&mut stitch, union, "the scope has multiple stitch owners")?;
            }
        }
        if stitch.is_none() {
            return Err(invalid(
                "the checked CTE no longer drains independently through UNION ALL",
            ));
        }
        work.finish()?;
        Ok(ValidatedRepairScope {
            cte: self.cte,
            join,
            scans,
        })
    }

    fn validate_source_custody(
        &self,
        produce: &PhysicalPlanNode,
        probe: &[ValidatedRepairScan<'_>],
        sources: Vec<(&PhysicalPlanNode, &SqlScanSource)>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
        if self.checked_reads.is_empty()
            || !self
                .checked_reads
                .iter()
                .any(|read| matches!(read.kind, SqlScanKind::Delta { .. }))
        {
            return Err(invalid("the checked CTE has no proved signed read"));
        }
        let mut checked = self.checked_reads.iter().collect::<Vec<_>>();
        for (node, source) in sources {
            work.step()?;
            let is_probe = probe.iter().any(|leaf| std::ptr::eq(leaf.scan, node));
            let in_producer = contains(produce, node, work)?;
            if is_probe {
                if in_producer {
                    return Err(invalid("the checked CTE depends on its gated To"));
                }
                continue;
            }
            if !in_producer {
                return Err(invalid(
                    "an original source read escaped the repair probe and checked CTE",
                ));
            }
            let index = checked
                .iter()
                .position(|expected| expected.matches(source))
                .ok_or_else(|| invalid("the checked CTE acquired an unproved source read"))?;
            checked.swap_remove(index);
        }
        if !checked.is_empty() {
            return Err(invalid(
                "the checked CTE lost a signed or context source read",
            ));
        }
        Ok(())
    }

    fn validate_join(
        &self,
        join: &PhysicalHashJoinNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
        if join.distribution != JoinDistribution::Singleton
            || join.execution_mode != Some(JoinExecutionMode::Singleton)
        {
            return Err(invalid("the scope join did not retain singleton ownership"));
        }
        self.validate_join_keys(join, work)
    }

    fn validate_join_keys(
        &self,
        join: &PhysicalHashJoinNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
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
        let mut remaining = std::collections::BTreeSet::new();
        for pair in [self.probe_hash]
            .into_iter()
            .chain(self.probe_keys.iter().copied())
            .zip(
                [self.build_hash]
                    .into_iter()
                    .chain(self.build_keys.iter().copied()),
            )
        {
            work.step()?;
            remaining.insert(pair);
        }
        for key in keys {
            work.step()?;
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

    fn validate_probe<'p>(
        &self,
        mut node: &'p PhysicalPlanNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Box<[ValidatedRepairScan<'p>]>, SqlCompileError> {
        let mut hash = false;
        let mut exchange = false;
        loop {
            work.step()?;
            if hash {
                match self.probe_reads.as_ref() {
                    [only] if matches!(node.kind, PhysicalPlanKind::Scan(_)) => {
                        return Ok(Box::new([validate_probe_leaf(node, only, exchange, work)?]));
                    }
                    [left, right] if joined_probe(node) && !exchange => {
                        let [left_input, right_input] = node.children.as_slice() else {
                            return Err(invalid("the original To JOIN changed arity"));
                        };
                        let left = validate_probe_leaf(left_input, left, false, work)?;
                        let right = validate_probe_leaf(right_input, right, false, work)?;
                        if left.scan_occurrence == right.scan_occurrence {
                            return Err(invalid(
                                "distinct To leaves share a connector read occurrence",
                            ));
                        }
                        return Ok(Box::new([left, right]));
                    }
                    _ => {}
                }
            }
            match &node.kind {
                PhysicalPlanKind::Project(_)
                | PhysicalPlanKind::Filter(_)
                | PhysicalPlanKind::Sort(_) => {}
                PhysicalPlanKind::Redistribute(redistribute)
                    if self.probe_reads.len() == 1
                        && !exchange
                        && redistribute.mode == RedistributeMode::Gather =>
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
                _ => {
                    return Err(invalid(
                        "To is no longer an exclusive direct or joined scope probe",
                    ));
                }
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
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<&'p PhysicalPlanNode, SqlCompileError> {
        let mut filtered = false;
        loop {
            work.step()?;
            match &node.kind {
                PhysicalPlanKind::CTEConsume(import) if import.cte_id == self.cte && filtered => {
                    let mut imports = std::collections::BTreeMap::new();
                    for (output, producer) in import
                        .output_columns
                        .iter()
                        .zip(&import.producer_column_ids)
                    {
                        work.step()?;
                        imports.insert(output.column_id, *producer);
                    }
                    if imports.get(&self.build_hash) != Some(&self.producer_hash)
                        || imports.get(&self.build_flag) != Some(&self.producer_flag)
                    {
                        return Err(invalid("the scope changed its checked CTE imports"));
                    }
                    for (build, producer) in self.build_keys.iter().zip(&self.producer_keys) {
                        work.step()?;
                        if imports.get(build) != Some(producer) {
                            return Err(invalid("the scope changed its checked CTE imports"));
                        }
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
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
        let [input] = produce.children.as_slice() else {
            return Err(invalid("the checked producer lost its owned input"));
        };
        let mut saw_rows = false;
        let mut unchecked = std::collections::BTreeMap::new();
        for state in &self.producer_checked_states {
            work.step()?;
            let (column, function) = state.binding();
            unchecked.insert(column, function);
        }
        if unchecked.is_empty() || unchecked.len() != self.producer_checked_states.len() {
            return Err(invalid(
                "the checked producer has an invalid transition list",
            ));
        }
        walk(input, work, |node, work| {
            if let PhysicalPlanKind::Project(project) = &node.kind {
                for item in &project.items {
                    work.step()?;
                    let ExprKind::FunctionCall { binding, .. } = &item.expr.kind else {
                        continue;
                    };
                    if item.output_column_id == self.producer_checked_rows
                        && binding.function_id.as_str()
                            == novarocks_functions::MvNumericKernel::GroupCountApply.function_id()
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
    walk(root, work, |node, _| {
        found |= std::ptr::eq(node, target);
        Ok(())
    })?;
    Ok(found)
}

fn drains_checked(
    mut node: &PhysicalPlanNode,
    target: &PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    while !std::ptr::eq(node, target) {
        work.step()?;
        if !matches!(
            node.kind,
            PhysicalPlanKind::Project(_) | PhysicalPlanKind::Redistribute(_)
        ) {
            return Ok(false);
        }
        let [child] = node.children.as_slice() else {
            return Ok(false);
        };
        node = child;
    }
    Ok(true)
}
