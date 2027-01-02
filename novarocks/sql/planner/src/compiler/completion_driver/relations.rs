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

//! Two bounded, post-order batches. The first crosses the pure rewrite / Memo
//! boundary. The second can only replace subtrees of the selected winner.
use super::*;
use crate::analysis::OutputColumn;
use crate::compiler::{ConnectorRelationFact, ConnectorRelationNeed, RelationRequest};
use crate::optimizer::operator::*;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode, SortKey};
use crate::optimizer::scalar_expr;
use crate::optimizer::{self, Operator as Op, OptimizedOperatorNode, Rewritten};
use novarocks_connector_types::{RelationPushdown, relation::*};
use novarocks_scalar_types::FunctionValueType;

mod expressions;
mod logical;
mod metadata;
mod partitions;
mod physical;

type ResultOf<T> = Result<T, SqlCompileError>;
type Answers = BTreeMap<CompileNeedId, ConnectorRelationFact>;
type Filters = Option<Vec<crate::analysis::TypedExpr>>;

pub(crate) struct Pending {
    partitions: partitions::Selections,
    residuals: metadata::Residuals,
    context: Context,
    phase: Phase,
    edits: Vec<Edit>,
}

struct Context {
    allow_relations: bool,
    common: FinalPlanCommon,
    filters: Filters,
    root: crate::compiler::root_output::RootOutputSemantics,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
    next: u32,
}

enum Phase {
    Logical(Box<Rewritten>),
    Physical(Box<OptimizedOperatorNode>),
}

#[derive(Default)]
struct Batch {
    needs: Vec<ConnectorRelationNeed>,
    edits: Vec<Edit>,
    partitions: partitions::Selections,
    residuals: metadata::Residuals,
    next: u32,
}

#[derive(Clone)]
struct Candidate {
    id: CompileNeedId,
    scan: ScanOp,
    outputs: Vec<OutputColumn>,
}

struct Edit {
    path: Vec<usize>,
    candidate: Candidate,
    residual: Vec<(ScalarId, Option<usize>)>,
    retain: bool,
}

impl Candidate {
    fn source(&self) -> &crate::planner::table::SqlScanSource {
        let ScanSource::Sql(source) = &self.scan.table.source;
        source
    }
    fn selected(&self) -> ScanOp {
        let mut scan = self.scan.clone();
        scan.columns = self.outputs.clone();
        scan.predicates.clear();
        scan.required_columns = None;
        scan.stats_ref = None;
        let ScanSource::Sql(source) = &mut scan.table.source;
        source.select_relation(self.id);
        scan
    }
}

impl Batch {
    fn issue(&mut self, request: RelationRequest) -> ResultOf<CompileNeedId> {
        let id = CompileNeedId::new(self.next);
        self.next = self
            .next
            .checked_add(1)
            .ok_or(SqlCompileError::ResourceExhausted)?;
        self.needs.push(ConnectorRelationNeed { id, request });
        Ok(id)
    }
    fn propose(
        &mut self,
        path: &[usize],
        inputs: &[&Candidate],
        op: RelationOperation,
        outputs: Vec<OutputColumn>,
        residual: Vec<(ScalarId, Option<usize>)>,
        estimate: RelationEstimate,
    ) -> ResultOf<Option<Candidate>> {
        if outputs.is_empty()
            || outputs.iter().any(|c| {
                novarocks_connector_types::connector_type_for_value_type(&c.value_type).is_none()
            })
        {
            return Ok(None);
        }
        let retain = matches!(op, RelationOperation::TopN { .. });
        let label = match &op {
            RelationOperation::Project(_) => "Project",
            RelationOperation::Filter(_) => "Filter",
            RelationOperation::Limit(_) => "Limit",
            RelationOperation::TopN { .. } => "TopN",
            RelationOperation::Join { .. } => "Join",
            RelationOperation::Aggregate { .. } => "Aggregate",
        };
        let proposal = RelationProposal {
            operation: op,
            outputs: outputs.iter().map(|c| c.value_type.clone()).collect(),
            output_estimate: estimate,
        };
        let id = self.issue(RelationRequest::Apply {
            inputs: inputs.iter().map(|c| c.id).collect(),
            proposal,
        })?;
        let mut scan = inputs[0].scan.clone();
        let ScanSource::Sql(source) = &mut scan.table.source;
        for input in &inputs[1..] {
            source
                .remote_operations
                .extend_from_slice(&input.source().remote_operations)
        }
        source.remote_operations.push(label);
        let candidate = Candidate { id, scan, outputs };
        self.edits.push(Edit {
            path: path.to_vec(),
            candidate: candidate.clone(),
            residual,
            retain,
        });
        Ok((!retain).then_some(candidate))
    }
    fn submit(
        mut self,
        mut context: Context,
        phase: Phase,
        control: &SqlCompileControl,
    ) -> ResultOf<CompilerStep> {
        context.next = self.next;
        if self.edits.is_empty() && self.partitions.is_empty() {
            return context.advance(phase, control);
        }
        // Do not open unrelated leaves or speculate past local barriers.
        let mut used = self
            .edits
            .iter()
            .map(|e| e.candidate.id)
            .collect::<std::collections::BTreeSet<_>>();
        used.extend(self.partitions.keys().copied());
        for n in self.needs.iter().rev() {
            if let RelationRequest::Apply { inputs, .. } = &n.request {
                used.extend(inputs);
            }
        }
        self.needs.retain(|n| used.contains(&n.id));
        Ok(CompilerStep::need(
            SqlNeedBatch::ConnectorRelations(self.needs.into()),
            CompilerContinuation::ConnectorRelation(Box::new(Pending {
                context,
                phase,
                partitions: self.partitions,
                edits: self.edits,
                residuals: self.residuals,
            })),
        ))
    }
}

impl Pending {
    pub(in crate::compiler) fn resume(
        mut self,
        facts: Box<[ConnectorRelationFact]>,
        control: &SqlCompileControl,
    ) -> ResultOf<CompilerStep> {
        let mut answers = facts
            .into_vec()
            .into_iter()
            .map(|f| (f.id, f))
            .collect::<Answers>();
        if !self.residuals.is_empty()
            && let Phase::Logical(plan) = &mut self.phase
        {
            metadata::replace(
                &mut plan.expr,
                &mut plan.arena,
                &mut self.residuals,
                &mut answers,
                control,
            )?;
        }
        if !self.partitions.is_empty()
            && let Phase::Logical(plan) = &mut self.phase
        {
            partitions::restore(
                &mut plan.expr,
                &mut plan.stats,
                &mut self.partitions,
                &mut answers,
                control,
            )?;
        }
        let common = &self.context.common;
        let costs = optimizer::options::OptimizerOptions::from_session(
            &common.session.optimizer_settings,
            common.workers,
        )
        .cost_options;
        for edit in self.edits {
            control.check()?;
            let Some(guarantee) = answers[&edit.candidate.id].guarantee.as_ref() else {
                continue;
            };
            let mut scan = edit.candidate.selected();
            let ScanSource::Sql(source) = &mut scan.table.source;
            source.derived_estimate = Some(Arc::new(answers[&edit.candidate.id].estimate.clone()));
            if let RelationGuarantee::Filter(decisions) = guarantee {
                if decisions.contains(&RelationPredicate::Pruning)
                    && let Some(last) = source.remote_operations.last_mut()
                {
                    *last = "Filter(pruning-only)"
                }
                scan.predicates = edit
                    .residual
                    .iter()
                    .filter_map(|(id, position)| {
                        (!position.is_some_and(|i| decisions[i] == RelationPredicate::Exact))
                            .then_some(*id)
                    })
                    .collect();
            }
            let keep =
                edit.retain || matches!(guarantee, RelationGuarantee::Limit { guaranteed: false });
            match &mut self.phase {
                Phase::Logical(plan) => logical::replace(&mut plan.expr, &edit.path, scan, keep)?,
                Phase::Physical(plan) => {
                    physical::replace(plan, &edit.path, scan, keep, &costs, control)?
                }
            }
        }
        self.context.advance(self.phase, control)
    }
}

pub(super) fn begin(
    common: FinalPlanCommon,
    filters: Filters,
    root: crate::compiler::root_output::RootOutputSemantics,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
    next: u32,
    mut plan: Rewritten,
    allow_relations: bool,
    control: &SqlCompileControl,
) -> ResultOf<CompilerStep> {
    let mut batch = Batch {
        next,
        ..Default::default()
    };
    batch.partitions(&mut plan.expr, &plan.arena, &common, policy, false, control)?;
    if allow_relations {
        batch.logical(&plan.expr, &plan, &mut Vec::new(), control)?;
    }
    batch.submit(
        Context {
            allow_relations,
            common,
            filters,
            root,
            policy,
            next,
        },
        Phase::Logical(Box::new(plan)),
        control,
    )
}

impl Context {
    fn advance(self, phase: Phase, control: &SqlCompileControl) -> ResultOf<CompilerStep> {
        control.check()?;
        match phase {
            Phase::Logical(plan) => {
                let environment = optimizer::OptimizerEnvironment::new(
                    &self.common.session.optimizer_settings,
                    self.common.workers,
                    self.common.functions.clone(),
                    self.common.sealed_functions.clone(),
                    self.policy,
                    control,
                )
                .with_statement_services(control);
                let stats = plan.stats.query_stats().clone();
                let tree = optimizer::search_rewritten(*plan, environment)?;
                let mut batch = Batch {
                    next: self.next,
                    ..Default::default()
                };
                if self.allow_relations {
                    batch.physical(&tree, &stats, &mut Vec::new(), control)?;
                }
                batch.submit(self, Phase::Physical(Box::new(tree)), control)
            }
            Phase::Physical(tree) => {
                let physical = crate::planner::optimizer_bridge::to_physical_plan(&tree, control)?;
                self.root
                    .domains(&physical.output_columns)
                    .map_err(SqlCompileError::Compilation)?;
                let plan = OptimizedPhysicalPlan {
                    functions: self.common.functions.clone(),
                    root_semantics: self.root,
                    physical,
                };
                connector_or_ready_step(self.common, plan, self.filters, self.next, control)
            }
        }
    }
}

pub(super) fn capable(expr: &OptExpr, allow_relations: bool) -> bool {
    if let Op::LogicalScan(scan) = &expr.op {
        let ScanSource::Sql(source) = &scan.table.source;
        return source.pushdown == RelationPushdown::PartitionSelection
            || (allow_relations && source.pushdown != RelationPushdown::Disabled);
    }
    expr.children
        .iter()
        .any(|child| capable(child, allow_relations))
}
