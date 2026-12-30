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

//! Resolve policy across all physical forms of each logical input pair before
//! recursing into child winners. MV scan restrictions cannot change capability.
use super::*;
use crate::common::JoinKind;
use crate::optimizer::cost::{BroadcastBasis, BroadcastDecision};
use crate::optimizer::derive::{ChildRequirementAlternative, derive_required_alternatives};
use crate::optimizer::operator::Operator;
use crate::optimizer::options::JoinDistributionType;
use crate::optimizer::statistics::GroundedRows;

pub(super) struct Candidate {
    pub requirement: ChildRequirementAlternative,
    pub decision: Option<BroadcastDecision>,
}

struct Form {
    index: usize,
    build: GroupId,
    decision: BroadcastDecision,
    kind: JoinKind,
    eligible: bool,
    missing_base: bool,
    requirements: Vec<ChildRequirementAlternative>,
}

impl Form {
    fn provides(&self, kind: PropertyAlternativeKind) -> bool {
        self.requirements.iter().any(|r| r.kind == kind)
    }
}

// The distribution policy can force a single path. Mark joins retain the
// singleton/broadcast choice under the partitioned policy as well. Any kind
// with a copyable side has a direction that can broadcast.
pub(in crate::optimizer) fn may_choose_distribution(
    kind: JoinKind,
    policy: JoinDistributionType,
) -> bool {
    !matches!(
        kind,
        JoinKind::FullOuter | JoinKind::Cross | JoinKind::NullAwareLeftAnti
    ) && (policy == JoinDistributionType::Automatic
        || (policy == JoinDistributionType::Partitioned
            && matches!(kind, JoinKind::LeftMark { .. })))
}

// Only one side of these kinds can be copied, so a forced broadcast leaves
// a single direction. Otherwise the two compete on cost.
pub(in crate::optimizer) fn may_choose_build_side(policy: JoinDistributionType) -> bool {
    policy != JoinDistributionType::Broadcast
}

fn original_input(memo: &Memo, group: GroupId, private: bool) -> GroupId {
    if !private {
        return group;
    }
    // The hash implementation creates a fresh physical projection per side.
    memo.groups[group].physical_exprs[0].children[0]
}

fn paired_sender_exists(
    memo: &Memo,
    forms: &[crate::optimizer::memo::MExpr],
    original: &crate::optimizer::memo::MExpr,
    request: &crate::optimizer::operator::TopNOp,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    use crate::optimizer::operator::TopNPhase;
    let Some(prefix) =
        crate::optimizer::cascades_rules::split_top_n::split_window(request.limit, request.offset)
    else {
        return Ok(false);
    };
    for form in forms {
        work.step()?;
        if let Operator::PhysicalTopN(final_op) = &form.op
            && final_op.phase == TopNPhase::Final
            && final_op.is_split
            && final_op.limit == request.limit
            && final_op.offset == request.offset
            && final_op.items == request.items
            && let [child] = form.children.as_slice()
            && let [sender] = memo.groups[*child].physical_exprs.as_slice()
            && sender.children == original.children
            && let Operator::PhysicalTopN(partial) = &sender.op
            && partial.phase == TopNPhase::Partial
            && !partial.is_split
            && partial.limit == Some(prefix.limit)
            && partial.offset.unwrap_or(0) == 0
            && partial.items == request.items
        {
            return Ok(true);
        }
    }
    Ok(false)
}

// Design: ADR-0377 (docs/adr/ADR-0377-qualify-broadcast-by-grounded-build-size.md)
pub(super) fn candidates(
    ctx: &SearchContext<'_>,
    memo: &Memo,
    group: GroupId,
    required: &PhysicalPropertySet,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<Vec<Candidate>>, SqlCompileError> {
    let exprs = &memo.groups[group].physical_exprs;
    let mut result: Vec<Vec<Candidate>> = (0..exprs.len()).map(|_| Vec::new()).collect();
    let mut pairs: HashMap<[GroupId; 2], Vec<Form>> = HashMap::new();
    let options = &ctx.cost_options;
    for (index, expr) in exprs.iter().enumerate() {
        work.step()?;
        // Decide this before selecting a child winner. An ordinary unsplit
        // request that can add its own ordered sender must see the same
        // distributed input as its explicitly paired alternative. A large
        // i64 offset can still be represented by the u64 lowering window.
        let requirements = if let Operator::PhysicalTopN(topn) = &expr.op
            && topn.phase == crate::optimizer::operator::TopNPhase::Final
            && !topn.is_split
            && memo.order_policy.split
            && topn.limit.is_some_and(|n| n > 0)
            && topn.offset.unwrap_or(0) >= 0
            && !crate::optimizer::cascades_rules::split_top_n::direct_cte(memo, &expr.children)
        {
            if paired_sender_exists(memo, exprs, expr, topn, work)? {
                // Both representations read exactly this group under Any.
                // Keep the explicit sender so that aggregate threshold
                // placement can see its direct parent before lowering.
                continue;
            }
            vec![ChildRequirementAlternative::default(vec![
                PhysicalPropertySet::any(),
            ])]
        } else if let Operator::PhysicalSort(sort) = &expr.op
            && sort.analytic_partition_exprs.is_empty()
            && memo.order_policy.distributed_sort
        {
            // Every producer can sort the rows it already holds.
            vec![ChildRequirementAlternative::default(vec![
                PhysicalPropertySet::any(),
            ])]
        } else {
            derive_required_alternatives(&expr.op, &memo.scalars, required, expr.children.len())
        };
        let Operator::PhysicalHashJoin(join) = &expr.op else {
            result[index] = requirements
                .into_iter()
                .map(|requirement| Candidate {
                    requirement,
                    decision: None,
                })
                .collect();
            continue;
        };
        let [left, right] = expr.children.as_slice() else {
            continue;
        };
        if requirements.is_empty() {
            continue;
        }
        let keys = join.condition.keys();
        let inputs = [
            original_input(
                memo,
                *left,
                keys.iter().any(|key| key.facts.private_left.is_some()),
            ),
            original_input(
                memo,
                *right,
                keys.iter().any(|key| key.facts.private_right.is_some()),
            ),
        ];
        let side = join.build_side;
        let build = inputs[side.input_ordinal()];
        let mut pair = inputs;
        pair.sort();
        let stats = stats_for_group(
            &memo.groups[expr.children[side.input_ordinal()]],
            memo,
            &ctx.stats_input,
            ctx.control,
        )?;
        let basis = if join.join_type == JoinKind::NullAwareLeftAnti {
            BroadcastBasis::Required
        } else if options.join_distribution_type == JoinDistributionType::Broadcast {
            BroadcastBasis::Forced
        } else {
            BroadcastBasis::Eligible
        };
        let decision = BroadcastDecision::new(basis, side, &stats, options);
        let eligible = decision
            .grounded_bytes
            .is_some_and(|b| b <= decision.limit_bytes as f64);
        let probe = &memo.groups[expr.children[side.probe_ordinal()]];
        let probe_rows = match &probe.logical_props {
            Some(props) => props.grounded_rows,
            None => stats_for_group(probe, memo, &ctx.stats_input, ctx.control)?.grounded_rows,
        };
        let missing_base = stats.grounded_rows == GroundedRows::MissingBase
            || probe_rows == GroundedRows::MissingBase;
        pairs.entry(pair).or_default().push(Form {
            index,
            decision,
            kind: join.join_type,
            build,
            eligible,
            missing_base,
            requirements,
        });
    }
    for mut forms in pairs.into_values() {
        retain_candidates(&mut forms, options.join_distribution_type);
        for form in forms {
            result[form.index] = form
                .requirements
                .into_iter()
                .map(|requirement| Candidate {
                    decision: (requirement.kind == PropertyAlternativeKind::BroadcastJoin)
                        .then_some(form.decision),
                    requirement,
                })
                .collect();
        }
    }
    Ok(result)
}

fn retain_candidates(forms: &mut Vec<Form>, policy: JoinDistributionType) {
    use PropertyAlternativeKind::*;
    // The directions of one input pair differ in what they can broadcast.
    // Apply the requested distribution to all of them first, so that missing
    // statistics cannot discard the only direction able to deliver it.
    let broadcast = forms.iter().any(|f| f.provides(BroadcastJoin));
    let partitioned = forms
        .iter()
        .any(|f| f.provides(ShuffleJoin) || f.provides(Default));
    let force = match policy {
        JoinDistributionType::Broadcast if broadcast => Some(BroadcastJoin),
        JoinDistributionType::Partitioned if partitioned => Some(ShuffleJoin),
        JoinDistributionType::Partitioned
            if forms.iter().any(|f| {
                !matches!(f.kind, JoinKind::LeftMark { .. }) && f.provides(SingletonJoin)
            }) =>
        {
            Some(SingletonJoin)
        }
        _ => None,
    };
    for form in forms.iter_mut() {
        if form.kind == JoinKind::NullAwareLeftAnti {
            continue;
        }
        let eligible = form.eligible;
        form.requirements.retain(|r| match &force {
            Some(target) => r.kind == *target || (*target == ShuffleJoin && r.kind == Default),
            None => r.kind != BroadcastJoin || eligible,
        });
    }
    forms.retain(|form| !form.requirements.is_empty());
    if !forms.iter().any(|form| form.missing_base) {
        return;
    }
    // Expression order preserves the original direction before commutation
    // and before the opposite build side of the same inputs.
    let Some(build) = forms
        .iter()
        .find(|form| form.eligible)
        .or(forms.first())
        .map(|form| form.build)
    else {
        return;
    };
    forms.retain(|form| form.build == build);
    if force.is_none()
        && forms
            .iter()
            .any(|f| f.eligible && f.provides(BroadcastJoin))
    {
        for form in forms {
            if form.kind != JoinKind::NullAwareLeftAnti {
                form.requirements.retain(|r| r.kind == BroadcastJoin);
            }
        }
    }
}
